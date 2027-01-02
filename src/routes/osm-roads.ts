import Elysia, { t } from 'elysia'
import { apiAuthAfter } from '../middleware/api-auth'
import { OSM_ROADS_ZOOM, RawOsmUnavailable, WITHOUT_DECKS_TTL_S, roadTile, type RoadTile } from '../services/osm-roads.service'
import { compressBytes, etagMatches, negotiateEncoding, weakEtag } from '../lib/http-encoding'
import { serverError } from '../lib/errors'
import { EMPTY_TILE_CACHE_CONTROL, tileAuthHandler } from './tiles'

const INT_RE = /^\d{1,10}$/
const Y_RE = /^\d{1,10}(\.[A-Za-z0-9]+)?$/

const TILE_CACHE = 'public, max-age=86400, stale-while-revalidate=604800'
/** For roads sent without their bridge decks, which should come back by themselves. */
const WITHOUT_DECKS_CACHE = `public, max-age=${WITHOUT_DECKS_TTL_S}`

/**
 * Raw OpenStreetMap roads per tile, for clients that generate street geometry
 * themselves. Under /tiles and metered as tiles, like the landmarks: the static
 * segment outranks the Martin proxy's `/:source`.
 */
export function createOsmRoadRoutes(deps: { tile?: typeof roadTile } = {}) {
  const tile = deps.tile ?? roadTile

  return new Elysia({ prefix: '/tiles/osm_roads' })
    .onBeforeHandle(tileAuthHandler)
    .onAfterHandle(apiAuthAfter)
    .get(
      '/:z/:x/:y',
      async ({ params, headers, set, request }) => {
        const { z, x, y } = params
        const [column, row] = [Number(x), Number(y.replace(/\..*$/, ''))]
        if (!INT_RE.test(z) || !INT_RE.test(x) || !Y_RE.test(y) || column >= 2 ** Number(z) || row >= 2 ** Number(z)) {
          set.status = 400
          return { error: 'Invalid tile coordinates' }
        }
        if (Number(z) !== OSM_ROADS_ZOOM) {
          set.status = 404
          return { error: `osm_roads tiles exist at zoom ${OSM_ROADS_ZOOM} only` }
        }

        let found: RoadTile
        try {
          found = await tile(OSM_ROADS_ZOOM, column, row)
        } catch (error) {
          if (error instanceof RawOsmUnavailable) {
            set.status = 501
            return { error: 'This instance keeps no raw OSM ways and nodes, so it cannot serve osm_roads' }
          }
          return serverError(request, set, error, 'Road tile failed')
        }

        const { bytes, withoutDecks } = found
        const shared = { 'cache-control': withoutDecks ? WITHOUT_DECKS_CACHE : TILE_CACHE, 'access-control-allow-origin': '*', vary: 'Accept-Encoding' }
        if (!bytes.length) return new Response(null, { status: 204, headers: withoutDecks ? shared : { ...shared, 'cache-control': EMPTY_TILE_CACHE_CONTROL } })

        const encoding = negotiateEncoding(headers['accept-encoding'])
        const sent = encoding ? compressBytes(bytes, encoding, { brQuality: 5, gzipLevel: 6 }) : bytes
        const etag = weakEtag(sent)
        if (etagMatches(headers['if-none-match'], etag)) {
          return new Response(null, { status: 304, headers: { ...shared, etag } })
        }
        return new Response(sent as Uint8Array<ArrayBuffer>, {
          headers: {
            ...shared,
            etag,
            'content-type': 'application/octet-stream',
            ...(encoding ? { 'content-encoding': encoding } : {}),
          },
        })
      },
      {
        params: t.Object({
          z: t.String({ description: 'Zoom level. Always 15', examples: ['15'] }),
          x: t.String({ description: 'Tile X coordinate', examples: ['9649'] }),
          y: t.String({ description: 'Tile Y coordinate', examples: ['12315'] }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Raw OpenStreetMap roads',
          description:
            'The OpenStreetMap ways and nodes behind the streets in a tile, untouched, for a client that generates its own street geometry, with the height of every bridge deck near it. No lane, kerb or marking is worked out here. Zoom 15 only.\n\n' +
            'This is **not** a vector tile. It keeps what one loses: node ids, so ways that share a node still do; coordinates at OSM\'s own precision (1e-7°); and whole ways, uncut.\n\n' +
            '**What is in it.** Every road for motor traffic, cycleway, mapped sidewalk, crossing and traffic island (`highway=*`), every `area:highway` outline, every hatched area painted on a road (`road_marking=restriction`, `traffic_calming=painted_island`), every `amenity=parking` outline and every lawn, garden or bed mapped above the ground (`landuse=grass`, `natural=shrubbery` and the like with a `layer` of 1 or more) that comes within 250 m of the tile, and motorways, trunk roads and their links within 1 km. Neighbouring tiles therefore hold the same roads around the edge they share, and overlap: match by id. Ways carry the tags that shape a street (lanes, turns, widths, sidewalks, parking, bridges and so on, and `name` and `ref`); nodes carry signals, crossings, signs, kerbs and barriers. Waste disposal nodes (`amenity=waste_disposal`) within 250 m are included even when no way uses them. Further tags may be added.\n\n' +
            '**Areas mapped as relations.** Where the instance reads a road file, a parking lot or platform mapped as a multipolygon relation is here as its outlines, each a closed way tagged `ring` (`outer` or `inner`), `ring:of` (`parking` or `platform`) and `relation` (its id), with the relation\'s other tags but not `amenity`, `railway` or `public_transport`. These are the only ways not found in OpenStreetMap: their ids start at 10¹², and are not ids there. A relation with a missing or open outline is left out whole. If one of its own ways is tagged as a lot too, that way is also here.\n\n' +
            '**Format.** Version 1. Every number is an unsigned LEB128 varint, and signed ones are zigzag encoded first. In order:\n\n' +
            '- the 4 bytes `OSMR`, then one byte, the version\n' +
            '- header: its length in bytes, then `z`, `x`, `y`, the margin and the motorway margin in metres\n' +
            '- strings: a count, then each as a byte length and UTF-8 bytes\n' +
            '- nodes, by ascending id: a count, then for each its id, latitude and longitude (signed, 1e-7°), each less the previous node\'s\n' +
            '- node tags: a count, then for each tagged node its index less the previous one\'s, a tag count, and key and value string indices\n' +
            '- ways, by ascending id: a count, then for each its id less the previous one\'s, a count of nodes and their indices (signed, each less the one before, starting from 0 in every way), a tag count, and key and value string indices\n\n' +
            '**Bridge decks.** After the ways, where bridge decks have been built and one lies within 400 m: the 4 bytes `DECK`, a length in bytes, a count, and per deck its length in bytes, then\n\n' +
            '- kind (0 road, 1 path, 2 rail), layer (signed), and flags: 1 the start lands on the ground, 2 the end does, 4 the line starts at the deck\'s start, 8 it runs to its end (else it is cut a little past the 400 m), 16 each point has its own edges\n' +
            '- its `highway` or `railway` value, as a byte length and UTF-8 bytes\n' +
            '- the ways it is made of: a count, then ids (signed), each less the previous one\n' +
            '- a count of points about 6 m apart, then lists of latitudes, longitudes (1e-7°) and deck heights (centimetres above sea level, in the terrain tiles\' datum)\n' +
            '- lists of the distances in decimetres to its left and right edges, one per point with flag 16, else one value each\n\n' +
            'A list is signed and holds each value less twice the one before plus the one before that, 0 standing in at its start.\n\n' +
            'Skip header bytes past the fields listed, bytes at the end of a deck, and anything after the ways or decks you do not know: all may grow within version 1. Later parts start as `DECK` does, with 4 bytes and a length.\n\n' +
            '`204` where there are no features, which includes places this instance has no OpenStreetMap data for. `501` on an instance that keeps no raw ways and nodes. Needs a key with the `tiles` scope and costs one credit. Each tile carries a weak `ETag`.',
        },
      },
    )
}

export const osmRoadRoutes = createOsmRoadRoutes()
