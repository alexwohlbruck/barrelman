import Elysia, { t } from 'elysia'
import { join } from 'path'
import { apiAuth, apiAuthAfter } from '../middleware/api-auth'
import { CREDIT_COSTS, tileCredits } from '../billing/plans'
import { resolvePortolanTilesDir } from '../config/portolan'
import { resolveTileBundle, tileSourceCount } from '../config/tile-bundles'
import { createDeckTiles, DECK_TILE_ZOOMS, encodeDeckTile, withDeckField, workerDeckTileBuilder, type DeckTile } from '../lib/bridge-mesh/tile-pieces'
import { bridgeMeshDirectory } from '../lib/bridge-mesh/files'
import { deckFilesIn } from '../lib/bridge-mesh/deck-lookup'
import { createTileJsonService, TileJsonError, urlKeyFor, type MartinFetcher } from '../services/tilejson.service'
import {
  acceptsEncoding,
  acceptsGzip,
  compressBytes,
  decompressBytes,
  etagMatches,
  negotiateEncoding,
  weakEtag,
  type ContentEncoding,
} from '../lib/http-encoding'

export { acceptsGzip, etagMatches }

function getMartinUrl() {
  return process.env.MARTIN_URL || 'http://barrelman-martin:3000'
}

/**
 * A Martin tile is charged per source it reads, unless its bundle has its own
 * price in TILE_BUNDLE_CREDITS (billing/plans.ts). Only the
 * `/:source/...` route carries a `source` param; portolan tiles and the JSON
 * beside them are one unit each. A malformed source is one unit: the handler
 * refuses it with a 400 before reaching Martin.
 *
 * A TileJSON (`/:source` alone, as `basemap.json`) is free: a map fetches it once
 * per load, and charging for it would bill the act of opening a map before a
 * single tile is drawn. It still needs a key and passes the throttle.
 */
export function tileUnits({ params }: { params?: Record<string, string | undefined> }): number {
  const source = params?.source
  if (source?.endsWith('.json') && params?.z === undefined) return 0
  if (!source || !SOURCE_RE.test(source)) return 1
  // The guard multiplies units by the tiles unit price; prices live in plans.ts.
  return tileCredits(source, tileSourceCount(source)) / CREDIT_COSTS.tiles
}

const meteredTileAuth = apiAuth('tiles', { units: tileUnits })

/**
 * Tiles authenticate exactly like every other endpoint: an ordinary
 * `brm_live_…` key, metered and revocable.
 *
 * There used to be a separate unmetered `BARRELMAN_TILE_KEY`, which meant tile
 * traffic was the one thing the platform could not see or bill. A map is not a
 * few requests — one view is thirty to sixty tiles — so that was the largest
 * unmetered surface in the product, and it had its own auth path to maintain.
 *
 * A map library cannot set an Authorization header, so `?api_key=` on the tile
 * URL stays supported. That means the key is visible to anyone reading the
 * page, which is why keys are scopeable: a browser-side key should carry the
 * `tiles` scope and nothing else.
 */
export const tileAuthHandler = meteredTileAuth

export interface TileFetcher {
  (url: string, opts?: { acceptEncoding?: string }): Promise<Response>
}

/**
 * A Martin source name: one or more comma-separated table/function sources.
 *
 * Constrained because the four path segments are concatenated into the upstream
 * URL. Unvalidated, `..` segments walk out of the tile path and reach Martin's
 * other endpoints — its catalog and per-source metadata — which are not
 * intended to be republished through a metered route. Martin's own names are
 * Postgres identifiers, so this is not a real restriction on legitimate use.
 */
const SOURCE_RE = /^[A-Za-z0-9_-]+(,[A-Za-z0-9_-]+)*$/

/**
 * Tile coordinates are integers. `z` is a zoom level (Martin caps well below
 * 100), while `x`/`y` run to 2^z - 1 — seven digits at z22 — so they get a
 * generous bound rather than a tight one. `y` may carry a format suffix, which
 * some clients append (`3.pbf`).
 */
const Z_RE = /^\d{1,2}$/
const XY_RE = /^\d{1,10}$/
const Y_RE = /^\d{1,10}(\.[A-Za-z0-9]+)?$/

/**
 * A portolan feed key: one directory name under the tiles dir. Same guard idea
 * as SOURCE_RE above — the segments are joined into a filesystem path, so
 * anything that could traverse out of the pyramid (`..`, separators) must be
 * rejected before it reaches join(). Portolan keys are slug-shaped, so this is
 * not a restriction on legitimate use.
 */
const PORTOLAN_FEED_RE = /^[A-Za-z0-9_-]+$/

const CORS = 'access-control-allow-origin'

/**
 * The CORS plugin answers every request with `Vary: *`, which no browser or
 * shared cache will store. These responses are the same for every origin, so
 * they vary only by the encoding a proxy in front may apply.
 */
const VARY = 'Accept-Encoding'

const TILE_CACHE_CONTROL = 'public, max-age=86400, stale-while-revalidate=604800'

/**
 * An empty tile is the one an import is most likely to fill, and a copy kept
 * for a day and then served stale for a week would hide the new data. An hour
 * still spares the repeats of one visit.
 */
export const EMPTY_TILE_CACHE_CONTROL = 'public, max-age=3600'

function cacheableJson(set: { headers: Record<string, string | number> }) {
  set.headers['content-type'] = 'application/json'
  set.headers['cache-control'] = 'public, max-age=60'
  set.headers[CORS] = '*'
  set.headers['vary'] = VARY
}

export function createTileRoutes(
  deps: {
    fetchTile?: TileFetcher
    fetchTileJson?: MartinFetcher
    portolanTilesDir?: string
    deckTile?: (z: number, x: number, y: number) => Promise<DeckTile>
  } = {},
) {
  // `decompress: false` keeps Martin's br/gzip as it arrived, so the common
  // case can forward it untouched; see the tile route. Bun honours it at
  // runtime, and bun-types does not declare it.
  const fetchTile: TileFetcher =
    deps.fetchTile ||
    ((url: string, opts?: { acceptEncoding?: string }) =>
      fetch(url, {
        headers: { 'accept-encoding': opts?.acceptEncoding ?? 'gzip' },
        decompress: false,
      } as RequestInit & { decompress: false }))
  // Plain fetch for TileJSON: it is small, and the body has to be read as JSON.
  const tileJsons = createTileJsonService({ fetchMartin: deps.fetchTileJson ?? ((url) => fetch(url)), martinUrl: getMartinUrl })
  const deckTile = deps.deckTile ?? createDeckTiles(deckFilesIn, workerDeckTileBuilder(bridgeMeshDirectory()))

  /**
   * Portolan tiles are static files, not Martin: `portolan sync` writes MVT
   * pyramids to <PORTOLAN_TILES_DIR>/<feed>/{z}/{x}/{y}.mvt plus a per-feed
   * tiles.json and a global index.json. Resolved once at startup; if the dir
   * does not exist (portolan not set up) every route answers 404 — missing
   * data is not a crash.
   */
  const portolanDir = resolvePortolanTilesDir(deps.portolanTilesDir)

  return new Elysia({ prefix: '/tiles' })
    .onBeforeHandle(tileAuthHandler)
    .onAfterHandle(apiAuthAfter)
    .get(
      '/portolan/index.json',
      async ({ set }) => {
        // The global index: every feed with a cut pyramid, with its bounds —
        // entries of {feed, name, bounds, maxzoom}. It carries no tile URL
        // templates, so it is served verbatim.
        const file = Bun.file(join(portolanDir, 'index.json'))
        if (!(await file.exists())) {
          set.status = 404
          return { error: 'Portolan tile index not found' }
        }
        cacheableJson(set)
        return await file.text()
      },
      {
        detail: {
          tags: ['Tiles'],
          summary: 'Portolan tile index',
          description:
            'Lists every feed with a corrected-geometry tile pyramid, with its bounds and max zoom.\n\nFeeds are also served together as two pseudo-feeds: `_local` holds city systems, and `_intercity` the rail networks that span a continent, whose pyramids stop at a lower zoom. Their tiles tag each feature `_feed` with its feed key; each `tiles.json` lists its feeds under `feeds` and the IANA time zone each one\'s `acts` hours are in under `timezones`, with a `version` that changes whenever any of its tiles does, and each `style.json` holds the mode widths its feeds share. A feed whose max zoom or mode widths differ from the rest of its tier is drawn from its own pyramid.',
        },
      },
    )
    .get(
      '/portolan/:feed/tiles.json',
      async ({ params, query, set }) => {
        const { feed } = params
        if (!PORTOLAN_FEED_RE.test(feed)) {
          set.status = 400
          return { error: 'Invalid feed name' }
        }
        const file = Bun.file(join(portolanDir, feed, 'tiles.json'))
        if (!(await file.exists())) {
          set.status = 404
          return { error: 'Unknown portolan feed' }
        }

        // Portolan writes a relative template ("{z}/{x}/{y}.mvt") that is only
        // valid against its own on-disk layout. Rewrite the tiles array to the
        // public route, carrying the caller's api_key into the template — map
        // libraries can't set headers, so the key has to ride the tile URL.
        // The path is root-relative; MapLibre resolves it against the origin
        // this tiles.json was fetched from.
        const tileJson = await file.json()
        const apiKey = typeof query.api_key === 'string' && query.api_key
          ? `?api_key=${encodeURIComponent(query.api_key)}`
          : ''
        tileJson.tiles = [`/tiles/portolan/${feed}/{z}/{x}/{y}.mvt${apiKey}`]

        cacheableJson(set)
        return JSON.stringify(tileJson)
      },
      {
        params: t.Object({
          feed: t.String({ description: 'Portolan feed key (e.g. "mta-subway")' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Portolan feed TileJSON',
          description:
            'TileJSON for one feed\'s corrected-geometry pyramid, with tile URLs rewritten to this API.',
        },
      },
    )
    .get(
      '/portolan/:feed/routes.json',
      async ({ params, set }) => {
        const { feed } = params
        if (!PORTOLAN_FEED_RE.test(feed)) {
          set.status = 400
          return { error: 'Invalid feed name' }
        }
        // Every route this pyramid draws, keyed by the id its TILES use,
        // with the bullet style already resolved: label, colour, and the
        // outline curation puts it in. A panel beside the map cannot redo
        // that resolution — it holds a route id from a routing engine and
        // knows nothing about portolan's style documents — so the map
        // published the answer next to the tiles.
        const file = Bun.file(join(portolanDir, feed, 'routes.json'))
        if (!(await file.exists())) {
          set.status = 404
          return { error: 'Unknown portolan feed or no route index' }
        }
        cacheableJson(set)
        return await file.text()
      },
      {
        params: t.Object({
          feed: t.String({ description: 'Portolan feed key (e.g. "mta-subway")' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Portolan feed route index',
          description:
            "One feed's routes with their resolved bullet styles (label, colour, shape), " +
            'so a client can draw the same bullets the map draws.',
        },
      },
    )
    .get(
      '/portolan/:feed/stops.json',
      async ({ params, set }) => {
        const { feed } = params
        if (!PORTOLAN_FEED_RE.test(feed)) {
          set.status = 400
          return { error: 'Invalid feed name' }
        }
        // Which OSM object each GTFS stop actually is, keyed
        // `<feed-onestop>:<stop_id>` — the one-to-one join portolan already
        // computed when it matched every drawn station to a real place.
        // Nothing downstream can redo it: a name is ambiguous (New York has
        // three stations called Chambers St) and proximity is worse, because
        // the nearest mapped node to a platform is often a different station
        // through a passageway. Published next to the tiles for the same
        // reason routes.json is — the answer exists here and nowhere else.
        const file = Bun.file(join(portolanDir, feed, 'stops.json'))
        if (!(await file.exists())) {
          set.status = 404
          return { error: 'Unknown portolan feed or no stop index' }
        }
        cacheableJson(set)
        return await file.text()
      },
      {
        params: t.Object({
          feed: t.String({ description: 'Portolan feed key (e.g. "mta-subway")' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Portolan feed stop index',
          description:
            "One feed's GTFS stops mapped to the OSM object each one is, keyed " +
            '`<feed-onestop-id>:<stop_id>` and valued `node/123` or `way/456`.',
        },
      },
    )
    .get(
      '/portolan/:feed/style.json',
      async ({ params, set }) => {
        const { feed } = params
        if (!PORTOLAN_FEED_RE.test(feed)) {
          set.status = 400
          return { error: 'Invalid feed name' }
        }
        // The feed's resolved curation manifest (colors, widths, trunk policy),
        // written by `portolan sync` next to the pyramid. Clients that miss it
        // fall back to defaults, so 404 is fine — but never a crash.
        const file = Bun.file(join(portolanDir, feed, 'style.json'))
        if (!(await file.exists())) {
          set.status = 404
          return { error: 'Unknown portolan feed or no style manifest' }
        }
        cacheableJson(set)
        return await file.text()
      },
      {
        params: t.Object({
          feed: t.String({ description: 'Portolan feed key (e.g. "mta-subway")' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Portolan feed style manifest',
          description:
            "One feed's resolved portolan style manifest, served verbatim from the pyramid directory.",
        },
      },
    )
    .get(
      '/portolan/:feed/:z/:x/:y',
      async ({ params, headers, set }) => {
        const { feed, z, x, y } = params
        if (!PORTOLAN_FEED_RE.test(feed) || !Z_RE.test(z) || !XY_RE.test(x) || !Y_RE.test(y)) {
          set.status = 400
          return { error: 'Invalid tile feed or coordinates' }
        }

        // The cutter only writes tiles a feature touches, so a missing file
        // inside the pyramid is a valid empty tile, not an error: 204 with no
        // body, which MapLibre renders as emptiness without logging a failure.
        const yBase = y.replace(/\.[A-Za-z0-9]+$/, '')
        const file = Bun.file(join(portolanDir, feed, z, x, `${yBase}.mvt`))
        if (!(await file.exists())) {
          return new Response(null, {
            status: 204,
            headers: { 'cache-control': 'public, max-age=3600', [CORS]: '*', vary: VARY },
          })
        }

        // Portolan writes raw (uncompressed) MVT on disk; encode directly when
        // the caller accepts br or gzip so browsers get Brotli even behind
        // Caddy (which ships zstd+gzip) and non-proxy deployments stay small.
        const encoding = negotiateEncoding(headers['accept-encoding'])
        set.headers['content-type'] = 'application/x-protobuf'
        set.headers['cache-control'] = 'public, max-age=3600'
        set.headers[CORS] = '*'
        set.headers['vary'] = VARY
        // Weak: a sync rewrites a tile it changes, and the bytes differ by encoding.
        const etag = `W/"${file.size.toString(36)}-${Math.floor(file.lastModified).toString(36)}${encoding ? `-${encoding}` : ''}"`
        set.headers['etag'] = etag
        if (etagMatches(headers['if-none-match'], etag)) {
          set.status = 304
          return null
        }
        if (!encoding) return file
        set.headers['content-encoding'] = encoding
        return compressBytes(new Uint8Array(await file.arrayBuffer()), encoding, { brQuality: 4, gzipLevel: 6 })
      },
      {
        params: t.Object({
          feed: t.String({ description: 'Portolan feed key' }),
          z: t.String({ description: 'Zoom level' }),
          x: t.String({ description: 'Tile X coordinate' }),
          y: t.String({ description: 'Tile Y coordinate (optionally suffixed, e.g. "42.mvt")' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Portolan corrected-geometry tile',
          description:
            'Serves a static MVT tile from the portolan pyramid. 204 for tiles inside the pyramid with no features. Each tile carries a weak `ETag`; send it back as `If-None-Match` to get a bodyless `304` while the tile is unchanged.\n\nFrom zoom 13, a `ribbons` feature riding a bridge deck or running through a tunnel carries an `elevation` property, in the format the Martin proxy describes for `bicycle_ways`, and a station, stop mark or route bullet on one carries its height. Heights are written into the pyramid when it is built.',
        },
      },
    )
    .get(
      '/:source',
      async ({ params, query, headers, set }) => {
        // `/tiles/basemap.json`. The router cannot split a suffix off a
        // parameter, so the `.json` is checked here; anything else under a
        // bare `/tiles/<name>` is not a document we serve.
        const match = /^(.+)\.json$/.exec(params.source)
        if (!match) {
          set.status = 404
          return { error: 'Not found. TileJSON is at /tiles/<source>.json' }
        }
        const source = match[1]
        if (!SOURCE_RE.test(source)) {
          set.status = 400
          return { error: 'Invalid tile source' }
        }
        try {
          const json = await tileJsons.tileJson(source, urlKeyFor(headers, query))
          cacheableJson(set)
          return json
        } catch (error) {
          if (error instanceof TileJsonError) {
            set.status = error.status
            return { error: error.message }
          }
          throw error
        }
      },
      {
        params: t.Object({
          source: t.String({ description: 'Tile source with a `.json` suffix: one name (`basemap.json`), a bundle (`detail.json`), a Martin composite (`buildings_3d,parking_areas.json`), or `landmarks.json`' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'TileJSON for a tile source',
          description:
            'A [TileJSON 3.0.0](https://github.com/mapbox/tilejson-spec/tree/master/3.0.0) document for a source or bundle: its zoom range, bounds, `vector_layers`, the `attribution` its data requires, and a `tiles` URL template on this API. Point a MapLibre `vector` source\'s `url` at it and the attribution control fills itself in.\n\n' +
            'If the request carried its key as `?api_key=`, the tile URL carries the same key, so a map library can fetch tiles with no further setup. A key sent as a Bearer header is never written into the document; a client that authenticates by header adds the key to tile requests itself (MapLibre\'s `transformRequest`).\n\n' +
            'Needs a key with the `tiles` scope and costs no credits.',
        },
      },
    )
    .get(
      '/:source/:z/:x/:y',
      async ({ params, query, headers, set }) => {
        const { source, z, x, y } = params

        if (!SOURCE_RE.test(source) || !Z_RE.test(z) || !XY_RE.test(x) || !Y_RE.test(y)) {
          set.status = 400
          return { error: 'Invalid tile source or coordinates' }
        }

        // A bundle name stands in for a comma-joined Martin composite; every
        // other source passes through as itself. See config/tile-bundles.ts.
        const martinSource = resolveTileBundle(source)

        const martinUrl = `${getMartinUrl()}/${martinSource}/${z}/${x}/${y}`
        const zoom = Number(z)
        // Deck meshes ride in the tile they are drawn with, for a client that asks: see lib/bridge-mesh/tile-pieces.ts.
        const withDecks =
          query.decks === '1' && zoom >= DECK_TILE_ZOOMS.min && zoom <= DECK_TILE_ZOOMS.max && martinSource.split(',').includes('bridge_decks')
        const preferred = negotiateEncoding(headers['accept-encoding'])

        // Ask Martin for the caller's best encoding when we can forward it
        // untouched: Martin returns br for PostGIS layers and pre-gzipped bytes
        // for PMTiles, and either passes straight through with 0 ms API CPU.
        // When decks must be spliced in, ask Martin for identity so neither
        // Martin nor the API wastes CPU compressing and decompressing the MVT
        // across the local Docker bridge before splicing field 20.
        const upstreamAccept = withDecks
          ? 'identity'
          : preferred === 'br'
            ? 'br, gzip'
            : preferred === 'gzip'
              ? 'gzip'
              : 'identity'

        const response = await fetchTile(martinUrl, { acceptEncoding: upstreamAccept })

        if (!response.ok) {
          set.status = response.status
          return { error: `Tile fetch failed: ${response.statusText}` }
        }

        // Preserve empty 204 tiles from Martin rather than wrapping zero bytes
        // in a 20-byte gzip/brotli header and returning 200 OK.
        if (response.status === 204 && !withDecks) {
          return new Response(null, {
            status: 204,
            headers: {
              'cache-control': EMPTY_TILE_CACHE_CONTROL,
              [CORS]: '*',
              vary: VARY,
            },
          })
        }

        const raw = new Uint8Array(await response.arrayBuffer())
        if (raw.byteLength === 0 && !withDecks) {
          return new Response(null, {
            status: 204,
            headers: {
              'cache-control': EMPTY_TILE_CACHE_CONTROL,
              [CORS]: '*',
              vary: VARY,
            },
          })
        }

        set.headers['content-type'] =
          response.headers.get('content-type') || 'application/x-protobuf'
        // Tiles change only on an import, so a day is a safe TTL — and a week
        // of stale-while-revalidate means the tile after expiry is served from
        // the edge while it refreshes behind the request, rather than making a
        // user wait out the full origin round trip for a byte-identical tile.
        set.headers['cache-control'] = TILE_CACHE_CONTROL
        set.headers['access-control-allow-origin'] = '*'

        /**
         * Forward Martin's br or gzip untouched whenever nothing has to change
         * and the caller accepts what Martin sent.
         *
         * Gzip is still recognised by its magic bytes (an MVT opens with 0x1a),
         * while Brotli is read from Martin's Content-Encoding header (Brotli
         * has no fixed magic number, and Bun keeps the header when
         * `decompress: false`).
         *
         * Vary on every answer, because the bytes differ by Accept-Encoding and
         * a shared cache must not hand an encoded tile to a client that cannot
         * read it.
         */
        set.headers['vary'] = VARY
        const arrived: ContentEncoding | null =
          raw[0] === 0x1f && raw[1] === 0x8b
            ? 'gzip'
            : response.headers.get('content-encoding')?.toLowerCase().trim() === 'br'
              ? 'br'
              : null

        let sent: Uint8Array
        let sentEncoding: ContentEncoding | null
        if (!withDecks && arrived && acceptsEncoding(headers['accept-encoding'], arrived)) {
          sent = raw
          sentEncoding = arrived
        } else {
          let body = arrived ? decompressBytes(raw, arrived) : raw
          if (withDecks) {
            let decks: DeckTile
            try {
              decks = await deckTile(zoom, Number(x), Number(y.replace(/\..*$/, '')))
            } catch (error) {
              console.warn(`[deck tiles] ${z}/${x}/${y}:`, error)
              decks = { bytes: encodeDeckTile([], ['*']), complete: false }
            }
            body = withDeckField(body, decks.bytes)
            // A tile missing some of its decks must not stand in for the whole one in any cache.
            if (!decks.complete) set.headers['cache-control'] = 'no-store'
          }
          sentEncoding = preferred
          sent = sentEncoding ? compressBytes(body, sentEncoding, { brQuality: 4, gzipLevel: 6 }) : body
        }
        if (sentEncoding) set.headers['content-encoding'] = sentEncoding

        // A validator, so a browser or edge holding an expired tile revalidates
        // with a 304 instead of fetching it again. Weak, because it is taken
        // over the encoded bytes.
        const etag = weakEtag(sent)
        set.headers['etag'] = etag
        if (etagMatches(headers['if-none-match'], etag)) {
          set.status = 304
          delete set.headers['content-encoding']
          return null
        }
        return sent
      },
      {
        params: t.Object({
          source: t.String({ description: 'Tile source: one name ("basemap"), a bundle ("detail"), or a Martin composite ("buildings_3d,parking_areas")' }),
          z: t.String({ description: 'Zoom level' }),
          x: t.String({ description: 'Tile X coordinate' }),
          y: t.String({ description: 'Tile Y coordinate' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: 'Vector tile (Martin proxy)',
          description:
            'Proxies Mapbox Vector Tiles from the Martin tile server. Authenticates with an ordinary API key, via Bearer header or `?api_key=` for map libraries that cannot set headers.\n\nWith `?decks=1`, a tile at zoom 14–16 that includes `bridge_decks` also carries the 3D bridge deck meshes drawn over it, cut to the tile, in protobuf field 20 (skipped by MVT readers).\n\nA `bicycle_ways` feature on a bridge deck or in a tunnel carries an `elevation` property, computed at import: its heights along that stretch, for drawing it in 3D. Runs are separated by `;`; each is comma-separated integer triples: the first `lng×1e7,lat×1e7,decimetres`, each later one the change in `lng×1e7,lat×1e7` from the point before and its own height in decimetres. Heights are metres in the terrain datum, or over the terrain for a run prefixed `~`. Points lie on the feature line; heights are interpolated between the points of a run, and the line is on the ground outside every run.\n\n`cycling_tiles` serves the same `bicycle_ways` layer with every rideable street added from zoom 12, each feature carrying `score`, 0 (avoid) to 100 (anyone would ride it), and `facility`; from zoom 14 the ends of each way are cut into short pieces whose scores step towards the score of the next way.\n\nSeveral sources can be served as one tile, either by naming a bundle (`detail`) or by joining source names with commas (`buildings_3d,parking_areas`). One request carrying five overlays beats five requests carrying one each: a map view is thirty to sixty tiles per source. A member below its own minzoom contributes nothing; the tile 404s only when every member is above its maxzoom.\n\nTiles are compressed with Brotli or gzip for a caller that accepts it and cacheable for a day, with a week of `stale-while-revalidate`. Empty tiles answer `204`, cacheable for an hour. Each carries a weak `ETag`; send it back as `If-None-Match` to get a bodyless `304` while the tile is unchanged.',
        },
      },
    )
}

export const tileRoutes = createTileRoutes()
