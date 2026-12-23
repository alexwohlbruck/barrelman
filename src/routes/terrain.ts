import Elysia, { t } from 'elysia'
import { apiAuthAfter } from '../middleware/api-auth'
import { fittedTile, fittedTiles } from '../services/terrain.service'
import { etagMatches, weakEtag } from '../lib/http-encoding'
import { serverError } from '../lib/errors'
import { EMPTY_TILE_CACHE_CONTROL, tileAuthHandler } from './tiles'

const NUMBER = /^\d{1,8}$/
const Y = /^\d{1,8}(\.webp)?$/
const MAX_ZOOM = 22
const CACHE = 'public, max-age=86400, stale-while-revalidate=604800'
/** The list says which tiles changed, so it is asked for again sooner than they are. */
const LIST_CACHE = 'public, max-age=3600'

/** Elevation tiles fitted to roads, under /tiles and metered as tiles, like the raw roads. */
export function createTerrainRoutes(deps: { tile?: typeof fittedTile; list?: typeof fittedTiles } = {}) {
  const { tile = fittedTile, list = fittedTiles } = deps
  return new Elysia({ prefix: '/tiles/terrain' })
    .onBeforeHandle(tileAuthHandler)
    .onAfterHandle(apiAuthAfter)
    .get('/fitted.json', async ({ set, request }) => {
      try {
        return Response.json({ encoding: 'terrarium', tileSize: 512, tiles: await list() }, { headers: { 'cache-control': LIST_CACHE, 'access-control-allow-origin': '*' } })
      } catch (error) {
        return serverError(request, set, error, 'Terrain list failed')
      }
    }, {
      detail: {
        tags: ['Tiles'],
        summary: 'Elevation tiles fitted to roads',
        description: 'Which elevation tiles this instance has with the ground fitted to the roads of interchanges: `tiles` maps `z/x/y` to the time, in Unix seconds, each last changed. Every other tile is the terrain source\'s own (Mapterhorn), so a map swaps these in and reads the rest from there.',
      },
    })
    .get('/:z/:x/:y', async ({ params, headers, set, request }) => {
      const [z, x, y] = [Number(params.z), Number(params.x), Number(params.y.replace(/\..*$/, ''))]
      if (!NUMBER.test(params.z) || !NUMBER.test(params.x) || !Y.test(params.y) || z > MAX_ZOOM || x >= 2 ** z || y >= 2 ** z) {
        set.status = 400
        return { error: 'Invalid tile coordinates' }
      }
      let bytes: Uint8Array | null
      try {
        bytes = await tile(z, x, y)
      } catch (error) {
        return serverError(request, set, error, 'Terrain tile failed')
      }
      if (!bytes) return new Response(null, { status: 204, headers: { 'cache-control': EMPTY_TILE_CACHE_CONTROL, 'access-control-allow-origin': '*' } })
      const shared = { 'cache-control': CACHE, 'access-control-allow-origin': '*', etag: weakEtag(bytes) }
      if (etagMatches(headers['if-none-match'], shared.etag)) return new Response(null, { status: 304, headers: shared })
      return new Response(bytes as Uint8Array<ArrayBuffer>, { headers: { ...shared, 'content-type': 'image/webp' } })
    }, {
      params: t.Object({
        z: t.String({ description: 'Zoom level', examples: ['14'] }),
        x: t.String({ description: 'Tile X coordinate', examples: ['4824'] }),
        y: t.String({ description: 'Tile Y coordinate', examples: ['6157'] }),
      }),
      detail: {
        tags: ['Tiles'],
        summary: 'Elevation tile fitted to roads',
        description: 'A 512-pixel terrarium elevation tile (`height = red * 256 + green + blue / 256 - 32768`, metres, lossless WebP) whose ground lies just under the roads of an interchange and clear of its bridges. Answers `204` where the ground is unchanged; `/tiles/terrain/fitted.json` lists the tiles there are.',
      },
    })
}

export const terrainRoutes = createTerrainRoutes()
