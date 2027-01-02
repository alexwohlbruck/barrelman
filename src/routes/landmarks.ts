import Elysia, { t } from 'elysia'
import { apiAuthAfter } from '../middleware/api-auth'
import { tileAuthHandler } from './tiles'
import { landmarkTile, modelPath } from '../services/landmarks.service'
import {
  compressBytes,
  etagMatches,
  negotiateEncoding,
  weakEtag,
  type ContentEncoding,
} from '../lib/http-encoding'

const Z_RE = /^\d{1,2}$/
const XY_RE = /^\d{1,10}$/
const Y_RE = /^\d{1,10}(\.[A-Za-z0-9]+)?$/

const CORS = 'access-control-allow-origin'
const VARY = 'Accept-Encoding'

/**
 * Compressed models by `encoding:name`. Names are content-addressed, so an
 * entry is never stale; the cap only bounds memory. Brotli-9 shrinks real GLBs
 * ~19.5% further than gzip-9 (and ~77.6% vs raw) with zero per-hit CPU.
 */
const compressedModels = new Map<string, Uint8Array<ArrayBuffer>>()
const MODEL_CACHE_BYTES = 64 * 1024 * 1024
let compressedModelBytes = 0

async function compressedModel(name: string, path: string, encoding: ContentEncoding): Promise<Uint8Array<ArrayBuffer>> {
  const key = `${encoding}:${name}`
  const hit = compressedModels.get(key)
  if (hit) return hit
  const raw = new Uint8Array(await Bun.file(path).arrayBuffer())
  const bytes = compressBytes(raw, encoding, { brQuality: 9, gzipLevel: 9 })
  if (compressedModelBytes + bytes.length > MODEL_CACHE_BYTES) {
    compressedModels.clear()
    compressedModelBytes = 0
  }
  compressedModels.set(key, bytes)
  compressedModelBytes += bytes.length
  return bytes
}

/**
 * Placement tiles are a few hundred bytes and change whenever the catalog
 * does — a new model is a new file name inside them — so they are kept
 * briefly, unlike the immutable models they point at. No
 * stale-while-revalidate: it let a browser keep showing a tile from before a
 * landmark was added for an hour, and a tile this small is cheap to refetch.
 */
const TILE_CACHE = 'public, max-age=60'

/**
 * 3D landmarks, as a tile layer plus the models it points at.
 *
 * Under /tiles, and metered as tiles: a map pulls both on the same terms as
 * the rest of its sources. Registered as its own instance, but the static
 * `landmarks` segment outranks the Martin proxy's `/:source`, so the two
 * never compete for a path.
 */
export function createLandmarkRoutes(
  deps: {
    tile?: (z: number, x: number, y: number) => Promise<Uint8Array>
    modelPath?: (name: string) => string | null | Promise<string | null>
  } = {},
) {
  const tile = deps.tile ?? landmarkTile
  const pathFor = deps.modelPath ?? modelPath

  return new Elysia({ prefix: '/tiles/landmarks' })
    .onBeforeHandle(tileAuthHandler)
    .onAfterHandle(apiAuthAfter)
    .get(
      '/:z/:x/:y',
      async ({ params, headers, set }) => {
        const { z, x, y } = params
        if (!Z_RE.test(z) || !XY_RE.test(x) || !Y_RE.test(y)) {
          set.status = 400
          return { error: 'Invalid tile coordinates' }
        }
        const bytes = await tile(Number(z), Number(x), Number(y.replace(/\.[A-Za-z0-9]+$/, '')))
        // An empty tile is the common answer — most of the world has no
        // landmark — and 204 is how MapLibre is told so without logging it.
        if (!bytes.length) {
          return new Response(null, {
            status: 204,
            headers: { 'cache-control': TILE_CACHE, [CORS]: '*', vary: VARY },
          })
        }
        const encoding = negotiateEncoding(headers['accept-encoding'])
        const sent = encoding ? compressBytes(bytes, encoding, { brQuality: 5, gzipLevel: 6 }) : bytes
        const etag = weakEtag(sent)
        if (etagMatches(headers['if-none-match'], etag)) {
          return new Response(null, {
            status: 304,
            headers: { 'cache-control': TILE_CACHE, [CORS]: '*', vary: VARY, etag },
          })
        }
        const resHeaders: Record<string, string> = {
          'content-type': 'application/x-protobuf',
          'cache-control': TILE_CACHE,
          [CORS]: '*',
          vary: VARY,
          etag,
        }
        if (encoding) resHeaders['content-encoding'] = encoding
        return new Response(sent as Uint8Array<ArrayBuffer>, { headers: resHeaders })
      },
      {
        params: t.Object({
          z: t.String({ description: 'Zoom level' }),
          x: t.String({ description: 'Tile X coordinate' }),
          y: t.String({ description: 'Tile Y coordinate (optionally suffixed, e.g. "42.mvt")' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: '3D landmark placements',
          description:
            'Vector tile with one layer, `landmarks`: a point per 3D landmark whose model overhangs the tile. ' +
            'Landmarks come from Barrelman\'s own dataset and the Open Landmarks dataset; where both model one ' +
            'building only the higher-priority source\'s is sent. Properties: `id`, `name`, `source` ' +
            '(`barrelman` or `openlandmarks`), `model` (a file name under /tiles/landmarks/models), `detail` and ' +
            '`detailzoom` (a finer model to switch to from that zoom, where there is one), `entrances` (JSON ' +
            '[[x,y,z],…] in model axes: lit entrances to glow at night), `opening` (only on a landmark that ' +
            'goes below the ground: the ground a client may leave out, as rings `x z x z …` in metres in ' +
            'model axes, parted by `;`, a ring inside another being a hole in it) and `below` (the model to ' +
            'draw instead of `model` and `detail` while that ground is left out; a client that keeps its ' +
            'ground ignores both), `bearing` (degrees ' +
            'clockwise from north), `scale`, `elevation` (metres, signed: how far to raise the model, or sink ' +
            'it when negative, from where the client stands it on its ground; apply it after grounding the ' +
            'model, as a rigid offset, and hide what ends up below the ground; 0 for most landmarks), ' +
            '`fillholes` (true only where the terrain has a hole under the model that is not there, its survey ' +
            'having caught the site still dug out; a client drawing terrain fills it from the ground just ' +
            'outside before standing the model there), ' +
            '`height` (metres the model reaches above its ground, elevation included), `minzoom`, `wikidata`, ' +
            '`attribution` (a credit to show while the model is drawn, where its licence asks for one), and ' +
            '`replaces` — space-separated OSM refs (`way/5013364`) of the buildings and building parts the ' +
            'model stands in for, which a client should stop extruding. Empty below zoom 12, and 204 where ' +
            'there are no landmarks.',
        },
      },
    )
    .get(
      '/models/:file',
      async ({ params, set, request }) => {
        const path = await pathFor(params.file)
        const file = path ? Bun.file(path) : null
        if (!path || !file || !(await file.exists())) {
          // A miss can be a model an import is about to publish, and the
          // model's URL is otherwise cached for a year: a CDN holding on to
          // the 404 would hide it long after it exists.
          set.status = 404
          set.headers['cache-control'] = 'no-store'
          return { error: 'Model not found' }
        }
        const encoding = negotiateEncoding(request.headers.get('accept-encoding') ?? undefined)
        if (encoding) {
          return new Response(await compressedModel(params.file, path, encoding), {
            headers: {
              'content-type': 'model/gltf-binary',
              'content-encoding': encoding,
              vary: VARY,
              'cache-control': 'public, max-age=31536000, immutable',
              [CORS]: '*',
            },
          })
        }
        // The name carries a content hash, so a URL never changes meaning and
        // can be cached for good. Elysia drops the type Bun.file() would infer
        // when a bare Response is returned, so it is set explicitly.
        return new Response(file, {
          headers: {
            'content-type': 'model/gltf-binary',
            vary: VARY,
            'cache-control': 'public, max-age=31536000, immutable',
            [CORS]: '*',
          },
        })
      },
      {
        params: t.Object({
          file: t.String({ description: 'Model file name from a landmark tile, e.g. "eiffel-tower.3fa9c2d1e0b4.glb"' }),
        }),
        detail: {
          tags: ['Tiles'],
          summary: '3D landmark model',
          description:
            'A landmark model as binary glTF. Y up, -Z north, +X east, in metres, with the origin at the ' +
            'landmark\'s anchor on the ground — place it with the tile feature\'s position, `bearing`, ' +
            '`scale` and `elevation` and nothing else. Names are content-addressed and served as immutable, compressed with Brotli or gzip when the ' +
            'client accepts it. Materials named `window*` (glowing where a painted texture\'s alpha is 0), ' +
            '`glass` and `entrance` follow the Open Landmarks lighting convention.',
        },
      },
    )
}

export const landmarkRoutes = createLandmarkRoutes()
