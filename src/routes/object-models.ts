import Elysia, { t } from 'elysia'
import { readFileSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { apiAuthAfter } from '../middleware/api-auth'
import { tileAuthHandler } from './tiles'
import { compressBytes, negotiateEncoding } from '../lib/http-encoding'

const DIRECTORY = join(import.meta.dir, '../../assets/objects')
const PACK_RE = /^objects\.[0-9a-f]{12}\.pack$/

/** The packs shipped with this version. A pack's name carries a hash of its bytes. */
export function objectPacks(directory = DIRECTORY): { current: string | null; names: string[] } {
  try {
    const names = readdirSync(directory).filter((name) => PACK_RE.test(name))
    const { file } = JSON.parse(readFileSync(join(directory, 'current.json'), 'utf8'))
    return { current: names.includes(file) ? file : null, names }
  } catch {
    return { current: null, names: [] }
  }
}

const headers = (cache: string) => ({
  'cache-control': cache,
  'access-control-allow-origin': '*',
  vary: 'Accept-Encoding',
})

/**
 * Models of trees, street furniture, fences and the like, for clients that
 * stand up the objects in the `detail` tiles. One file, since a map needs
 * most of them at once: a little-endian u32 with the length of a JSON index,
 * the index of name → [offset, length], then the GLBs end to end.
 *
 * The pack before the current one stays for a release: a client may have read
 * its name just before an upgrade and ask for it just after.
 *
 * Under /tiles and metered as tiles, like the landmark models.
 */
export function createObjectModelRoutes(directory = DIRECTORY) {
  const { current, names } = objectPacks(directory)
  // The shipped files in at most two encodings, so nothing here grows.
  const compressed = new Map<string, Uint8Array<ArrayBuffer>>()

  return new Elysia({ prefix: '/tiles/objects/models' })
    .onBeforeHandle(tileAuthHandler)
    .onAfterHandle(apiAuthAfter)
    .get(
      '/',
      ({ set }) => {
        Object.assign(set.headers, headers('public, max-age=300'))
        if (current) return { file: current }
        set.status = 404
        set.headers['cache-control'] = 'no-store'
        return { error: 'No object models' }
      },
      {
        detail: {
          tags: ['Tiles'],
          summary: 'Current object model pack',
          description:
            'The name of the current pack of models for the trees, street furniture and lines in the detail tiles, as ' +
            '`{ "file": "objects.<hash>.pack" }`. Fetch it from /tiles/objects/models/{file}.',
        },
      },
    )
    .get(
      '/:file',
      async ({ params, set, request }) => {
        // Compared with the names there are, so a path never reaches the disk.
        const file = names.find((name) => name === params.file)
        if (!file) {
          set.status = 404
          Object.assign(set.headers, headers('no-store'))
          return { error: 'Pack not found' }
        }
        const encoding = negotiateEncoding(request.headers.get('accept-encoding') ?? undefined)
        const sent: Record<string, string> = {
          ...headers('public, max-age=31536000, immutable'),
          'content-type': 'application/octet-stream',
        }
        const pack = Bun.file(join(directory, file))
        if (!encoding) return new Response(pack, { headers: sent })
        let bytes = compressed.get(`${file} ${encoding}`)
        if (!bytes) {
          bytes = compressBytes(new Uint8Array(await pack.arrayBuffer()), encoding, { brQuality: 9, gzipLevel: 9 })
          compressed.set(`${file} ${encoding}`, bytes)
        }
        return new Response(bytes, { headers: { ...sent, 'content-encoding': encoding } })
      },
      {
        params: t.Object({ file: t.String({ description: 'Pack name from /tiles/objects/models' }) }),
        detail: {
          tags: ['Tiles'],
          summary: 'Object model pack',
          description:
            'Models of trees, street furniture, fences and other small objects in one file: a little-endian 32-bit ' +
            'length of a JSON index, the index of name → [offset, length] counted from its end, then the binary glTF ' +
            'files end to end. Models are one unit tall or long unless a client scales them. Names ending in `-far` are ' +
            'cheap versions for distance. Content-addressed and served as immutable.',
        },
      },
    )
}

export const objectModelRoutes = createObjectModelRoutes()
