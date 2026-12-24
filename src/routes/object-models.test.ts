/**
 * /tiles/objects/models: the pack of tree and street furniture models. Read
 * from the file that ships, so a pack that is missing, renamed or cut short
 * fails here and not in a map.
 */
import { afterEach, beforeEach, expect, test } from 'bun:test'
import { createHash } from 'node:crypto'
import Elysia from 'elysia'
import { createObjectModelRoutes, objectPacks } from './object-models'
import { createTileRoutes } from './tiles'

const savedApiKey = process.env.BARRELMAN_API_KEY
beforeEach(() => {
  delete process.env.BARRELMAN_API_KEY
})
afterEach(() => {
  if (savedApiKey === undefined) delete process.env.BARRELMAN_API_KEY
  else process.env.BARRELMAN_API_KEY = savedApiKey
})

// Mounted the way src/index.ts mounts them, ahead of the Martin proxy.
const app = new Elysia()
  .use(createObjectModelRoutes())
  .use(createTileRoutes({ fetchTile: async () => new Response('martin') }))
const get = (path: string, encoding = 'identity') =>
  app.handle(new Request(`http://localhost${path}`, { headers: { 'accept-encoding': encoding } }))

test('names a pack that holds what its name and index say', async () => {
  const current = await get('/tiles/objects/models')
  expect(current.headers.get('access-control-allow-origin')).toBe('*')
  const { file } = await current.json()

  const res = await get(`/tiles/objects/models/${file}`)
  expect(res.headers.get('cache-control')).toContain('immutable')
  expect(res.headers.get('access-control-allow-origin')).toBe('*')
  const bytes = new Uint8Array(await res.arrayBuffer())
  expect(file).toBe(`objects.${createHash('sha256').update(bytes).digest('hex').slice(0, 12)}.pack`)

  const start = 4 + new DataView(bytes.buffer).getUint32(0, true)
  const index: Record<string, [number, number]> = JSON.parse(new TextDecoder().decode(bytes.subarray(4, start)))
  expect(Object.keys(index)).toContain('tree-broadleaf-a-far')
  for (const [offset, length] of Object.values(index)) {
    expect(new TextDecoder().decode(bytes.subarray(start + offset, start + offset + 4))).toBe('glTF')
    expect(start + offset + length).toBeLessThanOrEqual(bytes.length)
  }

  const small = await get(`/tiles/objects/models/${file}`, 'gzip')
  expect(small.headers.get('content-encoding')).toBe('gzip')
  expect(Bun.gunzipSync(new Uint8Array(await small.arrayBuffer()))).toEqual(bytes)
})

test('still serves the pack before the current one', async () => {
  const { current, names } = objectPacks()
  expect(names).toContain(current!)
  for (const name of names) {
    // Twice each way, so that no pack is answered with another's bytes.
    for (const encoding of ['gzip', 'identity', 'gzip']) {
      const res = await get(`/tiles/objects/models/${name}`, encoding)
      expect(res.status).toBe(200)
      const sent = new Uint8Array(await res.arrayBuffer())
      const bytes = encoding === 'gzip' ? Bun.gunzipSync(sent) : sent
      expect(name).toContain(createHash('sha256').update(bytes).digest('hex').slice(0, 12))
    }
  }
})

test('serves no other file', async () => {
  for (const name of ['objects.000000000000.pack', 'current.json', '..%2FLICENSE.md', '%2E%2E%2FLICENSE.md']) {
    const res = await get(`/tiles/objects/models/${name}`)
    expect(res.status).toBe(404)
    expect(res.headers.get('cache-control')).toBe('no-store')
  }
})

test('needs a key where the server has one', async () => {
  process.env.BARRELMAN_API_KEY = 'secret'
  expect((await get('/tiles/objects/models')).status).toBe(401)
})
