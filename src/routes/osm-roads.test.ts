import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { brotliDecompressSync } from 'node:zlib'
import Elysia from 'elysia'
import { RawOsmUnavailable, type RoadTile } from '../services/osm-roads.service'
import { createOsmRoadRoutes } from './osm-roads'
import { createTileRoutes } from './tiles'

const BODY = new Uint8Array(200).fill(7)
const TILE: RoadTile = { bytes: BODY }
const savedKey = process.env.BARRELMAN_API_KEY

beforeEach(() => {
  delete process.env.BARRELMAN_API_KEY
})
afterEach(() => {
  if (savedKey === undefined) delete process.env.BARRELMAN_API_KEY
  else process.env.BARRELMAN_API_KEY = savedKey
})

function app(tile: (z: number, x: number, y: number) => Promise<RoadTile> = async () => TILE) {
  const martin = createTileRoutes({ fetchTile: async () => new Response('martin') })
  return new Elysia().use(martin).use(createOsmRoadRoutes({ tile }))
}
const get = (path: string, headers?: Record<string, string>) => new Request(`http://localhost${path}`, { headers })

describe('GET /tiles/osm_roads/:z/:x/:y', () => {
  test('answers itself rather than through the Martin proxy, compressed and cacheable', async () => {
    const asked: number[][] = []
    const res = await app(async (...at) => (asked.push(at), TILE)).handle(get('/tiles/osm_roads/15/9649/12315', { 'accept-encoding': 'br' }))
    expect(res.status).toBe(200)
    expect(asked).toEqual([[15, 9649, 12315]])
    expect(res.headers.get('content-encoding')).toBe('br')
    expect(res.headers.get('cache-control')).toContain('max-age=86400')
    expect(new Uint8Array(brotliDecompressSync(new Uint8Array(await res.arrayBuffer())))).toEqual(BODY)
  })

  test('revalidates with its ETag', async () => {
    const etag = (await app().handle(get('/tiles/osm_roads/15/1/1'))).headers.get('etag')!
    expect((await app().handle(get('/tiles/osm_roads/15/1/1', { 'if-none-match': etag }))).status).toBe(304)
  })

  test('is 204 with no roads', async () => {
    const res = await app(async () => ({ bytes: new Uint8Array() })).handle(get('/tiles/osm_roads/15/1/1'))
    expect(res.status).toBe(204)
    expect(res.headers.get('cache-control')).toBe('public, max-age=3600')
  })

  test('without its bridge decks a tile is sent, but kept for a minute only', async () => {
    for (const [bytes, status] of [[BODY, 200], [new Uint8Array(), 204]] as const) {
      const res = await app(async () => ({ bytes, withoutDecks: true })).handle(get('/tiles/osm_roads/15/1/1'))
      expect([res.status, res.headers.get('cache-control')]).toEqual([status, 'public, max-age=60'])
    }
  })

  test.each([
    ['/tiles/osm_roads/14/1/1', 404],
    ['/tiles/osm_roads/15/32768/1', 400],
    ['/tiles/osm_roads/15/1/x', 400],
  ])('%s is %i and reads nothing', async (path, status) => {
    let reads = 0
    const res = await app(async () => (reads++, TILE)).handle(get(path))
    expect([res.status, reads]).toEqual([status, 0])
  })

  test('says when the instance keeps no raw OSM, and hides other failures', async () => {
    const unavailable = await app(async () => { throw new RawOsmUnavailable() }).handle(get('/tiles/osm_roads/15/1/1'))
    expect(unavailable.status).toBe(501)
    const failed = await app(async () => { throw new Error('relation "secret" is locked') }).handle(get('/tiles/osm_roads/15/1/1'))
    expect(failed.status).toBe(500)
    expect(await failed.text()).not.toContain('secret')
  })

  test('needs a key once the instance has one', async () => {
    process.env.BARRELMAN_API_KEY = 'service-key'
    let reads = 0
    const guarded = app(async () => (reads++, TILE))
    expect((await guarded.handle(get('/tiles/osm_roads/15/1/1'))).status).toBe(401)
    expect(reads).toBe(0)
    expect((await guarded.handle(get('/tiles/osm_roads/15/1/1', { authorization: 'Bearer service-key' }))).status).toBe(200)
  })
})
