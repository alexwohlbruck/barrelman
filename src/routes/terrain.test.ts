import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { createTerrainRoutes } from './terrain'

const savedKey = process.env.BARRELMAN_API_KEY
beforeAll(() => { delete process.env.BARRELMAN_API_KEY })
afterAll(() => { if (savedKey !== undefined) process.env.BARRELMAN_API_KEY = savedKey })

const tile = new Uint8Array([1, 2, 3])
const app = createTerrainRoutes({ tile: async (z, x, y) => (z === 14 && x === 5 && y === 6 ? tile : null), list: async () => ({ '14/5/6': 1_700_000_000 }) })
const get = (path: string, headers: Record<string, string> = {}) => app.handle(new Request(`http://localhost/tiles/terrain/${path}`, { headers }))

describe('/tiles/terrain', () => {
  test('serves a fitted tile, once', async () => {
    const res = await get('14/5/6.webp')
    expect([res.status, res.headers.get('content-type')]).toEqual([200, 'image/webp'])
    expect(new Uint8Array(await res.arrayBuffer())).toEqual(tile)
    expect((await get('14/5/6', { 'if-none-match': res.headers.get('etag')! })).status).toBe(304)
  })
  test('has nothing where the ground is unchanged, and refuses what is no tile', async () => {
    expect((await get('14/5/7')).status).toBe(204)
    for (const bad of ['14/x/6', '3/8/0', '30/1/1']) expect((await get(bad)).status).toBe(400)
  })
  test('lists the tiles there are', async () => {
    expect(await (await get('fitted.json')).json()).toEqual({ encoding: 'terrarium', tileSize: 512, tiles: { '14/5/6': 1_700_000_000 } })
  })
})
