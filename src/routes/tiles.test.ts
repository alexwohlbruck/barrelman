/**
 * HTTP-layer tests for the /tiles endpoint.
 *
 * Uses the createTileRoutes() factory with a mock tile fetcher to avoid
 * hitting the real Martin tile server. Tests cover:
 *   - Tile proxy: successful fetch, Martin errors, network failures
 *   - Response headers: content-type, cache-control, CORS
 *   - Auth: the ordinary metered guard, same as every other endpoint
 *   - Auth: fall-through to the metered guard, and open access when nothing
 *     is configured at all
 */

import { describe, test, expect, mock, beforeEach, afterEach, beforeAll, afterAll } from 'bun:test'
import { mkdtempSync, mkdirSync, writeFileSync, rmSync, utimesSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import Elysia from 'elysia'
import { CORS_OPTIONS } from '../lib/cors'
import { cors } from '@elysiajs/cors'
import { brotliCompressSync, brotliDecompressSync } from 'node:zlib'
import { createTileRoutes, tileUnits, type TileFetcher } from './tiles'
import { TILE_BUNDLES, tileSourceCount } from '../config/tile-bundles'
import { TILE_BUNDLE_CREDITS } from '../billing/plans'
import { tileAttribution } from '../config/tile-attribution'
import { serverOrigin } from '../config/accounts.config'

// ── Helpers ──────────────────────────────────────────────────────────────────

const BASE = 'http://localhost'

function get(path: string, headers?: Record<string, string>) {
  return new Request(`${BASE}${path}`, { headers })
}

async function json(res: Response) {
  return res.json()
}

// ── Setup / Teardown ─────────────────────────────────────────────────────────

const savedApiKey = process.env.BARRELMAN_API_KEY
const savedMartinUrl = process.env.MARTIN_URL

beforeEach(() => {
  // Default: no auth configured at all, which is what the metered guard reads
  // as local development. bun loads the service key from .env, so it has to be
  // cleared explicitly.
  delete process.env.BARRELMAN_API_KEY
  // Set a predictable Martin URL for assertions
  process.env.MARTIN_URL = 'http://mock-martin:3000'
})

afterEach(() => {
  if (savedApiKey === undefined) {
    delete process.env.BARRELMAN_API_KEY
  } else {
    process.env.BARRELMAN_API_KEY = savedApiKey
  }
  if (savedMartinUrl === undefined) {
    delete process.env.MARTIN_URL
  } else {
    process.env.MARTIN_URL = savedMartinUrl
  }
})

// ── Tile proxy ───────────────────────────────────────────────────────────────

describe('GET /tiles/:source/:z/:x/:y', () => {
  test('proxies tile request to Martin and returns protobuf body', async () => {
    const tileData = new Uint8Array([0x1a, 0x03, 0x78, 0x79, 0x7a])
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(tileData, {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/bicycle_ways/12/1234/2345'))

    expect(res.status).toBe(200)
    expect(mockFetch).toHaveBeenCalledTimes(1)

    // Verify the URL passed to the fetcher
    const calledUrl = mockFetch.mock.calls[0][0]
    expect(calledUrl).toBe('http://mock-martin:3000/bicycle_ways/12/1234/2345')

    // Verify response body is forwarded
    const body = new Uint8Array(await res.arrayBuffer())
    expect(body).toEqual(tileData)
  })

  test('compresses an uncompressed upstream tile with br when accepted, and gzip for gzip-only callers', async () => {
    const tileData = new Uint8Array(4096).fill(0x42)
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(tileData, { status: 200, headers: { 'content-type': 'application/x-protobuf' } }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const brRes = await app.handle(
      get('/tiles/basemap/10/500/300', { 'accept-encoding': 'gzip, deflate, br' }),
    )
    expect(brRes.headers.get('content-encoding')).toBe('br')
    expect(brRes.headers.get('vary')).toBe('Accept-Encoding')
    const brSent = new Uint8Array(await brRes.arrayBuffer())
    expect(brSent.byteLength).toBeLessThan(tileData.byteLength)
    expect(new Uint8Array(brotliDecompressSync(brSent))).toEqual(tileData)

    const gzRes = await app.handle(
      get('/tiles/basemap/10/500/300', { 'accept-encoding': 'gzip' }),
    )
    expect(gzRes.headers.get('content-encoding')).toBe('gzip')
    expect(new Uint8Array(Bun.gunzipSync(new Uint8Array(await gzRes.arrayBuffer())))).toEqual(tileData)
  })

  test('sends the tile uncompressed to a caller that did not ask', async () => {
    const tileData = new Uint8Array([0x1a, 0x03, 0x78, 0x79, 0x7a])
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(tileData, { status: 200, headers: { 'content-type': 'application/x-protobuf' } }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/10/500/300'))

    expect(res.headers.get('content-encoding')).toBeNull()
    expect(new Uint8Array(await res.arrayBuffer())).toEqual(tileData)
  })

  test("forwards Martin's gzip byte for byte rather than recompressing, even when br is accepted", async () => {
    const zipped = Bun.gzipSync(new Uint8Array(4096).fill(0x1a))
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(zipped, { status: 200, headers: { 'content-type': 'application/x-protobuf' } }),
    )
    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/10/500/300', { 'accept-encoding': 'gzip, deflate, br' }))

    expect(res.headers.get('content-encoding')).toBe('gzip')
    expect(new Uint8Array(await res.arrayBuffer())).toEqual(zipped)
  })

  test("forwards Martin's brotli byte for byte and decodes it when caller only accepts gzip", async () => {
    const tileData = new Uint8Array(4096).fill(0x1a)
    const brotlied = new Uint8Array(brotliCompressSync(tileData))
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(brotlied, {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf', 'content-encoding': 'br' },
      }),
    )
    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))

    const pass = await app.handle(get('/tiles/detail/14/4825/6156', { 'accept-encoding': 'gzip, br' }))
    expect(pass.headers.get('content-encoding')).toBe('br')
    expect(new Uint8Array(await pass.arrayBuffer())).toEqual(brotlied)
    expect(mockFetch.mock.calls[0][1]).toEqual({ acceptEncoding: 'br, gzip' })

    const fallback = await app.handle(get('/tiles/detail/14/4825/6156', { 'accept-encoding': 'gzip' }))
    expect(fallback.headers.get('content-encoding')).toBe('gzip')
    expect(new Uint8Array(Bun.gunzipSync(new Uint8Array(await fallback.arrayBuffer())))).toEqual(tileData)
  })

  test('preserves empty 204 responses from Martin instead of gzipping zero bytes into 200', async () => {
    const mockFetch = mock<TileFetcher>(async () => new Response(null, { status: 204 }))
    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/detail/14/1/1', { 'accept-encoding': 'gzip, br' }))

    expect(res.status).toBe(204)
    expect(res.headers.get('content-encoding')).toBeNull()
    expect(res.headers.get('vary')).toBe('Accept-Encoding')
    // Shorter than a tile with features: an import may fill it.
    expect(res.headers.get('cache-control')).toBe('public, max-age=3600')
    expect((await res.arrayBuffer()).byteLength).toBe(0)
  })

  test("unzips Martin's gzip for a caller that cannot read it", async () => {
    const tileData = new Uint8Array(4096).fill(0x1a)
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(Bun.gzipSync(tileData), { status: 200, headers: { 'content-type': 'application/x-protobuf' } }),
    )
    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/10/500/300'))

    expect(res.headers.get('content-encoding')).toBeNull()
    expect(res.headers.get('vary')).toBe('Accept-Encoding')
    expect(new Uint8Array(await res.arrayBuffer())).toEqual(tileData)
  })

  test('revalidates an unchanged tile with a 304 and no body', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(new Uint8Array([0x1a, 0x01, 0x02]), { status: 200, headers: { 'content-type': 'application/x-protobuf' } }),
    )
    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const first = await app.handle(get('/tiles/basemap/10/500/300'))
    const etag = first.headers.get('etag')
    expect(etag).toMatch(/^W\/"/)

    const again = await app.handle(get('/tiles/basemap/10/500/300', { 'if-none-match': etag! }))
    expect(again.status).toBe(304)
    expect((await again.arrayBuffer()).byteLength).toBe(0)

    const other = await app.handle(get('/tiles/basemap/10/500/300', { 'if-none-match': 'W/"nope"' }))
    expect(other.status).toBe(200)
  })

  // `gzip;q=0` is the one case a substring match gets backwards.
  test('honours gzip;q=0 as a refusal', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(new Uint8Array(2048), { status: 200 }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/10/500/300', { 'accept-encoding': 'gzip;q=0' }))

    expect(res.headers.get('content-encoding')).toBeNull()
  })

  test('sets correct response headers (content-type, cache-control, CORS)', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response('tile-data', {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/10/500/300'))

    expect(res.headers.get('content-type')).toBe('application/x-protobuf')
    expect(res.headers.get('cache-control')).toBe(
      'public, max-age=86400, stale-while-revalidate=604800',
    )
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
  })

  test('defaults content-type to application/x-protobuf when Martin omits it', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response('tile-data', { status: 200 }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/10/500/300'))

    expect(res.headers.get('content-type')).toBe('application/x-protobuf')
  })

  test('returns Martin error status when tile fetch fails', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response('Not Found', { status: 404, statusText: 'Not Found' }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/nonexistent/1/0/0'))

    expect(res.status).toBe(404)
    const body = await json(res)
    expect(body.error).toContain('Tile fetch failed')
  })

  test('returns 500 when Martin returns server error', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response('Internal Error', { status: 500, statusText: 'Internal Server Error' }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap/5/10/10'))

    expect(res.status).toBe(500)
    const body = await json(res)
    expect(body.error).toContain('Internal Server Error')
  })

  test('handles composite source names (comma-separated)', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response('tile-data', {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/basemap,parchment_pois/14/4500/6500'))

    expect(res.status).toBe(200)
    const calledUrl = mockFetch.mock.calls[0][0]
    expect(calledUrl).toContain('basemap,parchment_pois')
  })
})

// ── Tile auth ────────────────────────────────────────────────────────────────

describe('tile bundles', () => {
  /**
   * The whole point of a bundle: the client says one tidy name and Martin is
   * addressed with the composite behind it. If this mapping breaks, the client
   * gets a 404 from Martin for a source that does not exist.
   */
  test('resolves a bundle name to its Martin composite', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(new Uint8Array([0x1a]), {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/detail/14/4825/6156'))

    expect(res.status).toBe(200)
    expect(mockFetch.mock.calls[0][0]).toBe(
      'http://mock-martin:3000/buildings_3d,parking_areas,bicycle_ways,street_trees,tree_rows,coaster_tracks,sport_pitches,object_lines,road_surfaces,road_markings,road_glyphs,bridge_decks,object_areas,golf_features,ski_features,sport_tracks,woods,fixtures,campus_labels,campus_areas,airfields,raceways/14/4825/6156',
    )
  })

  /**
   * `street_furniture` is minzoom 17 upstream, so it can contribute nothing to
   * a bundle a client reads at z≤16 — and including it would take furniture
   * off the map rather than speed it up. Asserted so the reasoning in
   * config/tile-bundles.ts cannot quietly rot.
   */
  test('the detail bundle excludes street_furniture', () => {
    expect(TILE_BUNDLES.detail).not.toContain('street_furniture')
  })

  test('leaves an ordinary source name alone', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(new Uint8Array([0x1a]), {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    await app.handle(get('/tiles/basemap/10/500/300'))

    expect(mockFetch.mock.calls[0][0]).toBe('http://mock-martin:3000/basemap/10/500/300')
  })

  /** Martin's own comma syntax stays usable; the bundle is a convenience. */
  test('passes a raw composite through untouched', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(new Uint8Array([0x1a]), {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    await app.handle(get('/tiles/buildings_3d,parking_areas/14/4825/6156'))

    expect(mockFetch.mock.calls[0][0]).toBe(
      'http://mock-martin:3000/buildings_3d,parking_areas/14/4825/6156',
    )
  })

  test('tiles carry stale-while-revalidate so an expiry is not a cold wait', async () => {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response(new Uint8Array([0x1a]), {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )

    const app = new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
    const res = await app.handle(get('/tiles/detail/14/4825/6156'))

    expect(res.headers.get('cache-control')).toBe(
      'public, max-age=86400, stale-while-revalidate=604800',
    )
  })
})

describe('tile auth', () => {
  function makeTileApp() {
    const mockFetch = mock<TileFetcher>(async () =>
      new Response('tile-data', {
        status: 200,
        headers: { 'content-type': 'application/x-protobuf' },
      }),
    )
    return new Elysia().use(createTileRoutes({ fetchTile: mockFetch }))
  }

  /**
   * Tiles now go through the ordinary metered guard, which treats "no service
   * key configured" as local development and lets anonymous callers through.
   * That is the same rule every other endpoint follows; the dedicated tile
   * credential that used to sit in front of this is gone, so tile traffic is
   * metered and attributable like everything else.
   */
  test('open in development, when no service key is configured', async () => {
    const saved = process.env.BARRELMAN_API_KEY
    delete process.env.BARRELMAN_API_KEY
    try {
      const res = await makeTileApp().handle(get('/tiles/basemap/10/500/300'))
      expect(res.status).toBe(200)
    } finally {
      if (saved !== undefined) process.env.BARRELMAN_API_KEY = saved
    }
  })

  test('refuses an anonymous caller once a service key is configured', async () => {
    const saved = process.env.BARRELMAN_API_KEY
    process.env.BARRELMAN_API_KEY = 'svc_secret'
    try {
      const res = await makeTileApp().handle(get('/tiles/basemap/10/500/300'))
      expect(res.status).toBe(401)
    } finally {
      if (saved === undefined) delete process.env.BARRELMAN_API_KEY
      else process.env.BARRELMAN_API_KEY = saved
    }
  })

  test('accepts the service key as a Bearer token', async () => {
    const saved = process.env.BARRELMAN_API_KEY
    process.env.BARRELMAN_API_KEY = 'svc_secret'
    try {
      const res = await makeTileApp().handle(
        get('/tiles/basemap/10/500/300', { Authorization: 'Bearer svc_secret' }),
      )
      expect(res.status).toBe(200)
    } finally {
      if (saved === undefined) delete process.env.BARRELMAN_API_KEY
      else process.env.BARRELMAN_API_KEY = saved
    }
  })
})

// ── Path validation ──────────────────────────────────────────────────────────

describe('tile path validation', () => {
  /**
   * The four segments are concatenated into the upstream Martin URL. Left
   * unchecked, `..` walks out of the tile path and reaches Martin's catalog and
   * per-source metadata — republished through a route the caller is being
   * metered for. The assertion is that nothing is fetched at all, not merely
   * that the response is an error.
   */
  const REJECTED = [
    ['traversal in source', '/tiles/..%2F..%2Fcatalog/1/2/3'],
    ['traversal in y', '/tiles/basemap/1/2/..%2F..%2Fcatalog'],
    ['dot segment as source', '/tiles/../1/2/3'],
    ['query smuggled into y', '/tiles/basemap/1/2/3%3Ffoo%3Dbar'],
    ['non-numeric zoom', '/tiles/basemap/abc/2/3'],
    ['zoom out of range', '/tiles/basemap/999/2/3'],
    ['space in source', '/tiles/basemap%20x/1/2/3'],
  ] as const

  for (const [label, path] of REJECTED) {
    test(`rejects ${label} without calling Martin`, async () => {
      const fetchTile = mock<TileFetcher>(async () => new Response('nope'))
      const app = new Elysia().use(createTileRoutes({ fetchTile }))

      const res = await app.handle(get(path))

      // Some of these never reach the handler at all — `/tiles/../1/2/3` is
      // normalised by the router into a path with no matching route, so it 404s
      // rather than 400s. Either way the request must not reach Martin, which
      // is what is actually being asserted.
      expect(res.status).toBeGreaterThanOrEqual(400)
      expect(fetchTile).not.toHaveBeenCalled()
    })
  }

  test('still allows the shapes real clients send', async () => {
    // Comma-joined sources, deep zoom (x/y run to 2^z - 1), and the `.pbf`
    // suffix some map libraries append.
    const accepted = [
      '/tiles/basemap/0/0/0',
      '/tiles/basemap,parchment_pois/14/4823/6160',
      '/tiles/basemap/22/4194303/4194303',
      '/tiles/basemap/14/4823/6160.pbf',
      '/tiles/some_source-2/10/500/300',
    ]

    for (const path of accepted) {
      const fetchTile = mock<TileFetcher>(async () => new Response('tile'))
      const app = new Elysia().use(createTileRoutes({ fetchTile }))

      const res = await app.handle(get(path))

      expect(res.status).toBe(200)
      expect(fetchTile).toHaveBeenCalledTimes(1)
    }
  })
})

// ── Portolan static tiles ────────────────────────────────────────────────────

describe('portolan tile routes', () => {
  /**
   * Portolan tiles are static files, not a Martin proxy: the routes read a
   * pyramid directory written by `portolan sync`. The fixture mirrors its
   * layout — <dir>/index.json, <dir>/<feed>/tiles.json, <dir>/<feed>/z/x/y.mvt.
   */
  let dir: string
  const TILE_BYTES = new Uint8Array([0x1a, 0x03, 0x78, 0x79, 0x7a])

  beforeAll(() => {
    dir = mkdtempSync(join(tmpdir(), 'portolan-tiles-'))
    writeFileSync(
      join(dir, 'index.json'),
      JSON.stringify([{ feed: 'embark', name: 'EMBARK', bounds: [-97.6, 35.4, -97.5, 35.5], maxzoom: 18 }]),
    )
    mkdirSync(join(dir, 'embark', '8', '66'), { recursive: true })
    writeFileSync(
      join(dir, 'embark', 'tiles.json'),
      JSON.stringify({
        tilejson: '3.0.0',
        name: 'embark',
        tiles: ['{z}/{x}/{y}.mvt'],
        minzoom: 0,
        maxzoom: 18,
        bounds: [-97.6, 35.4, -97.5, 35.5],
        vector_layers: [{ id: 'ribbons', minzoom: 0, maxzoom: 18 }],
      }),
    )
    writeFileSync(join(dir, 'embark', '8', '66', '100.mvt'), TILE_BYTES)
    writeFileSync(
      join(dir, 'embark', 'style.json'),
      JSON.stringify({ feed: 'embark', colors: { '40X': '#0f4d92' } }),
    )
    writeFileSync(
      join(dir, 'embark', 'routes.json'),
      JSON.stringify({
        '40X': { label: '40X', color: '0f4d92', mode: 'bus' },
        'f3:2': { label: '2', color: 'D82233', shape: 'notch', mode: 'metro' },
      }),
    )
    writeFileSync(
      join(dir, 'embark', 'stops.json'),
      JSON.stringify({
        'f-9vg-embark:1234': 'node/597928315',
        'f-9vg-embark:5678': 'way/907193903',
      }),
    )
  })

  afterAll(() => {
    rmSync(dir, { recursive: true, force: true })
  })

  function makeApp(tilesDir = dir) {
    // fetchTile mocked so a route mismatch that falls into the Martin proxy
    // fails loudly instead of hitting the network.
    const fetchTile = mock<TileFetcher>(async () => new Response('martin', { status: 200 }))
    return { app: new Elysia().use(createTileRoutes({ fetchTile, portolanTilesDir: tilesDir })), fetchTile }
  }

  test('serves the global index verbatim with json headers', async () => {
    const { app, fetchTile } = makeApp()
    const res = await app.handle(get('/tiles/portolan/index.json'))

    expect(res.status).toBe(200)
    expect(res.headers.get('content-type')).toContain('application/json')
    expect(res.headers.get('cache-control')).toBe('public, max-age=60')
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
    const body = await res.json()
    expect(body[0].feed).toBe('embark')
    expect(fetchTile).not.toHaveBeenCalled()
  })

  test('rewrites the tiles.json template to the public route', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/tiles.json'))

    expect(res.status).toBe(200)
    const body = await res.json()
    // The on-disk template is relative to the pyramid dir and useless to a
    // client; it must come back pointing at this API.
    expect(body.tiles).toEqual(['/tiles/portolan/embark/{z}/{x}/{y}.mvt'])
    // …while everything else survives untouched.
    expect(body.vector_layers[0].id).toBe('ribbons')
    expect(body.maxzoom).toBe(18)
    expect(res.headers.get('cache-control')).toBe('public, max-age=60')
  })

  test('serves the style manifest verbatim', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/style.json'))

    expect(res.status).toBe(200)
    expect(res.headers.get('content-type')).toContain('application/json')
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
    const body = await res.json()
    expect(body.colors['40X']).toBe('#0f4d92')
  })

  test('serves the route index, bullet styles and all', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/routes.json'))

    expect(res.status).toBe(200)
    expect(res.headers.get('content-type')).toContain('application/json')
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
    const body = await res.json()
    // the curated outline is the whole point: a panel cannot re-derive it
    expect(body['f3:2'].shape).toBe('notch')
    // …and the ids are the TILES' ids, prefixes included
    expect(Object.keys(body)).toContain('f3:2')
  })

  test('serves the stop index, so a caller can name the OSM object a stop is', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/stops.json'))

    expect(res.status).toBe(200)
    expect(res.headers.get('content-type')).toContain('application/json')
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
    const body = await res.json()
    // Keyed by the onestop-qualified pair, because a bare stop_id is only
    // unique within its own feed.
    expect(body['f-9vg-embark:1234']).toBe('node/597928315')
    // Ways are as valid an answer as nodes — plenty of stations are areas.
    expect(body['f-9vg-embark:5678']).toBe('way/907193903')
  })

  test('404s a stop index for an unknown feed, 400s a bad name', async () => {
    const { app } = makeApp()
    // A feed built before the index existed publishes no stops.json, and the
    // client treats the 404 as "fall back", not as an error.
    expect((await app.handle(get('/tiles/portolan/nope/stops.json'))).status).toBe(404)
    expect((await app.handle(get('/tiles/portolan/..%2Fetc/stops.json'))).status).toBe(400)
  })

  test('404s a route index for an unknown feed, 400s a bad name', async () => {
    const { app } = makeApp()
    expect((await app.handle(get('/tiles/portolan/nope/routes.json'))).status).toBe(404)
    expect((await app.handle(get('/tiles/portolan/..%2Fetc/routes.json'))).status).toBe(400)
  })

  test('404s a style manifest for an unknown feed, 400s a bad name', async () => {
    const { app } = makeApp()
    expect((await app.handle(get('/tiles/portolan/nope/style.json'))).status).toBe(404)
    expect((await app.handle(get('/tiles/portolan/..%2Fetc/style.json'))).status).toBe(400)
  })

  test('carries the api_key query into the rewritten template', async () => {
    // A presented key is validated for real by the metered guard, so the test
    // has to present one the guard accepts — the service key, which is also
    // valid via ?api_key= (map libraries cannot set headers).
    const saved = process.env.BARRELMAN_API_KEY
    process.env.BARRELMAN_API_KEY = 'svc_secret'
    try {
      const { app } = makeApp()
      const res = await app.handle(get('/tiles/portolan/embark/tiles.json?api_key=svc_secret'))

      expect(res.status).toBe(200)
      const body = await res.json()
      expect(body.tiles).toEqual(['/tiles/portolan/embark/{z}/{x}/{y}.mvt?api_key=svc_secret'])
    } finally {
      if (saved === undefined) delete process.env.BARRELMAN_API_KEY
      else process.env.BARRELMAN_API_KEY = saved
    }
  })

  test('serves a tile with protobuf content-type and long cache', async () => {
    const { app, fetchTile } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/8/66/100'))

    expect(res.status).toBe(200)
    expect(res.headers.get('content-type')).toContain('application/x-protobuf')
    expect(res.headers.get('cache-control')).toBe('public, max-age=3600')
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
    expect(new Uint8Array(await res.arrayBuffer())).toEqual(TILE_BYTES)
    expect(fetchTile).not.toHaveBeenCalled()
  })

  test('accepts the .mvt suffix some map libraries append', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/8/66/100.mvt'))
    expect(res.status).toBe(200)
  })

  test('a missing tile inside the pyramid is an empty 204, not an error', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/embark/8/66/101'))

    // The cutter only writes tiles a feature touches — absence means empty.
    expect(res.status).toBe(204)
    expect((await res.arrayBuffer()).byteLength).toBe(0)
  })

  test('unknown feed 404s on tiles.json', async () => {
    const { app } = makeApp()
    const res = await app.handle(get('/tiles/portolan/nope/tiles.json'))
    expect(res.status).toBe(404)
  })

  test('a missing tiles dir serves 404s rather than crashing', async () => {
    const { app } = makeApp('/nonexistent/portolan/tiles')
    expect((await app.handle(get('/tiles/portolan/index.json'))).status).toBe(404)
    expect((await app.handle(get('/tiles/portolan/embark/tiles.json'))).status).toBe(404)
  })

  test('rejects traversal and malformed segments without touching the filesystem root', async () => {
    const { app, fetchTile } = makeApp()
    const rejected = [
      '/tiles/portolan/..%2F..%2Fetc/tiles.json',
      '/tiles/portolan/embark%2F..%2F..%2Fother/tiles.json',
      '/tiles/portolan/embark/999/66/100',
      '/tiles/portolan/embark/8/abc/100',
      '/tiles/portolan/em%20bark/8/66/100',
    ]
    for (const path of rejected) {
      const res = await app.handle(get(path))
      expect(res.status).toBeGreaterThanOrEqual(400)
    }
    expect(fetchTile).not.toHaveBeenCalled()
  })

  test('portolan routes sit behind the same metered guard as Martin tiles', async () => {
    const saved = process.env.BARRELMAN_API_KEY
    process.env.BARRELMAN_API_KEY = 'svc_secret'
    try {
      const { app } = makeApp()
      const anon = await app.handle(get('/tiles/portolan/embark/8/66/100'))
      expect(anon.status).toBe(401)

      const authed = await app.handle(
        get('/tiles/portolan/embark/8/66/100', { Authorization: 'Bearer svc_secret' }),
      )
      expect(authed.status).toBe(200)
    } finally {
      if (saved === undefined) delete process.env.BARRELMAN_API_KEY
      else process.env.BARRELMAN_API_KEY = saved
    }
  })

  describe('caching', () => {
    // Mounted the way src/index.ts mounts it: the CORS plugin stamps
    // `Vary: *` on every request, which makes a response unstorable.
    function corsApp() {
      const fetchTileJson = mock(async (_url: string) => Response.json({ tilejson: '3.0.0', tiles: [], vector_layers: [] }))
      return new Elysia()
        .use(cors(CORS_OPTIONS))
        .get('/plain', () => 'ok')
        .use(createTileRoutes({ fetchTile: mock<TileFetcher>(), fetchTileJson, portolanTilesDir: dir }))
    }

    test('a browser may remember for a day that it may send a key', async () => {
      const res = await corsApp().handle(
        new Request('http://localhost/tiles/detail/14/1/1', {
          method: 'OPTIONS',
          headers: {
            origin: 'https://maps.example',
            'access-control-request-method': 'GET',
            'access-control-request-headers': 'authorization',
          },
        }),
      )
      expect(res.status).toBe(204)
      expect(res.headers.get('access-control-max-age')).toBe('86400')
      expect(res.headers.get('access-control-allow-headers')).toBe('authorization')
      expect(res.headers.get('access-control-allow-origin')).toBe('https://maps.example')
      expect(res.headers.get('access-control-allow-credentials')).toBeNull()
    })

    test('the CORS plugin still answers Vary: * where a route sets nothing', async () => {
      expect((await corsApp().handle(get('/plain'))).headers.get('vary')).toBe('*')
    })

    test('tiles, empty tiles and the JSON beside them vary by encoding only', async () => {
      const app = corsApp()
      for (const path of [
        '/tiles/portolan/embark/8/66/100',
        '/tiles/portolan/embark/8/66/101',
        '/tiles/portolan/index.json',
        '/tiles/portolan/embark/tiles.json',
        '/tiles/portolan/embark/routes.json',
        '/tiles/portolan/embark/stops.json',
        '/tiles/portolan/embark/style.json',
        '/tiles/basemap.json',
      ]) {
        const res = await app.handle(get(path, { origin: 'https://maps.example' }))
        expect([path, res.status < 300, res.headers.get('vary')]).toEqual([path, true, 'Accept-Encoding'])
        expect(res.headers.get('access-control-allow-origin')).toBe('*')
      }
    })

    test('a tile carries an ETag that answers If-None-Match with 304 until the file changes', async () => {
      const app = corsApp()
      const first = await app.handle(get('/tiles/portolan/embark/8/66/100'))
      const etag = first.headers.get('etag')!
      expect(etag).toMatch(/^W\/"[0-9a-z]+-[0-9a-z]+"$/)

      const again = await app.handle(get('/tiles/portolan/embark/8/66/100', { 'if-none-match': etag }))
      expect(again.status).toBe(304)
      expect((await again.arrayBuffer()).byteLength).toBe(0)
      expect(again.headers.get('etag')).toBe(etag)
      expect(again.headers.get('vary')).toBe('Accept-Encoding')

      const later = new Date(Date.now() + 60_000)
      utimesSync(join(dir, 'embark', '8', '66', '100.mvt'), later, later)
      const changed = await app.handle(get('/tiles/portolan/embark/8/66/100', { 'if-none-match': etag }))
      expect(changed.status).toBe(200)
      expect(changed.headers.get('etag')).not.toBe(etag)
      expect(new Uint8Array(await changed.arrayBuffer())).toEqual(TILE_BYTES)
    })

    test('an empty tile has no ETag', async () => {
      const res = await corsApp().handle(get('/tiles/portolan/embark/8/66/101'))
      expect(res.status).toBe(204)
      expect(res.headers.get('etag')).toBeNull()
    })

    test('compresses portolan tiles with br or gzip when accepted and revalidates per encoding', async () => {
      const app = corsApp()
      const brRes = await app.handle(get('/tiles/portolan/embark/8/66/100', { 'accept-encoding': 'gzip, br' }))
      expect(brRes.status).toBe(200)
      expect(brRes.headers.get('content-encoding')).toBe('br')
      expect(new Uint8Array(brotliDecompressSync(new Uint8Array(await brRes.arrayBuffer())))).toEqual(TILE_BYTES)

      const reval = await app.handle(
        get('/tiles/portolan/embark/8/66/100', { 'accept-encoding': 'gzip, br', 'if-none-match': brRes.headers.get('etag')! }),
      )
      expect(reval.status).toBe(304)
    })
  })
})

describe('deck pieces in detail tiles', () => {
  const payload = Uint8Array.of(0x42, 0x44, 0x54, 0x31, 0, 0, 0, 0)
  function app() {
    const fetchTile = mock<TileFetcher>(async () => new Response(Uint8Array.of(0x1a, 0)))
    const deckTile = mock(async (z: number) => ({ bytes: payload, complete: z !== 15 }))
    return { app: new Elysia().use(createTileRoutes({ fetchTile, deckTile })), deckTile }
  }

  test('come in the tile when asked, at the deck zooms', async () => {
    const { app: a, deckTile } = app()
    const body = new Uint8Array(await (await a.handle(get('/tiles/detail/16/19296/24640?decks=1'))).arrayBuffer())
    expect(deckTile).toHaveBeenCalledWith(16, 19296, 24640)
    expect([...body.subarray(0, 2)]).toEqual([0x1a, 0])
    expect([...body.subarray(-payload.length)]).toEqual([...payload])
  })

  test('keep a tile out of every cache when a deck in it could not be read', async () => {
    const { app: a } = app()
    expect((await a.handle(get('/tiles/detail/15/9648/12320?decks=1'))).headers.get('cache-control')).toBe('no-store')
    expect((await a.handle(get('/tiles/detail/16/19296/24640?decks=1'))).headers.get('cache-control')).toContain('max-age')
  })

  test('asks Martin for identity when splicing decks and encodes once for the client', async () => {
    const fetchTile = mock<TileFetcher>(async () => new Response(Uint8Array.of(0x1a, 0)))
    const deckTile = mock(async () => ({ bytes: payload, complete: true }))
    const a = new Elysia().use(createTileRoutes({ fetchTile, deckTile }))
    const res = await a.handle(get('/tiles/detail/16/19296/24640?decks=1', { 'accept-encoding': 'gzip, br' }))
    expect(fetchTile.mock.calls[0][1]).toEqual({ acceptEncoding: 'identity' })
    expect(res.headers.get('content-encoding')).toBe('br')
    const decoded = new Uint8Array(brotliDecompressSync(new Uint8Array(await res.arrayBuffer())))
    expect([...decoded.subarray(0, 2)]).toEqual([0x1a, 0])
    expect([...decoded.subarray(-payload.length)]).toEqual([...payload])
  })

  test('stay out when not asked, below the deck zooms, or for another source', async () => {
    const { app: a, deckTile } = app()
    for (const path of ['/tiles/detail/16/19296/24640', '/tiles/detail/13/2412/3080?decks=1', '/tiles/basemap/16/19296/24640?decks=1']) {
      expect((await (await a.handle(get(path))).arrayBuffer()).byteLength).toBe(2)
    }
    expect(deckTile).not.toHaveBeenCalled()
  })
})

describe('tile billing units', () => {
  test('a bundle is billed per member source', () => {
    expect(tileUnits({ params: { source: 'detail' } })).toBe(TILE_BUNDLES.detail.length)
    expect(tileSourceCount('indoor')).toBe(TILE_BUNDLES.indoor.length)
  })

  test('a comma-joined composite is billed per name, a single source as one', () => {
    expect(tileUnits({ params: { source: 'buildings_3d,parking_areas,woods' } })).toBe(3)
    expect(tileUnits({ params: { source: 'basemap' } })).toBe(1)
  })

  test('a bundle priced in TILE_BUNDLE_CREDITS costs that instead', () => {
    const table = TILE_BUNDLE_CREDITS as Record<string, number>
    table.detail = 6
    try {
      expect(tileUnits({ params: { source: 'detail' } })).toBe(6)
      expect(tileUnits({ params: { source: 'indoor' } })).toBe(TILE_BUNDLES.indoor.length)
    } finally {
      delete table.detail
    }
  })

  test('routes without a source, and malformed sources, are one unit', () => {
    expect(tileUnits({ params: { feed: 'nyc' } })).toBe(1)
    expect(tileUnits({})).toBe(1)
    expect(tileUnits({ params: { source: 'a,,b,../c' } })).toBe(1)
  })
})

// ── TileJSON ────────────────────────────────────────────────────────────────

describe('GET /tiles/:source.json', () => {
  const MARTIN_TILEJSON = {
    tilejson: '3.0.0',
    tiles: ['http://mock-martin:3000/basemap/{z}/{x}/{y}'],
    attribution: '<a href="https://example.com">archive credit</a>',
    minzoom: 0,
    maxzoom: 15,
    bounds: [-80, 35, -78, 37],
    vector_layers: [{ id: 'water', fields: {} }],
  }

  function makeApp() {
    const fetchTileJson = mock(async (_url: string) => Response.json(MARTIN_TILEJSON))
    const app = new Elysia().use(createTileRoutes({ fetchTile: mock<TileFetcher>(), fetchTileJson }))
    return { app, fetchTileJson }
  }

  function withServiceKey(run: () => Promise<void>, key = 'svc_secret') {
    return async () => {
      const saved = process.env.BARRELMAN_API_KEY
      process.env.BARRELMAN_API_KEY = key
      try {
        await run()
      } finally {
        if (saved === undefined) delete process.env.BARRELMAN_API_KEY
        else process.env.BARRELMAN_API_KEY = saved
      }
    }
  }

  test("reissues Martin's TileJSON with our tile URL and its zoom range, bounds and layers", async () => {
    const { app, fetchTileJson } = makeApp()
    const res = await app.handle(get('/tiles/basemap.json'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(fetchTileJson.mock.calls[0][0]).toBe('http://mock-martin:3000/basemap')
    expect(body.tilejson).toBe('3.0.0')
    expect(body.name).toBe('basemap')
    expect(body.tiles).toEqual([`${serverOrigin}/tiles/basemap/{z}/{x}/{y}`])
    expect(body.maxzoom).toBe(15)
    expect(body.bounds).toEqual([-80, 35, -78, 37])
    expect(body.vector_layers).toEqual([{ id: 'water', fields: {} }])
    expect(JSON.stringify(body)).not.toContain('mock-martin')
    expect(body.attribution).not.toContain('archive credit')
  })

  test('asks Martin for a bundle as its composite, and keeps the bundle name in the URL', async () => {
    const { app, fetchTileJson } = makeApp()
    const body = await json(await app.handle(get('/tiles/detail.json')))
    expect(fetchTileJson.mock.calls[0][0]).toBe(`http://mock-martin:3000/${TILE_BUNDLES.detail.join(',')}`)
    expect(body.tiles[0]).toBe(`${serverOrigin}/tiles/detail/{z}/{x}/{y}`)
  })

  test(
    'carries a query key into the tile URL, escaped',
    withServiceKey(async () => {
      const { app } = makeApp()
      const body = await json(await app.handle(get('/tiles/basemap.json?api_key=svc%26b%22c%3C')))
      expect(body.tiles[0]).toBe(`${serverOrigin}/tiles/basemap/{z}/{x}/{y}?api_key=svc%26b%22c%3C`)
    }, 'svc&b"c<'),
  )

  test(
    'never writes a Bearer key into the document',
    withServiceKey(async () => {
      const { app } = makeApp()
      const res = await app.handle(get('/tiles/basemap.json', { Authorization: 'Bearer svc_secret' }))
      expect(res.status).toBe(200)
      const text = await res.text()
      expect(text).not.toContain('svc_secret')
      expect(JSON.parse(text).tiles[0]).toBe(`${serverOrigin}/tiles/basemap/{z}/{x}/{y}`)
    }),
  )

  test(
    'still needs a key',
    withServiceKey(async () => {
      const { app, fetchTileJson } = makeApp()
      expect((await app.handle(get('/tiles/basemap.json'))).status).toBe(401)
      expect(fetchTileJson).not.toHaveBeenCalled()
    }),
  )

  test("keeps Martin's answer for a minute", async () => {
    const { app, fetchTileJson } = makeApp()
    await app.handle(get('/tiles/basemap.json'))
    await app.handle(get('/tiles/basemap.json?api_key=k'))
    expect(fetchTileJson).toHaveBeenCalledTimes(1)
  })

  test('landmarks are described here, with no call to Martin', async () => {
    const { app, fetchTileJson } = makeApp()
    const body = await json(await app.handle(get('/tiles/landmarks.json')))
    expect(fetchTileJson).not.toHaveBeenCalled()
    expect(body.tiles[0]).toBe(`${serverOrigin}/tiles/landmarks/{z}/{x}/{y}`)
    expect(body.vector_layers[0].id).toBe('landmarks')
    expect(body.attribution).toContain('OpenStreetMap')
  })

  test("404s a source Martin doesn't know, and a bare name without .json", async () => {
    const fetchTileJson = mock(async () => new Response('nope', { status: 404 }))
    const app = new Elysia().use(createTileRoutes({ fetchTile: mock<TileFetcher>(), fetchTileJson }))
    expect((await app.handle(get('/tiles/nothing_here.json'))).status).toBe(404)
    expect((await app.handle(get('/tiles/basemap'))).status).toBe(404)
  })

  test('400s a malformed source without calling Martin', async () => {
    const { app, fetchTileJson } = makeApp()
    expect((await app.handle(get('/tiles/a,,b.json'))).status).toBe(400)
    expect(fetchTileJson).not.toHaveBeenCalled()
  })

  test('costs no credits', () => {
    expect(tileUnits({ params: { source: 'basemap.json' } })).toBe(0)
    expect(tileUnits({ params: { source: 'detail.json' } })).toBe(0)
  })
})

describe('tile attribution', () => {
  const OSM = '© OpenStreetMap contributors'
  const OMT = '© OpenMapTiles'
  const TERRAIN = '© Mapterhorn'

  test('the basemap owes OpenStreetMap and OpenMapTiles, not terrain', () => {
    const credit = tileAttribution('basemap')
    expect(credit).toContain(OSM)
    expect(credit).toContain(OMT)
    expect(credit).not.toContain(TERRAIN)
  })

  test('elevation-derived sources, and bundles holding one, add Mapterhorn', () => {
    for (const source of ['bridge_decks', 'tunnel_cuts', 'bicycle_ways', 'detail', 'buildings_3d,bridge_decks']) {
      expect(tileAttribution(source)).toContain(TERRAIN)
    }
  })

  test('other OSM-derived sources owe OpenStreetMap alone', () => {
    for (const source of ['buildings_3d', 'indoor', 'parchment_pois']) {
      const credit = tileAttribution(source)
      expect(credit).toContain(OSM)
      expect(credit).not.toContain(OMT)
      expect(credit).not.toContain(TERRAIN)
    }
  })

  test('a credit owed by several members appears once', () => {
    expect(tileAttribution('detail').split(OSM).length).toBe(2)
  })

  test('land cover owes ESA WorldCover and not OpenStreetMap', () => {
    const credit = tileAttribution('land_cover')
    expect(credit).toContain('ESA WorldCover project 2021')
    expect(credit).toContain('Contains modified Copernicus Sentinel data (2021)')
    expect(credit).not.toContain(OSM)
    expect(tileAttribution('basemap')).not.toContain('WorldCover')
  })
})
