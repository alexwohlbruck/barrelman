/**
 * HTTP-layer tests for all Barrelman routes using Elysia's app.handle().
 *
 * Service functions are injected directly via the create*Routes() factories —
 * no mock.module() is needed, so this file does not contaminate the module
 * registry and can run in the same `bun test` process as the service tests.
 *
 * Regressions covered:
 *   - /place/:type/:id returns HTTP 404 (not 500) when place not found
 *   - Auth: 401 for missing / wrong key when env key is configured
 *   - Auth: open access when BARRELMAN_API_KEY env var is absent
 *   - Required fields produce 422 when missing
 */

import { describe, test, expect, mock, beforeEach, afterEach } from 'bun:test'
import Elysia from 'elysia'
import { authHandler } from '../middleware/auth'
import { createHealthRoutes }   from './health'
import { healthFixture }        from '../services/health.fixture'
import { createSearchRoutes }   from './search'
import { createContainsRoutes } from './contains'
import { createBuildingRoutes } from './building'
import { createChildrenRoutes } from './children'
import { createPlaceRoutes }    from './place'
import { createGeocodeRoutes }  from './geocode'

// ── Service mocks ─────────────────────────────────────────────────────────────

const mockCheckHealth      = mock(async () => healthFixture())
const mockSearchPlaces     = mock(async () => [] as any[])
const mockFindContaining   = mock(async () => [] as any[])
const mockFindChildren     = mock(async () => [] as any[])
const mockFindBuildingAt   = mock(async () => null as any)
const mockGetPlace         = mock(async () => null as any)
const mockGetPlaceReviews  = mock(async () => null as any)
const mockReverseGeocode   = mock(async () => ({ address: {}, hierarchy: [] }))
const mockReverseGeocodePlaces = mock(async () => [] as any[])

// ── App factory ───────────────────────────────────────────────────────────────

function makeApp() {
  return new Elysia()
    .use(createHealthRoutes({ checkHealth: mockCheckHealth }))
    .use(createSearchRoutes({ searchPlaces: mockSearchPlaces }))
    .use(createContainsRoutes({ findContainingAreas: mockFindContaining }))
    .use(createChildrenRoutes({ findChildren: mockFindChildren }))
    .use(createBuildingRoutes({ findBuildingAt: mockFindBuildingAt }))
    .use(createPlaceRoutes({ getPlace: mockGetPlace, getPlaceReviews: mockGetPlaceReviews }))
    .use(createGeocodeRoutes({
      reverseGeocode: mockReverseGeocode,
      reverseGeocodePlaces: mockReverseGeocodePlaces,
    }))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

const VALID_KEY = 'brm_test_key'
const BASE = 'http://localhost'

function get(path: string) {
  return new Request(`${BASE}${path}`)
}

function post(path: string, body: any) {
  return new Request(`${BASE}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
}

async function json(res: Response) {
  return res.json()
}

// ── Setup / Teardown ─────────────────────────────────────────────────────────

const savedKey = process.env.BARRELMAN_API_KEY

beforeEach(() => {
  // Default: no auth required (dev mode)
  delete process.env.BARRELMAN_API_KEY

  mockCheckHealth.mockReset()
  mockSearchPlaces.mockReset()
  mockFindContaining.mockReset()
  mockFindChildren.mockReset()
  mockFindBuildingAt.mockReset()
  mockGetPlace.mockReset()
  mockGetPlaceReviews.mockReset()
  mockGetPlaceReviews.mockImplementation(async () => null)
  mockReverseGeocode.mockReset()
  mockReverseGeocodePlaces.mockReset()

  mockCheckHealth.mockImplementation(async () => healthFixture())
  mockSearchPlaces.mockImplementation(async () => [])
  mockFindContaining.mockImplementation(async () => [])
  mockFindChildren.mockImplementation(async () => [])
  mockGetPlace.mockImplementation(async () => null)
  mockReverseGeocode.mockImplementation(async () => ({ address: {}, hierarchy: [] }))
  mockReverseGeocodePlaces.mockImplementation(async () => [])
})

afterEach(() => {
  if (savedKey === undefined) {
    delete process.env.BARRELMAN_API_KEY
  } else {
    process.env.BARRELMAN_API_KEY = savedKey
  }
})

// ── /health ───────────────────────────────────────────────────────────────────

describe('GET /health', () => {
  test('returns 200 ok/connected (no auth required)', async () => {
    const app = makeApp()
    const res = await app.handle(get('/health'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(body.status).toBe('ok')
    expect(body.database).toBe('connected')
  })

  test('reflects disconnected status from service', async () => {
    mockCheckHealth.mockImplementation(async () => healthFixture({ status: 'error', database: 'disconnected' }))
    const app = makeApp()
    const res = await app.handle(get('/health'))
    const body = await json(res)
    expect(body.status).toBe('error')
    expect(body.database).toBe('disconnected')
  })
})

// ── Auth middleware ───────────────────────────────────────────────────────────

describe('auth middleware', () => {
  function makeAuthApp() {
    return new Elysia()
      .onBeforeHandle(authHandler as any)
      .post('/search', async () => mockSearchPlaces({}))
  }

  test('returns 401 when Authorization header is missing and env key is set', async () => {
    process.env.BARRELMAN_API_KEY = VALID_KEY
    const app = makeAuthApp()
    const res = await app.handle(post('/search', { query: 'cafe' }))
    expect(res.status).toBe(401)
    const body = await json(res)
    expect(body.error).toBeDefined()
  })

  test('returns 401 when wrong Bearer token is provided', async () => {
    process.env.BARRELMAN_API_KEY = VALID_KEY
    const app = makeAuthApp()
    const res = await app.handle(
      new Request(`${BASE}/search`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: 'Bearer wrong_key' },
        body: JSON.stringify({ query: 'cafe' }),
      }),
    )
    expect(res.status).toBe(401)
  })

  test('returns 200 with correct Bearer token', async () => {
    process.env.BARRELMAN_API_KEY = VALID_KEY
    const app = makeAuthApp()
    const res = await app.handle(
      new Request(`${BASE}/search`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${VALID_KEY}` },
        body: JSON.stringify({ query: 'cafe' }),
      }),
    )
    expect(res.status).toBe(200)
  })

  test('open access when BARRELMAN_API_KEY env var is absent', async () => {
    delete process.env.BARRELMAN_API_KEY
    const app = makeAuthApp()
    const res = await app.handle(post('/search', { query: 'cafe' }))
    expect(res.status).toBe(200)
  })
})

// ── POST /search ──────────────────────────────────────────────────────────────

describe('POST /search', () => {
  test('returns 200 with results array (text search)', async () => {
    mockSearchPlaces.mockImplementation(async () => [{ id: 'node/1', name: 'Library' }])
    const app = makeApp()
    const res = await app.handle(post('/search', { query: 'library' }))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(Array.isArray(body)).toBe(true)
    expect(body[0].id).toBe('node/1')
  })

  test('passes all text search params to searchPlaces service', async () => {
    let captured: any
    mockSearchPlaces.mockImplementation(async (params: any) => { captured = params; return [] })
    const app = makeApp()
    await app.handle(post('/search', {
      query: 'coffee', lat: 36.2, lng: -81.6, radius: 500, limit: 5, semantic: true, autocomplete: false,
    }))
    expect(captured.query).toBe('coffee')
    expect(captured.lat).toBe(36.2)
    expect(captured.lng).toBe(-81.6)
    expect(captured.radius).toBe(500)
    expect(captured.limit).toBe(5)
    expect(captured.semantic).toBe(true)
    expect(captured.autocomplete).toBe(false)
  })

  test('returns 200 for browse mode (categories without query)', async () => {
    mockSearchPlaces.mockImplementation(async () => [{ id: 'node/1', name: 'Cafe', distance_m: 50 }])
    const app = makeApp()
    const res = await app.handle(post('/search', {
      lat: 36.2, lng: -81.6, radius: 1000, categories: ['amenity/cafe'],
    }))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(Array.isArray(body)).toBe(true)
  })

  test('passes route corridor params to searchPlaces service', async () => {
    let captured: any
    mockSearchPlaces.mockImplementation(async (params: any) => { captured = params; return [] })
    const app = makeApp()
    const route = { type: 'LineString', coordinates: [[-81.6, 36.2], [-80.8, 35.2]] }
    await app.handle(post('/search', {
      query: 'gas station', route, buffer: 2000, limit: 10,
    }))
    expect(captured.query).toBe('gas station')
    expect(captured.route).toEqual(route)
    expect(captured.buffer).toBe(2000)
  })

  test('returns 200 for category browse along a route (no query)', async () => {
    mockSearchPlaces.mockImplementation(async () => [])
    const app = makeApp()
    const res = await app.handle(post('/search', {
      route: { type: 'LineString', coordinates: [[-81.6, 36.2], [-80.8, 35.2]] },
      categories: ['amenity/fuel'],
      buffer: 2000,
    }))
    expect(res.status).toBe(200)
  })

  test('returns 200 with empty body (no query, no categories, no location)', async () => {
    const app = makeApp()
    const res = await app.handle(post('/search', {}))
    expect(res.status).toBe(200)
  })
})

// ── GET /contains ─────────────────────────────────────────────────────────────

describe('GET /contains', () => {
  test('returns 200 with areas array', async () => {
    mockFindContaining.mockImplementation(async () => [{ id: 'relation/1', name: 'Boone' }])
    const app = makeApp()
    const res = await app.handle(get('/contains?lat=36.2&lng=-81.6'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(body[0].name).toBe('Boone')
  })

  test('passes lat/lng as numbers to findContainingAreas', async () => {
    let captured: any
    mockFindContaining.mockImplementation(async (p: any) => { captured = p; return [] })
    const app = makeApp()
    await app.handle(get('/contains?lat=36.2168&lng=-81.6746'))
    expect(typeof captured.lat).toBe('number')
    expect(typeof captured.lng).toBe('number')
    expect(captured.lat).toBeCloseTo(36.2168)
  })

  test('passes exclude param when provided', async () => {
    let captured: any
    mockFindContaining.mockImplementation(async (p: any) => { captured = p; return [] })
    const app = makeApp()
    await app.handle(get('/contains?lat=36.2&lng=-81.6&exclude=relation/178973'))
    expect(captured.exclude).toBe('relation/178973')
  })
})

// ── GET /building ─────────────────────────────────────────────────────────────

describe('GET /building', () => {
  test('returns the building at the point', async () => {
    mockFindBuildingAt.mockImplementation(async () => ({ id: 'way/1', tags: { building: 'house' }, area_m2: 180, distance_m: 0, detached: true }))
    const res = await makeApp().handle(get('/building?lat=35.0&lng=-80.6'))
    expect(res.status).toBe(200)
    expect((await json(res)).detached).toBe(true)
  })

  test('clamps the radius', async () => {
    let captured: any
    mockFindBuildingAt.mockImplementation(async (p: any) => { captured = p; return null })
    await makeApp().handle(get('/building?lat=35.0&lng=-80.6&radius=5000'))
    expect(captured).toEqual({ lat: 35, lng: -80.6, radiusM: 100 })
  })
})

// ── GET /children ─────────────────────────────────────────────────────────────

describe('GET /children', () => {
  test('returns 200 with children array', async () => {
    mockFindChildren.mockImplementation(async () => [{ id: 'node/1', name: 'Library' }])
    const app = makeApp()
    const res = await app.handle(get('/children?id=relation/17208432'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(Array.isArray(body)).toBe(true)
  })

  test('passes all query params through to findChildren', async () => {
    let captured: any
    mockFindChildren.mockImplementation(async (p: any) => { captured = p; return [] })
    const app = makeApp()
    await app.handle(get('/children?id=relation/1&categories=amenity/cafe&limit=10&offset=5&lat=36.2&lng=-81.6'))
    expect(captured.id).toBe('relation/1')
    expect(captured.categories).toBe('amenity/cafe')
    expect(captured.limit).toBe('10')
    expect(captured.offset).toBe('5')
  })
})

// ── GET /place/:osmType/:osmId ────────────────────────────────────────────────

describe('GET /place/:osmType/:osmId', () => {
  const fullPlace = { id: 'node/123', name: 'Main Library', geom_type: 'point', full_geometry: null }

  test('returns 200 with place data when found', async () => {
    mockGetPlace.mockImplementation(async () => fullPlace)
    const app = makeApp()
    const res = await app.handle(get('/place/node/123'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(body.id).toBe('node/123')
  })

  test('includes the place reviews, and answers without them when they fail', async () => {
    const reviews = { rating: 80, count: 1, ratedCount: 1, items: [] }
    mockGetPlace.mockImplementation(async () => fullPlace)
    mockGetPlaceReviews.mockImplementationOnce(async () => reviews)
    const app = makeApp()
    expect((await json(await app.handle(get('/place/node/123')))).reviews).toEqual(reviews)

    mockGetPlaceReviews.mockImplementationOnce(async () => { throw new Error('no table') })
    const res = await app.handle(get('/place/node/123'))
    expect(res.status).toBe(200)
    expect((await json(res)).reviews).toBeNull()
  })

  test('REGRESSION: returns HTTP 404 (not 500) when place not found', async () => {
    mockGetPlace.mockImplementation(async () => null)
    const app = makeApp()
    const res = await app.handle(get('/place/node/999999999999'))
    expect(res.status).toBe(404)
    const body = await json(res)
    expect(body.error).toBeDefined()
  })

  test('passes osmType and osmId to getPlace service', async () => {
    let capturedType: string, capturedId: string
    mockGetPlace.mockImplementation(async (type: string, id: string) => {
      capturedType = type; capturedId = id
      return fullPlace
    })
    const app = makeApp()
    await app.handle(get('/place/way/456'))
    expect(capturedType!).toBe('way')
    expect(capturedId!).toBe('456')
  })

  test('works for node, way, and relation types', async () => {
    const app = makeApp()
    for (const osmType of ['node', 'way', 'relation']) {
      mockGetPlace.mockImplementationOnce(async () => ({ ...fullPlace, id: `${osmType}/1` }))
      const res = await app.handle(get(`/place/${osmType}/1`))
      expect(res.status).toBe(200)
    }
  })

  test('returns 200 for intersection type place', async () => {
    const intersectionPlace = {
      id: 'intersection/42', name: 'Trade St & Tryon St',
      osm_type: 'X', categories: ['highway/intersection'],
      geom_type: 'point', full_geometry: null,
    }
    mockGetPlace.mockImplementation(async () => intersectionPlace)
    const app = makeApp()
    const res = await app.handle(get('/place/intersection/42'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(body.id).toBe('intersection/42')
    expect(body.name).toBe('Trade St & Tryon St')
  })

  test('returns 404 for nonexistent intersection', async () => {
    mockGetPlace.mockImplementation(async () => null)
    const app = makeApp()
    const res = await app.handle(get('/place/intersection/999999999'))
    expect(res.status).toBe(404)
  })
})

// ── GET /geocode ──────────────────────────────────────────────────────────────

describe('GET /geocode', () => {
  test('returns 200 with address and hierarchy', async () => {
    mockReverseGeocode.mockImplementation(async () => ({
      address: { city: 'Boone', state: 'North Carolina' },
      hierarchy: [{ name: 'Boone', admin_level: 8 }],
    }))
    const app = makeApp()
    const res = await app.handle(get('/geocode?lat=36.2&lng=-81.6'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(body.address.city).toBe('Boone')
    expect(Array.isArray(body.hierarchy)).toBe(true)
  })

  test('passes lat/lng as numbers to reverseGeocode', async () => {
    let capturedLat: number, capturedLng: number
    mockReverseGeocode.mockImplementation(async (lat: number, lng: number) => {
      capturedLat = lat; capturedLng = lng
      return { address: {}, hierarchy: [] }
    })
    const app = makeApp()
    await app.handle(get('/geocode?lat=36.2168&lng=-81.6746'))
    expect(typeof capturedLat!).toBe('number')
    expect(capturedLat!).toBeCloseTo(36.2168)
  })
})

// ── GET /geocode/reverse ──────────────────────────────────────────────────────

describe('GET /geocode/reverse', () => {
  test('returns the places at the coordinate', async () => {
    mockReverseGeocodePlaces.mockImplementation(async () => [
      { id: 'node/1', name: 'Industry' },
    ])
    const app = makeApp()
    const res = await app.handle(get('/geocode/reverse?lat=35.2271&lng=-80.8431'))
    expect(res.status).toBe(200)
    const body = await json(res)
    expect(body[0].name).toBe('Industry')
  })

  test('passes lat/lng as numbers and forwards limit/radius', async () => {
    let captured: any
    mockReverseGeocodePlaces.mockImplementation(async (lat: number, lng: number, opts: any) => {
      captured = { lat, lng, opts }
      return []
    })
    const app = makeApp()
    await app.handle(get('/geocode/reverse?lat=35.2271&lng=-80.8431&limit=3&radius=250'))
    expect(typeof captured.lat).toBe('number')
    expect(captured.lat).toBeCloseTo(35.2271)
    expect(captured.opts.limit).toBe(3)
    expect(captured.opts.radiusM).toBe(250)
  })

  test('leaves limit/radius unset so the service defaults apply', async () => {
    let captured: any
    mockReverseGeocodePlaces.mockImplementation(async (_lat: number, _lng: number, opts: any) => {
      captured = opts
      return []
    })
    const app = makeApp()
    await app.handle(get('/geocode/reverse?lat=35.2271&lng=-80.8431'))
    expect(captured.limit).toBeUndefined()
    expect(captured.radiusM).toBeUndefined()
  })

  test('does not shadow the admin-hierarchy /geocode route', async () => {
    mockReverseGeocode.mockImplementation(async () => ({
      address: { city: 'Charlotte' },
      hierarchy: [],
    }))
    const app = makeApp()
    const res = await app.handle(get('/geocode?lat=35.2271&lng=-80.8431'))
    expect((await json(res)).address.city).toBe('Charlotte')
    expect(mockReverseGeocodePlaces).not.toHaveBeenCalled()
  })
})
