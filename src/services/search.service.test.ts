/**
 * Unit tests for searchPlaces.
 *
 * Regressions covered:
 *   - lat:0 falsy bug: `lat && lng` was false when lat=0, skipping location entirely
 *   - Abbrev layer silently skipped for queries > 20 chars
 *   - Semantic layer must be suppressed for autocomplete=true regardless of result count
 *   - Deduplication preserves abbrev/codes > FTS > trigram priority
 *   - Proximity re-ranking fires only when hasLocation is true
 */

import { describe, test, expect, mock, beforeEach } from 'bun:test'
import * as realCache from '../lib/cache'

// ── Mocks ─────────────────────────────────────────────────────────────────────

const mockExecute = mock(async (_q?: any): Promise<any[]> => [])
const mockGenerateQueryEmbedding = mock(async () => [0.1, 0.2, 0.3] as number[])

const searchCacheStore = new Map<string, any>()
const embeddingCacheStore = new Map<string, any>()

// Shared no-op store for cache exports this file doesn't use
const noop = { get: () => undefined, set: () => {} }

// Spread the real module: a bare replacement drops `connection` and the
// ensure*Schema helpers for every test file loaded after this one, which
// fails whichever suite imports them next rather than this one.
const actualDb = await import('../db')

// A bounded query (lib/bounded-query.ts) runs `SET LOCAL statement_timeout`
// and then the query in a transaction; only the query reaches mockExecute, so
// it counts as one layer call like any other.
// The review layer is answered on its own, so the layer order below stays put.
const mockReviewLayer = mock(async (_q?: any): Promise<any[]> => [])
const isReviewLayer = (q: any) => sqlOf(q).includes('place_review_terms')
const mockTransaction = async (fn: (tx: any) => Promise<any>) => {
  let setLocal = true
  return fn({
    execute: (q: any) =>
      setLocal ? ((setLocal = false), Promise.resolve([]))
        : isReviewLayer(q) ? mockReviewLayer(q)
        : mockExecute(q),
  })
}

mock.module('../db', () => ({
  ...actualDb, db: { execute: mockExecute, transaction: mockTransaction } }))
mock.module('../lib/embeddings', () => ({ generateQueryEmbedding: mockGenerateQueryEmbedding }))
// No corrections unless a test supplies some: the lookup is a query of its
// own, and the call counts below are of the search layers.
const actualLexicon = await import('./search-lexicon.service')
const mockCorrections = mock(async (_words: string[]) => new Map<string, string[]>())
const mockHasMisspelling = mock(async (_words: string[], _prefixLast: boolean) => false)
mock.module('./search-lexicon.service', () => ({
  ...actualLexicon, correctionsFor: mockCorrections, hasMisspelling: mockHasMisspelling }))
// `mock.module` is process-global and replaces the module wholesale for every
// test file in the run, so spread the real exports and override only what this
// file cares about — otherwise a later file importing e.g. `isochroneCache`
// blows up with "Export named ... not found".
mock.module('../lib/cache', () => ({
  ...realCache,
  searchCache: {
    get: (k: string) => searchCacheStore.get(k),
    set: (k: string, v: any) => searchCacheStore.set(k, v),
  },
  embeddingCache: {
    get: (k: string) => embeddingCacheStore.get(k),
    set: (k: string, v: any) => embeddingCacheStore.set(k, v),
  },
  spatialCache: noop,
}))

const { searchPlaces } = await import('./search.service')
const { setLocalityIndexReady } = await import('./locality-search.service')
const { setLargeAreaIndexReady } = await import('./large-area-search.service')
const { setLexemeStats } = await import('./lexeme-stats.service')

// ── Helpers ───────────────────────────────────────────────────────────────────

// The SQL a mock call received, for answering by query rather than by order.
const sqlOf = (q: any): string =>
  (q?.queryChunks ?? []).map((c: any) =>
    c?.queryChunks ? sqlOf(c) : Array.isArray(c?.value) ? c.value.join('') : '').join('')

function makePlaces(count: number, overrides: Partial<any> = {}): any[] {
  return Array.from({ length: count }, (_, i) => ({
    id: `node/${i + 1}`,
    name: `Place ${i + 1}`,
    text_rank: 0.9 - i * 0.05,
    distance_m: null,
    ...overrides,
  }))
}

beforeEach(() => {
  mockExecute.mockReset()
  mockExecute.mockImplementation(async () => [])
  mockReviewLayer.mockReset()
  mockReviewLayer.mockImplementation(async () => [])
  mockGenerateQueryEmbedding.mockReset()
  mockGenerateQueryEmbedding.mockImplementation(async () => [0.1, 0.2, 0.3])
  mockCorrections.mockReset()
  mockCorrections.mockImplementation(async () => new Map())
  mockHasMisspelling.mockReset()
  mockHasMisspelling.mockImplementation(async () => false)
  searchCacheStore.clear()
  embeddingCacheStore.clear()
  // Off unless a test asks for it, so the locality layer issues no query and
  // the call order the other suites queue mocks against is unchanged.
  setLocalityIndexReady(false)
  setLargeAreaIndexReady(false)
  // Statistics present but empty: every word counts as rare, and nothing
  // queries pg_stats in the middle of a test's call order.
  setLexemeStats({}, 1_000_000)
})

// ── Basic ─────────────────────────────────────────────────────────────────────

describe('searchPlaces — basic', () => {
  test('returns empty array when all layers return nothing', async () => {
    const results = await searchPlaces({ query: 'nothing here', autocomplete: true })
    expect(results).toEqual([])
  })

  test('returns results from FTS layer', async () => {
    const place = { id: 'node/1', name: 'Main Library', text_rank: 0.9, distance_m: null }
    mockExecute.mockImplementationOnce(async () => [place]) // FTS
    const results = await searchPlaces({ query: 'library', autocomplete: true })
    expect(results.length).toBeGreaterThan(0)
    expect(results[0].id).toBe('node/1')
  })

  test('respects the limit parameter', async () => {
    mockExecute.mockImplementation(async () => makePlaces(10))
    const results = await searchPlaces({ query: 'place', limit: 4, autocomplete: true })
    expect(results.length).toBeLessThanOrEqual(4)
  })

  test('strips special characters from query without throwing', async () => {
    await expect(searchPlaces({ query: 'café & bar! (open)', autocomplete: true })).resolves.toBeDefined()
  })
})

// ── Layer execution ───────────────────────────────────────────────────────────

describe('searchPlaces — layer execution', () => {
  test('runs 5 parallel layers plus the deferred trigram pass for 5+ char queries', async () => {
    // autocomplete=true suppresses semantic so count is predictable
    await searchPlaces({ query: 'coffee', autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(6)
  })

  test('hands Pelias the query with its punctuation, which its parser needs', async () => {
    const realFetch = globalThis.fetch
    const urls: string[] = []
    globalThis.fetch = (async (url: string) => {
      urls.push(String(url))
      return Response.json({ features: [] })
    }) as typeof fetch
    try {
      await searchPlaces({ query: '3625 Ramos Drive, West Sacramento', autocomplete: true })
    } finally {
      globalThis.fetch = realFetch
    }
    const text = new URL(urls.find((u) => u.includes('/v1/autocomplete'))!).searchParams.get('text')
    expect(text).toBe('3625 Ramos Drive, West Sacramento')
  })

  test('skips trigram for an address-shaped query, which Pelias answers', async () => {
    await searchPlaces({ query: '12 elm st', autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(5)
  })

  test('skips trigram entirely for short queries (≤4 chars) — 5 layers only', async () => {
    await searchPlaces({ query: 'cafe', autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(5)
  })

  test('skips codes/abbrev for queries longer than 20 chars — FTS + transit + trigram', async () => {
    // abbrev layer is skipped when sanitizedQuery.length > 20
    await searchPlaces({ query: 'this is a very long query string', autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(4)
  })

  test('a hanging trigram layer cannot hold the response past its budget', async () => {
    // The layer is supplementary, so a cold trigram index (which on a large
    // instance runs past the statement timeout and is cancelled, contributing
    // nothing) must not decide how long the caller waits. Regression for
    // misspelled queries costing the full 10s statement timeout and returning
    // only the FTS hits they would have had immediately.
    const ftsPlace = { id: 'node/1', name: 'Brookline', text_rank: 0.8, distance_m: null }
    mockExecute
      .mockImplementationOnce(async () => [ftsPlace])   // FTS
      .mockImplementationOnce(async () => [])           // codes
      .mockImplementationOnce(async () => [])           // abbrev
      .mockImplementationOnce(async () => [])           // transit routes
      .mockImplementationOnce(async () => [])           // transit stops
      .mockImplementationOnce(() => new Promise(() => {})) // trigram: never settles

    const started = Date.now()
    const results = await searchPlaces({ query: 'brookln bridg', autocomplete: true })
    const waited = Date.now() - started

    expect(results.map((r: any) => r.id)).toContain('node/1')
    // Comfortably under BARRELMAN_STATEMENT_TIMEOUT_MS (10s), which is what the
    // caller used to wait for. The exact budget is env-tunable, so assert the
    // property that matters rather than the number.
    expect(waited).toBeLessThan(5000)
  }, 15000)
})

// ── Deduplication ─────────────────────────────────────────────────────────────

describe('searchPlaces — deduplication', () => {
  test('FTS result takes priority over same place returned by trigram', async () => {
    const ftsPlace = { id: 'node/1', name: 'Library', text_rank: 0.9, distance_m: null }
    const trigramPlace = { id: 'node/1', name: 'Library', text_rank: 0.5, distance_m: null }
    mockExecute
      .mockImplementationOnce(async () => [ftsPlace])     // FTS
      .mockImplementationOnce(async () => [])             // codes
      .mockImplementationOnce(async () => [])             // abbrev
      .mockImplementationOnce(async () => [])             // transit routes
      .mockImplementationOnce(async () => [])             // transit stops
      .mockImplementationOnce(async () => [trigramPlace]) // trigram (deferred)
    const results = await searchPlaces({ query: 'library', autocomplete: true })
    const ids = results.map((r: any) => r.id)
    expect(ids.filter((id: string) => id === 'node/1')).toHaveLength(1)
    expect(results.find((r: any) => r.id === 'node/1').text_rank).toBe(0.9)
  })

  test('abbreviation/code result takes priority over same place returned by FTS', async () => {
    const ftsPlace = { id: 'node/1', name: 'University', text_rank: 0.7, distance_m: null }
    const abbrevPlace = { id: 'node/1', name: 'University', text_rank: 0.95, distance_m: null }
    mockExecute
      .mockImplementationOnce(async () => [ftsPlace])    // FTS
      .mockImplementationOnce(async () => [])             // codes
      .mockImplementationOnce(async () => [abbrevPlace])  // abbrev
    const results = await searchPlaces({ query: 'uncc', autocomplete: true })
    const ids = results.map((r: any) => r.id)
    expect(ids.filter((id: string) => id === 'node/1')).toHaveLength(1)
    // Abbrev result should win since merge order is abbrev > FTS > trigram
    expect(results.find((r: any) => r.id === 'node/1').text_rank).toBe(0.95)
  })

  test('merges unique results from all three text layers', async () => {
    const ftsPlace = { id: 'node/1', name: 'Library', text_rank: 0.9, distance_m: null }
    const codesPlace = { id: 'node/2', name: 'Lib Café', text_rank: 0.4, distance_m: null }
    const abbrevPlace = { id: 'node/3', name: 'LIB', text_rank: 0.95, distance_m: null }
    mockExecute
      .mockImplementationOnce(async () => [ftsPlace])
      .mockImplementationOnce(async () => [codesPlace])
      .mockImplementationOnce(async () => [abbrevPlace])
    const results = await searchPlaces({ query: 'lib', autocomplete: true })
    const ids = new Set(results.map((r: any) => r.id))
    expect(ids.has('node/1')).toBe(true)
    expect(ids.has('node/2')).toBe(true)
    expect(ids.has('node/3')).toBe(true)
  })
})

// ── Caching ───────────────────────────────────────────────────────────────────

describe('searchPlaces — caching', () => {
  test('returns cached result on repeat call with same params', async () => {
    mockExecute.mockImplementation(async () => [{ id: 'node/1', name: 'Library', text_rank: 0.9 }])
    await searchPlaces({ query: 'library', autocomplete: true })
    const firstCount = mockExecute.mock.calls.length

    await searchPlaces({ query: 'library', autocomplete: true })
    expect(mockExecute.mock.calls.length).toBe(firstCount) // no new DB calls
  })

  test('different query strings produce separate cache entries', async () => {
    await searchPlaces({ query: 'coffee', autocomplete: true })
    await searchPlaces({ query: 'library', autocomplete: true })
    // 6 db calls per unique query = 12 total
    expect(mockExecute.mock.calls.length).toBe(12)
  })
})

// ── Semantic layer ────────────────────────────────────────────────────────────

describe('searchPlaces — semantic layer', () => {
  test('REGRESSION: semantic layer is skipped when autocomplete=true, even with 0 results', async () => {
    await searchPlaces({ query: 'test', autocomplete: true })
    expect(mockGenerateQueryEmbedding).not.toHaveBeenCalled()
  })

  test('semantic layer triggers when results < 5 and autocomplete=false', async () => {
    mockExecute
      .mockImplementationOnce(async () => [{ id: 'node/1', name: 'A', text_rank: 0.9 }]) // FTS
      .mockImplementationOnce(async () => [])  // trigram
      .mockImplementationOnce(async () => [])  // abbrev
      .mockImplementationOnce(async () => [])  // semantic DB query
    await searchPlaces({ query: 'rare place', autocomplete: false })
    expect(mockGenerateQueryEmbedding).toHaveBeenCalledTimes(1)
  })

  test('semantic layer is skipped when text results are sufficient (>= 5)', async () => {
    mockExecute
      .mockImplementationOnce(async () => makePlaces(5)) // FTS returns 5
      .mockImplementationOnce(async () => [])
      .mockImplementationOnce(async () => [])
    await searchPlaces({ query: 'common place', semantic: false, autocomplete: false })
    expect(mockGenerateQueryEmbedding).not.toHaveBeenCalled()
  })

  test('semantic=true forces semantic even when text results are sufficient', async () => {
    mockExecute
      .mockImplementationOnce(async () => makePlaces(5))
      .mockImplementationOnce(async () => [])
      .mockImplementationOnce(async () => [])
      .mockImplementationOnce(async () => []) // semantic DB query
    await searchPlaces({ query: 'study spot', semantic: true, autocomplete: false })
    expect(mockGenerateQueryEmbedding).toHaveBeenCalledTimes(1)
  })

  test('caches embeddings to avoid re-generating on repeat queries', async () => {
    // First call — sparse, triggers semantic
    mockExecute.mockImplementation(async () => [])
    await searchPlaces({ query: 'zen cafe', autocomplete: false })
    expect(mockGenerateQueryEmbedding).toHaveBeenCalledTimes(1)

    // Pre-seed embedding cache and use a different limit to get a fresh search cache key
    embeddingCacheStore.set('zen cafe', [0.1, 0.2, 0.3])
    mockExecute.mockClear()
    await searchPlaces({ query: 'zen cafe', limit: 21, autocomplete: false })
    // Embedding should come from cache — no additional generateQueryEmbedding call
    expect(mockGenerateQueryEmbedding).toHaveBeenCalledTimes(1)
  })

  test('continues without error when Ollama is unavailable', async () => {
    mockGenerateQueryEmbedding.mockImplementation(async () => { throw new Error('Ollama unavailable') })
    const results = await searchPlaces({ query: 'test', autocomplete: false })
    expect(Array.isArray(results)).toBe(true)
  })
})

// ── Location handling ─────────────────────────────────────────────────────────

describe('searchPlaces — location handling', () => {
  test('REGRESSION: lat=0 must not be treated as falsy — hasLocation should use != null', async () => {
    // Bug: `lat && lng` evaluates to false when lat=0, skipping proximity entirely.
    // Fix: `lat != null && lng != null` correctly handles lat=0 (Gulf of Guinea).
    await expect(searchPlaces({ query: 'coffee', lat: 0, lng: 0, autocomplete: true })).resolves.toBeDefined()
    // With the fix, the location point is built and the layers run. Autocomplete
    // with coordinates takes the local fast path: the density probe + codes +
    // abbrev (trigram is skipped) + the two transit layers, then the 5 km and
    // full-box index searches, then — because the mocks return nothing — the
    // global FTS retry. lat=0 being treated as falsy would have skipped the
    // local path entirely and run the global shape instead.
    expect(mockExecute).toHaveBeenCalledTimes(8)
  })

  test('non-autocomplete search keeps the 4-layer global shape', async () => {
    // Guards the fast path against leaking into submitted searches: those must
    // still run FTS + trigram + codes + abbrev + transit globally, with no
    // local retry — plus the semantic layer, which fires here because the mocks
    // return nothing and is suppressed for autocomplete.
    await expect(searchPlaces({ query: 'coffee', lat: 35.22, lng: -80.84 })).resolves.toBeDefined()
    expect(mockExecute).toHaveBeenCalledTimes(7)
    expect(mockGenerateQueryEmbedding).toHaveBeenCalled()
  })

  test('proximity re-ranking elevates nearby result above higher-ranked distant one', async () => {
    const distant = { id: 'node/1', name: 'Distant Library', text_rank: 0.95, distance_m: 80000 }
    const nearby  = { id: 'node/2', name: 'Nearby Library',  text_rank: 0.60, distance_m: 200 }
    mockExecute
      .mockImplementationOnce(async () => [distant, nearby])
      .mockImplementationOnce(async () => [])
      .mockImplementationOnce(async () => [])
    const results = await searchPlaces({ query: 'library', lat: 36.2, lng: -81.6, autocomplete: true })
    expect(results[0].id).toBe('node/2')
  })

  test('no re-ranking when no location provided — FTS order is preserved', async () => {
    const first  = { id: 'node/1', name: 'Top Result',    text_rank: 0.95, distance_m: null }
    const second = { id: 'node/2', name: 'Second Result', text_rank: 0.70, distance_m: null }
    mockExecute
      .mockImplementationOnce(async () => [first, second])
      .mockImplementationOnce(async () => [])
      .mockImplementationOnce(async () => [])
    const results = await searchPlaces({ query: 'result', autocomplete: true })
    expect(results[0].id).toBe('node/1')
    expect(results[1].id).toBe('node/2')
  })
})

// ── Intersection search ──────────────────────────────────────────────────────

describe('searchPlaces — autocomplete fast path', () => {
  test('single-character query runs ONLY the exact transit-line lookup', async () => {
    // A 1-char prefix matches a sizeable fraction of the tsvector index and
    // measured ~20s uncached — but "7" or "q" is how a rider names a line, and
    // an exact short-name match on gtfs_routes is indexed and instant.
    await expect(searchPlaces({ query: 'd', lat: 35.22, lng: -80.84, autocomplete: true }))
      .resolves.toEqual([])
    expect(mockExecute).toHaveBeenCalledTimes(1)
  })

  test('single-character query surfaces a line by exact short name', async () => {
    const rawRouteRow = {
      id: 'transit-route/mta:7', kind: 'transit_route', name: 'Flushing Local',
      feed_id: 'mta', feed_onestop_id: 'f-dr5r-mta', route_id: '7',
      route_short_name: '7', route_long_name: 'Flushing Local', route_type: 1,
      geometry: { type: 'Point', coordinates: [-73.9, 40.75] },
      text_rank: 0.95, distance_m: 5400,
    }
    mockExecute.mockImplementationOnce(async () => [rawRouteRow])
    const results = await searchPlaces({ query: '7', lat: 40.75, lng: -73.98, autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(1)
    expect(results).toHaveLength(1)
    expect(results[0].kind).toBe('transit_route')
    expect(results[0].transit).toMatchObject({ feedId: 'mta', routeId: '7', shortName: '7' })
  })

  test('single-character query with a category filter stays empty — no scan', async () => {
    await expect(
      searchPlaces({ query: 'd', categories: ['amenity/cafe'], autocomplete: true }),
    ).resolves.toEqual([])
    expect(mockExecute).not.toHaveBeenCalled()
  })

  test('the gate is autocomplete-only — a submitted 1-char search still runs', async () => {
    await expect(searchPlaces({ query: 'd', lat: 35.22, lng: -80.84 })).resolves.toBeDefined()
    expect(mockExecute).toHaveBeenCalled()
  })

  test('local pass skips trigram; codes and abbrev layers still run', async () => {
    const local = makePlaces(6)
    mockExecute
      .mockImplementationOnce(async () => local) // FTS (density probe)
      .mockImplementationOnce(async () => [])    // codes
      .mockImplementationOnce(async () => [])    // nameAbbrev
    const results = await searchPlaces({ query: 'sycamore', lat: 35.22, lng: -80.84, autocomplete: true })
    // Probe + codes + abbrev + two transit layers, and — 6 probe hits being
    // sparse — the 5 km and full-box index searches. 6 local hits clear
    // AUTOCOMPLETE_FALLBACK_MIN, so no global retry.
    expect(mockExecute).toHaveBeenCalledTimes(7)
    expect(results).toHaveLength(6)
  })

  test('a word dense near the viewport is answered by the probe alone', async () => {
    // "new york" in Manhattan: the index searches would sort 357K matches.
    mockExecute.mockImplementationOnce(async () => makePlaces(25)) // FTS (density probe)
    await searchPlaces({ query: 'new york', lat: 40.76, lng: -73.99, autocomplete: true })
    // Probe + codes + abbrev + two transit layers; no index search.
    expect(mockExecute).toHaveBeenCalledTimes(5)
  })

  test('a word common nationwide skips the index searches', async () => {
    // "texas" is in 8% of all rows: even a 5 km index search reads its whole
    // posting list (1.4s measured), so the probe's hits stand alone.
    setLexemeStats({ texas: 0.08 }, 219_000_000)
    mockExecute.mockImplementationOnce(async () => makePlaces(2)) // FTS (density probe)
    await searchPlaces({ query: 'texas', lat: 35.22, lng: -80.84, autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(5)
  })

  test('a word too common for the index gets no global retry either', async () => {
    // Nothing nearby, but "texas" nationwide is 18M rows: a global scan would
    // only hold a connection while the locality layer already has the state.
    setLexemeStats({ texas: 0.08 }, 219_000_000)
    await searchPlaces({ query: 'texas', lat: 35.22, lng: -80.84, autocomplete: true })
    // Probe, codes, abbrev and the two transit layers; nothing else.
    expect(mockExecute).toHaveBeenCalledTimes(5)
  })

  test('enough hits within 5 km skip the full-box search', async () => {
    mockExecute
      .mockImplementationOnce(async () => [])               // FTS (density probe)
      .mockImplementationOnce(async () => [])               // codes
      .mockImplementationOnce(async () => [])               // nameAbbrev
      .mockImplementationOnce(async () => [])               // transit routes
      .mockImplementationOnce(async () => [])               // transit stops
      .mockImplementationOnce(async () => makePlaces(12))   // FTS (5 km)
    const results = await searchPlaces({ query: 'harris teeter', lat: 35.22, lng: -80.84, autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(6)
    expect(results.length).toBeGreaterThan(0)
  })

  test('a zero-result local pass triggers a global retry', async () => {
    const faraway = { id: 'node/global', name: 'Faraway Match', text_rank: 0.95, distance_m: 900000 }
    mockExecute
      .mockImplementationOnce(async () => [])        // FTS (density probe) — nothing
      .mockImplementationOnce(async () => [])        // codes
      .mockImplementationOnce(async () => [])        // nameAbbrev
      .mockImplementationOnce(async () => [])        // transit routes
      .mockImplementationOnce(async () => [])        // transit stops
      .mockImplementationOnce(async () => [])        // FTS (5 km)
      .mockImplementationOnce(async () => [])        // FTS (full box)
      .mockImplementationOnce(async () => [faraway]) // FTS (global retry)
    const ids = (await searchPlaces({ query: 'sycamore', lat: 35.22, lng: -80.84, autocomplete: true }))
      .map((r: any) => r.id)
    // No trigram in the retry: on a national table it ran into the statement
    // timeout every time and returned nothing.
    expect(mockExecute).toHaveBeenCalledTimes(8)
    expect(ids).toContain('node/global')
  })

  test('a single local hit is a match, not a miss — no global retry', async () => {
    // The retry is dominated by the global trigram layer (240-330ms measured).
    // A precise query matching exactly one place is the success case; retrying
    // it just to pad the list with fuzzy near-misses cost ~250ms on every
    // specific query.
    const nearby = { id: 'node/local', name: 'Divine Barrel Brewing', text_rank: 0.9, distance_m: 300 }
    mockExecute
      .mockImplementationOnce(async () => [nearby]) // FTS (density probe)
      .mockImplementationOnce(async () => [])       // codes
      .mockImplementationOnce(async () => [])       // nameAbbrev
    const ids = (await searchPlaces({ query: 'divine barrel', lat: 35.22, lng: -80.84, autocomplete: true }))
      .map((r: any) => r.id)
    // The local stages (probe, 5 km, full box) and the four other layers.
    expect(mockExecute).toHaveBeenCalledTimes(7)
    expect(ids).toEqual(['node/local'])
  })

  test('address-intent queries skip the global retry — Pelias covers them', async () => {
    // A leading digit means the user is typing an address. Pelias answers those
    // in <10ms in parallel; a global POI scan for an address-shaped string
    // costs ~250ms and returns street rows Pelias already supplies.
    mockExecute
      .mockImplementationOnce(async () => []) // FTS (local)
      .mockImplementationOnce(async () => []) // codes
      .mockImplementationOnce(async () => []) // nameAbbrev
    await searchPlaces({ query: '1600 e 7th st', lat: 35.22, lng: -80.84, autocomplete: true })
    // The local stages and the four other layers, and no retry.
    expect(mockExecute).toHaveBeenCalledTimes(7)
  })

  test('short prefixes never trigger the global retry', async () => {
    // "syc" is under AUTOCOMPLETE_FALLBACK_MIN_QUERY: matching it globally is
    // the exact scan the fast path exists to avoid.
    await searchPlaces({ query: 'syc', lat: 35.22, lng: -80.84, autocomplete: true })
    // The local stages and the four other layers, and no retry.
    expect(mockExecute).toHaveBeenCalledTimes(7)
  })

  test('autocomplete without coordinates falls back to the global shape', async () => {
    // No viewport means no box to bound the scan, so the fast path can't apply.
    await searchPlaces({ query: 'sycamore', autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(6)
  })

  test('candidate pool is trimmed to limit after the proximity re-rank', async () => {
    // The local pass over-fetches so the re-rank can see the whole candidate
    // set; the caller must still get exactly `limit` rows back.
    const pool = Array.from({ length: 60 }, (_, i) => ({
      id: `node/${i}`, name: `Place ${i}`, text_rank: 0.5, distance_m: (60 - i) * 100,
    }))
    mockExecute
      .mockImplementationOnce(async () => pool)
      .mockImplementationOnce(async () => [])
      .mockImplementationOnce(async () => [])
    const results = await searchPlaces({ query: 'sycamore', lat: 35.22, lng: -80.84, limit: 10, autocomplete: true })
    expect(results).toHaveLength(10)
    // Re-ranked by proximity: the nearest (last generated) must lead.
    expect(results[0].id).toBe('node/59')
  })
})

describe('searchPlaces — intersections', () => {
  test('intersection result (osm_type X) is returned alongside regular places', async () => {
    const intersection = {
      id: 'intersection/42', osm_type: 'X', name: 'Trade St & Tryon St',
      categories: ['highway/intersection'], text_rank: 0.7, distance_m: 500,
    }
    const poi = {
      id: 'node/1', osm_type: 'N', name: 'Starbucks',
      categories: ['amenity/cafe'], text_rank: 0.9, distance_m: 200,
    }
    mockExecute
      .mockImplementationOnce(async () => [poi, intersection]) // FTS
      .mockImplementationOnce(async () => [])                  // trigram
      .mockImplementationOnce(async () => [])                  // codes
      .mockImplementationOnce(async () => [])                  // nameAbbrev
    const results = await searchPlaces({ query: 'trade and tryon', lat: 35.22, lng: -80.84, autocomplete: true })
    const ids = results.map((r: any) => r.id)
    expect(ids).toContain('intersection/42')
    expect(ids).toContain('node/1')
  })

  test('query with & is sanitized to spaces without throwing', async () => {
    await expect(
      searchPlaces({ query: 'trade & tryon', autocomplete: true }),
    ).resolves.toBeDefined()
  })

  test('intersection deduplication works — same intersection from FTS and trigram appears once', async () => {
    const intersection = {
      id: 'intersection/42', name: 'Trade St & Tryon St',
      categories: ['highway/intersection'], text_rank: 0.7, distance_m: 500,
    }
    mockExecute
      .mockImplementationOnce(async () => [intersection])                        // FTS
      .mockImplementationOnce(async () => [])                                    // codes
      .mockImplementationOnce(async () => [])                                    // nameAbbrev
      .mockImplementationOnce(async () => [])                                    // transit routes
      .mockImplementationOnce(async () => [])                                    // transit stops
      .mockImplementationOnce(async () => [{ ...intersection, text_rank: 0.5 }]) // trigram (deferred)
    const results = await searchPlaces({ query: 'trade tryon', autocomplete: true })
    const matches = results.filter((r: any) => r.id === 'intersection/42')
    expect(matches).toHaveLength(1)
    expect(matches[0].text_rank).toBe(0.7)
  })
})

// ── Transit layers ────────────────────────────────────────────────────────────

describe('searchPlaces — transit layers', () => {
  // Raw SQL row shapes as the transit layer queries project them; the service
  // adapts them into hits with a nested `transit` object.
  const rawRouteRow = {
    id: 'transit-route/mta:A', kind: 'transit_route', name: 'Eighth Avenue Express',
    feed_id: 'mta', feed_onestop_id: 'f-dr5r-mta', route_id: 'A',
    route_short_name: 'A', route_long_name: 'Eighth Avenue Express', route_type: 1,
    route_color: '0039A6', route_text_color: 'FFFFFF', agency_name: 'MTA',
    geometry: { type: 'Point', coordinates: [-73.98, 40.75] },
    text_rank: 0.95, distance_m: 1200,
  }
  const rawStopRow = {
    id: 'transit-stop/mta:s1', kind: 'transit_stop', name: 'Whitlock Av',
    feed_id: 'mta', feed_onestop_id: 'f-dr5r-mta', stop_id: 's1', location_type: 1,
    min_route_type: 1,
    geometry: { type: 'Point', coordinates: [-73.886, 40.826] },
    text_rank: 0.8, distance_m: 900,
  }

  // Global autocomplete-without-coords shape: FTS, trigram, codes, abbrev,
  // transit routes, transit stops — Onces below follow that order.
  /**
   * The precise layers searchPlaces issues up front, in order. Trigram is NOT
   * here: it is deferred behind a result-count check and only runs when these
   * came back short, so it never consumes one of these slots.
   */
  const LAYER = { fts: 0, codes: 1, abbrev: 2, transitRoutes: 3, transitStops: 4 } as const

  const queue = (perLayer: Record<number, any[]>) => {
    for (let i = 0; i < Object.keys(LAYER).length; i++) {
      const rows = perLayer[i] ?? []
      mockExecute.mockImplementationOnce(async () => rows)
    }
  }

  test('a route that only mentions the place yields to the places that match it', async () => {
    // "asheville": every Asheville Rides Transit route matches on its agency
    // name, and a Greyhound "Raleigh - Asheville" on its long name. With the
    // response full of places, those lose their slot; a short-name match
    // does not.
    const weak = { ...rawRouteRow, id: 'transit-route/art:W1', route_short_name: 'W1',
      route_long_name: 'West 1', agency_name: 'Asheville Rides Transit', text_rank: 0.6 }
    queue({ [LAYER.fts]: makePlaces(3), [LAYER.transitRoutes]: [rawRouteRow, weak] })
    const ids = (await searchPlaces({ query: 'asheville', autocomplete: true, limit: 4 })).map((r: any) => r.id)
    expect(ids).toContain('transit-route/mta:A')
    expect(ids).not.toContain('transit-route/art:W1')
  })

  test('a GTFS line hit is adapted and surfaces with its transit ids', async () => {
    queue({ [LAYER.transitRoutes]: [rawRouteRow] })
    const results = await searchPlaces({ query: 'eighth avenue', autocomplete: true })
    expect(results).toHaveLength(1)
    const hit = results[0]
    expect(hit.kind).toBe('transit_route')
    expect(hit.osm_type).toBeNull()
    expect(hit.categories).toEqual(['transit/route/subway'])
    expect(hit.transit).toMatchObject({
      feedId: 'mta', feedOnestopId: 'f-dr5r-mta', routeId: 'A',
      shortName: 'A', longName: 'Eighth Avenue Express', mode: 'subway',
      color: '0039A6', agency: 'MTA',
    })
  })

  test('an OSM route relation duplicated by a GTFS line hit is dropped', async () => {
    const relation = {
      id: 'relation/9', osm_type: 'R', name: 'Eighth Avenue Express',
      tags: { type: 'route', route: 'subway', ref: 'A' }, categories: [],
      geometry: { type: 'Point', coordinates: [-73.97, 40.74] },
      text_rank: 0.9, distance_m: 1100,
    }
    queue({ [LAYER.fts]: [relation], [LAYER.transitRoutes]: [rawRouteRow] })
    const results = await searchPlaces({ query: 'eighth avenue', autocomplete: true })
    const ids = results.map((r: any) => r.id)
    expect(ids).toContain('transit-route/mta:A')
    expect(ids).not.toContain('relation/9')
  })

  test('a GTFS stop hit surfaces with stop ids and a mode category', async () => {
    queue({ [LAYER.transitStops]: [rawStopRow] })
    const results = await searchPlaces({ query: 'whitlock', autocomplete: true })
    expect(results).toHaveLength(1)
    expect(results[0].kind).toBe('transit_stop')
    expect(results[0].categories).toEqual(['transit/stop/subway'])
    expect(results[0].transit).toMatchObject({ feedId: 'mta', stopId: 's1', mode: 'subway' })
  })

  test('a GTFS stop duplicated by a same-name OSM station is dropped', async () => {
    const station = {
      id: 'node/5', osm_type: 'N', name: 'Whitlock Avenue',
      categories: ['railway/station'], tags: {},
      geometry: { type: 'Point', coordinates: [-73.8861, 40.8262] },
      text_rank: 0.85, distance_m: 950,
    }
    queue({ [LAYER.fts]: [station], [LAYER.transitStops]: [rawStopRow] })
    const results = await searchPlaces({ query: 'whitlock', autocomplete: true })
    const ids = results.map((r: any) => r.id)
    expect(ids).toContain('node/5')
    expect(ids).not.toContain('transit-stop/mta:s1')
  })

  test('transit layers are skipped when category or tag filters apply', async () => {
    await searchPlaces({ query: 'coffee', categories: ['amenity/cafe'], autocomplete: true })
    // FTS + trigram + codes + abbrev only — no transit calls.
    expect(mockExecute).toHaveBeenCalledTimes(4)
  })
})

// ── Localities ────────────────────────────────────────────────────────────────

describe('searchPlaces — localities', () => {
  // With the locality index ready the layer runs after the transit layers.
  const LAYER = { fts: 0, codes: 1, abbrev: 2, transitRoutes: 3, transitStops: 4, localities: 5 } as const
  const queue = (perLayer: Record<number, any[]>) => {
    for (let i = 0; i < Object.keys(LAYER).length; i++) {
      const rows = perLayer[i] ?? []
      mockExecute.mockImplementationOnce(async () => rows)
    }
  }
  const pelias = (features: any[]) => {
    const realFetch = globalThis.fetch
    globalThis.fetch = (async () => Response.json({ features })) as unknown as typeof fetch
    return () => { globalThis.fetch = realFetch }
  }
  const postalFeature = {
    geometry: { coordinates: [-73.95, 40.71] },
    properties: { gid: 'whosonfirst:postalcode:554779551', source: 'whosonfirst', layer: 'postalcode', name: '11211' },
  }
  const addressFeature = {
    geometry: { coordinates: [-74.6, 40.3] },
    properties: { gid: 'openaddresses:address:us/nj:abc', source: 'openaddresses', layer: 'address', name: '11211 Taylor Court', housenumber: '11211' },
  }

  test('typeahead for a name does not wait long on a slow geocoder, and cancels it', async () => {
    // Pelias took up to 1.5s on "charlotte", looking for streets that share
    // the word; typeahead showed nothing until it answered.
    const realFetch = globalThis.fetch
    let aborted = false
    globalThis.fetch = ((_url: any, init: any) => new Promise((_resolve, reject) => {
      init?.signal?.addEventListener('abort', () => { aborted = true; reject(new Error('aborted')) })
    })) as unknown as typeof fetch
    try {
      const started = Date.now()
      await searchPlaces({ query: 'charlotte', lat: 35.22, lng: -80.84, autocomplete: true })
      expect(Date.now() - started).toBeLessThan(1500)
      expect(aborted).toBe(true)
    } finally {
      globalThis.fetch = realFetch
    }
  })

  test('a distant city stays above nearer, higher-ranked namesakes', async () => {
    // The 50 km proximity re-rank would put the cafe first; the locality layer
    // has already weighed the city's distance on its own scale.
    setLocalityIndexReady(true)
    const cafe = { id: 'node/1', name: 'Charlotte Cafe', text_rank: 1.2, distance_m: 2000 }
    const city = { id: 'relation/177415', name: 'Charlotte', text_rank: 0.49, distance_m: 850_000 }
    queue({ [LAYER.fts]: [cafe], [LAYER.localities]: [city] })
    const results = await searchPlaces({ query: 'charlotte', lat: 40.7, lng: -73.95, limit: 5 })
    expect(results.map((r: any) => r.id)).toEqual(['relation/177415', 'node/1'])
    expect(results[0]._pinned).toBeUndefined()
    expect(results[0]._locality).toBeUndefined()
  })

  test("a place's label node never returns through FTS once its boundary has absorbed it", async () => {
    setLocalityIndexReady(true)
    const labelNode = { id: 'node/262328235', name: 'Kreuzberg', text_rank: 1.5, distance_m: 900 }
    const artwork = { id: 'node/10132455019', name: 'Kreuzberg', text_rank: 1.5, distance_m: 800 }
    const boundary = {
      id: 'relation/55765', name: 'Kreuzberg', text_rank: 0.69, distance_m: 1200,
      absorbed_ids: ['node/262328235'],
    }
    queue({ [LAYER.fts]: [labelNode, artwork], [LAYER.localities]: [boundary] })
    const results = await searchPlaces({ query: 'kreuzberg', lat: 52.5, lng: 13.42, limit: 5 })
    expect(results.map((r: any) => r.id)).toEqual(['relation/55765', 'node/10132455019'])
    expect(results[0].absorbed_ids).toBeUndefined()
  })

  test('a place named exactly as typed leads code matches; a partial name does not', async () => {
    setLocalityIndexReady(true)
    const pub = { id: 'node/5324065566', name: 'Zur Mitte', text_rank: 0.98, distance_m: 3000 }
    const district = { id: 'relation/16347', name: 'Mitte', text_rank: 0.72, distance_m: 5000 }
    queue({ [LAYER.codes]: [pub], [LAYER.localities]: [district] })
    const exact = await searchPlaces({ query: 'mitte', lat: 52.5, lng: 13.42, limit: 5 })
    expect(exact.map((r: any) => r.id)).toEqual(['relation/16347', 'node/5324065566'])

    const airport = { id: 'way/1', name: 'Hollywood Burbank Airport', text_rank: 0.98, distance_m: 9000 }
    const town = { id: 'relation/2', name: 'Bury', text_rank: 0.4, distance_m: 8000 }
    queue({ [LAYER.codes]: [airport], [LAYER.localities]: [town] })
    const partial = await searchPlaces({ query: 'bur', lat: 34.2, lng: -118.36, limit: 5 })
    expect(partial.map((r: any) => r.id)).toEqual(['way/1', 'relation/2'])
  })

  test('a matched place does not wait out a slow FTS layer', async () => {
    // "New Jersey" is common words: FTS ran to the 10s statement timeout while
    // the locality layer had the state in milliseconds.
    setLocalityIndexReady(true)
    const state = { id: 'relation/224951', name: 'New Jersey', text_rank: 0.93, distance_m: 89_000 }
    mockExecute
      .mockImplementationOnce(() => new Promise(() => {})) // FTS (density probe): never settles
      .mockImplementationOnce(async () => [])              // codes
      .mockImplementationOnce(async () => [])              // abbrev
      .mockImplementationOnce(async () => [])              // transit routes
      .mockImplementationOnce(async () => [])              // transit stops
      .mockImplementationOnce(async () => [state])         // localities
    const started = Date.now()
    const results = await searchPlaces({ query: 'new jersey', lat: 40.71, lng: -73.96, autocomplete: true, limit: 5 })
    expect(results[0].id).toBe('relation/224951')
    expect(Date.now() - started).toBeLessThan(5000)
    // The probe gives up and the index searches run (and find nothing); a
    // place is a hit, so typeahead does not retry the slow query globally.
    // Two of the calls read "jersey" as the state "new" is in: once by name,
    // once with "new" as an airport code.
    expect(mockExecute).toHaveBeenCalledTimes(10)
  }, 15000)

  test('a misspelling with no namesake falls back to trigram', async () => {
    setLocalityIndexReady(true)
    const charlotte = { id: 'relation/177415', name: 'Charlotte', text_rank: 0.5, distance_m: 0 }
    mockExecute.mockImplementation(async (q: any) => (sqlOf(q).includes('name %') ? [charlotte] : []))
    const results = await searchPlaces({ query: 'charlote', lat: 35.22, lng: -80.84, autocomplete: true })
    expect(results[0]?.id).toBe('relation/177415')
  })

  test('a correctly spelled place that scored too low gets no look-alike', async () => {
    // "hickory" from New York matches Hickory, NC, too far away to qualify.
    setLocalityIndexReady(true)
    const lookalike = { id: 'relation/1', name: 'Hickory Hills', text_rank: 0.5, distance_m: 0 }
    const calls: string[] = []
    mockExecute.mockImplementation(async (q: any) => {
      const text = sqlOf(q)
      calls.push(text)
      if (text.includes('SELECT 1 FROM geo_places')) return [{ '?column?': 1 }] // the namesake exists
      return text.includes('name %') ? [lookalike] : []
    })
    const results = await searchPlaces({ query: 'hickory', lat: 40.76, lng: -73.99, autocomplete: true })
    expect(calls.some((t) => t.includes('name %'))).toBe(false)
    expect(results.map((r: any) => r.id)).not.toContain('relation/1')
  })

  test('the layer is skipped for category browses', async () => {
    setLocalityIndexReady(true)
    await searchPlaces({ query: 'coffee', categories: ['amenity/cafe'], autocomplete: true })
    expect(mockExecute).toHaveBeenCalledTimes(4)
  })

  test('a ZIP code leads the house numbers that share its digits', async () => {
    const restore = pelias([postalFeature, addressFeature])
    try {
      const results = await searchPlaces({ query: '11211', limit: 5 })
      expect(results.map((r: any) => r.categories[0])).toEqual(['pelias/postalcode', 'pelias/address'])
    } finally {
      restore()
    }
  })

  test('a numbered line leads the addresses its number starts', async () => {
    // "4 train" starts with a digit, so addresses lead — but the 4 is an exact
    // short-name match and must not be pushed out by "4 Trainor Place"s.
    const line = {
      id: 'transit-route/mta:4', kind: 'transit_route', name: 'Lexington Avenue Express',
      feed_id: 'mta', route_id: '4', route_short_name: '4', route_long_name: 'Lexington Avenue Express',
      route_type: 1, geometry: { type: 'Point', coordinates: [-73.97, 40.76] }, text_rank: 0.95, distance_m: 900,
    }
    const streets = Array.from({ length: 3 }, (_, i) => ({
      geometry: { coordinates: [-74, 40] },
      properties: { gid: `openaddresses:address:us/ny:t${i}`, source: 'openaddresses', layer: 'address', name: `4 Trainor Place ${i}`, housenumber: '4' },
    }))
    queue({ [LAYER.transitRoutes]: [line] })
    const restore = pelias(streets)
    try {
      const results = await searchPlaces({ query: '4 train', limit: 3 })
      expect(results.map((r: any) => r.id)[0]).toBe('transit-route/mta:4')
      expect(results[0]._strongLine).toBeUndefined()
    } finally {
      restore()
    }
  })

  test('a Pelias postal code yields to the OSM boundary for the same code', async () => {
    setLocalityIndexReady(true)
    const boundary = {
      id: 'relation/1', name: '11211', tags: { boundary: 'postal_code', postal_code: '11211' },
      text_rank: 0.7, distance_m: 100,
    }
    queue({ [LAYER.localities]: [boundary] })
    const restore = pelias([postalFeature, addressFeature])
    try {
      const results = await searchPlaces({ query: '11211', limit: 5 })
      expect(results.map((r: any) => r.id)).toEqual(['relation/1', 'pelias/openaddresses:address:us/nj:abc'])
    } finally {
      restore()
    }
  })

  test('asks Pelias for postal codes only when the query could be one', async () => {
    const urls: string[] = []
    const realFetch = globalThis.fetch
    globalThis.fetch = (async (url: string) => {
      urls.push(String(url))
      return Response.json({ features: [] })
    }) as typeof fetch
    try {
      await searchPlaces({ query: '11211', autocomplete: true })
      await searchPlaces({ query: 'brooklyn', autocomplete: true })
    } finally {
      globalThis.fetch = realFetch
    }
    const layers = urls
      .filter((u) => u.includes('/v1/autocomplete'))
      .map((u) => new URL(u).searchParams.get('layers'))
    expect(layers[0]).toContain('postalcode')
    expect(layers).toContain('address,street')
  })
})

// ── Resilience ────────────────────────────────────────────────────────────────

describe('searchPlaces — resilience', () => {
  test('FTS layer failure is caught — results from other layers still returned', async () => {
    mockExecute
      .mockImplementationOnce(async () => { throw new Error('DB connection lost') }) // FTS fails
      .mockImplementationOnce(async () => [{ id: 'node/1', name: 'Library', text_rank: 0.8, distance_m: null }]) // trigram ok
      .mockImplementationOnce(async () => []) // abbrev
    const results = await searchPlaces({ query: 'library', autocomplete: true })
    expect(Array.isArray(results)).toBe(true)
  })
})

describe('searchPlaces — corrected spellings', () => {
  // Every bound value in a query, nested fragments included. Drizzle keeps
  // them as bare values among the text chunks.
  const paramsOf = (q: any): unknown[] =>
    (q?.queryChunks ?? []).flatMap((c: any) =>
      c?.queryChunks ? paramsOf(c) : typeof c === 'object' && c !== null ? [] : [c])
  const mentions = (q: any, word: string) => paramsOf(q).some((v) => typeof v === 'string' && v.includes(word))
  const textOf = (q: any): string =>
    (q?.queryChunks ?? []).map((c: any) => (c?.queryChunks ? textOf(c) : Array.isArray(c?.value) ? c.value.join('') : '')).join('')
  const isNamed = (q: any) => textOf(q).includes('lower(unaccent(name)) IN')

  const store = { id: 'node/14003842716', name: "Men's Wearhouse", text_rank: 1, distance_m: 300 }
  const fixes = new Map([['warehouse', ['wearhouse']]])

  test('typeahead finds a place through the spelling the index uses', async () => {
    // The store is "Men's Wearhouse"; every exact pass misses it.
    mockCorrections.mockImplementation(async () => fixes)
    mockExecute.mockImplementation(async (q: any) => (mentions(q, 'wearhouse') ? [store] : []))
    const results = await searchPlaces({ query: "men's warehouse flatbush", lat: 40.684, lng: -73.976, autocomplete: true })
    expect(results.map((r: any) => r.id)).toEqual(['node/14003842716'])
  })

  test('typeahead that found something never looks for corrections', async () => {
    mockExecute.mockImplementationOnce(async () => [store]) // FTS (density probe)
    await searchPlaces({ query: "men's wearhouse", lat: 40.684, lng: -73.976, autocomplete: true })
    expect(mockCorrections).not.toHaveBeenCalled()
  })

  test('a submitted search runs the corrected pass beside trigram when short of results', async () => {
    mockCorrections.mockImplementation(async () => fixes)
    mockExecute.mockImplementation(async (q: any) => (mentions(q, 'wearhouse') ? [store] : []))
    const results = await searchPlaces({ query: "men's warehouse flatbush", lat: 40.684, lng: -73.976 })
    expect(results.map((r: any) => r.id)).toContain('node/14003842716')
  })

  test('a submitted search answered by a correction does not wait out trigram', async () => {
    // Trigram used to hold the response for its whole budget after the
    // corrected pass had already found the place.
    mockCorrections.mockImplementation(async () => fixes)
    mockExecute.mockImplementation(async (q: any) => {
      if (textOf(q).includes('AND name %')) return new Promise((r) => setTimeout(() => r([]), 2000))
      return mentions(q, 'wearhouse') ? [store] : []
    })
    const started = performance.now()
    const results = await searchPlaces({ query: "men's warehouse flatbush", lat: 40.684, lng: -73.976 })
    expect(results.map((r: any) => r.id)).toContain('node/14003842716')
    expect(performance.now() - started).toBeLessThan(1000)
  })

  describe('a place named the word a correction changed', () => {
    // Dimes (49 Canal St) is in OSM; no place has both "dimes" and "square".
    const dimes = { id: 'node/5215515121', name: 'Dimes', text_rank: 1, distance_m: 120 }
    const timesSquare = { id: 'node/7613305940', name: 'Times Square', text_rank: 0.75, distance_m: 4500 }
    const typo = new Map([['dimes', ['times']]])
    const respond = (named: any[], corrected: any[]) => async (q: any) =>
      isNamed(q) ? named : mentions(q, 'times') ? corrected : []

    test('outranks the corrected spelling in a submitted search', async () => {
      mockCorrections.mockImplementation(async () => typo)
      mockExecute.mockImplementation(respond([dimes], [timesSquare]))
      const results = await searchPlaces({ query: 'dimes square', lat: 40.7146, lng: -73.9916 })
      expect(results.map((r: any) => r.id)).toEqual(['node/5215515121', 'node/7613305940'])
    })

    test('is found when another word of the query is too common to search', async () => {
      setLexemeStats({ square: 0.02 }, 219_000_000)
      mockCorrections.mockImplementation(async () => new Map([['dimes', ['times']], ['square', ['squares']]]))
      mockExecute.mockImplementation(respond([dimes], [timesSquare]))
      const results = await searchPlaces({ query: 'dimes square', lat: 40.7146, lng: -73.9916 })
      expect(results[0].id).toBe('node/5215515121')
    })

    test('outranks the corrected spelling in typeahead', async () => {
      mockCorrections.mockImplementation(async () => typo)
      mockExecute.mockImplementation(respond([dimes], [timesSquare]))
      const results = await searchPlaces({ query: 'dimes square', lat: 40.7146, lng: -73.9916, autocomplete: true })
      expect(results[0].id).toBe('node/5215515121')
    })

    test('yields to a correction that kept more of the typed words', async () => {
      const named = { id: 'node/9', name: 'Warehouse', text_rank: 1, distance_m: 100 }
      mockCorrections.mockImplementation(async () => fixes)
      mockExecute.mockImplementation(async (q: any) => (isNamed(q) ? [named] : mentions(q, 'wearhouse') ? [store] : []))
      const results = await searchPlaces({ query: "men's warehouse flatbush", lat: 40.684, lng: -73.976 })
      expect(results[0].id).toBe('node/14003842716')
      expect(results.map((r: any) => r.id)).not.toContain('node/9')
    })

    test('is left out when the corrections kept that word as typed', async () => {
      // "prospect" matched as typed in Prospect Park; only "prak" was changed.
      const town = { id: 'node/1', name: 'Prospect', text_rank: 1, distance_m: 100 }
      const park = { id: 'way/2', name: 'Prospect Park', text_rank: 0.9, distance_m: 200 }
      mockCorrections.mockImplementation(async () => new Map([['prospect', ['prospects']], ['prak', ['park']]]))
      mockExecute.mockImplementation(async (q: any) => (isNamed(q) ? [town] : mentions(q, 'park') ? [park] : []))
      const results = await searchPlaces({ query: 'prospect prak', lat: 40.66, lng: -73.97 })
      expect(results.map((r: any) => r.id)).toEqual(['way/2'])
    })
  })

  test('a submitted search that filled its limit looks for no corrections', async () => {
    const full = Array.from({ length: 5 }, (_, i) => ({ id: `node/${i}`, name: `Warehouse ${i}`, text_rank: 1, distance_m: 100 }))
    mockExecute.mockImplementationOnce(async () => full) // FTS
    await searchPlaces({ query: 'warehouse', lat: 40.684, lng: -73.976, limit: 5 })
    expect(mockCorrections).not.toHaveBeenCalled()
  })
})

// ── Large areas and name-shaped codes ───────────────────────────────────────

describe('searchPlaces — "central park" typed in Midtown', () => {
  // Midtown is dense with rows named for the park, so the probe of the
  // nearest rows answers alone and never reaches the park's centroid 2 km
  // north. Rows named Central Park elsewhere carry it as ref or alt_name.
  const park = { id: 'way/427818536', name: 'Central Park', text_rank: 1.65, distance_m: 2000 }
  const nearby = Array.from({ length: 25 }, (_, i) => (
    { id: `node/${i + 1}`, name: `Central Park South ${i + 1}`, text_rank: 1.08, distance_m: 200 }))
  const shoeStore = { id: 'way/1346398225', name: 'DSW', text_rank: 0.98, distance_m: 407_942 }
  const garland = { id: 'way/300165448', name: 'Garland Central Park', text_rank: 0.98, distance_m: 2_193_673 }

  const answer = (q: any) => {
    const text = sqlOf(q)
    if (text.includes('codes @>')) return [garland, shoeStore]
    if (text.includes('area_m2 >= 100000')) return [park]
    if (text.includes('ORDER BY centroid <->') && text.includes('LIMIT')) return nearby
    return []
  }

  test('a large area the probe cannot reach still leads typeahead', async () => {
    setLargeAreaIndexReady(true)
    mockExecute.mockImplementation(async (q: any) => answer(q))
    const results = await searchPlaces({ query: 'central park', lat: 40.7649, lng: -73.98, autocomplete: true, limit: 10 })
    expect(results[0].id).toBe('way/427818536')
  })

  test('a large area still leads when the probe fills the typeahead pool', async () => {
    setLargeAreaIndexReady(true)
    const crowd = Array.from({ length: 200 }, (_, i) => (
      { id: `node/${i + 1}`, name: `Central Park West ${i + 1}`, text_rank: 1.08, distance_m: 300 }))
    mockExecute.mockImplementation(async (q: any) => {
      const text = sqlOf(q)
      if (text.includes('area_m2 >= 100000')) return [park]
      return text.includes('ORDER BY centroid <->') && text.includes('LIMIT') ? crowd : []
    })
    const results = await searchPlaces({ query: 'central park', lat: 40.7649, lng: -73.98, autocomplete: true, limit: 10 })
    expect(results[0].id).toBe('way/427818536')
  })

  test('the large-area stage waits for three letters of the last word', async () => {
    // "pa:*" matches ~50K large areas nationally and names none of them yet.
    setLargeAreaIndexReady(true)
    mockExecute.mockImplementation(async (q: any) => answer(q))
    await searchPlaces({ query: 'central pa', lat: 40.7649, lng: -73.98, autocomplete: true })
    const calls = mockExecute.mock.calls.map((c: any[]) => sqlOf(c[0]))
    expect(calls.some((t) => t.includes('area_m2 >= 100000'))).toBe(false)
  })

  test('the large-area stage stays off until its index exists', async () => {
    mockExecute.mockImplementation(async (q: any) => answer(q))
    await searchPlaces({ query: 'central park', lat: 40.7649, lng: -73.98, autocomplete: true })
    const calls = mockExecute.mock.calls.map((c: any[]) => sqlOf(c[0]))
    expect(calls.some((t) => t.includes('area_m2 >= 100000'))).toBe(false)
  })

  test('a ref or alt_name matching a multi-word query is not pinned', async () => {
    setLargeAreaIndexReady(true)
    mockExecute.mockImplementation(async (q: any) => answer(q))
    const results = await searchPlaces({ query: 'central park', lat: 40.7649, lng: -73.98, autocomplete: true, limit: 10 })
    const ids = results.map((r: any) => r.id)
    // Both are hundreds of km away; the nearby matches outrank them.
    expect(ids).not.toContain('way/1346398225')
    expect(ids).not.toContain('way/300165448')
  })

  test('a typo is corrected nearby even when the exact words matched something', async () => {
    // "prospect prak": the town of Prospect matched, so the empty-result
    // retry never ran and the park went unsuggested.
    setLocalityIndexReady(true)
    setLargeAreaIndexReady(true)
    const town = { id: 'relation/1', name: 'Prospect', text_rank: 0.5, distance_m: 117_000 }
    const prospectPark = { id: 'way/2', name: 'Prospect Park', text_rank: 1.2, distance_m: 8000 }
    mockHasMisspelling.mockImplementation(async () => true)
    mockCorrections.mockImplementation(async () => new Map([['prak', ['park']]]))
    // The first large-area search is the exact words; the second, corrected.
    let areaSearches = 0
    mockExecute.mockImplementation(async (q: any) => {
      const text = sqlOf(q)
      if (text.includes('area_m2 >= 100000')) return areaSearches++ ? [prospectPark] : []
      return text.includes('admin_level') ? [town] : []
    })
    const results = await searchPlaces({ query: 'prospect prak', lat: 40.7649, lng: -73.98, autocomplete: true, limit: 10 })
    expect(results.map((r: any) => r.id)).toContain('relation/1')
    expect(results.map((r: any) => r.id)).toContain('way/2')
  })

  test('a nearby alt_name match outranks a far exact name once text matches fill the limit', async () => {
    // "penn station" in Midtown: the subway station is alt_name=Penn Station,
    // and a platform 15 km away is named exactly that.
    const subway = { id: 'node/5111472122', name: '34th Street–Penn Station', distance_m: 641 }
    const platform = { id: 'node/12188143718', name: 'Penn Station', text_rank: 1.65, distance_m: 15_415 }
    const artwork = Array.from({ length: 5 }, (_, i) => (
      { id: `node/${i + 1}`, name: 'Penn Station Eagle', text_rank: 1.03, distance_m: 900 }))
    mockExecute.mockImplementation(async (q: any) => {
      const text = sqlOf(q)
      if (text.includes('codes @>')) return [{ ...subway, text_rank: 1.65 }]
      if (text.includes('FROM geo_places') && text.includes('ts @@')) {
        return [platform, ...artwork, { ...subway, text_rank: 0.7 }]
      }
      return []
    })
    const results = await searchPlaces({ query: 'penn station', lat: 40.7549, lng: -73.984, limit: 5 })
    expect(results[0].id).toBe('node/5111472122')
    expect(results[0].text_rank).toBe(1.65)
  })

  test('a long single word matched by alt_name is not pinned', async () => {
    const farCafe = { id: 'node/1', name: 'The Bean Scene', text_rank: 1.65, distance_m: 620_000 }
    const starbucks = { id: 'node/2', name: 'Starbucks', text_rank: 1.65, distance_m: 100 }
    mockExecute.mockImplementation(async (q: any) => {
      const text = sqlOf(q)
      if (text.includes('codes @>')) return [farCafe]
      return text.includes('ts @@') ? [starbucks] : []
    })
    const results = await searchPlaces({ query: 'starbucks', lat: 40.7549, lng: -73.984, limit: 5 })
    expect(results[0].id).toBe('node/2')
  })

  test('a code-shaped query is still pinned regardless of distance', async () => {
    const airport = { id: 'way/1', name: 'John F. Kennedy International Airport', text_rank: 0.98, distance_m: 900_000 }
    const cafe = { id: 'node/2', name: 'JFK Cafe', text_rank: 1.5, distance_m: 100 }
    mockExecute.mockImplementation(async (q: any) => {
      const text = sqlOf(q)
      if (text.includes('codes @>')) return [airport]
      return text.includes('ts @@') ? [cafe] : []
    })
    const results = await searchPlaces({ query: 'jfk', lat: 35.22, lng: -80.84, limit: 5 })
    expect(results[0].id).toBe('way/1')
  })
})

describe('searchPlaces — reviews', () => {
  test('a place whose reviews match joins a submitted search after the name matches', async () => {
    const named = { id: 'node/1', name: 'Ramen Ya', text_rank: 1.2, distance_m: null }
    const reviewed = { id: 'node/2', name: 'Kaiju', text_rank: 0.6, distance_m: null }
    mockExecute.mockImplementationOnce(async () => [named])
    mockReviewLayer.mockImplementationOnce(async () => [{ ...named, text_rank: 0.6 }, reviewed])
    const results = await searchPlaces({ query: 'ramen' })
    expect(results.map((r: any) => r.id)).toEqual(['node/1', 'node/2'])
    expect(results[0].text_rank).toBe(1.2)
  })

  test('typeahead and address searches leave reviews out', async () => {
    await searchPlaces({ query: 'ramen', lat: 40.7, lng: -74, autocomplete: true })
    await searchPlaces({ query: '350 5th ave' })
    expect(mockReviewLayer).not.toHaveBeenCalled()
  })
})
