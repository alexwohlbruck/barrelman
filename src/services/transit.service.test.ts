/**
 * Tests for the transit routing service (MOTIS client + adapter).
 *
 * Validates:
 *   - MOTIS OTPAPI response parsing and adaptation
 *   - Polyline decoding accuracy
 *   - Error handling for MOTIS failures
 *   - Edge cases: empty itineraries, missing fields, malformed data
 */

import { describe, test, expect, mock, beforeEach } from 'bun:test'

// Track db.execute calls so we return different stops for origin vs
// destination. Reset in beforeEach.
let dbCallIndex = 0

/** Rows for a test that drives one specific query; null keeps the stop-pair
 *  behaviour every routing test relies on. A function is called with the SQL
 *  text, for a test whose service issues more than one query. Reset in
 *  beforeEach. */
let dbRows: any[] | ((sql: string) => any[]) | null = null
/** SQL the service generated, for a test that asserts on its shape. */
let dbStatements: any[] = []

// Mock the database so getNearbyStops returns controlled stops without a
// real PostgreSQL connection. Each call alternates between an origin stop
// and a destination stop, producing exactly one stop pair per test.
// Spread the real module: a bare replacement drops `connection` and the
// ensure*Schema helpers for every file loaded after this one. See the note in
// motis-config.test.ts.
const actualDb = await import('../db')

mock.module('../db', () => ({
  ...actualDb,
  db: {
    execute: async (query: any) => {
      dbStatements.push(query)
      if (typeof dbRows === 'function') {
        const text = (query?.queryChunks ?? [])
          .flatMap((chunk: any) => chunk?.value ?? [])
          .join(' ')
        return dbRows(text)
      }
      if (dbRows) return dbRows
      dbCallIndex++
      const isOrigin = dbCallIndex % 2 === 1
      return [{
        stop_id: isOrigin ? 'mock_stop_origin' : 'mock_stop_dest',
        station_id: isOrigin ? 'mock_stop_origin' : 'mock_stop_dest',
        feed_id: 'mock_feed',
        stop_name: isOrigin ? 'Mock Origin Stop' : 'Mock Dest Stop',
        stop_code: null,
        stop_lat: isOrigin ? 35.23 : 35.77,
        stop_lon: isOrigin ? -80.84 : -78.64,
        location_type: 0,
        parent_station: null,
        wheelchair_boarding: 0,
        platform_code: null,
        distance: 50,
      }]
    },
  },
}))

import {
  getTransitRoute,
  getIntermodalRoute,
  motisStreetRouting,
  noItineraryWarnings,
  getRoutesForStop,
  checkMotisHealth,
  extractFare,
  countFarePayments,
  skipDetourRides,
  rankItineraries,
  boardsRailOrFerry,
  MotisError,
  type TransitRouteRequest,
  type TransitItinerary,
  type TransitLeg,
} from './transit.service'

// ── Fixtures ────────────────────────────────────────────────────────

/** Minimal MOTIS OTPAPI response with one itinerary */
function makeMotisResponse(overrides: any = {}) {
  return {
      from: { name: 'Origin', lat: 35.23, lon: -80.84 },
      to: { name: 'Destination', lat: 35.77, lon: -78.64 },
      itineraries: [
        {
          duration: 3600,
          startTime: 1700000000000,
          endTime: 1700003600000,
          walkTime: 300,
          transitTime: 3000,
          waitingTime: 300,
          walkDistance: 400,
          transfers: 0,
          legs: [
            {
              mode: 'WALK',
              from: { name: 'Origin', lat: 35.23, lon: -80.84, departure: 1700000000000 },
              to: { name: 'Stop A', lat: 35.24, lon: -80.83, arrival: 1700000300000, stopId: 'stop_a' },
              startTime: 1700000000000,
              endTime: 1700000300000,
              duration: 300,
              distance: 400,
              legGeometry: { points: '_p~iF~ps|U', length: 2 },
            },
            {
              mode: 'BUS',
              from: {
                name: 'Stop A', lat: 35.24, lon: -80.83, stopId: 'stop_a',
                departure: 1700000300000,
              },
              to: {
                name: 'Stop B', lat: 35.50, lon: -79.50, stopId: 'stop_b',
                arrival: 1700003300000,
              },
              startTime: 1700000300000,
              endTime: 1700003300000,
              duration: 3000,
              distance: 15000,
              route: '9',
              routeShortName: '9',
              routeLongName: 'Route 9 - Downtown',
              routeColor: 'FF0000',
              routeTextColor: 'FFFFFF',
              agencyName: 'CATS',
              agencyId: 'cats',
              tripId: 'trip_123',
              headsign: 'Downtown',
              tripTo: { name: 'Transit Center', stopId: 'stop_tc', lat: 35.6, lon: -79.4 },
              routeId: 'route_9',
              legGeometry: { points: '_p~iF~ps|U_ulLnnqC', length: 3 },
              intermediateStops: [
                {
                  name: 'Stop C', lat: 35.35, lon: -80.10, stopId: 'stop_c',
                  arrival: 1700001500000, departure: 1700001530000,
                },
              ],
            },
            {
              mode: 'WALK',
              from: { name: 'Stop B', lat: 35.50, lon: -79.50, departure: 1700003300000, stopId: 'stop_b' },
              to: { name: 'Destination', lat: 35.77, lon: -78.64, arrival: 1700003600000 },
              startTime: 1700003300000,
              endTime: 1700003600000,
              duration: 300,
              distance: 350,
              legGeometry: { points: '_p~iF~ps|U', length: 2 },
            },
          ],
          ...overrides,
        },
      ],
  }
}

function mockFetch(responseBody: any, status = 200): any {
  return mock(async () => ({
    ok: status >= 200 && status < 300,
    status,
    text: async () => JSON.stringify(responseBody),
    json: async () => responseBody,
  }))
}

// ── Tests ───────────────────────────────────────────────────────────

describe('getTransitRoute', () => {
  beforeEach(() => {
    dbCallIndex = 0
  })

  // The MOTIS fixture's bus leaves at 22:18:20, a 19-minute walk from the origin.
  const baseRequest: TransitRouteRequest = {
    from: { lat: 35.23, lng: -80.84 },
    to: { lat: 35.77, lng: -78.64 },
    time: '2023-11-14T21:30:00Z',
  }

  test('drops a train the rider cannot walk to in time', async () => {
    // Asked for 22:13:20 exactly, but the walk to the platform takes time.
    const fetchFn = mockFetch(makeMotisResponse())
    const late = await getTransitRoute({ ...baseRequest, time: '2023-11-14T22:13:20Z' }, fetchFn)
    expect(late.itineraries).toHaveLength(0)
  })

  test('drops a train that arrives too late to walk to the destination by the asked time', async () => {
    // The trip ends at 23:13:20; the egress walk takes longer than zero.
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getTransitRoute(
      { ...baseRequest, time: '2023-11-14T23:13:20Z', arriveBy: true }, fetchFn,
    )
    expect(result.itineraries).toHaveLength(0)
  })

  test('parses a standard MOTIS response into our format', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getTransitRoute(baseRequest, fetchFn)

    expect(result.itineraries).toHaveLength(1)

    const itin = result.itineraries[0]
    expect(itin.transitTime).toBe(3000)
    expect(itin.transfers).toBe(0)
    // The ride, with our walks in place of MOTIS's
    expect(itin.legs.map((l) => l.mode)).toEqual(['WALK', 'BUS', 'WALK'])
  })

  test('walks from the origin to the stop and from the stop to the destination', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const [itin] = (await getTransitRoute(baseRequest, fetchFn)).itineraries
    const [access, ride, egress] = itin.legs

    expect(access.mode).toBe('WALK')
    expect(access.transitLeg).toBe(false)
    expect(access.from).toMatchObject({ name: 'Origin', lat: 35.23, lng: -80.84 })
    expect(access.to).toMatchObject({ name: 'Stop A', stopId: 'stop_a' })
    expect(access.endTime).toBe(ride.startTime)
    expect(access.routeShortName).toBeUndefined()
    expect(egress.from.stopId).toBe('stop_b')
    expect(egress.to).toMatchObject({ name: 'Destination', lat: 35.77, lng: -78.64 })
    expect(egress.startTime).toBe(ride.endTime)
    expect(itin.startTime).toBe(access.startTime)
    expect(itin.endTime).toBe(egress.endTime)
    expect(itin.duration).toBe(3000 + access.duration + egress.duration)
    expect(itin.walkTime).toBe(access.duration + egress.duration)
  })

  test('adapts transit legs with full route metadata', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getTransitRoute(baseRequest, fetchFn)

    const busLeg = result.itineraries[0].legs[1]
    expect(busLeg.mode).toBe('BUS')
    expect(busLeg.transitLeg).toBe(true)
    expect(busLeg.routeShortName).toBe('9')
    expect(busLeg.routeLongName).toBe('Route 9 - Downtown')
    expect(busLeg.routeColor).toBe('FF0000')
    expect(busLeg.routeTextColor).toBe('FFFFFF')
    expect(busLeg.agencyName).toBe('CATS')
    expect(busLeg.tripId).toBe('trip_123')
    expect(busLeg.headsign).toBe('Downtown')
    expect(busLeg.lastStopName).toBe('Transit Center')
    expect(busLeg.lastStopId).toBe('stop_tc')
    expect(busLeg.routeId).toBe('route_9')

    // Intermediate stops
    expect(busLeg.intermediateStops).toHaveLength(1)
    expect(busLeg.intermediateStops![0].name).toBe('Stop C')
    expect(busLeg.intermediateStops![0].stopId).toBe('stop_c')
  })

  test('converts epoch timestamps to ISO 8601', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getTransitRoute(baseRequest, fetchFn)

    // 1700000300000 = 2023-11-14T22:18:20.000Z
    const leg = result.itineraries[0].legs[1]
    expect(leg.startTime).toBe(new Date(1700000300000).toISOString())
    expect(leg.from.departure).toBe(new Date(1700000300000).toISOString())
  })

  test('decodes polyline geometry into GeoJSON coordinates', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getTransitRoute(baseRequest, fetchFn)

    const busLeg = result.itineraries[0].legs[1]
    expect(busLeg.geometry).toBeDefined()
    expect(busLeg.geometry!.type).toBe('LineString')
    expect(busLeg.geometry!.coordinates.length).toBeGreaterThan(0)

    // Each coordinate should be [lng, lat]
    for (const coord of busLeg.geometry!.coordinates) {
      expect(coord).toHaveLength(2)
      expect(typeof coord[0]).toBe('number')
      expect(typeof coord[1]).toBe('number')
    }
  })

  test('decodes geometry at the precision MOTIS states', async () => {
    const response = makeMotisResponse()
    response.itineraries[0].legs[1].legGeometry = { points: '_p~iF~ps|U', precision: 5 } as any
    const [itin] = (await getTransitRoute(baseRequest, mockFetch(response))).itineraries
    expect(itin.legs[1].geometry!.coordinates[0]).toEqual([-120.2, 38.5])
  })

  test('handles empty itineraries response', async () => {
    const fetchFn = mockFetch({ itineraries: [] })
    const result = await getTransitRoute(baseRequest, fetchFn)

    expect(result.itineraries).toHaveLength(0)
  })

  test('handles response with no plan object', async () => {
    const fetchFn = mockFetch({ error: 'No trips found' })
    const result = await getTransitRoute(baseRequest, fetchFn)

    expect(result.itineraries).toHaveLength(0)
  })

  test('reports a MOTIS outage instead of passing it off as no route', async () => {
    const fetchFn = mockFetch({ error: 'Internal error' }, 500)
    await expect(getTransitRoute(baseRequest, fetchFn)).rejects.toBeInstanceOf(MotisError)
  })

  test('drops a stop missing from the timetable and searches again', async () => {
    // 404: the stop is in PostGIS but not in the baked MOTIS timetable.
    dbRows = () => [
      { feed_id: 'f', stop_id: 'unbaked', stop_lat: 35.24, stop_lon: -80.83 },
      { feed_id: 'f', stop_id: 'baked', stop_lat: 35.24, stop_lon: -80.83 },
    ]
    const fetchFn: any = mock(async (_url: string, init: any) => {
      const missing = init.body.includes('f_unbaked')
      const body = missing ? { error: 'Could not find timetable location "f_unbaked"' } : makeMotisResponse()
      return { ok: !missing, status: missing ? 404 : 200, text: async () => JSON.stringify(body), json: async () => body }
    })
    const result = await getTransitRoute(baseRequest, fetchFn)
    dbRows = null

    expect(result.itineraries).toHaveLength(1)
    const retried = fetchFn.mock.calls.map((c: any[]) => c[1].body).filter((b: string) => !b.includes('f_unbaked'))
    expect(retried.length).toBe(2)
  })

  test('drops as many missing stops as there are, and remembers them', async () => {
    const missing = Array.from({ length: 40 }, (_, i) => `gone${i}`)
    dbRows = () => [...missing, 'there'].map((stop_id) => ({ feed_id: 'f', stop_id, stop_lat: 35.24, stop_lon: -80.83 }))
    const fetchFn: any = mock(async (_url: string, init: any) => {
      const first = /f_gone\d+/.exec(init.body)?.[0]
      const body = first ? { error: `Could not find timetable location "${first}"` } : makeMotisResponse()
      return { ok: !first, status: first ? 404 : 200, text: async () => JSON.stringify(body), json: async () => body }
    })
    expect((await getTransitRoute(baseRequest, fetchFn)).itineraries).toHaveLength(1)
    fetchFn.mockClear()
    await getTransitRoute(baseRequest, fetchFn)
    dbRows = null
    expect(fetchFn).toHaveBeenCalledTimes(2)
  })

  test('searches again without a stop MOTIS has across town', async () => {
    dbRows = () => [
      { feed_id: 'moved', stop_id: '272', stop_lat: 35.23, stop_lon: -80.84 },
      { feed_id: 'f', stop_id: 'baked', stop_lat: 35.24, stop_lon: -80.83 },
    ]
    const across = makeMotisResponse()
    across.itineraries[0].legs[1].from = { ...across.itineraries[0].legs[1].from!, stopId: 'moved_272', lat: 35.5, lon: -80.4 }
    const fetchFn: any = mock(async (_url: string, init: any) => {
      const body = init.body?.includes('moved_272') ? across : makeMotisResponse()
      return { ok: true, status: 200, text: async () => JSON.stringify(body), json: async () => body }
    })
    const result = await getTransitRoute(baseRequest, fetchFn)
    dbRows = null

    expect(result.itineraries).toHaveLength(1)
    expect(result.itineraries[0].legs[1].from.stopId).toBe('stop_a')
    const bodies = fetchFn.mock.calls.flatMap((c: any[]) => (c[1].body ? [JSON.parse(c[1].body)] : []))
    expect(bodies).toHaveLength(4)
    expect(Object.keys(bodies[0].fromOffsets[0])).toEqual(['stopId', 'duration'])
  })

  test('gives up when MOTIS refuses a stop it was not sent', async () => {
    const fetchFn = mockFetch({ error: 'Could not find timetable location "f_other"' }, 404)
    await expect(getTransitRoute(baseRequest, fetchFn)).rejects.toBeInstanceOf(MotisError)
    expect(fetchFn).toHaveBeenCalledTimes(2)
  })

  test('builds correct MOTIS URL with query parameters', async () => {
    const fetchFn = mockFetch(makeMotisResponse())

    const oldUrl = process.env.MOTIS_URL
    process.env.MOTIS_URL = 'http://test-motis:9090'

    try {
      await getTransitRoute({
        ...baseRequest,
        arriveBy: true,
        numItineraries: 3,
        maxTransfers: 2,
        wheelchair: true,
        transitModes: ['SUBWAY', 'RAIL'],
      }, fetchFn)

      const calledUrl = (fetchFn as any).mock.calls[0][0] as string
      expect(calledUrl).toContain('http://test-motis:9090/api/v6/plan')
      expect(calledUrl).toContain('fromPlace=35.23%2C-80.84')
      expect(calledUrl).toContain('toPlace=35.77%2C-78.64')
      expect(calledUrl).toContain('arriveBy=true')
      expect(calledUrl).toContain('numItineraries=3')
      expect(calledUrl).toContain('maxTransfers=2')
      expect(calledUrl).toContain('wheelchair=true')
      expect(calledUrl).toContain('transitModes=SUBWAY%2CRAIL')
      expect(calledUrl).toContain('additionalTransferTime=3')
    } finally {
      if (oldUrl === undefined) delete process.env.MOTIS_URL
      else process.env.MOTIS_URL = oldUrl
    }
  })

  test('starts and ends at every stop within walking range', async () => {
    let call = 0
    dbRows = () => {
      const end = call++ === 0 ? 'o' : 'd'
      return [1, 2, 3, 4, 5, 6].map((i) => ({ feed_id: 'f', stop_id: `${end}${i}`, stop_lat: 35.24, stop_lon: -80.83 }))
    }
    const fetchFn = mockFetch({ itineraries: [] })
    await getTransitRoute(baseRequest, fetchFn)
    dbRows = null

    const [plain] = (fetchFn as any).mock.calls.map((c: any[]) => JSON.parse(c[1].body))
    expect(plain.fromOffsets.map((o: any) => o.stopId)).toEqual(['f_o1', 'f_o2', 'f_o3', 'f_o4', 'f_o5', 'f_o6'])
    expect(plain.toOffsets).toHaveLength(6)
    expect(plain.fromOffsets[0].duration).toBeGreaterThan(0)
  })

  test('searches again with walking weighed double', async () => {
    const fetchFn = mockFetch({ itineraries: [] })
    await getTransitRoute(baseRequest, fetchFn)

    const calls = (fetchFn as any).mock.calls.map((c: any[]) => ({ url: new URL(c[0]), body: JSON.parse(c[1].body) }))
    expect(calls).toHaveLength(2)
    const [plain, weighed] = calls
    expect(plain.url.searchParams.get('transferTimeFactor')).toBeNull()
    expect(weighed.url.searchParams.get('transferTimeFactor')).toBe('2')
    expect(weighed.body.fromOffsets[0].duration).toBe(plain.body.fromOffsets[0].duration * 2)
  })

  test('shows transfer walks at their real length from the weighed search', async () => {
    const response = makeMotisResponse()
    const legs = response.itineraries[0].legs
    const stopD = { name: 'Stop D', lat: 35.51, lon: -79.51, stopId: 'stop_d' }
    legs.splice(2, 0,
      {
        mode: 'WALK', from: { ...legs[1].to, departure: 1700003300000 }, to: { ...stopD, arrival: 1700003580000 },
        // 3 min pad plus a 100 s footpath weighed double
        startTime: 1700003300000, endTime: 1700003580000, duration: 380, distance: 150,
      } as any,
      {
        ...legs[1], tripId: 'trip_2', from: { ...stopD, departure: 1700003600000 },
        to: { ...legs[1].to, arrival: 1700003900000 }, startTime: 1700003600000, endTime: 1700003900000,
      },
    )
    const fetchFn: any = mock(async (url: string) => {
      const body = url.includes('transferTimeFactor') ? response : { itineraries: [] }
      return { ok: true, status: 200, text: async () => JSON.stringify(body), json: async () => body }
    })
    const [itin] = (await getTransitRoute(baseRequest, fetchFn)).itineraries
    const transfer = itin.legs[2]
    expect(transfer.mode).toBe('WALK')
    expect(transfer.duration).toBe(100)
    expect(transfer.endTime).toBe(new Date(1700003400000).toISOString())
    expect(itin.legs[3].startTime).toBe(new Date(1700003600000).toISOString())
  })

  test('handles legs with missing optional fields gracefully', async () => {
    const sparseResponse = {
        itineraries: [{
          duration: 1800,
          startTime: 1700000000000,
          endTime: 1700001800000,
          legs: [{
            mode: 'BUS',
            from: { lat: 35.23, lon: -80.84 },
            to: { lat: 35.50, lon: -79.50 },
            startTime: 1700000000000,
            endTime: 1700001800000,
            // No name, no route info, no geometry, no intermediate stops
          }],
        }],
    }

    const fetchFn = mockFetch(sparseResponse)
    const result = await getTransitRoute(baseRequest, fetchFn)

    const leg = result.itineraries[0].legs[1]
    expect(leg.mode).toBe('BUS')
    expect(leg.from.name).toBe('')
    expect(leg.geometry).toBeUndefined()
    expect(leg.routeShortName).toBeUndefined()
    expect(leg.intermediateStops).toBeUndefined()
  })

  test('handles multi-transfer itinerary', async () => {
    const multiTransferResponse = makeMotisResponse({ transfers: 2 })
    // Add more legs
    multiTransferResponse.itineraries[0].legs.splice(2, 0,
      {
        mode: 'WALK',
        from: { name: 'Stop B', lat: 35.50, lon: -79.50, departure: 1700003300000 },
        to: { name: 'Stop D', lat: 35.55, lon: -79.40, arrival: 1700003500000, stopId: 'stop_d' },
        startTime: 1700003300000,
        endTime: 1700003500000,
        duration: 200,
        distance: 250,
      },
      {
        mode: 'RAIL',
        from: { name: 'Stop D', lat: 35.55, lon: -79.40, stopId: 'stop_d', departure: 1700003600000 },
        to: { name: 'Stop E', lat: 35.70, lon: -78.80, stopId: 'stop_e', arrival: 1700005200000 },
        startTime: 1700003600000,
        endTime: 1700005200000,
        duration: 1600,
        distance: 30000,
        routeShortName: 'Blue',
        routeColor: '0000FF',
        agencyName: 'Amtrak',
        headsign: 'Raleigh',
      },
    )

    const fetchFn = mockFetch(multiTransferResponse)
    const result = await getTransitRoute(baseRequest, fetchFn)

    const legs = result.itineraries[0].legs.slice(1, -1)
    expect(legs.map(l => l.mode)).toEqual(['BUS', 'WALK', 'RAIL'])

    // RAIL leg should have its own route info
    expect(legs[2].routeShortName).toBe('Blue')
    expect(legs[2].routeColor).toBe('0000FF')
    expect(legs[2].agencyName).toBe('Amtrak')
  })

  test('uses current time when no time specified', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const before = new Date()

    await getTransitRoute({
      from: { lat: 35.23, lng: -80.84 },
      to: { lat: 35.77, lng: -78.64 },
    }, fetchFn)

    const calledUrl = (fetchFn as any).mock.calls[0][0] as string
    // queryMotis uses `time=` with ISO 8601 datetime, not `date=`
    expect(calledUrl).toContain('time=')
    const todayStr = before.toISOString().split('T')[0]
    expect(calledUrl).toContain(todayStr)
  })
})

// ── extractFare (GTFS Fares v2 via MOTIS withFares) ─────────────────────────

describe('extractFare', () => {
  const product = (amount: number, extra: any = {}) => ({
    name: 'fare', amount, currency: 'USD', ...extra,
  })

  test('sums default-category products across fare legs', () => {
    const fare = extractFare({
      fareTransfers: [
        { effectiveFareLegProducts: [[[product(2.5)]]] },
        { effectiveFareLegProducts: [[[product(2.2)]]] },
      ],
    })
    expect(fare).toEqual({ currency: 'USD', amount: 4.7 })
  })

  test('prefers the default rider category over the first alternative', () => {
    const fare = extractFare({
      fareTransfers: [
        {
          effectiveFareLegProducts: [
            [
              [product(1.25, { riderCategory: { riderCategoryName: 'reduced' } })],
              [product(2.5, { riderCategory: { riderCategoryName: 'adult', isDefaultFareCategory: true } })],
            ],
          ],
        },
      ],
    })
    expect(fare).toEqual({ currency: 'USD', amount: 2.5 })
  })

  test('returns undefined when any fare leg is unpriced (partial data)', () => {
    // Tram leg priced, MTA leg without fare data — total is unknown.
    const fare = extractFare({
      fareTransfers: [
        { effectiveFareLegProducts: [[[product(2.5)]]] },
        { effectiveFareLegProducts: [[]] },
      ],
    })
    expect(fare).toBeUndefined()
  })

  test('free system reports an explicit zero fare', () => {
    const fare = extractFare({
      fareTransfers: [{ effectiveFareLegProducts: [[[product(0)]]] }],
    })
    expect(fare).toEqual({ currency: 'USD', amount: 0 })
  })

  test('returns undefined without fare data', () => {
    expect(extractFare({})).toBeUndefined()
    expect(extractFare({ fareTransfers: [] })).toBeUndefined()
  })
})

describe('getRoutesForStop', () => {
  /**
   * A station's own lines and the ones a transfer reaches are different
   * answers, and merging them is what put the A and C — a separate Chambers St
   * complex, no free transfer — on a Brooklyn Bridge–City Hall board. The
   * query decides which is which; this pins the contract it reports it under.
   */
  beforeEach(() => {
    dbRows = null
    dbStatements = []
  })

  const row = (shortName: string, atStation: boolean) => ({
    route_id: shortName, feed_id: '5', route_short_name: shortName,
    route_long_name: `${shortName} line`, route_type: 1,
    route_color: '00933C', route_text_color: 'FFFFFF',
    agency_name: 'MTA New York City Transit', at_station: atStation,
  })

  test('marks a line calling here apart from one a transfer reaches', async () => {
    dbRows = [row('4', true), row('6', true), row('J', false)]

    const routes = await getRoutesForStop('5', '640')

    expect(routes.map((r) => [r.routeShortName, r.via])).toEqual([
      ['4', 'station'],
      ['6', 'station'],
      ['J', 'transfer'],
    ])
  })

  test('separates this station from the complex around it', async () => {
    // Both halves have to be in the query: `station` is the seed and its own
    // platforms, `complex` is what transfers.txt reaches. Collapsing them back
    // into one set is the regression this guards.
    dbRows = []
    await getRoutesForStop('5', '640')

    // Drizzle keeps the literal SQL in string chunks, with the bound values
    // interleaved as parameter objects that carry no text.
    const text = (dbStatements[0]?.queryChunks ?? [])
      .flatMap((chunk: any) => chunk?.value ?? [])
      .join(' ')
    expect(text).toContain('station')
    expect(text).toContain('gtfs_transfers')
    expect(text).toContain('at_station')
  })

  test('folds the interchange into the station when a complex is asked for', async () => {
    // Whether a complex member counts as at_station is decided in SQL, which
    // the stub cannot evaluate — so what is pinned is the value bound into the
    // query. A tap on a merged label sends true; a tap on one station sends
    // false and keeps the split the tests above describe.
    //
    // Drizzle interleaves the literal SQL as StringChunks (whose `value` is a
    // string array) with the interpolated values themselves; anything that is
    // not a StringChunk is a bound value.
    const bound = (stmt: any) =>
      (stmt?.queryChunks ?? []).filter((chunk: any) => !Array.isArray(chunk?.value))

    dbRows = []
    await getRoutesForStop('5', '640', undefined, { complex: true })
    expect(bound(dbStatements[0])).toContain(true)

    dbStatements = []
    dbRows = []
    await getRoutesForStop('5', '640')
    expect(bound(dbStatements[0])).toContain(false)
  })
})

describe('nearby lines', () => {
  /**
   * A subway station's bus connections cannot come from `transfers.txt` —
   * that file is scoped to one feed, and the bus is another agency's. So they
   * come from proximity, which brings its own problem: New York is covered by
   * several overlapping bus feeds, so the same M22 arrives under three feed
   * ids and would be listed three times.
   */
  beforeEach(() => {
    dbRows = null
    dbStatements = []
  })

  const inSystem = (shortName: string) => ({
    route_id: shortName, feed_id: '5', route_short_name: shortName,
    route_long_name: `${shortName} line`, route_type: 1,
    route_color: null, route_text_color: null,
    agency_name: 'MTA New York City Transit', at_station: true,
  })

  const near = (routeId: string, feedId: string, shortName: string, distance: number) => ({
    route_id: routeId, feed_id: feedId, route_short_name: shortName,
    route_long_name: `${shortName} bus`, route_type: 3,
    route_color: null, route_text_color: null,
    agency_name: 'MTA New York City Transit', distance,
  })

  test('folds one line arriving from several feeds into one row', async () => {
    // The station's own lines and the nearby ones come from separate queries;
    // only the second one is a spatial search.
    dbRows = (text) =>
      text.includes('ST_DWithin')
        ? [
            near('M22', '7', 'M22', 29),
            near('M22-SBS', '8', 'M22', 140),
            near('M9', '7', 'M9', 88),
          ]
        : [inSystem('4')]

    const routes = await getRoutesForStop('5', '640', { lat: 40.71, lng: -74 })
    const nearby = routes.filter((r) => r.via === 'nearby')

    expect(nearby.map((r) => r.routeShortName)).toEqual(['M22', 'M9'])
    // The closest of the duplicates is the one kept.
    expect(nearby[0].distanceM).toBe(29)
  })

  test('never repeats a line the station already runs', async () => {
    // The M22 both stops here and runs from the stop outside: it is the
    // station's line, and must not also be offered as a nearby one.
    dbRows = (text) =>
      text.includes('ST_DWithin') ? [near('M22', '7', 'M22', 29)] : [inSystem('M22')]

    const routes = await getRoutesForStop('5', '640', { lat: 40.71, lng: -74 })

    expect(routes.filter((r) => r.routeShortName === 'M22')).toHaveLength(1)
    expect(routes[0].via).toBe('station')
  })

  test('caps how many nearby lines it reports, nearest train first', async () => {
    // Two hundred metres of Lower Manhattan is twenty-five lines: the 1 fifty
    // metres away, then a wall of Staten Island express buses. The cap runs
    // after the sort, so the train survives it and the buses are what go.
    const buses = Array.from({ length: 20 }, (_, i) =>
      near(`SIM${i}`, '7', `SIM${i}`, 80 + i),
    )
    dbRows = (text) =>
      text.includes('ST_DWithin')
        ? [...buses, near('1', '5', '1', 50)]
        : [inSystem('R')]

    const routes = await getRoutesForStop('5', 'R26', { lat: 40.707, lng: -74.013 })
    const nearby = routes.filter((r) => r.via === 'nearby')

    expect(nearby).toHaveLength(6)
    expect(nearby[0].routeShortName).toBe('1')
  })

  test('honours an explicit nearby limit', async () => {
    dbRows = (text) =>
      text.includes('ST_DWithin')
        ? [near('M22', '7', 'M22', 20), near('M9', '7', 'M9', 30)]
        : [inSystem('4')]

    const routes = await getRoutesForStop('5', '640', {
      lat: 40.71,
      lng: -74,
      limit: 1,
    })

    expect(routes.filter((r) => r.via === 'nearby')).toHaveLength(1)
  })

  test('asks for nothing extra when no point is given', async () => {
    dbRows = []
    await getRoutesForStop('5', '640')

    expect(dbStatements).toHaveLength(1)
  })
})

describe('checkMotisHealth', () => {
  /**
   * MOTIS only answers 200 when every updater is healthy, so a dead GBFS feed
   * makes it return 400 while it is still serving stoptimes normally. That was
   * read as an outage, and `/health` took the whole transit group down with it.
   */
  const respond = (status: number, body: unknown) =>
    (async () =>
      new Response(JSON.stringify(body), {
        status,
        headers: { 'content-type': 'application/json' },
      })) as unknown as typeof fetch

  test('is ok when every subsystem is healthy', async () => {
    expect(await checkMotisHealth(respond(200, { rt: true, gbfs: true }))).toEqual({ status: 'ok' })
  })

  test('stays up when a subsystem is degraded, and names it', async () => {
    const health = await checkMotisHealth(respond(400, { rt: true, gbfs: false }))

    expect(health.status).toBe('ok')
    expect(health.message).toContain('gbfs')
    expect(health.message).not.toContain('rt')
  })

  test('is unavailable for an error that is not a subsystem report', async () => {
    const health = await checkMotisHealth(respond(502, { error: 'bad gateway' }))

    expect(health.status).toBe('unavailable')
    expect(health.message).toContain('502')
  })

  test('is unavailable when nothing answers', async () => {
    const refuse = (async () => {
      throw new Error('Connection refused')
    }) as unknown as typeof fetch

    expect(await checkMotisHealth(refuse)).toEqual({
      status: 'unavailable',
      message: 'Connection refused',
    })
  })
})

describe('getIntermodalRoute bike carriage', () => {
  beforeEach(() => {
    dbCallIndex = 0
  })

  const request = {
    from: { lat: 35.23, lng: -80.84 },
    to: { lat: 35.77, lng: -78.64 },
    time: '2023-11-15T08:00:00Z',
    preTransitModes: ['BIKE' as const],
    postTransitModes: ['BIKE' as const],
  }

  const urlOf = (fetchFn: any) => String(fetchFn.mock.calls[0][0])

  test('asks MOTIS for bike carriage only when required', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    await getIntermodalRoute({ ...request, requireBikeTransport: true }, fetchFn)

    expect(urlOf(fetchFn)).toContain('requireBikeTransport=true')
  })

  test('omits the flag otherwise, so ordinary queries are unrestricted', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    await getIntermodalRoute(request, fetchFn)

    expect(urlOf(fetchFn)).not.toContain('requireBikeTransport')
  })

  test('confirms enforcement in the response, so callers can fail safe', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getIntermodalRoute(
      { ...request, requireBikeTransport: true }, fetchFn,
    )

    expect(result.metadata?.requireBikeTransport).toBe(true)
  })

  test('confirms enforcement even when nothing matched', async () => {
    const fetchFn = mockFetch({ itineraries: [], direct: [] })
    const result = await getIntermodalRoute(
      { ...request, requireBikeTransport: true }, fetchFn,
    )

    expect(result.itineraries).toHaveLength(0)
    expect(result.metadata?.requireBikeTransport).toBe(true)
  })

  test('says nothing about enforcement when it was not asked for', async () => {
    const fetchFn = mockFetch(makeMotisResponse())
    const result = await getIntermodalRoute(request, fetchFn)

    expect(result.metadata?.requireBikeTransport).toBeUndefined()
  })
})

describe('empty plans', () => {
  beforeEach(() => {
    dbCallIndex = 0
  })

  test('say no itinerary was found', async () => {
    const result = await getIntermodalRoute(
      { from: { lat: 35.23, lng: -80.84 }, to: { lat: 35.77, lng: -78.64 }, preTransitModes: ['BIKE'] },
      mockFetch({ itineraries: [], direct: [] }),
    )

    expect(result.itineraries).toHaveLength(0)
    expect(result.warnings?.[0]).toContain('No itinerary was found')
  })

  test('carry no warnings when an itinerary was found', async () => {
    const result = await getIntermodalRoute(
      { from: { lat: 35.23, lng: -80.84 }, to: { lat: 35.77, lng: -78.64 }, preTransitModes: ['BIKE'] },
      mockFetch(makeMotisResponse()),
    )

    expect(result.itineraries.length).toBeGreaterThan(0)
    expect(result.warnings).toBeUndefined()
  })

  test('name the missing street graph only for access beyond walking', () => {
    expect(noItineraryWarnings(false, false)).toHaveLength(2)
    expect(noItineraryWarnings(false, false)[1]).toContain('without a street graph')
    expect(noItineraryWarnings(true, false)).toHaveLength(1)
    expect(noItineraryWarnings(false, true)).toHaveLength(1)
    // Unknown build mode: claim nothing about it.
    expect(noItineraryWarnings(false, undefined)).toHaveLength(1)
  })
})

describe('motisStreetRouting', () => {
  const write = async (text: string) => {
    const path = `/tmp/motis-config-${crypto.randomUUID()}.yml`
    await Bun.write(path, text)
    return path
  }

  test('reads the mode rebuild-motis.sh wrote', async () => {
    expect(await motisStreetRouting(await write('timetable:\n  x: 1\n\nstreet_routing: false\nosr_footpath: false\n'))).toBe(false)
    expect(await motisStreetRouting(await write('street_routing: true\n'))).toBe(true)
  })

  test('is undefined without a readable config', async () => {
    expect(await motisStreetRouting('/nonexistent/config.yml')).toBeUndefined()
    // The header comment repeats the flag; only the top-level key counts.
    expect(await motisStreetRouting(await write('# street_routing: false\n'))).toBeUndefined()
  })
})

describe('getIntermodalRoute park-and-ride', () => {
  beforeEach(() => {
    dbCallIndex = 0
    dbStatements = []
  })

  const request = {
    from: { lat: 35.23, lng: -80.84 },
    to: { lat: 35.77, lng: -78.64 },
    time: '2023-11-14T21:30:00Z',
    preTransitModes: ['CAR_PARKING' as const],
    postTransitModes: ['WALK' as const],
    maxPreTransitTime: 1800,
  }

  const station = (id: string, lat: number, lng: number, distance: number, lot?: { name: string; lat: number; lng: number }) => ({
    feed_id: 'rail', station_id: id, stop_lat: lat, stop_lon: lng, distance,
    ...(lot && { lot_name: lot.name, lot_lat: lot.lat, lot_lon: lot.lng }),
  })
  const lot = { name: 'Station Lot', lat: 35.2405, lng: -80.8305 }

  /** Park_ride stations, nearest stations, and the egress station near the destination. */
  function stations({ parkRide = [station('pr', 35.24, -80.83, 1500, lot)], nearest = [] as any[] } = {}) {
    dbRows = (text: string) => {
      if (text.includes('geo_places')) return parkRide
      if (text.includes('NOT ST_DWithin')) return nearest
      return [{ feed_id: 'rail', stop_id: 'dest', stop_lat: 35.77, stop_lon: -78.64 }]
    }
  }

  const drive = { time: 600_000, distance: 5000, points: { coordinates: [[-80.84, 35.23], [-80.835, 35.235], [lot.lng, lot.lat]] } }

  function upstreams({ firstVehicle = 'SUBWAY', gh = { paths: [drive] } as any, ghStatus = 200 } = {}): any {
    const motis = makeMotisResponse()
    motis.itineraries[0].legs[1].mode = firstVehicle
    return mock(async (url: string) => {
      const body = url.includes('/plan?') ? motis : gh
      const status = url.includes('/plan?') ? 200 : ghStatus
      return { ok: status === 200, status, text: async () => JSON.stringify(body), json: async () => body }
    })
  }

  const motisUrls = (fetchFn: any) =>
    fetchFn.mock.calls.filter((c: any[]) => String(c[0]).includes('/plan?'))

  test('drives to the park_ride lot, parks, and walks to the platform', async () => {
    stations()
    const result = await getIntermodalRoute(request, upstreams())

    const [it] = result.itineraries
    expect(it.legs.map((l) => l.mode)).toEqual(['CAR', 'WALK', 'SUBWAY', 'WALK'])
    const [car, walk] = it.legs
    expect(car.to.name).toBe('Station Lot')
    expect(car.geometry?.coordinates).toEqual(drive.points.coordinates as [number, number][])
    expect(car.duration).toBe(600)
    expect(car.distance).toBe(5000)
    // Five minutes to park between the drive and the walk, which ends at boarding.
    expect(new Date(walk.startTime).getTime() - new Date(car.endTime).getTime()).toBe(300_000)
    expect(walk.endTime).toBe(it.legs[2].startTime)
    expect(it.startTime).toBe(car.startTime)
    expect(new Date(it.startTime).getTime()).toBeGreaterThanOrEqual(new Date(request.time).getTime())
  })

  test('searches from the station, never asking MOTIS to route the car', async () => {
    stations()
    const fetchFn = upstreams()
    await getIntermodalRoute(request, fetchFn)

    const calls = motisUrls(fetchFn)
    expect(calls.length).toBe(1)
    const [url, init] = calls[0]
    expect(JSON.parse(init.body).fromOffsets).toEqual([{ stopId: 'rail_pr', duration: expect.any(Number) }])
    expect(url).not.toContain('CAR_PARKING')
    expect(url).not.toContain('preTransitModes')
  })

  test('drops trips whose first vehicle is a bus', async () => {
    stations()
    const result = await getIntermodalRoute(request, upstreams({ firstVehicle: 'BUS' }))
    expect(result.itineraries).toHaveLength(0)
  })

  test('drives to a station without a lot when no park_ride lot is near', async () => {
    stations({ parkRide: [], nearest: [station('near', 35.24, -80.83, 1300)] })
    const result = await getIntermodalRoute(request, upstreams())

    const [car] = result.itineraries[0].legs
    expect(car.mode).toBe('CAR')
    expect(car.to.name).toBe('Parking')
  })

  test('drops a station whose drive overruns the access budget', async () => {
    stations()
    const slow = { ...drive, time: 1700_000 }
    const fetchFn = upstreams({ gh: { paths: [slow] } })
    const result = await getIntermodalRoute(request, fetchFn)

    expect(result.itineraries).toHaveLength(0)
    expect(motisUrls(fetchFn)).toHaveLength(0)
  })

  test('returns no trips, rather than failing, when GraphHopper cannot route the drive', async () => {
    stations()
    const fetchFn = upstreams({ ghStatus: 500 })
    const result = await getIntermodalRoute(request, fetchFn)

    expect(result.itineraries).toHaveLength(0)
    expect(motisUrls(fetchFn)).toHaveLength(0)
  })

  test('leaves bike access to MOTIS street routing', async () => {
    stations()
    const fetchFn = upstreams()
    await getIntermodalRoute({ ...request, preTransitModes: ['BIKE'] }, fetchFn)

    expect(motisUrls(fetchFn)[0][0]).toContain('preTransitModes=BIKE')
  })
})

describe('boardsRailOrFerry', () => {
  const itinerary = (...modes: string[]) => ({
    legs: modes.map((mode) => ({ mode, transitLeg: mode !== 'WALK' })),
  }) as TransitItinerary

  test('accepts a train, tram or ferry boarded first', () => {
    expect(boardsRailOrFerry(itinerary('WALK', 'SUBWAY', 'BUS'))).toBe(true)
    expect(boardsRailOrFerry(itinerary('WALK', 'FERRY'))).toBe(true)
    expect(boardsRailOrFerry(itinerary('REGIONAL_RAIL'))).toBe(true)
  })

  test('rejects a bus boarded first, even with a train after it', () => {
    expect(boardsRailOrFerry(itinerary('WALK', 'BUS', 'SUBWAY'))).toBe(false)
  })

  test('rejects an itinerary with no vehicle at all', () => {
    expect(boardsRailOrFerry(itinerary('WALK'))).toBe(false)
  })
})

describe('countFarePayments', () => {
  const priced = (amount: number) => [[[{ amount, currency: 'USD' }]]]

  test('reports one payment when a transfer rule joins the legs', () => {
    // MOTIS has already applied fare_transfer_rules: two subway legs inside
    // the gates collapse to a single fareTransfers entry.
    expect(countFarePayments({
      fareTransfers: [{ effectiveFareLegProducts: [...priced(3), ...priced(3)] }],
    })).toBe(1)
  })

  test('reports two payments when no rule joins them', () => {
    // Stepping out of the paid area and back in: two entries, two fares.
    expect(countFarePayments({
      fareTransfers: [
        { effectiveFareLegProducts: priced(3) },
        { effectiveFareLegProducts: priced(3) },
      ],
    })).toBe(2)
  })

  test('reports nothing when the feeds carry no fare data', () => {
    // MOTIS still emits one empty entry per leg. Reading that as "two
    // fares" would be inventing a price out of a coverage gap — which is
    // exactly the MTA's state before the feeds are curated.
    expect(countFarePayments({
      fareTransfers: [{ effectiveFareLegProducts: [[]] }, { effectiveFareLegProducts: [[]] }],
    })).toBeUndefined()
    expect(countFarePayments({})).toBeUndefined()
    expect(countFarePayments({ fareTransfers: [] })).toBeUndefined()
  })
})

describe('rankItineraries', () => {
  /** A trip leaving `depart` minutes after 18:00 and taking `minutes`. */
  const itin = (
    depart: number,
    minutes: number,
    opts: { farePayments?: number; trip?: string } = {},
  ): TransitItinerary => {
    const start = Date.UTC(2026, 8, 14, 18, depart)
    return {
      duration: minutes * 60,
      startTime: new Date(start).toISOString(),
      endTime: new Date(start + minutes * 60_000).toISOString(),
      walkTime: 0, transitTime: minutes * 60, waitingTime: 0, walkDistance: 0,
      transfers: 0,
      farePayments: opts.farePayments,
      legs: [{
        mode: 'SUBWAY', transitLeg: true, tripId: opts.trip ?? `${depart}-${minutes}`,
        from: { name: 'A', lat: 0, lng: 0, stopId: 'a' },
        to: { name: 'B', lat: 0, lng: 0, stopId: 'b' },
        startTime: new Date(start).toISOString(),
        endTime: new Date(start + minutes * 60_000).toISOString(),
        duration: minutes * 60, distance: 0,
      }],
    }
  }

  test('ranks by arrival, so the first train is not pushed out by quicker later ones', () => {
    // The 18:00 takes 30 min; later trains are a little quicker but arrive later.
    const first = itin(0, 30)
    const later = [itin(5, 28), itin(10, 27), itin(15, 26)]
    const ranked = rankItineraries([...later, first], 2)
    expect(ranked[0]).toBe(first)
    expect(ranked).toHaveLength(2)
  })

  test('ranks arrive-by searches by latest departure', () => {
    const early = itin(0, 20)
    const late = itin(10, 15)
    expect(rankItineraries([early, late], 2, true)[0]).toBe(late)
  })

  test('prefers changing inside the gates when they arrive together', () => {
    const outside = itin(0, 30, { trip: 'queensboro-plaza' })
    const inside = itin(0, 30, { trip: 'court-sq' })
    expect(rankItineraries([outside, inside], 2, false, new Map([[outside, { changes: 1, fares: 0 }]]))[0]).toBe(inside)
  })

  test('prices an unpriced change outside the gates as a second fare', () => {
    // 21 St -> walk -> Hunters Point Av, with no fare data for the MTA.
    const walked = itin(0, 25, { trip: 'walk' })
    const inSystem = itin(0, 30, { trip: 'court-sq' })
    expect(rankItineraries([walked, inSystem], 1, false, new Map([[walked, { changes: 1, fares: 1 }]]))[0]).toBe(inSystem)
    expect(rankItineraries([walked, inSystem], 1, false, new Map([[walked, { changes: 1, fares: 0 }]]))[0]).toBe(walked)
  })

  test('prefers less walking when they arrive together', () => {
    // G to 21 St, walk to Hunters Point Av, 7 — against staying on to Court Sq.
    const withWalk = (trip: string, seconds: number) => {
      const it = itin(0, 30, { trip })
      it.legs.push({ ...it.legs[0], mode: 'WALK', transitLeg: false, tripId: undefined, duration: seconds })
      return it
    }
    const walked = withWalk('walk', 205)
    const inSystem = withWalk('court-sq', 105)
    expect(rankItineraries([walked, inSystem], 2)[0]).toBe(inSystem)
  })

  test('prefers the one-fare trip when they arrive together', () => {
    // Borough Hall -> walk -> Jay St costs two fares and takes exactly as
    // long as the in-system 5 -> R -> F.
    const twoFare = itin(0, 19, { farePayments: 2 })
    const oneFare = itin(0, 19, { farePayments: 1 })
    expect(rankItineraries([twoFare, oneFare], 1)[0]).toBe(oneFare)
  })

  test('prefers the one-fare trip when it is only a little slower', () => {
    const twoFare = itin(0, 19, { farePayments: 2 })
    const oneFare = itin(0, 24, { farePayments: 1 })
    expect(rankItineraries([twoFare, oneFare], 1)[0]).toBe(oneFare)
  })

  test('does not make a rider wait half an hour to save a fare', () => {
    const twoFare = itin(0, 19, { farePayments: 2 })
    const oneFare = itin(0, 50, { farePayments: 1 })
    expect(rankItineraries([oneFare, twoFare], 1)[0]).toBe(twoFare)
  })

  test('treats an unknown fare as no evidence either way', () => {
    // A gap in fare coverage is not evidence that the unpriced trip is free.
    const unpriced = itin(0, 10)
    const priced = itin(0, 30, { farePayments: 1 })
    expect(rankItineraries([priced, unpriced], 1)[0]).toBe(unpriced)
  })

  test('keeps the same train with different rental pickups apart', () => {
    const withBike = (station: string, minutes: number) => {
      const it = itin(0, minutes, { trip: 'the-4' })
      it.legs.push({
        ...it.legs[0], mode: 'RENTAL', transitLeg: false, tripId: undefined,
        rentalSystemId: 'citibike', rentalStationId: station,
      })
      return it
    }
    expect(rankItineraries([withBike('dock-1', 30), withBike('dock-2', 32)], 5)).toHaveLength(2)
  })

  test('lists each ride once, in its best form', () => {
    // The station fan-out finds one train once per station pair; the copy
    // reached by walking further to the platform arrives no earlier.
    const direct = itin(0, 20, { trip: 'the-4' })
    const roundabout = { ...itin(0, 25, { trip: 'the-4' }), startTime: itin(-5, 25).startTime }
    roundabout.endTime = direct.endTime
    const ranked = rankItineraries([roundabout, direct, itin(3, 20)], 5)
    expect(ranked).toHaveLength(2)
    expect(ranked[0]).toBe(direct)
  })
})

describe('rankItineraries dominance', () => {
  const leg = (route: string, from: number, to: number, mode = 'BUS') => {
    const start = Date.UTC(2026, 10, 11, 21, from)
    const end = Date.UTC(2026, 10, 11, 21, to)
    return {
      mode, transitLeg: mode !== 'WALK', tripId: mode === 'WALK' ? undefined : route,
      from: { name: route, lat: 0, lng: 0, stopId: `${route}-a` },
      to: { name: route, lat: 0, lng: 0, stopId: `${route}-b` },
      startTime: new Date(start).toISOString(), endTime: new Date(end).toISOString(),
      duration: (to - from) * 60, distance: 0,
    }
  }
  const trip = (legs: ReturnType<typeof leg>[]): TransitItinerary => ({
    duration: legs.reduce((s, l) => s + l.duration, 0),
    startTime: legs[0].startTime,
    endTime: legs[legs.length - 1].endTime,
    walkTime: 0, transitTime: 0, waitingTime: 0, walkDistance: 0,
    transfers: legs.filter((l) => l.transitLeg).length - 1,
    legs,
  })

  test('drops a ride away and back when walking straight to the bus arrives as soon', () => {
    const direct = trip([leg('walk', 28, 31, 'WALK'), leg('27', 31, 36), leg('19', 40, 47)])
    const detour = trip([
      leg('walk', 16, 17, 'WALK'), leg('gold', 17, 18, 'TRAM'), leg('walk', 18, 20, 'WALK'),
      leg('17', 27, 33), leg('19', 40, 47),
    ])
    expect(rankItineraries([detour, direct], 5)).toEqual([direct])
  })

  test('keeps a trip that leaves earlier but walks less', () => {
    const walky = trip([leg('walk', 20, 35, 'WALK'), leg('9', 35, 47)])
    const ride = trip([leg('walk', 10, 12, 'WALK'), leg('27', 12, 47)])
    expect(rankItineraries([walky, ride], 5)).toHaveLength(2)
  })
})

describe('skipDetourRides', () => {
  const at = (minute: number) => new Date(Date.UTC(2026, 10, 11, 21, minute)).toISOString()
  const place = (name: string, lat: number, lng: number) => ({ name, lat, lng, stopId: name })
  const home = { lat: 35.2168, lng: -80.820753 }
  const work = { lat: 35.216106, lng: -80.855767 }
  const hawthorne8th = place('hawthorne-8th', 35.216483, -80.821265)
  const sunnyside = place('sunnyside', 35.219443, -80.818893)
  const beaumont = place('7th-beaumont', 35.217053, -80.823742)
  const ctc = place('ctc', 35.224041, -80.84134)
  const bland = place('bland', 35.216, -80.8556)
  const leg = (mode: string, from: any, to: any, a: number, b: number): TransitLeg => ({
    mode, transitLeg: mode !== 'WALK', from, to, startTime: at(a), endTime: at(b),
    duration: (b - a) * 60, distance: 0, tripId: mode === 'WALK' ? undefined : `${from.name}-${a}`,
  })
  const itinerary = (legs: TransitLeg[]): TransitItinerary => ({
    duration: 0, startTime: legs[0].startTime, endTime: legs[legs.length - 1].endTime,
    walkTime: 0, transitTime: 0, waitingTime: 0, walkDistance: 0, transfers: 2, legs,
  })
  const budget = { pre: 900, post: 900 }
  const rides = (it: TransitItinerary) => it.legs.filter((l) => l.transitLeg).map((l) => l.from.name)

  const detour = itinerary([
    leg('WALK', { name: 'Origin', ...home }, hawthorne8th, 14, 15),
    leg('TRAM', hawthorne8th, sunnyside, 15, 16),
    leg('WALK', sunnyside, beaumont, 16, 24),
    leg('BUS', beaumont, ctc, 33, 36),
    leg('WALK', ctc, ctc, 36, 38),
    leg('TRAM', ctc, bland, 42, 48),
    leg('WALK', bland, { name: 'Destination', ...work }, 48, 48),
  ])

  test('walks straight to the bus instead of riding away from it', () => {
    const fixed = skipDetourRides(detour, { from: home, to: work }, budget)
    expect(rides(fixed)).toEqual(['7th-beaumont', 'ctc'])
    expect(fixed.legs[0].to.name).toBe('7th-beaumont')
    expect(fixed.legs[0].endTime).toBe(at(33))
    expect(fixed.transfers).toBe(1)
    expect(fixed.endTime).toBe(detour.endTime)
  })

  test('leaves the first ride when the walk would miss the connection', () => {
    const tight = itinerary(detour.legs.map((l) => (l.from === beaumont ? { ...l, startTime: at(16) } : l)))
    tight.legs[0] = { ...tight.legs[0], startTime: at(14) }
    expect(rides(skipDetourRides(tight, { from: home, to: work }, budget))).toEqual(['hawthorne-8th', '7th-beaumont', 'ctc'])
  })

  test('without walking access it only repairs the destination end', () => {
    expect(rides(skipDetourRides(detour, { to: work }, budget))).toEqual(['hawthorne-8th', '7th-beaumont', 'ctc'])
  })

  test('walks the last stretch when the final ride arrives no sooner', () => {
    const slowLast = itinerary([
      leg('WALK', { name: 'Origin', ...home }, beaumont, 28, 33),
      leg('BUS', beaumont, bland, 33, 45),
      leg('WALK', bland, bland, 45, 46),
      leg('BUS', bland, place('near-work', 35.2161, -80.8557), 58, 59),
      leg('WALK', place('near-work', 35.2161, -80.8557), { name: 'Destination', ...work }, 59, 60),
    ])
    const fixed = skipDetourRides(slowLast, { from: home, to: work }, budget)
    expect(rides(fixed)).toEqual(['7th-beaumont'])
    expect(fixed.legs[fixed.legs.length - 1].to.name).toBe('Destination')
  })
})
