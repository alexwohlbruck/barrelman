import { describe, test, expect, beforeEach } from 'bun:test'
import { buildEdgeSegments, getEnrichedRoute, resetEncodedValues, type FetchFn } from './route.service'
import type { RouteContextSource } from './route-context.service'

/** A database with nothing around the route. */
const nothing: RouteContextSource = {
  crossedRoads: async () => [],
  structures: async () => [],
  wayLevels: async () => new Map(),
  states: async () => [],
  parks: async () => [],
  edgeWays: async () => new Map(),
  edgeNodes: async () => [],
}

/** A GraphHopper whose graph carries `encoded`, recording the details each route asks for. */
function graphHopper(encoded: string[]) {
  const asked: string[][] = []
  const fetchFn: FetchFn = async (url, init) => {
    if (url.endsWith('/info')) return Response.json({ encoded_values: Object.fromEntries(encoded.map(k => [k, []])) })
    asked.push(JSON.parse(String(init.body)).details)
    return Response.json({ paths: [] })
  }
  return { fetchFn, asked }
}

const request = { points: [[-73.99, 40.75], [-73.98, 40.75]], profile: 'car' }

beforeEach(resetEncodedValues)

describe('getEnrichedRoute', () => {
  test('asks for way ids where the graph has them', async () => {
    const gh = graphHopper(['osm_way_id', 'country'])
    await getEnrichedRoute(request, gh.fetchFn)
    expect(gh.asked[0]).toContain('osm_way_id')
    expect(gh.asked[0]).toContain('country')
  })

  test('leaves them out for a graph built without them, which would refuse the route', async () => {
    const gh = graphHopper(['road_class'])
    await getEnrichedRoute(request, gh.fetchFn)
    expect(gh.asked[0]).not.toContain('osm_way_id')
  })
})

describe('buildEdgeSegments', () => {
  test('keeps a segment per way, with its country', () => {
    const segments = buildEdgeSegments(
      { osm_way_id: [[0, 1, 11], [1, 2, 12]], road_class: [[0, 2, 'primary']], country: [[0, 2, 'USA']] },
      [0, 50, 120],
    )
    expect(segments.map(s => [s.osmWayId, s.startDistance, s.endDistance, s.country])).toEqual([
      [11, 0, 50, 'USA'],
      [12, 50, 120, 'USA'],
    ])
  })
})

describe('sidewalk street names', () => {
  test('edge segments along a named sidewalk carry its street', async () => {
    const coordinates = [[-73.99, 40.74, 10], [-73.9888, 40.74, 10]]
    const fetchFn: FetchFn = async url => url.endsWith('/info')
      ? Response.json({ encoded_values: { osm_way_id: [] } })
      : Response.json({ paths: [{ points: { coordinates }, details: { osm_way_id: [[0, 1, 42]], road_class: [[0, 1, 'footway']] } }] })
    const lookup = async (ids: number[]) => new Map(ids.filter(id => id === 42).map(id => [id, {
      coords: coordinates.map(([lon, lat]) => [lon, lat] as [number, number]),
      zones: [{ from: 0, to: 1, name: 'W 3rd St', source: 'geometry' as const }],
    }]))
    const { paths } = await getEnrichedRoute(request, fetchFn, lookup, nothing)
    expect(paths[0].edge_segments.map(s => [s.osmWayId, s.streetName, s.streetNameSource])).toEqual([[42, 'W 3rd St', 'geometry']])
  })
  test('skips sidewalk street-name lookup on car routes with only road classes', async () => {
    const coordinates = [[-73.99, 40.74, 10], [-73.9888, 40.74, 10]]
    const fetchFn: FetchFn = async url => url.endsWith('/info')
      ? Response.json({ encoded_values: { osm_way_id: [] } })
      : Response.json({ paths: [{ points: { coordinates }, details: { osm_way_id: [[0, 1, 42]], road_class: [[0, 1, 'primary']] } }] })
    let called = false
    const lookup = async () => { called = true; return new Map() }
    await getEnrichedRoute(request, fetchFn, lookup, nothing)
    expect(called).toBe(false)
  })
})

describe('route context', () => {
  test('a crosswalk segment carries the road it crosses, and the path its states', async () => {
    const coordinates = [[-73.99, 40.75, 10], [-73.99, 40.7502, 10], [-73.99, 40.751, 10]]
    const fetchFn: FetchFn = async url => url.endsWith('/info')
      ? Response.json({ encoded_values: {} })
      : Response.json({ paths: [{ points: { coordinates }, details: { crossing: [[0, 1, 'traffic_signals'], [1, 2, 'missing']], road_class: [[0, 2, 'footway']] } }] })
    const { paths } = await getEnrichedRoute({ ...request, profile: 'foot' }, fetchFn, async () => new Map(), {
      ...nothing,
      crossedRoads: async () => [{ span: 0, name: '7th Avenue', at: [-73.99, 40.7501] }],
      states: async () => [{ id: 'relation/61320', name: 'New York', code: 'US-NY', piece: 0, covers: true }],
    })
    expect(paths[0].edge_segments.map(s => [s.crossing, s.crossingName])).toEqual([['traffic_signals', '7th Avenue'], ['missing', undefined]])
    expect(paths[0].states).toEqual([{ startDistance: 0, endDistance: expect.any(Number), name: 'New York', code: 'US-NY' }])
  })

  test('the edge leaving a subway entrance carries it, and indoor ways their passage and level', async () => {
    const coordinates = [[-73.99, 40.75, 10], [-73.99, 40.7502, 10], [-73.99, 40.7504, 10]]
    const details = { osm_way_id: [[0, 1, 1], [1, 2, 2]], road_class: [[0, 1, 'footway'], [1, 2, 'steps']] }
    const fetchFn: FetchFn = async url => url.endsWith('/info')
      ? Response.json({ encoded_values: {} })
      : Response.json({ paths: [{ points: { coordinates }, details }] })
    const { paths } = await getEnrichedRoute({ ...request, profile: 'foot' }, fetchFn, async () => new Map(), {
      ...nothing,
      edgeWays: async () => new Map([[2, { tags: { highway: 'steps', indoor: 'yes', level: '-1' } }]]),
      edgeNodes: async () => [{ tags: { railway: 'subway_entrance', name: 'Times Sq', ref: 'S2' }, coordinate: [-73.99, 40.7502] }],
    })
    const [sidewalk, stairs] = paths[0].edge_segments
    expect(sidewalk.entrance).toBeUndefined()
    expect(stairs).toMatchObject({ entrance: { name: 'Times Sq', ref: 'S2' }, passage: 'indoor', level: '-1' })
  })
})

describe('bike suitability', () => {
  test('a scored bike route carries each way\'s score and facility on its edge segments', async () => {
    const coordinates = [[-73.99, 40.75, 10], [-73.989, 40.75, 10], [-73.988, 40.75, 10]]
    const fetchFn: FetchFn = async url => url.endsWith('/info')
      ? Response.json({ encoded_values: { osm_way_id: [] } })
      : Response.json({ paths: [{ points: { coordinates }, details: { osm_way_id: [[0, 1, 7], [1, 2, 8]], road_class: [[0, 2, 'residential']] } }] })
    const { paths } = await getEnrichedRoute(
      { ...request, profile: 'bike', bike_suitability: { weight: 0 } }, fetchFn, async () => new Map(), nothing,
      async ids => new Map(ids.map(id => [id, id * 10])),
      async ids => new Map(ids.filter(id => id === 7).map(id => [id, 'buffered_lane'])),
    )
    expect(paths[0].edge_segments.map(s => [s.osmWayId, s.bikeSuitability, s.bikeFacility])).toEqual([[7, 70, 'buffered_lane'], [8, 80, undefined]])
  })
})
