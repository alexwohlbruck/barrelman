/**
 * The road tile query against a real PostGIS, on temporary tables that shadow
 * the imported ones for this connection only. Opt-in: `bun run test:integration`.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { dbUrl } from '../db'
import { RawOsmUnavailable, readApproaches, readDecks, readRoadRows, tileBounds } from './osm-roads.service'

const enabled = process.env.BARRELMAN_INTEGRATION_TESTS === '1'
const [Z, X, Y] = [15, 9649, 12315]
const [west, south, east, north] = tileBounds(Z, X, Y)
const metre = 1 / 111_320

describe.skipIf(!enabled)('readRoadRows', () => {
  // One connection, because temporary tables belong to the one that made them.
  const sql = postgres(dbUrl, { max: 1, onnotice: () => {} })
  const read = () => readRoadRows(tileBounds(Z, X, Y, 250), tileBounds(Z, X, Y, 1000), sql)

  let nextNode = 13_000_000_000
  /** A way as osm2pgsql leaves it: in the middle tables, and as a place. */
  async function way(id: number, points: [number, number][], tags: Record<string, string>, geomType = 'line') {
    const ids: number[] = []
    for (const [lng, lat] of points) {
      ids.push(++nextNode)
      await sql`INSERT INTO planet_osm_nodes VALUES (${nextNode}, ${Math.round(lat * 1e7)}, ${Math.round(lng * 1e7)}, NULL)`
    }
    await sql`INSERT INTO planet_osm_ways VALUES (${id}, ${ids}, ${sql.json(tags)})`
    const wkt = points.map((p) => p.join(' ')).join(',')
    await sql`INSERT INTO geo_places VALUES ('W', ${id}, ${geomType}, ${sql.json(tags)}, ST_GeomFromText(${geomType === 'area' ? `POLYGON((${wkt}))` : `LINESTRING(${wkt})`}, 4326))`
  }
  const northOf = (metres: number): [number, number][] => [[west, north + metres * metre], [east, north + metres * metre]]
  const ring: [number, number][] = [[west, south], [east, south], [east, north], [west, south]]

  beforeAll(async () => {
    await sql`CREATE TEMP TABLE geo_places (osm_type char(1), osm_id bigint, geom_type text, tags jsonb, geom geometry(Geometry, 4326))`
    await sql`CREATE TEMP TABLE planet_osm_ways (id bigint PRIMARY KEY, nodes bigint[], tags jsonb)`
    await sql`CREATE TEMP TABLE planet_osm_nodes (id bigint PRIMARY KEY, lat int, lon int, tags jsonb)`
    await way(1, [[west - 1, south], [east + 1, north]], { highway: 'residential', source: 'survey' })
    await way(2, northOf(200), { highway: 'service' })
    await way(3, northOf(400), { highway: 'service' })
    await way(4, northOf(900), { highway: 'motorway_link' })
    await way(5, northOf(1100), { highway: 'motorway' })
    await way(6, northOf(-50), { highway: 'footway' })
    await way(7, northOf(-50), { highway: 'footway', footway: 'crossing' })
    await way(8, ring, { amenity: 'parking' }, 'area')
    await way(9, ring, { highway: 'tertiary', junction: 'roundabout' }, 'area')
    await way(10, ring, { highway: 'service', area: 'yes' }, 'area')
    await way(11, ring, { building: 'yes' }, 'area')
    // Its bounding box covers the tile, but the road itself goes round it.
    await way(12, [[west - 0.1, south - 0.1], [west - 0.1, north + 0.1], [east + 0.1, north + 0.1]], { highway: 'primary' })
    await way(13, ring, { highway: 'pedestrian', area: 'yes' }, 'area')
    await way(14, northOf(-60), { highway: 'proposed' })
    await way(20, northOf(-70), { railway: 'tram' })
    await way(21, ring, { railway: 'platform' }, 'area')
    await way(22, ring, { man_made: 'pier' }, 'area')
    await way(23, ring, { barrier: 'kerb' }, 'area')
    await way(24, northOf(-80), { barrier: 'kerb' })
    await way(25, ring, { amenity: 'parking_space' }, 'area')
    await way(26, northOf(-90), { public_transport: 'platform' })
    await way(27, northOf(-90), { barrier: 'fence' })
    await way(28, northOf(-90), { railway: 'abandoned' })
    await way(29, northOf(400), { railway: 'rail' })
    await way(30, northOf(-90), { aeroway: 'runway', surface: 'asphalt', width: '61' })
    await way(31, ring, { aeroway: 'runway' }, 'area')
    await way(32, northOf(-90), { aeroway: 'taxiway' })
    await way(33, ring, { road_marking: 'restriction', pattern: 'chevron' }, 'area')
    await way(34, ring, { traffic_calming: 'painted_island' }, 'area')
    await way(35, ring, { road_marking: 'text' }, 'area')
    await way(36, ring, { traffic_calming: 'island' }, 'area')
    await way(37, ring, { landuse: 'grass', layer: '1' }, 'area')
    await way(38, ring, { natural: 'shrubbery', layer: '2' }, 'area')
    await way(39, ring, { landuse: 'grass' }, 'area')
    await way(40, ring, { leisure: 'garden', layer: '-1' }, 'area')
  })
  afterAll(() => sql.end())

  test('finds streets within the margin, and fast roads within the wider one', async () => {
    const { ways } = await read()
    expect(ways.map((w) => w.id).filter((id) => id <= 12).sort((a, b) => a - b)).toEqual([1, 2, 4, 6, 7, 8, 9])
  })

  test('finds plazas, rails, platforms, piers, kerbs, runways, parking bays, painted areas and planting on decks beside them', async () => {
    const { ways } = await read()
    expect(ways.map((w) => w.id).filter((id) => id > 12).sort((a, b) => a - b)).toEqual([13, 20, 21, 22, 23, 24, 25, 26, 30, 31, 33, 34, 37, 38])
  })

  test('returns whole ways, with their nodes as numbers and exact coordinates', async () => {
    const { ways, nodes } = await read()
    const long = ways.find((w) => w.id === 1)!
    expect(long.tags).toEqual({ highway: 'residential', source: 'survey' })
    const ends = long.nodes.map((id) => nodes.find((n) => n.id === id)!)
    expect(ends.map((n) => n.lng)).toEqual([Math.round((west - 1) * 1e7), Math.round((east + 1) * 1e7)])
    expect(ends.map((n) => n.lat)).toEqual([Math.round(south * 1e7), Math.round(north * 1e7)])
  })

  test('selects standalone disposal nodes only in the near margin, once even on a way', async () => {
    const [{ id }] = await sql`SELECT nodes[1] AS id FROM planet_osm_ways WHERE id = 2`
    for (const [node, metres, amenity] of [[id, 200, 'waste_disposal'], [2, 150, 'waste_disposal'],
      [3, 400, 'waste_disposal'], [4, 100, 'waste_basket']] as const) {
      const lat = north + metres * metre
      const tags = sql.json({ amenity })
      await sql`INSERT INTO planet_osm_nodes VALUES (${node}, ${Math.round(lat * 1e7)}, ${Math.round(west * 1e7)}, ${tags})
        ON CONFLICT (id) DO UPDATE SET tags = excluded.tags`
      await sql`INSERT INTO geo_places VALUES ('N', ${node}, 'point', ${tags}, ST_SetSRID(ST_Point(${west}, ${lat}), 4326))`
    }
    const { nodes } = await read()
    expect(nodes.filter(n => n.tags?.amenity).map(n => n.id).sort((a, b) => a - b)).toEqual([2, Number(id)])
  })

  test('says so when the import kept no nodes in the database', async () => {
    await sql`ALTER TABLE planet_osm_nodes RENAME TO moved_nodes`
    await sql`CREATE TEMP TABLE planet_osm_nodes (id bigint PRIMARY KEY, lat int, lon int, tags jsonb)`
    await expect(read()).rejects.toBeInstanceOf(RawOsmUnavailable)
  })
})

describe.skipIf(!enabled)('readDecks', () => {
  const sql = postgres(dbUrl, { max: 1, onnotice: () => {} })
  const read = () => readDecks(tileBounds(Z, X, Y, 400), sql)
  const step = 6 * metre
  /** A deck running north from `lat`, a point every 6 m, climbing a decimetre a point. */
  const deck = (id: string, lat: number, points: number, sides: boolean) => {
    const line = Array.from({ length: points }, (_, i) => `${west} ${lat + i * step}`).join(',')
    const each = Array.from({ length: points }, (_, i) => i / 10)
    return sql`INSERT INTO bridge_decks (id, kind, layer, ways, grounded, edges, heights, left_edges, right_edges, geom)
      VALUES (${id}, 'path', 2, '{21,22}', '{t,f}', '{1.5,2}', ${each}, ${sides ? each : null}, ${sides ? each : null},
        ST_GeomFromText(${`LINESTRING(${line})`}, 4326))`
  }

  beforeAll(async () => {
    await sql`CREATE TEMP TABLE geo_places (osm_type char(1), osm_id bigint, tags jsonb)`
    await sql`INSERT INTO geo_places VALUES ('W', 21, '{"highway": "cycleway"}'), ('N', 21, '{"highway": "crossing"}')`
    await sql`CREATE TEMP TABLE bridge_decks (id text, kind text, layer int, ways bigint[], grounded boolean[], edges real[], heights real[],
      left_edges real[], right_edges real[], geom geometry(LineString, 4326))`
    await deck('a long one', north - 600 * metre, 400, true)
    await deck('beyond', north + 450 * metre, 10, false)
    await deck('near', north + 350 * metre, 4, false)
  })
  afterAll(() => sql.end())

  test('gives the decks near a tile, cut to what lies there', async () => {
    const [long, near, ...more] = await read()
    expect(more).toEqual([])
    expect(near).toMatchObject({ kind: 'path', layer: 2, what: 'cycleway', ways: [21, 22], grounded: [true, false], whole: [true, true], edges: [[1.5, 2]] })
    expect(near.heights[3]).toBeCloseTo(0.3, 5)
    expect(near.points[1][1] - near.points[0][1]).toBeCloseTo(step, 6)
    expect(long.whole).toEqual([true, false])
    expect(long.points.length).toBeWithin(165, 170)
    expect(long.edges).toHaveLength(long.points.length)
  })

  test('has none where decks were never built', async () => {
    await sql`DROP TABLE bridge_decks`
    // Where this runs against an instance's own database, its decks come into view.
    const [{ gone }] = await sql`SELECT to_regclass('bridge_decks') IS NULL AS gone`
    if (gone) expect(await read()).toEqual([])
  })

  test('gives up on a query that takes too long, leaving the connection free', async () => {
    const locked = postgres(dbUrl, { max: 1, onnotice: () => {} })
    try {
      await locked`CREATE SCHEMA IF NOT EXISTS osm_roads_slow_test`
      await locked`CREATE OR REPLACE VIEW osm_roads_slow_test.bridge_decks AS
        SELECT 'a'::text AS id, 'road'::text AS kind, 1 AS layer, '{1}'::bigint[] AS ways, '{t,t}'::boolean[] AS grounded, '{1,1}'::real[] AS edges,
          '{1,1}'::real[] AS heights, NULL::real[] AS left_edges, NULL::real[] AS right_edges,
          ST_MakeLine(ST_SetSRID(ST_MakePoint(pg_sleep(30)::text::float8, 0), 4326), ST_SetSRID(ST_MakePoint(1, 1), 4326)) AS geom`
      await locked`CREATE TABLE IF NOT EXISTS osm_roads_slow_test.geo_places (osm_type char(1), osm_id bigint, tags jsonb)`
      await locked`SET search_path = osm_roads_slow_test, public`
      const started = performance.now()
      await expect(readDecks(tileBounds(Z, X, Y, 400), locked, 200)).rejects.toThrow()
      expect(performance.now() - started).toBeLessThan(3000)
      expect((await locked`SELECT 1 AS one`)[0].one).toBe(1)
    } finally {
      await locked`DROP SCHEMA IF EXISTS osm_roads_slow_test CASCADE`
      await locked.end()
    }
  }, 15_000)
})

describe.skipIf(!enabled)('readApproaches', () => {
  const sql = postgres(dbUrl, { max: 1, onnotice: () => {} })
  const read = () => readApproaches(tileBounds(Z, X, Y, 400), sql)
  afterAll(() => sql.end())

  test('has none where decks were built before they had any', async () => {
    await sql`CREATE TEMP TABLE geo_places (osm_type char(1), osm_id bigint, tags jsonb)`
    await sql`INSERT INTO geo_places VALUES ('W', 31, '{"highway": "primary"}')`
    await sql`CREATE TEMP TABLE bridge_decks (id text, layer int, geom geometry(LineString, 4326))`
    await sql`INSERT INTO bridge_decks VALUES ('a', 1, ST_GeomFromText(${`LINESTRING(${west} ${north}, ${west} ${north + 6 * metre})`}, 4326))`
    expect(await read()).toEqual([])
  })

  test('gives the road on from a deck as one on the ground, with its ways and heights', async () => {
    await sql`ALTER TABLE bridge_decks ADD COLUMN approaches jsonb`
    expect(await read()).toEqual([])
    const line = [0, 3, 6].map(m => [west, north + m * metre])
    await sql`UPDATE bridge_decks SET approaches = ${sql.json([{ ways: [31, 32], line, heights: [12.5, 12.4, 12.2], half: 3.5 }])}`
    const [road, ...more] = await read()
    expect(more).toEqual([])
    expect(road).toMatchObject({ kind: 'road', onGround: true, what: 'primary', ways: [31, 32], heights: [12.5, 12.4, 12.2], edges: [[3.5, 3.5]], whole: [true, true] })
  })
})
