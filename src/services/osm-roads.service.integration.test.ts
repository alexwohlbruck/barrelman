/**
 * The road tile query against a real PostGIS, on temporary tables that shadow
 * the imported ones for this connection only. Opt-in: `bun run test:integration`.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { dbUrl } from '../db'
import { RawOsmUnavailable, readRoadRows, tileBounds } from './osm-roads.service'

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
  })
  afterAll(() => sql.end())

  test('finds streets within the margin, and fast roads within the wider one', async () => {
    const { ways } = await read()
    expect(ways.map((w) => w.id).filter((id) => id <= 12).sort((a, b) => a - b)).toEqual([1, 2, 4, 6, 7, 8, 9])
  })

  test('finds plazas, rails, platforms, piers, kerbs and parking bays beside them', async () => {
    const { ways } = await read()
    expect(ways.map((w) => w.id).filter((id) => id > 12).sort((a, b) => a - b)).toEqual([13, 20, 21, 22, 23, 24, 25, 26])
  })

  test('returns whole ways, with their nodes as numbers and exact coordinates', async () => {
    const { ways, nodes } = await read()
    const long = ways.find((w) => w.id === 1)!
    expect(long.tags).toEqual({ highway: 'residential', source: 'survey' })
    const ends = long.nodes.map((id) => nodes.find((n) => n.id === id)!)
    expect(ends.map((n) => n.lng)).toEqual([Math.round((west - 1) * 1e7), Math.round((east + 1) * 1e7)])
    expect(ends.map((n) => n.lat)).toEqual([Math.round(south * 1e7), Math.round(north * 1e7)])
  })

  test('says so when the import kept no nodes in the database', async () => {
    await sql`ALTER TABLE planet_osm_nodes RENAME TO moved_nodes`
    await sql`CREATE TEMP TABLE planet_osm_nodes (id bigint PRIMARY KEY, lat int, lon int, tags jsonb)`
    await expect(read()).rejects.toBeInstanceOf(RawOsmUnavailable)
  })
})
