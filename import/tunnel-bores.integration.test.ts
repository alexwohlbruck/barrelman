/**
 * Builds the ways through synthetic tunnels in a throwaway schema: a road in
 * two ways through a ridge, a railway deeper down across it, and a road under
 * a river, then an edit replayed the way Update Tunnel Cuts would.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/tunnel-bores.integration.test.ts
 */
import { afterAll, beforeAll, expect, describe, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'
import { Dem } from '../src/lib/bridge-decks/dem'
import { buildArea } from './generate-tunnel-cuts'
import { buildBores, buildNetworks, type Box } from './tunnel-bores'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'tunnel_bores_test'
const Y = 35.225
const AREA: Box = [-80.86, 35.2, -80.8, 35.25]

const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => p.join(' ')).join(', ')})`
const ways: [number, string, Record<string, string>][] = [
  [1, line([-80.842, Y], [-80.84, Y]), { highway: 'secondary' }],
  [2, line([-80.84, Y], [-80.835, Y]), { highway: 'secondary', tunnel: 'yes', layer: '-1', lanes: '2' }],
  [3, line([-80.835, Y], [-80.83, Y]), { highway: 'secondary', tunnel: 'yes', layer: '-1', lanes: '2' }],
  [4, line([-80.83, Y], [-80.828, Y]), { highway: 'secondary' }],
  [5, line([-80.837, Y - 0.004], [-80.837, Y + 0.004]), { railway: 'subway', tunnel: 'yes', layer: '-2' }],
  // On flat ground, so without cuts, under a river.
  [6, line([-80.82, 35.21], [-80.818, 35.21]), { highway: 'primary' }],
  [7, line([-80.818, 35.21], [-80.808, 35.21]), { highway: 'primary', tunnel: 'yes', layer: '-1' }],
  [8, line([-80.808, 35.21], [-80.806, 35.21]), { highway: 'primary' }],
  // A passage under a building is no bore.
  [9, line([-80.826, 35.23], [-80.8255, 35.23]), { highway: 'service', tunnel: 'building_passage' }],
]
const river = 'POLYGON((-80.8145 35.2, -80.8115 35.2, -80.8115 35.22, -80.8145 35.22, -80.8145 35.2))'

/** Flat at 200 m but for a ridge along the first road, rising 20% from -80.84 and falling to -80.83. */
const ridge = () => new Dem(async (z, x, y) => {
  const size = 256
  const data = new Float32Array(size * size)
  for (let i = 0; i < size; i++) {
    const lng = ((x + i / size) / 2 ** z) * 360 - 180
    const m = 111320 * Math.cos((Y * Math.PI) / 180)
    for (let j = 0; j < size; j++) data[j * size + i] = 200 + Math.max(0, Math.min(lng + 80.84, -80.83 - lng) * m) * 0.2
  }
  return { size, data }
})

type Row = { way: number; piece: number; kind: string; half: number; floor: number[]; starts: boolean; ends: boolean; coords: [number, number][] }
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const bores = async (): Promise<Row[]> => (await sql`
  SELECT way::int AS way, piece, kind, half, floor, starts, ends, ST_AsGeoJSON(geom, 15)::json->'coordinates' AS coords FROM tunnel_bores ORDER BY way, piece`) as unknown as Row[]
const of = (rows: Row[], way: number) => rows.filter(r => r.way === way)
/** The floor where the bore passes a longitude. */
const floorAt = (rows: Row[], lng: number) => {
  for (const r of rows) for (let i = 1; i < r.coords.length; i++) {
    const [a, b] = [r.coords[i - 1][0], r.coords[i][0]]
    if (lng >= a && lng <= b) return r.floor[i - 1] + ((r.floor[i] - r.floor[i - 1]) * (lng - a)) / (b - a)
  }
  return NaN
}

run('tunnel bores', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE ${SCHEMA}.geo_places (id text, osm_type char(1), osm_id bigint, name text, categories text[], tags jsonb,
        geom geometry(Geometry, 4326), geom_type text, admin_level int);
      CREATE TABLE ${SCHEMA}.road_surfaces (fid bigint, bridge boolean, geom geometry(MultiPolygon, 4326), kind text);`)
    const [{ shared }] = await sql`SELECT to_regclass('public.tunnel_cuts') IS NOT NULL AS shared`
    if (shared) throw new Error('public has a tunnel_cuts table of its own: point DATABASE_URL at an empty scratch database')
    await sql.unsafe(ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS tunnel_cuts')))
    for (const [id, wkt, tags] of ways)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type) VALUES (${'way/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'line')`
    await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type) VALUES ('way/20', 'W', 20, ${sql.json({ natural: 'water' })}, ST_GeomFromText(${river}, 4326), 'area')`
    await buildArea(sql, [ridge(), ridge()], AREA)
    await buildBores(sql, ridge(), [AREA])
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('runs from cut to cut through both ways, meeting each cut at its own floor', async () => {
    const rows = await bores()
    expect([...new Set(rows.map(r => r.way))]).toEqual([2, 3, 5, 7])
    const cuts = await sql`SELECT ST_X(anchor) AS lng, floor[at + 1] AS floor FROM tunnel_cuts WHERE ST_Y(anchor) > 35.22 AND kind = 'road' ORDER BY lng`
    expect(cuts).toHaveLength(2)
    const [a, b] = [of(rows, 2), of(rows, 3)]
    expect(a[0].starts && b.at(-1)!.ends).toBe(true)
    expect(a.at(-1)!.ends || b[0].starts).toBe(false)
    expect(a[0].floor[0]).toBeCloseTo(cuts[0].floor, 3)
    expect(b.at(-1)!.floor.at(-1)!).toBeCloseTo(cuts[1].floor, 3)
    expect(a[0].coords[0][0]).toBeCloseTo(cuts[0].lng, 6)
    expect(a.at(-1)!.floor.at(-1)!).toBe(b[0].floor[0])
    expect(a[0].half).toBeCloseTo(3.6, 3)
  })

  test('passes the railway under the road, and the road under the river', async () => {
    const rows = await bores()
    const rail = of(rows, 5)
    expect(rail[0].kind).toBe('rail')
    expect(Math.min(...rail.flatMap(r => r.floor))).toBeLessThan(floorAt(of(rows, 2), -80.837) - 5)
    // 15 m of water, 3 m of bed and the bore's own room.
    expect(floorAt(of(rows, 7), -80.813)).toBeLessThan(200 - 15 - 3 - 4.5)
  })

  test('comes out the same whichever tunnel is asked for', async () => {
    const before = await bores()
    await buildNetworks(sql, ridge(), [5])
    await buildNetworks(sql, ridge(), [3])
    expect(await bores()).toEqual(before)
    await sql`TRUNCATE tunnel_bores`
    await buildBores(sql, ridge(), [[-80.831, 35.224, -80.829, 35.226], [-80.82, 35.2, -80.8, 35.22]])
    expect(await bores()).toEqual(before)
  }, 60_000)

  test('serves each piece in decimetres, beside the cuts', async () => {
    const tiles = await sql`SELECT * FROM tunnel_cut_tiles WHERE kind = 'bore' ORDER BY id`
    const rows = await bores()
    expect(tiles).toHaveLength(rows.length)
    const [first] = tiles
    expect(first.id).toBe('bore:2:0')
    expect([first.at, first.open, first.shared]).toEqual([1, Number(rows[0].ends), 'road'])
    expect(first.line.split(';')).toHaveLength(rows[0].coords.length)
    expect(first.floor.split(',').map(Number)).toEqual(rows[0].floor.map(h => Math.round(h * 10)))
    expect(await sql`SELECT 1 FROM tunnel_cut_tiles WHERE kind = 'road'`).toHaveLength(2)
  })

  test('drops a tunnel no longer mapped and solves again what it crossed', async () => {
    const rail = of(await bores(), 5)
    await sql`UPDATE geo_places SET tags = tags - 'tunnel' WHERE osm_id IN (2, 3)`
    await buildBores(sql, ridge(), [[-80.841, 35.224, -80.829, 35.226]])
    const after = await bores()
    expect([...new Set(after.map(r => r.way))]).toEqual([5, 7])
    expect(Math.min(...of(after, 5).flatMap(r => r.floor))).toBeGreaterThan(Math.min(...rail.flatMap(r => r.floor)))
  }, 60_000)
})
