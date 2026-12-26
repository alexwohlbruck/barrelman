/**
 * Builds road beds over synthetic roads on a ridge, in a throwaway schema: a
 * primary road running through four cells under an overpass, a trunk road in
 * another, a small street under a railway bridge, and beds left behind where no road runs any more.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/generate-road-beds.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'
import type { Bbox } from '../src/config/regions'
import { occupiedCells } from '../src/lib/bridge-decks/areas'
import { Dem } from '../src/lib/bridge-decks/dem'
import { bedsIn, buildArea, storeBeds } from './generate-road-beds'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'road_beds_test'
const AREA: Bbox = [-80.84, 35.22, -80.8, 35.24]
const CELL = 0.01
const Y = 35.225

const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => p.join(' ')).join(', ')})`
const ways: [number, string, Record<string, string>][] = [
  [1, line([-80.835, Y], [-80.8255, Y]), { highway: 'primary', name: 'Ridge Road' }],
  [2, line([-80.8255, Y], [-80.812, Y]), { highway: 'primary', name: 'Ridge Road' }],
  [3, line([-80.812, Y], [-80.805, Y]), { highway: 'primary', name: 'Ridge Road' }],
  [4, line([-80.82, Y - 0.001], [-80.82, Y + 0.001]), { highway: 'secondary', bridge: 'yes', layer: '1' }],
  [5, line([-80.838, 35.235], [-80.832, 35.235]), { highway: 'trunk' }],
  // Neither is a road a bed is built for.
  [6, line([-80.808, 35.232], [-80.806, 35.232]), { highway: 'residential' }],
  [7, line([-80.818, 35.236], [-80.816, 35.236]), { highway: 'primary', bridge: 'yes' }],
  // A small street a railway bridge passes over is, there and as far as its bed runs on.
  [8, line([-80.809, 35.235], [-80.801, 35.235]), { highway: 'residential' }],
  [9, line([-80.805, 35.234], [-80.805, 35.236]), { railway: 'rail', bridge: 'yes', layer: '1' }],
]
const stale: [string, number, string][] = [
  // In a cell with no road at all, and beside the primary road, on a way OSM no longer has.
  ['bed:90:0', 90, line([-80.807, 35.2351], [-80.806, 35.2351])],
  ['bed:91:0', 91, line([-80.83, Y + 0.0002], [-80.829, Y + 0.0002])],
]

/** A ridge along each road, the ground falling half a metre for every metre north or south of it, and the overpass's deck read as ground 6 m up. */
const ridge = () => new Dem(async (z, x, y) => {
  const size = 256
  const data = new Float32Array(size * size)
  for (let j = 0; j < size; j++) {
    const lat = (Math.atan(Math.sinh(Math.PI * (1 - (2 * (y + j / size)) / 2 ** z))) * 180) / Math.PI
    const off = Math.min(Math.abs(lat - Y), Math.abs(lat - 35.235)) * 111320
    for (let i = 0; i < size; i++) {
      const east = (((x + i / size) / 2 ** z) * 360 - 180 + 80.82) * 111320 * Math.cos((Y * Math.PI) / 180)
      data[j * size + i] = 200 - off * 0.5 + (Math.abs(east) < 4 && Math.abs(lat - Y) < 0.001 ? 6 : 0)
    }
  }
  return { size, data }
})

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const stored = async () => (await sql`SELECT id, way, half, floor::text, level, narrow, ST_AsText(geom) AS line FROM road_beds ORDER BY id`).map(r => JSON.stringify(r))
const leaveStale = async () => {
  for (const [id, way, wkt] of stale)
    await sql`INSERT INTO road_beds (id, way, half, floor, geom) VALUES (${id}, ${way}, 4, '{1,1}', ST_GeomFromText(${wkt}, 4326)) ON CONFLICT (id) DO NOTHING`
}
const build = (workers: number) => buildArea(sql, ridge, workers, AREA, CELL)

run('road beds', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 4, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const [{ shared }] = await sql`SELECT to_regclass('public.road_beds') IS NOT NULL AS shared`
    if (shared) throw new Error('public has a road_beds table of its own: point DATABASE_URL at an empty scratch database')
    const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, tags jsonb, geom geometry(Geometry, 4326), geom_type text);
      CREATE INDEX ON geo_places USING gist (geom);
      ${ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS road_beds'), ddl.indexOf('CREATE OR REPLACE VIEW tunnel_cut_tiles'))}`)
    for (const [id, wkt, tags] of ways)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
        VALUES (${'way/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'line')`
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('the cells found to hold something are those a cell\'s own read finds something in', async () => {
    await leaveStale()
    const box = sql`ST_MakeEnvelope(${AREA[0]}, ${AREA[1]}, ${AREA[2]}, ${AREA[3]}, 4326)`
    const found = await occupiedCells(sql, sql`SELECT geom FROM geo_places WHERE geom && ${box} UNION ALL SELECT geom FROM road_beds WHERE geom && ${box}`,
      { origin: [AREA[0], AREA[1]], size: CELL, from: [0, 0], to: [3, 1] })
    const asked: Array<[number, number]> = []
    for (let i = 0; i < 4; i++)
      for (let j = 0; j < 2; j++) {
        const cell = sql`ST_MakeEnvelope(${AREA[0] + i * CELL}, ${AREA[1] + j * CELL}, ${AREA[0] + (i + 1) * CELL}, ${AREA[1] + (j + 1) * CELL}, 4326)`
        const [{ any }] = await sql`SELECT EXISTS (SELECT FROM geo_places WHERE geom && ${cell}) OR EXISTS (SELECT FROM road_beds WHERE geom && ${cell}) AS any`
        if (any) asked.push([i, j])
      }
    expect(found).toEqual(asked)
    expect(found).toEqual([[0, 0], [0, 1], [1, 0], [2, 0], [2, 1], [3, 0], [3, 1]])
  })

  test('beds every road on its ridge, under the overpass too, and clears beds no road is left for', async () => {
    await leaveStale()
    await build(1)
    const rows = await sql`SELECT way::int AS way, level, narrow, (SELECT max(h) FROM unnest(floor) h) AS top FROM road_beds ORDER BY way, id`
    expect(rows.map(r => r.way)).toEqual([1, 2, 3, 5, 8])
    // The deck's 6 m is not the road's: the bed carries straight on beneath, and lowers the ground to it, as far as the cell that built it saw.
    expect(rows.every(r => r.top > 198 && r.top < 201)).toBe(true)
    expect(rows.map(r => r.level)).toEqual([true, true, false, false, true])
    expect(rows.map(r => r.narrow)).toEqual([false, false, false, false, true])
  }, 30_000)

  test('cells built four at a time store what cells built one by one do, however often they are rebuilt', async () => {
    await sql`TRUNCATE road_beds`
    await build(1)
    const serial = await stored()
    expect(serial.length).toBeGreaterThan(3)
    await sql`TRUNCATE road_beds`
    for (let pass = 0; pass < 4; pass++) {
      await leaveStale()
      await build(4)
      expect(await stored()).toEqual(serial)
    }
  }, 60_000)

  test('a cell replaces the beds of a way another cell stored', async () => {
    await build(1)
    const before = await stored()
    await sql`UPDATE road_beds SET half = 99 WHERE way = 3`
    const cell: Bbox = [AREA[0] + 3 * CELL, AREA[1], AREA[0] + 4 * CELL, AREA[1] + CELL]
    await storeBeds(sql, cell, await bedsIn(sql, ridge(), cell))
    expect(await stored()).toEqual(before)
  }, 30_000)
})
