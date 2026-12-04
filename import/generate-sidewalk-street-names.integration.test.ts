/**
 * Names synthetic sidewalks beside two streets, in a throwaway schema: one
 * sidewalk running through three cells, another far off, and a row left behind
 * where no sidewalk runs any more.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/generate-sidewalk-street-names.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'
import type { Bbox } from '../src/config/regions'
import { buildAreas } from './generate-sidewalk-street-names'
import { cellsToBuild } from './sidewalk-street-name-cells'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'sidewalk_names_test'
const AREA: Bbox = [-80.9, 35.2, -80.7, 35.3]
const CELL = 0.02
/** About 8 m of latitude: a sidewalk's offset from its street. */
const BESIDE = 0.00007

const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => p.join(' ')).join(', ')})`
const ways: [number, string, Record<string, string>][] = [
  [1, line([-80.87, 35.23], [-80.81, 35.23]), { highway: 'residential', name: 'Elm Street' }],
  [2, line([-80.865, 35.23 + BESIDE], [-80.815, 35.23 + BESIDE]), { highway: 'footway', footway: 'sidewalk' }],
  [3, line([-80.73, 35.27], [-80.725, 35.27]), { highway: 'tertiary', name: 'Oak Avenue' }],
  [4, line([-80.729, 35.27 - BESIDE], [-80.726, 35.27 - BESIDE]), { highway: 'footway', footway: 'sidewalk' }],
  // Read, but with no street beside it to take a name from.
  [5, line([-80.775, 35.215], [-80.774, 35.215]), { highway: 'path' }],
]

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const stored = async () => (await sql`SELECT way_id, zones::text, ST_AsText(geom) AS line FROM sidewalk_street_names ORDER BY way_id`).map(r => JSON.stringify(r))
const leaveStale = () => sql`
  INSERT INTO sidewalk_street_names (way_id, geom, zones) VALUES (90, ST_GeomFromText(${line([-80.89, 35.29], [-80.889, 35.29])}, 4326), '[]')
  ON CONFLICT (way_id) DO NOTHING`

run('sidewalk street names', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 6, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const [{ shared }] = await sql`SELECT to_regclass('public.sidewalk_street_names') IS NOT NULL AS shared`
    if (shared) throw new Error('public has a sidewalk_street_names table of its own: point DATABASE_URL at an empty scratch database')
    const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, tags jsonb, geom geometry(Geometry, 4326), geom_type text);
      CREATE INDEX ON geo_places USING gist (geom);
      ${ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS sidewalk_street_names'), ddl.indexOf('-- A cycle way\'s heights'))}`)
    for (const [id, wkt, tags] of ways)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
        VALUES (${'way/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'line')`
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('only the cells holding a sidewalk or a stored row are built, of the fifty the area covers', async () => {
    await leaveStale()
    const cells = await cellsToBuild(sql, [AREA], CELL)
    expect(cells.map(c => c.slice(0, 2).map(v => v.toFixed(2)).join(','))).toEqual(['-80.90,35.28', '-80.88,35.22', '-80.86,35.22', '-80.84,35.22', '-80.82,35.22', '-80.78,35.20', '-80.74,35.26'])
    // An area sharing cells with another builds each once.
    expect(await cellsToBuild(sql, [AREA, [-80.88, 35.22, -80.8, 35.24]], CELL)).toEqual(cells)
  })

  test('names each sidewalk after the street beside it and drops the row no sidewalk is left for', async () => {
    await leaveStale()
    expect(await buildAreas(sql, [AREA], 1, CELL)).toEqual({ read: 6, named: 5, cells: 7 })
    const rows = await sql`SELECT way_id::int AS way, zones->0->>'name' AS name FROM sidewalk_street_names ORDER BY way_id`
    expect(rows.map(r => [r.way, r.name])).toEqual([[2, 'Elm Street'], [4, 'Oak Avenue']])
  }, 30_000)

  test('cells matched four at a time store what cells matched one by one do', async () => {
    await sql`TRUNCATE sidewalk_street_names`
    await buildAreas(sql, [AREA], 1, CELL)
    const serial = await stored()
    for (let pass = 0; pass < 3; pass++) {
      await sql`UPDATE sidewalk_street_names SET zones = '[]'`
      await leaveStale()
      await buildAreas(sql, [AREA], 4, CELL)
      expect(await stored()).toEqual(serial)
    }
  }, 60_000)
})
