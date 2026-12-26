/**
 * Runs the highway loop backfill over made-up closed ways in a throwaway schema.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \\
 *      bun test import/backfill-highway-loops.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'highway_loops_test'
const read = (file: string) => readFileSync(join(import.meta.dir, file), 'utf8')
const backfill = read('backfill-highway-loops.sql')

test('the import and the backfill know the same tags of areas', () => {
  const words = (text: string) => [...text.matchAll(/'([^']+)'/g)].map((m) => m[1]).sort()
  const lua = read('osm2pgsql-flex.lua').match(/local AREA_KEYS = \{([^}]*)\}/)![1]
  const sql = backfill.match(/NOT tags \?\| array\[([^\]]*)\]/)![1]
  expect(words(lua)).toEqual(words(sql))
})

const run = DATABASE_URL ? describe : describe.skip
run('backfill-highway-loops.sql', () => {
  let sql: postgres.Sql
  const loops = [
    { highway: 'footway' },
    { highway: 'residential', junction: 'roundabout' },
    { highway: 'footway', railway: 'tram' },
  ]
  const areas = [
    { highway: 'pedestrian', area: 'yes' },
    { highway: 'pedestrian', place: 'square' },
    { highway: 'footway', railway: 'platform' },
    { highway: 'footway', public_transport: 'platform' },
    { highway: 'pedestrian', 'area:highway': 'pedestrian' },
    { highway: 'service', aeroway: 'apron' },
    { highway: 'platform' },
    { highway: 'corridor', indoor: 'room' },
  ]

  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), tags jsonb, centroid geometry(Point, 4326),
        geom geometry(Geometry, 4326), geom_type text, area_m2 real);`)
    for (const [i, tags] of [...loops, ...areas].entries()) {
      await sql`INSERT INTO geo_places SELECT ${`W/${i}`}, 'W', ${sql.json(tags)}, ST_Centroid(g), g, 'area', 1
        FROM (SELECT ST_MakeEnvelope(0, 0, 0.001, 0.001, 4326) AS g) s`
    }
    await sql.unsafe(backfill)
  })

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('turns loops into lines and leaves what is an area by another tag', async () => {
    const rows = await sql`SELECT tags, geom_type, GeometryType(geom) AS shape FROM geo_places`
    const of = (type: string) => rows.filter((r) => r.geom_type === type).map((r) => r.tags)
    expect(of('line')).toHaveLength(loops.length)
    expect(of('line')).toEqual(expect.arrayContaining(loops))
    expect(of('area')).toHaveLength(areas.length)
    expect(rows.filter((r) => r.geom_type === 'line').every((r) => r.shape === 'LINESTRING')).toBe(true)
  })
})
