/**
 * Builds the stored tile layers over synthetic features in a throwaway schema
 * and checks each table against the view that defines it.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/stored-layers.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'stored_layers_test'

// Each layer, and what served it before it was stored.
const LAYERS: Record<string, 'VIEW' | 'MATERIALIZED VIEW'> = {
  buildings_3d: 'MATERIALIZED VIEW',
  coaster_tracks: 'VIEW',
}

type Tags = Record<string, string>
type Feature = { type: 'N' | 'W' | 'R'; wkt: string; tags: Tags; name?: string }

const point = (x: number, y: number, tags: Tags): Feature => ({ type: 'N', wkt: `POINT(${x} ${y})`, tags })
const line = (x: number, y: number, tags: Tags, name?: string): Feature =>
  ({ type: 'W', wkt: `LINESTRING(${x} ${y}, ${x + 0.001} ${y + 0.0005}, ${x + 0.002} ${y})`, tags, name })
const area = (x: number, y: number, size: number, tags: Tags, type: 'W' | 'R' = 'W', name?: string): Feature =>
  ({ type, wkt: `POLYGON((${x} ${y}, ${x + size} ${y}, ${x + size} ${y + size}, ${x} ${y + size}, ${x} ${y}))`, tags, name })

// Scattered, so that insertion order is not already spatial order.
const features: Feature[] = [
  line(-73.98, 40.57, { roller_coaster: 'track', layer: '1', colour: 'red' }, 'Cyclone'),
  area(2.35, 48.85, 0.002, { roller_coaster: 'track', color: 'blue', layer: '1;2' }),
  line(139.7, 35.6, { railway: 'roller_coaster', layer: ' -1 ' }),
  point(-73.98, 40.57, { roller_coaster: 'track' }),
  line(-118.6, 34.42, { roller_coaster: 'support' }),

  area(-74.0, 40.7, 0.001, { building: 'office', height: '40 m', 'roof:colour': 'grey' }),
  area(-74.0, 40.7, 0.001, { 'building:part': 'yes', 'building:levels': '3', 'building:colour': '#aa8866' }),
  area(-74.0, 40.7, 0.0004, { 'building:part': 'yes', height: '40' }),
  area(13.4, 52.5, 0.0005, { building: 'yes' }),
  area(151.2, -33.9, 0.0005, { building: 'yes', location: 'underground' }),
  area(-0.1, 51.5, 0.0005, { building: 'bridge', 'bridge:support': 'pier', height: '8' }),
]

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')

const relkind = async (name: string) =>
  (await sql`SELECT relkind FROM pg_class WHERE oid = to_regclass(${name})`)[0]?.relkind as string | undefined
const columns = async (name: string) =>
  sql`SELECT attname, format_type(atttypid, atttypmod) AS type FROM pg_attribute
      WHERE attrelid = to_regclass(${name}) AND attnum > 0 AND NOT attisdropped ORDER BY attnum`
const difference = async (a: string, b: string) =>
  Number((await sql.unsafe(`SELECT count(*) AS n FROM (
    (TABLE ${a} EXCEPT ALL TABLE ${b}) UNION ALL (TABLE ${b} EXCEPT ALL TABLE ${a})) d`))[0].n)
const count = async (name: string) => Number((await sql.unsafe(`SELECT count(*) AS n FROM ${name}`))[0].n)

run('stored tile layers', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, tags jsonb,
        centroid geometry(Point, 4326), geom geometry(Geometry, 4326), geom_type text,
        admin_level int, area_m2 real);`)
    for (const [i, f] of features.entries()) {
      const kind = f.wkt.startsWith('POINT') ? 'point' : f.wkt.startsWith('LINESTRING') ? 'line' : 'area'
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type, centroid, area_m2)
        SELECT ${`${f.type}/${i + 1}`}, ${f.type}, ${i + 1}, ${f.name ?? null}, ${sql.json(f.tags)}, g, ${kind},
               ST_Centroid(g), CASE WHEN ${kind} = 'area' THEN ST_Area(g::geography) END
        FROM (SELECT ST_GeomFromText(${f.wkt}, 4326) AS g) s`
    }
    await sql.unsafe(ddl)
    // What a database from before these layers were stored holds: the view itself.
    for (const [layer, kind] of Object.entries(LAYERS)) {
      const [{ def }] = await sql`SELECT pg_get_viewdef(to_regclass(${layer + '_live'})) AS def`
      await sql.unsafe(`DROP TABLE ${layer}; CREATE ${kind} ${layer} AS ${def}`)
    }
    await sql.unsafe(`CREATE UNIQUE INDEX buildings_3d_fid_idx ON buildings_3d (fid);
      CREATE INDEX buildings_3d_geom_idx ON buildings_3d USING GIST (geom);
      COMMENT ON MATERIALIZED VIEW buildings_3d IS 'v3';`)
    await sql.unsafe(ddl)
  }, 120_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  for (const [layer, kind] of Object.entries(LAYERS)) {
    test(`${layer} is stored with the columns and rows of the view it replaces`, async () => {
      expect(await relkind(layer)).toBe(kind === 'VIEW' ? 'v' : 'm')
      const before = await columns(layer)
      await sql.unsafe(`CREATE TEMP TABLE was AS TABLE ${layer}`)

      await sql`SELECT refresh_stored_layer(${layer})`

      expect(await relkind(layer)).toBe('r')
      expect(await columns(layer)).toEqual(before)
      expect(await count(layer)).toBeGreaterThan(0)
      expect(await difference(layer, 'was')).toBe(0)
      await sql`DROP TABLE was`
    })

    test(`${layer} lies in spatial order behind a spatial index`, async () => {
      const [{ key }] = await sql`SELECT attname AS key FROM pg_attribute
        WHERE attrelid = to_regclass(${layer}) AND atttypid = 'geometry'::regtype`
      const [{ ordered }] = await sql.unsafe(`SELECT bool_and(prev IS NULL OR prev <= g) AS ordered
        FROM (SELECT ${key} AS g, lag(${key}) OVER (ORDER BY ctid) AS prev FROM ${layer}) s`)
      expect(ordered).toBe(true)
      const indexes = await sql`SELECT indexdef FROM pg_indexes WHERE schemaname = ${SCHEMA} AND tablename = ${layer}`
      expect(indexes.map(i => i.indexdef)).toEqual([expect.stringContaining(`USING gist (${key})`)])
    })
  }

  test('a rebuild picks up edits, and startup DDL leaves a built table alone', async () => {
    await sql`UPDATE geo_places SET tags = tags || '{"colour": "green"}' WHERE name = 'Cyclone'`
    await sql.unsafe(ddl)
    expect(await sql`SELECT colour FROM coaster_tracks WHERE name = 'Cyclone'`).toEqual([{ colour: 'red' }])
    await sql`SELECT refresh_stored_layer('coaster_tracks')`
    expect(await sql`SELECT colour FROM coaster_tracks WHERE name = 'Cyclone'`).toEqual([{ colour: 'green' }])
    expect(await difference('coaster_tracks', 'coaster_tracks_live')).toBe(0)
  })

  test('a new definition keeps the built rows readable and marks them stale', async () => {
    const version = async (name: string) =>
      (await sql`SELECT obj_description(to_regclass(${name}), 'pg_class') AS v`)[0].v
    const rows = await count('coaster_tracks')
    await sql`SELECT ensure_stored_layer('coaster_tracks', 'next')`
    expect(await count('coaster_tracks')).toBe(rows)
    expect(await version('coaster_tracks')).not.toBe('next')
    await sql`SELECT refresh_stored_layer('coaster_tracks', sorted => false)`
    expect(await version('coaster_tracks')).toBe('next')
    expect(await count('coaster_tracks')).toBe(rows)
  })

  test('a database with no layer yet gets an empty table to serve', async () => {
    await sql.unsafe(`DROP TABLE coaster_tracks`)
    await sql.unsafe(ddl)
    expect(await relkind('coaster_tracks')).toBe('r')
    expect(await count('coaster_tracks')).toBe(0)
  })
})
