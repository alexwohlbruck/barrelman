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
  parking_areas: 'VIEW',
  street_trees: 'VIEW',
  tree_rows: 'VIEW',
  woods: 'VIEW',
  object_lines: 'VIEW',
  stairs: 'VIEW',
  object_areas: 'VIEW',
  golf_features: 'VIEW',
  ski_features: 'VIEW',
  sport_tracks: 'VIEW',
}

type Tags = Record<string, string>
type Feature = { type: 'N' | 'W' | 'R'; wkt: string; tags: Tags; name?: string }

const point = (x: number, y: number, tags: Tags): Feature => ({ type: 'N', wkt: `POINT(${x} ${y})`, tags })
const line = (x: number, y: number, tags: Tags, name?: string): Feature =>
  ({ type: 'W', wkt: `LINESTRING(${x} ${y}, ${x + 0.001} ${y + 0.0005}, ${x + 0.002} ${y})`, tags, name })
const area = (x: number, y: number, size: number, tags: Tags, type: 'W' | 'R' = 'W', name?: string): Feature =>
  ({ type, wkt: `POLYGON((${x} ${y}, ${x + size} ${y}, ${x + size} ${y + size}, ${x} ${y + size}, ${x} ${y}))`, tags, name })
const ring = (x: number, y: number, size: number, tags: Tags): Feature => {
  const [a, b] = [size / 4, (3 * size) / 4]
  return { type: 'R', tags, wkt: `POLYGON((${x} ${y}, ${x + size} ${y}, ${x + size} ${y + size}, ${x} ${y + size}, ${x} ${y}),
    (${x + a} ${y + a}, ${x + a} ${y + b}, ${x + b} ${y + b}, ${x + b} ${y + a}, ${x + a} ${y + a}))` }
}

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

  area(-80.84, 35.22, 0.001, { amenity: 'parking', parking: 'multi-storey' }),
  area(8.54, 47.37, 0.001, { amenity: 'parking' }),
  point(8.54, 47.37, { amenity: 'parking' }),

  point(-122.4, 37.77, { natural: 'tree', leaf_type: 'broadleaved', genus: 'Platanus', height: '12 m', denotation: 'avenue' }),
  point(4.9, 52.37, { natural: 'tree' }),
  point(-46.6, -23.5, { natural: 'tree', species: 'Tipuana tipu', circumference: '1.4' }),
  line(4.9, 52.37, { natural: 'tree_row', taxon: 'Tilia', est_height: '9' }),
  line(-122.4, 37.77, { natural: 'tree_row' }),

  area(-123.1, 49.3, 0.01, { natural: 'wood', leaf_type: 'needleleaved' }),
  area(10.7, 59.9, 0.01, { landuse: 'forest', wood: 'deciduous', species: 'Quercus robur' }, 'R'),
  area(24.9, 60.2, 0.01, { natural: 'wood', leaf_type: 'unknown', taxon: 'Betula pendula' }),
  area(-3.2, 55.9, 0.01, { natural: 'wood' }),

  line(-80.84, 35.22, { barrier: 'fence', height: '1.8 m' }),
  area(2.29, 48.86, 0.0005, { barrier: 'hedge', height: 'tall' }),
  line(-80.83, 35.21, { highway: 'steps', step_count: '24', width: '2.5 m', 'handrail:left': 'yes' }),
  line(-73.96, 40.78, { highway: 'steps', step_count: 'many', width: "8'", 'ramp:stroller': 'yes', ramp: 'yes', conveying: 'no' }),
  area(-77.05, 38.889, 0.0005, { highway: 'steps', area: 'yes', layer: '1' }),
  area(-77.04, 38.889, 0.0005, { 'area:highway': 'steps' }),
  line(-73.98, 40.75, { highway: 'steps', tunnel: 'yes' }),
  line(-73.97, 40.75, { highway: 'steps', indoor: 'yes' }),
  line(-95.4, 29.7, { power: 'line', line: 'busbar' }),
  line(-95.5, 29.8, { power: 'minor_line' }),
  area(-95.6, 29.9, 0.001, { power: 'line' }),
  line(6.14, 46.2, { railway: 'tram', electrified: 'contact_line', line: 'main' }),
  line(6.15, 46.21, { railway: 'subway', electrified: 'contact_line', tunnel: 'yes' }),
  line(6.16, 46.22, { railway: 'rail', electrified: 'rail' }),

  area(-115.1, 36.1, 0.002, { power: 'generator', 'generator:source': 'solar' }),
  area(-115.2, 36.2, 0.002, { power: 'generator', 'generator:source': 'solar', location: 'roof' }),
  area(-115.3, 36.3, 0.002, { power: 'plant', 'plant:source': 'solar', 'generator:place': 'roof' }),
  area(-115.4, 36.4, 0.002, { power: 'plant', 'plant:source': 'solar' }),
  area(-0.15, 51.51, 0.0002, { landuse: 'flowerbed' }),
  area(-111.9, 33.4, 0.003, { natural: 'scrub' }),
  area(-0.16, 51.52, 0.0002, { natural: 'shrubbery', 'shrubbery:shape': 'box' }),
  point(-0.17, 51.53, { natural: 'shrub' }),
  area(-0.18, 51.54, 0.0002, { natural: 'shrub' }),

  area(-81.0, 35.0, 0.001, { golf: 'green' }),
  area(-81.01, 35.0, 0.001, { golf: 'heavy_rough' }),
  area(-81.02, 35.0, 0.001, { golf: 'clubhouse' }),
  line(-81.0, 35.01, { golf: 'hole', ref: '3', par: '4' }),
  line(-81.0, 35.02, { golf: 'hole' }),
  point(-81.0, 35.03, { golf: 'pin' }),
  line(-81.1, 35.01, { disc_golf: 'hole', ref: '5', par: '' }),
  line(-81.1, 35.02, { disc_golf: 'hole' }),
  point(-81.1, 35.03, { disc_golf: 'basket' }),
  point(-81.1, 35.04, { disc_golf: 'tee' }),

  line(-106.8, 39.2, { 'piste:type': 'downhill', 'piste:difficulty': 'Easy', 'piste:name': 'Ruthie', name: 'Way' }),
  { ...line(-106.8, 39.2, { 'piste:type': 'downhill', type: 'route', route: 'piste' }), type: 'R' },
  { ...line(-106.9, 39.3, { 'piste:type': 'nordic;hike', type: 'route', route: 'piste', 'piste:grooming': 'Classic;Skating' }), type: 'R' },
  { ...line(-106.7, 39.4, { 'piste:type': 'nordic', type: 'route', route: 'ski' }), type: 'R' },
  area(140.8, 42.8, 0.002, { 'piste:type': 'nordic', 'piste:grooming': ' Backcountry ' }),
  area(138.5, 36.7, 0.002, { 'piste:type': 'downhill', area: 'yes', 'piste:difficulty': 'insane' }),
  area(11.0, 47.4, 0.002, { 'piste:type': 'yes' }, 'R'),
  area(-106.8, 39.2, 0.02, { landuse: 'winter_sports' }),
  area(-106.5, 39.1, 0.02, { landuse: 'winter_sports', 'piste:type': 'downhill' }),
  point(-106.8, 39.21, { aerialway: 'pylon' }),

  area(-71.1, 42.37, 0.001, { leisure: 'track', sport: 'athletics', lanes: '8' }),
  area(-71.2, 42.38, 0.0002, { leisure: 'track' }),
  ring(-71.3, 42.39, 0.001, { leisure: 'track', sport: 'running;athletics', lanes: 'eight' }),
  line(-71.4, 42.4, { leisure: 'track', lanes: '4' }),
  area(-71.5, 42.41, 0.001, { leisure: 'track', sport: 'horse_racing' }),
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
    const colour = async () => (await sql`SELECT colour FROM coaster_tracks WHERE name = 'Cyclone'`)[0].colour
    await sql`UPDATE geo_places SET tags = tags || '{"colour": "green"}' WHERE name = 'Cyclone'`
    await sql.unsafe(ddl)
    expect(await colour()).toBe('red')
    await sql`SELECT refresh_stored_layer('coaster_tracks')`
    expect(await colour()).toBe('green')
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
