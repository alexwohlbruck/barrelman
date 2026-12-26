/**
 * Where the names of campuses and Indigenous lands stand, over synthetic areas
 * in a throwaway schema.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/area-label-points.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { readFileSync } from 'fs'
import { join } from 'path'
import postgres from 'postgres'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'area_label_points_test'
let sql: postgres.Sql

const square = (x: number, size = 0.02) =>
  `(${x} 0, ${x + size} 0, ${x + size} ${size}, ${x} ${size}, ${x} 0)`

/** An area of 0.02° with its corner at `x`, its nodes placed relative to it. */
async function park(id: number, x: number, members: [role: string, dx: number][], place?: { dx: number; name: string }) {
  await sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type)
    VALUES (${`relation/${id}`}, 'R', ${id}, ${`Park ${id}`}, '{"leisure": "park"}', ST_GeomFromText(${`POLYGON(${square(x)})`}, 4326), 'area')`
  for (const [i, [role, dx]] of members.entries()) {
    const node = id * 10 + i
    await point(node, x + dx, 'Somewhere', 'town')
    await sql`INSERT INTO area_label_nodes VALUES (${id}, ${role}, ${node})`
  }
  if (place) await point(id * 10 + 9, x + place.dx, place.name, 'neighbourhood')
}
const point = (id: number, x: number, name: string, place: string) =>
  sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type)
    VALUES (${`node/${id}`}, 'N', ${id}, ${name}, ${sql.json({ place })}, ST_SetSRID(ST_MakePoint(${x}, 0.003), 4326), 'point')`

/** The label's distance from the area's west side, in thousandths of a degree. */
const label = async (id: number) =>
  Math.round(1000 * Number((await sql`SELECT ST_X(label_point) - ST_XMin(geom) AS dx FROM campus_labels WHERE id = ${`relation/${id}`}`)[0].dx))

describe.skipIf(!DATABASE_URL)('where the name of an area stands', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, tags jsonb,
        geom geometry(Geometry, 4326), geom_type text, admin_level int,
        centroid geometry(Point, 4326) GENERATED ALWAYS AS (ST_Centroid(geom)) STORED,
        area_m2 real GENERATED ALWAYS AS (ST_Area(geom::geography)::real) STORED);`)
    await sql.unsafe(readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8'))

    await park(1, 1, [['admin_centre', 0.004], ['label', 0.002]], { dx: 0.006, name: 'Park 1' })
    await park(2, 2, [['admin_centre', 0.004]], { dx: 0.006, name: 'Park 2' })
    await park(3, 3, [], { dx: 0.006, name: 'PARK 3' })
    await park(4, 4, [], { dx: 0.006, name: 'Another' })
    await park(5, 5, [['label', 0.5]], { dx: 0.006, name: 'Park 5' })
    // A way whose number is that of a relation with a label.
    await sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type)
      SELECT 'way/1', 'W', 1, 'Way 1', tags, geom, geom_type FROM geo_places WHERE id = 'relation/1'`

    // Two parcels of one land, its label in the second.
    await sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type) VALUES ('relation/6', 'R', 6, 'Land',
      '{"boundary": "aboriginal_lands", "name": "Land"}', ST_GeomFromText(${`MULTIPOLYGON((${square(6)}), (${square(7)}))`}, 4326), 'area')`
    await point(60, 7.002, 'Somewhere', 'locality')
    await sql`INSERT INTO area_label_nodes VALUES (6, 'label', 60)`
    await sql.unsafe('REFRESH MATERIALIZED VIEW campus_labels; REFRESH MATERIALIZED VIEW aboriginal_lands')
  })
  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('at the label member before the admin centre and the place node', async () => expect(await label(1)).toBe(2))
  test('at the admin centre before the place node', async () => expect(await label(2)).toBe(4))
  test('at the place node of the same name', async () => expect(await label(3)).toBe(6))
  test('in the middle beside a node of another name', async () => expect(await label(4)).toBe(10))
  test('not at a label outside the area', async () => expect(await label(5)).toBe(6))
  test('a way does not take the label of the relation with its number', async () => {
    const [{ dx }] = await sql`SELECT ST_X(label_point) - 1 AS dx FROM campus_labels WHERE id = 'way/1'`
    expect(Number(dx)).toBeCloseTo(0.01, 4)
  })
  test('one row per parcel, and only the parcel that holds the label takes it', async () => {
    const rows = await sql`SELECT ST_X(label) AS x, ST_XMin(geom) AS west FROM aboriginal_lands ORDER BY west`
    expect(rows.map((r) => Math.round(1000 * (Number(r.x) - Number(r.west))))).toEqual([10, 2])
  })
  test('both layers refresh while they are read', async () => {
    await sql.unsafe('REFRESH MATERIALIZED VIEW CONCURRENTLY campus_labels')
    await sql.unsafe('REFRESH MATERIALIZED VIEW CONCURRENTLY aboriginal_lands')
  })
})
