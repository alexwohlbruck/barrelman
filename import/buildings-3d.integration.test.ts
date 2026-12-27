/**
 * Builds buildings_3d over synthetic part-mapped buildings in a throwaway
 * schema, to check how overlapping building:parts are cut and what is said
 * about roofs.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/buildings-3d.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'buildings_3d_test'

const box = (x0: number, y0: number, x1: number, y1: number) =>
  `POLYGON((${x0} ${y0}, ${x1} ${y0}, ${x1} ${y1}, ${x0} ${y1}, ${x0} ${y0}))`

const shapes: [number, string, Record<string, string>][] = [
  // A podium filling its outline, with a tower on one side of it.
  [1, box(0, 0, 0.001, 0.001), { building: 'commercial', height: '200' }],
  [2, box(0, 0, 0.001, 0.001), { 'building:part': 'yes', height: '15' }],
  [3, box(0, 0, 0.0005, 0.0005), { 'building:part': 'yes', height: '200' }],
  // A setback standing on its base, and a spire starting partway up the base.
  [10, box(0.01, 0, 0.011, 0.001), { 'building:part': 'yes', height: '20' }],
  [11, box(0.01, 0, 0.0105, 0.0005), { 'building:part': 'yes', height: '40', min_height: '20' }],
  [12, box(0.0102, 0.0002, 0.0103, 0.0003), { 'building:part': 'yes', height: '60', min_height: '5' }],
  // Neighbours whose shared wall is drawn a little off.
  [20, box(0.02, 0, 0.021, 0.001), { 'building:part': 'yes', height: '10' }],
  [21, box(0.02099, 0, 0.022, 0.001), { 'building:part': 'yes', height: '30' }],
  // The same part mapped twice, and a part wholly inside a taller one.
  [30, box(0.03, 0, 0.031, 0.001), { 'building:part': 'yes', height: '10' }],
  [31, box(0.03, 0, 0.031, 0.001), { 'building:part': 'yes', height: '10' }],
  [32, box(0.0302, 0.0002, 0.0303, 0.0003), { 'building:part': 'yes', height: '8' }],
]

/** Tags of a building on its own, and what its row must say. Omitted columns must be NULL. */
const roofs: [Record<string, string>, Record<string, unknown>][] = [
  [{ building: 'house' }, {}],
  [{ building: 'house', height: '7', 'roof:shape': 'flat', 'roof:height': '1' }, {}],
  [{ building: 'house', height: '7', 'roof:shape': 'many' }, {}],
  [{ building: 'house', height: '7', 'roof:shape': 'gabled', 'roof:height': '2.5' }, { roof_shape: 'gabled', roof_height: 2.5 }],
  [{ building: 'house', height: '7', 'roof:shape': 'Half-Hipped', 'roof:levels': '1' }, { roof_shape: 'half-hipped', roof_height: 3 }],
  [{ building: 'house', height: '7', 'roof:shape': 'gable;hipped', 'roof:angle': '35' }, { roof_shape: 'gabled', roof_angle: 35 }],
  // Storeys leave the roof out, so it stands on top of them.
  [{ building: 'house', 'building:levels': '2', 'roof:shape': 'hipped', 'roof:height': '3' },
    { roof_shape: 'hipped', roof_height: 3, eaves_height: 7.32, top_height: 10.32 }],
  [{ building: 'house', 'building:levels': '2', 'roof:levels': '1' }, { top_height: 10.32 }],
  [{ building: 'house', 'building:levels': '2', 'roof:shape': 'gabled' }, { roof_shape: 'gabled', eaves_height: 7.32 }],
  // Feet, inches and decimal commas.
  [{ building: 'yes', height: "30'" }, { top_height: 9.144 }],
  [{ building: 'yes', height: `23'6"`, min_height: '10 ft' }, { top_height: 7.1628, base_height: 3.048 }],
  [{ building: 'yes', height: '3,5' }, { top_height: 3.5 }],
  // Directions in degrees and points of the compass; along and across.
  [{ building: 'yes', height: '9', 'roof:shape': 'skillion', 'roof:direction': 'SSW' }, { roof_shape: 'skillion', roof_direction: 203 }],
  [{ building: 'yes', height: '9', 'roof:shape': 'skillion', 'roof:direction': '-90' }, { roof_shape: 'skillion', roof_direction: 270 }],
  [{ building: 'yes', height: '9', 'roof:shape': 'gabled', 'roof:orientation': 'across' }, { roof_shape: 'gabled', roof_across: true }],
  [{ building: 'yes', height: '9', 'roof:shape': 'gabled', 'roof:direction': 'along' }, { roof_shape: 'gabled' }],
  [{ building: 'yes', height: '9', 'roof:direction': '90' }, {}],
  // Materials from the list only.
  [{ building: 'yes', height: '9', 'building:material': 'Brick', 'roof:material': 'roof_tiles' }, { material: 'brick', roof_material: 'roof_tiles' }],
  [{ building: 'yes', height: '9', 'building:material': 'ask the owner' }, {}],
  // Parts of a kind of their own, and parts underground.
  [{ 'building:part': 'column', height: '9', min_height: '1' }, { part: 'column' }],
  [{ 'building:part': 'steps' }, { part: 'steps', top_height: 1 }],
  [{ 'building:part': 'yes', height: '9', layer: '-1' }, { underground: true }],
  [{ building: 'yes', height: '9', layer: '-1' }, {}],
  // Values no one can mean.
  [{ building: 'yes', height: 'tall', 'roof:shape': 'gabled', 'roof:height': 'low', 'roof:direction': 'up' }, { roof_shape: 'gabled' }],
  [{ building: 'yes', height: '9', 'roof:shape': 'gabled', 'roof:direction': '99999' }, { roof_shape: 'gabled' }],
]
const roofColumns = ['top_height', 'base_height', 'roof_shape', 'eaves_height', 'roof_height', 'roof_angle', 'roof_direction',
  'roof_across', 'roof_ring', 'material', 'roof_material', 'part', 'underground']
const roofId = (i: number) => 1000 + i
// Each well inside one zoom 16 tile (0.0055 degrees), clear of the others.
const roofBox = (i: number) => box(1.0010 + i * 360 / 65536, 1.0002, 1.0011 + i * 360 / 65536, 1.0003)

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
let before: postgres.RowList<postgres.Row[]>
const file = (name: string) => readFileSync(join(import.meta.dir, name), 'utf8')
const area = async (osmId: number) =>
  (await sql`SELECT ST_Area(geom) / 1e-6 AS a FROM buildings_3d WHERE id = ${'way/' + osmId}`)[0]?.a as number | undefined

run('buildings_3d part overlaps', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const ddl = file('create-detail-views.sql')
    const section = (title: string) => {
      const start = ddl.indexOf(`-- ─── ${title}`)
      return ddl.slice(start, ddl.indexOf('-- ─── ', start + 1))
    }
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, tags jsonb,
        geom geometry(Geometry, 4326), geom_type text,
        centroid geometry(Point, 4326) GENERATED ALWAYS AS (ST_Centroid(geom)) STORED,
        area_m2 real GENERATED ALWAYS AS (ST_Area(geom::geography)) STORED);
      ${section('Stored layers')}
      ${section('Tag values')}
      -- A table from before the roof columns, as an updated database has.
      CREATE TABLE buildings_3d (fid bigint, id text, geom geometry(MultiPolygon, 4326), render_height real,
        render_min_height real, colour text, roof_colour text, hide_3d boolean, group_id bigint, kind text);
      INSERT INTO buildings_3d (fid, id) VALUES (1, 'way/old');
      ${section('3D buildings')}`)
    before = await sql`SELECT * FROM buildings_3d`
    for (const [id, wkt, tags] of shapes)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
        VALUES (${'way/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'area')`
    for (const [i, [tags]] of roofs.entries())
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
        VALUES (${'way/' + roofId(i)}, 'W', ${roofId(i)}, ${sql.json(tags)}, ST_GeomFromText(${roofBox(i)}, 4326), 'area')`
    await sql`SELECT refresh_stored_layer('buildings_3d')`
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('cuts the tower out of the podium and leaves the tower whole', async () => {
    expect(await area(2)).toBeCloseTo(0.75, 6)
    expect(await area(3)).toBeCloseTo(0.25, 6)
    const [outline] = await sql`SELECT hide_3d FROM buildings_3d WHERE id = 'way/1'`
    expect(outline.hide_3d).toBe(true)
  })

  test('cuts only parts the taller one spans from the bottom up', async () => {
    expect(await area(10)).toBeCloseTo(1, 6)
    expect(await area(11)).toBeCloseTo(0.24, 6)
    expect(await area(12)).toBeCloseTo(0.01, 6)
  })

  test('ignores a sliver of overlap along a shared wall', async () => {
    expect(await area(20)).toBeCloseTo(1, 6)
  })

  test('drops a duplicate and a part hidden inside a taller one', async () => {
    const rows = await sql`SELECT id FROM buildings_3d WHERE id IN ('way/30', 'way/31', 'way/32')`
    expect(rows.map(r => r.id)).toEqual(['way/30'])
  })

  test('adds new columns to a table already served, and keeps its rows until the refresh', () => {
    expect(before).toHaveLength(1)
    for (const column of roofColumns) expect(before[0]).toHaveProperty(column, null)
  })

  test.each(roofs.map(([tags, expected], i) => [JSON.stringify(tags), i, expected] as const))('reads the roof of %s', async (_, i, expected) => {
    const [row] = await sql`SELECT * FROM buildings_3d WHERE id = ${'way/' + roofId(i)}`
    for (const column of roofColumns) {
      const want = expected[column] ?? null
      if (typeof want === 'number') expect(row[column]).toBeCloseTo(want, 3)
      else expect([column, row[column]]).toEqual([column, want])
    }
  })

  test('gives a part without a height of its own that of its outline', async () => {
    await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type) VALUES
      ('way/40', 'W', 40, ${sql.json({ building: 'yes', height: '20', 'building:material': 'stone' })}, ST_GeomFromText(${box(0.04, 0, 0.041, 0.001)}, 4326), 'area'),
      ('way/41', 'W', 41, ${sql.json({ 'building:part': 'yes' })}, ST_GeomFromText(${box(0.04, 0, 0.0405, 0.001)}, 4326), 'area')`
    const [part] = await sql`SELECT render_height, top_height, material FROM buildings_3d_live WHERE id = 'way/41'`
    expect(part).toEqual({ render_height: 5, top_height: 20, material: 'stone' })
  })

  test('sends the whole outline of a roof that a tile edge cuts, and only of those', async () => {
    const edge = 1.0986328125 // 200 tiles of zoom 16 east of Greenwich
    const roof = { building: 'house', height: '7', 'roof:shape': 'gabled' }
    const rows: [number, number, number, Record<string, string>][] = [
      [50, edge - 0.0002, edge + 0.0002, roof],
      [51, edge - 0.00005, edge + 0.0002, roof], // 38 units over: inside the buffer of its neighbour, and cut by it
      [52, edge + 0.0002, edge + 0.0004, roof],
      [53, edge - 0.0002, edge + 0.0002, { building: 'house', height: '7' }],
    ]
    for (const [id, x0, x1, tags] of rows)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
        VALUES (${'way/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_GeomFromText(${box(x0, 2.0001, x1, 2.0002)}, 4326), 'area')`
    const rings = await sql`SELECT id, ST_AsText(ST_LineFromEncodedPolyline(roof_ring, 7), 7) AS line
      FROM buildings_3d_live WHERE id IN ('way/50', 'way/51', 'way/52', 'way/53') ORDER BY id`
    expect(rings.map(r => r.line === null)).toEqual([false, false, true, true])
    expect(rings[0].line).toContain('1.0984328 2.0001')
    expect(rings[0].line).toContain('1.0988328 2.0002')
  })
})
