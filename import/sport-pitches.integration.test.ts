/**
 * Lays out pitches in a throwaway schema and checks which nets, goals and
 * tables they get, where these stand and which way they face.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/sport-pitches.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'sport_pitches_test'
const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')

// Outlines on the equator, metres east by metres north.
const PITCHES: [name: string, sport: string, east: number, north: number][] = [
  ['tennis', 'tennis', 36, 18],
  // Sizes of real blocks, whose courts were counted on aerial photos.
  ['4 side by side', 'tennis', 66.1, 38.7],
  ['8 side by side', 'tennis', 134.5, 37.9],
  ['2 side by side', 'tennis', 35.9, 32.2],
  ['2 rows of 4', 'tennis', 71.6, 60],
  ['1 with wide sides', 'tennis', 35.5, 24],
  ['1 with others across', 'tennis', 30.1, 26.2],
  ['padel', 'padel', 10, 20],
  ['padel block', 'padel', 20, 33],
  ['badminton', 'badminton', 15, 7],
  ['handball', 'handball', 44, 24],
  ['handball wall', 'handball', 12, 6],
  ['team handball', 'team_handball;futsal', 40, 20],
  ['futsal', 'futsal', 40, 20],
  ['hockey', 'field_hockey', 55, 91.4],
  ['ice hockey', 'ice_hockey', 60, 30],
  ['table', 'table_tennis', 2.74, 1.525],
  ['tables', 'table_tennis', 30, 12],
  ['cricket', 'cricket', 120, 120],
]
const METRE = 1 / 111319.49
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql

// Props of a pitch, in metres east and north of its middle.
const props = async (name: string) =>
  (await sql`SELECT s.kind, s.direction, s.width, ST_X(s.geom) AS x, ST_Y(s.geom) AS y, ST_X(p.centroid) AS cx
      FROM sport_pitches s JOIN geo_places p USING (id)
      WHERE p.name = ${name} AND s.kind NOT IN ('surface', 'lines')`)
    .map(r => ({
      kind: r.kind,
      facing: Number(r.direction),
      width: r.width === null ? null : Math.round(r.width * 100) / 100,
      at: [(r.x - r.cx) / METRE, r.y / METRE].map(v => Math.round(v * 10) / 10 + 0) as [number, number],
    }))
    .sort((a, b) => a.at[0] - b.at[0] || a.at[1] - b.at[1])

run('what stands on pitches', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, tags jsonb,
        centroid geometry(Point, 4326), geom geometry(Geometry, 4326), geom_type text,
        admin_level int, area_m2 real);`)
    for (const [i, [name, sport, east, north]] of PITCHES.entries()) {
      const [x, w, h] = [i * 0.01, (east / 2) * METRE, (north / 2) * METRE]
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type, centroid)
        SELECT ${`way/${i + 1}`}, 'W', ${i + 1}, ${name}, ${sql.json({ leisure: 'pitch', sport })}, g, 'area', ST_Centroid(g)
        FROM (SELECT ST_MakeEnvelope(${x - w}::float8, ${-h}::float8, ${x + w}::float8, ${h}::float8, 4326) AS g) s`
    }
    await sql.unsafe(ddl)
    await sql`REFRESH MATERIALIZED VIEW sport_pitches`
  })
  afterAll(async () => {
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql.end()
  })

  test('nets span a court in its middle', async () => {
    expect(await props('tennis')).toEqual([{ kind: 'tennis-net', facing: 90, width: 12.8, at: [0, 0] }])
    const [padel, ...more] = await props('padel')
    expect(more).toEqual([])
    expect(padel).toMatchObject({ kind: 'padel-net', width: 10, at: [0, 0] })
    expect(padel!.facing % 180).toBe(0)
    expect(await props('badminton')).toEqual([{ kind: 'badminton-net', facing: 90, width: 6.1, at: [0, 0] }])
  })

  test('nets of a block lie the way its courts do', async () => {
    const nets = async (name: string) => (await props(name)).map(p => [p.facing % 180, ...p.at])
    const row = (n: number, wide: number) => Array.from({ length: n }, (_, i) => (i - (n - 1) / 2) * (wide / n))
    // Courts north to south, one beside the other from west to east.
    for (const [name, n, wide] of [['4 side by side', 4, 66.1], ['8 side by side', 8, 134.5]] as const) {
      const placed = await nets(name)
      expect(placed.map(([facing, , y]) => [facing, y])).toEqual(Array(n).fill([0, 0]))
      row(n, wide).forEach((x, i) => expect(placed[i]![1]).toBeCloseTo(x, 0))
    }
    // Courts west to east.
    expect(await nets('2 side by side')).toEqual([[90, 0, -8.1], [90, 0, 8.1]])
    expect(await nets('2 rows of 4')).toHaveLength(8)
    expect((await nets('2 rows of 4')).every(([facing]) => facing === 90)).toBe(true)
    expect(await nets('1 with wide sides')).toEqual([[90, 0, 0]])
    expect(await nets('1 with others across')).toEqual([[90, 0, 0]])
  })

  test('goals stand on both goal lines and face each other', async () => {
    const pair = (kind: string, width: number, x: number) => [
      { kind, facing: 90, width, at: [-x, 0] },
      { kind, facing: 270, width, at: [x, 0] },
    ]
    expect(await props('handball')).toEqual(pair('handball-goal', 3, 20))
    expect(await props('team handball')).toEqual(pair('handball-goal', 3, 20))
    expect(await props('futsal')).toEqual(pair('handball-goal', 3, 20))
    expect(await props('ice hockey')).toEqual(pair('ice-hockey-goal', 1.83, 26))
    expect(await props('hockey')).toEqual([
      { kind: 'hockey-goal', facing: 0, width: 3.66, at: [0, -45.7] },
      { kind: 'hockey-goal', facing: 180, width: 3.66, at: [0, 45.7] },
    ])
  })

  test('a single table stands along its outline', async () => {
    expect(await props('table')).toEqual([{ kind: 'table-tennis', facing: 90, width: null, at: [0, 0] }])
  })

  test('nothing is placed where the outline does not say where', async () => {
    for (const name of ['padel block', 'handball wall', 'tables', 'cricket']) expect(await props(name)).toEqual([])
  })
})
