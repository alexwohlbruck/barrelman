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
  ['padel', 'padel', 10, 20],
  ['padel block', 'padel', 20, 33],
  ['badminton', 'badminton', 15, 7],
  ['handball', 'handball', 44, 24],
  ['handball wall', 'handball', 12, 6],
  ['team handball', 'team_handball;futsal', 40, 20],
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
      WHERE p.name = ${name} AND s.kind NOT IN ('surface', 'lines') ORDER BY x, y`)
    .map(r => ({
      kind: r.kind,
      facing: Number(r.direction),
      width: r.width === null ? null : Math.round(r.width * 100) / 100,
      at: [(r.x - r.cx) / METRE, r.y / METRE].map(v => Math.round(v * 10) / 10 + 0),
    }))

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

  test('goals stand on both goal lines and face each other', async () => {
    const pair = (kind: string, width: number, x: number) => [
      { kind, facing: 90, width, at: [-x, 0] },
      { kind, facing: 270, width, at: [x, 0] },
    ]
    expect(await props('handball')).toEqual(pair('handball-goal', 3, 20))
    expect(await props('team handball')).toEqual(pair('handball-goal', 3, 20))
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
