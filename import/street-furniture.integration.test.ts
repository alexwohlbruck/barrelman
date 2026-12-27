/**
 * Places benches among made-up surroundings in a throwaway schema and checks
 * which way `street_furniture` turns them.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \\
 *      bun test import/street-furniture.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'street_furniture_test'
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql

type Tags = Record<string, string>
type P = [number, number]
type Feature = { tags: Tags; at: P[]; area?: boolean }

// Metres east and north of a corner in the middle of nowhere.
const [LON, LAT] = [-100, 40]
const degrees = ([x, y]: P) => `${LON + x / (111320 * Math.cos((LAT * Math.PI) / 180))} ${LAT + y / 111320}`
const wkt = ({ at, area }: Feature) => {
  const points = at.map(degrees).join(', ')
  if (area) return `POLYGON((${points}, ${degrees(at[0])}))`
  return at.length > 1 ? `LINESTRING(${points})` : `POINT(${points})`
}
const box = (x: number, y: number, w: number, h: number, tags: Tags): Feature =>
  ({ tags, area: true, at: [[x, y], [x + w, y], [x + w, y + h], [x, y + h]] })
const line = (tags: Tags, ...at: P[]): Feature => ({ tags, at })
const bench = (tags: Tags = {}, ...at: P[]): Feature => ({ tags: { amenity: 'bench', ...tags }, at: at.length ? at : [[0, 0]] })
// Runs east, five metres to the south.
const path = line({ highway: 'footway' }, [-30, -5], [30, -5])

/** The directions of the given benches, in order. */
async function directions(...features: Feature[]) {
  await sql`TRUNCATE geo_places`
  for (const [i, f] of features.entries()) {
    await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type, centroid)
      SELECT ${`X/${i}`}, ${f.at.length > 1 ? 'W' : 'N'}, ${i + 1}, ${sql.json(f.tags)}, g,
             ${f.area ? 'area' : f.at.length > 1 ? 'line' : 'point'}, ST_Centroid(g)
      FROM (SELECT ST_GeomFromText(${wkt(f)}, 4326) AS g) s`
  }
  const rows = await sql`SELECT direction FROM street_furniture_live WHERE kind = 'bench' ORDER BY fid / 4`
  return rows.map((r) => r.direction as string)
}

run('street_furniture benches', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, tags jsonb,
        centroid geometry(Point, 4326), geom geometry(Geometry, 4326), geom_type text,
        admin_level int, area_m2 real);`)
    await sql.unsafe(readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8'))
  }, 120_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('one faces its path, and a mapped direction wins over everything', async () => {
    const pond = box(-5, 2, 10, 10, { natural: 'water' })
    expect(await directions(bench(), path)).toEqual(['180'])
    expect(await directions(bench({ direction: 'NE' }), path, pond)).toEqual(['NE'])
    expect(await directions(bench())).toEqual([''])
  })

  // Each lies north of the bench, on the side away from the path.
  for (const [what, thing, near, far] of [
    ['a building', { building: 'yes' }, 2.5, 3.5],
    ['a lawn', { landuse: 'grass' }, 1, 2],
    ['a garden', { leisure: 'garden' }, 1, 2],
  ] as [string, Tags, number, number][]) {
    test(`one has its back to ${what} right behind it`, async () => {
      // The path is north too, across it, so that alone it would turn the bench round.
      const beyond = line({ highway: 'footway' }, [-30, 9], [30, 9])
      expect(await directions(bench(), box(-5, near, 10, 3, thing), beyond)).toEqual(['180'])
      expect(await directions(bench(), box(-5, far, 10, 3, thing), beyond)).toEqual(['0'])
    })
  }

  test('one has its back to a wall or fence, and none to a roof', async () => {
    const north = line({ highway: 'footway' }, [-30, 5], [30, 5])
    for (const barrier of ['wall', 'retaining_wall', 'fence']) {
      expect(await directions(bench(), line({ barrier }, [-9, 1.5], [9, 1.5]), north)).toEqual(['180'])
      expect(await directions(bench(), line({ barrier }, [-9, 2.5], [9, 2.5]), north)).toEqual(['0'])
    }
    expect(await directions(bench(), box(-5, 1, 10, 3, { building: 'roof' }), north)).toEqual(['0'])
    expect(await directions(bench(), box(-5, -5, 10, 10, { building: 'yes' }), north)).toEqual(['0'])
  })

  test('one looks over water or a playground in front, away from its path', async () => {
    expect(await directions(bench(), path, box(-5, 4, 10, 9, { natural: 'water' }))).toEqual(['0'])
    expect(await directions(bench(), path, box(-5, 6, 10, 9, { natural: 'water' }))).toEqual(['180'])
    expect(await directions(bench(), path, box(-5, 2, 10, 9, { leisure: 'playground' }))).toEqual(['0'])
  })

  test('those standing on one path face the same side of it', async () => {
    const on = line({ highway: 'footway' }, [-30, 0], [30, 0])
    const [a, b, c] = await directions(bench({}, [-4, 0]), bench({}, [0, 0]), bench({}, [4, 0]), on)
    expect(['0', '180']).toContain(a)
    expect([b, c]).toEqual([a, a])
  })

  test('one mapped as a line or an area faces across its length, to the side of its path', async () => {
    // Turned a little from the path: 10 degrees off east.
    const tilt = Math.tan((10 * Math.PI) / 180)
    expect(await directions(bench({}, [-2, 2 * tilt], [2, -2 * tilt]), path)).toEqual(['190'])
    const seat = { ...box(-2, -0.25, 4, 0.5, { amenity: 'bench' }) }
    expect(await directions(seat, path)).toEqual(['180'])
    // A square seat has no length to face across.
    expect(await directions(box(-1, -1, 2, 2, { amenity: 'bench' }), path)).toEqual(['180'])
    // A round one has no middle outside its line, and is served all the same.
    expect(await directions(line({ amenity: 'bench' }, [-3, 0], [0, 3], [3, 0]), path)).toHaveLength(1)
  })

  test('nothing but benches turns its back on what is behind it', async () => {
    await directions(bench(), path, box(-5, 1, 10, 3, { natural: 'water' }))
    await sql`UPDATE geo_places SET tags = '{"amenity": "bicycle_parking"}' WHERE tags->>'amenity' = 'bench'`
    const [row] = await sql`SELECT direction FROM street_furniture_live`
    expect(row.direction).toBe('180')
  })
})
