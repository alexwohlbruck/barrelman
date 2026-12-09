/**
 * Replays boundary changes through replay-derive.sql as replicate-extract.sh
 * would, in a throwaway schema, and checks parent_context and ts against a
 * full resolve-parent-context.sql pass over the same rows, and which rows were
 * written to get there.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/replay-derive.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'replay_derive_test'

interface Place {
  id: string
  name: string | null
  wkt: string
  adminLevel?: number
  tags?: Record<string, string>
}

const box = (x0: number, y0: number, x1: number, y1: number) =>
  `POLYGON((${x0} ${y0}, ${x1} ${y0}, ${x1} ${y1}, ${x0} ${y1}, ${x0} ${y0}))`
const boundary = (osmId: number, name: string, adminLevel: number, wkt: string): Place =>
  ({ id: `relation/${osmId}`, name, wkt, adminLevel, tags: { boundary: 'administrative' } })

const STATE = boundary(1, 'State', 4, box(0, 0, 10, 10))
const ALPHA = boundary(2, 'Alpha', 6, box(0, 0, 4, 10))
const BETA = boundary(3, 'Beta', 6, box(4, 0, 10, 10))

/** Named points on a grid: x 0.5..11.5 (the last two columns lie outside the state), every third with an address. */
const points: Place[] = []
for (let x = 0; x < 12; x++)
  for (let y = 0; y < 4; y++) {
    const n = x * 4 + y + 1
    points.push({
      id: `node/${n}`,
      name: `Cafe ${n}`,
      wkt: `POINT(${x + 0.5} ${y * 3 + 0.5})`,
      tags: n % 3 === 0 ? { amenity: 'cafe', 'addr:city': 'Springfield', 'addr:street': 'Main Street' } : { amenity: 'cafe' },
    })
  }
points.push({ id: 'node/900', name: null, wkt: 'POINT(2.5 2.5)', tags: { amenity: 'bench' } })

const inColumn = (x: number) => [0, 1, 2, 3].map(y => `node/${x * 4 + y + 1}`)
const insideState = points.filter(p => p.name && Number(p.wkt.match(/\((\S+)/)![1]) < 10).map(p => p.id)

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const file = (name: string) => readFileSync(join(import.meta.dir, name), 'utf8')

async function insert(places: Place[]) {
  for (const p of places) {
    const [type, osmId] = p.id.split('/')
    await sql`
      INSERT INTO geo_places (id, osm_type, osm_id, name, tags, categories, centroid, geom, geom_type, admin_level)
      SELECT ${p.id}, ${type[0].toUpperCase()}, ${Number(osmId)}, ${p.name}, ${sql.json(p.tags ?? {})}, '{}',
             ST_PointOnSurface(g), g, ${p.wkt.startsWith('POINT') ? 'point' : 'area'}, ${p.adminLevel ?? null}
      FROM (SELECT ST_GeomFromText(${p.wkt}, 4326) AS g) s`
  }
}

/** One replication cycle: `removed` leave, `added` arrive, and the swapped rows are re-derived. */
async function replay(removed: string[], added: Place[]) {
  await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
    CREATE TABLE osm_replay.old_places (id text, osm_type char(1), osm_id bigint, name text, categories text[],
      geom geometry, geom_type text, admin_level int)`)
  await sql`
    WITH gone AS (
      DELETE FROM geo_places WHERE id = ANY(${removed})
      RETURNING id, osm_type, osm_id, name, categories, geom, geom_type, admin_level
    )
    INSERT INTO osm_replay.old_places SELECT * FROM gone`
  await insert(added)
  await sql`CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id = ANY(${added.map(p => p.id)})`
  await sql.unsafe(file('replay-derive.sql'))
}

const derived = async () =>
  Object.fromEntries((await sql`SELECT id, parent_context, ts::text AS ts FROM geo_places`).map(r => [r.id, [r.parent_context, r.ts]]))
const versions = async () =>
  Object.fromEntries((await sql`SELECT id, ctid::text || ' ' || xmin::text AS v FROM geo_places`).map(r => [r.id, r.v]))

/** What a full import would have derived for the rows as they now stand. */
async function fullPass() {
  await sql.unsafe(`UPDATE geo_places SET parent_context = NULL, ts = NULL; ${file('resolve-parent-context.sql')}`)
  return derived()
}

/** Replays a cycle and returns the ids of the rows it wrote, after checking the result against a full pass. */
async function replayAndCompare(removed: string[], added: Place[]) {
  const before = await versions()
  await replay(removed, added)
  const after = await versions()
  const got = await derived()
  expect(got).toEqual(await fullPass())
  return Object.keys(after).filter(id => before[id] !== after[id]).sort()
}

run('replay-derive parent context', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const postImport = file('post-import.sql')
    const buildTs = postImport.slice(postImport.indexOf('CREATE OR REPLACE FUNCTION build_ts('), postImport.indexOf('$fn$;') + 5)
    await sql.unsafe(`CREATE EXTENSION IF NOT EXISTS unaccent;
      DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text NOT NULL, osm_type char(1), osm_id bigint, name text, names text[], tags jsonb NOT NULL,
        categories text[], centroid geometry(Point, 4326), geom geometry(Geometry, 4326), geom_type text, admin_level int,
        area_m2 real GENERATED ALWAYS AS ((ST_Area(geom::geography))::real) STORED,
        address jsonb, hours text, phones text[], websites text[], name_abbrev text, codes text[], parent_context text, ts tsvector);
      CREATE INDEX ON geo_places (id);
      CREATE INDEX ON geo_places USING gist (geom);
      CREATE INDEX ON geo_places USING gist (centroid);
      ${buildTs}`)
    await replay([], [STATE, ALPHA, BETA, ...points])
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; DROP SCHEMA IF EXISTS osm_replay CASCADE`)
    await sql?.end()
  }, 60_000)

  test('fresh rows get what a full pass gives them', async () => {
    const got = await derived()
    expect(got['node/1'][0]).toBe('Alpha State')
    expect(got['node/3'][0]).toBe('Main Street Springfield   Alpha State')
    expect(got['node/45'][0]).toBe('Main Street Springfield')
    expect(got['node/44']).toEqual([null, "'44':2 'c4':3 'cafe':1"])
    expect(got['node/900']).toEqual([null, null])
    expect(got).toEqual(await fullPass())
  }, 60_000)

  test('a moved border rewrites only the rows that changed hands', async () => {
    const alpha = { ...ALPHA, wkt: box(0, 0, 4.8, 10) }
    const beta = { ...BETA, wkt: box(4.8, 0, 10, 10) }
    const written = await replayAndCompare([ALPHA.id, BETA.id], [alpha, beta])
    expect(written).toEqual([...inColumn(4), ALPHA.id, BETA.id].sort())
    expect((await derived())['node/17'][0]).toBe('Alpha State')
  }, 60_000)

  test('a boundary replaced by its twin rewrites no row inside it', async () => {
    const twin = { ...STATE, id: 'relation/9' }
    expect(await replayAndCompare([STATE.id], [twin])).toEqual([twin.id])
  }, 60_000)

  test('a boundary that vanishes takes its name off every row inside, and off none outside', async () => {
    const written = await replayAndCompare(['relation/9'], [])
    expect(written).toEqual([...insideState, ALPHA.id, BETA.id].sort())
    expect((await derived())['node/1'][0]).toBe('Alpha')
  }, 60_000)

  test('a renamed boundary renames it on every row inside', async () => {
    const written = await replayAndCompare([ALPHA.id], [{ ...ALPHA, name: 'Aleph', wkt: box(0, 0, 4.8, 10) }])
    expect(written).toEqual([...[0, 1, 2, 3, 4].flatMap(inColumn), ALPHA.id].sort())
    expect((await derived())['node/3'][0]).toBe('Main Street Springfield   Aleph')
  }, 60_000)

  test('a swapped place is rewritten once and its neighbours are left alone', async () => {
    const cafe = { ...points[0], name: 'Bistro 1' }
    expect(await replayAndCompare([cafe.id], [cafe])).toEqual([cafe.id])
    expect((await derived())[cafe.id]).toEqual(['Aleph', "'1':2 'aleph':4 'b1':3 'bistro':1"])
  }, 60_000)
})
