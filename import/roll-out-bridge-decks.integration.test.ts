/**
 * Rolls measured heights out over a synthetic area and back, in a throwaway
 * schema on flat terrain, with an OSM change and an Update Bridge Decks run in
 * between, and compares with the same changes to a map that had no rollout.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/roll-out-bridge-decks.integration.test.ts
 */
import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { existsSync, readFileSync, mkdtempSync, rmSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { Dem } from '../src/lib/bridge-decks/dem'
import { toUnits, type UnitBox } from '../src/lib/bridge-decks/grid'
import { sealLidar } from '../src/lib/bridge-decks/lidar'
import { cells, UPDATE_CELL } from '../src/lib/bridge-decks/queue'
import { lidarMismatch } from './bridge-deck-cells'
import { buildArea } from './generate-bridge-decks'
import { apply, finish, rollback } from './roll-out-bridge-decks'
import { updateDecks } from './update-bridge-decks'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'bridge_rollout_test'
const Y = 35.23
const GROUND = 200
// Two cells side by side are rolled out over; decks stand in the one east of them too.
const at = (lng: number) => cells.at([toUnits(lng), toUnits(Y)])
const box = (lng: number): UnitBox => cells.box(at(lng))
const [WEST, MIDDLE, EAST] = [-80.86, -80.84, -80.81]
const area = [box(WEST), box(MIDDLE)]

const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => p.join(' ')).join(', ')})`
const bridge = { highway: 'primary', bridge: 'yes', layer: '1' }
/** A road over a river with 400 m of bridge about `lng`. */
const crossing = (first: number, lng: number): [number, string, Record<string, string>][] => [
  [first, line([lng - 0.004, Y], [lng - 0.002, Y]), { highway: 'primary' }],
  [first + 1, line([lng - 0.002, Y], [lng + 0.002, Y]), bridge],
  [first + 2, line([lng + 0.002, Y], [lng + 0.004, Y]), { highway: 'primary' }],
  [first + 3, line([lng, Y - 0.001], [lng, Y + 0.001]), { waterway: 'river' }],
]
const ways = [...crossing(10, WEST), ...crossing(20, MIDDLE), ...crossing(30, EAST)]

const flat = () => new Dem(async () => ({ size: 4, data: new Float32Array(16).fill(GROUND) }))
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
let root: string
const saved = { mesh: process.env.BRIDGE_MESH_DIR, lidar: process.env.BRIDGE_DECKS_LIDAR }
const file = (name: string) => readFileSync(join(import.meta.dir, name), 'utf8')
const add = async ([id, wkt, tags]: (typeof ways)[number]) => sql`
  INSERT INTO geo_places (id, osm_type, osm_id, categories, tags, geom, geom_type)
  VALUES (${`way/${id}`}, 'W', ${id}, ${[`highway/${tags.highway}`]}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'line')`
/** Every stored deck in full but for when it was written. */
const snapshot = async () => (await sql`SELECT (to_jsonb(d) - 'updated_at')::text AS row, ST_AsEWKT(geom) AS geom FROM bridge_decks d ORDER BY id`).map(r => r.row + r.geom)
const recorded = async () => (await sql`SELECT cell FROM bridge_deck_cells ORDER BY 1`).map(r => r.cell)
const queue = async () => sql`SELECT attempts, ST_AsText(box) AS box FROM detail_dirty ORDER BY id`
const enqueue = (lng: number) => sql`INSERT INTO detail_dirty (layer, box) VALUES ('bridge_decks', ST_MakeEnvelope(${lng - 0.003}, ${Y - 0.001}, ${lng + 0.003}, ${Y + 0.001}, 4326))`
const heightsOf = async (way: number) => (await sql`SELECT heights FROM bridge_decks WHERE ${String(way)} = ANY(ways::text[])`)[0]?.heights as number[]
const use = (path?: string) => { if (path) process.env.BRIDGE_DECKS_LIDAR = path; else delete process.env.BRIDGE_DECKS_LIDAR }

/** A file that has the decks of these ways higher at the middle than they stand. */
let written = 0
async function measured(of: number[], rise = 2): Promise<string> {
  const rows = await sql`SELECT id, kind, layer, to_json(ways) AS ways, heights, ST_AsGeoJSON(geom, 7)::json->'coordinates' AS coords FROM bridge_decks WHERE ways::text[] && ${of.map(String)}::text[] ORDER BY id`
  const path = join(root, `profiles-${written++}.jsonl`)
  writeFileSync(path, sealLidar(rows.map(r => JSON.stringify({
    id: r.id, ways: r.ways, kind: r.kind, layer: r.layer, datum: 'NAVD88', survey: 'test', year: 2020, seen: r.coords.length,
    line: r.coords.map(([lng, lat]: number[], i: number) => [lng, lat, Math.round((r.heights[i] + rise * Math.sin((Math.PI * i) / (r.coords.length - 1))) * 100) / 100]),
  })).join('\n')))
  return path
}

/** A night's OSM changes: the middle bridge gets a lane more and the west one is no bridge now; and decks elsewhere are built for the first time. */
async function night() {
  await sql`UPDATE geo_places SET tags = tags || '{"lanes":"4"}' WHERE osm_id = 21`
  await sql`UPDATE geo_places SET tags = tags - 'bridge' - 'layer' WHERE osm_id = 11`
  await enqueue(MIDDLE)
  await enqueue(WEST)
  expect(await updateDecks(sql, flat(), 100)).toBe(0)
  await buildArea(sql, flat(), [box(EAST)], UPDATE_CELL / 1e7)
}

run('a rollout of measured heights', () => {
  beforeAll(async () => {
    root = mkdtempSync(join(tmpdir(), 'bridge-rollout-test-'))
    sql = postgres(DATABASE_URL!, { max: 3, onnotice: () => {}, max_lifetime: null, connection: { search_path: `${SCHEMA}, public` } })
    const [{ shared }] = await sql`SELECT to_regclass('public.bridge_decks') IS NOT NULL AS shared`
    if (shared) throw new Error('public has bridge tables of its own: point DATABASE_URL at an empty scratch database')
  })
  beforeEach(async () => {
    use()
    process.env.BRIDGE_MESH_DIR = mkdtempSync(join(root, 'mesh-'))
    const ddl = file('create-detail-views.sql')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, categories text[], tags jsonb,
        geom geometry(Geometry, 4326), geom_type text, admin_level int);
      ${ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS road_surfaces'), ddl.indexOf('CREATE OR REPLACE VIEW bridge_deck_tiles'))}`)
    for (const w of ways) await add(w)
    await buildArea(sql, flat(), area, UPDATE_CELL / 1e7)
    await sql.unsafe(file('detail-queue-table.sql'))
  }, 60_000)
  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
    if (root) rmSync(root, { recursive: true, force: true })
    for (const [name, value] of [['BRIDGE_MESH_DIR', saved.mesh], ['BRIDGE_DECKS_LIDAR', saved.lidar]] as const)
      if (value === undefined) delete process.env[name]
      else process.env[name] = value
  })

  test('is undone to the byte where nothing was updated since, with files a cleanup took', async () => {
    const [before, cellsBefore, old] = [await snapshot(), await recorded(), await heightsOf(21)]
    use(await measured([11, 21]))
    expect(await apply(sql, flat(), { name: 'r', boxes: area, dryRun: true })).toMatchObject({ before: 2, decks: 2, changed: 2 })
    expect(await snapshot()).toEqual(before)
    use(await measured([21]))
    expect(await apply(sql, flat(), { name: 'r', boxes: area, dryRun: true })).toMatchObject({ changed: 1 })
    use(await measured([11, 21]))
    await apply(sql, flat(), { name: 'r', boxes: area })
    const now = await heightsOf(21)
    expect(now[now.length >> 1] - old[old.length >> 1]).toBeCloseTo(2, 1)
    // A cleanup drops every mesh file no stored deck names.
    const files = (await sql`SELECT mesh FROM bridge_deck_rollout_before`).map(r => join(process.env.BRIDGE_MESH_DIR!, `${r.mesh}.gz`))
    expect(files.length).toBe(2)
    for (const f of files) rmSync(f)
    use()
    expect(await rollback(sql, { name: 'r' })).toEqual({ decks: 2, queued: [] })
    expect(await snapshot()).toEqual(before)
    expect(await recorded()).toEqual(cellsBefore)
    expect(files.every(f => existsSync(f))).toBe(true)
    expect(await queue()).toHaveLength(0)
  }, 60_000)

  test('is undone to what the map would be without it, though an update ran in between', async () => {
    await night()
    const without = [await snapshot(), await recorded()]
    // The same night on the same map, after a rollout.
    await sql`DELETE FROM bridge_decks`
    await sql`DELETE FROM bridge_deck_cells`
    await sql`UPDATE geo_places SET tags = tags - 'lanes' WHERE osm_id = 21`
    await sql`UPDATE geo_places SET tags = ${sql.json(bridge)} WHERE osm_id = 11`
    await buildArea(sql, flat(), area, UPDATE_CELL / 1e7)
    use(await measured([11, 21]))
    await apply(sql, flat(), { name: 'r', boxes: area })
    await night()
    expect(await heightsOf(11)).toBeUndefined()
    expect(await queue()).toHaveLength(0)
    use()
    const { queued } = await rollback(sql, { name: 'r' })
    expect(queued.sort()).toEqual([at(WEST), at(MIDDLE)].sort())
    expect(await updateDecks(sql, flat(), 100)).toBe(0)
    expect([await snapshot(), await recorded()]).toEqual(without)
    expect(await queue()).toHaveLength(0)
  }, 60_000)

  test('refuses to grow, before it changes anything', async () => {
    const lidar = await measured([11, 21])
    const refused = async (why: RegExp) => {
      const before = await snapshot()
      use(lidar)
      await expect(apply(sql, flat(), { name: 'r', boxes: [box(WEST)] })).rejects.toThrow(why)
      await sql`SELECT 1`
      expect(await snapshot()).toEqual(before)
      expect(await sql`SELECT * FROM bridge_deck_rollouts`).toHaveLength(0)
      use()
    }
    const move = (way: number, lng: number) => sql`UPDATE bridge_decks SET anchor_x = ${toUnits(lng)}, anchor = ST_SetSRID(ST_MakePoint(${lng}, ${Y}), 4326) WHERE ${String(way)} = ANY(ways::text[])`
    // Its own deck was last written by the cell beside it.
    await move(11, MIDDLE)
    await refused(/held by a deck outside/)
    // A deck it holds belongs to the cell beside it.
    await move(11, WEST)
    await move(21, WEST)
    await refused(/now lies outside/)
    // Nobody built decks east of here.
    use(lidar)
    await expect(apply(sql, flat(), { name: 'r', boxes: [box(EAST)] })).rejects.toThrow(/never built/)
  }, 60_000)

  test('a file that cannot be read leaves the queue and its tries alone', async () => {
    await enqueue(MIDDLE)
    const [before, waiting] = [await snapshot(), await queue()]
    const whole = readFileSync(await measured([11, 21]), 'utf8')
    const broken = { missing: null, 'cut-off': whole.slice(0, -100), short: whole.split('\n').slice(0, 2).join('\n'), malformed: '{"decks":1,"sha256":""}\n{' }
    for (const [name, text] of Object.entries(broken)) {
      const path = join(root, `${name}.jsonl`)
      if (text !== null) writeFileSync(path, text)
      use(path)
      for (let night = 0; night < 4; night++) expect(await updateDecks(sql, flat(), 100)).toBe(1)
      expect(await queue()).toEqual(waiting)
      expect(await snapshot()).toEqual(before)
    }
    use()
    expect(await updateDecks(sql, flat(), 100)).toBe(0)
    expect(await queue()).toHaveLength(0)
  }, 60_000)

  test('an update leaves out a reading that would turn over a crossing with a deck of another cell', async () => {
    // Over the middle bridge, with its own middle in the cell north of it.
    await add([41, line([MIDDLE + 0.0001, Y - 0.004], [MIDDLE + 0.0001, Y + 0.05]), { ...bridge, layer: '2' }])
    const north = cells.box(cells.at([toUnits(MIDDLE), toUnits(Y + 0.025)]))
    await buildArea(sql, flat(), [...area, north], UPDATE_CELL / 1e7)
    // Room enough under the crossing as it is built, not as it is stored below.
    const lidar = await measured([21], 0.6)
    const old = await heightsOf(21)
    const run = async (over: number) => {
      await sql`UPDATE bridge_decks SET heights = ARRAY(SELECT ${Math.max(...old) + over}::real FROM unnest(heights)) WHERE '41' = ANY(ways::text[])`
      await enqueue(MIDDLE)
      use(lidar)
      expect(await updateDecks(sql, flat(), 100)).toBe(0)
      use()
      const now = await heightsOf(21)
      return now[now.length >> 1] - old[old.length >> 1]
    }
    // Only the middle cell is built again: the queue's box touches no other.
    await sql`DELETE FROM bridge_deck_cells WHERE cell = ${north.join(',')}`
    expect(await run(5.4)).toBeCloseTo(0, 1)
    expect(await run(12)).toBeCloseTo(0.6, 1)
  }, 60_000)

  test('builds and updates keep to the heights a rollout stands on, until it is finished with', async () => {
    const lidar = await measured([11, 21])
    use(lidar)
    await apply(sql, flat(), { name: 'r', boxes: area })
    expect(await lidarMismatch(sql)).toBeNull()
    await enqueue(MIDDLE)
    use()
    expect(await updateDecks(sql, flat(), 100)).toBe(1)
    expect((await queue())[0].attempts).toBe(0)
    use(await measured([11]))
    expect(await lidarMismatch(sql)).toMatch(/other heights/)
    await expect(apply(sql, flat(), { name: 's', boxes: area })).rejects.toThrow(/not finished/)
    await expect(finish(sql, { name: 'r' })).rejects.toThrow(/less than 8 days/)
    await rollback(sql, { name: 'r' })
    use(lidar)
    expect(await lidarMismatch(sql)).toMatch(/rolled back/)
    use()
    expect(await lidarMismatch(sql)).toBeNull()
    await expect(rollback(sql, { name: 'r' })).rejects.toThrow(/nothing to put back/)
    await sql`UPDATE bridge_deck_rollouts SET changed_at = now() - interval '9 days'`
    await finish(sql, { name: 'r' })
    expect(await sql`SELECT * FROM bridge_deck_rollout_before`).toHaveLength(0)
    expect(existsSync(join(process.env.BRIDGE_MESH_DIR!, 'rollouts', 'r'))).toBe(false)
  }, 60_000)
})
