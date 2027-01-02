/**
 * Builds the decks of a bridge whose roadways a landmark dataset surveyed, in
 * a throwaway schema: a suspension bridge of two carriageways and a raised
 * promenade over a river, each split into ways as OSM has them.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/bridge-deck-surveyed.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { writeFileSync, readFileSync, mkdtempSync, rmSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { Dem } from '../src/lib/bridge-decks/dem'
import { grid, toUnits } from '../src/lib/bridge-decks/grid'
import { sealLidar } from '../src/lib/bridge-decks/lidar'
import type { Surveyed } from '../src/lib/bridge-decks/surveyed'
import { landmarkDecksWaiting, noteModelled, queueModelled, storeRoadways } from '../src/services/landmark-import.service'
import { checkSurveyed } from './check-surveyed-decks'
import { buildArea } from './generate-bridge-decks'
import { updateDecks } from './update-bridge-decks'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'bridge_deck_surveyed_test'
const CELL = grid(toUnits(0.02)).box('-4042,1761')
const Y = 35.23
/** Degrees of latitude in a metre, and of longitude here. */
const M = 1 / 110943
const E = 1 / 91000
const WEST = -80.835
const GROUND = 5

const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => p.join(' ')).join(', ')})`
const x = (metres: number) => WEST + metres * E
/** 900 m from bank to bank: on the banks' ground at the ends, 20 m over it at midspan. */
const road = (m: number) => GROUND + 20 * (1 - ((m - 450) / 450) ** 2)
/** The promenade, 3 m over the roadways where it is on the bridge. */
const walk = (m: number) => road(m) + 3 * Math.min(1, m / 200, (900 - m) / 200)
const surveyed = (kind: Surveyed['kind'], layer: number, ways: number[], north: number, height: (m: number) => number): Surveyed =>
  ({ kind, layer, ways, line: Array.from({ length: 46 }, (_, i) => [x(i * 20), Y + north * M, height(i * 20)]) })
const street = { highway: 'primary', oneway: 'yes', lanes: '3' }
const bridge = { bridge: 'yes', layer: '2' }
const promenade = { highway: 'footway', name: 'Promenade', width: '4' }
const ways: [number, string, Record<string, string>][] = [
  [1, line([x(-200), Y], [x(0), Y]), street],
  [2, line([x(0), Y], [x(300), Y]), { ...street, ...bridge }],
  [3, line([x(300), Y], [x(700), Y]), { ...street, ...bridge }],
  // Mapped without its bridge tag, though the bridge carries on past it.
  [11, line([x(700), Y], [x(780), Y]), street],
  [12, line([x(780), Y], [x(900), Y]), { ...street, ...bridge }],
  [4, line([x(900), Y], [x(1100), Y]), street],
  [5, line([x(1100), Y + 18 * M], [x(900), Y + 18 * M]), street],
  // Renumbered since the survey, which knows it as 60.
  [6, line([x(900), Y + 18 * M], [x(0), Y + 18 * M]), { ...street, ...bridge }],
  [7, line([x(0), Y + 18 * M], [x(-200), Y + 18 * M]), street],
  [8, line([x(-100), Y + 9 * M], [x(0), Y + 9 * M]), { highway: 'footway' }],
  [9, line([x(0), Y + 9 * M], [x(500), Y + 9 * M]), { ...promenade, bridge: 'yes', layer: '3' }],
  // Another, on a named walkway: found as its gap and as a surveyed one, and still built once.
  [13, line([x(500), Y + 9 * M], [x(560), Y + 9 * M]), promenade],
  [14, line([x(560), Y + 9 * M], [x(900), Y + 9 * M]), { ...promenade, bridge: 'yes', layer: '3' }],
  [10, line([x(900), Y + 9 * M], [x(1000), Y + 9 * M]), { highway: 'footway' }],
]
const roadways = [surveyed('road', 2, [2, 3, 11, 12], 0, road), surveyed('road', 2, [60], 18, road), surveyed('path', 3, [9, 13, 14], 9, walk)]

const flat = () => new Dem(async () => ({ size: 4, data: new Float32Array(16).fill(GROUND) }))
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
let meshDirectory: string
const savedMeshDirectory = process.env.BRIDGE_MESH_DIR
const file = (name: string) => readFileSync(join(import.meta.dir, name), 'utf8')
type Row = { kind: string; ways: string[]; step: number; heights: number[]; length: number; lngs: number[] }
const decks = () => sql<Row[]>`
  SELECT kind, ways::text[] AS ways, heights, length, step,
         ARRAY(SELECT ST_X((p).geom) FROM ST_DumpPoints(geom) p ORDER BY (p).path)::float8[] AS lngs FROM bridge_decks ORDER BY id`
const store = (of: Surveyed[]) => sql.begin(tx => storeRoadways(tx as unknown as typeof sql, 'barrelman', new Map([['bridge', of]])))
/** The most the deck of a way is off a height, more than `past` metres from either bank. */
const off = async (way: number, height: (m: number) => number, past = 0) => {
  const deck = (await decks()).find(d => d.ways.includes(String(way)))!
  const at = deck.lngs.map((lng, i) => [(lng - WEST) / E, deck.heights[i]]).filter(([m]) => m >= past && m <= 900 - past)
  expect(at.length).toBeGreaterThan(100)
  return Math.max(...at.map(([m, h]) => Math.abs(h - height(m))))
}

run('decks of a surveyed bridge', () => {
  beforeAll(async () => {
    meshDirectory = mkdtempSync(join(tmpdir(), 'bridge-import-test-'))
    process.env.BRIDGE_MESH_DIR = meshDirectory
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const [{ shared }] = await sql`SELECT to_regclass('public.bridge_decks') IS NOT NULL OR to_regclass('public.landmarks') IS NOT NULL AS shared`
    if (shared) throw new Error('public has bridge tables of its own: point DATABASE_URL at an empty scratch database')
    const ddl = file('create-detail-views.sql')
    const tables = ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS road_surfaces'), ddl.indexOf('CREATE OR REPLACE VIEW bridge_deck_tiles'))
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, categories text[], tags jsonb,
        geom geometry(Geometry, 4326), geom_type text, admin_level int);
      ${tables}
      ${file('detail-queue-table.sql')}
`)
    // The landmark tables as the service creates them, but on this schema.
    const service = readFileSync(join(import.meta.dir, '../src/services/landmarks.service.ts'), 'utf8')
    const landmarks = service.slice(service.indexOf('CREATE TABLE IF NOT EXISTS landmark_models'), service.indexOf('return schemaReady'))
    for (const [, statement] of ('await sql`' + landmarks).matchAll(/await sql`([^`$]*)`/g)) await sql.unsafe(statement)
    await sql`INSERT INTO landmark_models (id, file, sha256, bytes, height_m, radius_m, license, author, origin) VALUES ('m', 'm', '', 0, 100, 600, '', '', 'barrelman')`
    await sql`INSERT INTO landmarks (id, name, model_id, geom, reach, origin)
      SELECT 'bridge', 'Bridge', 'm', p, ST_Expand(ST_Transform(p, 3857), 700), 'barrelman' FROM (SELECT ST_SetSRID(ST_MakePoint(${x(450)}, ${Y}), 4326) AS p) c`
    for (const [id, wkt, tags] of ways)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, categories, tags, geom, geom_type)
        VALUES (${'way/' + id}, 'W', ${id}, ${[`highway/${tags.highway}`]}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'line')`
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
    if (meshDirectory) rmSync(meshDirectory, { recursive: true, force: true })
    if (savedMeshDirectory === undefined) delete process.env.BRIDGE_MESH_DIR
    else process.env.BRIDGE_MESH_DIR = savedMeshDirectory
  })

  test('without a survey the decks are guessed, and far too low', async () => {
    await buildArea(sql, flat(), [CELL], 0.02)
    expect(await off(2, road)).toBeGreaterThan(8)
    expect((await decks()).some(d => d.ways.includes('11'))).toBe(false)
  }, 60_000)

  test('a lidar profile pins an undated deck until a later rebuild date is mapped', async () => {
    await buildArea(sql, flat(), [CELL], 0.02)
    const [before] = await sql`
      SELECT id, kind, layer, to_json(ways) AS ways, heights, ST_AsGeoJSON(geom, 7)::json->'coordinates' AS coords
      FROM bridge_decks WHERE 6 = ANY(ways)`
    // Less than a storey, as the roadway beside it has no reading and stays.
    const line = before.coords.map(([lng, lat]: number[], i: number) =>
      [lng, lat, Math.round((before.heights[i] + 2 * Math.sin(Math.PI * i / (before.coords.length - 1))) * 100) / 100])
    const path = join(meshDirectory, 'lidar.jsonl')
    writeFileSync(path, sealLidar(JSON.stringify({ id: before.id, ways: before.ways, kind: before.kind, layer: before.layer,
      datum: 'NAVD88', survey: 'test', year: 2020, seen: line.length, line })))
    const saved = process.env.BRIDGE_DECKS_LIDAR
    try {
      process.env.BRIDGE_DECKS_LIDAR = path
      await buildArea(sql, flat(), [CELL], 0.02)
      const heights = async () => (await decks()).find(d => d.ways.includes('6'))!.heights
      expect(await heights()).toEqual(line.map((p: number[]) => p[2]))
      await sql`UPDATE geo_places SET tags = tags || '{"reconstruction_date":"2022"}'::jsonb WHERE osm_id = 6`
      await buildArea(sql, flat(), [CELL], 0.02)
      expect(await heights()).toEqual(before.heights)
    } finally {
      if (saved === undefined) delete process.env.BRIDGE_DECKS_LIDAR
      else process.env.BRIDGE_DECKS_LIDAR = saved
      await sql`UPDATE geo_places SET tags = tags - 'reconstruction_date' WHERE osm_id = 6`
    }
  }, 60_000)

  test('a new survey queues the decks near it, once', async () => {
    expect(await store(roadways)).toBeGreaterThan(0)
    expect(await store(roadways)).toBe(0)
    const [{ covered }] = await sql`
      SELECT bool_and(EXISTS (SELECT 1 FROM detail_dirty q WHERE q.layer = 'bridge_decks' AND ST_Covers(q.box, r.geom))) AS covered FROM landmark_roadways r`
    expect(covered).toBe(true)
  })

  test('every deck stands at its surveyed height, a renumbered way and the promenade too', async () => {
    await buildArea(sql, flat(), [CELL], 0.02)
    expect(await off(2, road, 15)).toBeLessThan(0.05)
    expect(await off(6, road, 15)).toBeLessThan(0.05)
    expect(await off(9, walk, 15)).toBeLessThan(0.05)
  }, 60_000)

  test('a surveyed stretch without a bridge tag is part of the deck that carries on past it', async () => {
    const [deck] = (await decks()).filter(d => d.ways.includes('11'))
    expect([...deck.ways].sort()).toEqual(['11', '12', '2', '3'])
    const walks = (await decks()).filter(d => d.kind === 'path')
    expect(walks.map(d => [...d.ways].sort())).toEqual([['13', '14', '9']])
  })

  test('the check over the stored decks finds them on their survey, and one that is not', async () => {
    expect(await checkSurveyed(sql)).toMatchObject({ missing: [], off: [] })
    await sql`UPDATE bridge_decks SET heights = ARRAY(SELECT h - 1 FROM unnest(heights) h) WHERE 9 = ANY(ways)`
    const { off } = await checkSurveyed(sql)
    expect(off.length).toBeGreaterThan(30)
    expect(new Set(off.map(o => o.landmark))).toEqual(new Set(['bridge']))
    await sql`UPDATE bridge_decks SET heights = ARRAY(SELECT h + 1 FROM unnest(heights) h) WHERE 9 = ANY(ways)`
  })

  // The promenade itself leaves the ground at 10 %; easing onto the ground is a little steeper for a moment.
  test('its ends meet the ground without a step', async () => {
    for (const d of await decks()) {
      expect(Math.abs(d.heights[0] - GROUND)).toBeLessThan(0.05)
      expect(Math.abs(d.heights[d.heights.length - 1] - GROUND)).toBeLessThan(0.05)
      for (let i = 1; i < d.heights.length; i++) expect(Math.abs(d.heights[i] - d.heights[i - 1])).toBeLessThan(0.14 * d.step)
    }
  })

  test('a survey withdrawn queues its decks again', async () => {
    await sql`DELETE FROM detail_dirty`
    expect(await store([])).toBeGreaterThan(0)
    expect((await sql`SELECT 1 FROM landmark_roadways`).length).toBe(0)
  })

  test('decks still waiting when their survey changes count as queued now', async () => {
    await sql`UPDATE detail_dirty SET queued_at = now() - interval '40 days'`
    expect(await store(roadways)).toBe(0)
    expect((await sql`SELECT bool_and(queued_at > now() - interval '1 hour') AS fresh FROM detail_dirty`)[0].fresh).toBe(true)
  })

  test('a model added to a bridge, or taken off it, queues its decks without a survey', async () => {
    const [{ bridge: outline }] = await sql<{ bridge: string }[]>`SELECT bridge FROM bridge_decks WHERE 2 = ANY(ways)`
    const change = (replaces: string[]) => sql.begin(async raw => {
      const tx = raw as unknown as typeof sql
      await noteModelled(tx, 'barrelman')
      await tx`UPDATE landmarks SET replaces = ${replaces} WHERE id = 'bridge'`
      return queueModelled(tx, 'barrelman')
    })
    for (const replaces of [[outline], []]) {
      await sql`DELETE FROM detail_dirty`
      expect(await change(replaces)).toBe(1)
      const [{ covered }] = await sql`
        SELECT bool_and(ST_Covers(q.box, d.geom)) AS covered FROM detail_dirty q, bridge_decks d WHERE d.bridge = ${outline}`
      expect(covered).toBe(true)
      await sql`DELETE FROM detail_dirty`
      expect(await change(replaces)).toBe(0)
    }
  })

  test('a run for landmarks rebuilds only what they queued, in a queue made before it told them apart', async () => {
    await sql`DELETE FROM detail_dirty`
    await sql`ALTER TABLE detail_dirty DROP COLUMN landmark`
    await sql`INSERT INTO detail_dirty (layer, box) SELECT 'bridge_decks', box FROM bridge_deck_cells LIMIT 1`
    expect(await landmarkDecksWaiting(sql)).toBe(0)
    expect(await updateDecks(sql, flat(), 50, true)).toBe(0)
    expect((await sql`SELECT 1 FROM detail_dirty`).length).toBe(1)
    await store([])
    expect(await store(roadways)).toBeGreaterThanOrEqual(0)
    expect(await landmarkDecksWaiting(sql)).toBeGreaterThan(0)
    expect(await updateDecks(sql, flat(), 50, true)).toBe(0)
    expect(await landmarkDecksWaiting(sql)).toBe(0)
    expect((await sql`SELECT landmark FROM detail_dirty`).map(r => r.landmark)).toEqual([false])
    expect(await off(2, road, 15)).toBeLessThan(0.05)
  }, 60_000)
})
