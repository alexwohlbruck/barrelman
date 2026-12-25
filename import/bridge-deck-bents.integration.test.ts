/**
 * Builds the deck of an elevated railway over a street in a throwaway schema,
 * on flat terrain, and reads its frames back as tiles serve them: across the
 * street, and in no building.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/bridge-deck-bents.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { mkdtempSync, readFileSync, rmSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { Dem } from '../src/lib/bridge-decks/dem'
import { grid, toUnits } from '../src/lib/bridge-decks/grid'
import { buildArea } from './generate-bridge-decks'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'bridge_deck_bents_test'
const CELL = grid(toUnits(0.02)).box('-4042,1761')
const at = (east: number, north: number) => `${-80.835 + east / 91000} ${35.23 + north / 110943}`
const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => at(...p)).join(', ')})`
const plan = (w: number, s: number, e: number, n: number) => `POLYGON((${[[w, s], [e, s], [e, n], [w, n], [w, s]].map(p => at(p[0], p[1])).join(', ')}))`

/** Over a street along it, with a street across at 200 m; a house at the kerb from 100 to 160 m, a roof on posts from 230 to 270 m and a building over the sidewalk from 275 to 315 m. The line comes down at both ends, where nothing holds it up. */
const places: [number, string, 'line' | 'area', Record<string, string>][] = [
  [1, line([0, 0], [400, 0]), 'line', { railway: 'subway', bridge: 'viaduct', layer: '1' }],
  [2, line([-50, 0.5], [200, -0.5], [450, 0.5]), 'line', { highway: 'secondary', lanes: '4' }],
  [3, line([200, -80], [200, 80]), 'line', { highway: 'secondary', lanes: '4' }],
  [4, plan(100, 7.8, 160, 30), 'area', { building: 'yes' }],
  [5, plan(230, 7.8, 270, 30), 'area', { building: 'roof' }],
  [6, plan(275, 7.8, 315, 30), 'area', { building: 'yes', min_height: '6 m' }],
]

const flat = () => new Dem(async () => ({ size: 4, data: new Float32Array(16).fill(200) }))
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
let meshDirectory: string
const savedMeshDirectory = process.env.BRIDGE_MESH_DIR

run('frames of an elevated railway', () => {
  beforeAll(async () => {
    meshDirectory = mkdtempSync(join(tmpdir(), 'bridge-bents-test-'))
    process.env.BRIDGE_MESH_DIR = meshDirectory
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')
    const view = ddl.indexOf('CREATE OR REPLACE VIEW bridge_deck_tiles')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, categories text[], tags jsonb,
        geom geometry(Geometry, 4326), geom_type text, admin_level int);
      ${ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS road_surfaces'), view)}
      ${ddl.slice(view, ddl.indexOf('FROM bridge_decks;', view))} FROM bridge_decks;`)
    for (const [id, wkt, type, tags] of places)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, categories, tags, geom, geom_type)
        VALUES (${'way/' + id}, 'W', ${id}, '{}', ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), ${type})`
    await buildArea(sql, flat(), [CELL], 0.02)
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
    if (meshDirectory) rmSync(meshDirectory, { recursive: true, force: true })
    if (savedMeshDirectory === undefined) delete process.env.BRIDGE_MESH_DIR
    else process.env.BRIDGE_MESH_DIR = savedMeshDirectory
  })

  test('are served in decimetres, off the streets and out of the house', async () => {
    const [deck, ...more] = await sql<{ kind: string; bents: string; piers: string }[]>`SELECT kind, bents, piers FROM bridge_deck_tiles`
    expect(more).toEqual([])
    const numbers = deck.bents.split(',').map(Number)
    expect(numbers.length % 3).toBe(0)
    const frames = Array.from({ length: numbers.length / 3 }, (_, i) => numbers.slice(i * 3, i * 3 + 3).map(v => v / 10))
    const between = (from: number, to: number) => frames.filter(([along]) => along > from && along < to).length
    expect(between(70, 99)).toBeGreaterThan(0)
    expect(between(101, 159)).toBe(0)
    expect(between(193, 207)).toBe(0)
    expect(between(231, 269)).toBeGreaterThan(1)
    expect(between(276, 314)).toBeGreaterThan(1)
    for (const [, left, right] of frames) expect(Math.min(left, right)).toBeGreaterThan(7.5)
  })
})
