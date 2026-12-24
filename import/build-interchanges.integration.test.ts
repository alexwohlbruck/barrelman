/**
 * Builds an interchange in a throwaway schema: a street on a bridge over a
 * freeway whose cutting the terrain does not have.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/build-interchanges.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import decode from '@jsquash/webp/decode.js'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'
import { decodeTerrarium, type TileLoader } from '../src/lib/bridge-decks/dem'
import { toWorld } from '../src/lib/interchange-heights/grade'
import { readGroundRoads } from '../src/services/osm-roads.service'
import { fittedTile, fittedTiles } from '../src/services/terrain.service'
import { surveyedNear } from './bridge-deck-cells'
import { buildInterchange, dropInterchange, storeSurvey } from './build-interchanges'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'interchange_test'
const [LNG, LAT] = [-84.4, 33.7]
const [MX, MY] = [Math.cos((LAT * Math.PI) / 180) * 111_320, 111_132]
const at = (east: number, north: number): [number, number] => [LNG + east / MX, LAT + north / MY]
const GROUND = 100
const FREEWAY = 94
const ways: [number, Record<string, string>, ...[number, number][]][] = [
  [1, { highway: 'primary' }, [-600, 0], [-40, 0]],
  [2, { highway: 'primary', bridge: 'yes' }, [-40, 0], [40, 0]],
  [3, { highway: 'primary' }, [40, 0], [600, 0]],
  [4, { highway: 'motorway', lanes: '4' }, [3, -305], [3, 300]],
  [5, { highway: 'footway' }, [-100, 20], [100, 20]],
]
const surveyOf = (id: string, height: number) => ({ id, datum: 'NAVD88', roadways: [
  { kind: 'road', layer: 1, ways: [2], line: [[...at(-40, 0), GROUND], [...at(40, 0), GROUND]] },
  { kind: 'road', layer: 0, ways: [4], line: [[...at(3, -150), height], [...at(3, 150), height]] },
] })
const flat: TileLoader = async () => ({ size: 512, data: new Float32Array(512 * 512).fill(GROUND) })
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const near = [...at(-500, -500), ...at(500, 500)] as [number, number, number, number]
/** The ground a fitted tile has at a place, or null where no tile was fitted. */
const ground = async (east: number, north: number, z = 15) => {
  const [x, y] = toWorld(at(east, north)).map((v) => v * 2 ** z)
  const bytes = await fittedTile(z, Math.floor(x), Math.floor(y), sql)
  if (!bytes) return null
  const image = await decode(new Uint8Array(bytes).buffer)
  return decodeTerrarium(image.data, 512).data[Math.floor((y % 1) * 512) * 512 + Math.floor((x % 1) * 512)]
}

run('an interchange', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (osm_type char(1), osm_id bigint, geom_type text, tags jsonb, geom geometry(Geometry, 4326));
      ${ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS interchanges'), ddl.indexOf('-- Served in the `detail` bundle: the line as steps'))}`)
    for (const [id, tags, ...line] of ways)
      await sql`INSERT INTO geo_places VALUES ('W', ${id}, 'line', ${sql.json(tags)}, ${`SRID=4326;LINESTRING(${line.map((p) => at(...p).join(' ')).join(',')})`}::text::geometry)`
  })
  afterAll(async () => {
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql.end()
  })

  test('refuses a survey it cannot use', async () => {
    await expect(storeSurvey(sql, { ...surveyOf('a', FREEWAY), id: 'No Id' })).rejects.toThrow('needs an id')
    await expect(storeSurvey(sql, { ...surveyOf('a', FREEWAY), datum: 'chart' })).rejects.toThrow('datum')
  })

  test('its roads are where they were surveyed, and the ground lies under them', async () => {
    const built = await buildInterchange(sql, await storeSurvey(sql, surveyOf('a', FREEWAY)), flat)
    expect(built).toMatchObject({ roads: 4, bridges: 1, crossings: 1, settled: true })
    const roads = await readGroundRoads(near, sql)
    const freeway = roads.find((r) => r.ways[0] === 4)!
    expect(freeway).toMatchObject({ kind: 'road', onGround: true, layer: 0, what: 'motorway' })
    expect(Math.min(...freeway.heights)).toBeCloseTo(FREEWAY, 0)
    expect(roads.some((r) => r.ways[0] === 2 || r.ways[0] === 5)).toBe(false)
    expect((await surveyedNear(sql, near)).map((s) => s.ways)).toEqual([[2]])
    for (const zoom of [13, 14, 15]) expect(await ground(0, 0, zoom)).toBeLessThan(FREEWAY + 0.5)
    expect(await ground(-150, 150)).toBeCloseTo(GROUND, 1)
  })

  test('building it again changes nothing, and tiles unchanged keep their time', async () => {
    const before = await fittedTiles(sql)
    expect(Object.keys(before).length).toBeGreaterThan(3)
    await sql`UPDATE terrain_tiles SET updated_at = 'epoch'`
    await buildInterchange(sql, 'a', flat)
    expect(Object.values(await fittedTiles(sql)).every((t) => t === 0)).toBe(true)
  })

  test('two that share a tile are both in it, and one taken out leaves the other', async () => {
    await buildInterchange(sql, await storeSurvey(sql, surveyOf('b', FREEWAY - 4)), flat)
    expect(await ground(0, 0)).toBeLessThan(FREEWAY - 3.5)
    expect(await dropInterchange(sql, 'b', flat)).toBe(true)
    const left = (await ground(0, 0))!
    expect(left).toBeGreaterThan(FREEWAY - 2)
    expect(left).toBeLessThan(FREEWAY + 0.5)
    expect(await dropInterchange(sql, 'a', flat)).toBe(true)
    expect(await fittedTiles(sql)).toEqual({})
    expect(await readGroundRoads(near, sql)).toEqual([])
    expect(await dropInterchange(sql, 'a', flat)).toBe(false)
  })
})
