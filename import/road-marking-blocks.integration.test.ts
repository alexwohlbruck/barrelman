/**
 * Builds road markings block by block over a small street grid that spans two
 * grid cells, in a throwaway schema.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/road-marking-blocks.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { planBlocks } from '../src/lib/road-markings/blocks'
import { buildBlock, builtCells, countCells, countIn, ensureBlockTable, installFunctions, resumePlan, storePlan, workPlan, type Outcome } from './road-marking-blocks'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'road_marking_blocks_test'
const CELL = 0.02
// The cells either side of -74.02, in the row holding 40.713.
const WEST = { x: -3702, y: 2035, cells: 1 }
const EAST = { x: -3701, y: 2035, cells: 1 }

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql

const snapshot = async () => (await sql`
  SELECT 'surface' AS layer, COALESCE(kind, '') AS kind, count(*)::int AS n, round(sum(ST_Area(geom::geography))::numeric, 1) AS size FROM road_surfaces GROUP BY 2
  UNION ALL
  SELECT 'marking', kind || ' ' || pattern, count(*)::int, round(sum(ST_Length(geom::geography) + ST_Area(geom::geography))::numeric, 1) FROM road_markings GROUP BY 2
  UNION ALL
  SELECT 'glyph', glyph, count(*)::int, 0 FROM road_glyphs GROUP BY 2
  ORDER BY 1, 2`).map(r => ({ ...r }))

const reset = () => sql`TRUNCATE road_surfaces, road_markings, road_glyphs`

run('road marking blocks', () => {
  beforeAll(async () => {
    const admin = postgres(DATABASE_URL!, { max: 1, onnotice: () => {} })
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA}`)
    await admin.end()
    sql = postgres(DATABASE_URL!, { max: 4, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`CREATE TABLE geo_places (id text, osm_id bigint, tags jsonb NOT NULL, geom geometry(Geometry, 4326) NOT NULL,
      geom_type text NOT NULL, osm_type char(1) NOT NULL DEFAULT 'W')`)
    const ways: [number, string][] = [[1, 'LINESTRING(-74.035 40.713, -74.02 40.713, -74.005 40.713)']]
    for (const [i, x] of [-74.032, -74.027, -74.0205, -74.0195, -74.013, -74.008].entries()) {
      ways.push([10 + i, `LINESTRING(${x} 40.710, ${x} 40.713, ${x} 40.716)`])
    }
    for (const [id, wkt] of ways) {
      await sql`INSERT INTO geo_places VALUES (${'W' + id}, ${id}, ${sql.json({ highway: 'secondary', lanes: '2' })}, ST_GeomFromText(${wkt}, 4326), 'line')`
    }
    await sql`CREATE INDEX ON geo_places USING gist (geom)`
    await installFunctions(sql)
    await ensureBlockTable(sql)
    // The live tables, from a cell with nothing in it.
    await buildBlock(sql, { x: 0, y: 0, cells: 1 }, CELL)
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('counts a road in every cell it runs through', async () => {
    const counts = await countCells(sql, CELL)
    expect(counts.sort((a, b) => a[0] - b[0])).toEqual([[WEST.x, WEST.y, 4], [EAST.x, EAST.y, 4]])
    // Roads are picked by the area; one reaching out of it still counts in the cell it runs into.
    const east = await countCells(sql, CELL, [-74.0199, 40.70, -74.0, 40.72])
    expect(east.sort((a, b) => a[0] - b[0])).toEqual([[WEST.x, WEST.y, 1], [EAST.x, EAST.y, 4]])
    expect(await countIn(sql, CELL, [[EAST.x, EAST.y], [0, 0]])).toEqual([[EAST.x, EAST.y, 4], [0, 0, 0]])
  })

  test('builds two neighbouring blocks at once into what building them in turn gives', async () => {
    await reset()
    await buildBlock(sql, WEST, CELL)
    await buildBlock(sql, EAST, CELL)
    const inTurn = await snapshot()
    expect(inTurn.find(r => r.kind === 'centre double')?.n).toBeGreaterThan(0)
    for (let round = 0; round < 3; round++) {
      await reset()
      await Promise.all([buildBlock(sql, WEST, CELL), buildBlock(sql, EAST, CELL)])
      expect(await snapshot()).toEqual(inTurn)
    }
    // Rebuilt over each other at once, as an update does: still the same, with nothing doubled at the edge.
    await Promise.all([buildBlock(sql, WEST, CELL), buildBlock(sql, EAST, CELL)])
    expect(await snapshot()).toEqual(inTurn)
  }, 120_000)

  test('lists the cells built before, so one whose roads are gone is cleared', async () => {
    await reset()
    await buildBlock(sql, EAST, CELL)
    expect(await builtCells(sql, CELL)).toEqual([[EAST.x, EAST.y]])
    await sql`INSERT INTO road_surfaces (bridge, kind, geom) VALUES (false, NULL, 'SRID=4326;MULTIPOLYGON EMPTY')`
    expect(await builtCells(sql, CELL)).toEqual([[EAST.x, EAST.y]])
    await sql.unsafe('ALTER TABLE geo_places RENAME TO geo_places_kept; CREATE TABLE geo_places (LIKE geo_places_kept)')
    try {
      await buildBlock(sql, EAST, CELL)
      expect(await builtCells(sql, CELL)).toEqual([])
    } finally {
      await sql.unsafe('DROP TABLE geo_places; ALTER TABLE geo_places_kept RENAME TO geo_places')
    }
  }, 60_000)

  test('builds a block while another holds the build lock shared, and waits for one holding it alone', async () => {
    const other = await sql.reserve()
    try {
      await other`SELECT pg_advisory_lock_shared(5393739, 0)`
      await buildBlock(sql, EAST, CELL)
      await other`SELECT pg_advisory_unlock_shared(5393739, 0)`
      await other`SELECT pg_advisory_lock(5393739, 0)`
      let built = false
      const waiting = buildBlock(sql, EAST, CELL).then(() => { built = true })
      await new Promise(resolve => setTimeout(resolve, 1500))
      expect(built).toBe(false)
      await other`SELECT pg_advisory_unlock(5393739, 0)`
      await waiting
    } finally {
      other.release()
    }
  }, 60_000)

  test('carries on with the blocks a stopped run left, the claimed one included', async () => {
    await reset()
    await storePlan(sql, 'build', planBlocks(await countCells(sql, CELL), 4), 2)
    await sql`UPDATE road_marking_blocks SET status = 'running' WHERE x = ${WEST.x}`
    expect(await resumePlan(sql, 'build')).toBe(2)
    const outcomes: Outcome[] = []
    await workPlan(sql, 'build', { workers: 2, cell: CELL, onBlock: o => outcomes.push(o) })
    expect(outcomes.map(o => o.status)).toEqual(['done', 'done'])
    expect(await resumePlan(sql, 'build')).toBe(0)
    const [{ n }] = await sql`SELECT count(*)::int AS n FROM road_markings`
    expect(n).toBeGreaterThan(0)
  }, 120_000)

  test('quarters a block that fails down to the one cell that cannot be built', async () => {
    const bad = `DO $$ BEGIN
      IF EXISTS (SELECT 1 FROM _rm_scope WHERE ST_Contains(box, ST_SetSRID(ST_MakePoint(0.05, 0.03), 4326))) THEN
        RAISE EXCEPTION 'bad junction';
      END IF;
    END $$;`
    await storePlan(sql, 'build', [{ x: 0, y: 0, cells: 4, ways: 16 }], 2)
    const outcomes: Outcome[] = []
    await workPlan(sql, 'build', { workers: 2, cell: CELL, generate: bad, onBlock: o => outcomes.push(o) })
    expect(outcomes.filter(o => o.status === 'split').map(o => o.block.cells).sort()).toEqual([2, 4])
    expect(outcomes.filter(o => o.status === 'failed').map(o => [o.block.x, o.block.y, o.error])).toEqual([[2, 1, 'bad junction']])
    const [{ built }] = await sql`SELECT sum(cells * cells)::int AS built FROM road_marking_blocks WHERE plan = 'build' AND status = 'done'`
    expect(built).toBe(15)
  })

  test('builds a block again when it lost a deadlock', async () => {
    const flaky = `DO $$ BEGIN
      IF (SELECT max(attempts) FROM road_marking_blocks WHERE plan = 'build' AND status = 'running') < 2 THEN
        RAISE EXCEPTION 'deadlock detected' USING ERRCODE = '40P01';
      END IF;
    END $$;`
    await storePlan(sql, 'build', [{ x: 0, y: 0, cells: 2, ways: 4 }], 1)
    const outcomes: Outcome[] = []
    await workPlan(sql, 'build', { workers: 1, cell: CELL, generate: flaky, onBlock: o => outcomes.push(o) })
    expect(outcomes.map(o => o.status)).toEqual(['retry', 'done'])
  })
})
