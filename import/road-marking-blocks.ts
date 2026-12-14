/**
 * Builds road markings block by block, several at once.
 *
 * generate-road-markings.sql scoped to a box keeps its work to its session and
 * merges into the live tables, so boxes build side by side. A plan is a set of
 * rows in road_marking_blocks; workers claim them one each, and a row stays
 * until its block is built, so a stopped run picks up where it left off. A
 * block that fails is quartered down to its cells: what cannot be built is one
 * cell, with its error, not the block around it.
 */
import { readFileSync } from 'fs'
import { join } from 'path'
import type postgres from 'postgres'
import { blockBox, quarters, stripes, type Block } from '../src/lib/road-markings/blocks'

type Sql = postgres.Sql

/** Held shared by each scoped build and alone by a full one (generate-road-markings.sql). */
export const BUILD_LOCK = [5393739, 0] as const
/** Held by the one block builder running. */
export const BUILDER_LOCK = [5393739, 2] as const

const TABLES = ['road_surfaces', 'road_markings', 'road_glyphs']
const RETRIES = 5
// Deadlock, serialization failure, lock timeout: the block is fine, its timing was not.
const RETRY_CODES = new Set(['40P01', '40001', '55P03'])

const read = (file: string) => readFileSync(join(import.meta.dir, file), 'utf8')

export type Plan = 'build' | 'update'
export type BlockRow = Block & { id: string; attempts: number }
export type Outcome = { block: BlockRow; status: 'done' | 'failed' | 'split' | 'retry'; seconds: number; error?: string }

export async function installFunctions(sql: Sql) {
  await sql.begin(tx => tx.unsafe(`SET LOCAL client_min_messages = warning; ${read('road-marking-functions.sql')}`))
}

export async function ensureBlockTable(sql: Sql) {
  await sql.unsafe(`
    SET client_min_messages = warning;
    CREATE TABLE IF NOT EXISTS road_marking_blocks (
      id bigserial PRIMARY KEY, plan text NOT NULL, x int NOT NULL, y int NOT NULL, cells int NOT NULL, ways int NOT NULL,
      stripe int NOT NULL DEFAULT 0, status text NOT NULL DEFAULT 'queued', attempts int NOT NULL DEFAULT 0,
      seconds real, error text);
    CREATE INDEX IF NOT EXISTS road_marking_blocks_queue_idx ON road_marking_blocks (plan, id) WHERE status = 'queued';
    RESET client_min_messages`)
}

/** Marked roads touching each grid cell, over everything or one `w,s,e,n` box. */
export async function countCells(sql: Sql, cell: number, bbox?: [number, number, number, number]): Promise<[number, number, number][]> {
  const area = bbox ? sql`AND p.geom && ST_MakeEnvelope(${bbox[0]}, ${bbox[1]}, ${bbox[2]}, ${bbox[3]}, 4326)` : sql``
  const rows = await sql<{ x: number; y: number; ways: number }[]>`
    SELECT g.i AS x, g.j AS y, count(*)::int AS ways
    FROM geo_places p CROSS JOIN LATERAL ST_SquareGrid(${cell}, p.geom) g
    WHERE p.geom_type = 'line' AND p.osm_type = 'W' AND p.tags ? 'highway' AND road_is_marked_way(p.tags)
      AND ST_Intersects(p.geom, g.geom) ${area}
    GROUP BY 1, 2`
  return rows.map(r => [r.x, r.y, r.ways])
}

/** Cells holding road surfaces from an earlier build: where the roads have since gone, a rebuild clears them. */
export async function builtCells(sql: Sql, cell: number, bbox?: [number, number, number, number]): Promise<[number, number][]> {
  if (!(await liveTablesExist(sql))) return []
  const area = bbox ? sql`AND geom && ST_MakeEnvelope(${bbox[0]}, ${bbox[1]}, ${bbox[2]}, ${bbox[3]}, 4326)` : sql``
  // An empty surface has no box, so it has no cell either.
  const rows = await sql<{ x: number; y: number }[]>`
    SELECT DISTINCT floor((ST_XMin(geom) + ST_XMax(geom)) / 2 / ${cell}::float8)::int AS x, floor((ST_YMin(geom) + ST_YMax(geom)) / 2 / ${cell}::float8)::int AS y
    FROM road_surfaces WHERE NOT ST_IsEmpty(geom) ${area}`
  return rows.map(r => [r.x, r.y])
}

/** Marked roads in each of the cells given. */
export async function countIn(sql: Sql, cell: number, cells: [number, number][]): Promise<[number, number, number][]> {
  if (!cells.length) return []
  const rows = await sql<{ x: number; y: number; ways: number }[]>`
    SELECT c.x, c.y, (
      SELECT count(*)::int FROM geo_places p
      WHERE p.geom && ST_MakeEnvelope(c.x * ${cell}::float8, c.y * ${cell}::float8, (c.x + 1) * ${cell}::float8, (c.y + 1) * ${cell}::float8, 4326)
        AND p.geom_type = 'line' AND p.osm_type = 'W' AND p.tags ? 'highway' AND road_is_marked_way(p.tags)) AS ways
    FROM unnest(${cells.map(c => c[0])}::int[], ${cells.map(c => c[1])}::int[]) c(x, y)`
  return rows.map(r => [r.x, r.y, r.ways])
}

/** Replaces a plan's rows with these blocks. */
export async function storePlan(sql: Sql, plan: Plan, blocks: Block[], workers: number) {
  const stripe = stripes(blocks, workers)
  await sql.begin(async tx => {
    await tx`DELETE FROM road_marking_blocks WHERE plan = ${plan}`
    for (let i = 0; i < blocks.length; i += 2000) {
      const rows = blocks.slice(i, i + 2000).map((b, j) => ({ plan, x: b.x, y: b.y, cells: b.cells, ways: b.ways, stripe: stripe[i + j] }))
      await tx`INSERT INTO road_marking_blocks ${tx(rows)}`
    }
  })
}

/** Blocks a stopped run left claimed go back in the queue; returns how many are left to build. */
export async function resumePlan(sql: Sql, plan: Plan): Promise<number> {
  await sql`UPDATE road_marking_blocks SET status = 'queued' WHERE plan = ${plan} AND status = 'running'`
  const [{ n }] = await sql`SELECT count(*)::int AS n FROM road_marking_blocks WHERE plan = ${plan} AND status = 'queued'`
  return n
}

/** One scoped build, in one transaction, so its lock and its scope go with it. */
export async function buildBlock(sql: Sql, block: Pick<Block, 'x' | 'y' | 'cells'>, cell: number, generate = read('generate-road-markings.sql')) {
  const [w, s, e, n] = blockBox(block, cell)
  await sql.begin(async tx => {
    await tx.unsafe(`SET LOCAL client_min_messages = warning;
      DROP TABLE IF EXISTS _rm_scope;
      CREATE TEMP TABLE _rm_scope (box geometry(Polygon, 4326) NOT NULL) ON COMMIT DROP`)
    await tx`INSERT INTO _rm_scope VALUES (ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326))`
    await tx.unsafe(generate)
  })
}

async function claim(sql: Sql, plan: Plan, worker: number): Promise<BlockRow | undefined> {
  const [row] = await sql<BlockRow[]>`
    UPDATE road_marking_blocks SET status = 'running', attempts = attempts + 1
    WHERE id = (
      SELECT id FROM road_marking_blocks WHERE plan = ${plan} AND status = 'queued'
      ORDER BY (stripe = ${worker}) DESC, id LIMIT 1 FOR UPDATE SKIP LOCKED)
    RETURNING id::text AS id, x, y, cells, ways, attempts`
  return row
}

async function settle(sql: Sql, plan: Plan, block: BlockRow, seconds: number, err?: any): Promise<Outcome> {
  if (!err) {
    await sql`UPDATE road_marking_blocks SET status = 'done', seconds = ${seconds}, error = NULL WHERE id = ${block.id}`
    return { block, status: 'done', seconds }
  }
  const error = String(err?.message ?? err)
  if (RETRY_CODES.has(err?.code) && block.attempts < RETRIES) {
    await sql`UPDATE road_marking_blocks SET status = 'queued', error = ${error} WHERE id = ${block.id}`
    return { block, status: 'retry', seconds, error }
  }
  const parts = quarters(block)
  if (!parts.length) {
    await sql`UPDATE road_marking_blocks SET status = 'failed', seconds = ${seconds}, error = ${error} WHERE id = ${block.id}`
    return { block, status: 'failed', seconds, error }
  }
  await sql.begin(async tx => {
    const [{ stripe }] = await tx`UPDATE road_marking_blocks SET status = 'split', seconds = ${seconds}, error = ${error} WHERE id = ${block.id} RETURNING stripe`
    await tx`INSERT INTO road_marking_blocks ${tx(parts.map(p => ({ plan, ...p, stripe })))}`
  })
  return { block, status: 'split', seconds, error }
}

export async function analyze(sql: Sql) {
  for (const table of TABLES) await sql.unsafe(`VACUUM (ANALYZE) ${table}`)
}

/**
 * Works a plan's queue off with `workers` builds at a time, each on its own
 * connection of `sql`. Blocks sharing an edge can deadlock merging the rows
 * that straddle it; one of them is told so and goes back in the queue.
 */
export async function workPlan(
  sql: Sql,
  plan: Plan,
  { workers, cell, analyzeEvery = 200, onBlock, generate }: {
    workers: number; cell: number; analyzeEvery?: number; onBlock?: (outcome: Outcome) => void; generate?: string
  },
) {
  const sqlText = generate ?? read('generate-road-markings.sql')
  let active = 0
  let built = 0
  let analyzing: Promise<void> | undefined
  const worker = async (n: number) => {
    for (;;) {
      const block = await claim(sql, plan, n)
      if (!block) {
        // Another worker's block may yet fail and queue its quarters.
        if (active === 0) return
        await new Promise(resolve => setTimeout(resolve, 500))
        continue
      }
      active++
      const started = performance.now()
      let outcome: Outcome
      try {
        await buildBlock(sql, block, cell, sqlText)
        outcome = await settle(sql, plan, block, (performance.now() - started) / 1000)
      } catch (err) {
        outcome = await settle(sql, plan, block, (performance.now() - started) / 1000, err)
      } finally {
        active--
      }
      onBlock?.(outcome)
      if (outcome.status === 'done' && ++built % analyzeEvery === 0 && !analyzing) {
        analyzing = analyze(sql).catch(err => console.warn(`WARNING: vacuum failed: ${err.message}`)).finally(() => { analyzing = undefined })
      }
    }
  }
  await Promise.all(Array.from({ length: workers }, (_, n) => worker(n)))
  await analyzing
}

/** Whether the live tables exist; the first block of a first build creates them, and has to do so alone. */
export async function liveTablesExist(sql: Sql): Promise<boolean> {
  const [{ ok }] = await sql`SELECT ${sql.unsafe(TABLES.map(t => `to_regclass('${t}') IS NOT NULL`).join(' AND '))} AS ok`
  return ok
}
