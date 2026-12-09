/**
 * Build Road Markings: road_surfaces, road_markings and road_glyphs, block by
 * block, several blocks at once.
 *
 *   bun run import/build-road-markings.ts                  everywhere there are roads
 *   bun run import/build-road-markings.ts --bbox w,s,e,n   one area
 *   bun run import/build-road-markings.ts --replan         drop an unfinished plan and start over
 *   bun run import/build-road-markings.ts --cells <file>   the cells listed, "x y" a line ("-" for stdin),
 *                                                          for scripts/update-road-markings.sh; with
 *                                                          --results <file> each is reported "ok x y" or "failed x y"
 *
 * The area is cut into blocks of about ROAD_MARKINGS_BLOCK_WAYS roads (4000),
 * squares of ROAD_MARKINGS_CELL-degree cells (0.02), and ROAD_MARKINGS_WORKERS
 * of them (4) are built at a time, each merged into the live tables as it
 * finishes, so tiles keep serving throughout. A run that is stopped carries on
 * from the blocks left when it is started again. A block that fails is
 * quartered until the cell that cannot be built is found; it is listed at the
 * end with its error and the run exits 1.
 */
import { readFileSync, writeFileSync } from 'fs'
import postgres from 'postgres'
import { envRaw } from '../src/config/env'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import { parseBbox } from '../src/lib/bridge-decks/areas'
import { cellRange, planBlocks } from '../src/lib/road-markings/blocks'
import {
  analyze, buildBlock, BUILD_LOCK, BUILDER_LOCK, builtCells, countCells, countIn, ensureBlockTable, installFunctions, liveTablesExist,
  resumePlan, storePlan, workPlan, type Outcome, type Plan,
} from './road-marking-blocks'

const log = (message: string) => console.log(`[${new Date().toISOString().slice(0, 19).replace('T', ' ')}] ${message}`)

function setting(name: string, fallback: number, whole = true): number {
  const raw = envRaw(name)?.trim() || String(fallback)
  const value = Number(raw)
  if (!(value > 0) || (whole && !Number.isInteger(value))) {
    throw new Error(`${name} must be a positive ${whole ? 'whole number' : 'number'}, got "${raw}"`)
  }
  return value
}

function readCells(source: string): [number, number][] {
  return readFileSync(source === '-' ? 0 : source, 'utf8').split('\n').filter(l => l.trim()).map(line => {
    const [x, y] = line.trim().split(/\s+/).map(Number)
    if (!Number.isInteger(x) || !Number.isInteger(y)) throw new Error(`--cells: expected "x y", got "${line}"`)
    return [x, y]
  })
}

async function main(args: string[]): Promise<number> {
  const workers = setting('ROAD_MARKINGS_WORKERS', 4)
  const maxWays = setting('ROAD_MARKINGS_BLOCK_WAYS', 4000)
  const cell = setting('ROAD_MARKINGS_CELL', 0.02, false)
  const cellsFrom = argValue(args, 'cells')
  const results = argValue(args, 'results')
  const bboxArg = argValue(args, 'bbox')
  const bbox = bboxArg ? parseBbox(bboxArg) : undefined
  const plan: Plan = cellsFrom ? 'update' : 'build'

  // One connection each for the workers, one for the lock, one for the queue and vacuum.
  // No lifetime: the lock's session lasts the run, and a recycled connection would drop it.
  const sql = postgres(dbUrl, { max: workers + 2, max_lifetime: null, connection: { statement_timeout: 0 }, onnotice })
  const lock = await sql.reserve()
  try {
    const [{ free }] = await lock`SELECT pg_try_advisory_lock(${BUILDER_LOCK[0]}, ${BUILDER_LOCK[1]}) AS free`
    // A full build run from generate-road-markings.sql holds the build lock alone, for days.
    const [{ open }] = free
      ? await lock`SELECT pg_try_advisory_lock_shared(${BUILD_LOCK[0]}, ${BUILD_LOCK[1]}) AND pg_advisory_unlock_shared(${BUILD_LOCK[0]}, ${BUILD_LOCK[1]}) AS open`
      : [{ open: false }]
    if (!open) {
      if (results) writeFileSync(results, 'busy\n')
      log('Road markings: another build is running.')
      return cellsFrom ? 0 : 1
    }
    await installFunctions(sql)
    await ensureBlockTable(sql)

    if (cellsFrom) {
      const cells = readCells(cellsFrom)
      await storePlan(sql, plan, planBlocks(await countIn(sql, cell, cells), maxWays, { dense: true }), workers)
    } else {
      const left = args.includes('--replan') ? 0 : await resumePlan(sql, plan)
      if (left) {
        log(`Road markings: carrying on with ${left} block(s) of the last plan. Pass --replan to start over.`)
      } else {
        log('Road markings: counting roads...')
        const counts = await countCells(sql, cell, bbox)
        const counted = new Set(counts.map(([x, y]) => `${x},${y}`))
        for (const [x, y] of await builtCells(sql, cell, bbox)) if (!counted.has(`${x},${y}`)) counts.push([x, y, 0])
        await storePlan(sql, plan, planBlocks(counts, maxWays, { within: bbox && cellRange(bbox, cell) }), workers)
      }
    }
    const [{ blocks, ways }] = await sql`
      SELECT count(*)::int AS blocks, COALESCE(sum(ways), 0)::int AS ways FROM road_marking_blocks WHERE plan = ${plan} AND status = 'queued'`
    log(`Road markings: ${blocks} block(s), about ${ways} roads, ${workers} at a time.`)
    // An empty cell, so the tables are created once and not by every worker at the same moment.
    if (blocks && !(await liveTablesExist(sql))) await buildBlock(sql, { x: 0, y: 0, cells: 1 }, cell)

    const started = Date.now()
    let done = 0
    let doneWays = 0
    await workPlan(sql, plan, {
      workers,
      cell,
      onBlock: ({ block, status, seconds, error }: Outcome) => {
        const where = `${block.x},${block.y} ×${block.cells}`
        if (status === 'done') {
          done++
          doneWays += block.ways
          // Too early, the guess swings by hours on one block.
          const left = doneWays > ways / 20 && ways > doneWays ? `, about ${Math.round(((Date.now() - started) / 60000) * (ways / doneWays - 1))} min left` : ''
          log(`  [${done}] block ${where}: ${block.ways} roads in ${seconds.toFixed(0)} s${left}`)
        } else if (status === 'retry') {
          log(`  block ${where} gave way to its neighbour, back in the queue`)
        } else {
          console.warn(`  block ${where} FAILED${status === 'split' ? ', quartering it' : ''}: ${error}`)
        }
      },
    })
    if (done) await analyze(sql)

    const failed = await sql<{ x: number; y: number; error: string }[]>`
      SELECT x, y, error FROM road_marking_blocks WHERE plan = ${plan} AND status = 'failed' ORDER BY x, y`
    if (results) {
      const built = await sql<{ x: number; y: number; cells: number }[]>`SELECT x, y, cells FROM road_marking_blocks WHERE plan = ${plan} AND status = 'done'`
      const lines = [
        ...built.flatMap(b => Array.from({ length: b.cells * b.cells }, (_, i) => `ok ${b.x + (i % b.cells)} ${b.y + Math.floor(i / b.cells)}`)),
        ...failed.map(f => `failed ${f.x} ${f.y}`),
      ]
      writeFileSync(results, lines.join('\n') + '\n')
    }
    log(`Road markings: built ${done} block(s) in ${Math.round((Date.now() - started) / 1000)} s.`)
    if (failed.length) {
      console.warn(`WARNING: road markings: ${failed.length} cell(s) could not be built and keep what they had:`)
      for (const f of failed) console.warn(`  cell ${f.x},${f.y}: ${f.error}`)
      return 1
    }
    return 0
  } finally {
    await lock`SELECT pg_advisory_unlock(${BUILDER_LOCK[0]}, ${BUILDER_LOCK[1]})`.catch(() => {})
    lock.release()
    await sql.end({ timeout: 5 })
  }
}

if (import.meta.main) {
  process.exit(await main(process.argv.slice(2)))
}
