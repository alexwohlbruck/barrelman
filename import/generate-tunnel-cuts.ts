/**
 * Build tunnel_cuts: the cut down to every portal where a tunnel comes out of
 * the ground, solved from OSM and Mapterhorn terrain.
 *
 *   bun run import/generate-tunnel-cuts.ts                  the REGIONS areas
 *   bun run import/generate-tunnel-cuts.ts --bbox w,s,e,n   one area
 *   bun run import/generate-tunnel-cuts.ts --bores          only the ways through, from the cuts as stored
 *
 * The area's tunnels are read once, by their tag's index, and only the cells
 * a tunnel's portals can lie in are rebuilt, each in place (see
 * tunnel-cut-cells.ts), so a run can be stopped and started again.
 * GENERATOR_WORKERS cells are solved at once and stored in the cells' order.
 * Then the ways through between them are solved (tunnel-bores.ts).
 * Update Tunnel Cuts keeps them in step with OSM afterwards.
 */
import postgres from 'postgres'
import { resolveRegions } from '../src/config/regions'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import { parseBbox, regionAreas } from '../src/lib/bridge-decks/areas'
import { Dem, DEM_TILES, demConfigured } from '../src/lib/bridge-decks/dem'
import { degreeBox, grid, toDegrees, toUnits, type UnitBox } from '../src/lib/bridge-decks/grid'
import { unprojected } from '../src/lib/bridge-mesh/decks'
import { generatorWorkers, pooled } from '../src/lib/ordered-pool'
import type { Way } from '../src/lib/tunnel-cuts/build'
import { CUT_MAX } from '../src/lib/tunnel-cuts/tunnels'
import { cutsIn, LOCK, READ_PAST, storeCuts, tableMissing } from './tunnel-cut-cells'
import { tunnelsIn } from '../src/lib/tunnel-cuts/way-rows'
import { boresMissing, buildBores } from './tunnel-bores'

const args = process.argv.slice(2)
const CELL = Number(argValue(args, 'cell') ?? 0.25)

type Sql = postgres.Sql

/**
 * Rebuilds every `size`-degree cell of `area` a tunnel ends in or near, each
 * handed only the tunnels around it, as many solved at once as there are
 * `dems`: one each, since a Dem drops tiles as it loads and would drop those
 * another cell is still reading. Returns cuts stored and cells built.
 */
export async function buildArea(sql: Sql, dems: Dem[], area: [number, number, number, number], size = CELL): Promise<{ total: number; built: number }> {
  const g = grid(toUnits(size))
  const inArea = await tunnelsIn(sql, area)
  const found = inArea.filter(t => t.layer < 0)
  const cellsAround = (p: [number, number], metres: number) => {
    const [lng, lat] = unprojected(p)
    const [dx, dy] = [metres / (111320 * Math.cos((lat * Math.PI) / 180)), metres / 111320]
    return [-1, 0, 1].flatMap(i => [-1, 0, 1].map(j => g.at([toUnits(lng + i * dx), toUnits(lat + j * dy)])))
  }
  // A portal lies within a cut's length of its tunnel's end, so in the end's cell or, near its edge, the one beside.
  const wanted = new Set(found.flatMap(t => [t.points[0], t.points.at(-1)!].flatMap(p => cellsAround(p, 2 * CUT_MAX))))
  // A cell is rebuilt whole, so it needs every tunnel in it, not only those in the area asked for.
  const boxes = [...wanted].map(k => g.box(k))
  const reach = READ_PAST * 1.1 / 111320
  const around: [number, number, number, number] = [
    Math.min(...boxes.map(b => toDegrees(b[0]))) - reach * 2, Math.min(...boxes.map(b => toDegrees(b[1]))) - reach,
    Math.max(...boxes.map(b => toDegrees(b[2]))) + reach * 2, Math.max(...boxes.map(b => toDegrees(b[3]))) + reach,
  ]
  const within = around[0] >= area[0] && around[1] >= area[1] && around[2] <= area[2] && around[3] <= area[3]
  const tunnels = (within ? inArea : await tunnelsIn(sql, around)).filter(t => t.layer < 0)
  // Each cell is handed every tunnel within what it reads, so one running on into another is known to.
  const reading = new Map<string, Set<Way>>()
  for (const t of tunnels)
    for (const c of new Set(t.points.flatMap(p => cellsAround(p, READ_PAST * 1.1)))) if (wanted.has(c)) reading.set(c, (reading.get(c) ?? new Set()).add(t))
  const [w, s, e, n] = area.map(toUnits)
  const cells = [...wanted].map(k => [k, g.box(k)] as [string, UnitBox]).filter(([, b]) => b[0] < e && b[2] > w && b[1] < n && b[3] > s)
  const started = Date.now()
  let [done, total] = [0, 0]
  await pooled(cells, dems.length, ([key, box], worker) => cutsIn(sql, dems[worker], [box], [...(reading.get(key) ?? [])]), async (cuts, [, box]) => {
    await storeCuts(sql, [box], cuts)
    done++
    total += cuts.length
    if (cuts.length) console.log(`[${done}/${cells.length}] cell ${degreeBox(box).slice(0, 2).join(',')}: ${cuts.length} cuts (${Math.round((Date.now() - started) / 1000)} s)`)
  })
  return { total, built: cells.length }
}

async function main(sql: Sql, workers: number) {
  if (await tableMissing(sql)) throw new Error('tunnel_cuts does not exist; start the API once, or run import/create-detail-views.sql.')
  if (!demConfigured(DEM_TILES)) throw new Error(`BRIDGE_DECKS_DEM_TILES is "${DEM_TILES}": tunnel cuts need a terrain source`)
  const bbox = argValue(args, 'bbox')
  const areas = bbox ? [parseBbox(bbox)] : regionAreas(await resolveRegions())

  const lock = await sql.reserve()
  const [{ free }] = await lock`SELECT pg_try_advisory_lock(${LOCK[0]}, ${LOCK[1]}) AS free`
  if (!free) {
    console.log('Waiting for an Update Tunnel Cuts run to finish...')
    await lock`SELECT pg_advisory_lock(${LOCK[0]}, ${LOCK[1]})`
  }
  const dems = Array.from({ length: workers }, () => new Dem())
  let total = 0
  let built = 0
  for (const area of args.includes('--bores') ? [] : areas) {
    const result = await buildArea(sql, dems, area)
    total += result.total
    built += result.built
  }
  console.log(`Tunnel cuts: ${total} built in ${built} cells.`)
  if (await boresMissing(sql)) console.warn('WARNING: tunnel_bores does not exist yet, so no ways through were built; run import/create-detail-views.sql.')
  else console.log(`Tunnel bores: ${await buildBores(sql, dems[0], areas)} tunnels solved.`)
  await lock`SELECT pg_advisory_unlock(${LOCK[0]}, ${LOCK[1]})`
  lock.release()
  await sql.end({ timeout: 5 })
}

if (import.meta.main) {
  // A connection past its lifetime keeps `end()` waiting forever once a reserved one has been released: the lock's session lasts the run.
  const workers = generatorWorkers()
  await main(postgres(dbUrl, { onnotice, max: workers + 2, max_lifetime: null }), workers)
  process.exit(process.exitCode ?? 0)
}
