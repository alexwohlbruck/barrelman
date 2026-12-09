/**
 * Build sidewalk_street_names: the street each unnamed sidewalk runs beside,
 * along its length, so walking directions can say which street they follow.
 *
 *   bun run import/generate-sidewalk-street-names.ts                  the REGIONS areas
 *   bun run import/generate-sidewalk-street-names.ts --bbox w,s,e,n   one area
 *
 * Works through the cells of the area that hold a pedestrian way, each
 * rebuilt in place (see sidewalk-street-name-cells.ts), so a run can be
 * stopped and started again. GENERATOR_WORKERS cells are matched at once and
 * stored in the cells' order. Update Sidewalk Street Names keeps them in step
 * with OSM afterwards.
 */
import postgres from 'postgres'
import { resolveRegions } from '../src/config/regions'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import type { Bbox } from '../src/config/regions'
import { parseBbox, regionAreas } from '../src/lib/bridge-decks/areas'
import { generatorWorkers, pooled } from '../src/lib/ordered-pool'
import { cellsToBuild, LOCK, storeZones, tableMissing, zonesIn } from './sidewalk-street-name-cells'

const args = process.argv.slice(2)
const CELL = Number(argValue(args, 'cell') ?? 0.02)

type Sql = postgres.Sql

/** Rebuilds the cells of `areas` that hold a nameable way or a stored row, `workers` matched at once; the ways read and named. */
export async function buildAreas(sql: Sql, areas: Bbox[], workers: number, size = CELL): Promise<{ read: number; named: number; cells: number }> {
  const cells = await cellsToBuild(sql, areas, size)
  const started = Date.now()
  let [done, read, named] = [0, 0, 0]
  await pooled(cells, workers, cell => zonesIn(sql, cell), async (result, cell) => {
    await storeZones(sql, cell, result.named)
    done++
    read += result.read
    named += result.named.length
    if (result.read)
      console.log(`[${done}/${cells.length}] cell ${cell.slice(0, 2).map(v => v.toFixed(3)).join(',')}: ${result.named.length}/${result.read} ways named (${Math.round((Date.now() - started) / 1000)} s)`)
  })
  return { read, named, cells: cells.length }
}

async function main(sql: Sql, workers: number) {
  if (await tableMissing(sql)) throw new Error('sidewalk_street_names does not exist; start the API once, or run import/create-detail-views.sql.')
  const bbox = argValue(args, 'bbox')
  const areas = bbox ? [parseBbox(bbox)] : regionAreas(await resolveRegions())

  const lock = await sql.reserve()
  const [{ free }] = await lock`SELECT pg_try_advisory_lock(${LOCK[0]}, ${LOCK[1]}) AS free`
  if (!free) {
    console.log('Waiting for an Update Sidewalk Street Names run to finish...')
    await lock`SELECT pg_advisory_lock(${LOCK[0]}, ${LOCK[1]})`
  }
  const started = Date.now()
  const { read, named, cells } = await buildAreas(sql, areas, workers)
  console.log(`Sidewalk street names: ${named} of ${read} ways named in ${cells} cells, ${((Date.now() - started) / 1000).toFixed(1)} s.`)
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
