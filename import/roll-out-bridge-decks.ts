/**
 * Roll measured bridge heights out over an area whose decks are built, and back.
 *
 *   bun run import/roll-out-bridge-decks.ts apply --name ny --bbox w,s,e,n --lidar /data/decks-ny.jsonl [--dry-run]
 *   bun run import/roll-out-bridge-decks.ts rollback --name ny
 *   bun run import/roll-out-bridge-decks.ts finish --name ny
 *   bun run import/roll-out-bridge-decks.ts status
 *
 * `apply` builds every cell of the area first and writes nothing to the decks
 * meanwhile, then swaps them all in at once, so no road steps where a new cell
 * meets an old one. It refuses, with nothing changed, where the area would
 * have to grow: a deck of it now lies in a cell outside, or one outside holds
 * an id it needs. It refuses too where a deck would change places with a way
 * it passes. The rows it replaces are kept, and the mesh files of both
 * generations are held by a second name, so a cleanup cannot lose them.
 *
 * `rollback` puts exactly those rows back. Cells an OSM update has rebuilt in
 * between are queued again, as what it knew is not in the rows put back: the
 * next Update Bridge Decks brings them up to date, with the old heights.
 *
 * `finish` drops the kept rows once maps that hold tiles of either generation
 * have let go of them. Mesh files stay where they are.
 *
 * BRIDGE_DECKS_LIDAR must name the same file for builds and updates after
 * `apply`, and no longer after `rollback`; they write nothing until it does.
 */
import { existsSync, linkSync, mkdirSync, readFileSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import postgres from 'postgres'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import { cellsCovering, parseBbox } from '../src/lib/bridge-decks/areas'
import { Dem, DEM_TILES, demConfigured } from '../src/lib/bridge-decks/dem'
import { contains, toDegrees, type UnitBox, type UnitPoint } from '../src/lib/bridge-decks/grid'
import { mercator } from '../src/lib/bridge-decks/profile'
import { cells as updateCells, missingMessage, UPDATE_CELL } from '../src/lib/bridge-decks/queue'
import { bridgeMeshDirectory } from '../src/lib/bridge-mesh/files'
import { turns, type Shape, type Turn } from '../src/lib/structure-audit/order'
import { lidarFile, LOCK, missingTables, prepareBoxes, writeBoxes, type Prepared } from './bridge-deck-cells'

type Sql = postgres.Sql

/** Days a tile may still be shown from a client's cache, and one to spare. */
export const HOLD_DAYS = 8
/** Degrees around the area within which a deck's mesh and approaches are built with the heights of decks in it. */
const NEAR = 0.01

const TABLES = `
  CREATE TABLE IF NOT EXISTS bridge_deck_rollouts (
    name text PRIMARY KEY, state text NOT NULL, sha256 text NOT NULL, boxes jsonb NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(), changed_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz);
  CREATE TABLE IF NOT EXISTS bridge_deck_rollout_before (rollout text NOT NULL, LIKE bridge_decks);
  CREATE TABLE IF NOT EXISTS bridge_deck_rollout_after (rollout text NOT NULL, id text NOT NULL, anchor_x int NOT NULL, anchor_y int NOT NULL, updated_at timestamptz NOT NULL, mesh text)`

const inBoxes = (sql: Sql, boxes: UnitBox[]) => sql`EXISTS (
  SELECT 1 FROM jsonb_array_elements(${sql.json(boxes)}::jsonb) b
  WHERE anchor_x >= (b->>0)::int AND anchor_y >= (b->>1)::int AND anchor_x < (b->>2)::int AND anchor_y < (b->>3)::int)`

const heldIn = (name: string) => join(bridgeMeshDirectory(), 'rollouts', name)
const meshPath = (file: string) => join(bridgeMeshDirectory(), `${file}.gz`)

/** A second name for each mesh file, on the same disk and at no cost, so that a cleanup of the first loses nothing. */
function hold(name: string, files: Iterable<string>) {
  mkdirSync(heldIn(name), { recursive: true })
  for (const file of files) {
    const held = join(heldIn(name), `${file}.gz`)
    if (existsSync(held)) continue
    if (!existsSync(meshPath(file))) throw new Error(`mesh ${file} of a deck stored now is missing from ${bridgeMeshDirectory()}: it could not be rolled back to`)
    linkSync(meshPath(file), held)
  }
}

/** Runs with the lock every deck writer takes, waiting for one that holds it. */
async function locked<T>(sql: Sql, run: () => Promise<T>): Promise<T> {
  const lock = await sql.reserve()
  try {
    await lock`SELECT pg_advisory_lock(${LOCK[0]}, ${LOCK[1]})`
    try {
      return await run()
    } finally {
      await lock`SELECT pg_advisory_unlock(${LOCK[0]}, ${LOCK[1]})`
    }
  } finally {
    lock.release()
  }
}

type Stored = { id: string; ways: string[]; kind: Shape['kind']; layer: number; edges: [number, number]; left_edges: number[] | null; right_edges: number[] | null; heights: number[]; mesh: string | null }

/** Why the area would have to grow, if it would: by decks of it that now lie outside, or that hold its ids there. */
async function growth(sql: Sql, ready: Prepared[], boxes: UnitBox[], stored: Stored[]): Promise<string[]> {
  const out: string[] = []
  const own = new Set(stored.map(r => r.id))
  const inside = (at: UnitPoint) => boxes.some(b => contains(b, at))
  const mine = ready.flatMap(r => r.mine)
  const written = new Set(mine.map(p => p.d.id))
  const seen = new Set<string>()
  for (const p of ready.flatMap(r => r.placed))
    if (own.has(p.d.id) && !written.has(p.d.id) && !inside(p.at) && !seen.has(p.d.id)) {
      seen.add(p.d.id)
      out.push(`${p.d.id} now lies outside, at ${p.at.map(toDegrees).join(',')}`)
    }
  const held = await sql`SELECT id, anchor_x AS x, anchor_y AS y FROM bridge_decks WHERE id = ANY(${[...written]}::text[]) AND NOT ${inBoxes(sql, boxes)} ORDER BY id`
  for (const h of held) out.push(`${h.id} is held by a deck outside, at ${toDegrees(h.x)},${toDegrees(h.y)}`)
  if (written.size < mine.length) out.push('two cells build decks of one id')
  return out
}

/** Decks that change places with another, or come too near it, against the stored heights of the same decks. */
function turnedOver(ready: Prepared[], stored: Stored[]): Turn[] {
  const before = new Map(stored.map(r => [r.id, r]))
  const same = ready.flatMap(r => r.mine).filter(({ d }) => {
    const old = before.get(d.id)
    return old && old.heights.length === d.heights.length && old.ways.join() === d.ways.join()
  // As wide as they were: a walkway that now lies level beside a roadway is widened up to it, and is not over it.
  }).map(({ d }): Shape & { heights: number[] } => {
    const { edges, left_edges: left, right_edges: right } = before.get(d.id)!
    return { id: d.id, kind: d.kind, layer: d.layer, points: d.points, heights: d.heights, edges, sides: left && right ? [left, right] : null }
  })
  return turns(same, same.map(d => before.get(d.id)!.heights), same.map(d => d.heights))
}

export async function apply(sql: Sql, dem: Dem, { name, boxes, dryRun = false }: { name: string; boxes: UnitBox[]; dryRun?: boolean }) {
  if (!/^[a-z0-9][a-z0-9_-]{0,40}$/.test(name)) throw new Error('--name is small letters, digits, - and _')
  const file = lidarFile()
  if (!file) throw new Error('--lidar names no file')
  return locked(sql, async () => {
    await sql.unsafe(TABLES)
    const [open] = await sql`SELECT name, state FROM bridge_deck_rollouts WHERE finished_at IS NULL OR name = ${name} ORDER BY changed_at DESC LIMIT 1`
    if (open) throw new Error(open.name === name ? `there was a rollout ${name} already: use another name` : `rollout ${open.name} is not finished`)
    const [{ built }] = await sql`
      SELECT coalesce(bool_and(ST_Covers(u.g, c.g)), false) AS built
      FROM (SELECT ST_MakeEnvelope((b->>0)::float8 / 1e7, (b->>1)::float8 / 1e7, (b->>2)::float8 / 1e7, (b->>3)::float8 / 1e7, 4326) AS g FROM jsonb_array_elements(${sql.json(boxes)}::jsonb) b) c,
           LATERAL (SELECT ST_Buffer(ST_Union(box), 1e-9) AS g FROM bridge_deck_cells WHERE box && c.g) u`
    if (!built) throw new Error('decks were never built in all of this area: run Build Bridge Decks there first')

    const started = Date.now()
    const ready: Prepared[] = []
    for (const [i, box] of boxes.entries()) {
      ready.push(await prepareBoxes(sql, dem, [box]))
      console.log(`[${i + 1}/${boxes.length}] cell ${box.slice(0, 2).map(toDegrees).join(',')}: ${ready[i].mine.length} decks built (${Math.round((Date.now() - started) / 1000)} s)`)
    }
    return sql.begin(async rawTx => {
      const tx = rawTx as unknown as Sql
      const stored = (await tx`SELECT id, ways::text[] AS ways, kind, layer, edges, left_edges, right_edges, heights, mesh FROM bridge_decks WHERE ${inBoxes(tx, boxes)}`) as unknown as Stored[]
      const grows = await growth(tx, ready, boxes, stored)
      if (grows.length) throw new Error(`the area would have to grow, nothing was changed: ${grows.slice(0, 20).join('; ')}`)
      const turned = turnedOver(ready, stored)
      if (turned.length) throw new Error(`decks would change places or come too near, nothing was changed: ${turned.slice(0, 20).map(t => `${t.deck} and ${t.other} ${t.was.toFixed(2)} to ${t.now.toFixed(2)} m`).join('; ')}`)
      const mine = ready.flatMap(r => r.mine)
      const old = new Map(stored.map(r => [r.id, r.heights.map(Math.fround).join()]))
      const changed = mine.filter(p => old.get(p.d.id) !== p.d.heights.map(Math.fround).join()).length
      const found = { decks: mine.length, before: stored.length, changed }
      if (dryRun) return found
      hold(name, new Set([...stored.flatMap(r => r.mesh ?? []), ...ready.flatMap(r => [...r.meshes.values()])]))
      await tx`INSERT INTO bridge_deck_rollout_before SELECT ${name}, d.* FROM bridge_decks d WHERE ${inBoxes(tx, boxes)}`
      await writeBoxes(tx, ready)
      await tx`INSERT INTO bridge_deck_rollout_after SELECT ${name}, id, anchor_x, anchor_y, updated_at, mesh FROM bridge_decks WHERE ${inBoxes(tx, boxes)}`
      await tx`INSERT INTO bridge_deck_rollouts (name, state, sha256, boxes) VALUES (${name}, 'applied', ${file.sha256}, ${tx.json(boxes)})`
      return found
    })
  }) as Promise<{ decks: number; before: number; changed: number }>
}

async function rolloutOf(sql: Sql, name: string) {
  const [{ known }] = await sql`SELECT to_regclass('bridge_deck_rollouts') IS NOT NULL AS known`
  const [row] = known ? await sql`SELECT *, applied_at::text AS applied, now() - changed_at < make_interval(days => ${HOLD_DAYS}) AS fresh FROM bridge_deck_rollouts WHERE name = ${name}` : []
  if (!row) throw new Error(`there is no rollout ${name}`)
  return row
}

export async function rollback(sql: Sql, { name }: { name: string }) {
  return locked(sql, async () => {
    const row = await rolloutOf(sql, name)
    if (row.state !== 'applied' || row.finished_at) throw new Error(`rollout ${name} is ${row.finished_at ? 'finished' : row.state}: nothing to put back`)
    const boxes = row.boxes as UnitBox[]
    const files = await sql`SELECT DISTINCT mesh FROM bridge_deck_rollout_before WHERE rollout = ${name} AND mesh IS NOT NULL`
    for (const { mesh } of files) if (!existsSync(meshPath(mesh))) linkSync(join(heldIn(name), `${mesh}.gz`), meshPath(mesh))
    await sql.unsafe(readFileSync(new URL('./detail-queue-table.sql', import.meta.url), 'utf8'))
    return sql.begin(async rawTx => {
      const tx = rawTx as unknown as Sql
      // What was built since: in the area, a row that is not as `apply` left it; around it, one written after.
      const since: Array<{ x: number; y: number }> = await tx`
        SELECT coalesce(d.anchor_x, a.anchor_x) AS x, coalesce(d.anchor_y, a.anchor_y) AS y
        FROM (SELECT * FROM bridge_decks WHERE ${inBoxes(tx, boxes)}) d
        FULL JOIN (SELECT * FROM bridge_deck_rollout_after WHERE rollout = ${name}) a
          ON a.id = d.id AND a.updated_at = d.updated_at AND a.anchor_x = d.anchor_x AND a.anchor_y = d.anchor_y
        WHERE d.id IS NULL OR a.id IS NULL
        UNION
        SELECT anchor_x, anchor_y FROM bridge_decks d
        WHERE updated_at > ${row.applied}::timestamptz AND NOT ${inBoxes(tx, boxes)}
          AND EXISTS (SELECT 1 FROM jsonb_array_elements(${tx.json(boxes)}::jsonb) b
            WHERE d.geom && ST_Expand(ST_MakeEnvelope((b->>0)::float8 / 1e7, (b->>1)::float8 / 1e7, (b->>2)::float8 / 1e7, (b->>3)::float8 / 1e7, 4326), ${NEAR}))`
      const columns = (await tx`
        SELECT a.attname AS name FROM pg_attribute a JOIN pg_attribute b ON b.attname = a.attname AND b.attnum > 0 AND NOT b.attisdropped
        WHERE a.attrelid = 'bridge_decks'::regclass AND b.attrelid = 'bridge_deck_rollout_before'::regclass AND a.attnum > 0 AND NOT a.attisdropped`).map(r => `"${r.name}"`).join()
      await tx`DELETE FROM bridge_decks WHERE ${inBoxes(tx, boxes)}`
      const back = await tx.unsafe(`INSERT INTO bridge_decks (${columns}) SELECT ${columns} FROM bridge_deck_rollout_before WHERE rollout = $1 ON CONFLICT (id) DO NOTHING RETURNING id`, [name])
      // A deck an update moved out of the area since stays there; the cell it left is built again with the rest.
      const left: Array<{ x: number; y: number }> = await tx`
        SELECT anchor_x AS x, anchor_y AS y FROM bridge_deck_rollout_before WHERE rollout = ${name} AND id <> ALL(${back.map(r => r.id)}::text[])`
      const again = [...new Set([...since, ...left].map(p => updateCells.at([p.x, p.y])))]
      for (const cell of again) {
        const [w, s, e, n] = updateCells.box(cell)
        // Within the cell by a hair, so that no neighbour is built for sharing its edge.
        await tx`INSERT INTO detail_dirty (layer, box) VALUES ('bridge_decks', ST_MakeEnvelope(${toDegrees(w + 10)}, ${toDegrees(s + 10)}, ${toDegrees(e - 10)}, ${toDegrees(n - 10)}, 4326))`
      }
      await tx`UPDATE bridge_deck_rollouts SET state = 'rolled back', changed_at = now() WHERE name = ${name}`
      return { decks: back.length, queued: again }
    })
  }) as Promise<{ decks: number; queued: string[] }>
}

export async function finish(sql: Sql, { name, early = false }: { name: string; early?: boolean }) {
  return locked(sql, async () => {
    const row = await rolloutOf(sql, name)
    if (row.fresh && !early) throw new Error(`rollout ${name} was ${row.state} less than ${HOLD_DAYS} days ago: maps may still show tiles from before`)
    await sql.begin(async rawTx => {
      const tx = rawTx as unknown as Sql
      await tx`DELETE FROM bridge_deck_rollout_before WHERE rollout = ${name}`
      await tx`DELETE FROM bridge_deck_rollout_after WHERE rollout = ${name}`
      await tx`UPDATE bridge_deck_rollouts SET finished_at = now() WHERE name = ${name}`
    })
    rmSync(heldIn(name), { recursive: true, force: true })
  })
}

async function main(sql: Sql, [command, ...args]: string[]) {
  const missing = await missingTables(sql)
  if (missing.length) throw new Error(missingMessage(missing))
  if (command === 'status') {
    const [{ known }] = await sql`SELECT to_regclass('bridge_deck_rollouts') IS NOT NULL AS known`
    const rows = known ? await sql`SELECT name, state, sha256, changed_at, finished_at FROM bridge_deck_rollouts ORDER BY changed_at` : []
    for (const r of rows) console.log(`${r.name}: ${r.state} ${r.changed_at.toISOString()}${r.finished_at ? ', finished' : ''}, heights ${r.sha256}`)
    if (!rows.length) console.log('No rollouts.')
    return
  }
  const name = argValue(args, 'name') ?? ''
  if (command === 'apply') {
    const lidar = argValue(args, 'lidar')
    if (lidar) process.env.BRIDGE_DECKS_LIDAR = lidar
    if (!demConfigured(DEM_TILES)) throw new Error(`BRIDGE_DECKS_DEM_TILES is "${DEM_TILES}": bridge decks need a terrain source`)
    const dem = new Dem()
    const boxes = cellsCovering([parseBbox(argValue(args, 'bbox') ?? '')], UPDATE_CELL / 1e7)
    await dem.load([mercator(toDegrees(boxes[0][0]), toDegrees(boxes[0][1]))])
    const dryRun = args.includes('--dry-run')
    const { decks, before, changed } = await apply(sql, dem, { name, boxes, dryRun })
    console.log(`${dryRun ? 'Would replace' : 'Replaced'} ${before} decks with ${decks}, ${changed} of them at other heights.`)
    if (!dryRun) console.log(`Now set BRIDGE_DECKS_LIDAR=${process.env.BRIDGE_DECKS_LIDAR} for every deck build and update.`)
  } else if (command === 'rollback') {
    const { decks, queued } = await rollback(sql, { name })
    console.log(`Put back ${decks} decks. ${queued.length ? `Queued ${queued.length} cell(s) that were updated since: run Update Bridge Decks.` : 'Nothing was updated since.'}`)
    console.log('Now unset BRIDGE_DECKS_LIDAR, or set it to the file used before.')
  } else if (command === 'finish') {
    await finish(sql, { name })
    console.log(`Rollout ${name} is finished: it can no longer be rolled back.`)
  } else throw new Error('say apply, rollback, finish or status')
}

if (import.meta.main) {
  // The lock's session lasts the run, so its connection must not reach its lifetime (see generate-bridge-decks.ts).
  const sql = postgres(dbUrl, { onnotice, max: 3, max_lifetime: null })
  try {
    await main(sql, process.argv.slice(2))
  } catch (err) {
    console.error(`ERROR: ${(err as Error).message}`)
    process.exitCode = 1
  }
  await sql.end({ timeout: 5 })
  process.exit(process.exitCode ?? 0)
}
