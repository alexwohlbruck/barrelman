#!/usr/bin/env bun
/**
 * Apply portolan's OSM stop names to the GTFS zips already on disk.
 *
 * The GTFS importer applies them to every feed it downloads (see
 * src/lib/portolan/stop-names.ts), but only a feed that changed upstream gets
 * downloaded. This catches up the rest without a full re-import: for each
 * feed in gtfs_feeds it rewrites stops.txt inside data/gtfs/<feed>.zip (every
 * other entry, computed transfers.txt included, stays as it is), updates
 * those stops' rows in gtfs_stops, and marks the feed motis_pending so the
 * next `gtfs-watch` (or `scripts/rebuild-motis.sh`) publishes the names.
 *
 * Usage:
 *   bun run import/apply-portolan-stop-names.ts [--feed-ids=886,10] [--dry-run]
 *
 * Env: GTFS_DATA_DIR (default ./data/gtfs), PORTOLAN_WORKSPACE.
 */

import { parseArgs } from 'util'
import { existsSync, renameSync, rmSync, writeFileSync } from 'fs'
import { join } from 'path'
import { sql } from 'drizzle-orm'
import { db, ensureGtfsSchema } from '../src/db'
import { gtfsFeeds } from '../src/schema/gtfs'
import { applyPortolanStopNames, resolvePortolanWorkspace } from '../src/lib/portolan/stop-names'

const { values: args } = parseArgs({
  args: Bun.argv.slice(2),
  options: {
    'feed-ids': { type: 'string' },
    'dry-run': { type: 'boolean', default: false },
  },
})

const gtfsDir = process.env.GTFS_DATA_DIR || './data/gtfs'
const workspace = resolvePortolanWorkspace()
const only = args['feed-ids'] ? new Set(args['feed-ids'].split(',').map(s => s.trim()).filter(Boolean)) : null
const dryRun = args['dry-run']!

async function main() {
  console.log(`Portolan workspace: ${workspace}`)
  console.log(`GTFS dir:           ${gtfsDir}${dryRun ? '\nDRY RUN — nothing is written' : ''}`)
  if (!existsSync(join(workspace, 'portolan.json'))) {
    console.error(`✗ ${join(workspace, 'portolan.json')} not found`)
    process.exit(1)
  }
  await ensureGtfsSchema()

  const rows = (await db.select().from(gtfsFeeds)).filter(r => !only || only.has(r.feedId) || (r.onestopId && only.has(r.onestopId)))
  let feeds = 0
  let renamed = 0
  let moved = 0
  const failed: string[] = []

  for (const row of rows) {
    const zipPath = join(gtfsDir, `${row.feedId}.zip`)
    if (!row.onestopId || !existsSync(zipPath)) continue
    try {
      const before = await Bun.file(zipPath).arrayBuffer()
      const result = await applyPortolanStopNames(before, row.onestopId, workspace)
      if (!result.changes.length) continue
      console.log(`${row.feedId} (${row.name || row.onestopId}): ${result.renamed} renamed, ${result.moved} moved`)
      for (const c of result.changes.slice(0, 5)) console.log(`    ${c.stopId} → ${c.name}`)
      if (result.changes.length > 5) console.log(`    … ${result.changes.length - 5} more`)
      feeds++
      renamed += result.renamed
      moved += result.moved
      if (dryRun) continue

      const staged = `${zipPath}.part-${process.pid}`
      writeFileSync(staged, Buffer.from(result.buffer))
      try {
        await db.transaction(async tx => {
          for (const c of result.changes) {
            await tx.execute(sql`
              UPDATE gtfs_stops
                 SET stop_name = ${c.name},
                     stop_lat = ${c.lat},
                     stop_lon = ${c.lon},
                     geom = ST_SetSRID(ST_MakePoint(${c.lon}, ${c.lat}), 4326)
               WHERE feed_id = ${row.feedId} AND stop_id = ${c.stopId}
            `)
          }
          // imported_at moves so a MOTIS rebuild already running doesn't clear this.
          await tx.execute(sql`UPDATE gtfs_feeds SET motis_pending = TRUE, imported_at = NOW() WHERE feed_id = ${row.feedId}`)
        })
        renameSync(staged, zipPath)
      } catch (err) {
        rmSync(staged, { force: true })
        throw err
      }
    } catch (err) {
      failed.push(row.feedId)
      console.error(`✗ ${row.feedId}: ${err instanceof Error ? err.message : err}`)
    }
  }

  console.log(`\n${dryRun ? 'Would update' : 'Updated'} ${feeds} feeds: ${renamed} stops renamed, ${moved} moved.`)
  if (feeds && !dryRun) console.log('MOTIS publishes them on its next rebuild (gtfs-watch, or scripts/rebuild-motis.sh).')
  process.exit(failed.length ? 1 : 0)
}

main().catch(err => {
  console.error('Fatal error:', err)
  process.exit(1)
})
