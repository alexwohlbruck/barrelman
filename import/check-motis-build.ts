#!/usr/bin/env bun
/**
 * Decide whether a new MOTIS dataset may replace the one being served, for
 * scripts/rebuild-motis.sh. See src/lib/motis-build-check.ts.
 *
 * Usage:
 *   bun run import/check-motis-build.ts --serving /gtfs-data/data --built /gtfs-data/data.next
 *
 * --accept-loss lets a build through that would be refused, for an operator who
 * removed the feeds on purpose. Exits 0 when the swap may go ahead, 3 when it
 * may not. The verdict is written to --status for `/health`.
 */
import { existsSync, readFileSync, renameSync, writeFileSync } from 'fs'
import { join } from 'path'
import { parseArgs } from 'util'
import { BUILD_CHECK_PATH, checkBuild, feedServices, type BuildCheck, type FeedService } from '../src/lib/motis-build-check'

const REFUSED = 3
const NAMED = 40

const { values: args } = parseArgs({
  options: {
    serving: { type: 'string', default: '/gtfs-data/data' },
    built: { type: 'string', default: '/gtfs-data/data.next' },
    status: { type: 'string', default: BUILD_CHECK_PATH },
    'accept-loss': { type: 'boolean', default: false },
  },
})

const read = (dir: string) =>
  feedServices(readFileSync(join(dir, 'config.yml'), 'utf8'), readFileSync(join(dir, 'timetable_metrics.json'), 'utf8'))

/** What is being served, or nothing when there is no complete dataset to compare with. */
function serving(dir: string): FeedService[] {
  if (!existsSync(join(dir, 'tt.bin'))) return []
  try {
    return read(dir)
  } catch (err) {
    console.log(`  can't tell what the served dataset holds, so nothing to compare with: ${(err as Error).message}`)
    return []
  }
}

/** Names for the log. The check stands without them. */
async function withNames(lost: BuildCheck['lost']): Promise<BuildCheck['lost']> {
  if (!lost.length || !process.env.DATABASE_URL) return lost
  try {
    const { loadFeedIdentities } = await import('../src/services/gtfs.service')
    const feeds = await loadFeedIdentities()
    return lost.map((f) => ({ ...f, name: feeds.get(f.feedId)?.name ?? null }))
  } catch {
    return lost
  }
}

const check = checkBuild(serving(args.serving!), read(args.built!))
check.lost = await withNames(check.lost)
const refused = check.result === 'refused' && !args['accept-loss']
if (!refused) check.result = 'accepted'

const count = (n: number) => n.toLocaleString('en-US')
console.log(
  `  next days: ${count(check.serving.feeds)} feeds and ${count(check.serving.tripDays)} trip-days served now, ` +
    `${count(check.built.feeds)} and ${count(check.built.tripDays)} in the new dataset`,
)
if (check.lost.length) {
  console.log(`  ${refused ? '' : 'WARNING: '}${check.lost.length} feed(s) would lose all service:`)
  for (const f of check.lost.slice(0, NAMED)) console.log(`    ${f.feedId}${f.name ? ` ${f.name}` : ''}, served until ${f.servedUntil}`)
  if (check.lost.length > NAMED) console.log(`    and ${check.lost.length - NAMED} more, all listed in ${args.status}`)
}
if (check.reason) console.log(`  ${refused ? 'REFUSED' : 'accepted all the same (--accept-loss)'}: ${check.reason}`)

writeFileSync(`${args.status}.tmp`, JSON.stringify(check))
renameSync(`${args.status}.tmp`, args.status!)
process.exit(refused ? REFUSED : 0)
