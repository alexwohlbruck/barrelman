/**
 * Merge the live portolan pyramids into `_local` and `_intercity`, the
 * pyramids a map draws city systems and intercity rail from. Rewrites only
 * tiles whose inputs changed.
 *
 *   bun run import/merge-portolan.ts [--dir <tiles dir>] [--if-stale]
 *
 * portolan-sync and elevate-portolan run it after they change the pyramids.
 * `--if-stale` exits at once when no live pyramid changed since the last
 * merge; the hourly schedule uses it to catch builds made outside those two.
 */
import { join } from 'path'
import { resolvePortolanTilesDir } from '../src/config/portolan'
import { argValue } from '../src/lib/cli-args'
import { readFeedTimezones } from '../src/lib/portolan/feed-timezones'
import { mergeIsStale, mergePyramids } from '../src/lib/portolan/merged-pyramid'

export function liveTilesDir(): string {
  const workspace = process.env.PORTOLAN_WORKSPACE
  return resolvePortolanTilesDir(process.env.PORTOLAN_TILES_DIR ? undefined : workspace && join(workspace, 'build/tiles'))
}

/** The workspace the live pyramids were built in, two levels above them unless it is set. */
const workspaceOf = (tilesDir: string) => process.env.PORTOLAN_WORKSPACE || join(tilesDir, '../..')

export function mergeLive(dir = liveTilesDir()): boolean {
  const started = Date.now()
  const tallies = mergePyramids(dir, line => console.log(`  ${line}`), feeds => readFeedTimezones(workspaceOf(dir), feeds))
  for (const t of tallies) {
    console.log(
      `${t.tier}: ${t.feeds} feeds, ${t.tiles} tiles, ${t.written} written, ${t.removed} removed` +
        `${t.failed ? `, ${t.failed} failed` : ''}${t.version ? `, version ${t.version}` : ''}`,
    )
  }
  console.log(`Merged in ${Math.round((Date.now() - started) / 1000)} s`)
  return tallies.every(t => t.failed === 0)
}

if (import.meta.main) {
  const argv = process.argv.slice(2)
  const dir = argValue(argv, 'dir') ?? liveTilesDir()
  if (argv.includes('--if-stale') && !mergeIsStale(dir)) {
    console.log('Merged pyramids are up to date')
    process.exit(0)
  }
  process.exit(mergeLive(dir) ? 0 : 1)
}
