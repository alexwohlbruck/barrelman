/**
 * Merge the live portolan pyramids into `_local` and `_intercity`, the
 * pyramids a map draws city systems and intercity rail from. Rewrites only
 * tiles whose inputs changed.
 *
 *   bun run import/merge-portolan.ts [--dir <tiles dir>]
 *
 * portolan-sync and elevate-portolan run it after they change the pyramids.
 */
import { join } from 'path'
import { resolvePortolanTilesDir } from '../src/config/portolan'
import { argValue } from '../src/lib/cli-args'
import { mergePyramids } from '../src/lib/portolan/merged-pyramid'

export function liveTilesDir(): string {
  const workspace = process.env.PORTOLAN_WORKSPACE
  return resolvePortolanTilesDir(process.env.PORTOLAN_TILES_DIR ? undefined : workspace && join(workspace, 'build/tiles'))
}

export function mergeLive(dir = liveTilesDir()): boolean {
  const started = Date.now()
  const tallies = mergePyramids(dir, line => console.log(`  ${line}`))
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
  const dir = argValue(process.argv.slice(2), 'dir')
  process.exit(mergeLive(dir ?? undefined) ? 0 : 1)
}
