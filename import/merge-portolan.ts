/**
 * Merge the live portolan pyramids into `_merged`, the one pyramid a map
 * draws every feed from. Rewrites only tiles whose inputs changed.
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
  const tally = mergePyramids(dir, line => console.log(`  ${line}`))
  console.log(
    `Merged ${tally.feeds} feeds (${tally.left} on their own): ${tally.tiles} tiles, ${tally.written} written, ${tally.removed} removed` +
      `${tally.failed ? `, ${tally.failed} failed` : ''}, version ${tally.version} (${Math.round((Date.now() - started) / 1000)} s)`,
  )
  return tally.failed === 0
}

if (import.meta.main) {
  const dir = argValue(process.argv.slice(2), 'dir')
  process.exit(mergeLive(dir ?? undefined) ? 0 : 1)
}
