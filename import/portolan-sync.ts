#!/usr/bin/env bun
/**
 * Portolan Sync Wrapper
 *
 * Drives the `portolan` binary (corrected transit geometry: MVT tile pyramids
 * + corrected GTFS exports) and lands its output in barrelman:
 *
 *   1. Run `portolan sync <global|patch|check>` against the workspace,
 *      streaming its progress output.
 *   2. Parse the final `RESULT {…}` line (the machine-readable contract —
 *      see portolan's docs/SYNC.md).
 *   3. For every corrected GTFS zip portolan exported, map the portolan feed
 *      key → barrelman feed id via the transitland onestop id (portolan.json
 *      carries `onestop` per feed; gtfs_feeds.onestop_id is the join key),
 *      copy the zip over data/gtfs/<feed-id>.zip (atomic temp+rename), and
 *      re-run the SAME per-zip pipeline the GTFS importer uses: sanitize
 *      (strip GTFS-Flex), import into PostGIS, carry the previously computed
 *      walking transfers.txt into the new zip, inject Fares v2.
 *   4. Regenerate the MOTIS config and, unless --skip-motis, run
 *      scripts/rebuild-motis.sh. MOTIS has NO incremental import — `motis
 *      server` only serves the pre-built dataset, so even a one-feed patch
 *      requires a full dataset rebuild for the corrected geometry to reach
 *      riders.
 *
 * Usage:
 *   bun run import/portolan-sync.ts --global
 *   bun run import/portolan-sync.ts --patch=mta-subway,marc
 *   bun run import/portolan-sync.ts --check          # transitland sha diff → download → patch
 *
 * Flags (--flag=value form — see scripts/download-gtfs.sh for why):
 *   --workspace     portolan workspace root (default $PORTOLAN_WORKSPACE or ./data/portolan)
 *   --portolan-bin  portolan binary (default $PORTOLAN_BIN or `portolan` on PATH)
 *   --gtfs-dir      barrelman GTFS zip dir (default $GTFS_DATA_DIR or ./data/gtfs)
 *   --motis-config  MOTIS config output (default ./motis/config.yml)
 *   --jobs          parallel feed builds (passed through to portolan)
 *   --skip-motis    skip the MOTIS dataset rebuild
 *   --dry-run       plan only — portolan prints what would rebuild, nothing is imported
 *
 * TRANSITLAND_API_KEY is read from the environment by `portolan sync check`.
 */

import { parseArgs } from 'util'
import { existsSync, renameSync, unlinkSync, writeFileSync } from 'fs'
import { join, resolve } from 'path'
import JSZip from 'jszip'
import { serviceDaysOfFile, tripsAhead } from '../src/lib/gtfs-service-days'
import { LOOKAHEAD_DAYS, MAX_LOST_TRIP_SHARE } from '../src/lib/motis-build-check'

/** The last days of two zips when the first ends sooner than the second, which it would replace. */
export async function endsSooner(src: string, dest: string): Promise<{ src: string | null; dest: string } | null> {
  const [a, b] = await Promise.all([src, dest].map(path => serviceDaysOfFile(path).catch(() => null)))
  return a && b?.last && (a.last ?? '') < b.last ? { src: a.last, dest: b.last } : null
}

/** Why an export may not replace the feed in place, or null when it may: it would take service away. */
export async function losesService(src: string, dest: string, now = new Date()): Promise<string | null> {
  if (!existsSync(dest)) return null
  const sooner = await endsSooner(src, dest)
  if (sooner) return `it ends ${sooner.src ?? 'before it starts'}, the feed in place ${sooner.dest}`
  // The same last day says nothing of the days before: an old edition may have
  // fewer trips, and the next season's begins later.
  const [after, before] = await Promise.all([src, dest].map(path => tripsAhead(path, LOOKAHEAD_DAYS, now).catch(() => null)))
  if (!before || after === null || after >= before * (1 - MAX_LOST_TRIP_SHARE)) return null
  return `it runs ${after} trips in the next ${LOOKAHEAD_DAYS} days, the feed in place ${before}`
}

// ── The RESULT contract ─────────────────────────────────────────────
//
// With --json, the LAST stdout line portolan prints is:
//
//   RESULT {"changed":[…],"affected":[…],"rebuilt":[…],"groups_rewritten":false,
//           "tiles":{"written":N,"unchanged":N,"removed":N},
//           "exported":["<feedkey>.zip",…],"undrawn":[…],"errors":[…]}
//
// Exit 0 on success, 1 if any feed errored (with everything else completed —
// a single feed's failure lands in `errors` and does not abort the run).

export interface PortolanSyncResult {
  changed: string[]
  affected: string[]
  rebuilt: string[]
  groups_rewritten?: boolean
  tiles?: { written: number; unchanged: number; removed: number }
  /** Corrected GTFS zips written this run, named `<portolan feed key>.zip`. */
  exported: string[]
  /**
   * Feeds with GTFS on disk that the written index leaves off the map (portolan
   * 0.5.3+). A report, not a failure: flex-only feeds and bus feeds without a
   * streets extract have nothing to draw. Listed so a whole city dropping out —
   * Chicago did, behind a failed group build — is seen on the next run.
   */
  undrawn: string[]
  errors: unknown[]
}

/**
 * Extract the machine-readable result from portolan's stdout.
 *
 * Scans for the last line beginning with `RESULT ` — everything above it is
 * human progress output. Returns null when no parseable RESULT line exists
 * (a contract violation on a completed run, but expected when the process
 * died early).
 */
export function parseResultLine(stdout: string): PortolanSyncResult | null {
  const lines = stdout.split('\n')
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i].trim()
    if (!line.startsWith('RESULT ')) continue
    try {
      const parsed = JSON.parse(line.slice('RESULT '.length))
      return {
        changed: parsed.changed ?? [],
        affected: parsed.affected ?? [],
        rebuilt: parsed.rebuilt ?? [],
        groups_rewritten: parsed.groups_rewritten,
        tiles: parsed.tiles,
        exported: parsed.exported ?? [],
        undrawn: parsed.undrawn ?? [],
        errors: parsed.errors ?? [],
      }
    } catch {
      return null
    }
  }
  return null
}

/** Run on each new pyramid before portolan swaps it in, so it goes live with its ribbons' heights. Needs portolan 0.5.2. */
export const TILE_HOOK = `nice -n 10 bun run ${join(import.meta.dir, 'elevate-portolan.ts')} --dir "$PORTOLAN_TILES"`

/** The three sync modes, mapped to portolan subcommands. */
export type SyncMode = 'global' | 'patch' | 'check'

/**
 * Build the argv for `portolan sync <mode>`. Every path is derived from the
 * workspace root, matching the layout `portolan sync` documents:
 * portolan.json + style/ + data/gtfs/ + build/{tiles,export,sync-state.json}.
 * --flag=value form throughout.
 */
export function buildSyncArgs(
  mode: SyncMode,
  workspace: string,
  opts: { feeds?: string; jobs?: string; dryRun?: boolean } = {},
): string[] {
  const args = [
    'sync',
    mode,
    `--config=${join(workspace, 'portolan.json')}`,
    `--data=${join(workspace, 'data/gtfs')}`,
    `--build=${join(workspace, 'build')}`,
    `--tiles=${join(workspace, 'build/tiles')}`,
    `--export-gtfs=${join(workspace, 'build/export')}`,
    `--state=${join(workspace, 'build/sync-state.json')}`,
    `--style-dir=${join(workspace, 'style')}`,
    `--tile-hook=${TILE_HOOK}`,
    '--json',
  ]
  if (mode === 'patch') args.push(`--feeds=${opts.feeds ?? ''}`)
  if (opts.jobs) args.push(`--jobs=${opts.jobs}`)
  if (opts.dryRun) args.push('--dry-run')
  return args
}

/**
 * Read the portolan feed key → onestop id map out of a parsed portolan.json.
 * Feed entries without an `onestop` id cannot be joined to barrelman's world
 * and are simply absent from the map (reported downstream as unmapped).
 */
export function keyToOnestopFromConfig(config: unknown): Map<string, string> {
  const map = new Map<string, string>()
  const feeds = (config as { feeds?: Record<string, { onestop?: string }> })?.feeds
  if (!feeds || typeof feeds !== 'object') return map
  for (const [key, entry] of Object.entries(feeds)) {
    if (entry && typeof entry.onestop === 'string' && entry.onestop) {
      map.set(key, entry.onestop)
    }
  }
  return map
}

export interface ExportMapping {
  zip: string
  key: string
  onestop: string
  feedId: string
}

export interface UnmappedExport {
  zip: string
  reason: string
}

/**
 * Map portolan's exported zip names to barrelman feed ids.
 *
 * `<key>.zip` → key → onestop (portolan.json) → feed_id (gtfs_feeds.onestop_id).
 * Rows written before onestop ids were recorded may hold transitland's numeric
 * feed id in onestop_id instead — those simply never match a real `f-…` id, so
 * such feeds surface as unmapped rather than mismapped.
 */
export function mapExportedZips(
  exported: string[],
  keyToOnestop: Map<string, string>,
  onestopToFeedId: Map<string, string>,
): { mapped: ExportMapping[]; unmapped: UnmappedExport[] } {
  const mapped: ExportMapping[] = []
  const unmapped: UnmappedExport[] = []
  for (const zip of exported) {
    const key = zip.replace(/\.zip$/, '')
    const onestop = keyToOnestop.get(key)
    if (!onestop) {
      unmapped.push({ zip, reason: `no onestop id for feed key "${key}" in portolan.json` })
      continue
    }
    const feedId = onestopToFeedId.get(onestop)
    if (!feedId) {
      unmapped.push({ zip, reason: `no barrelman feed with onestop_id "${onestop}" in gtfs_feeds` })
      continue
    }
    mapped.push({ zip, key, onestop, feedId })
  }
  return { mapped, unmapped }
}

/**
 * Drop exports built from a feed version portolan has since seen replaced: a
 * feed that changed upstream but failed to rebuild still has its previous
 * corrected zip on disk, and landing that would put last month's schedule
 * over the raw feed the GTFS watcher just imported.
 */
export function freshExports(result: Pick<PortolanSyncResult, 'changed' | 'rebuilt' | 'exported'>): {
  fresh: string[]
  stale: string[]
} {
  const rebuilt = new Set(result.rebuilt)
  const outdated = new Set(result.changed.filter(key => !rebuilt.has(key)))
  const fresh: string[] = []
  const stale: string[] = []
  for (const zip of result.exported) {
    ;(outdated.has(zip.replace(/\.zip$/, '')) ? stale : fresh).push(zip)
  }
  return { fresh, stale }
}

// ── CLI ─────────────────────────────────────────────────────────────

if (import.meta.main) {
  const { values: args } = parseArgs({
    options: {
      global: { type: 'boolean', default: false },
      patch: { type: 'string' },
      check: { type: 'boolean', default: false },
      workspace: { type: 'string' },
      'portolan-bin': { type: 'string' },
      'gtfs-dir': { type: 'string' },
      'motis-config': { type: 'string', default: './motis/config.yml' },
      jobs: { type: 'string' },
      'skip-motis': { type: 'boolean', default: false },
      'dry-run': { type: 'boolean', default: false },
    },
  })

  const modes: SyncMode[] = []
  if (args.global) modes.push('global')
  if (args.patch !== undefined) modes.push('patch')
  if (args.check) modes.push('check')
  if (modes.length !== 1) {
    console.error('Error: exactly one of --global | --patch=<feed keys> | --check is required')
    process.exit(1)
  }
  const mode = modes[0]
  if (mode === 'patch' && !args.patch) {
    console.error('Error: --patch requires a comma-separated list of portolan feed keys')
    process.exit(1)
  }

  const workspace = resolve(args.workspace || process.env.PORTOLAN_WORKSPACE || './data/portolan')
  const portolanBin = args['portolan-bin'] || process.env.PORTOLAN_BIN || 'portolan'
  const gtfsDir = args['gtfs-dir'] || process.env.GTFS_DATA_DIR || './data/gtfs'
  const dryRun = args['dry-run']!

  main().catch((err) => {
    console.error('Fatal error:', err)
    process.exit(1)
  })

  async function main() {
    console.log(`\n=== Portolan Sync (${mode}) ===`)
    console.log(`Workspace: ${workspace}`)
    console.log(`Binary:    ${portolanBin}`)
    console.log(`GTFS dir:  ${gtfsDir}`)
    if (dryRun) console.log('DRY RUN — plan only')
    console.log('')

    const configPath = join(workspace, 'portolan.json')
    if (!existsSync(configPath)) {
      console.error(`Error: ${configPath} not found — is the portolan workspace set up?`)
      process.exit(1)
    }

    // ── 1. Run portolan sync, streaming its output ──────────────────
    const syncArgs = buildSyncArgs(mode, workspace, {
      feeds: args.patch,
      jobs: args.jobs,
      dryRun,
    })
    console.log(`$ ${portolanBin} ${syncArgs.join(' ')}\n`)

    let proc
    try {
      proc = Bun.spawn([portolanBin, ...syncArgs], {
        stdout: 'pipe',
        stderr: 'inherit',
        env: process.env as Record<string, string>,
        // Run IN the workspace. Every path in portolan.json is relative to
        // it — "data/gtfs/amsterdam.zip", "build/amsterdam-rail.geojson" —
        // so portolan resolves them against its own working directory, not
        // against the --data/--build flags, which say where the trees are
        // and not what the registry means by a relative path.
        //
        // Without this the flags all pointed at the right places and every
        // feed still read as "no zip on disk": the registry's paths
        // resolved under /app, the wrapper's own directory. Each one landed
        // in `skipped`, the plan came out empty, and the run exited 0. A
        // global import reported success and rebuilt nothing.
        cwd: workspace,
      })
    } catch (err) {
      console.error(`Error: could not exec "${portolanBin}": ${err instanceof Error ? err.message : err}`)
      process.exit(1)
    }

    // Stream stdout through while capturing it — the last line is the RESULT
    // contract, everything above it is live progress the operator should see.
    let captured = ''
    const decoder = new TextDecoder()
    for await (const chunk of proc.stdout) {
      const text = decoder.decode(chunk, { stream: true })
      captured += text
      process.stdout.write(text)
    }
    const portolanExit = await proc.exited

    const result = parseResultLine(captured)
    if (!result) {
      console.error(`\n✗ portolan exited ${portolanExit} without a parseable RESULT line`)
      process.exit(portolanExit || 1)
    }

    console.log(`\n─ Sync result ────────────────────────────────────────`)
    console.log(`  changed:  ${result.changed.join(', ') || '(none)'}`)
    console.log(`  affected: ${result.affected.join(', ') || '(none)'}`)
    console.log(`  rebuilt:  ${result.rebuilt.join(', ') || '(none)'}`)
    if (result.tiles) {
      console.log(`  tiles:    ${result.tiles.written} written, ${result.tiles.unchanged} unchanged, ${result.tiles.removed} removed`)
    }
    console.log(`  exported: ${result.exported.join(', ') || '(none)'}`)
    if (result.undrawn.length > 0) {
      console.warn(`  ⚠ undrawn: ${result.undrawn.length} feeds have GTFS but are on no map: ${result.undrawn.join(', ')}`)
    }
    for (const err of result.errors) {
      console.error(`  ✗ error: ${typeof err === 'string' ? err : JSON.stringify(err)}`)
    }

    if (dryRun) {
      console.log('\nDry run — nothing imported.')
      process.exit(result.errors.length > 0 || portolanExit !== 0 ? 1 : 0)
    }

    // ── 2. Land the corrected zips in barrelman ─────────────────────
    let imported = 0
    // Feeds whose re-import threw. The run carries on and fails at the end.
    const failedImports: string[] = []
    // Exports with less service than the feed they would replace.
    const staleExports: string[] = []
    if (result.exported.length > 0) {
      // Deferred so `--check` runs that found nothing stay DB-free and cheap.
      const { ensureGtfsSchema } = await import('../src/db')
      const { db } = await import('../src/db')
      const { gtfsFeeds } = await import('../src/schema/gtfs')
      const { sanitizeGtfsZip } = await import('../src/services/gtfs.service')
      const { alignRealtimeTripIds, describeAlignment } = await import('./align-trip-ids')
      const { importFeedFile, injectTransfersTxt, readZipEntry, NoFixedRouteService } = await import('./feed-import')
      const { injectFaresV2 } = await import('./inject-fares-v2')
      const { injectBikesAllowed } = await import('./inject-bikes-allowed')
      const { injectTripShapesAll } = await import('./inject-trip-shapes')

      await ensureGtfsSchema()

      const config = await Bun.file(configPath).json()
      const keyToOnestop = keyToOnestopFromConfig(config)

      const rows = await db.select().from(gtfsFeeds)
      const onestopToFeedId = new Map<string, string>()
      const rowByFeedId = new Map(rows.map(r => [r.feedId, r]))
      for (const row of rows) {
        if (row.onestopId) onestopToFeedId.set(row.onestopId, row.feedId)
      }

      const { fresh, stale } = freshExports(result)
      for (const zip of stale) {
        console.error(`  ✗ skipping ${zip}: the feed changed upstream and did not rebuild, so this export is out of date`)
      }
      const { mapped, unmapped } = mapExportedZips(fresh, keyToOnestop, onestopToFeedId)
      for (const u of unmapped) {
        console.log(`  ⚠ skipping ${u.zip}: ${u.reason}`)
      }

      for (const m of mapped) {
        const src = join(workspace, 'build/export', m.zip)
        const dest = join(gtfsDir, `${m.feedId}.zip`)
        console.log(`\n── ${m.key} → ${m.feedId} ──`)

        if (!existsSync(src)) {
          console.error(`  ✗ exported zip missing on disk: ${src}`)
          continue
        }

        // Portolan exports from its own copy of the feed. If that is an older
        // edition, landing it would take service away and leave the feed's
        // recorded version claiming it is current.
        const loss = await losesService(src, dest)
        if (loss) {
          staleExports.push(m.key)
          console.error(`  ✗ skipping ${m.zip}: ${loss}`)
          continue
        }

        // Keep the previously injected walking transfers: portolan exports
        // from the raw feed, so its zip lacks the computed transfers.txt the
        // GTFS importer wrote into the old zip. Stop locations are untouched
        // by geometry correction, so the old transfers remain valid — carry
        // them over instead of recomputing every pair through GraphHopper.
        let carriedTransfers: string | null = null
        if (existsSync(dest)) {
          try {
            const oldZip = await JSZip.loadAsync(await Bun.file(dest).arrayBuffer())
            carriedTransfers = await readZipEntry(oldZip, 'transfers.txt')
          } catch (err) {
            console.error(`  ⚠ could not read previous zip for transfer carryover: ${err}`)
          }
        }

        const existing = rowByFeedId.get(m.feedId)
        const feedInfo = {
          feedId: m.feedId,
          onestopId: existing?.onestopId || m.onestop,
          name: existing?.name || m.key,
          url: existing?.url || '',
          region: existing?.region || undefined,
          rtUrls: existing?.rtUrls || undefined,
        }

        // Sanitize (strip GTFS-Flex files that crash MOTIS), align trip_ids
        // with the feed's realtime ids, then land the zip atomically — temp
        // file + rename, so a crash mid-copy never leaves a torn zip where
        // MOTIS or a re-import will read it. Portolan exports from the raw
        // feed, so without the alignment a geometry correction would quietly
        // revert the feed to prefixed ids and take its realtime with it.
        const raw = await Bun.file(src).arrayBuffer()
        const { buffer: sanitized, removedFiles } = await sanitizeGtfsZip(raw)
        if (removedFiles.length > 0) {
          console.log(`  ⚠ Stripped ${removedFiles.length} GTFS-Flex files: ${removedFiles.join(', ')}`)
        }
        const { buffer, result: alignment } = await alignRealtimeTripIds(sanitized, feedInfo)
        if (alignment.applied) {
          console.log(
            `  ✓ Realtime trip_ids did not match static. Rewrote to ${describeAlignment(alignment)} ` +
              `(${alignment.matched}/${alignment.sampleSize} sampled trips now resolve)`,
          )
        } else if (alignment.skipReason === 'date-overlap' || alignment.skipReason === 'no-improvement') {
          console.error(
            `  ✗ trip_id alignment SKIPPED (${alignment.skipReason}); realtime will not resolve for this feed`,
          )
        }
        // Import from a staged copy and move it into place only once the
        // import succeeds, as the GTFS importer does. Renaming first left a
        // zip the database never accepted where MOTIS reads it, and one feed
        // that threw took the rest of the run down with it, MOTIS rebuild
        // included: a flex-only paratransit feed did exactly that.
        //
        // Identity fields come from the existing gtfs_feeds row because
        // importFeedFile clears the row first — anything not carried here is
        // lost, rt_urls included.
        const staged = `${dest}.part-${process.pid}`
        try {
          writeFileSync(staged, Buffer.from(buffer))
          await importFeedFile(staged, feedInfo)
          renameSync(staged, dest)
        } catch (err) {
          try { unlinkSync(staged) } catch {}
          if (err instanceof NoFixedRouteService) {
            // Nothing a timetable router can use; the GTFS importer skips these too.
            console.log(`  – Skipped: ${err.message}`)
          } else {
            failedImports.push(m.key)
            console.error(`  ✗ import failed, previous zip and rows kept: ${err instanceof Error ? err.message : err}`)
          }
          continue
        }

        // Post-import zip surgery, in the importer's order: transfers
        // injection AFTER the PostGIS import (so gtfs_transfers holds the
        // agency's own transfers, not our computed ones), then Fares v2.
        if (carriedTransfers) {
          try {
            await injectTransfersTxt(dest, carriedTransfers)
            console.log(`  ✓ Carried computed transfers.txt into the corrected zip`)
          } catch (err) {
            console.error(`  ✗ transfer carryover failed: ${err}`)
          }
        } else {
          console.log(`  ⚠ no previous transfers.txt to carry over — run the GTFS importer to compute walking transfers`)
        }
        try {
          const status = await injectFaresV2(dest)
          if (status.startsWith('converted')) console.log(`  ✓ Fares v2: ${status}`)
        } catch (err) {
          console.error(`  ✗ Fares v2 injection failed: ${err}`)
        }
        try {
          const status = await injectBikesAllowed(dest)
          if (status.startsWith('filled')) console.log(`  ✓ bikes_allowed: ${status}`)
        } catch (err) {
          console.error(`  ✗ bikes_allowed default failed: ${err}`)
        }
        await injectTripShapesAll([dest])

        imported++
      }
    } else {
      console.log('\nNothing exported — no zips to import.')
    }

    // Portolan rewrote the per-feed stops.json indexes alongside the tiles;
    // reload them into portolan_stop_links so search keeps skipping GTFS
    // stops that OSM covers. Runs even when no zip changed — a portolan
    // upgrade can improve matches without touching the schedules.
    try {
      const { syncPortolanStopLinks } = await import('../src/services/portolan-links.service')
      await syncPortolanStopLinks(join(workspace, 'build/tiles'))
    } catch (err) {
      console.error(`✗ stop-link reload failed: ${err instanceof Error ? err.message : err}`)
    }

    console.log('\n=== Merging pyramids ===')
    try {
      const { mergeLive } = await import('./merge-portolan')
      if (!mergeLive(join(workspace, 'build/tiles'))) console.error('✗ some merged tiles failed; their feeds keep the previous merged tiles')
    } catch (err) {
      console.error(`✗ merge failed: ${err instanceof Error ? err.message : err}`)
    }

    // ── 3. MOTIS ────────────────────────────────────────────────────
    let motisFailed = false
    if (imported > 0) {
      // Same as the GTFS importer: regenerate the config from gtfs_feeds…
      const { generateMotisConfig } = await import('../src/services/gtfs.service')
      try {
        const configYaml = await generateMotisConfig()
        const { mkdirSync } = await import('fs')
        mkdirSync(join(args['motis-config']!, '..'), { recursive: true })
        writeFileSync(args['motis-config']!, configYaml)
        console.log(`\n✓ Wrote MOTIS config to ${args['motis-config']}`)
      } catch (err) {
        console.error(`\n✗ Failed to generate MOTIS config: ${err instanceof Error ? err.message : err}`)
      }

      // …then rebuild the dataset. MOTIS has no incremental import — the
      // server only serves the pre-built dataset, so this is a full rebuild
      // even for a single-feed patch (rebuild-motis.sh regenerates the
      // authoritative config itself, with street routing enabled).
      if (args['skip-motis']) {
        console.log('⚠ --skip-motis: corrected schedules will not reach riders until scripts/rebuild-motis.sh runs')
      } else {
        console.log('\n=== Rebuilding MOTIS dataset ===')
        const motis = Bun.spawn(['bash', 'scripts/rebuild-motis.sh'], {
          stdout: 'inherit',
          stderr: 'inherit',
          env: process.env as Record<string, string>,
        })
        const motisExit = await motis.exited
        if (motisExit !== 0) {
          console.error(`✗ MOTIS rebuild exited ${motisExit}`)
          motisFailed = true
        }
      }
    }

    console.log(`\n=== Portolan sync complete: ${imported} feed(s) re-imported ===`)
    if (staleExports.length > 0) {
      console.error(`⚠ ${staleExports.length} export(s) with less service than the feed in place were left out: ${staleExports.join(', ')}. Refresh portolan's own copies with --check.`)
    }
    if (failedImports.length > 0) {
      console.error(`✗ ${failedImports.length} feed(s) failed to import: ${failedImports.join(', ')}`)
    }
    const failed = result.errors.length > 0 || portolanExit !== 0 || motisFailed || failedImports.length > 0
    process.exit(failed ? 1 : 0)
  }
}
