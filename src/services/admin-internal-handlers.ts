/**
 * In-process handlers for manifest scripts whose `exec.kind === 'internal'`.
 *
 * These run inside the API process rather than spawning `psql`, so they work
 * regardless of whether psql is on the host PATH. Each handler receives a `log`
 * callback to stream progress into the job's log stream, and either resolves
 * (success) or throws (failure).
 */
import { readImportSql, runStatements, splitStatements, withMaintenanceConnection } from '../lib/maintenance-sql'
import {
  runPostImport,
  runGenerateCodes,
  runGenerateAbbreviations,
  runResolveParentContext,
  runResolveParentContextIncremental,
  runRebuildTsvectors,
  runBuildSearchLexicon,
  runFullMigration,
  type AdminTaskResult,
} from './admin.service'

import { importLandmarks, landmarkDecksWaiting, type ImportResult } from './landmark-import.service'
import { reconcileBilling } from './billing-reconcile.service'
import { refreshFeedLicenses } from './gtfs.service'
import { invalidateFeedTerms } from './feed-license.service'
import { backfillLogoLicences } from '../lib/brand-logos'

export type LogFn = (text: string) => void

function reportSkipped(log: LogFn, result: ImportResult) {
  for (const s of result.sources) for (const skip of s.skipped) log(`  ${s.source} skipped ${skip}`)
}

/**
 * Import landmarks, then have the ops worker rebuild the bridge decks imports
 * have queued: a model appears at once, and until its bridge is rebuilt the
 * decks there keep their own piers inside it. Asked after every import, one
 * with nothing new too, so entries the import at startup queued, or a run
 * left, are picked up within the hour. One failed source does not hold back
 * the others' bridges.
 */
async function importLandmarksAndDecks(log: LogFn, full: boolean) {
  try {
    reportSkipped(log, await importLandmarks({ full, log }))
  } finally {
    await rebuildLandmarkDecks(log).catch((err) => log(`bridge decks: could not start their rebuild: ${err instanceof Error ? err.message : err}`))
  }
}

async function rebuildLandmarkDecks(log: LogFn) {
  const waiting = await landmarkDecksWaiting()
  if (!waiting) return
  // Loaded here: the job runner imports this file.
  const { startJob, JobConflictError } = await import('./job-runner.service')
  try {
    const job = await startJob('osm-bridge-decks-update', { BRIDGE_DECKS_LANDMARKS: true })
    log(`bridge decks: ${waiting} areas under landmark models to rebuild, in job ${job.id}`)
  } catch (err) {
    if (!(err instanceof JobConflictError)) throw err
    log(`bridge decks: ${waiting} areas under landmark models wait for the run in progress, and the next import`)
  }
}

/** Report the structured result of an admin.service task into the log stream. */
function reportTask(log: LogFn, result: AdminTaskResult) {
  for (const step of result.steps) {
    log(`✓ ${step.file} — ${step.durationMs} ms`)
    for (const notice of step.notices) log(`  ${notice}`)
  }
  log(`Done: ${result.task} in ${result.totalMs} ms`)
}

/** Run a raw SQL file from import/ in-process, streaming basic timing. */
async function runSqlFile(log: LogFn, filename: string) {
  log(`Reading ${filename} …`)
  const content = readImportSql(filename)
  log(`Executing ${filename} (${content.split('\n').length} lines) …`)
  const start = performance.now()
  await withMaintenanceConnection((client) => client.unsafe(content))
  const ms = Math.round(performance.now() - start)
  log(`✓ ${filename} completed in ${ms} ms`)
}

/** Run a file of concurrent index builds, which `runSqlFile` cannot: see `runStatements`. */
async function runSqlStatements(log: LogFn, filename: string) {
  log(`Reading ${filename} …`)
  const statements = splitStatements(readImportSql(filename))

  log(`Executing ${statements.length} statement(s) from ${filename} …`)
  const start = performance.now()
  await withMaintenanceConnection((client) =>
    runStatements(client, statements, (i, statement, ms) => {
      const label = statement.replace(/\s+/g, ' ').slice(0, 70)
      log(`  [${i + 1}/${statements.length}] ${label} — ${ms} ms`)
    }),
  )
  log(`✓ ${filename} completed in ${Math.round(performance.now() - start)} ms`)
}

export const INTERNAL_HANDLERS: Record<string, (log: LogFn) => Promise<void>> = {
  // admin.service-backed migration tasks
  'admin:full-migration': async (log) => {
    log('Running full migration: post-import → codes → abbreviations → parent context → tsvectors')
    reportTask(log, await runFullMigration(log))
  },
  'admin:post-import': async (log) => reportTask(log, await runPostImport()),
  'admin:generate-codes': async (log) => reportTask(log, await runGenerateCodes()),
  'admin:generate-abbreviations': async (log) => reportTask(log, await runGenerateAbbreviations()),
  'admin:resolve-parent-context': async (log) => {
    log('Running full spatial join for parent_context …')
    reportTask(log, await runResolveParentContext())
  },
  'admin:resolve-parent-context-incremental': async (log) =>
    reportTask(log, await runResolveParentContextIncremental()),
  'admin:rebuild-tsvectors': async (log) => reportTask(log, await runRebuildTsvectors()),
  'admin:build-search-lexicon': async (log) => reportTask(log, await runBuildSearchLexicon()),

  'brands:backfill-logo-licences': async (log) => {
    log('Reading the Commons licence of every brand logo that has none on record …')
    const r = await backfillLogoLicences(log)
    log(`Done: ${r.answered}/${r.files} files answered by Commons`)
    if (r.files && !r.answered) throw new Error('Commons answered for no file; check outbound access to commons.wikimedia.org')
  },

  'gtfs:refresh-licences': async (log) => {
    log('Re-reading licence terms from Transitland for every feed with an onestop id …')
    const r = await refreshFeedLicenses(undefined, globalThis.fetch, log)
    invalidateFeedTerms()
    log(`Done: ${r.updated}/${r.checked} feeds updated, ${r.missing} not found upstream, ${r.errors} errors`)
    if (r.errors && !r.updated) throw new Error('No feed licence could be read; check TRANSITLAND_API_KEY')
  },

  'landmarks:import': (log) => importLandmarksAndDecks(log, false),
  'landmarks:import-full': (log) => importLandmarksAndDecks(log, true),

  'billing:reconcile': async (log) => {
    await reconcileBilling(log)
  },

  // raw SQL-file tasks
  'sql:create-station-links.sql': (log) => runSqlFile(log, 'create-station-links.sql'),
  'sql:create-transit-views.sql': (log) => runSqlFile(log, 'create-transit-views.sql'),
  'sql:create-detail-views.sql': (log) => runSqlFile(log, 'create-detail-views.sql'),
  'sql:create-detail-indexes.sql': (log) => runSqlStatements(log, 'create-detail-indexes.sql'),
  'sql:create-route-hazard-indexes.sql': (log) => runSqlStatements(log, 'create-route-hazard-indexes.sql'),
  'sql:create-route-context-indexes.sql': (log) => runSqlStatements(log, 'create-route-context-indexes.sql'),
  'sql:build-state-parts.sql': (log) => runSqlFile(log, 'build-state-parts.sql'),
  'sql:generate-intersections.sql': (log) => runSqlFile(log, 'generate-intersections.sql'),
  'sql:backfill-power-outlets.sql': (log) => runSqlFile(log, 'backfill-power-outlets.sql'),
  'sql:backfill-highway-loops.sql': (log) => runSqlFile(log, 'backfill-highway-loops.sql'),
  'sql:queue-bridge-decks-ele.sql': (log) => runSqlFile(log, 'queue-bridge-decks-ele.sql'),
}
