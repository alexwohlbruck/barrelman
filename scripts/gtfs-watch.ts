#!/usr/bin/env bun
/**
 * GTFS update watcher — detect which imported feeds have a newer version
 * published upstream, so the nightly job can refresh only what changed.
 *
 * GTFS static feeds are republished by agencies on no fixed cadence (a few times
 * a year up to ~weekly). Transitland tracks each feed's current version with a
 * content sha1 + fetched_at. The import stores the sha it imported per feed
 * (gtfs_feeds.feed_version_sha); this script compares that against
 * Transitland's current sha and reports which feeds drifted.
 *
 * Modes:
 *   --check    (default) Compare stored vs upstream sha. Prints a human summary
 *              plus machine-readable lines scripts/gtfs-watch.sh parses:
 *                 BASELINE=1                  (no feed has a stored sha yet)
 *                 CHANGED_FEEDS=12,40<tab>nyc (one line per region with an
 *                                              updated feed; see feed-drift.ts)
 *              Also refreshes each feed's licence terms from the same record.
 *   --record   Write the current upstream shas to gtfs_feeds. Only for the
 *              baseline on a first run: after that the import records a feed's
 *              sha itself, once that feed is imported.
 *   --pending  Print MOTIS_PENDING=1 when a feed has been imported since the
 *              MOTIS dataset was last rebuilt, MOTIS_PENDING=0 otherwise.
 *
 * Env: DATABASE_URL (required), TRANSITLAND_API_KEY (required except --pending).
 */

import { eq, sql } from 'drizzle-orm'
import { db, ensureGtfsSchema } from '../src/db'
import { gtfsFeeds } from '../src/schema/gtfs'
import { changedByRegion, changedFeedLines, feedDrift, type WatchedFeed } from '../src/lib/feed-drift'
import { parseTransitlandLicense, type FeedLicense } from '../src/lib/feed-license'
import {
  licenseColumns,
  parseFeedVersion,
  recordFeedVersion,
  retryingTransitlandLimits,
  type FeedVersion,
} from '../src/services/gtfs.service'

const MODE = (['record', 'pending'] as const).find(mode => process.argv.includes(`--${mode}`)) ?? 'check'
const API_KEY = process.env.TRANSITLAND_API_KEY ?? ''
const BATCH = 8
const LOOKUP_TIMEOUT_MS = 30_000

if (!process.env.DATABASE_URL) { console.error('gtfs-watch: DATABASE_URL is required'); process.exit(2) }
if (!API_KEY && MODE !== 'pending') { console.error('gtfs-watch: TRANSITLAND_API_KEY is required'); process.exit(2) }

interface Upstream { version: FeedVersion; license: FeedLicense | null }

const transitland = retryingTransitlandLimits((url, init) =>
  fetch(url, { ...init, signal: AbortSignal.timeout(LOOKUP_TIMEOUT_MS) }))

/** A feed's current version, null when Transitland holds none. Throws when it does not answer. */
async function upstreamVersion(onestopId: string): Promise<Upstream | null> {
  const res = await transitland(`https://transit.land/api/v2/rest/feeds/${encodeURIComponent(onestopId)}?apikey=${API_KEY}`)
  if (res.status === 404) return null
  if (!res.ok) throw new Error(`Transitland returned ${res.status}`)
  const feed = ((await res.json()) as any)?.feeds?.[0]
  const version = parseFeedVersion(feed)
  return version ? { version, license: parseTransitlandLicense(feed) } : null
}

async function main() {
  await ensureGtfsSchema()

  if (MODE === 'pending') {
    const [row] = (await db.execute(sql`SELECT EXISTS (SELECT 1 FROM gtfs_feeds WHERE motis_pending) AS pending`)) as any[]
    console.log(`MOTIS_PENDING=${row?.pending ? 1 : 0}`)
    return
  }

  const feeds = (await db.execute(sql`
    SELECT feed_id AS "feedId", onestop_id AS "onestopId", region, feed_version_sha AS sha
    FROM gtfs_feeds
    WHERE onestop_id IS NOT NULL AND onestop_id <> ''
    ORDER BY region, feed_id
  `)) as unknown as WatchedFeed[]

  if (feeds.length === 0) {
    console.log('gtfs-watch: no feeds with an onestop_id to watch')
    console.log('BASELINE=0')
    return
  }

  const upstream = new Map<string, Upstream>()
  let errors = 0
  for (let i = 0; i < feeds.length; i += BATCH) {
    await Promise.all(feeds.slice(i, i + BATCH).map(async feed => {
      try {
        const current = await upstreamVersion(feed.onestopId)
        if (current) upstream.set(feed.onestopId, current)
      } catch (err) {
        if (errors++ < 5) console.error(`  ✗ ${feed.feedId}: ${err instanceof Error ? err.message : err}`)
      }
    }))
  }
  // Nothing resolved is Transitland being down, not a night with no updates.
  if (errors > 0 && upstream.size === 0) {
    throw new Error(`Transitland answered for none of ${feeds.length} feeds (${errors} lookups failed)`)
  }

  if (MODE === 'record') {
    let recorded = 0
    for (const feed of feeds) {
      const current = upstream.get(feed.onestopId)
      if (!current) continue
      await recordFeedVersion(feed.feedId, current.version)
      recorded++
    }
    console.log(`gtfs-watch: recorded ${recorded}/${feeds.length} feed versions`)
    return
  }

  for (const feed of feeds) {
    const current = upstream.get(feed.onestopId)
    if (!current) continue
    await db
      .update(gtfsFeeds)
      .set({ ...licenseColumns(current.license), licenseFetchedAt: new Date() })
      .where(eq(gtfsFeeds.feedId, feed.feedId))
  }

  const drift = feedDrift(feeds, new Map([...upstream].map(([id, u]) => [id, u.version.sha1])))
  console.log(
    `gtfs-watch: ${feeds.length} feeds — ` +
      (drift.baseline ? 'baseline (no prior shas)' : `${drift.changed.length} changed, ${drift.unchanged} unchanged`) +
      `, ${drift.unresolved} unresolved${errors ? ` (${errors} lookups failed)` : ''}`,
  )
  for (const feed of drift.changed) {
    const to = upstream.get(feed.onestopId)!.version.sha1.slice(0, 8)
    console.log(`  changed: ${feed.feedId} [${feed.region ?? 'no region, cannot re-import'}] ${feed.sha?.slice(0, 8) ?? 'none'} -> ${to}`)
  }

  console.log(`BASELINE=${drift.baseline ? 1 : 0}`)
  for (const line of changedFeedLines(changedByRegion(drift.changed))) console.log(line)
}

main()
  .then(() => process.exit(0))
  .catch((err) => {
    console.error('gtfs-watch: fatal', err instanceof Error ? err.message : err)
    process.exit(1)
  })
