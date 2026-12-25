/**
 * Which imported GTFS feeds have to be fetched again: those with a newer
 * version upstream, by the sha each was last imported at, and those whose file
 * is not what that sha says it is.
 */
import type { ServiceDays } from './gtfs-service-days'

export interface WatchedFeed {
  feedId: string
  onestopId: string
  region: string | null
  sha: string | null
  /** The calendar the import left in the feed's zip; null when it was imported before that was recorded. */
  servicePrint?: string | null
  importedAt?: Date | string | null
}

/** Why a feed whose version looks current is fetched again all the same. */
export type StaleReason = 'ended' | 'altered' | 'behind'

/** An ended feed that has just been fetched is left alone this long: its agency has published nothing newer. */
const RETRY_ENDED_MS = 7 * 86_400_000
/** How much sooner than its upstream version a file may end, for differences in how the last day is counted. */
const BEHIND_DAYS = 7

/**
 * Whether the zip on disk contradicts the version on record.
 *
 * - `altered`: its calendar is not the one the import left there, so something
 *   else has written the file since.
 * - `ended`: its last running day is over.
 * - `behind`: it ends well before the version it is recorded as. Only asked of
 *   a feed whose calendar was never recorded; after that, `altered` knows.
 *
 * `upstreamLast` is the last day of Transitland's current version, if known.
 */
export function staleReason(
  feed: WatchedFeed,
  file: ServiceDays,
  upstreamLast: string | undefined,
  /** The earliest last day that is not over yet, `YYYY-MM-DD`. */
  today: string,
  now = Date.now(),
): StaleReason | null {
  if (feed.servicePrint && feed.servicePrint !== file.print) return 'altered'
  if (!file.last) return null
  if (file.last < today) {
    // Upstream has ended too, and is watched for a new version anyway.
    if (upstreamLast && upstreamLast < today) return null
    const justFetched = feed.servicePrint && feed.importedAt && now - new Date(feed.importedAt).getTime() < RETRY_ENDED_MS
    return justFetched ? null : 'ended'
  }
  if (!feed.servicePrint && upstreamLast) {
    const allowed = new Date(Date.parse(upstreamLast) - BEHIND_DAYS * 86_400_000).toISOString().slice(0, 10)
    if (file.last < allowed) return 'behind'
  }
  return null
}

export interface FeedDrift {
  /** No feed has a sha on record, so there is nothing to compare against yet. */
  baseline: boolean
  changed: WatchedFeed[]
  unchanged: number
  /** Feeds Transitland gave no current version for. */
  unresolved: number
}

/** `upstream` holds the current sha by onestop id; a feed absent from it is unresolved. */
export function feedDrift(feeds: WatchedFeed[], upstream: ReadonlyMap<string, string>): FeedDrift {
  const baseline = !feeds.some(f => f.sha)
  const drift: FeedDrift = { baseline, changed: [], unchanged: 0, unresolved: 0 }
  for (const feed of feeds) {
    const sha = upstream.get(feed.onestopId)
    if (!sha) drift.unresolved++
    else if (baseline) continue
    else if (feed.sha === sha) drift.unchanged++
    else drift.changed.push(feed)
  }
  return drift
}

/** Changed feed ids under the region each was imported for. A feed with no region cannot be re-imported. */
export function changedByRegion(changed: WatchedFeed[]): Map<string, string[]> {
  const byRegion = new Map<string, string[]>()
  for (const feed of changed) {
    if (!feed.region) continue
    byRegion.set(feed.region, [...(byRegion.get(feed.region) ?? []), feed.feedId])
  }
  return new Map([...byRegion].sort(([a], [b]) => a.localeCompare(b)))
}

const FIELD_SEPARATOR = '\t'

/**
 * One line per region for scripts/gtfs-watch.sh: the feed ids, a tab, the
 * region. The region comes last and whole because a bbox region holds commas,
 * and several boxes hold semicolons too.
 */
export function changedFeedLines(byRegion: ReadonlyMap<string, string[]>): string[] {
  return [...byRegion].map(([region, ids]) => `CHANGED_FEEDS=${ids.join(',')}${FIELD_SEPARATOR}${region}`)
}
