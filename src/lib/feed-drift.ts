/**
 * Which imported GTFS feeds have a newer version upstream, worked out from the
 * sha each was last imported at and the one Transitland holds now.
 */

export interface WatchedFeed {
  feedId: string
  onestopId: string
  region: string | null
  sha: string | null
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
