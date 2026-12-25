/**
 * Compare a freshly built MOTIS dataset with the one being served, before the
 * swap.
 *
 * An import succeeds on whatever feed files it finds. In December 2026 it was
 * given months-old copies of 244 feeds: it built cleanly, had trips, and took
 * transit away from Chicago, Boston and Washington, because none of those
 * feeds had a running day left. Only the comparison shows that.
 *
 * MOTIS reports each feed's first and last running day and its trips × days in
 * `timetable_metrics.json`, by position; the order is that of the config it
 * saves beside it.
 */

/** Looking this far ahead keeps a new edition that merely ends sooner from reading as a loss. */
export const LOOKAHEAD_DAYS = 14
/** Losing this many feeds, if they are also this share of those that ran, refuses the build. */
export const MAX_LOST_FEEDS = 10
export const MAX_LOST_FEED_SHARE = 0.05
/** So does losing this share of the trips in the coming days: one big agency, or a small instance's only one. */
export const MAX_LOST_TRIP_SHARE = 0.25

export interface FeedService {
  feedId: string
  firstDay: string
  lastDay: string
  tripDays: number
}

export interface BuildSummary {
  /** Feeds with service in the coming days. */
  feeds: number
  /** Trips × days in the coming days, estimated from each feed's average day. */
  tripDays: number
}

export interface LostFeed {
  feedId: string
  name?: string | null
  /** Its last day in the dataset being served. */
  servedUntil: string
}

export interface BuildCheck {
  result: 'accepted' | 'refused'
  checkedAt: string
  /** Why it was refused, or what an operator overrode. */
  reason?: string
  serving: BuildSummary
  built: BuildSummary
  lost: LostFeed[]
}

const DAY_MS = 86_400_000
const dayNumber = (ymd: string) => Math.floor(Date.parse(`${ymd}T00:00:00Z`) / DAY_MS)

/** Feed ids in the order MOTIS numbers them: that of `datasets:` in the config it saved. */
export function datasetOrder(configYaml: string): string[] {
  const ids: string[] = []
  let inside = false
  for (const line of configYaml.split('\n')) {
    if (/^ {2}datasets:\s*$/.test(line)) inside = true
    else if (inside && /^ {0,2}\S/.test(line)) break
    else if (inside) {
      const id = /^ {4}(?:"([^"]+)"|'([^']+)'|([^\s:'"]+)):\s*$/.exec(line)
      if (id) ids.push(id[1] ?? id[2] ?? id[3])
    }
  }
  return ids
}

/** Each feed's service in a dataset, from its saved config and metrics. Throws when the two don't belong together. */
export function feedServices(configYaml: string, metricsJson: string): FeedService[] {
  const order = datasetOrder(configYaml)
  const metrics = JSON.parse(metricsJson) as { idx: number; firstDay: string; lastDay: string; transportsXDays: number }[]
  if (!Array.isArray(metrics) || metrics.length !== order.length) {
    throw new Error(`the dataset's config names ${order.length} feeds, its metrics ${metrics?.length ?? 0}`)
  }
  return metrics.map((m) => ({ feedId: order[m.idx], firstDay: m.firstDay, lastDay: m.lastDay, tripDays: m.transportsXDays }))
}

/** Trips × days a feed runs in the days ahead. A feed with none has a nonsense first day in the metrics. */
function comingTripDays(feed: FeedService, today: string): number {
  if (feed.tripDays <= 0) return 0
  const [first, last, now] = [feed.firstDay, feed.lastDay, today].map(dayNumber)
  const days = Math.min(last, now + LOOKAHEAD_DAYS - 1) - Math.max(first, now) + 1
  return days > 0 && last >= first ? (feed.tripDays * days) / (last - first + 1) : 0
}

const summary = (feeds: FeedService[], today: string): BuildSummary => {
  const coming = feeds.map((f) => comingTripDays(f, today)).filter((n) => n > 0)
  return { feeds: coming.length, tripDays: Math.round(coming.reduce((a, b) => a + b, 0)) }
}

const percent = (share: number) => `${Math.round(share * 100)}%`

/** `served` is empty on a first build, which nothing can be lost from. */
export function checkBuild(served: FeedService[], built: FeedService[], now = new Date()): BuildCheck {
  const today = now.toISOString().slice(0, 10)
  const running = new Set(built.filter((f) => comingTripDays(f, today) > 0).map((f) => f.feedId))
  const lost = served
    .filter((f) => comingTripDays(f, today) > 0 && !running.has(f.feedId))
    .map((f) => ({ feedId: f.feedId, servedUntil: f.lastDay }))
  const before = summary(served, today)
  const after = summary(built, today)

  const reasons: string[] = []
  if (lost.length >= MAX_LOST_FEEDS && lost.length >= before.feeds * MAX_LOST_FEED_SHARE) {
    reasons.push(`${lost.length} of ${before.feeds} feeds would lose all service in the next ${LOOKAHEAD_DAYS} days`)
  }
  const lostTrips = before.tripDays ? 1 - after.tripDays / before.tripDays : 0
  if (lostTrips > MAX_LOST_TRIP_SHARE) {
    reasons.push(`${percent(lostTrips)} of the trips in the next ${LOOKAHEAD_DAYS} days would be lost`)
  }
  return {
    result: reasons.length ? 'refused' : 'accepted',
    checkedAt: now.toISOString(),
    ...(reasons.length && { reason: reasons.join('; ') }),
    serving: before,
    built: after,
    lost,
  }
}

/** Where the rebuild leaves its verdict for `/health`: the gtfs-data volume, which both containers mount. */
export const BUILD_CHECK_PATH = '/gtfs-data/motis-build-check.json'

/** The last rebuild's verdict, or null when there is none to read. */
export async function readBuildCheck(path = BUILD_CHECK_PATH): Promise<BuildCheck | null> {
  try {
    const check = (await Bun.file(path).json()) as BuildCheck
    return check?.result && Array.isArray(check.lost) ? check : null
  } catch {
    return null
  }
}
