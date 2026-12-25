/**
 * GTFS Import Service
 *
 * Handles downloading GTFS feeds from Transitland, importing stop and route
 * data into PostGIS, and pre-computing walking transfers between nearby stops
 * via GraphHopper.
 *
 * The import pipeline:
 *   1. Fetch feed list from Transitland API (filtered by region)
 *   2. Download each GTFS ZIP
 *   3. Parse stops.txt, routes.txt, trips.txt, stop_times.txt
 *   4. Import stops/routes into PostGIS with spatial geometry
 *   5. Derive stop→route associations from trips + stop_times
 *   6. Pre-compute walking transfers between nearby stop pairs via GraphHopper
 *   7. Write transfers.txt into each feed for MOTIS
 */

import { db, maintenanceConnection } from '../db'
import type { RtUrlEntry, RtUrlType } from '../schema/gtfs'
import { and, eq, sql, type SQL } from 'drizzle-orm'
import {
  gtfsFeeds,
  gtfsRoutes,
  gtfsShapes,
  gtfsStopRoutes,
  gtfsStops,
  gtfsTransfers,
  gtfsTripPatterns,
} from '../schema/gtfs'
import { parse } from 'csv-parse/sync'
import { escapeCsvField, parseCsvRows, serializeCsvRows } from '../lib/csv'
import { type FetchFn } from './transit.service'
import { resolveRegions } from '../config/regions'
import { selectRtUrls } from './rt-url-selection'
import { envRaw, envString } from '../config/env'
import { normalizeBaseUrl } from './rt-normalize.service'
import { motisRtSources } from '../lib/rt-normalize/motis-sources'
import { parseTransitlandLicense, licenseAnswer, licensePolicy, type FeedLicense } from '../lib/feed-license'
import { isGatedRouteType } from '../lib/gtfs-modes'

// ── Types ───────────────────────────────────────────────────────────

export type GtfsRtUrl = RtUrlEntry

export interface GtfsFeedInfo {
  feedId: string
  onestopId: string
  name: string
  url: string
  region?: string
  /** GTFS-RT feed URLs discovered from Transitland (trip updates + vehicle positions) */
  rtUrls?: GtfsRtUrl[]
  /**
   * Static downloads of the operator's other GTFS feeds that the region query
   * did not return. The import tries each in this feed's place and keeps one
   * only if it carries the same routes and matches clearly more realtime trips.
   */
  alternateUrls?: string[]
  /**
   * Licence terms from the feed's Transitland record. `null` means the record
   * carries none; `undefined` means this caller did not look, and the stored
   * terms should be carried forward.
   */
  license?: FeedLicense | null
  /** When `license` was read from Transitland. Defaults to now. */
  licenseFetchedAt?: Date | null
  /** The version Transitland currently holds, when the caller listed the feed there. */
  version?: FeedVersion
}

/** A feed version as Transitland identifies it: the sha1 of its zip. */
export interface FeedVersion {
  sha1: string
  fetchedAt: Date | null
  /** Its last service day, `YYYY-MM-DD`, where Transitland lists one. */
  lastDay?: string
  /** The calendar the import left in the feed's zip (`ServiceDays.print`). Left as it is on record when undefined. */
  servicePrint?: string | null
}

export function parseFeedVersion(record: any): FeedVersion | undefined {
  const version = record?.feed_state?.feed_version
  if (typeof version?.sha1 !== 'string' || !version.sha1) return undefined
  const fetchedAt = version.fetched_at ? new Date(version.fetched_at) : null
  const listed = Array.isArray(record.feed_versions) ? record.feed_versions.find((v: any) => v?.sha1 === version.sha1) : undefined
  const lastDay = /^\d{4}-\d{2}-\d{2}/.exec(String(listed?.latest_calendar_date ?? ''))?.[0]
  return {
    sha1: version.sha1,
    fetchedAt: fetchedAt && !Number.isNaN(fetchedAt.getTime()) ? fetchedAt : null,
    ...(lastDay && { lastDay }),
  }
}

export interface ImportResult {
  feedId: string
  stopsImported: number
  routesImported: number
  stopRoutesImported: number
}

export interface TransferPair {
  fromStopId: string
  toStopId: string
  fromFeedId: string
  toFeedId: string
  fromLat: number
  fromLng: number
  toLat: number
  toLng: number
}

export interface ComputedTransfer {
  fromStopId: string
  toStopId: string
  fromFeedId: string
  toFeedId: string
  /** Walking time in seconds */
  walkTime: number
  /** Walking distance in meters */
  walkDistance: number
}

// ── Transitland feed discovery ──────────────────────────────────────

/**
 * Region bounding boxes for GTFS feed filtering.
 * Used with Transitland's bbox parameter.
 */
const REGION_BBOXES: Record<string, string> = {
  nc: '-84.5,33.8,-75.4,36.6',    // North Carolina
  nyc: '-74.3,40.45,-73.7,40.95', // NYC metro area (NJ Transit, MTA, PATH)
  southeast: '-92,24,-75,37',       // SE United States
  // All 50 states, as the us-latest extract has them: the lower 48, Alaska
  // (mainland west of the Yukon border, then the panhandle) and Hawaii. Separate
  // boxes, because one around all of them covers most of Canada and Mexico.
  us: '-125,24,-66,50;-180,51,-141,72;-141,54.5,-129.9,60.4;-161,18.5,-154,22.5',
}

/** "w,s,e,n" — the form a region's own bbox is passed in as. */
const BBOX_LITERAL = /^\s*-?\d+(\.\d+)?\s*(,\s*-?\d+(\.\d+)?\s*){3}$/

/** Several boxes in one region string are separated by ";". */
const BOX_SEPARATOR = ';'

/**
 * Resolve a GTFS region argument to a Transitland `bbox` parameter.
 *
 * Accepts a literal "west,south,east,north" box (what a region definition
 * supplies from its own boundary), several of them separated by ";", or one of
 * the legacy named tokens above. Returns the boxes ";"-separated, or null only
 * for 'global', which deliberately means "every feed".
 *
 * Throws on anything else. It would be easy to fall through to an unfiltered
 * query here, but that silently downloads the entire ~2,800-feed global catalog
 * when someone adds a region with a token nobody hardcoded — a typo costing
 * hours and tens of GB rather than an error.
 */
export function resolveGtfsBbox(region: string): string | null {
  if (region === 'global') return null

  const parts = region.split(BOX_SEPARATOR)
  if (parts.every((p) => BBOX_LITERAL.test(p))) {
    return parts.map((part) => {
      const [w, s, e, n] = part.split(',').map((v) => Number(v.trim()))
      if (w < -180 || e > 180 || s < -90 || n > 90) {
        throw new Error(`GTFS bbox "${part}" is outside valid lon/lat ranges.`)
      }
      if (w >= e || s >= n) {
        throw new Error(
          `GTFS bbox "${part}" is malformed — expected west,south,east,north with west < east and south < north.`,
        )
      }
      return [w, s, e, n].join(',')
    }).join(BOX_SEPARATOR)
  }

  const named = REGION_BBOXES[region]
  if (named) return named

  throw new Error(
    `Unknown GTFS region "${region}". Use a "west,south,east,north" bbox, "global", ` +
      `or one of: ${Object.keys(REGION_BBOXES).join(', ')}. ` +
      `Regions created from the boundary catalog supply their bbox automatically.`,
  )
}

/**
 * Transitland answers 429 once a key passes its per-minute quota. Waiting out
 * the window keeps a busy sweep from reading the refusal as "no realtime feed".
 */
export function retryingTransitlandLimits(
  fetchFn: FetchFn,
  sleep: (ms: number) => Promise<void> = ms => new Promise(resolve => setTimeout(resolve, ms)),
  maxRetries = 5,
): FetchFn {
  return async (url, init) => {
    for (let attempt = 0; ; attempt++) {
      const response = await fetchFn(url, init)
      if (response.status !== 429 || attempt >= maxRetries || !url.includes('transit.land')) return response
      const waitSec = Number(response.headers.get('retry-after') ?? response.headers.get('ratelimit-reset'))
      await sleep(Math.min(Number.isFinite(waitSec) && waitSec > 0 ? waitSec : 30, 60) * 1000)
    }
  }
}

/**
 * Fetch GTFS feed list from Transitland API.
 *
 * Returns feed download URLs filtered by region. For 'global', returns
 * all feeds without bbox filtering. `only` narrows the result to those feed or
 * onestop ids, and realtime discovery to them with it.
 */
export async function fetchFeedList(
  region: string,
  apiKey: string,
  fetchFn: FetchFn = globalThis.fetch,
  only?: ReadonlySet<string>,
): Promise<GtfsFeedInfo[]> {
  fetchFn = retryingTransitlandLimits(fetchFn)
  const feeds: GtfsFeedInfo[] = []
  const records = new Map<string, any>()
  const seen = new Set<string>()
  const byOnestop = new Map<string, any>()
  const add = (feed: any, url: string) => {
    const feedId = String(feed.id || feed.onestop_id || `feed_${feeds.length}`)
    if (seen.has(feedId)) return
    seen.add(feedId)
    const onestopId = String(feed.onestop_id || '')
    feeds.push({
      feedId,
      onestopId,
      name: String(feed.name || feed.onestop_id || ''),
      url,
      region,
      license: parseTransitlandLicense(feed),
      version: parseFeedVersion(feed),
    })
    records.set(feedId, feed)
    byOnestop.set(onestopId, feed)
  }

  // One query per bbox cell: global (null bbox) is a single unfiltered sweep;
  // a small region is a single call over its own bbox; a continent is tiled.
  const bbox = resolveGtfsBbox(region)
  const cells: (string | null)[] =
    bbox === null ? [null] : bbox.split(BOX_SEPARATOR).flatMap(bboxCells)

  for (const cell of cells) {
    let nextUrl: string | null = buildFeedListUrl(apiKey, cell)

    while (nextUrl) {
      const response = await fetchFn(nextUrl)
      if (!response.ok) {
        throw new Error(`Transitland API returned ${response.status}: ${await response.text()}`)
      }

      const data = await response.json() as any
      for (const feed of data.feeds || []) {
        // Only include GTFS feeds with a download URL
        const spec = feed.spec || ''
        if (spec !== 'gtfs' && spec !== 'GTFS') continue

        const url = feed.urls?.static_current
        if (!url) continue

        // A feed straddling two cells is returned by both; add() dedups by id.
        add(feed, url)
      }

      // Handle pagination
      nextUrl = data.meta?.next ? data.meta.next : null
    }
  }

  // The bbox search finds a feed only through its active version, and some
  // agencies' own feeds have none: the Bay Area lists only 511's keyed
  // aggregate, never BART, Caltrain or VTA. Their operators still name them.
  for (const cell of cells) {
    let nextUrl: string | null = buildOperatorListUrl(apiKey, cell)
    while (nextUrl) {
      const data: any = await fetchFn(nextUrl).then(r => (r.ok ? r.json() : null)).catch(() => null)
      if (!data) break
      for (const operator of data.operators || []) {
        const own = ((operator.feeds || []) as any[]).filter(f => String(f.spec).toLowerCase() === 'gtfs')
        if (own.some(f => downloadable(byOnestop.get(f.onestop_id)))) continue
        for (const ref of own) {
          if (byOnestop.has(ref.onestop_id)) continue
          const record = await fetchFeedRecord(ref.onestop_id, apiKey, fetchFn)
          if (!record || !downloadable(record)) continue
          add(record, record.urls.static_current)
          break
        }
      }
      nextUrl = data.meta?.next ?? null
    }
  }

  // Narrowed only now: an alternate is a sibling the region did not list, so
  // `listed` has to hold every feed in it.
  const listed = new Set(feeds.map(f => f.onestopId))
  const wanted = only ? feeds.filter(f => only.has(f.feedId) || only.has(f.onestopId)) : feeds

  console.log(`Discovering GTFS-RT feeds for ${wanted.length} static feeds...`)
  const rtRecords: RtRecordCache = new Map()
  const BATCH_SIZE = 10
  for (let i = 0; i < wanted.length; i += BATCH_SIZE) {
    await Promise.allSettled(
      wanted.slice(i, i + BATCH_SIZE).map(async feed => {
        const record = records.get(feed.feedId)
        if (!record?.onestop_id) return
        const { rtUrls, siblingStaticIds } = await realtimeForStaticRecord(record, apiKey, fetchFn, rtRecords)
        if (!rtUrls.length) return
        feed.rtUrls = rtUrls
        const alternates = await alternateStaticUrls(
          siblingStaticIds.filter(id => !listed.has(id)),
          apiKey,
          fetchFn,
          rtRecords,
        )
        if (alternates.length) feed.alternateUrls = alternates
      }),
    )
  }

  return wanted
}

/**
 * Secrets for realtime feeds that require one, keyed by the RT feed's onestop
 * id: `GTFS_RT_CREDENTIALS={"f-mta~nyc~rt~bustime":"…"}`.
 */
function rtCredentials(): Record<string, string> {
  const raw = envRaw('GTFS_RT_CREDENTIALS')
  if (!raw) return {}
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' ? parsed : {}
  } catch {
    console.warn('[config] GTFS_RT_CREDENTIALS is not a JSON object; ignoring it')
    return {}
  }
}

/**
 * Pull the realtime URLs off a Transitland feed record.
 *
 * A feed's authorization applies to all of its URLs, so it is copied onto each
 * one — the RT fetchers get a URL and its headers together rather than having
 * to carry the feed around.
 */
function extractRtUrls(feed: any): GtfsRtUrl[] {
  const urls = feed?.urls || {}
  const auth = feed?.authorization || {}
  // Transitland names the parameter but never publishes the secret.
  const secret = auth.param_value || rtCredentials()[feed?.onestop_id] || ''

  const headers: Record<string, string> = {}
  if (auth.type === 'header' && auth.param_name) {
    headers[auth.param_name] = secret
  }

  /** Query-param auth is baked into the URL — the RT fetchers only carry headers. */
  const withAuth = (url: string): string => {
    if (auth.type !== 'query_param' || !auth.param_name || !secret) return url
    const separator = url.includes('?') ? '&' : '?'
    return `${url}${separator}${encodeURIComponent(auth.param_name)}=${encodeURIComponent(secret)}`
  }

  const KINDS: Array<[string, RtUrlType]> = [
    ['realtime_trip_updates', 'tripUpdates'],
    ['realtime_vehicle_positions', 'vehiclePositions'],
    ['realtime_alerts', 'alerts'],
  ]

  const rtUrls: GtfsRtUrl[] = []
  for (const [key, type] of KINDS) {
    const url = urls[key]
    if (!url) continue
    const entry: GtfsRtUrl = { url: withAuth(url), type }
    if (Object.keys(headers).length) entry.headers = headers
    rtUrls.push(entry)
  }
  return rtUrls
}

function buildOperatorListUrl(apiKey: string, bbox: string | null): string {
  const params = new URLSearchParams({ apikey: apiKey, limit: '100' })
  if (bbox) params.set('bbox', bbox)
  return `https://transit.land/api/v2/rest/operators?${params}`
}

/** A static feed the import can fetch: it has a URL and needs no key. */
const downloadable = (feed: any): boolean => !!feed?.urls?.static_current && !feed.authorization?.type

function buildFeedListUrl(apiKey: string, bbox: string | null): string {
  const base = 'https://transit.land/api/v2/rest/feeds'
  const params = new URLSearchParams({
    apikey: apiKey,
    spec: 'gtfs',
    limit: '100',
  })

  if (bbox) {
    params.set('bbox', bbox)
  }

  return `${base}?${params}`
}

// Transitland rejects a feed-list query whose bbox is too large with
// `500 {"error":"bbox too large"}`. The continental US (~1,534 deg²) trips it;
// North Carolina (~25 deg²) does not. Rather than guess the exact server limit,
// tile any bbox above a conservative threshold into cells and union the results.
// A feed whose geometry straddles a cell edge comes back in both cells, so
// fetchFeedList dedups by feed id.
const GTFS_BBOX_MAX_DEG2 = 90
const GTFS_BBOX_TILE_DEG = 8

/**
 * Split a "w,s,e,n" bbox into a list of sub-bboxes small enough for Transitland.
 * Returns the bbox unchanged (single element) when it is already under the
 * area threshold — so state- and metro-sized regions make exactly one call,
 * as before.
 */
export function bboxCells(bbox: string): string[] {
  const [w, s, e, n] = bbox.split(',').map((v) => Number(v.trim()))
  if ((e - w) * (n - s) <= GTFS_BBOX_MAX_DEG2) return [bbox]

  const cells: string[] = []
  for (let x = w; x < e; x += GTFS_BBOX_TILE_DEG) {
    for (let y = s; y < n; y += GTFS_BBOX_TILE_DEG) {
      const ce = Math.min(x + GTFS_BBOX_TILE_DEG, e)
      const cn = Math.min(y + GTFS_BBOX_TILE_DEG, n)
      cells.push([x, y, ce, cn].join(','))
    }
  }
  return cells
}

// ── RT URL discovery for existing feeds ─────────────────────────────

/**
 * Discover GTFS-RT URLs for feeds already in the database that have none,
 * keeping only those that serve the feed's imported routes.
 */
export async function discoverRtUrls(
  feedId?: string,
  apiKey?: string,
  fetchFn: FetchFn = globalThis.fetch,
  onProgress?: (checked: number, total: number, feedId: string, found: boolean) => void,
  dryRun: boolean = false,
): Promise<{ checked: number; updated: number; errors: number }> {
  const key = apiKey || process.env.TRANSITLAND_API_KEY
  if (!key) throw new Error('TRANSITLAND_API_KEY is required')
  fetchFn = retryingTransitlandLimits(fetchFn)

  // Get feeds that need RT URL discovery
  const result = await db.execute(sql`
    SELECT feed_id, onestop_id
    FROM gtfs_feeds
    WHERE onestop_id IS NOT NULL
      AND (rt_urls IS NULL OR rt_urls = '[]'::jsonb)
      ${feedId ? sql`AND feed_id = ${feedId}` : sql.empty()}
    ORDER BY feed_id
  `)

  const feeds = result as unknown as Array<{ feed_id: string; onestop_id: string }>
  let checked = 0
  let updated = 0
  let errors = 0

  for (const feed of feeds) {
    try {
      const discovered = await resolveRtUrlsForFeed(feed.onestop_id, key, fetchFn)
      const { kept: rtUrls } = discovered.length
        ? await selectRtUrls(discovered, await importedRouteIds(feed.feed_id), fetchFn)
        : { kept: discovered }
      checked++

      if (rtUrls.length > 0) {
        if (!dryRun) {
          await db
            .update(gtfsFeeds)
            .set({ rtUrls })
            .where(eq(gtfsFeeds.feedId, feed.feed_id))
        }
        updated++
      }

      onProgress?.(checked, feeds.length, feed.feed_id, rtUrls.length > 0)

      // Rate limiting: 200ms between Transitland API calls
      if (checked < feeds.length) {
        await new Promise(r => setTimeout(r, 200))
      }
    } catch (err) {
      errors++
      checked++
      console.error(
        `[RT Discovery] Error for feed ${feed.feed_id}:`,
        err instanceof Error ? err.message : err,
      )
      onProgress?.(checked, feeds.length, feed.feed_id, false)
    }
  }

  return { checked, updated, errors }
}

async function importedRouteIds(feedId: string): Promise<Set<string>> {
  const rows = await db
    .select({ routeId: gtfsRoutes.routeId })
    .from(gtfsRoutes)
    .where(eq(gtfsRoutes.feedId, feedId))
  return new Set(rows.map(r => r.routeId))
}

/**
 * A Transitland onestop id, e.g. `f-dr5r-nyctsubway` — as opposed to the
 * numeric feed id (`"886"`) the same API also accepts.
 *
 * Which one `gtfs_feeds.onestop_id` holds has changed over time: older rows
 * carry the numeric id, rows written by the current importer carry the real
 * onestop id. Discovery has to cope with both, and telling them apart on shape
 * is reliable — onestop ids always lead with a single-letter type tag.
 */
const ONESTOP_ID = /^[a-z]-/i

/** Feed records by onestop id, shared across one discovery run. */
type RtRecordCache = Map<string, Promise<any | null>>

/** Fetch one Transitland feed record by onestop id. */
export function fetchFeedRecord(
  onestopId: string,
  apiKey: string,
  fetchFn: FetchFn,
  cache: RtRecordCache = new Map(),
): Promise<any | null> {
  const cached = cache.get(onestopId)
  if (cached) return cached
  const url = `https://transit.land/api/v2/rest/feeds?apikey=${apiKey}&onestop_id=${encodeURIComponent(onestopId)}&limit=1`
  const record = fetchFn(url)
    .then(async response => (response.ok ? ((await response.json()) as any).feeds?.[0] ?? null : null))
    .catch(() => null)
  cache.set(onestopId, record)
  return record
}

/** The feed-record query for a stored `onestop_id`, whichever shape it holds. */
function feedLookupUrl(feedRef: string, apiKey: string): string {
  return ONESTOP_ID.test(feedRef)
    ? `https://transit.land/api/v2/rest/feeds?apikey=${apiKey}&onestop_id=${encodeURIComponent(feedRef)}&limit=1`
    : `https://transit.land/api/v2/rest/feeds?apikey=${apiKey}&id=${encodeURIComponent(feedRef)}&limit=1`
}

// ── Licence refresh for existing feeds ──────────────────────────────

/**
 * Re-read every stored feed's licence from Transitland.
 *
 * The import records licences as it discovers feeds, but rows written before
 * it did, and terms an agency changes later, need a pass of their own. A feed
 * Transitland no longer answers for keeps what it had.
 */
export async function refreshFeedLicenses(
  apiKey?: string,
  fetchFn: FetchFn = globalThis.fetch,
  log: (line: string) => void = console.log,
): Promise<{ checked: number; updated: number; missing: number; errors: number }> {
  const key = apiKey || process.env.TRANSITLAND_API_KEY
  if (!key) throw new Error('TRANSITLAND_API_KEY is required')
  fetchFn = retryingTransitlandLimits(fetchFn)

  const feeds = (await db.execute(sql`
    SELECT feed_id, onestop_id FROM gtfs_feeds
    WHERE onestop_id IS NOT NULL AND onestop_id <> ''
    ORDER BY feed_id
  `)) as unknown as Array<{ feed_id: string; onestop_id: string }>

  let checked = 0
  let updated = 0
  let missing = 0
  let errors = 0
  for (const feed of feeds) {
    checked++
    try {
      const response = await fetchFn(feedLookupUrl(feed.onestop_id, key))
      if (!response.ok) throw new Error(`Transitland returned ${response.status}`)
      const record = ((await response.json()) as any).feeds?.[0]
      if (!record) {
        missing++
        continue
      }
      const license = parseTransitlandLicense(record)
      await db
        .update(gtfsFeeds)
        .set({ ...licenseColumns(license), licenseFetchedAt: new Date() })
        .where(eq(gtfsFeeds.feedId, feed.feed_id))
      updated++
      log(`  ${feed.feed_id} (${feed.onestop_id}): ${describeLicense(license)}`)
    } catch (err) {
      errors++
      log(`  ✗ ${feed.feed_id}: ${err instanceof Error ? err.message : err}`)
    }
  }
  return { checked, updated, missing, errors }
}

function describeLicense(license: FeedLicense | null): string {
  if (!license) return 'no licence on record'
  const name = license.spdxIdentifier ?? license.url ?? 'custom licence'
  return `${name}, commercial ${license.commercialUseAllowed ?? 'unknown'}, redistribution ${license.redistributionAllowed ?? 'unknown'}`
}

/**
 * Resolve RT URLs for a static feed, by numeric feed ID or onestop ID.
 *
 * The linkage between a static feed and its realtime counterparts runs through
 * the **operator**, not through the feed's id. An earlier version derived
 * `{onestopId}~rt` and it does hold for some agencies — but MTA's realtime
 * feeds are named `f-mta~nyc~rt~subway~a~c~e` and the like, which bears no
 * derivable relationship to the static `f-dr5r-nyctsubway`. Deriving the id
 * found nothing for the largest transit system in the country, and reported
 * success while doing it.
 *
 * So: ask which operator runs this feed, then take every GTFS-RT feed that
 * operator publishes. One agency's realtime data is often split across many
 * feeds — MTA New York City Transit has ten, one per subway line group plus
 * bus and alerts — and all of them belong to the static feed we started from.
 *
 * Falls back to the feed's own `realtime_*` URLs, and then to the legacy
 * `{onestopId}~rt` companion, for agencies catalogued either of those ways.
 */
export async function resolveRtUrlsForFeed(
  feedRef: string,
  apiKey: string,
  fetchFn: FetchFn = globalThis.fetch,
): Promise<GtfsRtUrl[]> {
  // Step 1: Resolve to the static feed's own record and onestop id.
  const feedResponse = await fetchFn(feedLookupUrl(feedRef, apiKey))
  if (!feedResponse.ok) return []

  const feedData = await feedResponse.json() as any
  const staticFeed = feedData.feeds?.[0]
  if (!staticFeed?.onestop_id) return []

  return (await realtimeForStaticRecord(staticFeed, apiKey, fetchFn)).rtUrls
}

/**
 * Realtime URLs for a static feed whose Transitland record is in hand, and the
 * operator's other static feeds, which the same listing names.
 */
async function realtimeForStaticRecord(
  staticFeed: any,
  apiKey: string,
  fetchFn: FetchFn,
  cache: RtRecordCache = new Map(),
): Promise<{ rtUrls: GtfsRtUrl[]; siblingStaticIds: string[] }> {
  const onestopId = staticFeed.onestop_id as string
  const siblings = new Set<string>()
  const result = (rtUrls: GtfsRtUrl[]) => ({ rtUrls, siblingStaticIds: [...siblings] })

  // Step 2: The operator that runs this feed lists its realtime feeds.
  const operatorUrl = `https://transit.land/api/v2/rest/operators?apikey=${apiKey}&feed_onestop_id=${encodeURIComponent(onestopId)}&limit=10`
  const operatorResponse = await fetchFn(operatorUrl)

  if (operatorResponse.ok) {
    const operatorData = await operatorResponse.json() as any
    const rtIds = new Set<string>()
    for (const operator of operatorData.operators ?? []) {
      for (const feed of operator.feeds ?? []) {
        if (!feed?.onestop_id) continue
        if (feed.spec === 'GTFS_RT') rtIds.add(feed.onestop_id)
        else if (feed.spec === 'GTFS' && feed.onestop_id !== onestopId) siblings.add(feed.onestop_id)
      }
    }

    // The operator listing carries ids only, so each record is fetched for its
    // URLs and authorization.
    const found: GtfsRtUrl[] = []
    const seen = new Set<string>()
    for (const rtId of rtIds) {
      const record = await fetchFeedRecord(rtId, apiKey, fetchFn, cache)
      for (const entry of record ? extractRtUrls(record) : []) {
        if (seen.has(entry.url)) continue
        seen.add(entry.url)
        found.push(entry)
      }
    }
    if (found.length) return result(found)
  }

  // Step 3: Some feeds carry their realtime URLs inline.
  const own = extractRtUrls(staticFeed)
  if (own.length) return result(own)

  // Step 4: The older `{onestopId}~rt` companion record, still used by some.
  const rtFeed = await fetchFeedRecord(`${onestopId}~rt`, apiKey, fetchFn, cache)
  return result(rtFeed ? extractRtUrls(rtFeed) : [])
}

/**
 * Current static downloads for an operator's other GTFS feeds.
 *
 * Transitland keeps some feeds out of its regional queries — an agency's
 * hourly "supplemented" build of the same schedule, say — while the operator
 * listing still names them. Which of them is worth importing is not decided
 * here; the import measures each against the realtime feed.
 */
async function alternateStaticUrls(
  onestopIds: string[],
  apiKey: string,
  fetchFn: FetchFn,
  cache: RtRecordCache,
): Promise<string[]> {
  const urls: string[] = []
  for (const id of onestopIds) {
    const record = await fetchFeedRecord(id, apiKey, fetchFn, cache)
    const url = record?.urls?.static_current
    if (url && String(record.spec).toLowerCase() === 'gtfs') urls.push(url)
  }
  return urls
}

// ── GTFS ZIP parsing ────────────────────────────────────────────────

/**
 * How every GTFS table is read. `bom` matters: plenty of feeds are written by
 * Windows tools that open each file with a UTF-8 byte-order mark, and without
 * it the first column's key is "\ufefftrip_id", so every row reads as having
 * no trip_id. That made 122 US feeds look like timetables with no trips.
 * `relax_quotes` reads a stray quote mark inside an unquoted field (`NEGTL "`)
 * as text; strict parsing rejected the whole feed. `record_delimiter` takes
 * every line ending: csv-parse otherwise detects one from the first line, and
 * MARC's one bare `\n` in a `\r\n` trips.txt merged two trips into one.
 */
const GTFS_CSV = {
  bom: true,
  record_delimiter: ['\r\n', '\n', '\r'],
  columns: true,
  skip_empty_lines: true,
  trim: true,
  relax_column_count: true,
  relax_quotes: true,
} as const

/**
 * Some feeds write a quote inside a quoted field without doubling it
 * (`"Rt. 30 at King"s"`), which no strict CSV parser accepts. Retry those with
 * every quote that cannot close its field doubled.
 */
function parseGtfsCsv(content: string): GtfsRecord[] {
  try {
    return parse<GtfsRecord>(content, GTFS_CSV)
  } catch (err) {
    if ((err as { code?: string }).code !== 'CSV_NON_TRIMABLE_CHAR_AFTER_CLOSING_QUOTE') throw err
    return parse<GtfsRecord>(repairStrayQuotes(content), GTFS_CSV)
  }
}

export function repairStrayQuotes(content: string): string {
  let out = ''
  let quoted = false
  for (let i = 0; i < content.length; i++) {
    const c = content[i]
    if (!quoted) {
      const prev = content[i - 1]
      if (c === '"' && (prev === undefined || prev === ',' || prev === '\n')) quoted = true
      out += c
      continue
    }
    if (c !== '"') {
      out += c
      continue
    }
    if (content[i + 1] === '"') {
      out += '""'
      i++
      continue
    }
    let j = i + 1
    while (content[j] === ' ' || content[j] === '\t') j++
    const next = content[j]
    if (next === undefined || next === ',' || next === '\n' || next === '\r') {
      quoted = false
      out += c
    } else {
      out += '""'
    }
  }
  return out
}

/**
 * Parse stops.txt from a GTFS ZIP buffer.
 * Returns an array of stop records ready for DB insert.
 */
export function parseStops(
  csvContent: string,
  feedId: string,
): Array<{
  stopId: string
  feedId: string
  stopName: string
  stopCode: string | null
  stopLat: number
  stopLon: number
  locationType: number
  parentStation: string | null
  wheelchairBoarding: number
  platformCode: string | null
}> {
  const records = parseGtfsCsv(csvContent)

  return records
    .filter((r: any) => r.stop_lat && r.stop_lon)
    .map((r: any) => ({
      stopId: r.stop_id,
      feedId,
      stopName: r.stop_name || null,
      stopCode: r.stop_code || null,
      stopLat: parseFloat(r.stop_lat),
      stopLon: parseFloat(r.stop_lon),
      locationType: parseInt(r.location_type || '0', 10) || 0,
      parentStation: r.parent_station || null,
      wheelchairBoarding: parseInt(r.wheelchair_boarding || '0', 10) || 0,
      platformCode: r.platform_code || null,
    }))
}

/**
 * Parse routes.txt from a GTFS ZIP buffer.
 */
export function parseRoutes(
  csvContent: string,
  feedId: string,
  agencyMap: Map<string, string>,
): Array<{
  routeId: string
  feedId: string
  agencyId: string | null
  agencyName: string | null
  routeShortName: string | null
  routeLongName: string | null
  routeType: number
  routeColor: string | null
  routeTextColor: string | null
  routeUrl: string | null
}> {
  const records = parseGtfsCsv(csvContent)

  return records.map((r: any) => ({
    routeId: r.route_id,
    feedId,
    agencyId: r.agency_id || null,
    agencyName: agencyMap.get(r.agency_id || '') || null,
    routeShortName: r.route_short_name || null,
    routeLongName: r.route_long_name || null,
    // NOT `|| 3`: route_type 0 is tram, and 0 is falsy, so every tram and
    // streetcar route in every feed imported as a bus. Only a genuinely
    // missing or unparseable value falls back.
    routeType: Number.isFinite(parseInt(r.route_type, 10)) ? parseInt(r.route_type, 10) : 3,
    routeColor: r.route_color || null,
    routeTextColor: r.route_text_color || null,
    routeUrl: r.route_url || null,
  }))
}

/**
 * Parse agency.txt to build agency_id → agency_name map.
 */
export function parseAgencies(csvContent: string): Map<string, string> {
  const records = parseGtfsCsv(csvContent)

  const map = new Map<string, string>()
  for (const r of records) {
    map.set(r.agency_id || '', r.agency_name || '')
  }
  return map
}

/**
 * Parse trips.txt and stop_times.txt to derive stop→route associations.
 *
 * Returns unique (stop_id, route_id) pairs. This is done by:
 * 1. Building a trip_id → route_id map from trips.txt
 * 2. For each stop_time, looking up the route_id via trip_id
 * 3. Collecting unique (stop_id, route_id) pairs
 */
type GtfsRecord = Record<string, string>

/** Parse a GTFS CSV file into row records. */
export function parseGtfsRecords(content: string): GtfsRecord[] {
  return parseGtfsCsv(content)
}

/** Split one CSV record that contains quotes: commas inside quotes, "" for a quote. */
function splitQuotedCsvLine(line: string): string[] {
  const cells: string[] = []
  let field = ''
  let quoted = false
  for (let i = 0; i < line.length; i++) {
    const c = line[i]
    if (quoted) {
      if (c === '"') {
        if (line[i + 1] === '"') { field += '"'; i++ } else quoted = false
      } else field += c
    } else if (c === '"') quoted = true
    else if (c === ',') { cells.push(field); field = '' }
    else field += c
  }
  cells.push(field)
  return cells
}

/** Each trip's stops, in file order, from stop_times.txt: all either deriver reads. */
export type StopTimesByTrip = Map<string, Array<{ seq: number; stopId: string }>>

/**
 * Group stop_times.txt by trip without building a record per row.
 *
 * stop_times is most of a feed: 5.9 million rows in one 69 MB zip. Parsed into
 * an object per row it cost about 3 GB, and the US import was OOM-killed on
 * New York's bus feeds. Read a record at a time instead, keeping only trip_id,
 * stop_id and stop_sequence. Rows without a trip or a stop (GTFS-Flex rows
 * point at a location_id instead) carry nothing either deriver can use.
 */
export function groupStopTimes(content: string | GtfsRecord[] | StopTimesByTrip): StopTimesByTrip {
  if (content instanceof Map) return content
  const byTrip: StopTimesByTrip = new Map()
  const add = (tripId: string | undefined, stopId: string | undefined, rawSeq: string | undefined) => {
    if (!tripId || !stopId) return
    let arr = byTrip.get(tripId)
    if (!arr) byTrip.set(tripId, (arr = []))
    const seq = parseInt(rawSeq ?? '', 10)
    arr.push({ seq: Number.isNaN(seq) ? arr.length : seq, stopId })
  }
  if (Array.isArray(content)) {
    for (const st of content) add(st.trip_id, st.stop_id, st.stop_sequence)
    return byTrip
  }

  // Line by line, slicing fields rather than building them: stop_times is
  // mostly unquoted, and a quote-aware split is only needed where a line has
  // one. Stop ids repeat on every trip, so each is kept once.
  const interned = new Map<string, string>()
  const intern = (v: string) => {
    let hit = interned.get(v)
    if (hit === undefined) interned.set(v, (hit = v))
    return hit
  }
  let pos = content.charCodeAt(0) === 0xfeff ? 1 : 0
  const nextLine = (): string | null => {
    if (pos >= content.length) return null
    let end = content.indexOf('\n', pos)
    if (end === -1) end = content.length
    let line = content.slice(pos, end)
    pos = end + 1
    // A quoted field can hold a newline: keep reading until quotes balance.
    while ((line.split('"').length - 1) % 2 === 1 && pos < content.length) {
      let next = content.indexOf('\n', pos)
      if (next === -1) next = content.length
      line += '\n' + content.slice(pos, next)
      pos = next + 1
    }
    return line.endsWith('\r') ? line.slice(0, -1) : line
  }
  const cellsOf = (line: string): string[] =>
    (line.includes('"') ? splitQuotedCsvLine(line) : line.split(',')).map(c => c.trim())

  const headerLine = nextLine()
  if (headerLine == null) return byTrip
  const header = cellsOf(headerLine)
  const iTrip = header.indexOf('trip_id')
  const iStop = header.indexOf('stop_id')
  const iSeq = header.indexOf('stop_sequence')
  if (iTrip === -1 || iStop === -1) return byTrip
  for (let line = nextLine(); line != null; line = nextLine()) {
    if (!line) continue
    const cells = cellsOf(line)
    const stopId = cells[iStop]
    add(cells[iTrip], stopId ? intern(stopId) : stopId, iSeq === -1 ? undefined : cells[iSeq])
  }
  return byTrip
}

/** Accept either raw CSV text or already-parsed records, so the importer can
 *  parse a large file (stop_times.txt) once and feed both derivers. */
function asRecords(content: string | GtfsRecord[]): GtfsRecord[] {
  return typeof content === 'string' ? parseGtfsRecords(content) : content
}

export function deriveStopRoutes(
  tripsContent: string | GtfsRecord[],
  stopTimesContent: string | GtfsRecord[] | StopTimesByTrip,
  feedId: string,
): Array<{ feedId: string; stopId: string; routeId: string }> {
  // Build trip → route map
  const trips = asRecords(tripsContent)

  const tripToRoute = new Map<string, string>()
  for (const trip of trips) {
    tripToRoute.set(trip.trip_id, trip.route_id)
  }

  // Scan stop_times for unique (stop_id, route_id) pairs
  const seen = new Set<string>()
  const result: Array<{ feedId: string; stopId: string; routeId: string }> = []

  for (const [tripId, stops] of groupStopTimes(stopTimesContent)) {
    const routeId = tripToRoute.get(tripId)
    if (!routeId) continue
    for (const { stopId } of stops) {
      const key = `${stopId}|${routeId}`
      if (seen.has(key)) continue
      seen.add(key)
      result.push({ feedId, stopId, routeId })
    }
  }

  return result
}

/**
 * Build a stop_id → normalised-station-id map from stops.txt.
 *
 * Normalised id = parent_station when the stop is a platform, else the stop
 * itself. Collapses platform-vs-station granularity so a subway leg (which
 * boards/alights a parent station) matches the platform ids in stop_times.
 */
export function parseStopParents(stopsContent: string): Map<string, string> {
  const records = parseGtfsCsv(stopsContent)
  const map = new Map<string, string>()
  for (const r of records) {
    if (!r.stop_id) continue
    const parent = (r.parent_station || '').trim()
    map.set(r.stop_id, parent || r.stop_id)
  }
  return map
}

/**
 * Derive distinct trip patterns from trips.txt + stop_times.txt.
 *
 * One row per unique (route, direction, ordered station sequence). Stop ids are
 * normalised to their parent station via `stopParent` and the sequence is
 * stored comma-bounded (",a,b,c,") so a leg's board→alight run is a plain
 * substring match — see db.ts. Many trips collapse to a handful of patterns per
 * route, so the output is small even though stop_times is large.
 */
export function deriveTripPatterns(
  tripsContent: string | GtfsRecord[],
  stopTimesContent: string | GtfsRecord[] | StopTimesByTrip,
  stopParent: Map<string, string>,
  feedId: string,
): Array<{
  feedId: string
  routeId: string
  directionId: number | null
  stopSeq: string
  tripCount: number
}> {
  const trips = asRecords(tripsContent)
  const tripMeta = new Map<string, { routeId: string; directionId: number | null }>()
  for (const t of trips) {
    if (!t.trip_id || !t.route_id) continue
    const rawDir = t.direction_id
    const dir = rawDir != null && rawDir !== '' ? parseInt(rawDir, 10) : NaN
    tripMeta.set(t.trip_id, {
      routeId: t.route_id,
      directionId: Number.isNaN(dir) ? null : dir,
    })
  }

  // Group stop_times by trip; ordered by stop_sequence below.
  const byTrip = groupStopTimes(stopTimesContent)

  // One normalised, comma-bounded sequence per trip, collapsed to a pattern per
  // distinct sequence. How MANY trips collapsed into each is kept: it is the
  // only thing separating a route's service from the reroutes filed in the same
  // feed, which are identical in every other respect. The R carries seven stops
  // it reaches on one trip out of 735.
  const byPattern = new Map<
    string,
    { feedId: string; routeId: string; directionId: number | null; stopSeq: string; tripCount: number }
  >()
  for (const [tripId, stops] of byTrip) {
    const meta = tripMeta.get(tripId)
    if (!meta) continue
    stops.sort((a, b) => a.seq - b.seq)
    const norm: string[] = []
    for (const s of stops) {
      const n = stopParent.get(s.stopId) ?? s.stopId
      if (norm[norm.length - 1] !== n) norm.push(n) // drop consecutive dups
    }
    // The comma-delimited scheme is ambiguous if a station id itself contains a
    // comma; skip such (vanishingly rare) ids rather than emit a pattern that
    // could false-match. The request side guards symmetrically.
    if (norm.length < 2 || norm.some((n) => n.includes(','))) continue
    const stopSeq = `,${norm.join(',')},`
    const key = `${meta.routeId}|${meta.directionId ?? ''}|${stopSeq}`
    const existing = byPattern.get(key)
    if (existing) existing.tripCount++
    else
      byPattern.set(key, {
        feedId,
        routeId: meta.routeId,
        directionId: meta.directionId,
        stopSeq,
        tripCount: 1,
      })
  }
  return [...byPattern.values()]
}

/**
 * Parse shapes.txt from a GTFS feed into shape coordinate arrays.
 *
 * Returns a Map of shape_id → [[lng, lat], ...] ordered by
 * shape_pt_sequence. The coordinates use [lng, lat] order to match
 * GeoJSON convention and Mapbox/Leaflet expectations.
 */
export function parseShapes(
  csvContent: string,
): Map<string, [number, number][]> {
  const records = parseGtfsCsv(csvContent)

  // Group points by shape_id, then sort by sequence
  const raw = new Map<string, Array<{ seq: number; lat: number; lng: number }>>()
  for (const row of records) {
    const id = row.shape_id
    const lat = parseFloat(row.shape_pt_lat)
    const lng = parseFloat(row.shape_pt_lon)
    const seq = parseInt(row.shape_pt_sequence, 10)
    if (!id || isNaN(lat) || isNaN(lng) || isNaN(seq)) continue

    if (!raw.has(id)) raw.set(id, [])
    raw.get(id)!.push({ seq, lat, lng })
  }

  const result = new Map<string, [number, number][]>()
  for (const [id, points] of raw) {
    points.sort((a, b) => a.seq - b.seq)
    result.set(id, points.map(p => [p.lng, p.lat]))
  }

  return result
}

/**
 * Derive route → shape_id mapping from trips.txt.
 *
 * For each route, picks the shape_id that appears on the most trips.
 * This gives the "canonical" shape for display purposes.
 */
export function deriveRouteShapes(
  tripsContent: string,
): Map<string, string> {
  const records = parseGtfsCsv(tripsContent)

  // Count shape_id occurrences per route_id
  const routeShapeCounts = new Map<string, Map<string, number>>()
  for (const row of records) {
    const routeId = row.route_id
    const shapeId = row.shape_id
    if (!routeId || !shapeId) continue

    if (!routeShapeCounts.has(routeId)) {
      routeShapeCounts.set(routeId, new Map())
    }
    const counts = routeShapeCounts.get(routeId)!
    counts.set(shapeId, (counts.get(shapeId) || 0) + 1)
  }

  // Pick the most common shape per route
  const result = new Map<string, string>()
  for (const [routeId, counts] of routeShapeCounts) {
    let bestShape = ''
    let bestCount = 0
    for (const [shapeId, count] of counts) {
      if (count > bestCount) {
        bestShape = shapeId
        bestCount = count
      }
    }
    if (bestShape) result.set(routeId, bestShape)
  }

  return result
}

/**
 * Derive route → bikes_allowed mapping from trips.txt.
 *
 * GTFS spec: bikes_allowed per trip: 0/empty=unknown, 1=allowed, 2=not allowed.
 * We aggregate to per-route:
 *   - If ANY trip on the route has bikes_allowed=1 → route gets 1
 *   - If ALL trips have bikes_allowed=1 → route gets 2
 *   - Otherwise → 0 (unknown/not allowed)
 */
export function deriveBikesAllowed(
  tripsContent: string,
): Map<string, number> {
  const records = parseGtfsCsv(tripsContent)

  // Track per-route: total trips, trips with bikes_allowed=1
  const routeStats = new Map<string, { total: number; allowed: number }>()
  for (const row of records) {
    const routeId = row.route_id
    if (!routeId) continue

    const stats = routeStats.get(routeId) ?? { total: 0, allowed: 0 }
    stats.total++
    if (String(row.bikes_allowed) === '1') stats.allowed++
    routeStats.set(routeId, stats)
  }

  const result = new Map<string, number>()
  for (const [routeId, stats] of routeStats) {
    if (stats.allowed === 0) {
      result.set(routeId, 0) // unknown or not allowed
    } else if (stats.allowed === stats.total) {
      result.set(routeId, 2) // all trips allow bikes
    } else {
      result.set(routeId, 1) // some trips allow bikes
    }
  }

  return result
}

/**
 * Import shape coordinate arrays into gtfs_shapes table.
 */
export async function importShapes(
  shapes: Map<string, [number, number][]>,
  feedId: string,
  writer: GtfsWriter = db,
): Promise<number> {
  if (shapes.size === 0) return 0

  // Clear existing shapes for this feed
  await writer.delete(gtfsShapes).where(eq(gtfsShapes.feedId, feedId))

  // Batch insert in chunks of 100 (shapes can be large)
  const entries = Array.from(shapes.entries())
  const chunkSize = 100
  let imported = 0

  for (let i = 0; i < entries.length; i += chunkSize) {
    const chunk = entries.slice(i, i + chunkSize)

    await writer
      .insert(gtfsShapes)
      .values(chunk.map(([shapeId, coordinates]) => ({ feedId, shapeId, coordinates })))
      .onConflictDoUpdate({
        target: [gtfsShapes.feedId, gtfsShapes.shapeId],
        set: { coordinates: sql`excluded.coordinates` },
      })
    imported += chunk.length
  }

  return imported
}

/**
 * Update gtfs_routes with the canonical shape_id for each route.
 */
export async function updateRouteShapes(
  routeShapes: Map<string, string>,
  feedId: string,
  writer: GtfsWriter = db,
): Promise<void> {
  for (const [routeId, shapeId] of routeShapes) {
    await writer
      .update(gtfsRoutes)
      .set({ shapeId })
      .where(and(eq(gtfsRoutes.feedId, feedId), eq(gtfsRoutes.routeId, routeId)))
  }
}

/**
 * Batch lookup bikes_allowed for a list of (feedId, routeId) pairs.
 * Returns a map of "feedId_routeId" → bikes_allowed (0/1/2).
 * Routes not found in the DB return 0 (unknown).
 */
export async function getBikesAllowed(
  routes: Array<{ feedId: string; routeId: string }>,
): Promise<Record<string, number>> {
  if (routes.length === 0) return {}

  const conditions = sql.join(
    routes.map(({ feedId, routeId }) => sql`(feed_id = ${feedId} AND route_id = ${routeId})`),
    sql` OR `,
  )

  const rows = await db.execute(sql`
    SELECT feed_id, route_id, bikes_allowed
    FROM gtfs_routes
    WHERE ${conditions}
  `)

  const result: Record<string, number> = {}
  // Default all requested routes to 0
  for (const { feedId, routeId } of routes) {
    result[`${feedId}_${routeId}`] = 0
  }
  // Fill in from DB
  for (const row of rows as any[]) {
    result[`${row.feed_id}_${row.route_id}`] = parseInt(row.bikes_allowed, 10) || 0
  }

  return result
}

/**
 * Update the bikes_allowed column on gtfs_routes for a given feed.
 */
export async function updateBikesAllowed(
  bikesAllowed: Map<string, number>,
  feedId: string,
  writer: GtfsWriter = db,
): Promise<void> {
  for (const [routeId, bikesAllowedValue] of bikesAllowed) {
    await writer
      .update(gtfsRoutes)
      .set({ bikesAllowed: bikesAllowedValue })
      .where(and(eq(gtfsRoutes.feedId, feedId), eq(gtfsRoutes.routeId, routeId)))
  }
}

/** The write operations shared by the database and a feed-import transaction. */
export type GtfsWriter = Pick<typeof db, 'insert' | 'update' | 'delete' | 'execute'>

// ── Database import ─────────────────────────────────────────────────

/**
 * Import parsed stops into the gtfs_stops table.
 * Uses UPSERT to handle re-imports gracefully.
 */
export async function importStops(
  stops: ReturnType<typeof parseStops>,
  writer: GtfsWriter = db,
): Promise<number> {
  if (stops.length === 0) return 0

  // Batch insert in chunks of 500
  const BATCH_SIZE = 500
  let imported = 0

  for (let i = 0; i < stops.length; i += BATCH_SIZE) {
    const batch = stops.slice(i, i + BATCH_SIZE)

    const validBatch = batch.filter(s => s.stopId && s.feedId)
    if (validBatch.length === 0) continue

    await writer
      .insert(gtfsStops)
      .values(
        validBatch.map(s => ({
          stopId: s.stopId,
          feedId: s.feedId,
          stopName: s.stopName || null,
          stopCode: s.stopCode || null,
          stopLat: s.stopLat,
          stopLon: s.stopLon,
          locationType: s.locationType,
          parentStation: s.parentStation || null,
          wheelchairBoarding: s.wheelchairBoarding,
          platformCode: s.platformCode || null,
          geom: sql`ST_SetSRID(ST_MakePoint(${s.stopLon}, ${s.stopLat}), 4326)`,
        })),
      )
      .onConflictDoUpdate({
        target: [gtfsStops.feedId, gtfsStops.stopId],
        set: {
          stopName: sql`excluded.stop_name`,
          stopLat: sql`excluded.stop_lat`,
          stopLon: sql`excluded.stop_lon`,
          locationType: sql`excluded.location_type`,
          parentStation: sql`excluded.parent_station`,
          wheelchairBoarding: sql`excluded.wheelchair_boarding`,
          platformCode: sql`excluded.platform_code`,
          geom: sql`excluded.geom`,
        },
      })

    imported += validBatch.length
  }

  return imported
}

/**
 * Import parsed routes into the gtfs_routes table.
 */
export async function importRoutes(
  routes: ReturnType<typeof parseRoutes>,
  writer: GtfsWriter = db,
): Promise<number> {
  if (routes.length === 0) return 0

  const BATCH_SIZE = 500
  let imported = 0

  for (let i = 0; i < routes.length; i += BATCH_SIZE) {
    const batch = routes.slice(i, i + BATCH_SIZE)

    await writer
      .insert(gtfsRoutes)
      .values(
        batch.map(r => ({
          routeId: r.routeId,
          feedId: r.feedId,
          agencyId: r.agencyId,
          agencyName: r.agencyName,
          routeShortName: r.routeShortName,
          routeLongName: r.routeLongName,
          routeType: r.routeType,
          routeColor: r.routeColor,
          routeTextColor: r.routeTextColor,
          routeUrl: r.routeUrl,
        })),
      )
      .onConflictDoUpdate({
        target: [gtfsRoutes.feedId, gtfsRoutes.routeId],
        set: {
          agencyId: sql`excluded.agency_id`,
          agencyName: sql`excluded.agency_name`,
          routeShortName: sql`excluded.route_short_name`,
          routeLongName: sql`excluded.route_long_name`,
          routeType: sql`excluded.route_type`,
          routeColor: sql`excluded.route_color`,
          routeTextColor: sql`excluded.route_text_color`,
          routeUrl: sql`excluded.route_url`,
        },
      })

    imported += batch.length
  }

  return imported
}

/**
 * Import stop→route associations.
 */
export async function importStopRoutes(
  associations: ReturnType<typeof deriveStopRoutes>,
  writer: GtfsWriter = db,
): Promise<number> {
  if (associations.length === 0) return 0

  const BATCH_SIZE = 500
  let imported = 0

  for (let i = 0; i < associations.length; i += BATCH_SIZE) {
    const batch = associations.slice(i, i + BATCH_SIZE)

    await writer
      .insert(gtfsStopRoutes)
      .values(batch.map(a => ({ feedId: a.feedId, stopId: a.stopId, routeId: a.routeId })))
      .onConflictDoNothing()

    imported += batch.length
  }

  return imported
}

/**
 * Set each route's representative point — the centroid of the stops it
 * serves — used by the transit search layer for proximity ranking. With a
 * feedId, recomputes that feed's routes (after an import); without one,
 * backfills only routes that have no centroid yet, so the startup call is
 * a no-op once populated.
 */
export async function updateRouteCentroids(feedId?: string, writer: GtfsWriter = db): Promise<void> {
  await writer.execute(sql`
    UPDATE gtfs_routes r SET centroid = sub.c
    FROM (
      SELECT sr.feed_id, sr.route_id, ST_Centroid(ST_Collect(s.geom)) AS c
      FROM gtfs_stop_routes sr
      JOIN gtfs_stops s ON s.feed_id = sr.feed_id AND s.stop_id = sr.stop_id
      ${feedId ? sql`WHERE sr.feed_id = ${feedId}` : sql``}
      GROUP BY sr.feed_id, sr.route_id
    ) sub
    WHERE r.feed_id = sub.feed_id AND r.route_id = sub.route_id
    ${feedId ? sql`` : sql`AND r.centroid IS NULL`}
  `)
}

/**
 * Import trip patterns for a feed, replacing its existing rows. The feed is
 * cleared FIRST and unconditionally — so re-deriving to zero patterns (corrupt
 * or degenerate feed) leaves no stale rows behind, making the backfill (which,
 * unlike the full import, doesn't call clearFeed) truly idempotent.
 */
export async function importTripPatterns(
  feedId: string,
  patterns: ReturnType<typeof deriveTripPatterns>,
  writer: GtfsWriter = db,
): Promise<number> {
  await writer.delete(gtfsTripPatterns).where(eq(gtfsTripPatterns.feedId, feedId))
  if (patterns.length === 0) return 0

  const BATCH_SIZE = 500
  let imported = 0
  for (let i = 0; i < patterns.length; i += BATCH_SIZE) {
    const batch = patterns.slice(i, i + BATCH_SIZE)

    await writer.insert(gtfsTripPatterns).values(
      batch.map(p => ({
        feedId: p.feedId,
        routeId: p.routeId,
        directionId: p.directionId ?? null,
        stopSeq: p.stopSeq,
        tripCount: p.tripCount,
      })),
    )

    imported += batch.length
  }

  return imported
}

/**
 * Parse transfers.txt — the agency's authoritative statement of which
 * stations connect inside one complex (e.g. Times Sq 1/2/3 ↔ N/Q/R/W)
 * and the minimum connection times.
 */
export function parseTransfers(
  csvContent: string,
  feedId: string,
): Array<{ feedId: string; fromStopId: string; toStopId: string; transferType: number; minTransferTime: number | null }> {
  const records = parseGtfsCsv(csvContent)
  const out: Array<{ feedId: string; fromStopId: string; toStopId: string; transferType: number; minTransferTime: number | null }> = []
  for (const r of records) {
    if (!r.from_stop_id || !r.to_stop_id) continue
    out.push({
      feedId,
      fromStopId: r.from_stop_id,
      toStopId: r.to_stop_id,
      transferType: parseInt(r.transfer_type || '0', 10) || 0,
      minTransferTime: r.min_transfer_time ? parseInt(r.min_transfer_time, 10) : null,
    })
  }
  return out
}

/**
 * Import agency transfers, replacing the feed's existing rows.
 */
export async function importTransfers(
  transfers: ReturnType<typeof parseTransfers>,
  writer: GtfsWriter = db,
): Promise<number> {
  if (transfers.length === 0) return 0
  await writer.delete(gtfsTransfers).where(eq(gtfsTransfers.feedId, transfers[0].feedId))

  const BATCH_SIZE = 500
  let imported = 0
  for (let i = 0; i < transfers.length; i += BATCH_SIZE) {
    const batch = transfers.slice(i, i + BATCH_SIZE)
    await writer
      .insert(gtfsTransfers)
      .values(
        batch.map(t => ({
          feedId: t.feedId,
          fromStopId: t.fromStopId,
          toStopId: t.toStopId,
          transferType: t.transferType,
          minTransferTime: t.minTransferTime ?? null,
        })),
      )
      .onConflictDoNothing()
    imported += batch.length
  }
  return imported
}

/**
 * What `gtfs_feeds` already holds for each feed, keyed by feed_id.
 *
 * `importFeedFile` calls `clearFeed`, which deletes the `gtfs_feeds` row
 * before `recordFeed` inserts a new one. `recordFeed`'s ON CONFLICT branch
 * therefore never runs during an import, and any column the caller does not
 * supply is lost rather than kept.
 *
 * `rt_urls` is the column that hurts. It is populated by
 * `import/backfill-rt-urls.ts`, not by the import, so a re-import blanked it
 * for every feed; the next `scripts/rebuild-motis.sh` regenerated config.yml
 * with no `rt:` section at all, `motis import` baked that in, and realtime
 * went dark across every feed with no error at any step. `onestop_id` has the
 * same problem in the `--skip-download` path, which knows only the zip's
 * filename and would otherwise overwrite the real onestop id with the numeric
 * feed id — the value the RT backfill and the trip_id rewrite both key on.
 *
 * Callers merge this over what they know before calling `importFeedFile`.
 */
export async function loadFeedIdentities(): Promise<Map<string, StoredFeedIdentity>> {
  const rows = await db
    .select({
      feedId: gtfsFeeds.feedId,
      onestopId: gtfsFeeds.onestopId,
      name: gtfsFeeds.name,
      url: gtfsFeeds.url,
      region: gtfsFeeds.region,
      rtUrls: gtfsFeeds.rtUrls,
      ...LICENSE_SELECT,
    })
    .from(gtfsFeeds)
  return new Map(rows.map(r => [r.feedId, {
    feedId: r.feedId,
    onestopId: r.onestopId,
    name: r.name,
    url: r.url,
    region: r.region,
    rtUrls: r.rtUrls,
    license: licenseFromColumns(r),
  }]))
}

const LICENSE_SELECT = {
  licenseSpdx: gtfsFeeds.licenseSpdx,
  licenseUrl: gtfsFeeds.licenseUrl,
  licenseUseWithoutAttribution: gtfsFeeds.licenseUseWithoutAttribution,
  licenseCreateDerivedProduct: gtfsFeeds.licenseCreateDerivedProduct,
  licenseRedistributionAllowed: gtfsFeeds.licenseRedistributionAllowed,
  licenseCommercialUseAllowed: gtfsFeeds.licenseCommercialUseAllowed,
  licenseShareAlikeOptional: gtfsFeeds.licenseShareAlikeOptional,
  licenseAttributionText: gtfsFeeds.licenseAttributionText,
  licenseAttributionInstructions: gtfsFeeds.licenseAttributionInstructions,
}

type LicenseColumns = { [K in keyof typeof LICENSE_SELECT]: string | null }

/** A stored licence back into its parsed shape, or null when none is on record. */
function licenseFromColumns(c: LicenseColumns): FeedLicense | null {
  const license: FeedLicense = {
    spdxIdentifier: c.licenseSpdx,
    url: c.licenseUrl,
    useWithoutAttribution: licenseAnswer(c.licenseUseWithoutAttribution),
    createDerivedProduct: licenseAnswer(c.licenseCreateDerivedProduct),
    redistributionAllowed: licenseAnswer(c.licenseRedistributionAllowed),
    commercialUseAllowed: licenseAnswer(c.licenseCommercialUseAllowed),
    shareAlikeOptional: licenseAnswer(c.licenseShareAlikeOptional),
    attributionText: c.licenseAttributionText,
    attributionInstructions: c.licenseAttributionInstructions,
  }
  return Object.values(license).some(v => v !== null) ? license : null
}

/**
 * A feed's stored licence and when it was read, for an import to carry across
 * `clearFeed`. Undefined when the feed has no row yet.
 */
export async function storedLicense(
  feedId: string,
  reader: GtfsWriter = db,
): Promise<{ license: FeedLicense | null; fetchedAt: Date | null } | undefined> {
  const [row] = (await reader.execute(sql`
    SELECT license_spdx, license_url, license_use_without_attribution,
           license_create_derived_product, license_redistribution_allowed,
           license_commercial_use_allowed, license_share_alike_optional,
           license_attribution_text, license_attribution_instructions,
           license_fetched_at
    FROM gtfs_feeds WHERE feed_id = ${feedId} LIMIT 1
  `)) as any[]
  if (!row) return undefined
  return {
    license: licenseFromColumns({
      licenseSpdx: row.license_spdx ?? null,
      licenseUrl: row.license_url ?? null,
      licenseUseWithoutAttribution: row.license_use_without_attribution ?? null,
      licenseCreateDerivedProduct: row.license_create_derived_product ?? null,
      licenseRedistributionAllowed: row.license_redistribution_allowed ?? null,
      licenseCommercialUseAllowed: row.license_commercial_use_allowed ?? null,
      licenseShareAlikeOptional: row.license_share_alike_optional ?? null,
      licenseAttributionText: row.license_attribution_text ?? null,
      licenseAttributionInstructions: row.license_attribution_instructions ?? null,
    }),
    fetchedAt: row.license_fetched_at ? new Date(row.license_fetched_at) : null,
  }
}

/** The gtfs_feeds licence columns for a parsed licence; all null for none. */
export function licenseColumns(license: FeedLicense | null): LicenseColumns {
  return {
    licenseSpdx: license?.spdxIdentifier ?? null,
    licenseUrl: license?.url ?? null,
    licenseUseWithoutAttribution: license?.useWithoutAttribution ?? null,
    licenseCreateDerivedProduct: license?.createDerivedProduct ?? null,
    licenseRedistributionAllowed: license?.redistributionAllowed ?? null,
    licenseCommercialUseAllowed: license?.commercialUseAllowed ?? null,
    licenseShareAlikeOptional: license?.shareAlikeOptional ?? null,
    licenseAttributionText: license?.attributionText ?? null,
    licenseAttributionInstructions: license?.attributionInstructions ?? null,
  }
}

export interface StoredFeedIdentity {
  feedId: string
  onestopId: string | null
  name: string | null
  url: string | null
  region: string | null
  rtUrls: GtfsRtUrl[] | null
  license: FeedLicense | null
}

/**
 * Record a feed import in the gtfs_feeds table.
 *
 * Every field written here has to be supplied by the caller. `clearFeed` runs
 * first, so the ON CONFLICT branch below only covers callers that write
 * without clearing — see `loadFeedIdentities`. The version sha is not one of
 * them: see `recordFeedVersion`.
 */
export async function recordFeed(feed: GtfsFeedInfo, stopCount: number, routeCount: number, writer: GtfsWriter = db): Promise<void> {
  await writer
    .insert(gtfsFeeds)
    .values({
      feedId: feed.feedId,
      onestopId: feed.onestopId || null,
      name: feed.name || null,
      url: feed.url || null,
      region: feed.region || null,
      stopCount,
      routeCount,
      rtUrls: feed.rtUrls?.length ? feed.rtUrls : null,
      importedAt: new Date(),
      motisPending: true,
      // Only written when the caller looked: `undefined` leaves the columns
      // NULL, and callers carry the stored terms forward (loadFeedIdentities).
      ...(feed.license !== undefined
        ? { ...licenseColumns(feed.license), licenseFetchedAt: feed.licenseFetchedAt ?? new Date() }
        : {}),
    })
    .onConflictDoUpdate({
      target: gtfsFeeds.feedId,
      set: {
        name: sql`excluded.name`,
        url: sql`excluded.url`,
        stopCount: sql`excluded.stop_count`,
        routeCount: sql`excluded.route_count`,
        rtUrls: sql`excluded.rt_urls`,
        importedAt: sql`NOW()`,
        motisPending: true,
      },
    })
}

/** The upstream version a feed's rows were last imported from, if one is on record. */
export async function storedVersion(feedId: string, reader: GtfsWriter = db): Promise<FeedVersion | null> {
  const [row] = (await reader.execute(sql`
    SELECT feed_version_sha, feed_version_fetched_at, feed_service_print FROM gtfs_feeds WHERE feed_id = ${feedId} LIMIT 1
  `)) as any[]
  if (!row?.feed_version_sha) return null
  return {
    sha1: row.feed_version_sha,
    fetchedAt: row.feed_version_fetched_at ? new Date(row.feed_version_fetched_at) : null,
    servicePrint: row.feed_service_print ?? null,
  }
}

/**
 * Mark a feed as holding `version`, which stops the nightly drift check
 * importing it again until upstream publishes another.
 */
export async function recordFeedVersion(feedId: string, version: FeedVersion, writer: GtfsWriter = db): Promise<void> {
  await writer
    .update(gtfsFeeds)
    .set({
      feedVersionSha: version.sha1,
      feedVersionFetchedAt: version.fetchedAt,
      ...(version.servicePrint !== undefined && { feedServicePrint: version.servicePrint }),
    })
    .where(eq(gtfsFeeds.feedId, feedId))
}

/**
 * Keep a feed the licence policy excludes out of what is served: its stops,
 * routes and shapes are removed, and its gtfs_feeds row stays with zero counts
 * so the console still lists it with the licence that excluded it.
 */
export async function withholdFeed(feed: GtfsFeedInfo): Promise<void> {
  await db.transaction(async tx => {
    const version = feed.version ?? await storedVersion(feed.feedId, tx)
    await clearFeed(feed.feedId, tx)
    await recordFeed(feed, 0, 0, tx)
    if (version) await recordFeedVersion(feed.feedId, version, tx)
  })
}

/**
 * Remove all data for a specific feed (for re-import).
 */
export async function clearFeed(feedId: string, writer: GtfsWriter = db): Promise<void> {
  await writer.delete(gtfsShapes).where(eq(gtfsShapes.feedId, feedId))
  await writer.delete(gtfsTransfers).where(eq(gtfsTransfers.feedId, feedId))
  await writer.delete(gtfsTripPatterns).where(eq(gtfsTripPatterns.feedId, feedId))
  await writer.delete(gtfsStopRoutes).where(eq(gtfsStopRoutes.feedId, feedId))
  await writer.delete(gtfsRoutes).where(eq(gtfsRoutes.feedId, feedId))
  await writer.delete(gtfsStops).where(eq(gtfsStops.feedId, feedId))
  await writer.delete(gtfsFeeds).where(eq(gtfsFeeds.feedId, feedId))
}

// ── Transfer precomputation ─────────────────────────────────────────

/**
 * Find nearby stop pairs for transfer precomputation.
 *
 * Returns pairs of stops within `maxDistance` meters of each other. Without
 * `feedIds` that is every pair in the database, across feeds; with it, only
 * pairs whose two stops are in the same one of those feeds, which is all the
 * import writes (see generateTransfersTxt). Uses the PostGIS spatial index.
 */
export async function findTransferPairs(
  maxDistance: number = 500,
  feedIds?: string[],
): Promise<TransferPair[]> {
  // This all-pairs ST_DWithin self-join over every stop is minutes of work at
  // continent scale (656K US stops), so it must NOT run on the API pool, whose
  // statement_timeout cancels it — the failure looked like a mid-import crash
  // ("canceling statement due to statement timeout") after every feed had
  // already imported. maintenanceConnection() is the untimed pool the schema
  // DDL and search enrichment use for exactly this reason. The gtfs_stops
  // geography GiST index keeps the join index-assisted.
  //
  // Pairs the feed FORBIDS are excluded before any walking time is
  // computed. GTFS transfer_type=3 means "Transfers forbidden between
  // routes at these stops" — a fare gate, in practice — and portolan
  // derives one for every gated station pair an agency leaves unconnected.
  // Routing those walks would burn a GraphHopper call per pair to produce
  // a transfer the merge then discards, and worse, would offer the agency
  // a transfer it has explicitly denied.
  //
  // Prohibitions are declared between PARENT stations (the MTA forbids
  // 423↔A41) while these pairs are platforms (423N, A41S), so both sides
  // resolve to their parent before matching, and either direction counts.
  //
  // With `feedIds`, only pairs inside one of those feeds are found. That is
  // all an import uses — generateTransfersTxt keeps a pair only when both
  // stops are in the feed it writes — so importing a few feeds into a
  // continent-sized database no longer walks every stop pair in it.
  //
  // The scoped form materializes those feeds' stops and probes the rest only
  // through the geography index. Written as plain `a.feed_id = ANY(...) AND
  // b.feed_id = a.feed_id`, the planner instead ANDs the feed_id index into
  // every spatial probe, rebuilding a bitmap of the whole feed per stop: over
  // five minutes for 21K stops that this form does in 3s. `b.feed_id || ''`
  // keeps that index out of the probe for the same reason.
  const sqlc = maintenanceConnection()
  const scopedStops = feedIds
    ? sqlc`, scoped AS MATERIALIZED (
        SELECT * FROM gtfs_stops WHERE feed_id = ANY(${feedIds})
      )`
    : sqlc``
  const outer = feedIds ? sqlc`scoped` : sqlc`gtfs_stops`
  const sameFeed = feedIds ? sqlc`AND (b.feed_id || '') = a.feed_id` : sqlc``
  const forbiddenScope = feedIds ? sqlc`AND feed_id = ANY(${feedIds})` : sqlc``
  try {
    const result = await sqlc<any[]>`
      WITH forbidden AS (
        SELECT feed_id, from_stop_id, to_stop_id
        FROM gtfs_transfers
        WHERE transfer_type = 3
        ${forbiddenScope}
      )${scopedStops}
      SELECT
        a.stop_id AS from_stop_id,
        b.stop_id AS to_stop_id,
        a.feed_id AS from_feed_id,
        b.feed_id AS to_feed_id,
        a.stop_lat AS from_lat,
        a.stop_lon AS from_lng,
        b.stop_lat AS to_lat,
        b.stop_lon AS to_lng
      FROM ${outer} a
      JOIN gtfs_stops b
        ON a.id < b.id
        AND ST_DWithin(a.geom::geography, b.geom::geography, ${maxDistance})
      WHERE (a.location_type = 0 OR a.location_type IS NULL)
        AND (b.location_type = 0 OR b.location_type IS NULL)
        ${sameFeed}
        AND NOT EXISTS (
          SELECT 1 FROM forbidden f
          WHERE f.feed_id = a.feed_id
            AND f.feed_id = b.feed_id
            AND (
              (f.from_stop_id = COALESCE(a.parent_station, a.stop_id)
               AND f.to_stop_id = COALESCE(b.parent_station, b.stop_id))
              OR
              (f.from_stop_id = COALESCE(b.parent_station, b.stop_id)
               AND f.to_stop_id = COALESCE(a.parent_station, a.stop_id))
            )
        )
    `

    return result.map((row: any) => ({
      fromStopId: row.from_stop_id,
      toStopId: row.to_stop_id,
      fromFeedId: row.from_feed_id,
      toFeedId: row.to_feed_id,
      fromLat: row.from_lat,
      fromLng: row.from_lng,
      toLat: row.to_lat,
      toLng: row.to_lng,
    }))
  } finally {
    await sqlc.end()
  }
}

/**
 * Compute walking time between a single stop pair via GraphHopper.
 *
 * Uses point-to-point pedestrian routing (not matrix API, which is
 * unavailable in self-hosted GraphHopper).
 */
export async function computeWalkingTransfer(
  from: { lat: number; lng: number },
  to: { lat: number; lng: number },
  fetchFn: FetchFn = globalThis.fetch,
): Promise<{ walkTime: number; walkDistance: number } | null> {
  const ghUrl = process.env.GRAPHHOPPER_URL || 'http://barrelman-graphhopper:8989'

  try {
    const response = await fetchFn(`${ghUrl}/route`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        points: [[from.lng, from.lat], [to.lng, to.lat]],
        profile: 'foot',
        points_encoded: false,
        instructions: false,
      }),
    })

    if (!response.ok) return null

    const data = await response.json() as any
    const path = data.paths?.[0]
    if (!path) return null

    return {
      walkTime: Math.round(path.time / 1000), // ms → seconds
      walkDistance: Math.round(path.distance),
    }
  } catch {
    return null
  }
}

/**
 * Pre-compute walking transfers between all nearby stop pairs.
 *
 * Runs GraphHopper pedestrian routing for each pair to get accurate
 * walking times (instead of straight-line estimates). Results are used
 * to generate transfers.txt for MOTIS.
 *
 * Processes in parallel batches for performance. With ~500m max distance
 * and typical stop density, expect ~5ms per query.
 */
export async function computeAllTransfers(
  maxDistance: number = 500,
  concurrency: number = 8,
  fetchFn: FetchFn = globalThis.fetch,
  onProgress?: (completed: number, total: number) => void,
  feedIds?: string[],
): Promise<ComputedTransfer[]> {
  const pairs = await findTransferPairs(maxDistance, feedIds)
  const transfers: ComputedTransfer[] = []
  let completed = 0

  // Process in batches of `concurrency`
  for (let i = 0; i < pairs.length; i += concurrency) {
    const batch = pairs.slice(i, i + concurrency)

    const results = await Promise.all(
      batch.map(async (pair) => {
        const result = await computeWalkingTransfer(
          { lat: pair.fromLat, lng: pair.fromLng },
          { lat: pair.toLat, lng: pair.toLng },
          fetchFn,
        )

        if (result) {
          // Add both directions (A→B and B→A may differ due to one-way streets, stairs, etc.)
          return [
            {
              fromStopId: pair.fromStopId,
              toStopId: pair.toStopId,
              fromFeedId: pair.fromFeedId,
              toFeedId: pair.toFeedId,
              walkTime: result.walkTime,
              walkDistance: result.walkDistance,
            },
            {
              fromStopId: pair.toStopId,
              toStopId: pair.fromStopId,
              fromFeedId: pair.toFeedId,
              toFeedId: pair.fromFeedId,
              walkTime: result.walkTime,
              walkDistance: result.walkDistance,
            },
          ]
        }
        return []
      }),
    )

    for (const result of results) {
      transfers.push(...result)
    }

    completed += batch.length
    onProgress?.(completed, pairs.length)
  }

  return transfers
}

/** An in-station time from the station paths build, which outranks a street walk. */
export interface StationTransferTime {
  feedId: string
  fromStopId: string
  toStopId: string
  seconds: number
}

export const transferKey = (from: string, to: string) => `${from}\u0000${to}`

/**
 * Generate GTFS transfers.txt content from computed transfers.
 *
 * When feedId is provided, only includes transfers where BOTH stops
 * belong to that feed. This prevents stop ID collisions when injecting
 * into per-feed ZIPs (e.g. stop "1234" in feed A ≠ stop "1234" in feed B).
 *
 * `station` times (see stationTransferTimes) replace the GraphHopper walk
 * for the same pair: the street router has no idea how deep a platform is.
 *
 * Format: from_stop_id,to_stop_id,transfer_type,min_transfer_time
 * transfer_type=2 means timed transfer with min_transfer_time specified.
 */
/** Each feed's stops served by a gated line (see isGatedRouteType). */
export async function gatedStops(feedIds: string[]): Promise<Map<string, Set<string>>> {
  const out = new Map<string, Set<string>>()
  if (!feedIds.length) return out
  const rows = (await db.execute(sql`
    SELECT DISTINCT sr.feed_id, sr.stop_id, r.route_type
    FROM gtfs_stop_routes sr
    JOIN gtfs_routes r ON r.feed_id = sr.feed_id AND r.route_id = sr.route_id
    WHERE sr.feed_id IN (${sql.join(feedIds.map((id) => sql`${id}`), sql`, `)})
  `)) as Array<{ feed_id: string; stop_id: string; route_type: number }>
  for (const r of rows) {
    if (!isGatedRouteType(r.route_type)) continue
    if (!out.has(r.feed_id)) out.set(r.feed_id, new Set())
    out.get(r.feed_id)!.add(r.stop_id)
  }
  return out
}

export function generateTransfersTxt(
  transfers: ComputedTransfer[],
  feedId?: string,
  station: StationTransferTime[] = [],
): string {
  const own = feedId ? station.filter((s) => s.feedId === feedId) : station
  const timed = new Set(own.map((s) => transferKey(s.fromStopId, s.toStopId)))
  const filtered = (feedId
    ? transfers.filter(t => t.fromFeedId === feedId && t.toFeedId === feedId)
    : transfers
  ).filter((t) => !timed.has(transferKey(t.fromStopId, t.toStopId)))
  const header = 'from_stop_id,to_stop_id,transfer_type,min_transfer_time\n'
  const rows = [
    ...own.map((s) => `${s.fromStopId},${s.toStopId},2,${s.seconds}`),
    ...filtered.map(t => `${t.fromStopId},${t.toStopId},2,${t.walkTime}`),
  ].join('\n')
  return header + rows
}

// ── MOTIS config generation ────────────────────────────────────────

interface MotisConfigOptions {
  /** Directory containing GTFS zip files (relative to MOTIS data dir) */
  gtfsDir?: string
  /** Number of days to load */
  numDays?: number
  /** Max footpath length in minutes */
  maxFootpathLength?: number
  /**
   * Seconds between GTFS-RT poll cycles (MOTIS `timetable.update_interval`).
   * MOTIS's default is 60s, which means continuously re-fetching every feed's
   * realtime URLs — wasteful on a dev box that's only occasionally exercising
   * transit. Raise it (e.g. 600) for dev to keep realtime working but poll far
   * less often. Defaults to the MOTIS_RT_UPDATE_INTERVAL env var, else 60.
   */
  rtUpdateInterval?: number
  /** Seconds MOTIS waits for one GTFS-RT URL; every feed's update waits for the slowest. From MOTIS_RT_HTTP_TIMEOUT, else 15. */
  rtHttpTimeout?: number
  /**
   * MOTIS request threads, from MOTIS_THREADS. Each in-flight query holds its
   * own search state, so this caps peak memory. Unset → one per core.
   */
  threads?: number
  /** Enable OSM street routing for intermodal queries (default: false) */
  enableStreetRouting?: boolean
  /** Path to OSM PBF file (default: /osm-data/region.osm.pbf) */
  osmPath?: string
  /** Include GBFS feeds from gbfs_systems table (default: same as enableStreetRouting) */
  includeGbfs?: boolean
}

/**
 * Generate MOTIS config.yml from the gtfs_feeds table.
 *
 * Reads all imported feeds, builds dataset entries with RT feed URLs,
 * and returns the YAML string. Feeds with GTFS-RT URLs get `rt:` entries
 * so MOTIS automatically polls for realtime updates.
 */
/**
 * SQL for "this gtfs_feeds row may be served" under the `commercial` policy:
 * mirrors `forbidsCommercialUse` in src/lib/feed-license.ts. NULL and
 * `unknown` count as allowed.
 */
export const SERVABLE_FEED = sql`(
  license_commercial_use_allowed IS DISTINCT FROM 'no'
  AND license_redistribution_allowed IS DISTINCT FROM 'no'
)`

export async function generateMotisConfig(options?: MotisConfigOptions): Promise<string> {
  const {
    gtfsDir = 'gtfs',
    // 60 days keeps tt.bin compact and cache-resident; feeds refresh weekly/monthly.
    numDays = 60,
    // 7 min (~525 m) covers station interchanges and nearby bus transfers without
    // the quadratic footpath explosion 15 min creates in dense urban bus networks.
    maxFootpathLength = 7,
    rtUpdateInterval = Number(process.env.MOTIS_RT_UPDATE_INTERVAL) || 60,
    rtHttpTimeout = Number(process.env.MOTIS_RT_HTTP_TIMEOUT) || 15,
    threads = Number(process.env.MOTIS_THREADS) || undefined,
    enableStreetRouting = false,
    // MOTIS uses the platform-stripped extract (scripts/prepare-motis-osm.sh)
    // so underground subway stops stay street-reachable. region.osm.pbf is
    // untouched for GraphHopper / osm2pgsql / tiles.
    osmPath = '/osm-data/region-transit.osm.pbf',
    includeGbfs = enableStreetRouting,
  } = options || {}

  // A feed the licence policy excludes is left out of the timetable, so
  // MOTIS never routes over it. The import also skips such feeds; this covers
  // rows imported before the policy was set.
  const result = await db.execute(sql`
    SELECT feed_id, rt_urls
    FROM gtfs_feeds
    ${licensePolicy() === 'commercial' ? sql`WHERE ${SERVABLE_FEED}` : sql.empty()}
    ORDER BY feed_id
  `)

  const feeds = (result as any[]) as Array<{ feed_id: string; rt_urls: GtfsRtUrl[] | null }>

  // Build YAML manually (no dependency needed for this simple structure)
  const lines: string[] = [
    '# MOTIS config — auto-generated by Barrelman GTFS import',
    '#',
    `# ${feeds.length} feeds, generated ${new Date().toISOString()}`,
    `# street_routing: ${enableStreetRouting}`,
    '',
  ]

  // OSM file (required for street routing, geocoding, shapes)
  if (enableStreetRouting) {
    lines.push(`osm: ${osmPath}`)
    lines.push('')
  }

  // Emitted only when there is at least one feed. `datasets:` with nothing under
  // it is YAML null, and MOTIS rejects the whole config rather than reading it as
  // empty: "Failed to parse field 'timetable': Failed to parse field 'datasets':
  // Could not cast to map!".
  //
  // Note this does not make a feed-less config importable — MOTIS also refuses
  // "feature OSR_FOOTPATH requires features STREET_ROUTING and TIMETABLE" once
  // `osm:` is set. A MOTIS dataset genuinely needs a timetable, so callers should
  // not rebuild at all with no feeds; rebuild-motis.sh checks first. This branch
  // only keeps the generated YAML well-formed.
  if (feeds.length > 0) {
    lines.push('timetable:')
    lines.push('  first_day: TODAY')
    lines.push(`  num_days: ${numDays}`)
    lines.push('  with_shapes: true')
    lines.push('  adjust_footpaths: true')
    // How often MOTIS re-polls every feed's GTFS-RT URLs. MOTIS default is 60s;
    // dev can raise this (MOTIS_RT_UPDATE_INTERVAL) to cut continuous polling of
    // agencies it isn't testing while keeping realtime data present.
    lines.push(`  update_interval: ${rtUpdateInterval}`)
    lines.push(`  http_timeout: ${rtHttpTimeout}`)
    lines.push(`  max_footpath_length: ${maxFootpathLength}`)
    // Import-time stop↔street matching radius used when generating
    // stop-to-stop transfer footpaths (osr_footpath). The MOTIS default of
    // 25m leaves off-street platforms (e.g. under Union Square Park) with
    // crow-fly transfer estimates instead of street-routed ones. Note the
    // QUERY-time equivalent (maxMatchingDistance on /api/v1/plan) is what
    // governs access/egress walks — transit.service.ts passes that per query.
    lines.push('  max_matching_distance: 250')
    lines.push('  datasets:')

    // A feed whose agency.txt omits agency_timezone makes MOTIS abort the entire
    // import ("timetable dataset X: timezone not set") — one malformed feed out
    // of a thousand takes all transit down. MOTIS's per-dataset default_timezone
    // is used only when the feed itself supplies none, so setting it here is a
    // no-op for well-formed feeds and a rescue for the rest. Configurable because
    // the least-wrong default depends on where most of your feeds are.
    const defaultTz = process.env.MOTIS_DEFAULT_TIMEZONE || 'America/New_York'

    for (const feed of feeds) {
      lines.push(`    "${feed.feed_id}":`)
      lines.push(`      path: "${gtfsDir}/${feed.feed_id}.zip"`)
      lines.push(`      default_timezone: "${defaultTz}"`)

      // Add RT feeds if available. The header is written only once a source
      // survives motisRtSources: a feed whose URLs are all filtered out (an
      // unmatched trip-update feed plus vehicle positions) would leave `rt:`
      // with nothing under it, which is YAML null, and MOTIS rejects the whole
      // config with "Failed to parse field 'rt': Could not cast to sequence!".
      const rtUrls = feed.rt_urls
      const sources = Array.isArray(rtUrls) && rtUrls.length > 0
        ? motisRtSources(feed.feed_id, rtUrls, {
          baseUrl: normalizeBaseUrl(),
          serviceKey: envString<string>('BARRELMAN_API_KEY', ''),
        })
        : []
      if (sources.length > 0) {
        lines.push('      rt:')
        for (const rt of sources) {
          lines.push(`        - url: "${rt.url}"`)
          if (rt.headers && Object.keys(rt.headers).length > 0) {
            lines.push('          headers:')
            for (const [key, value] of Object.entries(rt.headers)) {
              lines.push(`            "${key}": "${value}"`)
            }
          }
        }
      }
    }
  }

  // GBFS feeds for shared mobility (bikeshare, scootershare)
  if (includeGbfs) {
    const gbfsSystems = await getGbfsFeedsForMotis()
    if (gbfsSystems.length > 0) {
      lines.push('')
      lines.push('gbfs:')
      lines.push(`  update_interval: 300`)
      lines.push(`  cache_size: ${Math.max(gbfsSystems.length, 256)}`)
      lines.push('  feeds:')
      for (const system of gbfsSystems) {
        lines.push(`    "${system.systemId}":`)
        lines.push(`      url: "${system.url}"`)
      }
    }
  }

  lines.push('')
  lines.push(`street_routing: ${enableStreetRouting}`)
  lines.push(`osr_footpath: ${enableStreetRouting}`)
  // Pelias answers geocoding; MOTIS's own index is an unused gigabyte.
  lines.push('geocoding: false')
  lines.push('reverse_geocoding: false')
  if (threads) lines.push('server:', `  n_threads: ${threads}`)
  lines.push('')

  return lines.join('\n')
}

/**
 * The GBFS systems MOTIS should poll, scoped to what this instance covers.
 *
 * `gbfs_systems` is a catalog of every system the operator directory lists —
 * over a thousand worldwide — and MOTIS polls every one it is handed, for the
 * life of the process. An instance serving a single metro area was paying for
 * all of them: the memory and network of a thousand live feeds it can never
 * answer a question about, and a health endpoint that calls the whole service
 * unhealthy the moment any one of them is unreachable, which at that count is
 * always. New York alone was polling 1345 feeds to serve 2.
 *
 * So they are scoped the way every other source in the pipeline is: to the
 * bounding boxes of the regions the instance imports. Per region rather than
 * their union, since the union of two distant regions is mostly the gap
 * between them. A global instance still gets everything, which is the right
 * answer there, as does one whose regions declare no usable box — better to
 * poll too much than to silently serve no shared mobility at all.
 */
async function getGbfsFeedsForMotis(): Promise<Array<{ systemId: string; url: string }>> {
  const scope = await gbfsRegionScope(sql`lat`, sql`lon`)
  const result = await db.execute(sql`
    SELECT system_id, url
    FROM gbfs_systems
    WHERE enabled = TRUE AND (${scope})
    ORDER BY system_id
  `)
  return (result as any[]).map(row => ({
    systemId: row.system_id,
    url: row.url,
  }))
}

/** A WHERE clause keeping points inside this instance's region boxes. */
async function gbfsRegionScope(lat: SQL, lon: SQL): Promise<SQL> {
  const { isGlobal, boxes: regionBoxes } = await resolveRegions()
  const boxes = regionBoxes
    .filter((b): b is [number, number, number, number] => Array.isArray(b) && b.length === 4)
  if (isGlobal || boxes.length === 0) return sql`TRUE`
  return sql`${lat} IS NOT NULL AND ${lon} IS NOT NULL AND (${sql.join(
    boxes.map(
      ([west, south, east, north]) =>
        sql`(${lon} BETWEEN ${west} AND ${east} AND ${lat} BETWEEN ${south} AND ${north})`,
    ),
    sql` OR `,
  )})`
}

/** How far past its outermost dock a system's street graph reaches, in degrees (~2 km). */
const GBFS_STATION_MARGIN_DEG = 0.02
/** The box around a system with a location but no docks (free-floating), in degrees (~10 km). */
const GBFS_FREE_FLOATING_MARGIN_DEG = 0.1

/**
 * The area MOTIS needs a street graph for to serve shared-mobility trips: the
 * systems getGbfsFeedsForMotis hands it, each as the box around its docks (or
 * its location, when it has none), merged. A GeoJSON (Multi)Polygon, or null
 * when no system qualifies.
 *
 * MOTIS walks and rides rentals over its own street graph, so it needs one
 * wherever there is a rental, and nowhere else: barrelman composes every other
 * walk, bike and drive to a station itself, over GraphHopper. A continent's
 * street graph doesn't fit beside the rest of the stack, while the areas
 * bikeshare actually covers are a few percent of it.
 */
export async function getGbfsStreetArea(): Promise<object | null> {
  const systemScope = await gbfsRegionScope(sql`sys.lat`, sql`sys.lon`)
  const stationScope = await gbfsRegionScope(sql`st.lat`, sql`st.lon`)
  const result = await db.execute(sql`
    WITH sys AS (
      SELECT system_id, lat, lon FROM gbfs_systems sys
      WHERE enabled = TRUE AND (${systemScope})
    ),
    docks AS (
      SELECT st.system_id,
             ST_Expand(ST_Envelope(ST_Collect(ST_MakePoint(st.lon, st.lat))), ${GBFS_STATION_MARGIN_DEG}) AS g
      FROM gbfs_stations st JOIN sys USING (system_id)
      WHERE st.lat <> 0 AND st.lon <> 0 AND (${stationScope})
      GROUP BY st.system_id
    ),
    areas AS (
      SELECT g FROM docks
      UNION ALL
      SELECT ST_Expand(ST_MakePoint(sys.lon, sys.lat), ${GBFS_FREE_FLOATING_MARGIN_DEG})
      FROM sys
      WHERE sys.lat IS NOT NULL AND sys.lon IS NOT NULL
        AND sys.system_id NOT IN (SELECT system_id FROM docks)
    )
    SELECT ST_AsGeoJSON(ST_Union(g), 5) AS geojson FROM areas
  `)
  const geojson = (result as any[])[0]?.geojson
  return geojson ? JSON.parse(geojson) : null
}

// ── GTFS-Flex sanitization ────────────────────────────────────────

/**
 * GTFS-Flex v2 extension files that crash MOTIS.
 *
 * These files define flex-route service areas, booking rules, and
 * GeoJSON location boundaries (including MultiPolygon geometries)
 * that MOTIS's GTFS parser cannot handle.
 */
export const FLEX_EXTENSION_FILES = [
  'areas.txt',
  'stop_areas.txt',
  'booking_rules.txt',
  'location_groups.txt',
  'location_group_stops.txt',
  'locations.geojson',
] as const

/**
 * Strip GTFS-Flex extension files from a GTFS ZIP buffer.
 *
 * MOTIS v2 crashes when it encounters Flex v2 extension files
 * (especially locations.geojson with MultiPolygon geometries).
 * This function removes those files while preserving all standard
 * GTFS data that MOTIS can process.
 *
 * Returns the sanitized buffer and a list of removed filenames.
 * If no flex files are found, returns the original buffer unchanged.
 */
export async function sanitizeGtfsZip(
  buffer: ArrayBuffer,
): Promise<{ buffer: ArrayBuffer; removedFiles: string[]; repairedFiles: string[] }> {
  // Dynamic import to avoid requiring JSZip at module level in tests
  const JSZip = (await import('jszip')).default
  const zip = await JSZip.loadAsync(buffer)

  const removedFiles: string[] = []
  for (const flexFile of FLEX_EXTENSION_FILES) {
    if (zip.file(flexFile)) {
      zip.remove(flexFile)
      removedFiles.push(flexFile)
    }
  }

  // MOTIS keeps the space in `METRA, Metra, America/Chicago` and drops the
  // feed for an unknown timezone; LYNX pads calendar.txt's service ids, so no
  // trip ever runs. A writer that pads one of the small tables pads the rest,
  // so only then is the whole feed read and trimmed.
  const repairedFiles: string[] = []
  let padded = false
  for (const [name, columns] of Object.entries(KEY_COLUMNS)) {
    const file = zip.file(name)
    if (file && hasPaddedKeys(await file.async('string'), columns)) padded = true
  }
  for (const file of Object.values(zip.files)) {
    if (file.dir || file.name.includes('/') || !file.name.endsWith('.txt')) continue
    if (!padded && file.name !== 'agency.txt') continue
    const text = await file.async('string')
    const repaired = repairGtfsCsv(text, padded)
    if (repaired === text) continue
    zip.file(file.name, repaired)
    repairedFiles.push(file.name)
  }

  if (removedFiles.length === 0 && repairedFiles.length === 0) {
    return { buffer, removedFiles: [], repairedFiles: [] }
  }

  // JSZip defaults to STORE, which multiplies a re-serialized feed several
  // times over on disk for no gain.
  const sanitized = await zip.generateAsync({ type: 'arraybuffer', compression: 'DEFLATE' })
  return { buffer: sanitized, removedFiles, repairedFiles }
}

/** The small tables' columns whose padding breaks a join or a lookup in MOTIS. */
const KEY_COLUMNS: Record<string, string[]> = {
  'agency.txt': ['agency_id', 'agency_timezone'],
  'routes.txt': ['route_id', 'agency_id'],
  'calendar.txt': ['service_id'],
  'calendar_dates.txt': ['service_id'],
  'stops.txt': ['stop_id', 'parent_station'],
}

function hasPaddedKeys(text: string, columns: string[]): boolean {
  const rows = parseCsvRows(text)
  const header = rows[0] ?? []
  const at = header.map((h, i) => (columns.includes(h.trim()) ? i : -1)).filter(i => i >= 0)
  return at.length > 0 && rows.some(row => at.some(i => row[i] !== undefined && row[i] !== row[i]!.trim()))
}

/** Every field trimmed, a line at a time: stop_times.txt is too large to hold as rows. */
function trimCsvLines(text: string): string {
  const out: string[] = []
  for (const line of text.split('\n')) {
    const bare = line.endsWith('\r') ? line.slice(0, -1) : line
    if (!bare) continue
    const cells = bare.includes('"') ? parseCsvRows(bare)[0] ?? [] : bare.split(',')
    out.push(cells.map(c => escapeCsvField(c.trim())).join(','))
  }
  return out.join('\n') + '\n'
}

const isTimeZone = (tz: string) => {
  try {
    new Intl.DateTimeFormat('en', { timeZone: tz })
    return true
  } catch {
    return false
  }
}

/**
 * A GTFS table with its fields trimmed when `trim`, and timezones written
 * with a space for the underscore (`America/New York`) spelled right.
 * Returned unchanged when there is nothing to repair.
 */
export function repairGtfsCsv(text: string, trim: boolean): string {
  const trimmed = trim ? trimCsvLines(text) : text
  const end = trimmed.indexOf('\n')
  const header = parseCsvRows(end === -1 ? trimmed : trimmed.slice(0, end))[0] ?? []
  const tzColumns = header.map((h, i) => (/_timezone$/.test(h.trim()) ? i : -1)).filter(i => i >= 0)
  if (!tzColumns.length) return trim && trimmed !== text ? trimmed : text
  let changed = trimmed !== text
  const rows = parseCsvRows(trimmed).map(row => {
    for (const i of tzColumns) {
      const tz = row[i] ?? ''
      const fixed = tz.replace(/ /g, '_')
      if (fixed !== tz && !isTimeZone(tz) && isTimeZone(fixed)) {
        row[i] = fixed
        changed = true
      }
    }
    return row
  })
  return changed ? serializeCsvRows(rows) : text
}
