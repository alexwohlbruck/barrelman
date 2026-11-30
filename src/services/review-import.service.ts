/**
 * Imports Mangrove's daily dump of open reviews into place_reviews.
 *
 *   update (default)  skips a dump already imported; otherwise writes only the
 *                     reviews added, edited or deleted since the last import,
 *                     retries the ones no place matched yet, and rebuilds the
 *                     search terms of the places those touched
 *   full              rewrites every review, re-matches every one without an
 *                     OSM id, and rebuilds all search terms
 *
 * A review names its place either by OSM element (`metadata.osm_id`) or only
 * by a point and a name; the latter is matched to the nearest geo_places row
 * with a similar name. Both runs commit in one transaction.
 */
import { connection as sql } from '../db'
import { envString } from '../config/env'
import { resolvePlaceReviews, type DumpReview, type OsmRef, type OsmType, type PlaceReview } from '../lib/mangrove'
import { ensurePlaceReviewsSchema, rebuildReviewTerms, REVIEW_SOURCE } from './place-reviews.service'

const DEFAULT_DUMP_URL = 'https://api.mangrove.reviews/dump'
const MATCH_BATCH = 500
const WRITE_BATCH = 1000
/** Mangrove's default uncertainty; most reviews carry exactly this. */
const DEFAULT_UNCERTAINTY_M = 30
const MIN_MATCH_RADIUS_M = 60
const MAX_MATCH_RADIUS_M = 300
const MIN_NAME_SIMILARITY = 0.5
/** A building or park is reviewed from its edge, far from its centroid; distance is to its outline. */
const AREA_REACH_M = 300

export interface ReviewImportResult {
  skipped: boolean
  dumpAt: string | null
  reviews: number
  matched: number
  added: number
  changed: number
  removed: number
  newlyMatched: number
}

interface Dump {
  /** Epoch seconds. */
  aggregated_at?: number
  reviews?: DumpReview[]
}

type Log = (line: string) => void
type Sql = typeof sql

export function mangroveDumpUrl(): string | null {
  const url = envString<string>('MANGROVE_DUMP_URL', DEFAULT_DUMP_URL)
  return url === 'off' ? null : url
}

/** How far from a review's point its place may be. */
export function matchRadius(uncertainty: number | null): number {
  const radius = 2 * (uncertainty ?? DEFAULT_UNCERTAINTY_M)
  return Math.min(MAX_MATCH_RADIUS_M, Math.max(MIN_MATCH_RADIUS_M, radius))
}

const placeKey = (ref: OsmRef) => `${ref.osmType}/${ref.osmId}`

/**
 * Pair each review with the place it is about. A review that names an OSM
 * element keeps it; the rest are looked up by point and name.
 */
async function matchPlaces(reviews: PlaceReview[], log: Log): Promise<Map<string, OsmRef>> {
  const matches = new Map<string, OsmRef>()
  const untagged = reviews.filter((r) => !r.osm && r.geo?.name)
  for (let i = 0; i < untagged.length; i += MATCH_BATCH) {
    const batch = untagged.slice(i, i + MATCH_BATCH)
    const rows = await sql<Array<{ signature: string; osm_type: string; osm_id: string }>>`
      SELECT r.signature, m.osm_type, m.osm_id::text
      FROM unnest(
        ${batch.map((r) => r.signature)}::text[],
        ${batch.map((r) => r.geo!.lng)}::float8[],
        ${batch.map((r) => r.geo!.lat)}::float8[],
        ${batch.map((r) => matchRadius(r.geo!.uncertainty))}::float8[],
        ${batch.map((r) => r.geo!.name!)}::text[]
      ) AS r(signature, lng, lat, radius, name)
      CROSS JOIN LATERAL (
        SELECT g.osm_type, g.osm_id
        FROM geo_places g
        WHERE g.osm_type IN ('N', 'W', 'R')
          AND g.name IS NOT NULL
          AND g.centroid && ST_Expand(
            ST_SetSRID(ST_MakePoint(r.lng, r.lat), 4326),
            (r.radius + ${AREA_REACH_M}) / 111320.0 / greatest(cos(radians(r.lat)), 0.1))
          AND ST_DWithin(coalesce(g.geom, g.centroid)::geography, ST_SetSRID(ST_MakePoint(r.lng, r.lat), 4326)::geography, r.radius)
          AND similarity(lower(unaccent(g.name)), lower(unaccent(r.name))) >= ${MIN_NAME_SIMILARITY}
        ORDER BY similarity(lower(unaccent(g.name)), lower(unaccent(r.name))) DESC,
                 g.centroid <-> ST_SetSRID(ST_MakePoint(r.lng, r.lat), 4326)
        LIMIT 1
      ) m`
    for (const row of rows) {
      const osmType = ({ N: 'node', W: 'way', R: 'relation' } as const)[row.osm_type as 'N' | 'W' | 'R']
      matches.set(row.signature, { osmType, osmId: row.osm_id })
    }
    log(`Matched ${Math.min(i + MATCH_BATCH, untagged.length)}/${untagged.length} reviews by name and place`)
  }
  return matches
}

function placeOf(review: PlaceReview, matches: Map<string, OsmRef>): { ref: OsmRef | null; kind: string | null } {
  if (review.osm) return { ref: review.osm, kind: 'tagged' }
  const match = matches.get(review.signature)
  return match ? { ref: match, kind: 'nearby' } : { ref: null, kind: null }
}

async function writeReviews(tx: Sql, reviews: PlaceReview[], matches: Map<string, OsmRef>): Promise<void> {
  const toTime = (s: number) => new Date(s * 1000).toISOString()
  for (let i = 0; i < reviews.length; i += WRITE_BATCH) {
    const rows = reviews.slice(i, i + WRITE_BATCH).map((r) => {
      const { ref, kind } = placeOf(r, matches)
      return {
        source: REVIEW_SOURCE,
        signature: r.signature,
        version_signature: r.versionSignature,
        subject: r.subject,
        subject_name: r.geo?.name ?? null,
        lat: r.geo?.lat ?? null,
        lng: r.geo?.lng ?? null,
        uncertainty_m: r.geo?.uncertainty ?? null,
        osm_type: ref?.osmType ?? null,
        osm_id: ref?.osmId ?? null,
        match_kind: kind,
        rating: r.rating,
        opinion: r.opinion,
        images: JSON.stringify(r.images),
        author: r.nickname,
        author_key: r.authorKey,
        language: r.language,
        license: r.license,
        created_at: toTime(r.createdAt),
        updated_at: toTime(r.updatedAt),
      }
    })
    await tx`
      INSERT INTO place_reviews ${tx(rows)}
      ON CONFLICT (source, signature) DO UPDATE SET
        version_signature = EXCLUDED.version_signature,
        subject = EXCLUDED.subject, subject_name = EXCLUDED.subject_name,
        lat = EXCLUDED.lat, lng = EXCLUDED.lng, uncertainty_m = EXCLUDED.uncertainty_m,
        osm_type = EXCLUDED.osm_type, osm_id = EXCLUDED.osm_id, match_kind = EXCLUDED.match_kind,
        rating = EXCLUDED.rating, opinion = EXCLUDED.opinion, images = EXCLUDED.images,
        author = EXCLUDED.author, author_key = EXCLUDED.author_key,
        language = EXCLUDED.language, license = EXCLUDED.license,
        created_at = EXCLUDED.created_at, updated_at = EXCLUDED.updated_at`
  }
}

async function fetchDump(url: string, fetchFn: typeof fetch, log: Log): Promise<Dump> {
  log(`Downloading ${url}`)
  const res = await fetchFn(url, { headers: { Accept: 'application/json' }, redirect: 'follow' })
  if (!res.ok) throw new Error(`Mangrove dump download failed: HTTP ${res.status}`)
  const dump = (await res.json()) as Dump
  if (!Array.isArray(dump.reviews)) throw new Error('Mangrove dump has no reviews array')
  log(`Dump of ${dump.aggregated_at ? new Date(dump.aggregated_at * 1000).toISOString() : 'unknown date'}: ${dump.reviews.length} records`)
  return dump
}

interface StoredReview {
  signature: string
  version_signature: string
  osm_type: OsmType | null
  osm_id: string | null
  match_kind: string | null
}

export async function importMangroveReviews({
  full = false,
  force = false,
  log = () => {},
  fetchFn = fetch,
}: { full?: boolean; force?: boolean; log?: Log; fetchFn?: typeof fetch } = {}): Promise<ReviewImportResult> {
  const url = mangroveDumpUrl()
  if (!url) {
    log('MANGROVE_DUMP_URL=off; skipping')
    return { skipped: true, dumpAt: null, reviews: 0, matched: 0, added: 0, changed: 0, removed: 0, newlyMatched: 0 }
  }
  await ensurePlaceReviewsSchema()
  const [state] = await sql<Array<{ dump_at: string | null }>>`
    SELECT dump_at FROM place_review_imports WHERE source = ${REVIEW_SOURCE}`

  const dump = await fetchDump(url, fetchFn, log)
  const dumpAt = dump.aggregated_at == null ? null : new Date(dump.aggregated_at * 1000).toISOString()
  if (!full && !force && dumpAt && state?.dump_at === dumpAt) {
    log(`Dump of ${dumpAt} is already imported`)
    const [{ count, matched }] = await sql<Array<{ count: number; matched: number }>>`
      SELECT count(*)::int AS count, count(osm_id)::int AS matched FROM place_reviews WHERE source = ${REVIEW_SOURCE}`
    return { skipped: true, dumpAt, reviews: count, matched, added: 0, changed: 0, removed: 0, newlyMatched: 0 }
  }

  const reviews = resolvePlaceReviews(dump.reviews!)
  log(`${reviews.length} place reviews after edits and deletes`)
  const result = full || !state
    ? await importAll(reviews, log)
    : await importChanges(reviews, log)

  await sql`
    INSERT INTO place_review_imports (source, dump_at, reviews, matched, imported_at)
    VALUES (${REVIEW_SOURCE}, ${dumpAt}, ${result.reviews}, ${result.matched}, now())
    ON CONFLICT (source) DO UPDATE SET
      dump_at = EXCLUDED.dump_at, reviews = EXCLUDED.reviews,
      matched = EXCLUDED.matched, imported_at = EXCLUDED.imported_at`
  log(
    `Done: ${result.reviews} reviews, ${result.matched} on a place; ` +
      `${result.added} added, ${result.changed} changed, ${result.removed} removed, ${result.newlyMatched} newly matched`,
  )
  return { skipped: false, dumpAt, ...result }
}

type Counts = Omit<ReviewImportResult, 'skipped' | 'dumpAt'>

async function importAll(reviews: PlaceReview[], log: Log): Promise<Counts> {
  const matches = await matchPlaces(reviews, log)
  await sql.begin(async (rawTx) => {
    const tx = rawTx as unknown as Sql
    await tx`DELETE FROM place_reviews WHERE source = ${REVIEW_SOURCE}`
    await writeReviews(tx, reviews, matches)
    await rebuildReviewTerms(tx)
  })
  const matched = reviews.filter((r) => placeOf(r, matches).ref).length
  return { reviews: reviews.length, matched, added: reviews.length, changed: 0, removed: 0, newlyMatched: matched }
}

async function importChanges(reviews: PlaceReview[], log: Log): Promise<Counts> {
  const stored = new Map(
    (
      await sql<StoredReview[]>`
        SELECT signature, version_signature, osm_type, osm_id::text, match_kind
        FROM place_reviews WHERE source = ${REVIEW_SOURCE}`
    ).map((r) => [r.signature, r]),
  )
  const current = new Set(reviews.map((r) => r.signature))
  const changed = reviews.filter((r) => stored.get(r.signature)?.version_signature !== r.versionSignature)
  const changedSignatures = new Set(changed.map((r) => r.signature))
  const unmatched = reviews.filter((r) => !changedSignatures.has(r.signature) && !stored.get(r.signature)?.osm_id)
  const removed = [...stored.values()].filter((r) => !current.has(r.signature))

  const matches = await matchPlaces([...changed, ...unmatched], log)
  const newlyMatched = unmatched.filter((r) => matches.has(r.signature))

  const touched = new Map<string, OsmRef>()
  const touch = (ref: OsmRef | null) => ref && touched.set(placeKey(ref), ref)
  for (const r of [...changed, ...newlyMatched]) {
    const before = stored.get(r.signature)
    if (before?.osm_type && before.osm_id) touch({ osmType: before.osm_type, osmId: before.osm_id })
    touch(placeOf(r, matches).ref)
  }
  for (const r of removed) if (r.osm_type && r.osm_id) touch({ osmType: r.osm_type, osmId: r.osm_id })

  await sql.begin(async (rawTx) => {
    const tx = rawTx as unknown as Sql
    if (removed.length) {
      await tx`
        DELETE FROM place_reviews
        WHERE source = ${REVIEW_SOURCE} AND signature = ANY(${removed.map((r) => r.signature)}::text[])`
    }
    await writeReviews(tx, [...changed, ...newlyMatched], matches)
    await rebuildReviewTerms(tx, [...touched.values()])
  })

  const added = changed.filter((r) => !stored.has(r.signature)).length
  const [{ matched }] = await sql<Array<{ matched: number }>>`
    SELECT count(osm_id)::int AS matched FROM place_reviews WHERE source = ${REVIEW_SOURCE}`
  return {
    reviews: reviews.length,
    matched,
    added,
    changed: changed.length - added,
    removed: removed.length,
    newlyMatched: newlyMatched.length,
  }
}
