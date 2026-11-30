/**
 * Reviews of OSM places from open review sources (Mangrove), as imported by
 * review-import.service.ts.
 *
 * Keyed by the OSM element, with no foreign key to geo_places, for the same
 * reason as place_provider_matches: every OSM import path rewrites geo_places,
 * and reviews have to outlive it. `place_review_terms` holds one row per
 * reviewed place, with the words of its reviews for the search layer.
 */
import { connection as sql } from '../db'
import type { OsmType, ReviewImage } from '../lib/mangrove'

export const REVIEW_SOURCE = 'mangrove'
/** Reviews returned with a place, newest first; `count` still covers them all. */
export const PLACE_REVIEW_LIMIT = 50

export interface PlaceReviewItem {
  id: string
  source: string
  /** 0–100, or null for a written review without a rating. */
  rating: number | null
  text: string | null
  author: string | null
  language: string | null
  license: string
  images: ReviewImage[]
  createdAt: string
  updatedAt: string
}

export interface PlaceReviews {
  /** Mean of the rated reviews, 0–100. */
  rating: number | null
  count: number
  ratedCount: number
  items: PlaceReviewItem[]
}

let schemaReady: Promise<void> | null = null

export function ensurePlaceReviewsSchema(): Promise<void> {
  schemaReady ??= (async () => {
    await sql`
      CREATE TABLE IF NOT EXISTS place_reviews (
        source            text NOT NULL,
        signature         text NOT NULL,
        version_signature text NOT NULL,
        subject           text NOT NULL,
        subject_name      text,
        lat               double precision,
        lng               double precision,
        uncertainty_m     real,
        osm_type          text CHECK (osm_type IN ('node', 'way', 'relation')),
        osm_id            bigint,
        -- 'tagged' when the reviewer named the OSM element, 'nearby' when matched by name and place
        match_kind        text CHECK (match_kind IN ('tagged', 'nearby')),
        rating            smallint,
        opinion           text,
        images            jsonb NOT NULL DEFAULT '[]'::jsonb,
        author            text,
        author_key        text NOT NULL,
        language          text,
        license           text NOT NULL,
        created_at        timestamptz NOT NULL,
        updated_at        timestamptz NOT NULL,
        PRIMARY KEY (source, signature)
      )`
    await sql`CREATE INDEX IF NOT EXISTS place_reviews_place_idx ON place_reviews (osm_type, osm_id) WHERE osm_id IS NOT NULL`
    await sql`
      CREATE TABLE IF NOT EXISTS place_review_terms (
        place_type   char(1) NOT NULL,
        place_id     bigint NOT NULL,
        review_count integer NOT NULL,
        mean_rating  real,
        review_ts    tsvector NOT NULL,
        PRIMARY KEY (place_type, place_id)
      )`
    await sql`CREATE INDEX IF NOT EXISTS place_review_terms_ts_idx ON place_review_terms USING gin (review_ts)`
    await sql`
      CREATE TABLE IF NOT EXISTS place_review_imports (
        source      text PRIMARY KEY,
        dump_at     text,
        reviews     integer NOT NULL,
        matched     integer NOT NULL,
        imported_at timestamptz NOT NULL DEFAULT now()
      )`
  })()
  return schemaReady
}

interface ReviewRow {
  signature: string
  source: string
  rating: number | null
  opinion: string | null
  author: string | null
  language: string | null
  license: string
  images: ReviewImage[]
  created_at: Date | string
  updated_at: Date | string
}

interface SummaryRow {
  count: number
  rated_count: number
  rating: number | null
}

export async function getPlaceReviews(osmType: OsmType, osmId: string): Promise<PlaceReviews | null> {
  await ensurePlaceReviewsSchema()
  const [[summary], rows] = await Promise.all([
    sql<SummaryRow[]>`
      SELECT count(*)::int AS count, count(rating)::int AS rated_count, avg(rating)::real AS rating
      FROM place_reviews WHERE osm_type = ${osmType} AND osm_id = ${osmId}`,
    sql<ReviewRow[]>`
      SELECT signature, source, rating, opinion, author, language, license, images, created_at, updated_at
      FROM place_reviews WHERE osm_type = ${osmType} AND osm_id = ${osmId}
      ORDER BY (opinion IS NULL), updated_at DESC
      LIMIT ${PLACE_REVIEW_LIMIT}`,
  ])
  if (!summary?.count) return null
  return {
    rating: summary.rating == null ? null : Math.round(summary.rating * 10) / 10,
    count: summary.count,
    ratedCount: summary.rated_count,
    items: rows.map((r) => ({
      id: r.signature,
      source: r.source,
      rating: r.rating,
      text: r.opinion,
      author: r.author,
      language: r.language,
      license: r.license,
      images: r.images ?? [],
      createdAt: new Date(r.created_at).toISOString(),
      updatedAt: new Date(r.updated_at).toISOString(),
    })),
  }
}

type Sql = typeof sql

/**
 * Rebuild the search terms of the given places, or of every reviewed place.
 * Words are normalised the way geo_places.ts is (see build_ts in
 * import/post-import.sql), so one tsquery matches both.
 */
export async function rebuildReviewTerms(tx: Sql, places?: Array<{ osmType: OsmType; osmId: string }>): Promise<void> {
  if (places && places.length === 0) return
  const types = places?.map((p) => p.osmType) ?? []
  const ids = places?.map((p) => p.osmId) ?? []
  const scope = places
    ? tx`(r.osm_type, r.osm_id) IN (SELECT * FROM unnest(${types}::text[], ${ids}::bigint[]))`
    : tx`true`
  if (places) {
    await tx`
      DELETE FROM place_review_terms t
      USING unnest(${types}::text[], ${ids}::bigint[]) AS p(osm_type, osm_id)
      WHERE t.place_type = upper(left(p.osm_type, 1)) AND t.place_id = p.osm_id`
  } else {
    await tx`TRUNCATE place_review_terms`
  }
  await tx`
    INSERT INTO place_review_terms (place_type, place_id, review_count, mean_rating, review_ts)
    SELECT upper(left(r.osm_type, 1)), r.osm_id, count(*), avg(r.rating),
           to_tsvector('simple', unaccent(replace(coalesce(string_agg(r.opinion, ' '), ''), chr(39), '')))
    FROM place_reviews r
    WHERE r.osm_id IS NOT NULL AND ${scope}
    GROUP BY r.osm_type, r.osm_id`
}
