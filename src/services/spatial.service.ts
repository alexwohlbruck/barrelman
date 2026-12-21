import { db } from '../db'
import { sql } from 'drizzle-orm'
import { spatialCache } from '../lib/cache'
import { buildPartialIndexes } from '../lib/partial-indexes'
import { insertNearbyNeighbourhood, NON_PLACE_BOUNDARIES } from '../lib/containing-areas'

/** Must match geo_places_neighbourhood_centroid_idx exactly, or the planner won't use it. */
const NEIGHBOURHOOD_POINT_PREDICATE = `geom_type = 'point' AND tags->>'place' IN ('quarter', 'neighbourhood') AND name IS NOT NULL`
const NEIGHBOURHOOD_RADIUS_M = 1500

let neighbourhoodIndexReady = false

/** Without it, the nearest-neighbourhood lookup walks every POI around the point. */
export async function ensureNeighbourhoodIndex(): Promise<void> {
  try {
    await buildPartialIndexes([
      ['geo_places_neighbourhood_centroid_idx', `USING gist (centroid) WHERE ${NEIGHBOURHOOD_POINT_PREDICATE}`],
    ])
    neighbourhoodIndexReady = true
  } catch (err) {
    console.error('[schema] could not build the neighbourhood index:', err)
  }
}

/** Test hook. */
export function setNeighbourhoodIndexReady(ready: boolean): void {
  neighbourhoodIndexReady = ready
}

const PLACE_COLUMNS = sql.raw(`id, osm_type, osm_id, name, categories, tags,
      address, admin_level, area_m2, geom_type,
      ST_AsGeoJSON(centroid)::jsonb AS geometry,
      ST_AsGeoJSON(geom)::jsonb AS full_geometry`)

/**
 * Nearest neighbourhood node, preferring ones with a Wikidata entry: GNIS
 * imported many tiny named spots as neighbourhoods, and those shouldn't win
 * over the area people actually call it by being a few metres closer.
 */
async function findNearbyNeighbourhood(lat: number, lng: number, exclude?: string): Promise<any | undefined> {
  if (!neighbourhoodIndexReady) return undefined
  const point = sql`ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)`
  const excludeFilter = exclude ? sql`AND id != ${exclude}` : sql``
  const results = await db.execute(sql`
    SELECT * FROM (
      SELECT ${PLACE_COLUMNS},
        ST_Distance(centroid::geography, ${point}::geography) AS distance_m
      FROM geo_places
      WHERE ${sql.raw(NEIGHBOURHOOD_POINT_PREDICATE)}
      ${excludeFilter}
      ORDER BY centroid <-> ${point}
      LIMIT 5
    ) near
    WHERE distance_m <= ${NEIGHBOURHOOD_RADIUS_M}
    ORDER BY distance_m * CASE WHEN tags ? 'wikidata' THEN 1 ELSE 2 END
    LIMIT 1
  `)
  const [row] = Array.from(results as any[])
  if (!row) return undefined
  const { distance_m: _, ...place } = row
  return place
}

export interface ContainingAreasParams {
  lat: number
  lng: number
  exclude?: string
}

export async function findContainingAreas({
  lat,
  lng,
  exclude,
}: ContainingAreasParams): Promise<any[]> {
  const cacheKey = `contains:${lat}:${lng}:${exclude || ''}`
  const cached = spatialCache.get(cacheKey)
  if (cached) return cached

  const excludeFilter = exclude ? sql`AND id != ${exclude}` : sql``

  const containing = db.execute(sql`
    SELECT ${PLACE_COLUMNS}
    FROM geo_places
    WHERE geom_type = 'area'
    AND name IS NOT NULL
    AND tags->>'building:part' IS NULL
    AND COALESCE(tags->>'boundary', '') NOT IN (${sql.join(NON_PLACE_BOUNDARIES.map((b) => sql`${b}`), sql`, `)})
    ${excludeFilter}
    AND ST_Contains(
      geom,
      ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)
    )
    ORDER BY area_m2 ASC NULLS LAST
  `)
  const [results, neighbourhood] = await Promise.all([containing, findNearbyNeighbourhood(lat, lng, exclude)])

  const rows = insertNearbyNeighbourhood(Array.from(results as any[]), neighbourhood)
  spatialCache.set(cacheKey, rows)
  return rows
}

export interface ChildrenParams {
  id: string
  categories?: string
  limit?: string
  offset?: string
  lat?: string
  lng?: string
}

export async function findChildren({
  id,
  categories,
  limit = '20',
  offset = '0',
  lat,
  lng,
}: ChildrenParams): Promise<any[]> {
  const categoryList = categories ? categories.split(',').filter(Boolean) : []
  const cacheKey = `children:${id}:${categoryList.join(',')}:${limit}:${offset}:${lat}:${lng}`
  const cached = spatialCache.get(cacheKey)
  if (cached) return cached

  // Named places are always included; category filter only applies to unnamed places.
  // Categories without a '/' are treated as prefixes (e.g. "office" matches "office/lawyer").
  const exactCats = categoryList.filter(c => c.includes('/'))
  const prefixCats = categoryList.filter(c => !c.includes('/'))

  let categoryFilter: ReturnType<typeof sql>
  if (categoryList.length > 0) {
    const conditions: ReturnType<typeof sql>[] = [sql`c.name IS NOT NULL`]
    if (exactCats.length > 0) {
      conditions.push(
        sql`c.categories && ARRAY[${sql.join(exactCats.map(cat => sql`${cat}`), sql`, `)}]::text[]`
      )
    }
    for (const prefix of prefixCats) {
      conditions.push(sql`EXISTS (SELECT 1 FROM unnest(c.categories) AS cat WHERE cat LIKE ${prefix + '/%'} OR cat = ${prefix})`)
    }
    categoryFilter = sql`AND (${sql.join(conditions, sql` OR `)})`
  } else {
    categoryFilter = sql`AND c.name IS NOT NULL`
  }

  // Proximity sort: use provided lat/lng if available, otherwise fall back to parent centroid
  const hasLocation = lat != null && lng != null
  const distanceExpr = hasLocation
    ? sql`ST_Distance(c.centroid, ST_SetSRID(ST_MakePoint(${Number(lng)}, ${Number(lat)}), 4326))`
    : sql`ST_Distance(c.centroid, parent.centroid)`

  const results = await db.execute(sql`
    SELECT
      c.id, c.osm_type, c.osm_id, c.name, c.categories, c.tags,
      c.address, c.hours, c.phones, c.websites, c.geom_type,
      ST_AsGeoJSON(c.centroid)::jsonb AS geometry
    FROM geo_places c, geo_places parent
    WHERE parent.id = ${id}
    AND parent.geom_type = 'area'
    AND ST_Within(c.centroid, parent.geom)
    AND c.id != ${id}
    AND c.tags->>'building:part' IS NULL
    ${categoryFilter}
    ORDER BY
      CASE WHEN c.name IS NOT NULL THEN 0 ELSE 1 END ASC,
      CASE WHEN cardinality(c.categories) > 0 THEN 0 ELSE 1 END ASC,
      ${distanceExpr} ASC,
      c.name ASC NULLS LAST
    LIMIT ${Number(limit)}
    OFFSET ${Number(offset)}
  `)

  const rows = Array.from(results as any[])
  spatialCache.set(cacheKey, rows)
  return rows
}

/** Outbuildings stand beside a house without making it any less detached. */
const OUTBUILDINGS = ['shed', 'garage', 'garages', 'carport', 'roof', 'greenhouse', 'hut']
const DEFAULT_BUILDING_RADIUS_M = 15
/** Buildings closer than this share a wall, as row houses and attached blocks do. */
const ATTACHED_GAP_M = 1

export interface BuildingAtParams {
  lat: number
  lng: number
  radiusM?: number
}

export interface BuildingAt {
  id: string
  tags: Record<string, string>
  area_m2: number | null
  distance_m: number
  detached: boolean
}

export async function findBuildingAt({
  lat,
  lng,
  radiusM = DEFAULT_BUILDING_RADIUS_M,
}: BuildingAtParams): Promise<BuildingAt | null> {
  const cacheKey = `building:${lat}:${lng}:${radiusM}`
  const cached = spatialCache.get(cacheKey)
  if (cached) return cached.building

  const point = sql`ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)`
  // Widened past radiusM so longitude still covers it far from the equator.
  const searchDeg = (radiusM / 111_000) * 3
  const outbuildings = sql.join(OUTBUILDINGS.map((b) => sql`${b}`), sql`, `)
  const results = await db.execute(sql`
    SELECT * FROM (
      SELECT b.id, b.tags, b.area_m2,
        ST_Distance(b.geom::geography, ${point}::geography) AS distance_m,
        NOT EXISTS (
          SELECT 1 FROM geo_places o
          WHERE o.geom && ST_Expand(b.geom, ${(ATTACHED_GAP_M / 111_000) * 3})
            AND o.id <> b.id
            AND o.geom_type = 'area'
            AND o.tags ? 'building'
            AND o.tags->>'building' NOT IN (${outbuildings})
            AND ST_DWithin(o.geom::geography, b.geom::geography, ${ATTACHED_GAP_M})
        ) AS detached
      FROM geo_places b
      WHERE b.geom && ST_Expand(${point}, ${searchDeg})
        AND b.geom_type = 'area'
        AND b.tags ? 'building'
        AND b.tags->>'building:part' IS NULL
      ORDER BY b.geom <-> ${point}
      LIMIT 1
    ) nearest
    WHERE distance_m <= ${radiusM}
  `)
  const [row] = Array.from(results as any[])
  const building = row ? { ...row, distance_m: Number(row.distance_m) } : null
  spatialCache.set(cacheKey, { building })
  return building
}
