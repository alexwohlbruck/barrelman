import { stat } from 'node:fs/promises'
import { LRUCache } from 'lru-cache'
import type { Sql } from 'postgres'
import { connection } from '../db'
import { deckWithin, encodeDecks, type DeckKind, type TileDeck } from '../lib/osm-roads/decks'
import { encodeRoadTile, type RoadNode, type RoadWay } from '../lib/osm-roads/format'
import { RoadFile } from '../lib/osm-roads/file'
import { FAST, MOTOR, PATHWAYS, RAILWAYS } from '../lib/osm-roads/select'
import { PLANTED, RAISED, roadNodeTags, roadWayTags, type RawTags } from '../lib/osm-roads/tags'

/** The one zoom these tiles are cut at: about a kilometre across at mid latitudes. */
export const OSM_ROADS_ZOOM = 15

/**
 * How far past its edges a tile reaches, in metres. Two neighbours then see the
 * same roads around the edge they share, so a client that generates streets
 * from each gets the same kerbs, lanes and junctions on both sides.
 */
export const OSM_ROADS_MARGIN_M = 250

/**
 * The same for motorways and trunk roads. Their lanes are laid out over long
 * stretches between junctions, so what happens half a mile on matters at the
 * edge. There are few of them, so the wider net costs little.
 */
export const OSM_ROADS_FAST_MARGIN_M = 1000

/**
 * The same for bridge decks. A road is raised or sunk over some 350 m before the
 * bridge it leads to, so a tile knows every deck that far off.
 */
export const OSM_ROADS_DECK_MARGIN_M = 400

export type Bounds = readonly [west: number, south: number, east: number, north: number]

/** A tile's bounds in degrees, grown by `margin` metres on every side. */
export function tileBounds(z: number, x: number, y: number, margin = 0): Bounds {
  const n = 2 ** z
  const lng = (column: number) => (column / n) * 360 - 180
  const lat = (row: number) => (Math.atan(Math.sinh(Math.PI * (1 - (2 * row) / n))) * 180) / Math.PI
  const [south, north] = [lat(y + 1), lat(y)]
  const dLat = margin / 110_574
  // Longitude degrees are shortest towards the pole, so the far edge sets the margin.
  const widest = Math.min(89, Math.max(Math.abs(south), Math.abs(north)))
  const dLng = margin / (111_320 * Math.cos((widest * Math.PI) / 180))
  return [
    Math.max(-180, lng(x) - dLng),
    Math.max(-90, south - dLat),
    Math.min(180, lng(x + 1) + dLng),
    Math.min(90, north + dLat),
  ]
}

export interface RoadRows {
  ways: { id: number; nodes: number[]; tags: RawTags }[]
  nodes: { id: number; lat: number; lng: number; tags: RawTags }[]
}

/** This instance has no raw ways and nodes to serve, in its database or in a file. */
export class RawOsmUnavailable extends Error {}

/** Postgres's codes for a table and a column that do not exist. */
const UNDEFINED_TABLE = '42P01'
const UNDEFINED_COLUMN = '42703'

/**
 * Ways are found through geo_places' spatial indexes, then read whole from
 * osm2pgsql's own middle tables: geo_places keeps neither node ids nor the tags
 * of nodes that are not places. Nothing here is derived by an import step.
 *
 * The first three branches match a partial index (highway lines, parking areas);
 * the others, closed ways stored as areas and what is no road at all, use the
 * plain spatial index.
 */
export async function readRoadRows(near: Bounds, far: Bounds, sql: Sql = connection): Promise<RoadRows> {
  const rows = await sql<{ kind: 'w' | 'n'; id: number; lat: number; lng: number; nodes: number[]; tags: RawTags }[]>`
    WITH near AS MATERIALIZED (
      SELECT ST_MakeEnvelope(${near[0]}::float8, ${near[1]}::float8, ${near[2]}::float8, ${near[3]}::float8, 4326) AS box
    ), far AS MATERIALIZED (
      SELECT ST_MakeEnvelope(${far[0]}::float8, ${far[1]}::float8, ${far[2]}::float8, ${far[3]}::float8, 4326) AS box
    ), found AS MATERIALIZED (
      SELECT g.osm_id FROM geo_places g, near
      WHERE g.geom && near.box AND ST_Intersects(g.geom, near.box) AND g.osm_type = 'W'
        AND g.geom_type = 'line' AND g.tags ? 'highway'
        AND (g.tags->>'highway' = ANY(${MOTOR}) OR g.tags->>'highway' = ANY(${PATHWAYS})
          OR g.tags->>'footway' IN ('sidewalk', 'crossing', 'traffic_island')
          OR g.tags->>'path' IN ('sidewalk', 'crossing')
          OR g.tags->>'cycleway' = 'crossing')
      UNION
      SELECT g.osm_id FROM geo_places g, far
      WHERE g.geom && far.box AND ST_Intersects(g.geom, far.box) AND g.osm_type = 'W'
        AND g.geom_type = 'line' AND g.tags ? 'highway' AND g.tags->>'highway' = ANY(${FAST})
      UNION
      SELECT g.osm_id FROM geo_places g, near
      WHERE g.geom && near.box AND ST_Intersects(g.geom, near.box) AND g.osm_type = 'W'
        AND g.geom_type = 'area' AND g.tags->>'amenity' = 'parking'
      UNION
      SELECT g.osm_id FROM geo_places g, near
      WHERE g.geom && near.box AND ST_Intersects(g.geom, near.box) AND g.osm_type = 'W'
        AND g.geom_type = 'area'
        AND (g.tags ? 'area:highway' OR g.tags->>'highway' = ANY(${PATHWAYS})
          OR g.tags->>'amenity' = 'parking_space'
          OR g.tags->>'road_marking' = 'restriction' OR g.tags->>'traffic_calming' = 'painted_island'
          OR (g.tags->>'layer' = ANY(${RAISED}) AND (g.tags->>'landuse' = ANY(${PLANTED.landuse})
            OR g.tags->>'leisure' = ANY(${PLANTED.leisure}) OR g.tags->>'natural' = ANY(${PLANTED.natural})))
          OR (g.tags->>'highway' = ANY(${MOTOR}) AND COALESCE(g.tags->>'area', 'no') = 'no'))
      UNION
      SELECT g.osm_id FROM geo_places g, near
      WHERE g.geom && near.box AND ST_Intersects(g.geom, near.box) AND g.osm_type = 'W'
        AND (g.tags->>'railway' = ANY(${RAILWAYS}) OR g.tags->>'public_transport' = 'platform'
          OR g.tags->>'man_made' = 'pier' OR g.tags->>'barrier' = 'kerb' OR g.tags->>'aeroway' = 'runway')
    ), ways AS MATERIALIZED (
      SELECT w.id, w.nodes, w.tags FROM found JOIN planet_osm_ways w ON w.id = found.osm_id
    ), refs AS (
      SELECT unnest(nodes) AS id FROM ways
      UNION
      SELECT g.osm_id FROM geo_places g, near
      WHERE g.osm_type = 'N' AND g.geom_type = 'point' AND g.geom && near.box
        AND g.tags @> '{"amenity":"waste_disposal"}'
    )
    SELECT 'w' AS kind, id::float8 AS id, NULL::int AS lat, NULL::int AS lng, to_json(nodes) AS nodes, tags FROM ways
    UNION ALL
    SELECT 'n', n.id::float8, n.lat, n.lon, NULL, n.tags FROM refs JOIN planet_osm_nodes n USING (id)
  `.catch((error) => {
    if ((error as { code?: string }).code === UNDEFINED_TABLE) throw new RawOsmUnavailable()
    throw error
  })
  const out: RoadRows = { ways: [], nodes: [] }
  for (const { kind, id, lat, lng, nodes, tags } of rows) {
    if (kind === 'w') out.ways.push({ id, nodes, tags })
    else out.nodes.push({ id, lat, lng, tags })
  }
  // With --flat-nodes the coordinates live in a file Postgres cannot read.
  if (out.ways.length && !out.nodes.length) throw new RawOsmUnavailable()
  return out
}

type DeckRow = {
  kind: DeckKind; layer: number; grounded: [boolean, boolean]; ways: string[]; what: string | null
  line: [number, number][]; heights: number[]; edges: [number, number]; lefts: number[] | null; rights: number[] | null
}

/** The longest a tile waits for its decks. They take a few milliseconds. */
const DECKS_LIMIT_MS = 2000

/**
 * The bridge decks near a tile, from the table Build Bridge Decks fills: joined
 * when the tile is made, so roads kept in a file need no rebuilding when heights
 * change. None where that has not run.
 */
export async function readDecks(near: Bounds, sql: Sql = connection, limitMs = DECKS_LIMIT_MS): Promise<TileDeck[]> {
  const query = sql<DeckRow[]>`
    SELECT d.kind, d.layer, d.grounded, d.ways::text[] AS ways, w.what, ST_AsGeoJSON(d.geom, 7)::json->'coordinates' AS line,
           d.heights, d.edges, d.left_edges AS lefts, d.right_edges AS rights
    FROM bridge_decks d
    LEFT JOIN LATERAL (
      SELECT COALESCE(g.tags->>'railway', g.tags->>'highway') AS what FROM geo_places g
      WHERE g.osm_type = 'W' AND g.osm_id = d.ways[1] LIMIT 1) w ON true
    WHERE d.geom && ST_MakeEnvelope(${near[0]}::float8, ${near[1]}::float8, ${near[2]}::float8, ${near[3]}::float8, 4326)
    ORDER BY d.id
  `
  // Cancelled where it runs, or taken out of the queue for a connection.
  const limit = setTimeout(() => query.cancel(), limitMs)
  const rows = await query.catch((error) => {
    if ((error as { code?: string }).code === UNDEFINED_TABLE) return []
    throw error
  }).finally(() => clearTimeout(limit))
  return rows.flatMap((row) => {
    const sides = row.lefts?.length === row.line.length && row.rights?.length === row.line.length
    if (row.line.length < 2 || row.heights.length !== row.line.length) return []
    const deck = deckWithin({
      kind: row.kind, layer: row.layer, grounded: row.grounded, whole: [true, true], what: row.what ?? '', ways: row.ways.map(Number),
      points: row.line, heights: row.heights, edges: sides ? row.lefts!.map((left, i) => [left, row.rights![i]] as const) : [row.edges],
    }, near)
    return deck ? [deck] : []
  })
}

type ApproachRow = { layer: number; what: string | null; ways: number[]; line: [number, number][]; heights: number[]; half: number }

/**
 * The roads on from the decks near a tile, where a deck's end stands over the
 * terrain: sent as roads on the ground whose height is not the terrain's. None
 * where the decks were built before they had any.
 */
export async function readApproaches(near: Bounds, sql: Sql = connection, limitMs = DECKS_LIMIT_MS): Promise<TileDeck[]> {
  const query = sql<ApproachRow[]>`
    SELECT d.layer, w.what, a.ways, a.line, a.heights, a.half
    FROM bridge_decks d
    CROSS JOIN LATERAL jsonb_to_recordset(d.approaches) AS a(ways jsonb, line jsonb, heights jsonb, half float8)
    LEFT JOIN LATERAL (
      SELECT g.tags->>'highway' AS what FROM geo_places g
      WHERE g.osm_type = 'W' AND g.osm_id = (a.ways->>0)::bigint LIMIT 1) w ON true
    WHERE d.approaches IS NOT NULL
      AND d.geom && ST_MakeEnvelope(${near[0]}::float8, ${near[1]}::float8, ${near[2]}::float8, ${near[3]}::float8, 4326)
    ORDER BY d.id
  `
  const limit = setTimeout(() => query.cancel(), limitMs)
  const rows = await query.catch((error) => {
    if ([UNDEFINED_TABLE, UNDEFINED_COLUMN].includes((error as { code?: string }).code ?? '')) return []
    throw error
  }).finally(() => clearTimeout(limit))
  return rows.flatMap((row) => {
    if (row.line.length < 2 || row.heights.length !== row.line.length) return []
    const road = deckWithin({
      kind: 'road', onGround: true, layer: row.layer, grounded: [false, false], whole: [true, true], what: row.what ?? '', ways: row.ways,
      points: row.line, heights: row.heights, edges: [[row.half, row.half]],
    }, near)
    return road ? [road] : []
  })
}

/** How long to go on without looking again whether the tables, or a newer file, are there. */
const RECHECK_MS = 60 * 1000

type ReadRoads = (near: Bounds, far: Bounds) => Promise<RoadRows>

/**
 * Reads roads from a file made by scripts/build-osm-roads.ts. A file that is
 * missing or damaged makes the read unavailable and nothing else. One moved into
 * place is picked up within a minute, without a restart.
 */
export function createRoadFileReader(path: string, recheckMs = RECHECK_MS): ReadRoads {
  let file: RoadFile | null = null
  let seen = ''
  let checkedAt = -Infinity
  let checking: Promise<void> | null = null

  async function check() {
    const found = await stat(path).catch(() => null)
    const now = found ? `${found.ino} ${found.size} ${found.mtimeMs}` : 'missing'
    if (now !== seen) {
      const old = file
      file = null
      try {
        if (found) {
          file = await RoadFile.open(path)
          console.log(`[osm-roads] ${file.cells} cells from ${path}, OSM data of ${file.info.osmDate ?? 'unknown date'}`)
        }
      } catch (error) {
        console.error(`[osm-roads] cannot use ${path}:`, error instanceof Error ? error.message : error)
      }
      seen = now
      // Reads under way still hold the old one.
      if (old) setTimeout(() => void old.close().catch(() => {}), 30_000).unref()
    }
    checkedAt = performance.now()
  }

  return async (near, far) => {
    if (performance.now() - checkedAt > recheckMs) await (checking ??= check().finally(() => (checking = null)))
    if (!file) throw new RawOsmUnavailable()
    return file.read(near, far).catch((error) => {
      console.error(`[osm-roads] cannot read ${path}:`, error instanceof Error ? error.message : error)
      throw new RawOsmUnavailable()
    })
  }
}

/** Reads from `first`, and from `second` for as long as `first` has nothing to offer. */
export function readEither(first: ReadRoads, second: ReadRoads, recheckMs = RECHECK_MS): ReadRoads {
  let skipUntil = -Infinity
  return async (near, far) => {
    if (performance.now() >= skipUntil) {
      try {
        return await first(near, far)
      } catch (error) {
        if (!(error instanceof RawOsmUnavailable)) throw error
        skipUntil = performance.now() + recheckMs
      }
    }
    return second(near, far)
  }
}

const EMPTY = new Uint8Array(0)

/** Build one tile from its rows and the decks near it. Standalone disposal points can be the only features. */
export function buildRoadTile(z: number, x: number, y: number, rows: RoadRows, decks: readonly TileDeck[] = []): Uint8Array {
  const ways: RoadWay[] = rows.ways.map((way) => ({ ...way, tags: roadWayTags(way.tags) }))
  const nodes: RoadNode[] = rows.nodes.map((node) => ({ ...node, tags: roadNodeTags(node.tags) }))
  if (!ways.length && !nodes.length && !decks.length) return EMPTY
  const roads = encodeRoadTile({ z, x, y, margin: OSM_ROADS_MARGIN_M, fastMargin: OSM_ROADS_FAST_MARGIN_M, nodes, ways })
  return decks.length ? Buffer.concat([roads, encodeDecks(decks)]) : roads
}

/** Tiles read from the database at once. The rest wait, so a map opening cannot take the pool from search. */
const MAX_READS = 4
const CACHE_BYTES = 64 * 1024 * 1024
/** Short beside the daily OSM update, long enough to carry a busy place. */
const CACHE_TTL_MS = 60 * 60 * 1000
/** How long a tile whose decks could not be read is good for, here and in caches outside. */
export const WITHOUT_DECKS_TTL_S = 60
/** After decks could not be read, how long tiles go without instead of each waiting to find out. */
const DECKS_PAUSE_MS = 10 * 1000

export interface RoadTile {
  /** Empty when no road or deck comes near. */
  bytes: Uint8Array
  /** Set when the decks could not be read: the roads are right, but keep it only briefly. */
  withoutDecks?: true
}

/**
 * Reads decks, or null when that fails: the roads may come from a file that
 * needs no database, so they are not to go down with it. Says so once, until it
 * works again.
 */
function decksOrNone(read: (near: Bounds) => Promise<TileDeck[]>, pauseMs: number) {
  let failing = false
  let skipUntil = -Infinity
  return async (near: Bounds): Promise<TileDeck[] | null> => {
    if (performance.now() < skipUntil) return null
    try {
      const decks = await read(near)
      if (failing) console.log('[osm-roads] bridge decks can be read again')
      failing = false
      return decks
    } catch (error) {
      if (!failing) console.error('[osm-roads] cannot read bridge decks, sending roads without them:', error instanceof Error ? error.message : error)
      failing = true
      skipUntil = performance.now() + pauseMs
      return null
    }
  }
}

export function createRoadTiles(
  read: ReadRoads = readRoadRows,
  maxReads = MAX_READS,
  readDecksNear: (near: Bounds) => Promise<TileDeck[]> = async () => [],
  pauseMs = DECKS_PAUSE_MS,
) {
  const decksNear = decksOrNone(readDecksNear, pauseMs)
  const cache = new LRUCache<string, RoadTile>({
    maxSize: CACHE_BYTES,
    sizeCalculation: (tile) => tile.bytes.byteLength + 64,
    ttl: CACHE_TTL_MS,
  })
  const building = new Map<string, Promise<RoadTile>>()
  const waiting: (() => void)[] = []
  let reading = 0

  async function build(z: number, x: number, y: number): Promise<RoadTile> {
    if (reading >= maxReads) await new Promise<void>((resolve) => waiting.push(resolve))
    else reading++
    try {
      const [rows, decks] = await Promise.all([
        read(tileBounds(z, x, y, OSM_ROADS_MARGIN_M), tileBounds(z, x, y, OSM_ROADS_FAST_MARGIN_M)),
        decksNear(tileBounds(z, x, y, OSM_ROADS_DECK_MARGIN_M)),
      ])
      const bytes = buildRoadTile(z, x, y, rows, decks ?? [])
      return decks ? { bytes } : { bytes, withoutDecks: true }
    } finally {
      // Hand the slot straight to the next in line, or give it back.
      const next = waiting.shift()
      if (next) next()
      else reading--
    }
  }

  return async function roadTile(z: number, x: number, y: number): Promise<RoadTile> {
    const key = `${z}/${x}/${y}`
    const hit = cache.get(key)
    if (hit) return hit
    const running = building.get(key)
    if (running) return running
    const work = build(z, x, y)
      .then((tile) => {
        cache.set(key, tile, tile.withoutDecks && { ttl: WITHOUT_DECKS_TTL_S * 1000 })
        return tile
      })
      .finally(() => building.delete(key))
    building.set(key, work)
    return work
  }
}

/** Where scripts/build-osm-roads.ts leaves the file, on the volume the API and the worker share. */
export const roadFilePath = () => process.env.OSM_ROADS_FILE || '/data/osm-roads.osmr'

export const roadTile = createRoadTiles(
  readEither((near, far) => readRoadRows(near, far), createRoadFileReader(roadFilePath())),
  MAX_READS,
  async (near) => (await Promise.all([readDecks(near), readApproaches(near)])).flat(),
)
