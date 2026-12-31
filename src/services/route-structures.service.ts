/**
 * The bridges, tunnels and covered ways along a path, with the height the path
 * has there: on a bridge from bridge_decks, the same rows the road tiles send,
 * so a map lays the path on the deck it draws; in a tunnel from the bores
 * lines on the map are sunk by.
 *
 * Heights are never guessed here. A structure whose height is not known, or
 * not read within the budget, is listed without one.
 */
import { sql } from 'drizzle-orm'
import { AREA_PATH_WAY_ID_BASE } from '../lib/area-paths/round-path'
import { executeWithin } from '../lib/bounded-query'
import { mercator, type Point } from '../lib/bridge-mesh/decks'
import { LRUCache } from 'lru-cache'
import { cachedLineSources, sourcesIn, tileBounds, tunnelsNear } from '../lib/line-elevation/lookup'
import { deckSource, type DeckRow, type HeightSource } from '../lib/line-elevation/sources'
import { pathStructures, positionAt, type Carrier, type HeightSourceName, type PathLine, type PathStructure, type TaggedStretch } from '../lib/route-structures/profile'
import { taggedStretches, wayIdsOf, type StructureTags } from '../lib/route-structures/tagged'
import type { Execute } from './route-context.service'

const BUDGET_MS = 600
/** Milliseconds a path waits for tunnels nobody has asked about yet. The next one finds them. */
const TUNNEL_WAIT_MS = 250
/** How long a way's tags and decks are kept. An import may change them. */
const KEEP_MS = 3_600_000
const KEEP_WAYS = 50_000
/** Longer paths are answered without structures. */
const MAX_METERS = 300_000
const MAX_WAYS = 5_000
/** Bridge stretches read for heights, longest first past this many. */
const MAX_BRIDGES = 500
/** Degrees around a bridge's stretch its deck is looked for in. */
const DECK_PAD = 0.0002
/** Tunnels are read by tiles of this zoom, kept between requests, so the same tunnel is the same height on every route. */
export const TUNNEL_ZOOM = 14
/** Metres between the places a tunnel's tiles are looked up at. */
const TUNNEL_PROBE = 300
const MAX_TUNNEL_TILES = 16

export type Box = [west: number, south: number, east: number, north: number]

export interface RouteStructureSource {
  tags(ids: number[]): Promise<Map<number, StructureTags>>
  /** The decks of any of `ways` near any of `boxes`. */
  decks(ways: number[], boxes: Box[], onIncomplete?: () => void): Promise<Carrier[]>
  tunnels(tile: [x: number, y: number]): Promise<Carrier[]>
}

type Row = DeckRow & { id: string | null; layer: number; height_source?: HeightSourceName | null; known?: Array<string> | null }

/**
 * What the heights of the deck `d` rest on, null where that was not kept. In a
 * database without the column the name is that of `unkept`, not an error.
 */
const heightSourceOf = sql`(SELECT height_source FROM bridge_decks AS own WHERE own.id = d.id) AS height_source`
const unkept = sql`(SELECT NULL::text AS height_source) AS unkept`

/** Boxes as rows of b(w, s, e, n), for an index on geom to be asked once per box. */
const boxRows = (boxes: Box[]) => {
  const side = (k: number) => `{${boxes.map(b => b[k]).join(',')}}`
  return sql`unnest(${side(0)}::float8[], ${side(1)}::float8[], ${side(2)}::float8[], ${side(3)}::float8[]) AS b(w, s, e, n)`
}
const bigints = (ids: number[]) => `{${ids.join(',')}}`

/** A bridge_decks row as a carrier. */
export function deckCarrier(row: Row): Carrier | null {
  const source = deckSource(row, mercator)
  if (!source) return null
  const { points, heights, lifts, half, ways } = source
  return { id: row.id ?? undefined, kind: 'bridge', layer: row.layer, ways, points, heights, lifts, half, ...(row.height_source && { source: row.height_source }) }
}

const tunnelCarrier = ({ points, heights, lifts, relative, half, ways }: HeightSource): Carrier => (
  { kind: 'tunnel', ways, points, heights: relative ? null : heights, lifts, half, source: 'estimated' })

/** The settled tunnels near a tile, for routes and transit alike. Read again after a day: they change with an import only. */
const tunnelsAt = cachedLineSources((z, x, y) => tunnelsNear(tileBounds(z, x, y)), { ttl: 24 * 3_600_000, stale: true })

/** The decks and tunnels in a tile, kept between requests. */
export const lineSources = cachedLineSources((z, x, y) => sourcesIn(tileBounds(z, x, y), tunnelsAt(z, x, y)), { stale: true })

/** Tunnels a path can run through, by tile. */
const tunnelCarriersIn = cachedLineSources(
  async (z, x, y) => (await tunnelsAt(z, x, y)).filter(s => s.kind !== 'rail' && s.ways.length === 1 && s.lifts.every(l => l <= 0)).map(tunnelCarrier),
  { stale: true },
)

/**
 * Tags and decks are kept by way, as most routes in a city share its streets.
 * Only what a query answered is kept: one that ran out of time says nothing.
 */
export const routeStructureSource = (execute: Execute): RouteStructureSource => {
  const tagsOf = new LRUCache<number, StructureTags>({ max: KEEP_WAYS, ttl: KEEP_MS })
  const decksOf = new LRUCache<number, Carrier[]>({ max: KEEP_WAYS, ttl: KEEP_MS })

  return {
    async tags(ids) {
      const found = new Map<number, StructureTags>()
      const missing: number[] = []
      for (const id of ids) {
        const kept = tagsOf.get(id)
        if (kept) found.set(id, kept)
        else missing.push(id)
      }
      if (!missing.length) return found
      const rows: Array<StructureTags & { id: string | number }> = await execute(sql`
        SELECT osm_id AS id, tags->>'bridge' AS bridge, tags->>'tunnel' AS tunnel, tags->>'covered' AS covered, tags->>'layer' AS layer
        FROM geo_places WHERE osm_type = 'W' AND osm_id = ANY(${bigints(missing)}::bigint[])
      `, BUDGET_MS)
      for (const { id, ...tags } of rows) {
        found.set(Number(id), tags)
        tagsOf.set(Number(id), tags)
      }
      return found
    },

    async decks(ways, boxes, onIncomplete) {
      const found = new Map<string, Carrier>()
      const missing: number[] = []
      for (const way of ways) {
        const kept = decksOf.get(way)
        if (!kept) missing.push(way)
        else for (const deck of kept) found.set(deck.id!, deck)
      }
      if (missing.length) {
        // A way's decks are looked for along all of it, so they serve every path
        // on it. One geo_places lacks is looked for in the boxes, and not kept.
        // The answer has a row even without a deck, which one cut short has not.
        const rows: Row[] = await execute(sql`
          WITH known AS MATERIALIZED (
            SELECT osm_id AS way, ST_Expand(geom, ${DECK_PAD}) AS box FROM geo_places
            WHERE osm_type = 'W' AND osm_id = ANY(${bigints(missing)}::bigint[])
          ), near AS MATERIALIZED (
            SELECT d.id FROM known k JOIN bridge_decks d ON d.geom && k.box AND k.way = ANY(d.ways)
            UNION
            SELECT d.id FROM ${boxRows(boxes)} JOIN bridge_decks d ON d.geom && ST_MakeEnvelope(b.w, b.s, b.e, b.n, 4326)
              AND d.ways && ARRAY(SELECT unnest(${bigints(missing)}::bigint[]) EXCEPT SELECT way FROM known)
          ), decks AS (
            SELECT d.id, d.layer, d.kind, to_json(d.ways::text[]) AS ways, to_json(d.edges) AS edges, to_json(d.heights) AS heights,
                   to_json(d.ground) AS ground, d.step::float8 AS step, ST_AsGeoJSON(d.geom)::json->'coordinates' AS coords,
                   ${heightSourceOf}
            FROM near JOIN bridge_decks d USING (id) CROSS JOIN ${unkept}
          )
          SELECT decks.*, (SELECT to_json(array_agg(DISTINCT way::text)) FROM known) AS known
          FROM (SELECT 1) AS always LEFT JOIN decks ON true
        `, BUDGET_MS)
        if (!rows.length) onIncomplete?.()
        const read = rows.filter(row => row.id !== null).map(deckCarrier).filter((c): c is Carrier => c !== null)
        for (const deck of read) found.set(deck.id!, deck)
        for (const way of rows[0]?.known ?? []) decksOf.set(Number(way), read.filter(c => c.ways.includes(Number(way))))
      }
      return [...found.values()].sort((a, b) => (a.id! < b.id! ? -1 : 1))
    },

    tunnels: ([x, y]) => tunnelCarriersIn(TUNNEL_ZOOM, x, y),
  }
}

/** What the heights of these decks rest on, those it was kept for. */
export async function deckHeightSources(ids: string[], execute: Execute = executeWithin): Promise<Map<string, HeightSourceName>> {
  const rows: Array<{ id: string; height_source: HeightSourceName | null }> = await execute(sql`
    SELECT d.id, ${heightSourceOf} FROM bridge_decks d CROSS JOIN ${unkept}
    WHERE d.id IN (SELECT jsonb_array_elements_text(${JSON.stringify(ids)}::jsonb))
  `, BUDGET_MS)
  return new Map(rows.flatMap(r => (r.height_source ? [[r.id, r.height_source] as const] : [])))
}

export const dbRouteStructureSource = routeStructureSource(executeWithin)

function boxOf({ startDistance, endDistance }: TaggedStretch, coordinates: number[][], distances: number[]): Box {
  const box: Box = [Infinity, Infinity, -Infinity, -Infinity]
  for (let i = Math.max(0, lowerBound(distances, startDistance) - 1); i < distances.length; i++) {
    const [lng, lat] = coordinates[i]
    box[0] = Math.min(box[0], lng); box[1] = Math.min(box[1], lat); box[2] = Math.max(box[2], lng); box[3] = Math.max(box[3], lat)
    if (distances[i] >= endDistance) break
  }
  return [box[0] - DECK_PAD, box[1] - DECK_PAD, box[2] + DECK_PAD, box[3] + DECK_PAD]
}

function lowerBound(sorted: number[], value: number): number {
  let [lo, hi] = [0, sorted.length]
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (sorted[mid] < value) lo = mid + 1
    else hi = mid
  }
  return lo
}

/** The tiles tunnels lie in, west to east and north to south; none where they are too many to read at once. */
function tunnelTiles(path: PathLine, tunnels: TaggedStretch[]): Array<[number, number]> {
  const n = 2 ** TUNNEL_ZOOM
  const tiles = new Map<string, [number, number]>()
  for (const { startDistance, endDistance } of tunnels) {
    const steps = Math.max(1, Math.ceil((endDistance - startDistance) / TUNNEL_PROBE))
    for (let i = 0; i <= steps; i++) {
      const [x, y] = positionAt(path, startDistance + ((endDistance - startDistance) * i) / steps)
      const tile: [number, number] = [Math.floor(x * n), Math.floor(y * n)]
      tiles.set(tile.join(), tile)
    }
    if (tiles.size > MAX_TUNNEL_TILES) return []
  }
  return [...tiles.values()].sort((a, b) => a[0] - b[0] || a[1] - b[1])
}

/** `job`, or `late` once `ms` are spent or it fails. The job goes on, and its answer is kept for the next path. */
export function within<T>(job: Promise<T>, late: T, ms = BUDGET_MS): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  return Promise.race([job.catch(() => late), new Promise<T>(resolve => { timer = setTimeout(() => resolve(late), ms) })])
    .finally(() => clearTimeout(timer))
}

/** Whether a way is OSM's: the paths across a plaza have ids of their own, which nothing is on record for. */
const mapped = (way: number) => way < AREA_PATH_WAY_ID_BASE

export interface RouteStructureInput {
  coordinates: number[][]
  /** Metres along the path at each coordinate. */
  distances: number[]
  details?: Record<string, unknown[]>
}

/**
 * The structures along a path, in order, an empty list where it stays on the
 * ground. Undefined where they were not looked up: a path too long, or a graph
 * that says neither its ways nor its bridges.
 */
export async function getRouteStructures(input: RouteStructureInput, source: RouteStructureSource = dbRouteStructureSource): Promise<PathStructure[] | undefined> {
  const { coordinates, distances, details } = input
  if (coordinates.length < 2 || !(details?.osm_way_id || details?.road_environment) || distances[distances.length - 1] > MAX_METERS) return undefined
  try {
    const ids = wayIdsOf(details).filter(mapped)
    const tags = ids.length && ids.length <= MAX_WAYS ? await source.tags(ids) : new Map<number, StructureTags>()
    const tagged = taggedStretches(distances, details, tags)
    if (!tagged.length) return []
    const path: PathLine = { points: coordinates.map((c): Point => mercator([c[0], c[1]])), distances }
    const of = (kind: string) => tagged.filter(s => s.kind === kind && s.way !== undefined)
    const length = (s: TaggedStretch) => s.endDistance - s.startDistance
    const bridges = of('bridge').sort((a, b) => length(b) - length(a)).slice(0, MAX_BRIDGES)
    const bridgeWays = [...new Set(bridges.map(s => s.way!).filter(mapped))]
    const boxes = bridges.map(s => boxOf(s, coordinates, distances))
    const [decks, tunnels] = await Promise.all([
      bridgeWays.length ? source.decks(bridgeWays, boxes) : [],
      within(Promise.all(tunnelTiles(path, of('tunnel')).map(tile => source.tunnels(tile))).then(all => all.flat()), [] as Carrier[], TUNNEL_WAIT_MS),
    ])
    // A tunnel comes with every tile it runs near: the first is as good as the others.
    const bores = new Map<number, Carrier>()
    for (const bore of tunnels) if (!bores.has(bore.ways[0])) bores.set(bore.ways[0], bore)
    return pathStructures(path, tagged, [...decks, ...bores.values()])
  } catch (error) {
    console.warn('[route structures]', error)
    return undefined
  }
}
