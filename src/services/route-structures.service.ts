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
import { executeWithin } from '../lib/bounded-query'
import { mercator, type Point } from '../lib/bridge-mesh/decks'
import { cachedLineSources, readLineSources } from '../lib/line-elevation/lookup'
import { deckSource, type DeckRow, type HeightSource } from '../lib/line-elevation/sources'
import { pathStructures, positionAt, type Carrier, type HeightSourceName, type PathLine, type PathStructure, type TaggedStretch } from '../lib/route-structures/profile'
import { taggedStretches, wayIdsOf, type StructureTags } from '../lib/route-structures/tagged'
import type { Execute } from './route-context.service'

const BUDGET_MS = 600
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
  decks(ways: number[], boxes: Box[]): Promise<Carrier[]>
  tunnels(tile: [x: number, y: number]): Promise<Carrier[]>
}

type Row = DeckRow & { id: string; layer: number; height_source?: HeightSourceName | null }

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
  return { id: row.id, kind: 'bridge', layer: row.layer, ways, points, heights, lifts, half, ...(row.height_source && { source: row.height_source }) }
}

const tunnelCarrier = ({ points, heights, lifts, relative, half, ways }: HeightSource): Carrier => (
  { kind: 'tunnel', ways, points, heights: relative ? null : heights, lifts, half, source: 'estimated' })

/** The decks and tunnels in a tile, kept between requests. */
export const lineSources = cachedLineSources(readLineSources)

/** Tunnels a path can run through, by tile. A day old at most: they change with an import only. */
const tunnelSourcesIn = cachedLineSources(
  async (z, x, y) => (await lineSources(z, x, y)).filter(s => s.kind !== 'rail' && !s.deck),
  { ttl: 24 * 3_600_000 },
)

export const routeStructureSource = (execute: Execute): RouteStructureSource => ({
  async tags(ids) {
    const rows: Array<StructureTags & { id: string | number }> = await execute(sql`
      SELECT osm_id AS id, tags->>'bridge' AS bridge, tags->>'tunnel' AS tunnel, tags->>'covered' AS covered, tags->>'layer' AS layer
      FROM geo_places WHERE osm_type = 'W' AND osm_id = ANY(${bigints(ids)}::bigint[])
    `, BUDGET_MS)
    return new Map(rows.map(({ id, ...tags }) => [Number(id), tags]))
  },

  async decks(ways, boxes) {
    const rows: Row[] = await execute(sql`
      WITH near AS MATERIALIZED (
        SELECT DISTINCT d.id
        FROM ${boxRows(boxes)}
        JOIN bridge_decks d ON d.geom && ST_MakeEnvelope(b.w, b.s, b.e, b.n, 4326) AND d.ways && ${bigints(ways)}::bigint[]
      )
      SELECT d.id, d.layer, d.kind, to_json(d.ways::text[]) AS ways, to_json(d.edges) AS edges, to_json(d.heights) AS heights,
             to_json(d.ground) AS ground, d.step::float8 AS step, ST_AsGeoJSON(d.geom)::json->'coordinates' AS coords,
             ${heightSourceOf}
      FROM near JOIN bridge_decks d USING (id) CROSS JOIN ${unkept} ORDER BY d.id
    `, BUDGET_MS)
    return rows.map(deckCarrier).filter((c): c is Carrier => c !== null)
  },

  async tunnels([x, y]) {
    return (await tunnelSourcesIn(TUNNEL_ZOOM, x, y)).map(tunnelCarrier)
  },
})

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
    const ids = wayIdsOf(details)
    const tags = ids.length && ids.length <= MAX_WAYS ? await source.tags(ids) : new Map<number, StructureTags>()
    const tagged = taggedStretches(distances, details, tags)
    if (!tagged.length) return []
    const path: PathLine = { points: coordinates.map((c): Point => mercator([c[0], c[1]])), distances }
    const of = (kind: string) => tagged.filter(s => s.kind === kind && s.way !== undefined)
    const length = (s: TaggedStretch) => s.endDistance - s.startDistance
    const bridges = of('bridge').sort((a, b) => length(b) - length(a)).slice(0, MAX_BRIDGES)
    const bridgeWays = [...new Set(bridges.map(s => s.way!))]
    const boxes = bridges.map(s => boxOf(s, coordinates, distances))
    const [decks, tunnels] = await Promise.all([
      bridges.length ? source.decks(bridgeWays, boxes) : [],
      within(Promise.all(tunnelTiles(path, of('tunnel')).map(tile => source.tunnels(tile))).then(all => all.flat()), [] as Carrier[]),
    ])
    return pathStructures(path, tagged, [...decks, ...tunnels])
  } catch (error) {
    console.warn('[route structures]', error)
    return undefined
  }
}
