import { LRUCache } from 'lru-cache'
import { connection } from '../../db'
import { mercator, metresPerUnit, unprojected, type Bounds, type Point } from '../bridge-mesh/decks'
import { Dem, DEM_ZOOM } from '../bridge-decks/dem'
import { tunnelsIn } from '../tunnel-cuts/way-rows'
import { boreLines, boreSource, withGroundPoints, type BorePiece, type CutLine } from './bores'
import { DEPTH, deckSource, settledTunnels, tunnelSources, TUNNEL_MARGIN, type DeckRow, type HeightSource } from './sources'

/** The terrain tunnels are settled under, kept across tiles: a decoded tile is about 1 MB. */
const dem = new Dem(undefined, { zoom: DEM_ZOOM, minZoom: DEM_ZOOM - 5, capacity: 48, concurrency: 8 })

/** The decks and tunnels lines in a tile may ride. */
export type LineSources = (z: number, x: number, y: number) => Promise<HeightSource[]>

/** Metres past a tile its decks are read: as far as a line in its buffer reaches. */
const DECK_MARGIN = 60

/** Mercator `bounds` grown by `metres`, and the same box in degrees. */
export function grown(bounds: Bounds, metres: number): { bounds: Bounds; degrees: [number, number, number, number] } {
  const pad = metres / metresPerUnit((bounds.minY + bounds.maxY) / 2)
  const out = { minX: bounds.minX - pad, minY: bounds.minY - pad, maxX: bounds.maxX + pad, maxY: bounds.maxY + pad }
  const [w, north] = unprojected([out.minX, out.minY])
  const [e, south] = unprojected([out.maxX, out.maxY])
  return { bounds: out, degrees: [w, south, e, north] }
}

export function tileBounds(z: number, x: number, y: number): Bounds {
  const n = 2 ** z
  return { minX: x / n, minY: y / n, maxX: (x + 1) / n, maxY: (y + 1) / n }
}

/** Tunnels are settled one box after another: each lets other requests in, but all at once they would leave them little. */
let settling: Promise<unknown> = Promise.resolve()

/** The tunnels a line within `box` may run through. */
export async function tunnelsNear(box: Bounds): Promise<HeightSource[]> {
  const { bounds, degrees } = grown(box, TUNNEL_MARGIN)
  const [w, s, e, n] = degrees
  const [ways, cuts] = await Promise.all([
    tunnelsIn(connection, degrees, { underground: true }),
    connection<Array<{ portal: number[] }>>`
      SELECT ST_AsGeoJSON(ST_PointN(geom, at + 1))::json->'coordinates' AS portal
      FROM tunnel_cuts WHERE geom && ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`,
  ])
  const sunk = tunnelSources(ways, bounds, cuts.flatMap(c => (c.portal ? [mercator(c.portal)] : [])))
  if (!sunk.length) return sunk
  const points = sunk.flatMap(t => t.points)
  // Read at once: by the time it is this box's turn another may have dropped its terrain.
  const ground = await dem.load(points).then(
    () => new Map(points.map(p => [p, dem.at(p)])),
    error => (console.warn('[line elevation] terrain:', error), null),
  )
  if (!ground) return sunk.map(t => ({ ...t, unread: true }))
  const job = settling.then(() => settledTunnels(sunk, p => ground.get(p) ?? NaN))
  settling = job.catch(() => undefined)
  return job
}

const lineOf = (coords: number[][]) => coords.map(c => mercator(c))
/** Metres around a tunnel's end its cut is read in. */
const CUT_MARGIN = 30

/**
 * The tunnels a path within `box` may run through, each at the heights of
 * tunnel_bores, led out to the open ground down its cuts. A tunnel without one
 * is sunk as `tunnelsNear` does; so are all of them in a database that has
 * none yet.
 */
export async function boresNear(box: Bounds): Promise<HeightSource[]> {
  const [w, s, e, n] = grown(box, DECK_MARGIN).degrees
  const [{ built }] = await connection<Array<{ built: boolean }>>`SELECT to_regclass('tunnel_bores') IS NOT NULL AS built`
  if (!built) return tunnelsNear(box)
  const area = connection`ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`
  const [pieces, ways] = await Promise.all([
    connection<Array<Omit<BorePiece, 'way' | 'points'> & { way: string; coords: number[][] }>>`
      SELECT way::text AS way, piece, kind, half, floor, starts, ends, ST_AsGeoJSON(geom, 15)::json->'coordinates' AS coords
      FROM tunnel_bores WHERE way IN (SELECT way FROM tunnel_bores WHERE geom && ${area})`,
    tunnelsIn(connection, [w, s, e, n], { underground: true }),
  ])
  const known = new Set(pieces.map(p => Number(p.way)))
  const rest = ways.some(way => way.id !== undefined && !known.has(way.id)) ? (await tunnelsNear(box)).filter(t => !t.ways.some(way => known.has(way))) : []
  if (!pieces.length) return rest

  const mouths = pieces.flatMap(p => [...(p.starts ? [p.coords[0]] : []), ...(p.ends ? [p.coords.at(-1)!] : [])])
  const pad = CUT_MARGIN / 111320
  const cuts = await connection<Array<Omit<CutLine, 'points'> & { coords: number[][] }>>`
    SELECT DISTINCT ON (c.id) c.kind, c.at, c.open, c.floor, ST_AsGeoJSON(c.geom, 15)::json->'coordinates' AS coords
    FROM unnest(${mouths.map(m => m[0])}::float8[], ${mouths.map(m => m[1])}::float8[]) AS m(lng, lat)
    JOIN tunnel_cuts c ON c.anchor && ST_Expand(ST_SetSRID(ST_MakePoint(m.lng, m.lat), 4326), ${pad})`
  const lines = boreLines(pieces.map(p => ({ ...p, way: Number(p.way), points: lineOf(p.coords) })), cuts.map(c => ({ ...c, points: lineOf(c.coords) })))
    .map(line => ({ ...line, ...withGroundPoints(line) }))
  const points = lines.flatMap(l => l.points)
  const ground = await dem.load(points).then(
    () => new Map(points.map(p => [p, dem.at(p)])),
    error => (console.warn('[line elevation] terrain:', error), null),
  )
  const bores = lines.map(l => boreSource(l, p => ground?.get(p) ?? NaN, -DEPTH[l.kind]))
  return [...(ground ? bores : bores.map(b => ({ ...b, unread: true }))), ...rest]
}

/** The decks and tunnels a line within `box` may ride. */
export async function sourcesIn(box: Bounds): Promise<HeightSource[]> {
  const [w, s, e, n] = grown(box, DECK_MARGIN).degrees
  const [deckRows, tunnels] = await Promise.all([
    connection<DeckRow[]>`
      SELECT ways::text[] AS ways, kind, edges, heights, ground, step, ST_AsGeoJSON(geom)::json->'coordinates' AS coords
      FROM bridge_decks WHERE geom && ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`,
    tunnelsNear(box),
  ])
  return [...deckRows.map(row => deckSource(row, mercator)).filter((s): s is HeightSource => s !== null), ...tunnels]
}

export const readLineSources: LineSources = (z, x, y) => sourcesIn(tileBounds(z, x, y))

/**
 * Sources by tile, read once however many ask at the same time, and kept a
 * while. With `stale`, a tile past its time is still answered from while it is
 * read again, so nobody waits for one that was ever read. An answer that is
 * not `whole` is kept for `retry` only, and never in place of one that is.
 */
export function cachedLineSources<T = HeightSource>(
  read: (z: number, x: number, y: number) => Promise<T[]>,
  { max = 2000, ttl = 600_000, stale = false, retry = 60_000, whole = () => true }: { max?: number; ttl?: number; stale?: boolean; retry?: number; whole?: (sources: T[]) => boolean } = {},
): (z: number, x: number, y: number) => Promise<T[]> {
  const cache = new LRUCache<string, T[]>({ max, ttl, allowStale: stale, noDeleteOnStaleGet: stale })
  const pending = new Map<string, Promise<T[]>>()
  return (z, x, y) => {
    const key = `${z}/${x}/${y}`
    const hit = cache.get(key)
    if (hit && cache.has(key)) return Promise.resolve(hit)
    let job = pending.get(key)
    if (!job) {
      job = read(z, x, y).then(sources => {
        if (whole(sources)) {
          cache.set(key, sources)
          return sources
        }
        const kept = hit && whole(hit) ? hit : sources
        cache.set(key, kept, { ttl: Math.min(ttl, retry) })
        return kept
      }).finally(() => pending.delete(key))
      pending.set(key, job)
    }
    if (!hit || !whole(hit)) return job
    job.catch(error => console.warn('[line elevation] refresh:', error))
    return Promise.resolve(hit)
  }
}
