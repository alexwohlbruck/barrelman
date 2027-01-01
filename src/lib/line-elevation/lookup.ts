import { LRUCache } from 'lru-cache'
import { connection } from '../../db'
import { mercator, metresPerUnit, unprojected, type Bounds } from '../bridge-mesh/decks'
import { Dem, DEM_ZOOM } from '../bridge-decks/dem'
import { tunnelsIn } from '../tunnel-cuts/way-rows'
import { deckSource, settledTunnels, tunnelSources, TUNNEL_MARGIN, type DeckRow, type HeightSource } from './sources'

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
  if (!ground) return sunk
  const job = settling.then(() => settledTunnels(sunk, p => ground.get(p) ?? NaN))
  settling = job.catch(() => undefined)
  return job
}

/** The decks and tunnels a line within `box` may ride. */
export async function sourcesIn(box: Bounds, bores = tunnelsNear(box)): Promise<HeightSource[]> {
  const [w, s, e, n] = grown(box, DECK_MARGIN).degrees
  const [deckRows, tunnels] = await Promise.all([
    connection<DeckRow[]>`
      SELECT id, layer, ways::text[] AS ways, kind, edges, heights, ground, step, ST_AsGeoJSON(geom)::json->'coordinates' AS coords
      FROM bridge_decks WHERE geom && ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`,
    bores,
  ])
  return [...deckRows.map(row => deckSource(row, mercator)).filter((s): s is HeightSource => s !== null), ...tunnels]
}

export const readLineSources: LineSources = (z, x, y) => sourcesIn(tileBounds(z, x, y))

/**
 * Sources by tile, read once however many ask at the same time, and kept a
 * while. With `stale`, a tile past its time is still answered from while it is
 * read again, so nobody waits for one that was ever read.
 */
export function cachedLineSources<T = HeightSource>(
  read: (z: number, x: number, y: number) => Promise<T[]>,
  { max = 2000, ttl = 600_000, stale = false } = {},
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
        cache.set(key, sources)
        return sources
      }).finally(() => pending.delete(key))
      pending.set(key, job)
    }
    if (!hit) return job
    job.catch(error => console.warn('[line elevation] refresh:', error))
    return Promise.resolve(hit)
  }
}
