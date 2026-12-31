/** Heights of the bridges and tunnels in an offline street graph, edge by edge. */
import type { Carrier, PathStructure } from '../lib/route-structures/profile'
import { structureOf, type StructureTags } from '../lib/route-structures/tagged'
import type { StreetWay } from '../lib/offline/street-graph'
import { haversine } from '../lib/route-hazards/route-path'
import { dbRouteStructureSource, getRouteStructures, within, type Box, type RouteStructureSource } from './route-structures.service'

/** An edge of the graph whose way is tagged as a structure. */
export interface StructureEdge {
  edge: number
  way: number
  tags: StructureTags
  coords: [number, number][]
}

/** Edges whose decks one query asks for. */
const BATCH = 200
/** Edges worked out at a time: a tunnel's may wait for terrain. */
const CONCURRENCY = 4
const PACKAGE_HEIGHT_MS = 380
// A stalled first batch or a cold terrain source should not consume the whole package budget.
const DECK_BATCH_MS = 150
const TERRAIN_MS = 60
// Late reads may still be warming the source cache after an earlier package returned.
// Bound those jobs across builds, not just the number each individual request starts.
const pending = new WeakMap<RouteStructureSource, { decks: boolean; tunnels: Map<string, Promise<Carrier[]>> }>()
const PAD = 0.0002

/** Notes the edges on a structure as `buildStreetGraph` makes them. */
export function structureEdges(): { found: StructureEdge[]; onEdge: (edge: number, way: StreetWay, coords: [number, number][]) => void } {
  const found: StructureEdge[] = []
  return { found, onEdge: (edge, { id, tags }, coords) => { if (structureOf(tags)) found.push({ edge, way: Number(id.slice(4)), tags, coords }) } }
}

function boxOf(coords: [number, number][]): Box {
  const lngs = coords.map(c => c[0]), lats = coords.map(c => c[1])
  return [Math.min(...lngs) - PAD, Math.min(...lats) - PAD, Math.max(...lngs) + PAD, Math.max(...lats) + PAD]
}

/** The structures of each edge, in the edges' order, distances from the start of its line. */
export async function edgeStructures(
  edges: StructureEdge[], source: RouteStructureSource = dbRouteStructureSource, budget = PACKAGE_HEIGHT_MS,
  retry: (edge: StructureEdge) => void = () => {},
): Promise<Array<PathStructure & { edge: number }>> {
  const start = performance.now()
  const deadline = start + budget
  const deckDeadline = start + budget * 0.75
  const busy = pending.get(source) ?? { decks: false, tunnels: new Map<string, Promise<Carrier[]>>() }
  pending.set(source, busy)
  const decks = new Map<string, Carrier>()
  const bridges = edges.filter(e => structureOf(e.tags) === 'bridge')
  let i = 0
  for (; i < bridges.length && !busy.decks; i += BATCH) {
    const remaining = deckDeadline - performance.now()
    if (remaining <= 0) break
    const batch = bridges.slice(i, i + BATCH)
    const ways = [...new Set(batch.map(e => e.way))]
    const boxes = batch.map(e => boxOf(e.coords))
    busy.decks = true
    const job = Promise.resolve().then(() => source.decks(ways, boxes, () => batch.forEach(retry))).finally(() => { busy.decks = false })
    const rows = await within<Carrier[] | null>(job, null, Math.min(remaining, DECK_BATCH_MS))
    if (!rows) break
    for (const deck of rows) decks.set(deck.id ?? '', deck)
  }
  // Includes batches skipped while an earlier timed-out read is still running.
  bridges.slice(i).forEach(retry)
  const byWay = new Map<number, Carrier[]>()
  for (const deck of decks.values()) for (const way of deck.ways) byWay.set(way, [...(byWay.get(way) ?? []), deck])

  let tunnelDeadline: number | undefined
  const tunnels = async (tile: [number, number], edge: StructureEdge) => {
    const unavailable = () => { retry(edge); return [] }
    tunnelDeadline ??= Math.min(deadline, performance.now() + TERRAIN_MS)
    const key = tile.join()
    // A single long edge may cross more tiles than there are slots. Let
    // later tiles use freed slots within the same shared terrain deadline.
    while (!busy.tunnels.has(key) && busy.tunnels.size >= CONCURRENCY) {
      const left = tunnelDeadline - performance.now()
      if (left <= 0 || !await within(Promise.race(busy.tunnels.values()).then(() => true, () => true), false, left)) return unavailable()
    }
    const remaining = tunnelDeadline - performance.now()
    if (remaining <= 0) return unavailable()
    let read = busy.tunnels.get(key)
    if (!read) {
      read = Promise.resolve().then(() => source.tunnels(tile)).finally(() => busy.tunnels.delete(key))
      busy.tunnels.set(key, read)
    }
    return (await within<Carrier[] | null>(read, null, remaining)) ?? unavailable()
  }
  const out: Array<PathStructure[]> = new Array(edges.length)
  // Complete ready deck profiles before cold tunnel reads can use the remaining time.
  const order = edges.map((_, i) => i).sort((a, b) => Number(byWay.has(edges[b].way)) - Number(byWay.has(edges[a].way)))
  let next = 0
  const worker = async () => {
    for (let j = next++; j < order.length; j = next++) {
      const i = order[j]
      const { way, tags, coords } = edges[i]
      const distances = [0]
      for (let k = 1; k < coords.length; k++) distances.push(distances[k - 1] + haversine(coords[k - 1], coords[k]))
      const kind = structureOf(tags)
      const endDistance = Math.round(distances[distances.length - 1] * 10) / 10
      const layer = Number.parseInt(tags.layer ?? '')
      // Preserve the mapped extent even when no deck was available. Never fabricate a height.
      const plain = kind && endDistance > 0 ? [{
        kind, startDistance: 0, endDistance, ways: [way], ...(Number.isFinite(layer) && { layer }),
      }] : []
      out[i] = plain
      if (kind !== 'tunnel' && !byWay.has(way)) continue
      if (performance.now() >= (kind === 'tunnel' ? tunnelDeadline ?? deadline : deadline)) {
        retry(edges[i])
        continue
      }
      out[i] = await getRouteStructures({ coordinates: coords, distances, details: { osm_way_id: [[0, coords.length - 1, way]] } }, {
        tags: async () => new Map([[way, tags]]),
        decks: async () => byWay.get(way) ?? [],
        tunnels: tile => tunnels(tile, edges[i]),
      }) ?? plain
    }
  }
  await Promise.all(Array.from({ length: CONCURRENCY }, worker))
  return edges.flatMap(({ edge }, i) => out[i].map(s => ({ edge, ...s })))
}
