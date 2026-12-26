/** Heights of the bridges and tunnels in an offline street graph, edge by edge. */
import type { Carrier, PathStructure } from '../lib/route-structures/profile'
import { structureOf, type StructureTags } from '../lib/route-structures/tagged'
import type { StreetWay } from '../lib/offline/street-graph'
import { haversine } from '../lib/route-hazards/route-path'
import { dbRouteStructureSource, getRouteStructures, type Box, type RouteStructureSource } from './route-structures.service'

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
const CONCURRENCY = 8
const PAD = 0.0002
/** Milliseconds tunnels are looked up for in all. A region may have thousands, and past this the rest are listed without a height. */
const TUNNELS_MS = 15_000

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
export async function edgeStructures(edges: StructureEdge[], source: RouteStructureSource = dbRouteStructureSource, tunnelsMs = TUNNELS_MS): Promise<Array<PathStructure & { edge: number }>> {
  const decks = new Map<string, Carrier>()
  for (let i = 0; i < edges.length; i += BATCH) {
    const batch = edges.slice(i, i + BATCH)
    const ways = [...new Set(batch.map(e => e.way))]
    const boxes = batch.map(e => boxOf(e.coords))
    for (const deck of await source.decks(ways, boxes)) decks.set(deck.id ?? '', deck)
  }
  const byWay = new Map<number, Carrier[]>()
  for (const deck of decks.values()) for (const way of deck.ways) byWay.set(way, [...(byWay.get(way) ?? []), deck])

  const until = performance.now() + tunnelsMs
  const out: Array<PathStructure[]> = new Array(edges.length)
  let next = 0
  const worker = async () => {
    for (let i = next++; i < edges.length; i = next++) {
      const { way, tags, coords } = edges[i]
      const distances = [0]
      for (let k = 1; k < coords.length; k++) distances.push(distances[k - 1] + haversine(coords[k - 1], coords[k]))
      out[i] = await getRouteStructures({ coordinates: coords, distances, details: { osm_way_id: [[0, coords.length - 1, way]] } }, {
        tags: async () => new Map([[way, tags]]),
        decks: async () => byWay.get(way) ?? [],
        tunnels: async tile => (performance.now() < until ? source.tunnels(tile) : []),
      }) ?? []
    }
  }
  await Promise.all(Array.from({ length: CONCURRENCY }, worker))
  return edges.flatMap(({ edge }, i) => out[i].map(s => ({ edge, ...s })))
}
