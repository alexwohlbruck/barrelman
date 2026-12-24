/** Heights of the bridges and tunnels in an offline street graph, edge by edge. */
import type { Carrier, PathStructure } from '../lib/route-structures/profile'
import type { StructureTags } from '../lib/route-structures/tagged'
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

function boxOf(coords: [number, number][]): Box {
  const lngs = coords.map(c => c[0]), lats = coords.map(c => c[1])
  return [Math.min(...lngs) - PAD, Math.min(...lats) - PAD, Math.max(...lngs) + PAD, Math.max(...lats) + PAD]
}

/** The structures of each edge, in the edges' order, distances from the start of its line. */
export async function edgeStructures(edges: StructureEdge[], source: RouteStructureSource = dbRouteStructureSource): Promise<Array<PathStructure & { edge: number }>> {
  const decks = new Map<string, Carrier>()
  const surveyed = new Set<number>()
  for (let i = 0; i < edges.length; i += BATCH) {
    const batch = edges.slice(i, i + BATCH)
    const ways = [...new Set(batch.map(e => e.way))]
    const boxes = batch.map(e => boxOf(e.coords))
    const [found, known] = await Promise.all([source.decks(ways, boxes), source.surveyed(ways, boxes)])
    for (const deck of found) decks.set(deck.id ?? '', deck)
    for (const way of known) surveyed.add(way)
  }
  const byWay = new Map<number, Carrier[]>()
  for (const deck of decks.values()) for (const way of deck.ways) byWay.set(way, [...(byWay.get(way) ?? []), deck])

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
        surveyed: async () => surveyed,
        tunnels: source.tunnels,
      }) ?? []
    }
  }
  await Promise.all(Array.from({ length: CONCURRENCY }, worker))
  return edges.flatMap(({ edge }, i) => out[i].map(s => ({ edge, ...s })))
}
