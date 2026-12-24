/**
 * The bridges and tunnels transit legs run over and through. A timetable's
 * line names no OSM ways, so they are found by where it runs, among the decks
 * and tunnels of the kind its vehicle uses.
 */
import { mercator, unprojected, type Point } from '../lib/bridge-mesh/decks'
import type { HeightSource, SourceKind } from '../lib/line-elevation/sources'
import { positionAt, type PathLine, type PathStructure } from '../lib/route-structures/profile'
import { riddenStructures } from '../lib/route-structures/ridden'
import { haversine } from '../lib/route-hazards/route-path'
import { dbRouteStructureSource, lineSources, TUNNEL_ZOOM, within, type Box, type RouteStructureSource } from './route-structures.service'

/** It runs beside the search's other lookups, so little of this is time a caller waits. */
const BUDGET_MS = 400
/** Tiles read for one leg; a longer line is answered without. */
const MAX_LEG_TILES = 40
/** Tiles read at once: each is three queries and perhaps some terrain. */
const CONCURRENCY = 6
/** Metres between the places a line's tiles are looked up at. */
const PROBE = 400
/** Metres between points beyond which a line is the stops joined up, not where the vehicle runs. */
const DRAWN = 400

const RIDES: Record<string, SourceKind[]> = {
  BUS: ['road'], COACH: ['road'],
  TRAM: ['rail'], SUBWAY: ['rail'], METRO: ['rail'], RAIL: ['rail'], SUBURBAN: ['rail'], REGIONAL_RAIL: ['rail'],
  REGIONAL_FAST_RAIL: ['rail'], HIGHSPEED_RAIL: ['rail'], LONG_DISTANCE: ['rail'], NIGHT_RAIL: ['rail'], FUNICULAR: ['rail'],
}

interface Leg {
  mode: string
  transitLeg: boolean
  geometry?: { coordinates: [number, number][] }
  structures?: PathStructure[]
}

type Tile = [x: number, y: number]

export interface LegStructureSource {
  tile(tile: Tile): Promise<HeightSource[]>
  surveyed: RouteStructureSource['surveyed']
}

const dbSource: LegStructureSource = { tile: ([x, y]) => lineSources(TUNNEL_ZOOM, x, y), surveyed: dbRouteStructureSource.surveyed }

/** The leg's line, or null where it isn't drawn along its way. */
export function legPath(coordinates: [number, number][]): PathLine | null {
  if (coordinates.length < 2) return null
  const distances = [0]
  for (let i = 1; i < coordinates.length; i++) distances.push(distances[i - 1] + haversine(coordinates[i - 1], coordinates[i]))
  const length = distances[distances.length - 1]
  return length > 0 && length / (coordinates.length - 1) <= DRAWN ? { points: coordinates.map((c): Point => mercator(c)), distances } : null
}

function tilesOf(path: PathLine): Map<string, Tile> {
  const n = 2 ** TUNNEL_ZOOM
  const length = path.distances[path.distances.length - 1]
  const steps = Math.ceil(length / PROBE)
  const tiles = new Map<string, Tile>()
  for (let i = 0; i <= steps; i++) {
    const [x, y] = positionAt(path, (length * i) / steps)
    const tile: Tile = [Math.floor(x * n), Math.floor(y * n)]
    tiles.set(tile.join(), tile)
  }
  return tiles
}

/** Neighbouring tiles each hold the whole of a structure on their border; one of it is enough. */
function once(sources: HeightSource[]): HeightSource[] {
  const seen = new Map<string, HeightSource>()
  for (const source of sources) {
    const key = source.deck?.id ?? `${source.kind}/${source.ways.join()}`
    if (!seen.has(key)) seen.set(key, source)
  }
  return [...seen.values()]
}

const boxOf = (points: Point[]): Box => {
  const xs = points.map(p => p[0]), ys = points.map(p => p[1])
  const [west, north] = unprojected([Math.min(...xs), Math.min(...ys)])
  const [east, south] = unprojected([Math.max(...xs), Math.max(...ys)])
  return [west, south, east, north]
}

/** Gives each vehicle leg its `structures`, or leaves it without where they can't be read in time. The tiles read are kept for the next search. */
export async function addLegStructures(itineraries: Array<{ legs: Leg[] }>, source: LegStructureSource = dbSource, budget = BUDGET_MS): Promise<void> {
  // The same ride turns up in several itineraries.
  const rides = new Map<string, { path: PathLine; kinds: SourceKind[]; tiles: Map<string, Tile>; legs: Leg[] }>()
  for (const leg of itineraries.flatMap(i => i.legs)) {
    const kinds = RIDES[leg.mode]
    if (!leg.transitLeg || !kinds || !leg.geometry) continue
    const key = `${kinds}/${leg.geometry.coordinates.join()}`
    const known = rides.get(key)
    if (known) {
      known.legs.push(leg)
      continue
    }
    const path = legPath(leg.geometry.coordinates)
    const tiles = path && tilesOf(path)
    if (path && tiles && tiles.size <= MAX_LEG_TILES) rides.set(key, { path, kinds, tiles, legs: [leg] })
  }
  if (!rides.size) return

  let late = false
  const read = new Map<string, HeightSource[]>()
  const wanted = [...new Map([...rides.values()].flatMap(r => [...r.tiles]))]
  const worker = async () => {
    for (let next = wanted.shift(); next && !late; next = wanted.shift()) read.set(next[0], await source.tile(next[1]))
  }
  await within(Promise.all(Array.from({ length: CONCURRENCY }, worker)).then(() => true), false, budget)
  late = true

  const decks = new Map<string, HeightSource>()
  const done: Array<{ structures: PathStructure[]; legs: Leg[] }> = []
  for (const { path, kinds, tiles, legs } of rides.values()) {
    const parts = [...tiles.keys()].map(key => read.get(key))
    if (parts.some(p => !p)) continue
    const sources = once((parts as HeightSource[][]).flat())
    for (const s of sources) if (s.deck) decks.set(s.deck.id, s)
    done.push({ structures: riddenStructures(path, sources, kinds), legs })
  }
  const ridden = [...new Set(done.flatMap(d => d.structures.flatMap(s => s.deck ?? [])))].map(id => decks.get(id)!)
  const surveyed = ridden.length ? await source.surveyed([...new Set(ridden.flatMap(d => d.ways))], ridden.map(d => boxOf(d.points))).catch(() => new Set<number>()) : new Set<number>()
  for (const { structures, legs } of done) {
    for (const s of structures) if (s.deck && s.ways.some(way => surveyed.has(way))) s.source = 'surveyed'
    for (const leg of legs) leg.structures = structures
  }
}
