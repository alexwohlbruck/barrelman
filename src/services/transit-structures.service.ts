/**
 * The bridges and tunnels transit legs run over and through. A timetable's
 * line names no OSM ways, so they are found by where it runs, among the decks
 * and tunnels of the kind its vehicle uses.
 */
import { LRUCache } from 'lru-cache'
import { mercator, type Point } from '../lib/bridge-mesh/decks'
import type { HeightSource, SourceKind } from '../lib/line-elevation/sources'
import { positionAt, type HeightSourceName, type PathLine, type PathStructure } from '../lib/route-structures/profile'
import { riddenStructures } from '../lib/route-structures/ridden'
import { haversine } from '../lib/route-hazards/route-path'
import { deckHeightSources, lineSources, TUNNEL_ZOOM, within } from './route-structures.service'

/** It runs beside the search's other lookups, so little of this is time a caller waits. */
const BUDGET_MS = 60
const MAX_POINTS = 5000
const MAX_RIDE_METRES = 80_000
// A timetable repeats the same shape throughout the day. Cache complete answers only,
// keyed by mode and ordered vertices (never a request, user or start/end address).
const profiles = new LRUCache<string, PathStructure[]>({
  maxSize: 8 * 1024 * 1024, ttl: 120_000,
  sizeCalculation: (rows, key) => 2 * key.length + 128 + rows.reduce((n, r) => n + 256 + r.ways.length * 8 + (r.profile?.length ?? 0) * 96, 0),
})
/** Tiles read for one leg; a longer line is answered without. */
const MAX_LEG_TILES = 40
/** Tiles read at once: each is three queries and perhaps some terrain. */
const CONCURRENCY = 3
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
  /** What the heights of these decks rest on, where known. */
  heightSources(decks: string[]): Promise<Map<string, HeightSourceName>>
}

// Share outstanding reads across concurrent requests, including after a caller times out.
// No queue of abandoned requests behind slow terrain or an exhausted database.
const loading = new Map<string, Promise<HeightSource[]>>()
const dbSource: LegStructureSource = {
  tile([x, y]) {
    const key = x + ',' + y
    const hit = loading.get(key)
    if (hit) return hit
    if (loading.size >= CONCURRENCY) return Promise.reject(new Error('height lookup busy'))
    const job = lineSources(TUNNEL_ZOOM, x, y).finally(() => loading.delete(key))
    loading.set(key, job)
    return job
  },
  heightSources: deckHeightSources,
}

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

/** Gives each vehicle leg its `structures`, or leaves it without where they can't be read in time. The tiles read are kept for the next search. */
export async function addLegStructures(itineraries: Array<{ legs: Leg[] }>, source: LegStructureSource = dbSource, budget = BUDGET_MS): Promise<void> {
  // The same ride turns up in several itineraries.
  if (budget <= 0) return
  const deadline = performance.now() + budget
  const rides = new Map<string, { path: PathLine; kinds: SourceKind[]; tiles: Map<string, Tile>; legs: Leg[] }>()
  for (const leg of itineraries.flatMap(i => i.legs)) {
    const kinds = RIDES[leg.mode]
    if (!leg.transitLeg || !kinds || !leg.geometry) continue
    if (leg.geometry.coordinates.length > MAX_POINTS || performance.now() >= deadline) continue
    const key = `${kinds}/${leg.geometry.coordinates.join()}`
    const cached = source === dbSource && profiles.get(key)
    if (cached) {
      leg.structures = cached
      continue
    }
    const known = rides.get(key)
    if (known) {
      known.legs.push(leg)
      continue
    }
    const path = legPath(leg.geometry.coordinates)
    const tiles = path && path.distances.at(-1)! <= MAX_RIDE_METRES && tilesOf(path)
    if (path && tiles && tiles.size <= MAX_LEG_TILES) rides.set(key, { path, kinds, tiles, legs: [leg] })
  }
  if (!rides.size || performance.now() >= deadline) return

  let late = false
  const read = new Map<string, HeightSource[]>()
  const wanted = [...new Map([...rides.values()].flatMap(r => [...r.tiles]))]
  const worker = async () => {
    for (let next = wanted.shift(); next && !late && performance.now() < deadline; next = wanted.shift()) {
      try {
        read.set(next[0], await source.tile(next[1]))
      } catch {
        // A failed or saturated source must not cancel another worker's complete ride.
        return
      }
    }
  }
  await within(Promise.all(Array.from({ length: CONCURRENCY }, worker)).then(() => true), false, Math.max(0, deadline - performance.now()))
  late = true

  const done: Array<{ key: string; structures: PathStructure[]; legs: Leg[] }> = []
  for (const [key, { path, kinds, tiles, legs }] of rides) {
    if (performance.now() >= deadline) break
    const parts = [...tiles.keys()].map(key => read.get(key))
    if (parts.some(p => !p)) continue
    const sources = once((parts as HeightSource[][]).flat().filter(s => kinds.includes(s.kind)))
    done.push({ key, structures: riddenStructures(path, sources, kinds), legs })
  }
  const ridden = [...new Set(done.flatMap(d => d.structures.flatMap(s => s.deck ?? [])))]
  const remaining = deadline - performance.now()
  const unknown = new Map<string, HeightSourceName>()
  const known = ridden.length && remaining > 0 ? await within(source.heightSources(ridden), unknown, remaining) : unknown
  for (const { key, structures, legs } of done) {
    for (const s of structures) if (s.deck && known.has(s.deck)) s.source = known.get(s.deck)
    if (source === dbSource && structures.length) profiles.set(key, structures)
    for (const leg of legs) leg.structures = structures
  }
}
