/**
 * The heights of all roads of an interchange, worked out together.
 *
 * A road that takes its height by itself takes it from a mix of deck, cut and
 * smoothed ground, and meets the next one with a step or runs through it. Here
 * roads that meet share one height there; what is known pulls on them (a
 * survey, else the bare ground away from structures, else the bridge deck as
 * estimated); a road over another keeps clear of it; and no road is steeper
 * than its class allows, unless the survey shows that it is.
 *
 * The result does not depend on the map tile asked for. Beyond `REACH` of any
 * structure it is the terrain, so the roads around meet it.
 */
import { solve, type Limit, type Term } from './solve'

export type LngLat = readonly [lng: number, lat: number]
export interface RoadWay {
  id: number
  /** OSM node ids, by which roads meet. */
  nodes: readonly number[]
  points: readonly LngLat[]
  tags: Readonly<Record<string, string>>
}
export interface Known {
  /** Bare ground, metres above sea level. */
  ground: (p: LngLat) => number
  /** Surveyed surface of a way at a place on it. */
  surveyed?: (way: number, p: LngLat) => number | null
  /** Bridge deck as estimated so far. */
  deck?: (way: number, p: LngLat) => number | null
}
export interface RoadHeights {
  way: number
  /** Whether it is on a bridge; else the ground is to meet it. */
  bridge: boolean
  /** Whether it is on the terrain as that is, all along. */
  lies: boolean
  /** Metres from its middle to its edge, from its lanes. */
  half: number
  layer: number
  points: [lng: number, lat: number, height: number][]
}
export interface Crossing {
  over: number
  under: number
  at: LngLat
  /** Metres from one road's surface up to the other's. */
  room: number
}
export interface Solved {
  /** Every road, path and cycleway but those in tunnels. */
  roads: RoadHeights[]
  crossings: Crossing[]
  rounds: number
  /** Whether all limits hold. */
  settled: boolean
}

/** Metres between places a height is worked out at. */
const STEP = 7
/** Metres along the roads from a structure to where they are on the terrain again, and over how many they get there. */
const REACH = 200
const FADE = 50
/** Metres from one road surface up to the next, deck included, where no survey shows it: for traffic, and for people. */
const ROOM = { over: 5.8, underPath: 5.3, overPath: 3.5, paths: 3 }
/** Two surfaces surveyed nearer than this are one: the lower road is hidden and the reading is the deck's. */
const ONE = 3.5
/** How far to each side of a crossing readings of the lower road are doubted, in metres. */
const HIDDEN = 25
/** Metres off the terrain at which a surveyed freeway is at a structure. */
const OFF = 1
/** Metres from the last structure on it at which a road may still be under one. */
const COVERED = 60
/** Metres from a sidewalk to the middle of its road at most. */
const BESIDE = 20
/** Metres a road is off the terrain before it is worth sending. */
const LYING = 0.1

const DRIVE = /^(motorway|trunk|primary|secondary|tertiary|unclassified|residential|service|living_street|busway|road)(_link)?$/
const FAST = /^(motorway|trunk)/
const WALK = /^(footway|path|pedestrian|bridleway|track)$/
export const isBridge = (tags: RoadWay['tags']) => !!tags.bridge && tags.bridge !== 'no'
export const isTunnel = (tags: RoadWay['tags']) => !!tags.tunnel && tags.tunnel !== 'no'
/** OSM's `layer`, which a bridge or tunnel without one still has. */
export function layerOf(tags: RoadWay['tags']): number {
  const layer = parseInt(tags.layer ?? '') || 0
  return isBridge(tags) ? Math.max(1, layer) : isTunnel(tags) ? Math.min(-1, layer) : layer
}
/** Whether it is for people only. */
export const isPath = (tags: RoadWay['tags']) => WALK.test(tags.highway ?? '') || tags.highway === 'cycleway'
const drives = (tags: RoadWay['tags']) => DRIVE.test(tags.highway ?? '')
/** Whether its height is worked out: every road and cycleway, and paths on a layer of their own. */
export const takesPart = ({ tags, points }: RoadWay) =>
  points.length > 1 && tags.area !== 'yes' && (drives(tags) || tags.highway === 'cycleway' || (layerOf(tags) !== 0 && WALK.test(tags.highway ?? '')))
const isSidewalk = (tags: RoadWay['tags']) => tags.footway === 'sidewalk' || tags.cycleway === 'sidepath' || tags.is_sidepath === 'yes'
/** Steepest a road of its class climbs. */
const steepest = ({ highway = '' }: RoadWay['tags']) =>
  /^(motorway|trunk)$/.test(highway) ? 0.06 : /^(motorway|trunk)_link$/.test(highway) ? 0.08 : /^(primary|secondary|tertiary)/.test(highway) ? 0.09 : 0.12
/** How little its slope changes: weight of the change per metre. */
const stiffness = ({ highway = '' }: RoadWay['tags']) => (FAST.test(highway) ? 3000 : 800)

/** Half its width from its lanes, or what is usual for its class, with a freeway's shoulders. */
function halfWidth({ highway = '', lanes }: RoadWay['tags']): number {
  const fast = FAST.test(highway)
  const usual = /_link$/.test(highway) ? 1.3 : fast ? 3 : /^(service|cycleway)$/.test(highway) || WALK.test(highway) ? 1 : 2
  const count = parseFloat(lanes ?? '')
  return Math.max(1.5, (count > 0 && count < 20 ? count : usual) * 1.8 + (fast || /_link$/.test(highway) ? 1.5 : 0.5))
}

type XY = readonly [number, number]
const lerp = (a: number, b: number, t: number) => a + (b - a) * t
const put = <K, V>(map: Map<K, V[]>, key: K, value: V) => { const list = map.get(key); list ? list.push(value) : map.set(key, [value]) }

export function interchangeHeights(all: readonly RoadWay[], known: Known): Solved {
  const ways = all.filter(takesPart).sort((a, b) => a.id - b.id)
  if (!ways.length) return { roads: [], crossings: [], rounds: 0, settled: true }

  // Stations: every node, shared by the ways that meet there, and places between.
  const [lng0, lat0] = ways[0].points[0]
  const [mx, my] = [Math.cos((lat0 * Math.PI) / 180) * 111_320, 111_132]
  const places: LngLat[] = []
  const xy: XY[] = []
  const add = (p: LngLat) => { xy.push([(p[0] - lng0) * mx, (p[1] - lat0) * my]); return places.push(p) - 1 }
  const apart = (a: number, b: number) => Math.hypot(xy[a][0] - xy[b][0], xy[a][1] - xy[b][1])
  const atNode = new Map<number, number>()
  const runs = ways.map((way) => {
    const stations: number[] = []
    way.nodes.forEach((node, i) => {
      if (i) {
        const [a, b] = [way.points[i - 1], way.points[i]]
        const parts = Math.max(1, Math.round(Math.hypot((b[0] - a[0]) * mx, (b[1] - a[1]) * my) / STEP))
        for (let k = 1; k < parts; k++) stations.push(add([lerp(a[0], b[0], k / parts), lerp(a[1], b[1], k / parts)]))
      }
      let at = atNode.get(node)
      if (at === undefined) atNode.set(node, (at = add(way.points[i])))
      stations.push(at)
    })
    return { way, stations, layer: layerOf(way.tags) }
  })
  const count = places.length
  const on: number[][] = Array.from({ length: count }, () => [])
  const beside: [number, number][][] = Array.from({ length: count }, () => [])
  runs.forEach(({ stations }, r) => {
    stations.forEach((s, i) => {
      if (!on[s].includes(r)) on[s].push(r)
      if (!i) return
      const [before, d] = [stations[i - 1], apart(s, stations[i - 1])]
      beside[s].push([before, d])
      beside[before].push([s, d])
    })
  })

  const crossings = cross(runs, xy)
  const crossed = new Set(crossings.flatMap(({ spots: [up, low] }) => [up[0], up[1], low[0], low[1]]))
  /** Metres along the roads to the nearest of some places. */
  const along = (from: number[]) => {
    const far = new Float64Array(count).fill(Infinity)
    for (const s of from) far[s] = 0
    for (let queue = from; queue.length; ) {
      const next: number[] = []
      for (const s of queue) for (const [to, d] of beside[s]) if (far[s] + d < far[to]) { far[to] = far[s] + d; next.push(to) }
      queue = next
    }
    return far
  }

  const ground = places.map(known.ground)
  const read = (f: Known['surveyed'], s: number, bridges = false) => {
    for (const r of on[s]) {
      const h = bridges && !isBridge(runs[r].way.tags) ? null : f?.(runs[r].way.id, places[s])
      if (h !== null && h !== undefined && Number.isFinite(h)) return h
    }
    return null
  }
  const surveyed = places.map((_, s) => read(known.surveyed, s))
  const deck = places.map((_, s) => read(known.deck, s, true))
  // A freeway or ramp surveyed well off the terrain is at a structure too, one that may lie outside what is
  // worked out. Of a smaller road it may be the roof over it that was read.
  const off = (s: number) => surveyed[s] !== null && Math.abs(surveyed[s]! - ground[s]) > OFF && on[s].some((r) => FAST.test(runs[r].way.tags.highway ?? ''))
  const away = along([...on.keys()].filter((s) => crossed.has(s) || off(s) || on[s].some((r) => runs[r].layer !== 0)))
  const [bridge, tunnel] = [on.map((rs) => rs.every((r) => runs[r].layer > 0)), on.map((rs) => rs.some((r) => runs[r].layer < 0))]

  const height = (of: ArrayLike<number | null>, [a, b, t]: Spot) => {
    const [g, h] = [of[a], of[b]]
    return g === null || h === null ? null : lerp(g, h, t)
  }
  // Under a deck a survey from the air reads the deck.
  const real = surveyed.slice()
  for (const { over, under, spots: [up, low] } of crossings) {
    const [g, h] = [height(surveyed, up), height(surveyed, low)]
    if (g === null || h === null || Math.abs(g - h) >= ONE) continue
    const { stations } = runs[under]
    for (const from of [low[0], low[1]]) {
      for (const way of [-1, 1]) {
        for (let i = stations.indexOf(from), d = 0; i >= 0 && i < stations.length && d < HIDDEN; i += way) {
          const s = stations[i]
          if (surveyed[s] !== null && Math.abs(surveyed[s]! - g) < ONE && !on[s].includes(over)) real[s] = null
          if (stations[i + way] !== undefined) d += apart(s, stations[i + way])
        }
      }
    }
  }

  // Where the survey sees the road before and after but not here, something is
  // over it, and what the terrain has for the ground is that.
  const toRead = along([...on.keys()].filter((s) => real[s] !== null))
  const hidden = (s: number) => real[s] === null && toRead[s] < REACH && away[s] < COVERED

  const terms: Term[] = []
  const limits: Limit[] = []
  // A sidewalk of a bridge is on the deck of its road, whatever was read past the deck's edge.
  const decks = runs.filter(({ way }) => isBridge(way.tags) && drives(way.tags))
  for (const { way, stations, layer } of runs) {
    if (!isBridge(way.tags) || !isSidewalk(way.tags)) continue
    for (const s of stations) {
      const spot = nearest(xy[s], decks.filter((d) => d.layer === layer), xy)
      if (!spot) continue
      const h = height(real, spot)
      if (real[s] !== null && (h === null || h - real[s]! < ONE)) continue
      real[s] = null
      terms.push({ of: [[s, 1], [spot[0], spot[2] - 1], [spot[1], -spot[2]]], to: 0, weight: 1 })
    }
  }
  for (let s = 0; s < count; s++) {
    const pull = (to: number, weight: number) => terms.push({ of: [[s, 1]], to, weight })
    if (real[s] !== null && away[s] < REACH - FADE) pull(real[s]!, 1)
    else if (bridge[s] && deck[s] !== null) pull(deck[s]!, 0.01)
    // Ground near a structure is an embankment or a cut smoothed over: the less to be trusted the nearer.
    else if (!bridge[s] && !tunnel[s] && !hidden(s)) pull(ground[s], away[s] < 1 ? 0.02 : Math.min(1, 0.05 + (0.95 * away[s]) / 60))
    else pull(ground[s], 1e-6)
  }
  const bend = (a: number, b: number, c: number, weight: number) => {
    const [g, h] = [apart(a, b), apart(b, c)]
    if (g > 0.5 && h > 0.5) terms.push({ of: [[a, 1 / g], [b, -1 / g - 1 / h], [c, 1 / h]], to: 0, weight })
  }
  const ends = new Map<number, number[]>()
  for (const { way, stations } of runs) {
    for (let i = 1; i < stations.length; i++) {
      const [a, b] = [stations[i - 1], stations[i]]
      if (i > 1) bend(stations[i - 2], a, b, stiffness(way.tags))
      const d = apart(a, b)
      if (d < 0.5 || away[b] >= REACH) continue
      const shown = real[a] !== null && real[b] !== null ? Math.abs(real[a]! - real[b]!) / d + 0.01 : 0
      const slope = Math.max(steepest(way.tags), Math.min(shown, 0.2))
      for (const sign of [1, -1]) limits.push({ of: [[b, (sign / d) * 10], [a, (-sign / d) * 10]], least: -slope * 10 })
    }
    put(ends, stations[0], stations[1])
    put(ends, stations.at(-1)!, stations.at(-2)!)
  }
  // A road goes on through a node as straight as along a way.
  for (const [v, nexts] of ends)
    for (let i = 0; i < nexts.length; i++)
      for (let j = i + 1; j < nexts.length; j++) {
        const [a, b, c] = [xy[nexts[i]], xy[v], xy[nexts[j]]]
        const [u, w] = [[b[0] - a[0], b[1] - a[1]], [c[0] - b[0], c[1] - b[1]]]
        if (u[0] * w[0] + u[1] * w[1] > 0.85 * Math.hypot(u[0], u[1]) * Math.hypot(w[0], w[1])) bend(nexts[i], v, nexts[j], 1000)
      }
  for (const { over, under, spots: [up, low] } of crossings) {
    const [g, h] = [height(real, up), height(real, low)]
    const [car, below] = [drives(runs[over].way.tags), drives(runs[under].way.tags)]
    const room = car ? (below ? ROOM.over : ROOM.overPath) : below ? ROOM.underPath : ROOM.paths
    // As surveyed, where both are.
    const least = g !== null && h !== null && g - h >= ONE ? Math.min(room, g - h - 0.1) : room
    limits.push({ of: [[up[0], 1 - up[2]], [up[1], up[2]], [low[0], low[2] - 1], [low[1], -low[2]]], least })
  }

  const { z, rounds, settled } = solve(count, terms, limits)
  for (let s = 0; s < count; s++) {
    const left = Math.min(1, Math.max(0, (REACH - away[s]) / FADE))
    z[s] = ground[s] + (z[s] - ground[s]) * left
  }
  const roads = runs
    .filter(({ way }) => !isTunnel(way.tags))
    .map(({ way, stations, layer }): RoadHeights => ({
      way: way.id,
      layer,
      bridge: isBridge(way.tags),
      lies: !isBridge(way.tags) && stations.every((s) => Math.abs(z[s] - ground[s]) <= LYING),
      half: halfWidth(way.tags),
      points: thinned(stations.map((s) => [...xy[s], z[s]] as const)).map((i) => [...places[stations[i]], z[stations[i]]]),
    }))
  return {
    roads,
    rounds,
    settled,
    crossings: crossings.map(({ over, under, spots: [up, low] }) => ({
      over: runs[over].way.id,
      under: runs[under].way.id,
      at: [lerp(places[up[0]][0], places[up[1]][0], up[2]), lerp(places[up[0]][1], places[up[1]][1], up[2])],
      room: height(z, up)! - height(z, low)!,
    })),
  }
}

/** A place between two stations, and how far on it is. */
type Spot = readonly [number, number, number]
/** The nearest place within `BESIDE` on one of `runs`. */
function nearest(p: XY, runs: readonly { stations: number[] }[], xy: readonly XY[]): Spot | null {
  let [best, by]: [Spot | null, number] = [null, BESIDE]
  for (const { stations } of runs)
    for (let i = 1; i < stations.length; i++) {
      const [a, b] = [xy[stations[i - 1]], xy[stations[i]]]
      const [dx, dy] = [b[0] - a[0], b[1] - a[1]]
      const t = Math.min(1, Math.max(0, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / (dx * dx + dy * dy || 1)))
      const d = Math.hypot(a[0] + dx * t - p[0], a[1] + dy * t - p[1])
      if (d < by) [best, by] = [[stations[i - 1], stations[i], t], d]
    }
  return best
}
interface Meeting { over: number; under: number; spots: [up: Spot, low: Spot] }

/** Where a road runs over another: their lines cross, on different layers, and not at a node. */
function cross(runs: readonly { stations: number[]; layer: number }[], xy: readonly XY[]): Meeting[] {
  const CELL = 20
  const cells = new Map<string, [run: number, a: number, b: number][]>()
  runs.forEach(({ stations }, r) => {
    for (let i = 1; i < stations.length; i++) {
      const [a, b] = [xy[stations[i - 1]], xy[stations[i]]]
      for (let x = Math.floor(Math.min(a[0], b[0]) / CELL); x <= Math.floor(Math.max(a[0], b[0]) / CELL); x++)
        for (let y = Math.floor(Math.min(a[1], b[1]) / CELL); y <= Math.floor(Math.max(a[1], b[1]) / CELL); y++)
          put(cells, `${x}/${y}`, [r, stations[i - 1], stations[i]])
    }
  })
  const found: Meeting[] = []
  const seen = new Set<string>()
  for (const here of cells.values())
    for (let i = 0; i < here.length; i++)
      for (let j = i + 1; j < here.length; j++) {
        const by = runs[here[i][0]].layer - runs[here[j][0]].layer
        if (!by) continue
        const [up, low] = by > 0 ? [here[i], here[j]] : [here[j], here[i]]
        if (up[1] === low[1] || up[1] === low[2] || up[2] === low[1] || up[2] === low[2]) continue
        const key = `${up}|${low}`
        if (seen.has(key)) continue
        seen.add(key)
        const [a, b, c, d] = [xy[up[1]], xy[up[2]], xy[low[1]], xy[low[2]]]
        const across = (b[0] - a[0]) * (d[1] - c[1]) - (b[1] - a[1]) * (d[0] - c[0])
        if (!across) continue
        const t = ((c[0] - a[0]) * (d[1] - c[1]) - (c[1] - a[1]) * (d[0] - c[0])) / across
        const u = ((c[0] - a[0]) * (b[1] - a[1]) - (c[1] - a[1]) * (b[0] - a[0])) / across
        if (t < 0 || t > 1 || u < 0 || u > 1) continue
        found.push({ over: up[0], under: low[0], spots: [[up[1], up[2], t], [low[1], low[2], u]] })
      }
  return found
}

/** Which points of a line to keep so that it is nowhere off by over 30 cm in plan or 5 cm in height. */
function thinned(line: readonly (readonly [number, number, number])[]): number[] {
  const along = [0]
  for (let i = 1; i < line.length; i++) along.push(along[i - 1] + Math.hypot(line[i][0] - line[i - 1][0], line[i][1] - line[i - 1][1]))
  const keep = new Set([0, line.length - 1])
  const open: [number, number][] = [[0, line.length - 1]]
  for (let part = open.pop(); part; part = open.pop()) {
    const [from, to] = part
    let [worst, at] = [1, -1]
    for (let i = from + 1; i < to; i++) {
      const t = (along[i] - along[from]) / (along[to] - along[from] || 1)
      const off = [0, 1, 2].map((k) => line[i][k] - lerp(line[from][k], line[to][k], t))
      const by = Math.max(Math.hypot(off[0], off[1]) / 0.3, Math.abs(off[2]) / 0.05)
      if (by > worst) [worst, at] = [by, i]
    }
    if (at < 0) continue
    keep.add(at)
    open.push([from, at], [at, to])
  }
  return [...keep].sort((a, b) => a - b)
}
