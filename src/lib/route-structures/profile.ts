/**
 * Heights along a path where it leaves the ground: on the bridge decks the
 * road tiles send, and through the tunnels lines are sunk by. Distances are
 * metres along the path, heights metres above sea level in the terrain's datum.
 */
import { metresPerUnit, type Point } from '../bridge-mesh/decks'

export type StructureKind = 'bridge' | 'tunnel' | 'covered'
/** `ground`: on no structure, but still coming down from one, or between two that end above the ground. */
export type StretchKind = StructureKind | 'ground'
/** What a height was taken from: a survey, or worked out from the ground, layers and clearances. */
/** As bridge_decks.height_source: read from lidar, an `ele` in OSM, or worked out from what the bridge crosses. */
export type HeightSourceName = 'surveyed' | 'mapped' | 'estimated'

/** [metres along the path, metres above sea level, metres above the ground]; null where not known. */
export type ProfilePoint = [distance: number, height: number | null, above: number | null]

/** A stretch of a path on, in or under something. */
export interface PathStructure {
  startDistance: number
  endDistance: number
  kind: StretchKind
  /** OSM's `layer`, where mapped. */
  layer?: number
  /** The OSM ways it follows, in order. */
  ways: number[]
  /** The bridge_decks row the heights are from. */
  deck?: string
  /** Absent with the profile. */
  source?: HeightSourceName
  /** Absent where a bridge or tunnel is known and its height is not. */
  profile?: ProfilePoint[]
}

/** A deck or bore a path can follow, in Web Mercator units. */
export interface Carrier {
  id?: string
  kind: 'bridge' | 'tunnel'
  layer?: number
  ways: number[]
  points: Point[]
  /** Above sea level per point, or null where only the metres off the ground are known. */
  heights: number[] | null
  /** Above the ground per point, below it negative. */
  lifts: number[]
  /** Metres from the line to its farther edge. */
  half: number
  /** Absent where the deck was built before this was kept. */
  source?: HeightSourceName
  /** `lifts` are assumed, as the terrain could not be read this time. */
  unread?: boolean
}

/** A stretch of the path along one way that is tagged, or routed, as a structure. */
export interface TaggedStretch {
  startDistance: number
  endDistance: number
  kind: StructureKind
  layer?: number
  way?: number
  /** Next to a bridge and not tagged as one: a bridge only if a deck carries it, as an approach within the bridge's outline may be. */
  beside?: boolean
}

/** The path itself: mercator points and the metres along it at each. */
export interface PathLine {
  points: Point[]
  distances: number[]
}

/** Metres between the places a path is read at, its own points included. */
export const STEP = 6
/** Metres a straight line may miss the heights by when points are left out. */
export const KEEP = 0.1
/** Metres past a deck's edge a path along its way may lie: the graph's line keeps within a metre of OSM's. */
const SLACK = 4
/** Steepest a path is eased where two heights that should meet do not. */
const EASE_GRADE = 0.06
/** Metres of a step that is left as it is. */
const FLUSH = 0.05
/** Metres of ground between two structures that still meet. */
const JOINT = 1
/** Metres above or below the ground a structure may end at and the path go on from there without easing. */
const LANDED = 0.3
/** Grade a path is brought back to the ground at past a structure that ends off it. */
const LANDING_GRADE = 0.1

/** The path's position after `at` metres. */
export function positionAt({ points, distances }: PathLine, at: number): Point {
  let [lo, hi] = [0, distances.length - 1]
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1
    if (distances[mid] <= at) lo = mid
    else hi = mid
  }
  const span = distances[hi] - distances[lo]
  const t = span > 0 ? Math.min(1, Math.max(0, (at - distances[lo]) / span)) : 0
  return [points[lo][0] + (points[hi][0] - points[lo][0]) * t, points[lo][1] + (points[hi][1] - points[lo][1]) * t]
}

/** Distances from `from` to `to`, at most STEP apart, with the path's own points between. */
export function stations({ distances }: PathLine, from: number, to: number): number[] {
  const stops = [from, ...distances.filter(d => d > from + 0.01 && d < to - 0.01), to]
  const out = [from]
  for (let i = 1; i < stops.length; i++) {
    const n = Math.max(1, Math.ceil((stops[i] - stops[i - 1]) / STEP))
    for (let k = 1; k <= n; k++) out.push(stops[i - 1] + ((stops[i] - stops[i - 1]) * k) / n)
  }
  return out
}

type Box = [minX: number, minY: number, maxX: number, maxY: number]

/** What is worked out once for a carrier, however many paths are read off it: its lengths, and boxes around it and each run of its segments. */
type Shape = { lengths: number[]; box: Box; runs: Box[] }
const shapes = new WeakMap<Carrier, Shape>()
/** Segments to a run. */
const RUN = 16

function boxAround(points: Point[], from: number, to: number): Box {
  const box: Box = [Infinity, Infinity, -Infinity, -Infinity]
  for (let i = from; i <= to; i++) {
    const [x, y] = points[i]
    if (x < box[0]) box[0] = x
    if (y < box[1]) box[1] = y
    if (x > box[2]) box[2] = x
    if (y > box[3]) box[3] = y
  }
  return box
}

function shapeOf(carrier: Carrier): Shape {
  const known = shapes.get(carrier)
  if (known) return known
  const { points } = carrier
  const last = points.length - 1
  const runs: Box[] = []
  for (let i = 0; i < last; i += RUN) runs.push(boxAround(points, i, Math.min(last, i + RUN)))
  const shape = { lengths: lengthsOf(points), box: boxAround(points, 0, last), runs }
  shapes.set(carrier, shape)
  return shape
}

/** Units within which a point may touch a carrier. A little over, as it only spares the exact distance. */
const reachOf = (carrier: Carrier, metres: number) => (1.01 * (carrier.half + SLACK)) / metres

const near = (box: Box, p: Point, reach: number) =>
  p[0] >= box[0] - reach && p[0] <= box[2] + reach && p[1] >= box[1] - reach && p[1] <= box[3] + reach

type Hit = { off: number; along: number; height: number | null; lift: number }

/**
 * Where a point lies on a carrier: the nearest place on its line, or, where the
 * line passes close by twice (a spiral), the one next to `last`.
 */
function hitOn(carrier: Carrier, { lengths, runs }: Shape, p: Point, last: number | null): Hit | null {
  const metres = metresPerUnit(p[1])
  const reach = reachOf(carrier, metres)
  const hits: Hit[] = []
  for (let i = 1; i < carrier.points.length; i++) {
    if (i % RUN === 1 && !near(runs[(i - 1) / RUN], p, reach)) {
      i += RUN - 1
      continue
    }
    const a = carrier.points[i - 1], b = carrier.points[i]
    const [dx, dy] = [b[0] - a[0], b[1] - a[1]]
    const square = dx * dx + dy * dy
    const t = square ? Math.min(1, Math.max(0, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / square)) : 0
    const off = Math.hypot(a[0] + dx * t - p[0], a[1] + dy * t - p[1]) * metres
    if (off > carrier.half + SLACK) continue
    const at = (z: number[]) => z[i - 1] + (z[i] - z[i - 1]) * t
    hits.push({ off, along: at(lengths), height: carrier.heights && at(carrier.heights), lift: at(carrier.lifts) })
  }
  if (!hits.length) return null
  const nearest = Math.min(...hits.map(h => h.off))
  const close = hits.filter(h => h.off <= nearest + 1)
  return close.reduce((best, h) => (last === null ? h.off < best.off : Math.abs(h.along - last) < Math.abs(best.along - last)) ? h : best)
}

function lengthsOf(points: Point[]): number[] {
  const out = [0]
  for (let i = 1; i < points.length; i++)
    out.push(out[i - 1] + Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]) * metresPerUnit(points[i][1]))
  return out
}

/** Heights at `at` read off one carrier, or null when the path leaves it anywhere there. */
export function readAlong(path: PathLine, at: number[], carrier: Carrier): { off: number; profile: ProfilePoint[] } | null {
  const shape = shapeOf(carrier)
  const places = at.map(d => positionAt(path, d))
  for (const p of [places[0], places[places.length - 1]]) if (!near(shape.box, p, reachOf(carrier, metresPerUnit(p[1])))) return null
  const profile: ProfilePoint[] = []
  let [last, off]: [number | null, number] = [null, 0]
  for (const [k, d] of at.entries()) {
    const hit = hitOn(carrier, shape, places[k], last)
    if (!hit) return null
    last = hit.along
    off = Math.max(off, hit.off)
    profile.push([d, hit.height, hit.lift])
  }
  return { off, profile }
}

/** The points a straight line between the kept ones misses by no more than KEEP, left out. */
export function simplified(profile: ProfilePoint[]): ProfilePoint[] {
  if (profile.length < 3) return profile
  const keep = new Set([0, profile.length - 1])
  const work: Array<[number, number]> = [[0, profile.length - 1]]
  while (work.length) {
    const [a, b] = work.pop()!
    let [worst, at] = [KEEP, -1]
    for (let i = a + 1; i < b; i++) {
      const t = (profile[i][0] - profile[a][0]) / (profile[b][0] - profile[a][0] || 1)
      for (const k of [1, 2] as const) {
        const [p, q, r] = [profile[a][k], profile[b][k], profile[i][k]]
        if (p === null || q === null || r === null) continue
        const miss = Math.abs(p + (q - p) * t - r)
        if (miss > worst) [worst, at] = [miss, i]
      }
    }
    if (at > 0) {
      keep.add(at)
      work.push([a, at], [at, b])
    }
  }
  return profile.filter((_, i) => keep.has(i))
}

/**
 * Moves the start (or end) of a profile by `by` metres, fading out along it no
 * steeper than EASE_GRADE, or over all of it where it is too short.
 */
function shiftEnd(profile: ProfilePoint[], end: boolean, by: number): ProfilePoint[] {
  const first = profile[0][0]
  const last = profile[profile.length - 1][0]
  const run = Math.min(last - first, Math.max(STEP, (1.5 * Math.abs(by)) / EASE_GRADE))
  if (!(run > 0)) return profile
  return profile.map(([d, height, above]) => {
    const u = Math.max(0, 1 - (end ? last - d : d - first) / run)
    const add = by * u * u * (3 - 2 * u)
    return [d, height === null ? null : height + add, above === null ? null : above + add]
  })
}

/** Neighbours that touch brought to one height where they meet, each going half the way. */
function joined(all: PathStructure[]): PathStructure[] {
  const out = all.map(s => ({ ...s }))
  for (let i = 1; i < out.length; i++) {
    const [a, b] = [out[i - 1], out[i]]
    if (!a.profile || !b.profile || b.startDistance - a.endDistance > JOINT) continue
    const [end, start] = [a.profile[a.profile.length - 1], b.profile[0]]
    const step = end[1] !== null && start[1] !== null ? start[1] - end[1] : (start[2] ?? 0) - (end[2] ?? 0)
    if (Math.abs(step) <= FLUSH) continue
    a.profile = shiftEnd(a.profile, true, step / 2)
    b.profile = shiftEnd(b.profile, false, -step / 2)
  }
  return out
}

/** Stretches next to each other that are one thing: the same deck, or the same kind and layer without one. */
function merged(all: PathStructure[]): PathStructure[] {
  const out: PathStructure[] = []
  for (const s of all) {
    const before = out[out.length - 1]
    const same = before && s.startDistance - before.endDistance <= 0.2 && before.kind === s.kind && before.layer === s.layer &&
      before.deck === s.deck && before.source === s.source && !before.profile === !s.profile
    if (!same) {
      out.push({ ...s, ways: [...s.ways] })
      continue
    }
    before.endDistance = s.endDistance
    for (const way of s.ways) if (before.ways[before.ways.length - 1] !== way) before.ways.push(way)
    if (before.profile && s.profile) before.profile = [...before.profile, ...s.profile.slice(1)]
  }
  return out
}

/**
 * The path past a tunnel's end, for as long as the tunnel's own line carries on
 * beside it, down or up the cut to its portal; null where it does not. Points
 * run along the path, and stop at `limit`.
 */
function throughCut(path: PathLine, carriers: Carrier[], tunnel: PathStructure, past: 'start' | 'end', limit: number): ProfilePoint[] | null {
  const [from, way] = past === 'end' ? [tunnel.endDistance, tunnel.ways.at(-1)] : [tunnel.startDistance, tunnel.ways[0]]
  const edge = past === 'end' ? tunnel.profile?.at(-1) : tunnel.profile?.[0]
  if (tunnel.kind !== 'tunnel' || way === undefined || !edge || edge[1] === null) return null
  const at = past === 'end' ? stations(path, from, limit) : stations(path, limit, from).reverse()
  for (const carrier of carriers) {
    if (carrier.kind !== 'tunnel' || !carrier.heights || !carrier.ways.includes(way)) continue
    const shape = shapeOf(carrier)
    const total = shape.lengths[shape.lengths.length - 1]
    const out: ProfilePoint[] = []
    let last: number | null = null
    for (const d of at) {
      const hit = hitOn(carrier, shape, positionAt(path, d), last)
      // Another way off the same mouth is not this one's cut; nor does the line turn back.
      if (!hit || hit.height === null || (last !== null && hit.along === last)) break
      last = hit.along
      out.push([d, hit.height, hit.lift])
      if (hit.along <= 0.01 || hit.along >= total - 0.01) break
    }
    if (out.length < 2) continue
    // The tunnel's end may have been eased to its neighbour's.
    const by = edge[1] - out[0][1]!
    const line = past === 'end' ? out : out.reverse()
    return Math.abs(by) > FLUSH ? shiftEnd(line, past === 'start', by) : line
  }
  return null
}

/**
 * The ground next to structures that end off it. Between two that both do and
 * are too close for the path to come down, it goes straight from one to the
 * other; else it eases to the ground. The ground's own height is not known
 * here, so an easing stretch says only how far off it the path is. Out of a
 * tunnel the path climbs its cut first, whose floor is known.
 */
function landings(all: PathStructure[], length: number, path: PathLine, carriers: Carrier[]): PathStructure[] {
  const out: PathStructure[] = []
  const off = (p: ProfilePoint | undefined) => (p && Math.abs(p[2] ?? 0) > LANDED ? p : undefined)
  const add = (profile: ProfilePoint[]) => out.push({
    startDistance: profile[0][0], endDistance: profile[profile.length - 1][0], kind: 'ground', ways: [], source: 'estimated', profile })
  for (let i = 0; i <= all.length; i++) {
    let later: ProfilePoint[] | null = null
    const [before, after] = [all[i - 1], all[i]]
    let [from, to] = [before?.endDistance ?? 0, after?.startDistance ?? length]
    let [down, up] = [off(before?.profile?.at(-1)), off(after?.profile?.[0])]
    if (to - from > JOINT) {
      const [climb, dive] = [down && throughCut(path, carriers, before, 'end', to), up && throughCut(path, carriers, after, 'start', from)]
      const [foot, head] = [climb?.at(-1)![0] ?? from, dive?.[0][0] ?? to]
      // Cuts that run into each other leave no ground between: straight from one tunnel to the next.
      if (foot <= head) {
        if (climb) [from, down] = [foot, off(climb.at(-1))]
        if (dive) [to, up] = [head, off(dive[0])]
        if (climb) add(climb)
        if (dive) later = dive
      }
    }
    if (to - from > JOINT) {
      const [fall, rise] = [Math.abs(down?.[2] ?? 0) / LANDING_GRADE, Math.abs(up?.[2] ?? 0) / LANDING_GRADE]
      if (down && up && fall + rise > to - from) add([[from, down[1], down[2]], [to, up[1], up[2]]])
      else {
        if (down) {
          const left = Math.max(0, 1 - (to - from) / fall)
          add([[from, null, down[2]], [Math.min(to, from + fall), null, down[2]! * left]])
        }
        if (up) {
          const left = Math.max(0, 1 - (to - from) / rise)
          add([[Math.max(from, to - rise), null, up[2]! * left], [to, null, up[2]]])
        }
      }
    }
    if (later) add(later)
    if (after) out.push(after)
  }
  return out
}

const round = (value: number | null, digits: number) => (value === null ? null : Math.round(value * 10 ** digits) / 10 ** digits + 0)

/**
 * The structures along a path, in order. A stretch takes the heights of the
 * carrier that holds its own way, so a path under or over another keeps to its
 * own; without one it stays a bridge or tunnel of unknown height.
 */
export function pathStructures(path: PathLine, tagged: TaggedStretch[], carriers: Carrier[]): PathStructure[] {
  const byWay = new Map<number, Carrier[]>()
  for (const { way } of tagged) if (way !== undefined) byWay.set(way, [])
  for (const carrier of carriers) for (const way of carrier.ways) byWay.get(way)?.push(carrier)
  const found = tagged
    .filter(s => s.endDistance > s.startDistance)
    .sort((a, b) => a.startDistance - b.startDistance)
    .flatMap((s): PathStructure[] => {
      const { startDistance, endDistance, kind, layer, way } = s
      const plain = { startDistance, endDistance, kind, ...(layer !== undefined && { layer }), ways: way === undefined ? [] : [way] }
      const unread = s.beside ? [] : [plain]
      if (way === undefined || kind === 'covered') return unread
      const at = stations(path, startDistance, endDistance)
      const read = (byWay.get(way) ?? []).filter(c => c.kind === kind)
        .flatMap(carrier => { const along = readAlong(path, at, carrier); return along ? [{ carrier, ...along }] : [] })
        .sort((a, b) => a.off - b.off)[0]
      if (!read) return unread
      const { carrier, profile } = read
      const level = layer ?? carrier.layer
      return [{ ...plain, ...(level !== undefined && { layer: level }), ...(carrier.id !== undefined && { deck: carrier.id }), ...(carrier.source && { source: carrier.source }), profile }]
    })
  return landings(joined(merged(found)), path.distances[path.distances.length - 1], path, carriers).map(s => ({
    ...s,
    startDistance: round(s.startDistance, 1)!,
    endDistance: round(s.endDistance, 1)!,
    ...(s.profile && { profile: simplified(s.profile).map(([d, h, a]): ProfilePoint => [round(d, 1)!, round(h, 2), round(a, 2)]) }),
  }))
}
