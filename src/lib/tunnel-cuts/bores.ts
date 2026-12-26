/**
 * The way through a tunnel: a height for its floor at every point from one
 * portal to the other, so a road runs down its cut, through the bore and out
 * again as one line.
 *
 * The heights at the mouths are those of the tunnel cuts, to the vertex.
 * Between them nothing is measured, so they are the simplest a road could
 * have: straight from mouth to mouth, lower where the ground, the bed of a
 * river or another tunnel over it leaves too little room, and never steeper
 * than its kind of way climbs.
 *
 * Pure: the caller reads the ways and cuts, and loads the ground.
 */
import { along, densify, metresPerUnit, type Point } from '../bridge-mesh/decks'
import { kindOf, underground, WIDTH, type Way } from './build'
import { KERB, PROFILES, ROOF, type BoreKind } from './tunnels'

/** Metres between the heights along a bore. */
export const BORE_STEP = 10
/** Metres within which ends join, and within which a cut's portal is that of a way's end; bores side by side share one cut. */
const JOIN = 1
const MOUTH_NEAR = 20
/** Metres of ground left over a bore's roof, and of river bed. */
const EARTH = 1
const BED = 3
/** Metres a bore with no known mouth lies under the ground, its floor counted, and for each layer below the first. */
const DEEP: Record<BoreKind, number> = { rail: 9, road: 8, path: 5 }
const LAYER = 6
/** Metres over which a change of grade is rounded off. */
const ROUND = 40
/** Metres a road lane is wide. */
const LANE = 3.6
/** Metres of shoulder a tagged width may count beside each outer lane. */
const SHOULDER = 3
/** Metres a point may lie off the line, and off the floor, to be left out. */
const OFF_LINE = 0.1
const OFF_FLOOR = 0.05
/** Metres of bore served as one piece, so a tile carries only what is near it. */
const PIECE = 500
/** Rounds in which ways between mouths too far apart in height are made steeper, and the most times a way's own grade. */
const STEEPER = 40
const STEEPEST = 15
/** Rounds in which tunnels make room for those over them. */
const ROUNDS = 4

/** A tunnel way as read: OSM's `width` and `lanes` where tagged. */
export type BoreWay = Way & { width?: number; lanes?: number }
/** A portal solved for the tunnel cuts: the line in from it, the floor along that line, and the ways' edges. */
export type Mouth = { kind: BoreKind; line: Point[]; floor: number[]; edges: [number, number]; piers?: boolean }
/** Metres deep the water is over a point, zero on land. */
export type WaterDepth = (p: Point) => number

export type Bore = {
  way: number
  kind: BoreKind
  points: Point[]
  /** The floor at each point, metres in the terrain's datum. */
  floor: number[]
  /** Metres from the line to the edge of the carriageway. */
  half: number
  headroom: number
  /** Whether the line starts, and ends, at a portal. */
  open: [boolean, boolean]
}

type Vertex = { p: Point; links: Array<[to: number, metres: number]>; pin?: number; ceiling: number; layer: number; kind: BoreKind; end: boolean }
type Run = { way: BoreWay; kind: BoreKind; points: Point[]; at: number[]; open: [boolean, boolean] }

/** Half the way's width: its tagged one unless its lanes could not fill it, since `width` is often that of both carriageways. */
function halfOf(w: BoreWay): number {
  const lanes = kindOf(w.cls) === 'road' && w.lanes ? w.lanes * LANE : undefined
  return (w.width !== undefined && !(lanes && w.width > lanes + 2 * SHOULDER) ? w.width : (lanes ?? WIDTH[w.cls])) / 2
}

/** A line from the portal of the cut its first point lies in: cut back to it, or led out to it along the cut. */
function fromPortal(points: Point[], mouth: Mouth, unit: number): Point[] {
  const portal = mouth.line[0]
  const far = (a: Point, b: Point) => Math.hypot(a[0] - b[0], a[1] - b[1]) * unit
  // Out past the way's end, where the cut opens at a building's face.
  const reached = mouth.line.findIndex((p, i) => i > 0 && far(p, points[0]) < JOIN)
  if (reached > 0 && far(portal, points[0]) > JOIN) return [...mouth.line.slice(0, reached), ...points]
  for (let i = 1; i < points.length; i++) {
    const [a, b] = [points[i - 1], points[i]]
    const [dx, dy] = [b[0] - a[0], b[1] - a[1]]
    const t = ((portal[0] - a[0]) * dx + (portal[1] - a[1]) * dy) / (dx * dx + dy * dy || 1)
    if (t > 1) continue
    const on: Point = [a[0] + dx * Math.max(0, t), a[1] + dy * Math.max(0, t)]
    if (far(on, portal) < JOIN) return [portal, ...points.slice(far(portal, b) < JOIN ? i + 1 : i)]
    break
  }
  return points
}

/** Every point's least `value`, or that of a point near it raised by `grade` for each metre between them; `from` is filled with the point next to it on the way there. */
function lowered(vertices: Vertex[], value: number[], grade: number[], from?: number[]): number[] {
  const out = [...value]
  const queue = new Heap()
  value.forEach((v, i) => Number.isFinite(v) && queue.push(v, i))
  for (let next = queue.pop(); next; next = queue.pop()) {
    const [v, i] = next
    if (v > out[i]) continue
    for (const [to, metres] of vertices[i].links) {
      const h = v + metres * Math.max(grade[i], grade[to])
      if (h < out[to] - 1e-6) {
        out[to] = h
        if (from) from[to] = i
        queue.push(h, to)
      }
    }
  }
  return out
}

class Heap {
  private readonly items: Array<[number, number]> = []
  push(v: number, i: number) {
    const a = this.items
    let k = a.push([v, i]) - 1
    for (; k > 0 && a[(k - 1) >> 1][0] > a[k][0]; k = (k - 1) >> 1) [a[k], a[(k - 1) >> 1]] = [a[(k - 1) >> 1], a[k]]
  }
  pop(): [number, number] | undefined {
    const a = this.items
    const top = a[0], last = a.pop()
    if (a.length && last) {
      a[0] = last
      for (let k = 0; ;) {
        const [l, r] = [2 * k + 1, 2 * k + 2]
        const least = r < a.length && a[r][0] < a[l][0] ? r : l
        if (least >= a.length || a[least][0] >= a[k][0]) break
        ;[a[k], a[least]] = [a[least], a[k]]
        k = least
      }
    }
    return top
  }
}

/** Heights running straight from pin to pin through the network; NaN where no pin is reached. */
function straight(vertices: Vertex[], parts: number[][]): number[] {
  const out = vertices.map(v => v.pin ?? NaN)
  for (const part of parts) {
    const pinned = part.filter(i => vertices[i].pin !== undefined)
    if (!pinned.length) continue
    // Solved on the junctions alone, the points between lying straight from one to the next.
    const key = new Set(part.filter(i => vertices[i].pin !== undefined || vertices[i].links.length !== 2))
    const spans = new Map<string, { a: number; b: number; via: Array<[number, number]>; metres: number }>()
    for (const a of key) for (const first of vertices[a].links) {
      let [from, [to, metres]] = [a, first]
      const via: Array<[number, number]> = []
      while (!key.has(to)) {
        via.push([to, metres])
        const next: [number, number] = vertices[to].links.find(([n]) => n !== from) ?? vertices[to].links[0]
        ;[from, to, metres] = [to, next[0], metres + next[1]]
      }
      if (a < to || (a === to && via.length)) spans.set(`${a}:${to}:${via[0]?.[0] ?? ''}`, { a, b: to, via, metres })
    }
    const list = [...spans.values()]
    const mean = pinned.reduce((s, i) => s + vertices[i].pin!, 0) / pinned.length
    const h = new Map([...key].map(i => [i, vertices[i].pin ?? mean]))
    const beside = new Map<number, Array<[number, number]>>()
    for (const { a, b, metres } of list) for (const [p, q] of [[a, b], [b, a]]) beside.set(p, [...(beside.get(p) ?? []), [q, 1 / Math.max(metres, 0.1)]])
    for (let round = 0, moved = 1; round < 2000 && moved > 0.005; round++) {
      moved = 0
      for (const [i, near] of beside) {
        if (vertices[i].pin !== undefined) continue
        const to = near.reduce((s, [q, w]) => s + h.get(q)! * w, 0) / near.reduce((s, [, w]) => s + w, 0)
        moved = Math.max(moved, Math.abs(to - h.get(i)!))
        h.set(i, to)
      }
    }
    for (const [i, v] of h) out[i] = v
    for (const { a, b, via, metres } of list) for (const [i, at] of via) out[i] = h.get(a)! + (h.get(b)! - h.get(a)!) * (at / metres)
  }
  return out
}

/** Vertices that hang together. */
function partsOf(vertices: Vertex[]): number[][] {
  const seen = new Set<number>()
  return vertices.flatMap((_, from) => {
    if (seen.has(from)) return []
    const part = [from]
    seen.add(from)
    for (let k = 0; k < part.length; k++) for (const [to] of vertices[part[k]].links) if (!seen.has(to)) { seen.add(to); part.push(to) }
    return [part]
  })
}

/** Metres along the network from each vertex to the nearest of `sources`, raised by each one's own height: the least any pin lets it be. */
const heldUp = (vertices: Vertex[], grade: number[]) =>
  lowered(vertices, vertices.map(v => (v.pin === undefined ? Infinity : -v.pin)), grade).map(v => -v)

/** Where tunnels of different layers cross: the lower one's vertices nearest, and the upper's. */
function crossings(vertices: Vertex[], runs: Run[]): Array<{ upper: number; lower: number }> {
  if (!vertices.length) return []
  const unit = metresPerUnit(vertices[0].p[1])
  const cell = (3 * BORE_STEP) / unit
  const cells = new Map<string, Array<{ run: number; i: number }>>()
  runs.forEach((r, run) => r.points.slice(1).forEach((b, i) => {
    const a = r.points[i]
    for (const k of new Set([a, b].map(p => `${Math.floor(p[0] / cell)},${Math.floor(p[1] / cell)}`))) cells.set(k, [...(cells.get(k) ?? []), { run, i }])
  }))
  const out = new Map<string, { upper: number; lower: number }>()
  for (const list of cells.values()) for (let x = 0; x < list.length; x++) for (let y = x + 1; y < list.length; y++) {
    const [s, t] = [list[x], list[y]]
    const [r, q] = [runs[s.run], runs[t.run]]
    if (r.way.layer === q.way.layer) continue
    const [a, b, c, d] = [r.points[s.i], r.points[s.i + 1], q.points[t.i], q.points[t.i + 1]]
    const det = (b[0] - a[0]) * (d[1] - c[1]) - (b[1] - a[1]) * (d[0] - c[0])
    if (!det) continue
    const u = ((c[0] - a[0]) * (d[1] - c[1]) - (c[1] - a[1]) * (d[0] - c[0])) / det
    const v = ((c[0] - a[0]) * (b[1] - a[1]) - (c[1] - a[1]) * (b[0] - a[0])) / det
    // Ways of one bore meet at their ends without crossing.
    if (u < 0 || u > 1 || v < 0 || v > 1) continue
    const [i, j] = [r.at[s.i + (u > 0.5 ? 1 : 0)], q.at[t.i + (v > 0.5 ? 1 : 0)]]
    if (i === j || vertices[i].links.some(([n]) => n === j)) continue
    const [upper, lower] = r.way.layer > q.way.layer ? [i, j] : [j, i]
    out.set(`${upper}:${lower}`, { upper, lower })
  }
  return [...out.values()]
}

/** A tunnel laid out from its mouths: the points a height is wanted at, and the mouth at either end. */
export type Laid = { way: BoreWay; kind: BoreKind; points: Point[]; mouths: [Mouth | undefined, Mouth | undefined]; ends: [Point, Point] }

/** The tunnels mapped underground among `ways`, each led to its cuts' portals. */
export function layOut(ways: BoreWay[], mouths: Mouth[]): Laid[] {
  const tunnels = ways.filter(w => underground(w) && w.points.length > 1)
  // Only an end no other tunnel goes on from can be a mouth.
  const key = (p: Point, kind: BoreKind) => `${kind}:${p[0].toFixed(9)},${p[1].toFixed(9)}`
  const ends = new Map<string, number>()
  for (const w of tunnels) for (const p of [w.points[0], w.points.at(-1)!]) {
    const k = key(p, kindOf(w.cls))
    ends.set(k, (ends.get(k) ?? 0) + 1)
  }
  return tunnels.map(way => {
    const kind = kindOf(way.cls)
    // Each at its own scale, not that of whatever it is solved beside.
    const unit = metresPerUnit(way.points[0][1])
    const own: [Point, Point] = [way.points[0], way.points.at(-1)!]
    let [first, last] = own.map(p => {
      if (ends.get(key(p, kind))! > 1) return undefined
      return mouths.filter(m => m.kind === kind)
        .map(m => ({ m, far: Math.min(...m.line.slice(0, 7).map(q => Math.hypot(q[0] - p[0], q[1] - p[1]) * unit)) }))
        .filter(n => n.far < MOUTH_NEAR).sort((a, b) => a.far - b.far)[0]?.m
    })
    // One cut near both ends of a short way is the mouth of the end it leads in from.
    if (first && first === last) {
      const [a, b] = [first.line[0], first.line.at(-1)!]
      if ((b[0] - a[0]) * (own[1][0] - own[0][0]) + (b[1] - a[1]) * (own[1][1] - own[0][1]) > 0) last = undefined
      else first = undefined
    }
    let points = way.points
    if (first) points = fromPortal(points, first, unit)
    if (last) points = fromPortal([...points].reverse(), last, unit).reverse()
    return { way, kind, points: densify(points, BORE_STEP), mouths: [first, last], ends: own }
  })
}

/** What is known around the tunnels: `ground` is NaN where there is no terrain, `open` tells where a way of the kind goes on in the open, and `known` gives heights tagged inside a tunnel. */
export type Known = { ground: (p: Point) => number; water?: WaterDepth; open?: (p: Point, kind: BoreKind) => boolean; known?: (p: Point) => number | undefined }

/**
 * The floor of every tunnel laid out. A tunnel's height hangs on all it
 * joins and crosses, so hand it whole networks: then it comes out the same
 * whichever of its tunnels was asked for.
 */
export function solveBores(laid: Laid[], { ground, water = () => 0, open = () => false, known: tagged = () => undefined }: Known): Bore[] {
  if (!laid.length) return []
  // Near enough for telling places apart; lengths are taken at each point's own scale.
  const unit = metresPerUnit(laid[0].points[0][1])
  const vertices: Vertex[] = []
  const known = new Map<string, number[]>()
  const cell = (JOIN * 4) / unit
  const vertexAt = (p: Point, kind: BoreKind, layer: number, end: boolean): number => {
    const [cx, cy] = [Math.floor(p[0] / cell), Math.floor(p[1] / cell)]
    for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++)
      for (const i of known.get(`${kind}:${cx + dx},${cy + dy}`) ?? []) {
        const v = vertices[i]
        // Two ways are one bore where they share a place on one layer, or where both end.
        if ((v.layer === layer || (v.end && end)) && Math.hypot(v.p[0] - p[0], v.p[1] - p[1]) * unit < 0.2) return i
      }
    const i = vertices.push({ p, links: [], ceiling: Infinity, layer, kind, end }) - 1
    const key = `${kind}:${cx},${cy}`
    known.set(key, [...(known.get(key) ?? []), i])
    return i
  }

  const runs: Run[] = laid.map(({ way, kind, points, mouths, ends }) => {
    const at = points.map((p, i) => vertexAt(p, kind, way.layer, i === 0 || i === points.length - 1))
    at.forEach((v, i) => {
      if (!i || at[i - 1] === v) return
      const metres = Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]) * metresPerUnit(points[i][1])
      vertices[v].links.push([at[i - 1], metres])
      vertices[at[i - 1]].links.push([v, metres])
    })
    const isOpen = [0, 1].map(e => {
      const v = vertices[at[e ? at.length - 1 : 0]], mouth = mouths[e]
      if (mouth) v.pin = mouth.floor[0]
      else if (open(ends[e], kind) && Number.isFinite(ground(v.p))) v.pin = ground(v.p)
      return mouth !== undefined || v.pin !== undefined
    }) as [boolean, boolean]
    return { way, kind, points, at, open: isOpen }
  })
  // A way that lies in its cut from end to end has nothing under the ground: the next one comes out at its portal.
  const inCut = (r: Run) => new Set(r.at).size < 2
  const portals = new Set(runs.filter(r => inCut(r) && (r.open[0] || r.open[1])).map(r => r.at[0]))
  for (const r of runs) for (const e of [0, 1]) if (portals.has(r.at[e ? r.at.length - 1 : 0])) r.open[e] = true

  const room = (v: Vertex) => PROFILES[v.kind].headroom + ROOF
  const top = vertices.map(v => ground(v.p))
  // A pit one point wide is a fault of the terrain: a wall, a shaft or a quay, not a valley to go under.
  const over = [...top]
  for (const { at } of runs) for (let i = 1; i + 1 < at.length; i++) {
    const rim = Math.min(top[at[i - 1]], top[at[i + 1]])
    if (rim > top[at[i]]) over[at[i]] = rim
  }
  vertices.forEach((v, i) => {
    const depth = water(v.p), g = over[i]
    if (Number.isFinite(g)) v.ceiling = g - room(v) - (depth > 0 ? depth + BED : EARTH)
  })
  // A height tagged above the roof's room is the street's, not the tunnel's.
  for (const v of vertices) {
    const height = v.pin === undefined ? tagged(v.p) : undefined
    if (height !== undefined && height <= v.ceiling + EARTH) v.pin = height
  }
  const parts = partsOf(vertices)
  const grade = vertices.map(v => PROFILES[v.kind].grade)
  // Mouths too far apart in height for that grade are met by a steeper one, on the way between them alone: a whole subway hangs together.
  const own = [...grade]
  for (let round = 0; round < STEEPER; round++) {
    const from: number[] = []
    const low = lowered(vertices, vertices.map(v => v.pin ?? Infinity), grade, from)
    const more = new Map<number, number>()
    vertices.forEach((v, i) => {
      if (v.pin === undefined || low[i] > v.pin - 0.01) return
      const between = [i]
      let at = i
      while (from[at] !== undefined) between.push(at = from[at])
      const by = (v.pin - low[at]) / Math.max(low[i] - low[at], 1e-6)
      for (const k of between) more.set(k, Math.max(more.get(k) ?? 1, by))
    })
    let moved = false
    for (const [i, by] of more) {
      const next = Math.min(own[i] * STEEPEST, grade[i] * by * 1.0001)
      if (next > grade[i]) [grade[i], moved] = [next, true]
    }
    if (!moved) break
  }

  const line = straight(vertices, parts)
  const held = heldUp(vertices, grade)
  const crossed = crossings(vertices, runs)
  const solve = () => lowered(vertices, vertices.map((v, i) => {
    // With no mouth to run from, it lies as deep as its kind and layer do.
    const wish = Number.isFinite(line[i]) ? line[i] : v.ceiling + room(v) + EARTH - DEEP[v.kind] - LAYER * Math.max(0, -v.layer - 1)
    return Math.max(Math.min(wish, v.ceiling), Number.isFinite(held[i]) ? held[i] : -Infinity)
  }), grade)
  let floor = solve()
  for (let round = 0; round < ROUNDS; round++) {
    let moved = false
    for (const { upper, lower } of crossed) {
      const most = floor[upper] - room(vertices[lower])
      if (floor[lower] <= most + 0.05 || vertices[lower].ceiling <= most) continue
      vertices[lower].ceiling = most
      moved = true
    }
    if (!moved) break
    floor = solve()
  }

  return runs.filter(r => !inCut(r)).flatMap(({ way, kind, points, at, open }) => {
    if (way.id === undefined || at.some(i => !Number.isFinite(floor[i]))) return []
    return [{ way: way.id, kind, points, floor: rounded(at.map(i => floor[i]), along(points)), half: halfOf(way), headroom: PROFILES[kind].headroom, open }]
  })
}

/** Changes of grade eased into each other, both ends kept: ways of one bore meet there. */
function rounded(floor: number[], d: number[]): number[] {
  const last = d[d.length - 1]
  return floor.map((h, i) => {
    const reach = Math.min(ROUND / 2, d[i], last - d[i])
    if (reach <= 0) return h
    let sum = 0, weight = 0
    for (let k = 0; k < floor.length; k++) {
      const w = reach - Math.abs(d[k] - d[i])
      if (w <= 0) continue
      sum += floor[k] * w
      weight += w
    }
    return weight ? sum / weight : h
  })
}

export type Piece = { points: Point[]; floor: number[]; open: [boolean, boolean] }

/** A bore as stored: the points it is straight between, in pieces that share the point they meet at. */
export function pieces({ points, floor, open }: Bore): Piece[] {
  const unit = metresPerUnit(points[0][1])
  const d = along(points)
  const keep = new Set([0, points.length - 1])
  // Cut first, so a piece's end is kept.
  const count = Math.max(1, Math.round(d.at(-1)! / PIECE))
  const cuts = [0]
  for (let k = 1; k < count; k++) {
    const i = d.findIndex(v => v >= (d.at(-1)! * k) / count)
    if (i > cuts.at(-1)! && i < points.length - 1) cuts.push(i)
  }
  cuts.push(points.length - 1)
  const thin = (a: number, b: number) => {
    let [worst, at] = [1, -1]
    for (let i = a + 1; i < b; i++) {
      const t = (d[i] - d[a]) / (d[b] - d[a] || 1)
      const off = Math.max(
        (Math.hypot(points[a][0] + (points[b][0] - points[a][0]) * t - points[i][0], points[a][1] + (points[b][1] - points[a][1]) * t - points[i][1]) * unit) / OFF_LINE,
        Math.abs(floor[a] + (floor[b] - floor[a]) * t - floor[i]) / OFF_FLOOR)
      if (off > worst) [worst, at] = [off, i]
    }
    if (at < 0) return
    keep.add(at)
    thin(a, at)
    thin(at, b)
  }
  return cuts.slice(1).map((b, k) => {
    const a = cuts[k]
    keep.add(a).add(b)
    thin(a, b)
    const at = [...keep].filter(i => i >= a && i <= b).sort((x, y) => x - y)
    return { points: at.map(i => points[i]), floor: at.map(i => floor[i]), open: [open[0] && a === 0, open[1] && b === points.length - 1] }
  })
}
