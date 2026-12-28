/**
 * Bridge deck geometry and height profiles.
 *
 * Positions are Web Mercator units (0-1 across the world), heights metres.
 * Parchment's client-side fallback (`web/src/lib/map-decks/decks.ts`) follows
 * the same rules, with a layer's clearance standing in for the crossings it
 * cannot see:
 *
 *   - an end that meets a road or railway on the ground sits on the ground
 *   - an end that meets another deck rests on that deck
 *   - between, the deck is one arch: the lowest concave profile over the ground
 *     and what it crosses, climbing no steeper than MAX_GRADE from an end that
 *     is held, eased into vertical curves. A bridge never sags between two
 *     things it clears, so a long viaduct over a street grid runs level
 *   - decks side by side at about one height are joined at the higher one
 *   - a node of the way tagged `ele` pins the deck at that height exactly; the
 *     deck runs through its pins on straight grades and parabolic vertical
 *     curves (see `pinned`), and nothing later moves it off them
 */

export type Point = [number, number]

export type Kind = 'road' | 'rail' | 'path'

export type Way = {
  /** A few metres of road between two bridges, not tagged as one: whether it is the bridge's is asked of the terrain. */
  pier?: boolean
  id: number
  points: Point[]
  kind: Kind
  /** OSM `layer`, at least 1; `untagged` where the way has none and 1 is assumed. */
  layer: number
  untagged?: boolean
  /** Whether it is a span that opens for ships. */
  movable?: boolean
  /** Whether it is a rack railway, which climbs steeper than a train. */
  rack?: boolean
  /** Carriageway width in metres. */
  width: number
  /** The road it carries, by class and ref or name, so a junction carries the road on rather than a ramp that happens to run straighter. */
  road?: string
  /** Its nodes tagged `ele`: the vertex, and the deck's height there in metres in the terrain's datum (see datum.ts); `under` a roof, on a covered way; `surveyed`, where it is from a survey and not the tag. */
  pins?: Array<{ vertex: number; height: number; under?: boolean; surveyed?: boolean }>
  /** Its own `ele`, a least height for its deck at its middle. */
  ele?: number
  /** Mapped as a road's sidewalk (`footway=sidewalk`). */
  sidewalk?: boolean
}

/** A height a deck stands at exactly, at a distance along it: a node tagged `ele`. */
export type Pin = { at: number; height: number; under?: boolean; surveyed?: boolean }

export type Chain = {
  ways: number[]
  points: Point[]
  kind: Kind
  layer: number
  /** Metres from the centreline to the left and right edges: the widest, where they vary. */
  edges: [number, number]
  /** Metres from the centreline to the left and right edges at each point, where they vary. */
  sides?: [number[], number[]]
  /**
   * A road deck's edges fitted to the bridge outline it lies in, before it is
   * shaped to it (`edges` stays its carriageway, the least a shape may be):
   * how far it reaches when deciding what meets it and what it takes in, and
   * its edges if it cannot be shaped.
   */
  fit?: [number, number]
  /** The road it carries, by class and ref or name, as its first way's. */
  road?: string
  /** Sidewalks folded in: the side, how far out from the centreline, and the stretch along the deck in metres. */
  paths?: Array<{ side: 0 | 1; out: number; from: number; to: number }>
  /** Its ways' nodes tagged `ele`, by where they lie. */
  pins?: Array<{ point: Point; height: number; under?: boolean; surveyed?: boolean }>
  /** Every way of it mapped as a road's sidewalk. */
  sidewalk?: boolean
}

/** Steepest a deck climbs, as a grade. */
export const MAX_GRADE = 0.06
/** Height per OSM layer that a deck stands clear of the ground beneath it. */
export const LAYER_CLEARANCE = 6
/** Length of the level stretch kept over what a deck crosses, in metres. Easing over VERTICAL_CURVE rounds a lone crest a few tenths of a metre under it. */
export const CURVE = 24
/** Length of the vertical curve a deck's grades are eased into, in metres. */
export const VERTICAL_CURVE = 90
/** Metres each side of a sample whose ground is read together, so a lone tree, mast or stray pixel does not lift a deck. */
export const GROUND_SPAN = 12
/** Metres a deck may run below the ground under it, which the client draws it over, rather than kink over a bump. */
export const TERRAIN_SLACK = 0.5
/** Farthest an outline point may lie from a deck's centreline and still be its edge, in metres. */
export const MAX_REACH = 16

const WORLD = 40075016.686

export function mercator(lng: number, lat: number): Point {
  const s = Math.sin((lat * Math.PI) / 180)
  return [(lng + 180) / 360, 0.5 - Math.log((1 + s) / (1 - s)) / (4 * Math.PI)]
}

export function lngLat([x, y]: Point): [number, number] {
  return [x * 360 - 180, (Math.atan(Math.sinh(Math.PI * (1 - 2 * y))) * 180) / Math.PI]
}

/** Metres per mercator unit at a mercator y. */
export function metresPerUnit(y: number): number {
  return WORLD * Math.cos(Math.atan(Math.sinh(Math.PI * (1 - 2 * y))))
}

/** A bounding box in mercator units: west, north, east, south (y grows southward). */
export type Box = [number, number, number, number]

function boxOf(points: Point[]): Box {
  let [x0, y0, x1, y1] = [Infinity, Infinity, -Infinity, -Infinity]
  for (const [x, y] of points) [x0, y0, x1, y1] = [Math.min(x0, x), Math.min(y0, y), Math.max(x1, x), Math.max(y1, y)]
  return [x0, y0, x1, y1]
}

const boxes = new WeakMap<Point[], Box>()

/** A line's bounding box, worked out once per points array. */
export function box(points: Point[]): Box {
  let b = boxes.get(points)
  if (!b) boxes.set(points, (b = boxOf(points)))
  return b
}

/** Whether two boxes overlap. */
export const meet = (a: Box, b: Box) => a[0] <= b[2] && b[0] <= a[2] && a[1] <= b[3] && b[1] <= a[3]

/** Whether a point lies in a box. */
export const covers = (b: Box, [x, y]: Point) => x >= b[0] && x <= b[2] && y >= b[1] && y <= b[3]

/**
 * A box grown by `metres` on every side, at the scale of its poleward edge so
 * it is never short: the cheap test that rules a pair of decks out before the
 * point-by-point one.
 */
export function grow([x0, y0, x1, y1]: Box, metres: number): Box {
  const u = metres / Math.min(metresPerUnit(y0), metresPerUnit(y1))
  return [x0 - u, y0 - u, x1 + u, y1 + u]
}

/** Distances along a line in metres, from its first point. */
export function along(points: Point[]): number[] {
  const out = [0]
  for (let i = 1; i < points.length; i++) {
    const [x0, y0] = points[i - 1]
    const [x1, y1] = points[i]
    out.push(out[i - 1] + Math.hypot(x1 - x0, y1 - y0) * metresPerUnit((y0 + y1) / 2))
  }
  return out
}

/** A line resampled every `step` metres along it, ending on its last point. */
export function resample(points: Point[], step: number): Point[] {
  const d = along(points)
  const total = d[d.length - 1]
  const n = Math.max(1, Math.ceil(total / step - 1e-9))
  const out: Point[] = []
  let i = 1
  for (let k = 0; k <= n; k++) {
    const at = Math.min(k * step, total)
    while (i < d.length - 1 && d[i] < at) i++
    const t = (at - d[i - 1]) / (d[i] - d[i - 1] || 1)
    const [a, b] = [points[i - 1], points[i]]
    out.push([a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t])
  }
  return out
}

const key = (p: Point) => `${p[0]},${p[1]}`

/** Unit direction leaving a way's end at `p`, into the way. */
function leaving(w: Way, p: Point): Point {
  const pts = key(w.points[0]) === key(p) ? w.points : [...w.points].reverse()
  const [a, b] = [pts[0], pts[1]]
  const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
  return [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
}

/** Least turn, as the cosine between the two ways leaving a node, at which a road counts as carrying straight on. */
const ONWARD = -0.5
/** Most a chain may turn at a node, as that cosine: sharper, two roads or tracks part at a gore or a turnout. A path may double back at a landing. */
const FOLD = 0

/**
 * Ways joined end to end into chains, one per roadway. OSM ways share their
 * end nodes, so ends match exactly. Only ways of one kind and layer join, so
 * stacked decks never do, but for two meeting alone where one has no layer.
 * Where three or more meet, the pair that carries one road on (same class and
 * ref or name, turning no sharper than ONWARD) joins, else the straightest
 * pair, and the rest end there. Only a path folds back.
 */
export function chains(ways: Way[]): Chain[] {
  // By id, so a tie between pairs goes the same way whatever order the rows came in.
  const sorted = [...ways].sort((a, b) => a.id - b.id)
  const ends = new Map<string, Way[]>()
  for (const w of sorted)
    for (const p of [w.points[0], w.points[w.points.length - 1]]) ends.set(key(p), [...(ends.get(key(p)) ?? []), w])
  const used = new Set<number>()
  const out: Chain[] = []
  const next = (p: Point, from: Way) => {
    const kin = (ends.get(key(p)) ?? []).filter(o => o.kind === from.kind)
    // Two ways meeting alone carry one deck on where one has no layer: mappers often leave a bridge's anchorage stretch untagged.
    const like = kin.length === 2 && kin.some(o => o.untagged) ? kin : kin.filter(o => o.layer === from.layer)
    if (like.length < 2) return null
    let best: [Way, Way] | null = null
    let score = -Infinity
    for (let i = 0; i < like.length; i++)
      for (let j = i + 1; j < like.length; j++) {
        const [u, v] = [leaving(like[i], p), leaving(like[j], p)]
        const dot = u[0] * v[0] + u[1] * v[1]
        if (dot > FOLD && from.kind !== 'path') continue
        const same = like[i].road !== undefined && like[i].road === like[j].road && dot <= ONWARD
        if ((same ? 2 : 0) - dot > score) [best, score] = [[like[i], like[j]], (same ? 2 : 0) - dot]
      }
    const other = best?.[0] === from ? best[1] : best?.[1] === from ? best[0] : null
    return other && other !== from && !used.has(other.id) ? other : null
  }
  for (const start of sorted) {
    if (used.has(start.id)) continue
    used.add(start.id)
    let points = [...start.points]
    const members = [start]
    for (const forward of [true, false]) {
      let tail = members[forward ? members.length - 1 : 0]
      for (;;) {
        const end = forward ? points[points.length - 1] : points[0]
        const w = next(end, tail)
        if (!w) break
        used.add(w.id)
        const wp = key(w.points[0]) === key(end) ? w.points : [...w.points].reverse()
        points = forward ? [...points, ...wp.slice(1)] : [...[...wp].reverse(), ...points.slice(1)]
        if (forward) members.push(w)
        else members.unshift(w)
        tail = w
      }
    }
    const width = Math.max(...members.map(m => m.width))
    // A node two ways share is one pin, under a roof if either way is.
    const shared = new Map<string, { point: Point; height: number; under?: boolean; surveyed?: boolean }>()
    for (const m of members)
      for (const p of m.pins ?? []) {
        const at = key(m.points[p.vertex])
        const known = shared.get(at)
        const under = p.under || known?.under
        // One way's survey of the node goes before another's tag.
        if (known?.surveyed && !p.surveyed) {
          if (under) known.under = true
          continue
        }
        shared.set(at, { point: m.points[p.vertex], height: p.height, ...(under ? { under: true } : {}), ...(p.surveyed ? { surveyed: true } : {}) })
      }
    const pins = [...shared.values()]
    out.push({
      ways: members.map(m => m.id), points, kind: start.kind, layer: Math.max(...members.map(m => m.layer)), edges: [width / 2, width / 2], road: members.find(m => m.road)?.road,
      ...(pins.length ? { pins } : {}), ...(members.every(m => m.sidewalk) ? { sidewalk: true } : {}),
    })
  }
  return out
}

/**
 * Where a point lies beside a line: metres from it, which side, whether it
 * falls alongside a segment rather than off either end, and where.
 */
export function beside(points: Point[], q: Point, segments?: number[]): { distance: number; left: boolean; alongside: boolean; segment: number; t: number } {
  let best = { distance: Infinity, left: true, alongside: false, segment: 1, t: 0 }
  const scale = metresPerUnit(q[1])
  const count = segments ? segments.length : points.length - 1
  for (let k = 0; k < count; k++) {
    const i = segments ? segments[k] : k + 1
    const [a, b] = [points[i - 1], points[i]]
    const dx = b[0] - a[0]
    const dy = b[1] - a[1]
    const raw = ((q[0] - a[0]) * dx + (q[1] - a[1]) * dy) / (dx * dx + dy * dy || 1)
    const t = Math.max(0, Math.min(1, raw))
    const distance = Math.hypot(a[0] + dx * t - q[0], a[1] + dy * t - q[1]) * scale
    if (distance < best.distance) {
      const alongside = (raw >= 0 || i > 1) && (raw <= 1 || i < points.length - 1)
      best = { distance, left: (q[0] - a[0]) * -dy + (q[1] - a[1]) * dx > 0, alongside, segment: i, t }
    }
  }
  return best
}

/** Metres across a cell of a line's segment index. */
const INDEX_CELL = 24

const indexes = new WeakMap<Point[], { cell: number; cells: Map<number, number[]> }>()

/** A line's segments by grid cell, each by the index of its second point; built once per points array. */
function segmentIndex(points: Point[]) {
  let index = indexes.get(points)
  if (index) return index
  const cell = INDEX_CELL / metresPerUnit(points[0][1])
  const cells = new Map<number, number[]>()
  for (let i = 1; i < points.length; i++) {
    const [a, b] = [points[i - 1], points[i]]
    for (let x = Math.floor(Math.min(a[0], b[0]) / cell); x <= Math.floor(Math.max(a[0], b[0]) / cell); x++)
      for (let y = Math.floor(Math.min(a[1], b[1]) / cell); y <= Math.floor(Math.max(a[1], b[1]) / cell); y++) {
        const k = x * 4194304 + y
        const list = cells.get(k)
        if (list) list.push(i)
        else cells.set(k, [i])
      }
  }
  indexes.set(points, (index = { cell, cells }))
  return index
}

/** The segments of a line that may lie within `metres` of a point, by the index of their second point. */
export function nearSegments(points: Point[], p: Point, metres: number): number[] {
  const { cell, cells } = segmentIndex(points)
  const r = metres / metresPerUnit(p[1])
  const out = new Set<number>()
  for (let x = Math.floor((p[0] - r) / cell); x <= Math.floor((p[0] + r) / cell); x++)
    for (let y = Math.floor((p[1] - r) / cell); y <= Math.floor((p[1] + r) / cell); y++)
      for (const i of cells.get(x * 4194304 + y) ?? []) out.add(i)
  return [...out]
}

/**
 * Road decks fitted to an outline (a `man_made=bridge` area or the
 * carriageway's kerbs): each outline point goes to the nearest road deck, and
 * a deck's edge on each side is the farthest of its points there. A side with
 * none mirrors the other. `rivals` are other decks the points may be nearer
 * to, which take them without being fitted, so a deck never reaches across
 * its twin to the twin's far kerb.
 */
export function fitEdges(decks: Chain[], outline: Point[], rivals: Chain[] = []): Chain[] {
  const roads = decks.filter(d => d.kind === 'road')
  const others = rivals.filter(d => d.kind === 'road' && !roads.includes(d))
  const reach = new Map<Chain, [number, number]>()
  const candidates = [...roads, ...others].map(road => ({ road, bounds: grow(box(road.points), MAX_REACH) }))
  for (const q of outline) {
    let nearest: Chain | null = null
    let near: ReturnType<typeof beside> | null = null
    for (const { road, bounds } of candidates) {
      if (!covers(bounds, q)) continue
      const b = beside(road.points, q)
      if (!near || b.distance < near.distance) [nearest, near] = [road, b]
    }
    if (!nearest || !near || !roads.includes(nearest) || !near.alongside || near.distance >= MAX_REACH) continue
    const r = reach.get(nearest) ?? [0, 0]
    r[near.left ? 0 : 1] = Math.max(r[near.left ? 0 : 1], near.distance)
    reach.set(nearest, r)
  }
  return decks.map(d => {
    const r = reach.get(d)
    if (!r || (!r[0] && !r[1])) return d
    return { ...d, edges: [r[0] || r[1], r[1] || r[0]] }
  })
}

/**
 * Farthest a path's near edge may lie past a road deck's edge and still be part
 * of its deck, in metres: beyond, it is a walkway of its own. A way mapped as
 * the road's sidewalk reaches farther, as a carriageway is often wider than its
 * lanes give.
 */
const ABUTTING = 2
export const SIDEWALK_REACH = 6

/**
 * Sidewalks and cycle tracks mapped as bridges of their own beside a road
 * bridge, folded into the nearest road deck they abut (`paths`): the deck
 * widens to take them in where they run beside it (see `widen`), not along the
 * whole of it.
 */
export function absorbPaths(decks: Chain[]): Chain[] {
  const roads = decks.filter(d => d.kind === 'road').map(d => ({ ...d, ways: [...d.ways], paths: [...(d.paths ?? [])] }))
  const kept: Chain[] = []
  for (const path of decks) {
    if (path.kind !== 'path') {
      if (path.kind !== 'road') kept.push(path)
      continue
    }
    const samples = path.points.flatMap((p, i) => (i ? [[(p[0] + path.points[i - 1][0]) / 2, (p[1] + path.points[i - 1][1]) / 2] as Point, p] : [p]))
    const width = path.edges[0] + path.edges[1]
    const reach = path.sidewalk ? SIDEWALK_REACH : ABUTTING
    let [host, nearest] = [undefined as (typeof roads)[number] | undefined, Infinity]
    for (const road of roads) {
      if (road.layer !== path.layer) continue
      const near = samples.map(q => beside(road.points, q))
      const side = near[0].left
      const inside = near.filter(n => n.alongside).map(n => n.distance)
      const abuts = inside.length >= near.length / 2 && Math.max(...inside) - Math.min(...inside) < 4 &&
        near.every(n => n.left === side && n.distance - width / 2 < Math.max((road.fit ?? road.edges)[side ? 0 : 1], 1) + reach)
      if (abuts && Math.min(...inside) < nearest) [host, nearest] = [road, Math.min(...inside)]
    }
    if (!host) {
      kept.push(path)
      continue
    }
    const near = samples.map(q => beside(host.points, q)).filter(n => n.alongside)
    const d = along(host.points)
    const at = near.map(n => d[n.segment - 1] + (d[n.segment] - d[n.segment - 1]) * n.t)
    host.paths.push({ side: near[0].left ? 0 : 1, out: Math.max(...near.map(n => n.distance + width / 2)), from: Math.min(...at), to: Math.max(...at) })
    host.ways.push(...path.ways)
  }
  return [...roads, ...kept]
}

/** Tracks in a road bridge's carriageway (a street-running tram) folded into its deck: mostly in its reach, never off to one side, at most RUN_PAST past its ends. */
export function absorbTracks(decks: Chain[]): Chain[] {
  const roads = decks.filter(d => d.kind === 'road').map(d => ({ ...d, ways: [...d.ways] }))
  const kept: Chain[] = []
  for (const deck of decks) {
    if (deck.kind === 'road') continue
    if (deck.kind !== 'rail') {
      kept.push(deck)
      continue
    }
    const samples = resample(deck.points, TRACK_SAMPLE)
    const host = roads.find(road => {
      if (road.layer !== deck.layer) return false
      let within = 0
      for (const q of samples) {
        const near = beside(road.points, q)
        if (near.alongside && near.distance <= (road.fit ?? road.edges)[near.left ? 0 : 1]) within++
        else if (near.alongside || near.distance > RUN_PAST) return false
      }
      return within >= samples.length * IN_ROAD
    })
    if (host) host.ways.push(...deck.ways)
    else kept.push(deck)
  }
  return [...roads, ...kept]
}

/** Metres a folded track may run on past the road's end, the share of it that must lie in the road, and metres between its tested points. */
export const RUN_PAST = 15
const IN_ROAD = 0.8
const TRACK_SAMPLE = 3

/** Samples each side of one a tab is measured against, the most a tab stands proud of them in metres, the longest it runs, and samples at each end left alone (an end may flare). */
const TAB = { window: 5, proud: 3, run: 4, ends: 1 }

/** A side with short tabs standing well proud of the width around it, where it strays into a landing or a notch in the outline, put back to that width. */
export function detab(values: number[]): number[] {
  const n = values.length
  const local = values.map((_, i) => {
    const around = values.slice(Math.max(0, i - TAB.window), i + TAB.window + 1).sort((a, b) => a - b)
    return around[around.length >> 1]
  })
  const out = values.slice()
  for (let i = 0; i < n; ) {
    if (i < TAB.ends || i >= n - TAB.ends || values[i] <= local[i] + TAB.proud) { i++; continue }
    let j = i
    while (j < n - TAB.ends && values[j] > local[j] + TAB.proud) j++
    if (j - i <= TAB.run) for (let k = i; k < j; k++) out[k] = local[k]
    i = j
  }
  return out
}

/** A resampled deck widened to take in its sidewalks, one sample beyond each end of where they run beside it. */
export function widen<C extends Pick<Chain, 'points' | 'edges' | 'sides' | 'paths'>>(chain: C, step: number): C {
  if (!chain.paths?.length) return chain
  const d = along(chain.points)
  const sides = ([0, 1] as const).map(side => chain.sides?.[side].slice() ?? chain.points.map(() => chain.edges[side])) as [number[], number[]]
  for (const { side, out, from, to } of chain.paths)
    d.forEach((s, i) => {
      if (s >= from - step && s <= to + step) sides[side][i] = Math.max(sides[side][i], out)
    })
  const kept = sides.map(detab) as [number[], number[]]
  return { ...chain, sides: kept, edges: [Math.max(...kept[0]), Math.max(...kept[1])] }
}

/** Least cosine between a roadway and a walkway running alongside it, about 35 degrees. */
const ALONGSIDE = 0.82
/** Most a cut for a walkway eases off a sample, in metres, so the edge bends rather than steps. */
const TAPER = 0.6

/** Roadway sides drawn in clear of walkways alongside on their own layer or above, as a promenade between roadways: never inside `lanes`. */
export function clearOfWalkways<C extends Pick<Chain, 'points' | 'edges' | 'sides' | 'kind' | 'layer'>>(decks: Array<C & { lanes?: [number, number] }>): C[] {
  const walkways = decks.filter(d => d.kind === 'path').map(d => ({ d, box: box(d.points), half: Math.max(...d.edges) }))
  return decks.map(deck => {
    if (deck.kind !== 'road' || !walkways.length) return deck
    const reach = Math.max(...deck.edges)
    const near = walkways.filter(w => w.d.layer >= deck.layer && meet(grow(w.box, reach + w.half), box(deck.points))).map(w => ({ ...w, bounds: grow(w.box, reach + w.half) }))
    if (!near.length) return deck
    const n = deck.points.length
    const sides = ([0, 1] as const).map(side => deck.sides?.[side].slice() ?? deck.points.map(() => deck.edges[side])) as [number[], number[]]
    const lanes = deck.lanes ?? deck.edges
    const cuts: [number[], number[]] = [new Array(n).fill(0), new Array(n).fill(0)]
    for (let i = 0; i < n; i++) {
      const p = deck.points[i]
      const [a, b] = [deck.points[Math.max(0, i - 1)], deck.points[Math.min(n - 1, i + 1)]]
      const t = unit([b[0] - a[0], b[1] - a[1]])
      for (const w of near) {
        if (!covers(w.bounds, p)) continue
        const at = beside(w.d.points, p, nearSegments(w.d.points, p, reach + w.half))
        if (!at.alongside) continue
        const [q0, q1] = [w.d.points[at.segment - 1], w.d.points[at.segment]]
        const u = unit([q1[0] - q0[0], q1[1] - q0[1]])
        if (Math.abs(t[0] * u[0] + t[1] * u[1]) < ALONGSIDE) continue
        const q: Point = [q0[0] + (q1[0] - q0[0]) * at.t, q0[1] + (q1[1] - q0[1]) * at.t]
        const side = (q[0] - p[0]) * -t[1] + (q[1] - p[1]) * t[0] > 0 ? 0 : 1
        const room = Math.max(lanes[side], at.distance - w.half)
        cuts[side][i] = Math.max(cuts[side][i], sides[side][i] - room)
      }
    }
    if (cuts.every(c => c.every(v => v <= 0))) return deck
    // The cut eases off along the deck; the side beyond it keeps its own shape.
    for (const cut of cuts)
      for (const order of [[...cut.keys()], [...cut.keys()].reverse()])
        for (let k = 1; k < order.length; k++) cut[order[k]] = Math.max(cut[order[k]], cut[order[k - 1]] - TAPER)
    const cut = sides.map((side, s) => side.map((v, i) => Math.max(Math.min(v, lanes[s]), v - cuts[s][i]))) as [number[], number[]]
    return { ...deck, sides: cut, edges: [Math.max(...cut[0]), Math.max(...cut[1])] as [number, number] }
  })
}

const unit = ([x, y]: Point): Point => {
  const l = Math.hypot(x, y) || 1
  return [x / l, y / l]
}

/** Metres from a deck's centreline to one side (0 left, 1 right) at a point, or between two by `t`. */
export function sideAt(chain: Pick<Chain, 'edges' | 'sides'>, side: 0 | 1, i: number, t = 0): number {
  const s = chain.sides?.[side]
  if (!s) return chain.edges[side]
  return t ? s[i] + (s[Math.min(i + 1, s.length - 1)] - s[i]) * t : s[i]
}

/** Whether a point lies inside a ring. */
export function inside([x, y]: Point, ring: Point[]): boolean {
  let hit = false
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
    const [xi, yi] = ring[i]
    const [xj, yj] = ring[j]
    if (yi > y !== yj > y && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) hit = !hit
  }
  return hit
}

/** Each vertex's points on a deck's left and right edges. */
export function edgePoints(chain: Pick<Chain, 'points' | 'edges' | 'sides'>): [Point[], Point[]] {
  const pts = chain.points
  const n = pts.length
  const scale = 1 / metresPerUnit(pts[Math.floor(n / 2)][1])
  const left: Point[] = []
  const right: Point[] = []
  pts.forEach((p, i) => {
    const [a, b] = [pts[Math.max(0, i - 1)], pts[Math.min(n - 1, i + 1)]]
    const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
    const [nx, ny] = [(-(b[1] - a[1]) / len) * scale, ((b[0] - a[0]) / len) * scale]
    const [l, r] = [sideAt(chain, 0, i), sideAt(chain, 1, i)]
    left.push([p[0] + nx * l, p[1] + ny * l])
    right.push([p[0] - nx * r, p[1] - ny * r])
  })
  return [left, right]
}

/**
 * The ground a deck must clear: under its centreline, or higher under either
 * edge, but rising toward an edge no faster than the deck may climb from its
 * nearer end, so the banks beside an abutment are not climbed over.
 */
export function besideGround(centre: number[], left: number[], right: number[], d: number[]): number[] {
  const total = d[d.length - 1] ?? 0
  return centre.map((g, i) => {
    const edges = [left[i], right[i]].filter(h => !Number.isNaN(h))
    const base = Number.isNaN(g) ? (edges.length ? Math.min(...edges) : NaN) : g
    if (Number.isNaN(base) || !edges.length) return base
    return Math.max(base, Math.min(Math.max(...edges), base + MAX_GRADE * Math.min(d[i], total - d[i])))
  })
}

/**
 * Where a grounded end's road is read beyond it (metres out, every `step`), the
 * stretch fitted for its level, how far below that level the end's own ground
 * must lie to be a hole, the most a deck runs on to cross one, the grade,
 * steeper than a street's, past which ground climbing from the end is a bank,
 * and how far past a bank's top the ground must climb no steeper.
 */
export const LANDING = { step: 2, reach: 40, from: 16, to: 36, hole: 0.6, run: 25, bank: 0.2, top: 8 }

/** How far out, and how high, a grounded end's road runs on to; `bank` where the end lies on the bank of a cut rather than in a hollow, `far` where the terrain has lost the whole approach. */
export type Landing = { height: number; run: number; bank: boolean; far?: boolean }

/**
 * The road a grounded end lands on, read from the ground `beyond` it (one
 * sample every LANDING.step metres out). Lidar terrain has its bridges taken
 * out, and often the abutments with them: the end of the way then lies in a
 * hollow, or partway up the bank of the cut it crosses, while the road a
 * little farther out runs on at deck level. Null where the end's own ground
 * is the road's; else the road's height and how far out it is reached, where
 * the deck runs on to.
 */
export function landing(beyond: number[], end: number): Landing | null {
  const near = beyond.slice(0, LANDING.reach / LANDING.step)
  return levelled(near, end) ?? bankTop(near, end) ?? walled(beyond, end)
}

/**
 * An approach between walls is often lost from bare-earth terrain together with
 * its bridge. Its far edge is a step up along the road: `steep` is a rise per
 * metre no road climbs, `rise` the least metres it comes to. Past it the road
 * must run on for `over` metres (at least `least` of them read) no steeper than
 * `level` and within `rough` metres of a line, which is carried back to the
 * deck's end at up to `grade`: it must reach it `lift` to `most` metres over the
 * terrain there. A smaller step is most often a kerb or another road's wall.
 */
export const WALL = { far: 100, steep: 0.25, rise: 1.5, lift: 2.7, most: 10, level: 0.08, over: 20, least: 10, rough: 0.4, grade: 0.05 }

/** Far edge of a hole wider than a hollow: a step up in the ground along the road, which no road climbs, onto road that runs on level. */
function walled(beyond: number[], end: number): Landing | null {
  const z = [end, ...beyond]
  const steep = WALL.steep * LANDING.step
  for (let a = 0; a + 1 < z.length; a++) {
    const by = z[a + 1] - z[a]
    if (Number.isNaN(by)) return null
    if (Math.abs(by) <= steep) continue
    let b = a + 1
    while (b + 1 < z.length && (z[b + 1] - z[b]) * Math.sign(by) > steep) b++
    const rise = z[b] - z[a]
    // Ground stepping down from the end: the end stands on the road, and what lies beyond is another bridge's hole.
    if (rise < -WALL.rise) return null
    if (rise < WALL.rise) { a = b - 1; continue }
    // The terrain rounds the top of the step off.
    const from = b + 1
    const past = z.slice(from, from + WALL.over / LANDING.step + 1).filter(v => !Number.isNaN(v))
    if (past.length <= WALL.least / LANDING.step) return null
    const m = (past.length - 1) / 2
    const mean = past.reduce((p, v) => p + v, 0) / past.length
    const grade = past.reduce((p, v, i) => p + (i - m) * (v - mean), 0) / past.reduce((p, _, i) => p + (i - m) ** 2, 0) / LANDING.step
    if (Math.abs(grade) > WALL.level || past.some((v, i) => Math.abs(v - mean - grade * (i - m) * LANDING.step) > WALL.rough)) return null
    const run = from * LANDING.step
    const top = mean - grade * m * LANDING.step
    const height = top - Math.max(-WALL.grade, Math.min(WALL.grade, grade)) * run
    return height - end < WALL.lift || height - end > WALL.most ? null : { height, run, bank: false, far: true }
  }
  return null
}

/**
 * Terrain that loses a bridge can lose the ground at its end too, down to the
 * river's surface or a shelf of its bank: `lift` to `most` metres under the
 * road. The road is where the ground beyond first runs on for `over` metres no
 * steeper than `level` and within `rough` metres of a line, having climbed there
 * mostly (`share` of the way) by a bank as steep as LANDING.bank, which no
 * street is. The end stands `low` metres over the lowest ground under the deck
 * at most: higher, the terrain has its bank.
 */
export const LOST = { lift: 2.7, most: 12, over: 16, level: 0.08, rough: 0.4, share: 0.6, low: 3 }

/** The road beyond an end whose ground the terrain has lost, past the bank it lies under and LOST.lift over a `shelf` found on the way; null where the ground climbs to none. */
export function lostEnd(beyond: number[], end: number, shelf = end): Landing | null {
  const z = [end, ...beyond]
  const span = LOST.over / LANDING.step
  let steep = 0
  for (let a = 1; a + span < z.length; a++) {
    const by = z[a] - z[a - 1]
    if (Number.isNaN(by)) return null
    if (by > LANDING.bank * LANDING.step) steep += by
    const rise = z[a] - end
    if (rise > LOST.most) return null
    if (z[a] - shelf < LOST.lift || steep < LOST.share * rise) continue
    const past = z.slice(a, a + span + 1)
    const grade = (past[span] - past[0]) / LOST.over
    if (!(Math.abs(grade) <= LOST.level) || past.some((v, i) => !(Math.abs(v - past[0] - grade * i * LANDING.step) <= LOST.rough))) continue
    // Carried back to the end no higher than it stands: it often falls away from the bridge as an approach does.
    return { height: z[a] - Math.min(WALL.grade, Math.max(0, grade)) * a * LANDING.step, run: a * LANDING.step, bank: false, far: true }
  }
  return null
}

/** Index of the last sample of the bank climbing from the end, each steeper than LANDING.bank; -1 where the ground does not climb so. */
function climbed(beyond: number[], end: number): number {
  let top = -1
  while (top + 1 < beyond.length && beyond[top + 1] - (top < 0 ? end : beyond[top]) > LANDING.bank * LANDING.step) top++
  return top
}

/** The road beyond fitted level between LANDING.from and LANDING.to, run on to where it is first reached. */
function levelled(beyond: number[], end: number): Landing | null {
  const fit = beyond.flatMap((z, j) => {
    const s = (j + 1) * LANDING.step
    return s >= LANDING.from && s <= LANDING.to && !Number.isNaN(z) ? [[s, z]] : []
  })
  if (fit.length < 3) return null
  const [ms, mz] = [fit.reduce((a, [s]) => a + s, 0) / fit.length, fit.reduce((a, [, z]) => a + z, 0) / fit.length]
  const grade = fit.reduce((a, [s, z]) => a + (s - ms) * (z - mz), 0) / (fit.reduce((a, [s]) => a + (s - ms) ** 2, 0) || 1)
  // A road climbing steeper than a deck may is a hill, not a hollow.
  if (Math.abs(grade) > MAX_GRADE) return null
  const level = (s: number) => mz + grade * (s - ms)
  if (fit.some(([s, z]) => Math.abs(z - level(s)) > LANDING.hole)) return null
  if (level(0) - end < LANDING.hole) return null
  const out = beyond.findIndex((z, j) => z >= level((j + 1) * LANDING.step) - 0.5)
  const run = out < 0 ? Infinity : (out + 1) * LANDING.step
  // A hollow dips below the road it lies in, between the end and the road coming back up.
  const dipped = beyond.slice(0, Math.max(0, out)).some((z, j) => z < level((j + 1) * LANDING.step) - LANDING.hole)
  return run > LANDING.run || !(dipped || out === 0) ? null : { height: level(run), run, bank: climbed(beyond, end) >= out }
}

/**
 * Where ground climbing from the end steeper than a street stops climbing: the
 * top of the bank, where a road beyond that is not level resumes. Ground still
 * climbing so just past it is a hillside, as over a tunnel's portal.
 */
function bankTop(beyond: number[], end: number): Landing | null {
  const top = climbed(beyond, end)
  const run = (top + 1) * LANDING.step
  if (top < 0 || run > LANDING.run || beyond[top] - end < LANDING.hole) return null
  const past = beyond.slice(top + 1, top + 1 + LANDING.top / LANDING.step)
  return past.some((z, j) => z - beyond[top] > LANDING.bank * (j + 1) * LANDING.step) ? null : { height: beyond[top], run, bank: true }
}

/** What a deck must stand clear of at a distance along it: an absolute height for its surface. */
/** A height a deck must reach at a distance along it; `exact` holds it there once settled, as a suspended span's camber. */
export type Need = { at: number; height: number; exact?: boolean; span?: boolean }

/**
 * Ground with lone spikes taken out: at each sample, the median of those
 * within GROUND_SPAN of it, the span shrinking toward the ends so a slope
 * reads true and each end keeps its own.
 */
export function steady(ground: number[], d: number[]): number[] {
  const total = d[d.length - 1] ?? 0
  return ground.map((_, i) => {
    const half = Math.min(GROUND_SPAN, d[i], total - d[i])
    const near: number[] = []
    for (let k = i; k >= 0 && d[i] - d[k] <= half; k--) near.push(ground[k])
    for (let k = i + 1; k < ground.length && d[k] - d[i] <= half; k++) near.push(ground[k])
    near.sort((a, b) => a - b)
    return near[near.length >> 1]
  })
}

/**
 * The lowest concave profile on or over `lower`, through its first and last
 * values: a line drawn taut across the tops of what a deck must clear. It
 * has crests and no sags, as a bridge's grade line does.
 */
export function arch(d: number[], lower: number[]): number[] {
  const hull: number[] = []
  for (let i = 0; i < lower.length; i++) {
    while (hull.length >= 2) {
      const [a, b] = [hull[hull.length - 2], hull[hull.length - 1]]
      if ((d[b] - d[a]) * (lower[i] - lower[a]) - (lower[b] - lower[a]) * (d[i] - d[a]) < 0) break
      hull.pop()
    }
    hull.push(i)
  }
  let k = 0
  return d.map(s => {
    while (k < hull.length - 2 && d[hull[k + 1]] < s) k++
    const [a, b] = [hull[k], hull[Math.min(k + 1, hull.length - 1)]]
    return a === b ? lower[a] : lower[a] + ((lower[b] - lower[a]) * (s - d[a])) / (d[b] - d[a] || 1)
  })
}

/**
 * A deck's grade line over `lower`: its arch, held to MAX_GRADE from each end
 * given a height in `anchors` (the ones on the ground or resting on a deck),
 * but never below the straight line between its ends, which it takes where
 * they lie farther apart in height than MAX_GRADE allows.
 */
export function align(d: number[], lower: number[], anchors: [number | null, number | null], el = false, over?: { ground: number[]; rail: boolean; layer: number }): number[] {
  const n = lower.length
  const total = d[n - 1] || 1
  const steep = Math.abs(lower[n - 1] - lower[0]) > MAX_GRADE * total
  const low = over ? [lower[0] - over.ground[0], lower[n - 1] - over.ground[n - 1]].every(v => v < 1) : false
  if (el && over && !(low && total < EL_LEAST)) lower = lower.map((v, i) => Math.max(v, Math.min(over.ground[i] + EL_RISE, lower[0] + DRAPE.climb * d[i], lower[n - 1] + DRAPE.climb * (total - d[i]))))
  const taut = arch(d, lower)
  return (el ? sagged(d, lower, taut) : over ? draped(d, lower, taut, over) : taut).map((z, i) => {
    if (anchors[0] !== null) z = Math.min(z, anchors[0] + MAX_GRADE * d[i])
    if (anchors[1] !== null) z = Math.min(z, anchors[1] + MAX_GRADE * (total - d[i]))
    return steep ? Math.max(z, lower[0] + ((lower[n - 1] - lower[0]) * d[i]) / total) : z
  })
}

/**
 * A viaduct follows the ground it crosses rather than running straight between
 * its ends. It stands `rise` metres up, `layer` more for each layer over the
 * first, reached from its ends at `climb`; it comes down at most `grade` steep
 * and bends upward by at most `sag` (slope per metre), a railway less of both.
 * Heights are close to the medians lidar shows in thirteen cities. It rises
 * and falls once, and once more for every `per` metres, as decks do in lidar:
 * a change of `swell` metres or more counts. One with more than the share `wet`
 * of it over open water runs straight between its needs, for the ground under it
 * is the river's bed or its surface; but a road from `trestle` metres on comes down
 * past its high span and goes on low over the water. A shorter one mostly climbs all the way to its high span, or lies level
 * high up: of the decks of 1,500 to 5,000 m read beside lidar two in three were farther off when brought down. A railway climbs too gently for it.
 * Only where the straight line would stand over `much` metres too high: nearer
 * than that, either may be right.
 */
export const DRAPE = { rise: 9, layer: 3, climb: 0.05, grade: 0.04, sag: 0.0003, railGrade: 0.025, railSag: 0.0002, swell: 0.7, per: 800, railPer: 1500, much: 6, wet: 0.02, trestle: 5000 }

/** How often a line turns from climbing to falling or back, by at least `least` metres. */
export function turns(z: number[], least: number): number {
  let [count, going, low, high] = [0, 0, z[0], z[0]]
  for (const v of z) {
    low = Math.min(low, v)
    high = Math.max(high, v)
    const now = going >= 0 && high - v >= least ? -1 : going <= 0 && v - low >= least ? 1 : 0
    if (!now) continue
    if (going) count++
    going = now
    low = high = v
  }
  return count
}

/** The lowest line over a deck's needs that bends upward no more than a road does, and turns no more often, never above the taut one. */
function draped(d: number[], lower: number[], taut: number[], { ground, rail, layer }: { ground: number[]; rail: boolean; layer: number }): number[] {
  const n = d.length
  const total = d[n - 1]
  const [grade, sag, per] = rail ? [DRAPE.railGrade, DRAPE.railSag, DRAPE.railPer] : [DRAPE.grade, DRAPE.sag, DRAPE.per]
  const least = lower.map((v, i) => Math.max(v, Math.min(ground[i] + DRAPE.rise + DRAPE.layer * (layer - 1), lower[0] + DRAPE.climb * d[i], lower[n - 1] + DRAPE.climb * (total - d[i]))))
  least[0] = lower[0]
  least[n - 1] = lower[n - 1]
  for (let i = 1; i < n; i++) least[i] = Math.max(least[i], least[i - 1] - grade * (d[i] - d[i - 1]))
  for (let i = n - 2; i >= 0; i--) least[i] = Math.max(least[i], least[i + 1] - grade * (d[i + 1] - d[i]))
  // Bent ever less until it turns no more often than a deck of its length does.
  for (let by = sag; by > sag / 10; by /= 1.5) {
    const bent = d.map(s => (by * s * s) / 2)
    const z = arch(d, least.map((v, i) => v - bent[i])).map((v, i) => Math.min(taut[i], v + bent[i]))
    if (turns(z, DRAPE.swell) <= Math.max(turns(taut, DRAPE.swell), 1 + Math.floor(total / per)))
      return z.some((v, i) => taut[i] - v > DRAPE.much) ? z : taut
  }
  return taut
}

/** Metres an elevated line's grade line is drawn taut across: a few blocks, so it runs level from street to street and comes down between. */
const EL_REACH = 300

/** Least metres an elevated line stands over the ground away from its ends, which it reaches at DRAPE.climb; from how many metres of length on where it starts and ends on the ground: a shorter one is a bridge over a path or a dip, not an elevated line. */
const EL_RISE = 6
const EL_LEAST = 250

/** Rapid transit carried over the streets, by its `road`, whose grade line follows them rather than running taut between its ends. */
export const EL = /^(subway|light_rail)\//

/**
 * An arch over `lower` drawn taut across EL_REACH about each sample, no higher
 * than `z`, and no lower than MAX_GRADE down from either end: a line coming off
 * a high bridge runs down to the streets, it does not drop to them.
 */
function sagged(d: number[], lower: number[], z: number[]): number[] {
  let [from, to] = [0, 0]
  const end = d.length - 1
  return z.map((v, i) => {
    const least = Math.max(lower[0] - MAX_GRADE * d[i], lower[end] - MAX_GRADE * (d[end] - d[i]))
    while (d[i] - d[from] > EL_REACH / 2) from++
    while (to < d.length - 1 && d[to + 1] - d[i] <= EL_REACH / 2) to++
    return Math.min(v, Math.max(least, arch(d.slice(from, to + 1), lower.slice(from, to + 1))[i - from]))
  })
}

/** Metres from an end within which a pin is that end's own height. */
export const END_PIN = 2
/** Metres apart within which two pins are one, at their mean: the nodes of twin ways drawn over each other, or a node doubled. */
const PIN_GAP = 2

/** Pins as the ends' heights, where they lie at an end, and those between in order, near ones taken as one. */
export function pinControls(pins: Pin[], total: number): { inner: Pin[]; ends: [number | null, number | null] } {
  const ends: [number | null, number | null] = [null, null]
  const near: [number, number] = [Infinity, Infinity]
  const inner: Array<Pin & { count: number }> = []
  for (const p of [...pins].sort((a, b) => a.at - b.at)) {
    const off: [number, number] = [p.at, total - p.at]
    const end = off[0] <= END_PIN ? 0 : off[1] <= END_PIN ? 1 : null
    if (end !== null) {
      if (off[end] < near[end]) [ends[end], near[end]] = [p.height, off[end]]
      continue
    }
    const last = inner[inner.length - 1]
    if (last && p.at - last.at / last.count < PIN_GAP) {
      last.at += p.at
      last.height += p.height
      last.count++
    } else inner.push({ ...p, count: 1 })
  }
  return { inner: inner.map(p => ({ at: p.at / p.count, height: p.height / p.count })), ends }
}

/** A parabola or line, z = a·u² + b·u + c with u = s − x, through three points or two. */
type Curve = { x: number; a: number; b: number; c: number }

const at = (q: Curve, s: number) => {
  const u = s - q.x
  return (q.a * u + q.b) * u + q.c
}

function through(p: Pin, q: Pin, r?: Pin): Curve {
  if (!r) return { x: p.at, a: 0, b: (q.height - p.height) / (q.at - p.at), c: p.height }
  const [s1, s2] = [(q.height - p.height) / (q.at - p.at), (r.height - q.height) / (r.at - q.at)]
  const a = (s2 - s1) / (r.at - p.at)
  return { x: q.at, a, b: s1 + a * (q.at - p.at), c: q.height }
}

/**
 * Where the line from a point to a curve meets it as its tangent, between the
 * point and `to`; null where it does not, as for a line.
 */
function touching(q: Curve, from: Pin, to: number): number | null {
  if (Math.abs(q.a) < 1e-12) return null
  const u0 = from.at - q.x
  const square = (at(q, from.at) - from.height) / q.a
  if (square < 0) return null
  for (const u of [u0 + Math.sqrt(square), u0 - Math.sqrt(square)]) {
    const s = u + q.x
    if ((s - from.at) * (to - s) >= 0 && Math.abs(s - from.at) > 1e-9) return s
  }
  return null
}

/** A straight grade from a point to where it meets a curve as its tangent, then the curve: the tangent a road leaves a vertical curve on. */
function tangentTo(q: Curve, from: Pin, to: number): ((s: number) => number) | null {
  const t = touching(q, from, to)
  if (t === null) return null
  const zt = at(q, t)
  return s => ((s - from.at) * (t - s) >= 0 ? from.height + ((zt - from.height) * (s - from.at)) / (t - from.at) : at(q, s))
}

/**
 * The profile a road runs on through its pins, in order and between its ends,
 * and through those of its ends that are held (`ends`): a road's own profile,
 * straight grades eased into parabolic vertical curves. Between two pins it is
 * the parabola through them and the pin beyond, blended with the one through
 * the pin before (an Overhauser curve, which three pins in a line make a
 * straight grade and three on one parabola that parabola). From a held end,
 * or from a last pin a curve does not run through, it is the straight grade
 * that meets the curve through the nearest pins as its tangent, or else the
 * straight grade to the nearest pin. A pin's own height is never moved. An end
 * that is not held carries on at the grade it leaves the last pin at, no
 * steeper than MAX_GRADE.
 */
export function pinned(d: number[], pins: Pin[], ends: [number | null, number | null]): number[] {
  const k = pins.length
  const total = d[d.length - 1]
  const curve = (j: number) => (j >= 1 && j <= k - 2 ? through(pins[j - 1], pins[j], pins[j + 1]) : null)
  const between = pins.slice(0, -1).map((p, j) => {
    const [L, R] = [curve(j), curve(j + 1)]
    const q = pins[j + 1]
    if (L && R) return (s: number) => {
      const t = (s - p.at) / (q.at - p.at)
      return (1 - t) * at(L, s) + t * at(R, s)
    }
    // At the last pin of a run, a curve that does not reach it may: then the pin lies on the grade leaving that curve.
    const beyond = L ? curve(j - 1) && tangentTo(curve(j - 1)!, q, p.at) : R ? curve(j + 2) && tangentTo(curve(j + 2)!, p, q.at) : null
    if (beyond) return beyond
    const one = L ?? R ?? through(p, q)
    return (s: number) => at(one, s)
  })
  const nearest = (end: 0 | 1) => (end ? pins[k - 1] : pins[0])
  const outer = ([0, 1] as const).map(end => {
    const p = nearest(end)
    const from: Pin | null = ends[end] === null ? null : { at: end ? total : 0, height: ends[end]! }
    if (!from) {
      // Carried on at the grade it leaves the pin at.
      const inside = k > 1 ? (end ? between[k - 2] : between[0]) : null
      const h = 1
      const grade = inside ? (end ? p.height - inside(p.at - h) : inside(p.at + h) - p.height) / h : 0
      const g = Math.max(-MAX_GRADE, Math.min(MAX_GRADE, grade))
      return (s: number) => p.height + g * (s - p.at)
    }
    const q = k >= 3 ? (end ? through(pins[k - 3], pins[k - 2], pins[k - 1]) : through(pins[0], pins[1], pins[2])) : null
    const tangent = q && tangentTo(q, from, p.at)
    if (tangent) return tangent
    const line = through(from, p)
    return (s: number) => at(line, s)
  })
  let j = 0
  return d.map(s => {
    if (s <= pins[0].at) return s === pins[0].at ? pins[0].height : outer[0](s)
    if (s >= pins[k - 1].at) return s === pins[k - 1].at ? pins[k - 1].height : outer[1](s)
    while (j < k - 2 && s > pins[j + 1].at) j++
    return between[j](s)
  })
}

/**
 * Lifts that keep a profile clear of `short` (how far below what it must clear
 * it runs at each sample): over each stretch between `marks`, the least
 * concave lift that is nothing at both its marks, so a pin stays where it is
 * and the profile between rises on straight grades from it to what it clears.
 */
function lifts(d: number[], short: number[], marks: number[]): number[] {
  const out = d.map(() => 0)
  let i = 0
  for (let m = 1; m < marks.length; m++) {
    const [a, b] = [marks[m - 1], marks[m]]
    while (i < d.length && d[i] <= a) i++
    const from = i
    while (i < d.length && d[i] < b) i++
    if (i === from || !short.slice(from, i).some(v => v > 0)) continue
    const hull = arch([a, ...d.slice(from, i), b], [0, ...short.slice(from, i), 0])
    for (let k = from; k < i; k++) out[k] = Math.max(0, hull[k - from + 1])
  }
  return out
}

/**
 * Deck height at every vertex. Each grounded end sits on the ground and an end
 * resting on another deck takes the height given; an end that is neither stays
 * a layer's clearance up, but for one on a `lid`, whose terrain is the deck; a
 * track that is `single` one clearance whatever its layer. Between, the deck
 * arches over the ground and what it
 * crosses (each held level for CURVE metres), and is held to MAX_GRADE from
 * each anchored end. A deck with `pins` (its nodes tagged `ele`, already
 * trusted) runs through them instead (see `pinned`), lifted where it would not
 * clear something only between the pins and ends either side of it, less what
 * those pins show it overstated; a pin at an end is that end's height.
 */
export function solve(
  chain: Pick<Chain, 'points' | 'layer'> & { grounded: [boolean, boolean]; lid?: [boolean, boolean]; single?: boolean; el?: boolean; kind?: Kind },
  ground: number[],
  needs: Need[],
  resting: [number | null, number | null] = [null, null],
  pins: Pin[] = [],
): number[] {
  const d = along(chain.points)
  const n = ground.length
  const total = d[n - 1]
  const { inner, ends } = pinControls(pins, total)
  const end = (i: 0 | 1, g: number) => {
    const rest = resting[i]
    return ends[i] ?? (rest !== null ? Math.max(rest, g) : chain.grounded[i] || chain.lid?.[i] ? g : g + LAYER_CLEARANCE * (chain.single ? 1 : Math.max(1, chain.layer)))
  }
  const anchored = ([0, 1] as const).map(i => ends[i] !== null || chain.grounded[i] || resting[i] !== null)
  const [za, zb] = [end(0, ground[0]), end(1, ground[n - 1])]
  const lower = steady(ground, d).map(g => g - TERRAIN_SLACK)
  // What holds the deck's height: its anchored ends and its pins.
  const held: Pin[] = [...(anchored[0] ? [{ at: 0, height: za }] : []), ...inner, ...(anchored[1] ? [{ at: total, height: zb }] : [])]
  // A need out of reach of what holds the deck within MAX_GRADE is cut to what it can reach: left whole, it would lift the deck far from it.
  const reach = (at: number) => held.reduce((m, h) => Math.min(m, h.height + MAX_GRADE * Math.abs(at - h.at)), Infinity)
  for (const need of needs)
    for (let i = 0; i < n; i++) if (Math.abs(d[i] - need.at) <= CURVE / 2) lower[i] = Math.max(lower[i], Math.min(need.height, reach(d[i])))
  lower[0] = za
  lower[n - 1] = zb
  const heldEnds: [number | null, number | null] = [anchored[0] ? za : null, anchored[1] ? zb : null]
  if (!inner.length) {
    // A recorded height already says how the deck runs, and over open water there is no ground to follow; a long viaduct that crosses a canal on its way still has its ground.
    const wet = new Set(needs.filter(n => n.span).map(n => n.at)).size / n
    const drape = needs.some(n => n.exact) || (wet > DRAPE.wet && (total < DRAPE.trestle || chain.kind === 'rail')) ? undefined : { ground: steady(ground, d), rail: chain.kind === 'rail', layer: chain.layer }
    return align(d, lower, heldEnds, chain.el, drape)
  }
  const base = pinned(d, inner, heldEnds)
  const marks = [0, ...inner.map(p => p.at), total]
  // A pin below what the deck is said to clear at it shows that clearance overstated: between pins it is eased by what the pins either side show.
  const over = [0, ...inner.map(p => Math.max(0, ...needs.filter(n => Math.abs(n.at - p.at) <= CURVE / 2).map(n => n.height - p.height))), 0]
  const eased = d.map(s => {
    let m = 1
    while (m < marks.length - 1 && marks[m] < s) m++
    const t = marks[m] > marks[m - 1] ? (s - marks[m - 1]) / (marks[m] - marks[m - 1]) : 0
    return over[m - 1] + (over[m] - over[m - 1]) * Math.min(1, Math.max(0, t))
  })
  const up = lifts(d, lower.map((v, i) => v - base[i] - eased[i]), marks)
  return base.map((v, i) => v + up[i])
}

/** Metres over which a deck eases back from a held camber to its own grade line. */
const CAMBER_BLEND = 150

/**
 * A deck held to its exact needs, sample by sample, as a suspended span hangs
 * on its cables whatever the approaches do; the difference at each end of the
 * held stretch fades out over CAMBER_BLEND beyond it.
 */
export function cambered(z: number[], d: number[], needs: Need[]): number[] {
  const at = new Map<number, number>()
  for (const need of needs) {
    if (!need.exact) continue
    const i = d.findIndex(v => Math.abs(v - need.at) < 0.5)
    if (i < 0) continue
    // No lower than anything else it must clear there.
    const clear = needs.filter(n => !n.exact && Math.abs(n.at - d[i]) <= CURVE / 2).map(n => n.height)
    at.set(i, Math.max(at.get(i) ?? -Infinity, need.height, ...clear))
  }
  if (!at.size) return z
  const held = [...at.keys()].sort((a, b) => a - b)
  const [first, last] = [held[0], held[held.length - 1]]
  const [before, after] = [at.get(first)! - z[first], at.get(last)! - z[last]]
  // Faded out by each end, so the deck still meets what it rests on there.
  const fade = (m: number, run: number) => {
    const u = Math.max(0, 1 - m / Math.max(run, 1e-9))
    return u * u * (3 - 2 * u)
  }
  // Long enough that a span held below its approaches never climbs back up to them where they fall away from it: smoothstep climbs 1.5 × its height over its run at most, and the side span keeps falling.
  const run = (from: number, by: number, away: 1 | -1) => {
    const room = away > 0 ? d[d.length - 1] - d[from] : d[from]
    const k = d.findIndex(v => away * (v - d[from]) >= Math.min(CAMBER_BLEND, room))
    const fall = (z[from] - z[k < 0 ? (away > 0 ? d.length - 1 : 0) : k]) / Math.max(Math.min(CAMBER_BLEND, room), 1e-9)
    return Math.min(room, by < 0 && fall > 0 ? Math.max(CAMBER_BLEND, (2 * -by) / fall) : CAMBER_BLEND)
  }
  const [runBefore, runAfter] = [run(first, before, -1), run(last, after, 1)]
  return z.map((v, i) => {
    if (at.has(i)) return at.get(i)!
    if (i < first) return v + before * fade(d[first] - d[i], runBefore)
    if (i > last) return v + after * fade(d[i] - d[last], runAfter)
    return v
  })
}

/** Where one line crosses another, as distances along the first; touching at the first's ends does not count. */
export function crossings(line: Point[], other: Point[], margin = 2, d = along(line)): number[] {
  const total = d[d.length - 1]
  const out: number[] = []
  for (let i = 1; i < line.length; i++) {
    const [p, r] = [line[i - 1], [line[i][0] - line[i - 1][0], line[i][1] - line[i - 1][1]]]
    for (let j = 1; j < other.length; j++) {
      const [q, s] = [other[j - 1], [other[j][0] - other[j - 1][0], other[j][1] - other[j - 1][1]]]
      const den = r[0] * s[1] - r[1] * s[0]
      if (!den) continue
      const t = ((q[0] - p[0]) * s[1] - (q[1] - p[1]) * s[0]) / den
      const u = ((q[0] - p[0]) * r[1] - (q[1] - p[1]) * r[0]) / den
      if (t < 0 || t > 1 || u < 0 || u > 1) continue
      const at = d[i - 1] + (d[i] - d[i - 1]) * t
      if (at > margin && at < total - margin) out.push(at)
    }
  }
  return out
}

/**
 * A profile eased into vertical curves `span` metres long, never below the
 * ground. Each height is averaged over a window that shrinks toward the ends,
 * so the ends stay put and a straight grade stays straight.
 */
export function smooth(z: number[], d: number[], ground: number[], span = VERTICAL_CURVE): number[] {
  const n = z.length
  const total = d[n - 1] ?? 0
  let lo = 0
  return z.map((_, i) => {
    const half = Math.min(span / 2, d[i] - d[0], total - d[i])
    if (half <= 0) return z[i]
    while (d[i] - d[lo] >= half) lo++
    let sum = 0
    let weight = 0
    for (let k = lo; k < n && d[k] - d[i] < half; k++) {
      const w = half - Math.abs(d[k] - d[i])
      sum += z[k] * w
      weight += w
    }
    return Math.max(sum / weight, ground[i])
  })
}

/** Relative weight of a height a fairing holds, as an end or a bound it has reached. */
export const PINNED = 1e6

export type Fairing = {
  /** Least height at each sample, and most. */
  floor?: number[]
  ceiling?: number[]
  /** Weight of each sample's own height against the curve: 1 by default, 0 for none, PINNED to hold it. */
  weight?: number[]
}

/**
 * A profile faired into vertical curves about `curve` metres long at every
 * change of grade, kink or lone bump, within its bounds: the smoothest
 * heights near the given ones (a penalised spline). A straight grade or a
 * parabola, as a suspended span's camber, comes through unchanged.
 */
export function fair(z: number[], d: number[], { floor, ceiling, weight }: Fairing = {}, curve = VERTICAL_CURVE): number[] {
  const n = z.length
  if (n < 3) return z.slice()
  // A kink of grade g eases into curvature g / curve: a spline this stiff spreads it over 2√2 of its length scale.
  const base = bands(d, i => weight?.[i] ?? 1, (curve / (2 * Math.SQRT2)) ** 4)
  const rhs = z.map((v, i) => base.a0[i] * v)
  // Where the given profile already breaks a bound, it goes no farther past it.
  const floors = z.map((v, i) => Math.min(floor?.[i] ?? -Infinity, v))
  const ceilings = z.map((v, i) => Math.max(ceiling?.[i] ?? Infinity, v))
  // Nor does it rise above, or sink below, what the profile and its floors reach within half a curve: easing rounds, it never bulges.
  const lo = z.map((_, i) => Math.max(floors[i], reach(z, d, i, curve / 2, Math.min)))
  const hi = z.map((_, i) => Math.min(ceilings[i], reach(z, d, i, curve / 2, Math.max)))
  // Active set: bounds the curve breaks are held, and let go again where holding pulls the curve back toward its data.
  const held = new Map<number, 'floor' | 'ceiling'>()
  let out = z
  for (let round = 0; ; round++) {
    // The given profile keeps within every bound: where the bounds will not settle, it stands.
    if (round > 4 * n) return z.slice()
    const a = base.a.slice()
    const r = rhs.slice()
    for (const [i, bound] of held) {
      a[i] += PINNED * base.share[i]
      r[i] += PINNED * base.share[i] * (bound === 'floor' ? lo[i] : hi[i])
    }
    out = solveBanded(a, base.b, base.c, r)
    let changed = false
    for (const [i, bound] of held) {
      const pull = base.a[i] * out[i] + (i > 0 ? base.b[i - 1] * out[i - 1] : 0) + (i < n - 1 ? base.b[i] * out[i + 1] : 0) +
        (i > 1 ? base.c[i - 2] * out[i - 2] : 0) + (i < n - 2 ? base.c[i] * out[i + 2] : 0) - rhs[i]
      // Held at a floor, the curve would rather sink; at a ceiling, rise. Otherwise the bound no longer bears on it.
      if (bound === 'floor' ? pull < 0 : pull > 0) {
        held.delete(i)
        changed = true
      }
    }
    out.forEach((v, i) => {
      const bound = held.has(i) ? null : v < lo[i] - 1e-3 ? 'floor' : v > hi[i] + 1e-3 ? 'ceiling' : null
      if (!bound) return
      held.set(i, bound)
      changed = true
    })
    if (!changed) break
  }
  return out
}

/** The least or greatest of some heights within `half` metres of sample i. */
function reach(z: number[], d: number[], i: number, half: number, pick: (...v: number[]) => number): number {
  let out = z[i]
  for (let k = i - 1; k >= 0 && d[i] - d[k] <= half; k--) out = pick(out, z[k])
  for (let k = i + 1; k < z.length && d[k] - d[i] <= half; k++) out = pick(out, z[k])
  return out
}

/**
 * The symmetric five-banded system whose solution minimises
 * Σ w·h·(z − target)² + stiffness·Σ h·(z″)², h each sample's share of the
 * length: its diagonal `a` (and `a0`, the data's part of it), the two bands
 * above, b[i] = A[i][i+1] and c[i] = A[i][i+2], and each sample's share.
 */
function bands(d: number[], w: (i: number) => number, stiffness: number) {
  const n = d.length
  // Samples closer than this are taken this far apart, so a stub at a deck's end does not swamp the system.
  const gap = (i: number) => Math.max(MIN_GAP, d[i] - d[i - 1])
  const share = d.map((_, i) => ((i > 0 ? gap(i) : 0) + (i < n - 1 ? gap(i + 1) : 0)) / 2)
  const a0 = d.map((_, i) => w(i) * share[i])
  const a = a0.slice()
  const b = new Array<number>(n).fill(0)
  const c = new Array<number>(n).fill(0)
  for (let i = 1; i < n - 1; i++) {
    const [h0, h1] = [gap(i), gap(i + 1)]
    const k = [2 / (h0 * (h0 + h1)), -2 / (h0 * h1), 2 / (h1 * (h0 + h1))]
    const s = stiffness * share[i]
    for (let p = 0; p < 3; p++) {
      a[i - 1 + p] += s * k[p] * k[p]
      if (p < 2) b[i - 1 + p] += s * k[p] * k[p + 1]
    }
    c[i - 1] += s * k[0] * k[2]
  }
  return { a0, a, b, c, share }
}

/** Least spacing of samples a fairing works with, in metres. */
const MIN_GAP = 0.5

/** A symmetric five-banded system solved by LDLᵀ. */
function solveBanded(a: number[], b: number[], c: number[], rhs: number[]): number[] {
  const n = a.length
  const D = new Array<number>(n).fill(0)
  const l1 = new Array<number>(n).fill(0)
  const l2 = new Array<number>(n).fill(0)
  for (let i = 0; i < n; i++) {
    l2[i] = i >= 2 ? c[i - 2] / D[i - 2] : 0
    l1[i] = i >= 1 ? (b[i - 1] - (i >= 2 ? l1[i - 1] * l2[i] * D[i - 2] : 0)) / D[i - 1] : 0
    D[i] = a[i] - (i >= 1 ? l1[i] * l1[i] * D[i - 1] : 0) - (i >= 2 ? l2[i] * l2[i] * D[i - 2] : 0)
  }
  const y = new Array<number>(n).fill(0)
  for (let i = 0; i < n; i++) y[i] = rhs[i] - (i >= 1 ? l1[i] * y[i - 1] : 0) - (i >= 2 ? l2[i] * y[i - 2] : 0)
  const x = new Array<number>(n).fill(0)
  for (let i = n - 1; i >= 0; i--) x[i] = y[i] / D[i] - (i + 1 < n ? l1[i + 1] * x[i + 1] : 0) - (i + 2 < n ? l2[i + 2] * x[i + 2] : 0)
  return x
}

/** Height at a distance along a profile. */
export function heightAt(d: number[], z: number[], s: number): number {
  if (s <= 0) return z[0]
  for (let i = 1; i < d.length; i++) if (s <= d[i]) return z[i - 1] + ((z[i] - z[i - 1]) * (s - d[i - 1])) / (d[i] - d[i - 1] || 1)
  return z[z.length - 1]
}

/** How far from where a ramp rests on a road the road is not lifted to it, in metres: a ramp climbing away at a gentle grade is still beside it. */
export const LEAVING = 200

/** Widest a gore between two diverging road decks is paved, in metres: past it the two stand apart, at the gore's nose. */
export const GORE_GAP = 4
/** Most two diverging decks may differ in height and still share a paved gore, in metres. */
export const GORE_RISE = 0.5
/** Farthest apart two ramps may leave the same deck and still be one split, in metres. */
const SPLIT_REACH = 15
/** Least cosine between two ramps leaving one deck for them to share a gore: within about 35 degrees. */
const SPLIT_ALIKE = 0.82
/** Nearest a held ramp may come to an end it lands on, in metres: the hold gives way rather than meet the ground too steeply. */
const HOLD_CLEAR = 30

type GoreDeck = { chain: Chain & { outline?: string | null }; z: number[]; on?: Array<{ deck: unknown; at: Point }>; grounded?: [boolean, boolean]; needs?: Need[]; g?: number[]; pins?: Pin[] }

/**
 * Pairs of road decks that split apart within one bridge: a ramp and the deck
 * it leaves, and two ramps leaving the same deck at about the same place. Each
 * pair walks from where the first deck leaves (`order`, its sample indices).
 */
function gorePairs(decks: GoreDeck[]): Array<{ A: GoreDeck; B: GoreDeck; order: number[]; parent: boolean }> {
  const same = (A: GoreDeck, B: GoreDeck) => B.chain.kind === 'road' && B.chain.layer === A.chain.layer && (A.chain.outline ?? null) === (B.chain.outline ?? null)
  const fromRest = (A: GoreDeck, at: Point) => {
    const n = A.chain.points.length
    const start = A.chain.points[0] === at || (A.chain.points[0][0] === at[0] && A.chain.points[0][1] === at[1])
    return start ? A.chain.points.map((_, i) => i) : A.chain.points.map((_, i) => n - 1 - i)
  }
  // A deck's heading away from where it leaves, over its first two samples.
  const leaving = (D: GoreDeck, order: number[]): Point => {
    const [a, b] = [D.chain.points[order[0]], D.chain.points[order[Math.min(2, order.length - 1)]]]
    const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
    return [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
  }
  // Which side of the deck it leaves a ramp heads off to, by its sample beyond the rest point; at the deck's end, where it divides, either.
  const sideOf = (deck: unknown, at: Point, D: GoreDeck, order: number[]) => {
    const B = decks.find(X => X === deck)
    if (!B) return true
    const ends = [B.chain.points[0], B.chain.points[B.chain.points.length - 1]]
    if (ends.some(e => Math.hypot(e[0] - at[0], e[1] - at[1]) * metresPerUnit(at[1]) <= SPLIT_REACH)) return true
    return beside(B.chain.points, D.chain.points[order[Math.min(2, order.length - 1)]]).left
  }
  const out: Array<{ A: GoreDeck; B: GoreDeck; order: number[]; parent: boolean }> = []
  for (const A of decks) {
    if (A.chain.kind !== 'road') continue
    for (const { deck, at } of A.on ?? []) {
      const B = decks.find(D => D === deck)
      // Two bridges are two structures, with the ground between them: only one bridge's decks share a gore.
      const order = fromRest(A, at)
      if (B && same(A, B)) out.push({ A, B, order, parent: true })
      // Two ramps leaving one deck at about the same place and the same way, not off its two sides.
      for (const C of decks) {
        const rest = (C.on ?? []).find(r => r.deck === deck && Math.hypot(r.at[0] - at[0], r.at[1] - at[1]) * metresPerUnit(at[1]) <= SPLIT_REACH)
        if (C === A || !rest || !same(A, C)) continue
        const [u, v] = [leaving(A, order), leaving(C, fromRest(C, rest.at))]
        if (u[0] * v[0] + u[1] * v[1] >= SPLIT_ALIKE && sideOf(deck, at, A, order) === sideOf(deck, rest.at, C, fromRest(C, rest.at)))
          out.push({ A, B: C, order, parent: false })
      }
    }
  }
  return out
}

/** The gap between one deck's sample and another deck's facing side, which side of the first faces it, and the other's height there. */
function gapAt(A: GoreDeck, i: number, B: GoreDeck, sidesOf: (D: GoreDeck) => number[][]) {
  const p = A.chain.points[i]
  const near = beside(B.chain.points, p)
  if (!near.alongside) return null
  const [j, t] = [near.segment, near.t]
  const q: Point = [B.chain.points[j - 1][0] + (B.chain.points[j][0] - B.chain.points[j - 1][0]) * t, B.chain.points[j - 1][1] + (B.chain.points[j][1] - B.chain.points[j - 1][1]) * t]
  const side = beside(A.chain.points, q).left ? 0 : 1
  const sb = sidesOf(B)[near.left ? 0 : 1]
  const gap = near.distance - sidesOf(A)[side][i] - (sb[j - 1] + (sb[j] - sb[j - 1]) * t)
  return { gap, side: side as 0 | 1, z: B.z[j - 1] + (B.z[j] - B.z[j - 1]) * t }
}

const sidesNow = (D: GoreDeck) => [0, 1].map(s => D.chain.points.map((_, i) => sideAt(D.chain, s as 0 | 1, i)))

/**
 * Ramps held at the height of the deck they split from until the gore's nose,
 * where the two have parted by GORE_GAP, then eased onto their own profile no
 * steeper than MAX_GRADE: so the gore lies level and can be paved. A hold is
 * not made where the ramp would not rejoin its own profile, fall short of what
 * it must clear (`needs`), go under its ground, or change near its far end or
 * where another deck crosses or rests on it.
 */
export function holdGores(decks: GoreDeck[]) {
  const pairs = gorePairs(decks)
  const held = new Map<GoreDeck, number[] | null>()
  for (const { A, B, order, parent } of pairs) {
    if (!parent) continue
    held.set(A, holdOf(decks, A, B, order))
  }
  // A split's ramps are held together or not at all: they were joined at one height beside each other.
  for (const [A, z] of held) {
    const split = pairs.filter(p => !p.parent && (p.A === A || p.B === A)).map(p => (p.A === A ? p.B : p.A))
    if (z && split.every(C => held.get(C) ?? !held.has(C))) A.z = z
  }
}

/** Farthest a ramp is held off its survey, in metres. */
const OFF_SURVEY = 0.3

/** The heights a ramp would be held at against the deck it leaves, or null where the hold is not made. */
function holdOf(decks: GoreDeck[], A: GoreDeck, B: GoreDeck, order: number[]): number[] | null {
  const d = along(A.chain.points)
  const z = A.z.slice()
  let held = -1
  for (const i of order) {
    const g = gapAt(A, i, B, sidesNow)
    if (!g || g.gap > GORE_GAP) break
    z[i] = g.z
    held = i
  }
  if (held < 0) return null
  let rejoined = false
  for (const i of order.slice(order.indexOf(held) + 1)) {
    const run = MAX_GRADE * Math.abs(d[i] - d[held])
    const eased = Math.min(Math.max(z[i], z[held] - run), z[held] + run)
    if (eased === z[i]) {
      rejoined = true
      break
    }
    z[i] = eased
  }
  const moved = z.flatMap((v, i) => (Math.abs(v - A.z[i]) > 0.01 ? [d[i]] : []))
  if (!rejoined || !moved.length) return null
  // A survey says where the ramp runs, level with the other or not.
  if (A.pins?.some(pin => pin.surveyed && Math.abs(heightAt(d, z, pin.at) - pin.height) > OFF_SURVEY)) return null
  const [from, to] = [Math.min(...moved) - HOLD_CLEAR, Math.max(...moved) + HOLD_CLEAR]
  const farEnd = d[order[order.length - 1]]
  const short = A.needs?.some(need => heightAt(d, z, need.at) < Math.min(need.height, heightAt(d, A.z, need.at)) - 0.05)
  const buried = A.g?.some((g, i) => Math.abs(z[i] - A.z[i]) > 0.01 && z[i] < g - TERRAIN_SLACK)
  // Nor near its far end, nor where another deck crosses it or rests on it: their heights were settled against this one's.
  const nearFar = farEnd >= from && farEnd <= to
  const within = (p: Point) => {
    const at = beside(A.chain.points, p)
    const x = d[at.segment - 1] + (d[at.segment] - d[at.segment - 1]) * at.t
    return x >= from && x <= to
  }
  const crossed = decks.some(D => D !== A && D !== B && meet(box(D.chain.points), box(A.chain.points)) &&
    (crossings(A.chain.points, D.chain.points, 0, d).some(at => at >= from && at <= to) ||
     (D.on ?? []).some(r => r.deck === A && within(r.at))))
  return short || buried || nearFar || crossed ? null : z
}

/**
 * The gore between road decks that split apart, paved: where one deck leaves
 * another, or two leave one, and they run on alongside at one height, the
 * ground showing between their facing sides is closed, each side reaching half
 * way across, until the gap has widened to GORE_GAP. Sides are widened in place.
 */
export function paveGores(decks: GoreDeck[]) {
  // Gaps are read from the sides as they were, so the order decks are paved in changes nothing.
  const before = new Map(decks.map(D => [D, sidesNow(D)]))
  const sidesBefore = (D: GoreDeck) => before.get(D)!
  const widened = new Map<Chain, [number[], number[]]>()
  const widen = (c: Chain, side: 0 | 1, i: number, to: number) => {
    let w = widened.get(c)
    if (!w) widened.set(c, (w = [[], []]))
    w[side][i] = Math.max(w[side][i] ?? 0, to)
  }
  for (const { A, B, order } of gorePairs(decks)) {
    const span: number[] = []
    for (const i of order) {
      const g = gapAt(A, i, B, sidesBefore)
      if (!g || Math.abs(g.z - A.z[i]) > GORE_RISE || g.gap > GORE_GAP) break
      span.push(i)
      if (g.gap > 0) widen(A.chain, g.side, i, sidesBefore(A)[g.side][i] + g.gap / 2)
    }
    if (span.length < 2) continue
    // The other deck meets it half way, over the stretch it ran alongside.
    const [lo, hi] = [A.chain.points[Math.min(...span)], A.chain.points[Math.max(...span)]].map(p => beside(B.chain.points, p))
    const d = along(B.chain.points)
    const at = (h: ReturnType<typeof beside>) => d[h.segment - 1] + (d[h.segment] - d[h.segment - 1]) * h.t
    const [from, to] = [Math.min(at(lo), at(hi)), Math.max(at(lo), at(hi))]
    B.chain.points.forEach((_, k) => {
      if (d[k] < from - 1 || d[k] > to + 1) return
      const g = gapAt(B, k, A, sidesBefore)
      if (g && Math.abs(g.z - B.z[k]) <= GORE_RISE && g.gap > 0 && g.gap <= GORE_GAP) widen(B.chain, g.side, k, sidesBefore(B)[g.side][k] + g.gap / 2)
    })
  }
  for (const [chain, w] of widened) {
    const s = (chain.sides ??= [chain.points.map(() => chain.edges[0]), chain.points.map(() => chain.edges[1])])
    for (const side of [0, 1] as const) w[side].forEach((v, i) => (s[side][i] = Math.max(s[side][i], v)))
    chain.edges = [Math.max(...s[0]), Math.max(...s[1])]
  }
}

/** Widest a gap between a sidewalk deck and the road deck beside it is closed across, in metres: a verge, not a separate structure. */
export const VERGE_GAP = 3

/**
 * A footway or cycle track deck running beside a road deck on the same bridge
 * (`sameBridge`: one outline holds both), at its height, widened across the verge between them, so the two meet and
 * read as one deck with no walls between.
 */
export function closeVerges(decks: GoreDeck[], sameBridge: (path: Chain, road: GoreDeck['chain']) => boolean) {
  const roads = decks.filter(D => D.chain.kind === 'road')
  const before = new Map(decks.map(D => [D, sidesNow(D)]))
  for (const P of decks) {
    if (P.chain.kind !== 'path') continue
    const near = roads.filter(R => R.chain.layer === P.chain.layer &&
      meet(grow(box(R.chain.points), Math.max(...R.chain.edges) + VERGE_GAP + Math.max(...P.chain.edges)), box(P.chain.points)) && sameBridge(P.chain, R.chain))
    if (!near.length) continue
    const reach: [number[], number[]] = [P.chain.points.map(() => 0), P.chain.points.map(() => 0)]
    P.chain.points.forEach((_, i) => {
      for (const R of near) {
        const g = gapAt(P, i, R, D => before.get(D)!)
        if (g && g.gap > 0 && g.gap <= VERGE_GAP && Math.abs(g.z - P.z[i]) <= GORE_RISE) reach[g.side][i] = Math.max(reach[g.side][i], g.gap)
      }
    })
    if (!reach.flat().some(Boolean)) continue
    const s = (P.chain.sides ??= [P.chain.points.map(() => P.chain.edges[0]), P.chain.points.map(() => P.chain.edges[1])])
    for (const side of [0, 1] as const) reach[side].forEach((r, i) => (s[side][i] += r))
    P.chain.edges = [Math.max(...s[0]), Math.max(...s[1])]
  }
}

/**
 * Decks that run side by side as one: where a deck's edge meets another's
 * within `gap` metres and at most `step` from its height, both take the
 * higher height. Decks farther apart in height (an upper and lower deck)
 * keep their own, tracks join only tracks, and a roadway is not lifted to a
 * walkway.
 *
 * An end that lands on the ground stays there: lifting it to a neighbour
 * would leave the deck hanging over the road it lands on. Nor is a deck
 * lifted near where another rests on it (`on`): a ramp climbing away from the
 * road it leaves takes that road's height while beside it, not the other way
 * round. Nor is a deck pinned by its nodes' `ele` lifted: it stands where OSM
 * says, and a deck beside it is lifted to it instead.
 */
export function joinNeighbours<D extends { chain: Chain; z: number[]; grounded?: [boolean, boolean]; on?: Array<{ deck: unknown; at: Point }>; pins?: Pin[] }>(
  decks: D[],
  gap = 1.5,
  step = 1.5,
  lifts: (a: D, b: D) => boolean = () => true,
) {
  const widest = decks.map(D => Math.max(...D.chain.edges))
  for (const [a, A] of decks.entries())
    for (const [b, B] of decks.entries()) {
      // A walkway beside a roadway may climb away over it; the roadway is never lifted after it.
      if (a === b || A.pins?.length || (A.chain.kind === 'rail') !== (B.chain.kind === 'rail') || (A.chain.kind === 'road' && B.chain.kind === 'path') || !lifts(A, B)) continue
      const leaves = (B.on ?? []).filter(r => r.deck === A).map(r => r.at)
      // Farther apart than both decks' widest sides and the gap, no edge can meet the other.
      if (!meet(grow(box(A.chain.points), widest[a] + widest[b] + gap), box(B.chain.points))) continue
      const last = A.chain.points.length - 1
      // Farthest a point of one may lie from the other and still meet it.
      const reach = widest[a] + widest[b] + gap
      A.chain.points.forEach((p, i) => {
        if ((i === 0 && A.grounded?.[0]) || (i === last && A.grounded?.[1])) return
        if (leaves.some(q => Math.hypot(q[0] - p[0], q[1] - p[1]) * metresPerUnit(p[1]) < LEAVING)) return
        const candidates = nearSegments(B.chain.points, p, reach)
        if (!candidates.length) return
        const near = beside(B.chain.points, p, candidates)
        if (!near.alongside) return
        const [j, t] = [near.segment, near.t]
        const zb = B.z[j - 1] + (B.z[j] - B.z[j - 1]) * t
        if (Math.abs(zb - A.z[i]) > step) return
        const q: Point = [
          B.chain.points[j - 1][0] + (B.chain.points[j][0] - B.chain.points[j - 1][0]) * t,
          B.chain.points[j - 1][1] + (B.chain.points[j][1] - B.chain.points[j - 1][1]) * t,
        ]
        const facing = beside(A.chain.points, q, nearSegments(A.chain.points, q, reach)).left ? 0 : 1
        if (near.distance > sideAt(A.chain, facing, i) + sideAt(B.chain, near.left ? 0 : 1, j - 1, t) + gap) return
        A.z[i] = Math.max(A.z[i], zb)
      })
    }
}
