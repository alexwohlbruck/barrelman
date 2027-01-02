/**
 * Decks shaped to their hand-drawn `man_made=bridge` outlines.
 *
 * At every sample the deck reaches, on each side, to where a line square to
 * it leaves the outline: so a deck widens and narrows with the bridge drawn
 * around it rather than standing at its widest throughout. Decks that share an
 * outline (twin carriageways, a ramp leaving a main line) split the room
 * between them, and a deck that lands on the ground ends where its outline
 * does, at whatever skew the abutment was drawn.
 */
import type { OutlineLevel } from './elevation'
import { along, beside, box, covers, crossings, detab, inside, MAX_REACH, meet, metresPerUnit, nearSegments, type Box, type Chain, type Point } from './profile'

export type Outline = { id: string; rings: Point[][] } & OutlineLevel

/**
 * Metres from the centreline to each edge at every sample, and how far each
 * side stops short of the deck's ends: [start left, start right, end left,
 * end right], negative where it runs on past them. `whole`: the outline is one
 * deck from edge to edge, with more on it than its roads' own strips.
 */
export type Shape = { sides: [number[], number[]]; caps: [number, number, number, number]; whole: boolean }

/** Farthest an end may move to meet its outline's end, in metres: a wide bridge crossing at a skew reaches far on one side. */
export const CAP_MAX = 20
/** How far inside its edge a corner is tested from, so one lying on the outline's side counts as in it. */
const CORNER_INSET = 0.5
/** Most a side may stand out of its outline, in metres: outlines are traced by hand. */
const OUTSIDE_SLACK = 0.5
/** How far in from an end its sides are read against the outline, in metres. */
const END_STEP = 1
/** Farthest a deck's end may lie from another's centreline and still meet it, in metres. */
const JUNCTION_GAP = 1
/** How far past its lanes' half width a deck may reach where it is held to them: by this factor, plus this many metres. */
export const LANE_STRETCH = 1.5
export const LANE_ROOM = 2
/** The farthest a side may reach where it is held near its lanes. */
export const heldTo = (lanes: number) => lanes * LANE_STRETCH + LANE_ROOM

/** A deck to shape: shaped only where `outline` names the outline it was found in, by `inOutline`. */
type Deck = Pick<Chain, 'points' | 'edges' | 'layer' | 'fit'> & { outline?: string | null }

/** Inside an outline's outer ring and none of its holes. */
export const within = (p: Point, rings: Point[][]) => inside(p, rings[0]) && !rings.slice(1).some(ring => inside(p, ring))

/** Whether a deck lies in an outline: at least half its points do. The one rule for naming a deck after an outline and shaping it to one. */
export const inOutline = (points: Point[], rings: Point[][]) => points.filter(p => within(p, rings)).length * 2 >= points.length

/** A name for each outline of its own: a relation draws several areas under one id, and they are bridges apart. */
export function outlineNames(outlines: Outline[]): string[] {
  const seen = new Map<string, number>()
  return outlines.map(({ id }) => {
    const n = seen.get(id) ?? 0
    seen.set(id, n + 1)
    return n ? `${id}#${n}` : id
  })
}

/** Unit tangent and left normal at a sample, in mercator directions. */
function frame(points: Point[], i: number): { t: Point; n: Point } {
  const [a, b] = [points[Math.max(0, i - 1)], points[Math.min(points.length - 1, i + 1)]]
  const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
  const t: Point = [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
  return { t, n: [-t[1], t[0]] }
}

const neg = ([x, y]: Point): Point => [-x, -y]

/**
 * Where a ray first crosses one of the lines: metres along it, the unit
 * direction of the segment it crosses there, and that segment, by its first
 * point. Segments in `skip`, by their first point, are passed through.
 */
function cross(o: Point, dir: Point, lines: Point[][], skip?: Set<Point>): { metres: number; segment: Point; start: Point | null } {
  let best = Infinity
  let segment: Point = [0, 0]
  let start: Point | null = null
  for (const line of lines)
    for (let i = 1; i < line.length; i++) {
      const [a, b] = [line[i - 1], line[i]]
      if (skip?.has(a)) continue
      const s: Point = [b[0] - a[0], b[1] - a[1]]
      const den = dir[0] * s[1] - dir[1] * s[0]
      if (!den) continue
      const qx = a[0] - o[0]
      const qy = a[1] - o[1]
      const along = (qx * s[1] - qy * s[0]) / den
      const u = (qx * dir[1] - qy * dir[0]) / den
      if (along > 0 && u >= 0 && u <= 1 && along < best) [best, segment, start] = [along, s, a]
    }
  const len = Math.hypot(segment[0], segment[1]) || 1
  return { metres: best * metresPerUnit(o[1]), segment: [segment[0] / len, segment[1] / len], start }
}

/** Metres along a ray to the nearest place it crosses one of the lines; Infinity if it crosses none. */
export const rayHit = (o: Point, dir: Point, lines: Point[][], skip?: Set<Point>) => cross(o, dir, lines, skip).metres

/** Farthest a neighbour's centreline may lie and still narrow a side, beyond its own half width: twice MAX_REACH. */
const NEIGHBOUR_REACH = 2 * MAX_REACH

/** Least cosine between a deck and a neighbour that shares its room: within about 35 degrees, not one crossing over or under. */
const ALONGSIDE = 0.82

/** Unit direction of a line's segment. */
const heading = (line: Point[], i: number): Point => {
  const [a, b] = [line[i - 1], line[i]]
  const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
  return [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
}

/** Whether two decks meet across each other, as roads at a junction do: one crosses the other, or ends on it at an angle. */
function across(a: Point[], b: Point[]): boolean {
  // A crossing inside both: one starting on the other is a ramp leaving it, judged by its angle below.
  if (crossings(a, b, JUNCTION_GAP).length && crossings(b, a, JUNCTION_GAP).length) return true
  return [[a, b], [b, a]].some(([line, other]) =>
    [0, other.length - 1].some(e => {
      const at = beside(line, other[e])
      if (at.distance > JUNCTION_GAP) return false
      const [u, v] = [heading(line, at.segment), heading(other, e ? other.length - 1 : 1)]
      return Math.abs(u[0] * v[0] + u[1] * v[1]) < ALONGSIDE
    }))
}

const offset = (p: Point, dir: Point, metres: number): Point => {
  const u = metres / metresPerUnit(p[1])
  return [p[0] + dir[0] * u, p[1] + dir[1] * u]
}

/**
 * A neighbour's ends run on straight, so the room beside an end is still split
 * with it: each up to CAP_MAX, but stopping where it would cross this deck's
 * centreline, so it never pinches the far side of the deck it meets. An end
 * this deck carries (it rests on it, as a ramp leaving a main line or the next
 * deck of a road does) is not run on at all. Each run is a segment in the
 * neighbour's own direction, so the side of it a point lies on reads the same.
 */
function runOn(o: Point[], deck: Point[], reach: number): Point[][] {
  const n = o.length
  const out: Point[][] = []
  for (const end of [0, 1] as const) {
    const base = o[end ? n - 1 : 0]
    if (beside(deck, base).distance <= reach) continue
    const t = frame(o, end ? n - 1 : 0).t
    const dir = end ? t : neg(t)
    const metres = Math.min(CAP_MAX, rayHit(base, dir, [deck]))
    if (metres < CORNER_INSET) continue
    const tip = offset(base, dir, metres)
    out.push(end ? [base, tip] : [tip, base])
  }
  return out
}

/**
 * Single-sample spikes, where a square line catches a notch in the outline or
 * an end lying on its side, taken out: each value the median of it and its
 * neighbours, an end's of the three nearest.
 */
function despike(values: number[]): number[] {
  const median = (a: number, b: number, c: number) => Math.max(Math.min(a, b), Math.min(Math.max(a, b), c))
  const n = values.length
  if (n < 3) return values
  return values.map((v, i) => {
    const k = Math.min(Math.max(i, 1), n - 2)
    return median(values[k - 1], values[k], values[k + 1])
  })
}

/** Most an abutment's side may bend between its segments, as a cosine: within about 25 degrees it is one side drawn in pieces. */
const STRAIGHT_ON = 0.9

/**
 * The side of an outline a deck's end crosses (or would, run on CAP_MAX past
 * it), as the first points of its segments: the one crossed and those running
 * on straight from it either way, since a side is often drawn in pieces. A
 * square line near a skewed end would otherwise leave through the next piece
 * instead of the deck's side.
 */
function abutment(pts: Point[], end: 0 | 1, rings: Point[][]): Point[] {
  const i = end ? pts.length - 1 : 0
  const out = end ? frame(pts, i).t : neg(frame(pts, i).t)
  const hit = cross(pts[i], within(pts[i], rings) ? out : neg(out), rings)
  if (hit.metres > CAP_MAX || !hit.start) return []
  const ring = rings.find(r => r.includes(hit.start!))
  if (!ring) return [hit.start]
  const n = ring.length - 1
  const dir = (k: number) => {
    const [a, b] = [ring[((k % n) + n) % n], ring[(((k + 1) % n) + n) % n]]
    const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
    return [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
  }
  const at = ring.indexOf(hit.start)
  const side = [at]
  for (const step of [1, -1])
    for (let k = at + step; Math.abs(k - at) < n; k += step) {
      const [u, v] = [dir(k), dir(at)]
      if (u[0] * v[0] + u[1] * v[1] < STRAIGHT_ON) break
      side.push(k)
    }
  return side.map(k => ring[((k % n) + n) % n])
}

/**
 * Each deck's shape where it lies in an outline; null for one with no
 * `outline`, or none of whose samples lie in one. Decks are resampled, with
 * their edges at the least they may be (their carriageway's), and `grounded`
 * says which ends land on the ground: only those are moved to the outline's
 * end, so a ramp still meets the deck it joins.
 */
export function shapeDecks(decks: Deck[], outlines: Outline[], grounded: Array<[boolean, boolean]>): Array<Shape | null> {
  const bounds: Box[] = outlines.map(o => box(o.rings[0]))
  const boxes: Box[] = decks.map(d => box(d.points))
  // Decks meeting each outline, once, rather than every deck tested against every other.
  const meeting = bounds.map(b => boxes.flatMap((x, j) => (meet(x, b) ? [j] : [])))
  // Road decks in the same outline as one.
  const meetingIn = (k: number) => [...new Set(bounds.flatMap((b, j) => (meet(boxes[k], b) ? meeting[j] : [])))]
    .filter(j => j !== k && decks[j].outline === decks[k].outline)
  const junction = decks.map((deck, k) => !!deck.outline && meetingIn(k).some(j => across(deck.points, decks[j].points)))
  // An outline carrying a junction is drawn round the whole interchange: the room in it between its roads is no one deck's.
  const interchanges = new Set(decks.flatMap((d, k) => (junction[k] ? [d.outline] : [])))
  // With all its roads on one layer such an outline is a single deck, as a lid over a freeway is. Mappers trace those
  // along the structure's edge and draw what is open in it as holes. Roads on several layers are several decks.
  const layers = new Map<string, Set<number>>()
  for (const d of decks) if (d.outline) layers.set(d.outline, (layers.get(d.outline) ?? new Set()).add(d.layer))
  return decks.map((deck, k) => {
    if (!deck.outline) return null
    const pts = deck.points
    const n = pts.length
    const near = outlines.flatMap((_, j) => (meet(boxes[k], bounds[j]) ? [j] : []))
    if (!near.length) return null
    const holding = pts.map(p => near.filter(j => covers(bounds[j], p) && within(p, outlines[j].rings)))
    // Where outlines overlap, as where a ramp passes under another bridge, a sample keeps to the one holding most of the deck.
    const held = new Map<number, number>()
    for (const js of holding) for (const j of js) held.set(j, (held.get(j) ?? 0) + 1)
    const home = holding.map(js => (js.length ? js.reduce((a, b) => (held.get(b)! > held.get(a)! ? b : a)) : -1))
    if (home.every(h => h < 0)) return null
    const d = along(pts)
    const fromEnd = (i: number, end: 0 | 1) => Math.abs(d[end ? n - 1 : 0] - d[i])
    // Each end's abutment, in the outline nearest that end.
    const homeAt = (end: 0 | 1) => (end ? [...home].reverse() : home).find(h => h >= 0)!
    const abutments = ([0, 1] as const).map(end => abutment(pts, end, outlines[homeAt(end)].rings))
    // Decks in the same outlines: the room between two running alongside is split between them.
    const reach = Math.max(1, ...(deck.fit ?? deck.edges)) + 1
    const others = [...new Set(near.flatMap(j => meeting[j]))]
      .filter(j => j !== k)
      .map(j => ({ edges: decks[j].edges, lines: [decks[j].points, ...runOn(decks[j].points, pts, reach)] }))
    const interchange = interchanges.has(deck.outline)
    const sides: [number[], number[]] = [new Array(n).fill(NaN), new Array(n).fill(NaN)]
    // Where the outline itself reaches at least as far as the carriageway: an end's corner there lies on its side.
    const reached: [boolean[], boolean[]] = [new Array(n).fill(false), new Array(n).fill(false)]
    for (let i = 0; i < n; i++) {
      if (home[i] < 0) continue
      const skip = new Set(([0, 1] as const).flatMap(end => (fromEnd(i, end) <= CAP_MAX ? abutments[end] : [])))
      const { t, n: left } = frame(pts, i)
      for (const side of [0, 1] as const) {
        const dir = side ? neg(left) : left
        const boundary = rayHit(pts[i], dir, outlines[home[i]].rings, skip)
        // On the outline's side, which a way often ends on, or out past a skewed end: no reading.
        if (boundary === Infinity) continue
        // A skewed corner cutting into the carriageway near an end: the end's cap shapes it, not a notch in the side.
        if (boundary < deck.edges[side] - CORNER_INSET && Math.min(fromEnd(i, 0), fromEnd(i, 1)) <= CAP_MAX / 2 && d[n - 1] > CAP_MAX * 2) continue
        reached[side][i] = boundary >= deck.edges[side] - CORNER_INSET
        let edge = boundary
        for (const o of others) {
          // A neighbour farther off than this can narrow no side below MAX_REACH.
          const close = o.lines.flatMap(line => nearSegments(line, pts[i], NEIGHBOUR_REACH + Math.max(...o.edges)).map(j => [line[j - 1], line[j]]))
          if (!close.length) continue
          const { metres: gap, segment, start } = cross(pts[i], dir, close)
          if (!start || Math.abs(segment[0] * t[0] + segment[1] * t[1]) < ALONGSIDE) continue
          // The neighbour's side facing this deck, so two decks' edges meet exactly between them.
          const facing = segment[0] * (pts[i][1] - start[1]) - segment[1] * (pts[i][0] - start[0]) > 0 ? 0 : 1
          // One beyond the outline still splits the room if its own carriageway reaches back into it.
          if (gap - o.edges[facing] >= edge) continue
          edge = Math.min(edge, (gap + deck.edges[side] - o.edges[facing]) / 2)
        }
        sides[side][i] = Math.max(deck.edges[side], Math.min(edge, interchange ? heldTo(deck.edges[side]) : MAX_REACH))
      }
    }
    const read = sides[0].map((l, i) => !Number.isNaN(l) && !Number.isNaN(sides[1][i]))
    const first = read.indexOf(true)
    if (first < 0) return null
    const last = read.lastIndexOf(true)
    // An end running on past its outline keeps the outline's last width for as far as its cap may reach; a gap between outlines has the deck's own.
    const shaped = sides.map((s, side) => detab(despike(s.map((v, i) => {
      if (!Number.isNaN(v)) return v
      const from = i < first ? first : i > last ? last : -1
      return from >= 0 && Math.abs(d[i] - d[from]) <= CAP_MAX ? s[from] : deck.edges[side]
    })))) as [number[], number[]]
    // A side standing out of its outline is cut back to it, but never inside the carriageway. Near a grounded
    // end, whose square end meets the road beyond however the abutment is skewed, only a side at the most a
    // deck may reach, unless the deck is one of a junction the bridge carries, whose ends meet no single road.
    for (let i = 0; i < n; i++) {
      if (home[i] < 0) continue
      const { t, n: left } = frame(pts, i)
      const landing = !junction[k] && ([0, 1] as const).some(end => grounded[k][end] && fromEnd(i, end) <= CAP_MAX)
      const rings = outlines[home[i]].rings
      for (const side of [0, 1] as const) {
        const v = shaped[side][i]
        const dir = side ? neg(left) : left
        if (v <= deck.edges[side] || (landing && v < MAX_REACH)) continue
        if (within(offset(pts[i], dir, v - OUTSIDE_SLACK), rings)) continue
        // An end often lies on the outline's side: read a step in from it.
        const from = i === 0 ? offset(pts[i], t, END_STEP) : i === n - 1 ? offset(pts[i], neg(t), END_STEP) : pts[i]
        shaped[side][i] = Math.max(deck.edges[side], Math.min(v, rayHit(from, dir, rings)))
      }
    }
    // Past its outline a junction's deck is just its carriageway; any other keeps no more than where it left the outline.
    for (let i = 0; i < n; i++) {
      if (home[i] >= 0) continue
      const inner = [i - 1, i + 1].find(j => j >= 0 && j < n && home[j] >= 0)
      for (const side of [0, 1] as const)
        if (junction[k]) shaped[side][i] = Math.min(shaped[side][i], deck.edges[side])
        else if (inner !== undefined) shaped[side][i] = Math.min(shaped[side][i], shaped[side][inner])
    }
    const caps: Shape['caps'] = [0, 0, 0, 0]
    for (const end of [0, 1] as const) {
      const nearEnd = home.flatMap((h, i) => (h >= 0 && fromEnd(i, end) <= CAP_MAX ? [i] : []))
      if (!grounded[k][end] || !nearEnd.length) continue
      for (const side of [0, 1] as const)
        if (nearEnd.some(i => reached[side][i]))
          caps[end * 2 + side] = capOf(pts, d, end, side, shaped[side][end ? n - 1 : 0], outlines[homeAt(end)].rings)
    }
    return { sides: shaped, caps, whole: interchange && layers.get(deck.outline)!.size === 1 }
  })
}

/**
 * How far one side of a grounded end moves to meet the outline's end: back
 * from a corner that lies outside it, on past one that lies inside it, along
 * the deck. Nowhere, if the outline does not end within CAP_MAX of it, and
 * never so far the two ends would cross.
 */
function capOf(pts: Point[], d: number[], end: 0 | 1, side: 0 | 1, edge: number, rings: Point[][]): number {
  const i = end ? pts.length - 1 : 0
  const { t, n: left } = frame(pts, i)
  const out = end ? t : neg(t)
  const corner = offset(pts[i], side ? neg(left) : left, Math.max(0, edge - CORNER_INSET))
  const cap = within(corner, rings) ? -rayHit(corner, out, rings) : rayHit(corner, neg(out), rings)
  return Math.abs(cap) <= CAP_MAX ? Math.min(cap, Math.max(0, d[d.length - 1] / 2 - 1)) : 0
}
