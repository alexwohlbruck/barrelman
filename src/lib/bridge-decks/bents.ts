/**
 * Frames that carry an elevated railway over a street: a column at either
 * side of the tracks and a beam across. They stand only where a pier under
 * the deck would block what runs below it, each column off every carriageway,
 * track, lower deck and crossing, and out of buildings. A column may stand on
 * a sidewalk.
 */
import { beside, box, grow, meet, metresPerUnit, sideAt, type Box, type Chain, type Point } from './profile'
import { blocked, nearestFree, type Below, type Obstacles } from './supports'

/** Metres between frames along a deck, and how far one may move from its place to stand clear. */
export const BENT_SPACING = 15
const SHIFT = 5
/** Metres from the outermost track's edge to the nearest and farthest place a column stands, and between places tried. */
const OUT = { from: 0.5, to: 9, step: 0.5 } as const
/** Half a column with the room it keeps to a kerb, in metres. */
const COLUMN = 0.9
/** Tracks one frame carries: metres their edges may be apart, and their heights. */
const TOGETHER = { gap: 2, rise: 1 } as const
/** Half the width of a crossing, and how far it reaches past the edge of its road, in metres. */
const CROSSING = { half: 2, past: 2 } as const

/** A frame: metres along the deck, and from the deck's line to its left and right columns. */
export type Bent = { at: number; left: number; right: number }

/** What a deck brings to be framed. `high` leaves out where it is low or hung from towers. */
export type Framed = { chain: Pick<Chain, 'points' | 'edges' | 'sides' | 'kind'>; d: number[]; z: number[]; piers: number[]; high: (at: number) => boolean; below: Obstacles }

type Place = { at: Point; along: Point; edges: [number, number]; z: number }

/** Where a deck is `at` metres along it: the point, its direction, its edges and its height. */
function placeOf({ chain, d, z }: Pick<Framed, 'chain' | 'd' | 'z'>, at: number): Place {
  let k = 1
  while (k < d.length - 1 && d[k] < at) k++
  const t = Math.max(0, Math.min(1, (at - d[k - 1]) / (d[k] - d[k - 1] || 1)))
  const [a, b] = [chain.points[k - 1], chain.points[k]]
  const length = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
  return {
    at: [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t],
    along: [(b[0] - a[0]) / length, (b[1] - a[1]) / length],
    edges: [sideAt(chain, 0, k - 1, t), sideAt(chain, 1, k - 1, t)],
    z: z[k - 1] + (z[k] - z[k - 1]) * t,
  }
}

/** The point `left` metres to the left of a place, in the sense of `edges`. */
function across({ at, along: [ux, uy] }: Place, left: number): Point {
  const scale = 1 / metresPerUnit(at[1])
  return [at[0] - uy * left * scale, at[1] + ux * left * scale]
}

/** A column and the room around it, as points to test. */
function columnPoints(at: Point): Point[] {
  const scale = COLUMN / metresPerUnit(at[1])
  const ring = Array.from({ length: 8 }, (_, k): Point => [at[0] + Math.cos((k * Math.PI) / 4) * scale, at[1] + Math.sin((k * Math.PI) / 4) * scale])
  return [at, ...ring]
}

/** Where two segments cross; null where they do not. */
function meeting([a, b]: [Point, Point], [c, e]: [Point, Point]): Point | null {
  const [rx, ry, sx, sy] = [b[0] - a[0], b[1] - a[1], e[0] - c[0], e[1] - c[1]]
  const turn = rx * sy - ry * sx
  if (!turn) return null
  const t = ((c[0] - a[0]) * sy - (c[1] - a[1]) * sx) / turn
  const u = ((c[0] - a[0]) * ry - (c[1] - a[1]) * rx) / turn
  return t >= 0 && t <= 1 && u >= 0 && u <= 1 ? [a[0] + rx * t, a[1] + ry * t] : null
}

const pairs = (points: Point[]) => points.slice(1).map((b, i): [Point, Point] => [points[i], b])

/** The stretches of paths that cross a road within `near`, kerb to kerb and a little past, which stay open. */
export function crossingsOf(ways: Array<Below & { reach: Box }>, near: Box): Array<{ points: Point[]; half: number }> {
  const close = ways.filter(w => meet(w.reach, near))
  const roads = close.filter(w => w.kind === 'road').flatMap(w => pairs(w.points).map(line => ({ line, half: w.half, reach: box(line) }))).filter(r => meet(r.reach, near))
  const out: Array<{ points: Point[]; half: number }> = []
  for (const path of close) {
    if (path.kind !== 'path') continue
    for (const line of pairs(path.points)) {
      const own = box(line)
      if (!meet(own, near)) continue
      for (const road of roads) {
        const at = meet(own, road.reach) ? meeting(line, road.line) : null
        if (!at) continue
        const length = Math.hypot(line[1][0] - line[0][0], line[1][1] - line[0][1]) || 1
        const reach = (road.half + CROSSING.past) / metresPerUnit(at[1]) / length
        const [dx, dy] = [(line[1][0] - line[0][0]) * reach, (line[1][1] - line[0][1]) * reach]
        out.push({ points: [[at[0] - dx, at[1] - dy], [at[0] + dx, at[1] + dy]], half: Math.max(path.half, CROSSING.half) })
      }
    }
  }
  return out
}

/** Metres left of a place to the outer edges of all the tracks that run beside each other there, its own among them. */
function bed(place: Place, own: Framed, decks: Framed[], reach: Map<Framed, Box>): { left: number; right: number } {
  const spans: Array<[number, number]> = []
  const here: Box = [place.at[0], place.at[1], place.at[0], place.at[1]]
  for (const other of decks) {
    if (other === own || !meet(reach.get(other)!, here)) continue
    const near = beside(other.chain.points, place.at)
    if (!near.alongside) continue
    const there = placeOf(other, other.d[near.segment - 1] + (other.d[near.segment] - other.d[near.segment - 1]) * near.t)
    const turn = there.along[0] * place.along[0] + there.along[1] * place.along[1]
    if (Math.abs(turn) < 0.95 || Math.abs(there.z - place.z) > TOGETHER.rise) continue
    const scale = metresPerUnit(place.at[1])
    const off = ((there.at[1] - place.at[1]) * place.along[0] - (there.at[0] - place.at[0]) * place.along[1]) * scale
    const [l, r] = turn > 0 ? there.edges : [there.edges[1], there.edges[0]]
    spans.push([off - r, off + l])
  }
  let [right, left] = [-place.edges[1], place.edges[0]]
  // Outward from its own bed, as far as the next track lies close by.
  for (let grew = true; grew; ) {
    grew = false
    for (const [r, l] of spans)
      if (r <= left + TOGETHER.gap && l >= right - TOGETHER.gap && (r < right - 1e-6 || l > left + 1e-6)) {
        ;[right, left] = [Math.min(right, r), Math.max(left, l)]
        grew = true
      }
  }
  return { left, right }
}

/** Metres from a point to a frame's beam. */
const fromBeam = (q: Point, beam: [Point, Point]) => beside(beam, q).distance

/** The frames of each deck, in the decks' order. A deck beside one already framed stands on the same frames. */
export function bents(decks: Framed[]): Bent[][] {
  const tracks = decks.filter(d => d.chain.kind === 'rail')
  const length = (f: Framed) => f.d[f.d.length - 1]
  const reach = new Map(tracks.map(f => [f, grow(box(f.chain.points), 40)]))
  const found = new Map<Framed, Bent[]>()
  const beams: Array<[Point, Point]> = []
  for (const own of [...tracks].sort((a, b) => length(b) - length(a))) {
    const total = length(own)
    // Only the stretches left without a pier.
    const free = (at: number) => own.high(at) && own.piers.every(p => Math.abs(p - at) >= BENT_SPACING * 0.75)
    const places: number[] = []
    for (let at = BENT_SPACING / 2; at < total; at += BENT_SPACING) if (free(at)) places.push(at)
    if (!places.length) continue
    const around = reach.get(own)!
    const ways = own.below.ways.filter(w => meet(w.reach, around))
    const below: Obstacles = { ways: ways.filter(w => w.kind !== 'path'), surfaces: own.below.surfaces.filter(s => meet(s.reach, around)), decks: own.below.decks.filter(d => meet(d.reach, around)),
      buildings: own.below.buildings?.filter(b => meet(b.reach, around)) }
    const crossings = crossingsOf(ways, around)
    const clear = (at: Point) => {
      const points = columnPoints(at)
      return !blocked(points, below) && crossings.every(c => beside(c.points, at).distance >= c.half + COLUMN)
    }
    const frame = (at: number): Bent | null => {
      const place = placeOf(own, at)
      const { left, right } = bed(place, own, tracks, reach)
      const out = (from: number, sign: 1 | -1) => {
        for (let by = OUT.from; by <= OUT.to; by += OUT.step) if (clear(across(place, from + sign * by))) return from + sign * by
        return null
      }
      const [l, r] = [out(left, 1), out(right, -1)]
      return l === null || r === null ? null : { at, left: l, right: -r }
    }
    const mine: Bent[] = []
    for (const at of places) {
      const taken = (s: number) => {
        const { at: q } = placeOf(own, s)
        return mine.some(b => Math.abs(b.at - s) < BENT_SPACING / 2) || beams.some(b => fromBeam(q, b) < BENT_SPACING * 0.75)
      }
      let made: Bent | null = null
      nearestFree(at, total, SHIFT, s => free(s) && !taken(s) && (made = frame(s)) !== null)
      if (made) mine.push(made)
    }
    const round = (v: number) => Math.round(v * 10) / 10
    found.set(own, mine.map(b => ({ at: round(b.at), left: round(b.left), right: round(b.right) })))
    for (const b of mine) {
      const place = placeOf(own, b.at)
      beams.push([across(place, b.left), across(place, -b.right)])
    }
  }
  return decks.map(d => found.get(d) ?? [])
}
