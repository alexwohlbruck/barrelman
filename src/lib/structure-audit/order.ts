/**
 * Which of two decks is over the other, wherever they cross or one lies over
 * the other, and whether new heights change that: a deck may be drawn a little
 * wrong, but never on the other side of a way it passes, nor nearer to it than
 * what passes under needs. Walkways and tracks count as roadways do.
 */
import type { Deck } from '../bridge-decks/build'
import { beside, box, grow, meet, metresPerUnit, nearSegments, sideAt, type Point } from '../bridge-decks/profile'

export type Shape = Pick<Deck, 'id' | 'kind' | 'layer' | 'points' | 'edges' | 'sides'>

/** Least metres from a way up to the surface of a deck over it, by the kind of the lower: headroom and the deck's own depth. */
export const ROOM = { road: 5.3, rail: 5.3, path: 4, water: 2 } as const
/** Metres within which two decks are at one level, and from which they are certainly two. */
export const LEVEL = { one: 0.3, two: 2.5 }
/** Metres nearer together that is only rounding. */
const SLACK = 0.1
/** Metres of overlap from which one deck lies over the other rather than beside it. */
const LAPS = 2

/** A place on two decks: the segment and how far along it, on each. */
export type Over = { a: number; b: number; at: Point; on: [[number, number], [number, number]]; crossing: boolean }

export function cross(a: Point, b: Point, c: Point, e: Point): [number, number] | null {
  const r = [b[0] - a[0], b[1] - a[1]], s = [e[0] - c[0], e[1] - c[1]]
  const den = r[0] * s[1] - r[1] * s[0]
  if (!den) return null
  const t = ((c[0] - a[0]) * s[1] - (c[1] - a[1]) * s[0]) / den
  const u = ((c[0] - a[0]) * r[1] - (c[1] - a[1]) * r[0]) / den
  return t >= 0 && t <= 1 && u >= 0 && u <= 1 ? [t, u] : null
}

/** Every place one of these decks crosses or lies over another; with `touched`, only where one of the two is. */
export function overs(decks: Shape[], touched?: (i: number) => boolean): Over[] {
  const bounds = decks.map(d => grow(box(d.points), Math.max(...d.edges, ...(d.sides ?? []).flat())))
  const order = decks.map((_, i) => i).sort((p, q) => bounds[p][0] - bounds[q][0])
  const out: Over[] = []
  for (const [k, p] of order.entries())
    for (const q of order.slice(k + 1)) {
      if (bounds[q][0] > bounds[p][2]) break
      if (!meet(bounds[p], bounds[q]) || (touched && !touched(p) && !touched(q))) continue
      const [a, b] = [Math.min(p, q), Math.max(p, q)]
      const [A, B] = [decks[a], decks[b]]
      const reach = Math.max(...A.edges, ...(A.sides ?? []).flat()) + Math.max(...B.edges, ...(B.sides ?? []).flat())
      const lap = (from: Shape, onto: Shape, swap: boolean) => from.points.forEach((at, i) => {
        const near = beside(onto.points, at, nearSegments(onto.points, at, reach + 30))
        if (!near.alongside || !Number.isFinite(near.distance)) return
        // The side of `from` that faces the other is not known cheaply where they run askew: the wider one counts.
        const own = Math.max(sideAt({ edges: from.edges, sides: from.sides ?? undefined }, 0, i), sideAt({ edges: from.edges, sides: from.sides ?? undefined }, 1, i))
        const side = sideAt({ edges: onto.edges, sides: onto.sides ?? undefined }, near.left ? 0 : 1, near.segment - 1, near.t)
        if (near.distance > Math.max(side, side + own - LAPS)) return
        const [here, there]: [[number, number], [number, number]] = [[Math.max(1, i), i ? 1 : 0], [near.segment, near.t]]
        out.push({ a, b, at, on: swap ? [there, here] : [here, there], crossing: false })
      })
      lap(A, B, false)
      lap(B, A, true)
      for (let i = 1; i < A.points.length; i++) {
        const [u, v] = [A.points[i - 1], A.points[i]]
        const middle: Point = [(u[0] + v[0]) / 2, (u[1] + v[1]) / 2]
        const half = (Math.hypot(v[0] - u[0], v[1] - u[1]) / 2) * metresPerUnit(middle[1]) + 1
        for (const j of nearSegments(B.points, middle, half)) {
          const hit = cross(u, v, B.points[j - 1], B.points[j])
          if (hit) out.push({ a, b, at: [u[0] + (v[0] - u[0]) * hit[0], u[1] + (v[1] - u[1]) * hit[0]], on: [[i, hit[0]], [j, hit[1]]], crossing: true })
        }
      }
    }
  return out
}

const on = (z: number[], [i, t]: [number, number]) => z[i - 1] + (z[i] - z[i - 1]) * t

/** Metres the first deck of a place is over the second there: negative under it. */
export const gapOf = (o: Over, a: number[], b: number[]) => on(a, o.on[0]) - on(b, o.on[1])

/** What is wrong with a gap that was `was`: decks that change places, or come nearer than there is room for. */
export function wronged(was: number, now: number, [a, b]: [Shape, Shape], crossing = true): 'order' | 'room' | null {
  const room = ROOM[now >= 0 ? b.kind : a.kind]
  if (Math.abs(was) >= LEVEL.two)
    return Math.sign(now) !== Math.sign(was) || Math.abs(now) <= LEVEL.one ? 'order'
      : Math.abs(now) < Math.min(room, Math.abs(was)) - SLACK ? 'room' : null
  // Nothing passes between these: they meet, or were drawn wrong. They may close up, or part as their layers say.
  if (!crossing || Math.abs(now) <= LEVEL.one) return null
  if (Math.abs(now) >= room - SLACK) return a.layer !== b.layer && Math.sign(now) !== Math.sign(a.layer - b.layer) ? 'order' : null
  if (Math.abs(was) > LEVEL.one && Math.sign(now) !== Math.sign(was)) return 'order'
  return Math.abs(now) > Math.max(LEVEL.one, Math.abs(was) + SLACK) || Math.abs(now) < Math.abs(was) - SLACK ? 'room' : null
}

export type Turn = { kind: 'order' | 'room'; deck: string; other: string; at: Point; was: number; now: number }

/** The pairs of decks that `after` has turned over or brought too near, each at its worst place. */
export function turns(decks: Shape[], before: number[][], after: number[][], places = overs(decks)): Turn[] {
  const worst = new Map<string, Turn>()
  for (const o of places) {
    if (before[o.a] === after[o.a] && before[o.b] === after[o.b]) continue
    const [was, now] = [gapOf(o, before[o.a], before[o.b]), gapOf(o, after[o.a], after[o.b])]
    const kind = wronged(was, now, [decks[o.a], decks[o.b]], o.crossing)
    if (!kind) continue
    const key = `${o.a}/${o.b}`, known = worst.get(key)
    if (!known || (kind === 'order' && known.kind === 'room') || (kind === known.kind && Math.abs(now - was) > Math.abs(known.now - known.was)))
      worst.set(key, { kind, deck: decks[o.a].id, other: decks[o.b].id, at: o.at, was, now })
  }
  return [...worst.values()]
}
