/**
 * Decks carrying one road on, end to end, meet at one width.
 *
 * A road is split into decks where its ways or outlines change, and each is
 * shaped on its own: one in a hand-drawn `man_made=bridge` outline reaches to
 * its sides, the next, out of any outline, only to its carriageway. So the
 * parapets step out or in where they meet, by metres on a freeway viaduct.
 * Here each side of the two meets halfway between them at the joint and eases
 * back to its own width along each deck, as a real deck tapers.
 */
import { along, metresPerUnit, type Chain, type Point } from './profile'

/** Metres apart two ends may lie and still be one road carried on. */
const JOINT_GAP = 1
/** Least cosine between two decks' directions at a joint, about 25 degrees: a ramp leaving at an angle is not carried on. */
const STRAIGHT_ON = 0.9
/** Metres along each deck over which a side eases to the width the two meet at. */
export const JOINT_EASE = 30
/** Least difference in a side worth easing, in metres. */
const MATCHED = 0.05

type Deck = Pick<Chain, 'points' | 'edges' | 'sides' | 'kind'> & { lanes?: [number, number] }
type End = { k: number; end: 0 | 1; p: Point; out: Point }

/** Unit direction out of a line's end, in mercator. */
function outward(points: Point[], end: 0 | 1): Point {
  const n = points.length
  const [a, b] = end ? [points[n - 2], points[n - 1]] : [points[1], points[0]]
  const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
  return [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
}

const smooth = (x: number) => x * x * (3 - 2 * x)

/**
 * The decks, those meeting another end to end eased to it: each side at the
 * joint halfway between the two, easing back over JOINT_EASE metres (half a
 * deck at most, so a short one's two joints do not overlap). Never below the
 * deck's lanes. An end meeting more than one other, as at a fork, is left be.
 * Layers are not compared: a road is split into decks where its ways' `layer`
 * tags change, which is where most joints are.
 */
export function easeJoints<C extends Deck>(decks: C[]): C[] {
  const ends: End[] = decks.flatMap((c, k) =>
    c.kind === 'road' && c.points.length > 1 ? ([0, 1] as const).map(end => ({ k, end, p: c.points[end ? c.points.length - 1 : 0], out: outward(c.points, end) })) : [])
  // Ends by grid cell a joint's width across, so each is matched only against those near it.
  const cell = (p: Point) => `${Math.floor(p[0] * 2 ** 22)},${Math.floor(p[1] * 2 ** 22)}`
  const grid = new Map<string, End[]>()
  for (const e of ends) grid.set(cell(e.p), [...(grid.get(cell(e.p)) ?? []), e])
  const near = (e: End) => {
    const [cx, cy] = cell(e.p).split(',').map(Number)
    const out: End[] = []
    for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++) out.push(...(grid.get(`${cx + dx},${cy + dy}`) ?? []))
    return out
  }
  const metres = (a: Point, b: Point) => Math.hypot(a[0] - b[0], a[1] - b[1]) * metresPerUnit(a[1])
  const partners = (e: End) =>
    near(e).filter(o => o.k !== e.k && metres(e.p, o.p) < JOINT_GAP && e.out[0] * o.out[0] + e.out[1] * o.out[1] <= -STRAIGHT_ON)

  const sides = decks.map(c => ([0, 1] as const).map(side => c.sides?.[side].slice() ?? c.points.map(() => c.edges[side])) as [number[], number[]])
  const d = decks.map(c => along(c.points))
  const eased = new Set<number>()
  const ease = (k: number, side: 0 | 1, end: 0 | 1, by: number) => {
    const s = d[k]
    const total = s[s.length - 1]
    const reach = Math.min(JOINT_EASE, total / 2)
    if (reach <= 0) return
    const floor = decks[k].lanes?.[side] ?? 0
    s.forEach((v, i) => {
      const from = end ? total - v : v
      if (from < reach) sides[k][side][i] = Math.max(floor, sides[k][side][i] + by * (1 - smooth(from / reach)))
    })
    eased.add(k)
  }
  for (const a of ends) {
    const found = partners(a)
    if (found.length !== 1) continue
    const b = found[0]
    // Each joint once, and only where it is the one joint at both ends.
    if (b.k < a.k || partners(b).length !== 1) continue
    const ia = a.end ? decks[a.k].points.length - 1 : 0
    const ib = b.end ? decks[b.k].points.length - 1 : 0
    for (const side of [0, 1] as const) {
      // Two ends of a kind meet head on: the one deck's left runs on as the other's right.
      const other = (a.end === b.end ? 1 - side : side) as 0 | 1
      const [va, vb] = [sides[a.k][side][ia], sides[b.k][other][ib]]
      if (Math.abs(va - vb) < MATCHED) continue
      const meet = (va + vb) / 2
      ease(a.k, side, a.end, meet - va)
      ease(b.k, other, b.end, meet - vb)
    }
  }
  return decks.map((c, k) => (eased.has(k) ? { ...c, sides: sides[k], edges: [Math.max(...sides[k][0]), Math.max(...sides[k][1])] as [number, number] } : c))
}
