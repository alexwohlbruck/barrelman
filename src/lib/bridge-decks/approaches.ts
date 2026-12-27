/**
 * The road between a deck's end and the ground it comes down to.
 *
 * Bare-earth terrain loses more than the bridge: the walled or filled approach
 * goes with it, and the end of the deck then stands metres over a hole that
 * the road does not have. A map that lays the road beyond the deck on the
 * terrain dips it into that hole. So where a deck ends above the terrain, the
 * road carrying on from it has heights of its own, one even line from the deck
 * to where the ground is the road's again.
 */
import { metresPerUnit, smooth, steady, type Landing, type Point } from './profile'

export type Approach = {
  /** The ways it runs along, from the deck out. */
  ways: number[]
  /** From the deck's end out, every EVERY metres. */
  points: Point[]
  /** Metres above sea level, one per point. */
  heights: number[]
  /** Metres from its middle to its edge. */
  half: number
}

/** A way on the ground a deck's road may carry on along. */
export type OnwardWay = { id?: number; points: Point[]; half?: number }

/** Metres between its points, and the farthest it runs. */
const EVERY = 3
export const APPROACH_REACH = 150
/** Metres the road must stand over the terrain somewhere for it to be the terrain that is wrong. */
const OVER = 0.3
/** Metres over the terrain at which the road is on it. */
const ON = 0.05
/** Slope at which a road with no known landing comes down: against lidar in ten cities, steeper leaves the higher ones too low, and gentler carries the error of a deck too high on down the road. And the steepest where a junction leaves less room. */
const DOWN = { grade: 0.07, steepest: 0.1 }
/** Metres past where it reaches the ground that it bends into the ground's own line over. */
const EASE = 15
/** Longest hollow at a deck's end that the road is only carried over, in metres: a longer one it comes down through. */
const HOLLOW = 24
/** Longest road between the ends of two decks that is taken to run straight from one to the other, in metres. */
const BETWEEN = 90

/** Least cosine between a deck's end and the way it reads the road beyond along. */
export const ONWARD_COS = Math.SQRT1_2

/**
 * The way carrying on from a deck's end, from the end out: within about 45
 * degrees of it, else straight on. Null for a road whose end meets ways but
 * none carrying on, which is a junction.
 */
export function carriedOn(points: Point[], end: 0 | 1, roads: Point[][], road: boolean): { path: Point[]; way: Point[] | null } | null {
  const [a, b] = end ? [points[points.length - 2], points[points.length - 1]] : [points[1], points[0]]
  const out: [number, number] = [b[0] - a[0], b[1] - a[1]]
  const scale = metresPerUnit(b[1])
  const straight: Point[] = [b, [b[0] + out[0] * 1e3, b[1] + out[1] * 1e3]]
  let [best, path, way] = [0, straight, null as Point[] | null]
  for (const r of roads) {
    const at = r.findIndex(p => Math.hypot(p[0] - b[0], p[1] - b[1]) * scale < 0.05)
    if (at < 0) continue
    for (const run of [r.slice(at), r.slice(0, at + 1).reverse()]) {
      if (run.length < 2) continue
      const [dx, dy] = [run[1][0] - b[0], run[1][1] - b[1]]
      const cos = (dx * out[0] + dy * out[1]) / ((Math.hypot(dx, dy) * Math.hypot(...out)) || 1)
      if (cos > best) [best, path, way] = [cos, run, r]
    }
  }
  if (road && best < ONWARD_COS && (best > 0 || roads.some(r => r.some(p => Math.hypot(p[0] - b[0], p[1] - b[1]) * scale < 0.05)))) return null
  return best < ONWARD_COS ? { path: straight, way: null } : { path, way }
}

/** The road on from a deck's end, every EVERY metres along the ways on the ground, as far as one carries straight on from the last. */
export function followed(points: Point[], end: 0 | 1, ways: OnwardWay[], reach = APPROACH_REACH): { points: Point[]; ways: OnwardWay[]; whole: boolean } | null {
  const lines = ways.map(w => w.points)
  const out: Point[] = [end ? points[points.length - 1] : points[0]]
  const along: OnwardWay[] = []
  const scale = metresPerUnit(out[0][1])
  let [from, last, next] = [points, end, EVERY]
  while (out.length * EVERY <= reach) {
    const run = carriedOn(from, last, lines.filter(l => !along.some(w => w.points === l)), true)
    if (!run?.way) break
    along.push(ways[lines.indexOf(run.way)])
    for (let k = 1; k < run.path.length && out.length * EVERY <= reach; k++) {
      const [a, b] = [run.path[k - 1], run.path[k]]
      const length = Math.hypot(b[0] - a[0], b[1] - a[1]) * scale
      for (; next <= length && out.length * EVERY <= reach; next += EVERY)
        out.push([a[0] + ((b[0] - a[0]) * next) / length, a[1] + ((b[1] - a[1]) * next) / length])
      next -= length
    }
    from = run.path
    last = 1
  }
  if (!along.length) return null
  const whole = out.length * EVERY <= reach
  // Its last way's end, where another deck may begin.
  if (whole) out.push(from[from.length - 1])
  return { points: out, ways: along, whole }
}

/**
 * Heights of the road from a deck's end at `top` to another's at `meets`:
 * straight where they are near, else down from the one and up to the other as
 * each road comes down by itself, the higher of both. A row that ends short of
 * the other's is left as it is, the ground being the road's between them.
 */
export function betweenDecks(top: number, meets: number, ground: number[], d: number[], from: From = {}, back: From = {}): number[] | null {
  const n = ground.length
  const total = d[n - 1]
  if (total <= BETWEEN) return approachHeights(top, ground, d, { meets })
  const down = approachHeights(top, ground, d, from)
  const up = approachHeights(meets, [...ground].reverse(), d.map(s => total - s).reverse(), back)
  if (!down || !up || down.length + up.length <= n) return down
  up.reverse()
  const g = steady(ground, d)
  const at = (z: number[], i: number) => z[i] ?? -Infinity
  const line = d.map((_, i) => Math.max(at(down, i), at(up, i - (n - up.length)), g[i]))
  // Coming down from both it is on the ground nowhere: one structure, or one lost bank, from deck to deck.
  const straight = d.map(s => top + ((meets - top) * s) / total)
  const over = (z: number[]) => z.every((v, i) => i === 0 || i === n - 1 || v - ground[i] > OVER)
  return [top, ...(over(line) && over(straight) ? straight : line).slice(1, -1), meets]
}

/** Steepest a path comes down from a deck's end: 1 in 12, as a ramp for wheelchairs. */
const WALKED = 1 / 12

/**
 * Heights of the path from a deck's end at `top` down to `ground`, read `d`
 * metres from that end, as far as where it is on it. Null where the deck ends
 * on the ground, where the path does not come down within `room` metres, and
 * where the ground comes back up to the deck past that: then it is the bank
 * that the terrain has lost, and the path does not go down to the water.
 */
export function walkedDown(top: number, ground: number[], d: number[], room = Infinity): number[] | null {
  const g = steady(ground, d)
  if (top - g[0] <= OVER) return null
  const at = d.findIndex((s, i) => i > 0 && top - WALKED * s <= g[i])
  if (at < 0 || d[at] > room || g.slice(at).some(z => z > top - OVER)) return null
  return d.slice(0, at + 1).map(s => top + ((g[at] - top) * s) / d[at])
}

/** What is known of a road coming down from a deck: where it lands, and the metres to the next junction. */
export type From = { land?: Pick<Landing, 'height' | 'run'> | null; room?: number }

/**
 * Heights of the road from a deck's end at `top` over `ground`, read `d`
 * metres from that end: straight to where it is known to land, or to the
 * deck it ends at (`meets`); else down to the ground, by `room` metres where a
 * junction lies there. Null where the road is on the ground all along.
 */
export function approachHeights(top: number, ground: number[], d: number[], { land, meets, room = Infinity }: { land?: Pick<Landing, 'height' | 'run'> | null; meets?: number | null; room?: number } = {}): number[] | null {
  const n = ground.length
  const g = steady(ground, d)
  const total = d[n - 1]
  let line: number[]
  if (meets != null && total <= BETWEEN) {
    line = d.map(s => top + ((meets - top) * s) / (total || 1))
    // Ground standing over the line between them is a road over a rise, not a hole.
    if (line.some((z, i) => i > 0 && i < n - 1 && g[i] - z > OVER)) return null
  } else if (land && land.run <= total) {
    const at = Math.min(n - 1, Math.round(land.run / EVERY))
    const off = land.height - g[at]
    line = d.map((s, i) => (i <= at ? top + ((land.height - top) * s) / land.run : Math.max(g[i], g[i] + off * Math.max(0, 1 - (s - land.run) / (2 * EASE)))))
  } else {
    const grade = Math.min(DOWN.steepest, Math.max(DOWN.grade, (top - g[Math.min(n - 1, Math.floor(room / EVERY))]) / Math.max(room, EVERY)))
    line = d.map((s, i) => Math.max(g[i], top - grade * s))
  }
  // The terrain as it is, not steadied: a hollow of a few metres right at the deck's end is what the road needs its heights for, as is the end alone.
  let hollow = 0
  while (hollow < n && line[hollow] - ground[hollow] > OVER) hollow++
  const over = line.some((z, i) => i > hollow && z - g[i] > OVER) || hollow * EVERY > HOLLOW
  if (!hollow && !over) return null
  if (meets != null && total <= BETWEEN) return line
  const eased = smooth(line, d, g.map((z, i) => (i ? z : -Infinity)))
  // Over the hollow alone it ends just past it, not where the ground is last a little uneven.
  const last = over ? eased.reduce((k, z, i) => (z - g[i] > ON || i < hollow ? i : k), 0) : hollow - 1
  return eased.slice(0, Math.min(n, last + 1 + EASE / EVERY))
}
