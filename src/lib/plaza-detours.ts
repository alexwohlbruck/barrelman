/**
 * Routed through a plaza, a trace's points are places the route has to visit.
 * One a few metres off can snap to a path beside the right one that has no
 * link to it, such as a footway under a bridge ramp, and the route goes there
 * and back the long way round. These find the points to blame and tell whether
 * the route without them follows the trace as well. Points are [lon, lat].
 */

/** A leg this many times as long as the trace there went the long way round. */
const DETOUR = 3
/** Once one leg has, the points beside legs this many times too long are left out. */
const SUSPECT = 1.5
const SAMPLE_METERS = 10
const METERS_PER_DEGREE = 111_320

type Points = number[][]

/** Offset from `p` to `q` in metres, east and north. */
function offset(p: number[], q: number[]): [number, number] {
  return [(q[0] - p[0]) * METERS_PER_DEGREE * Math.cos((p[1] * Math.PI) / 180), (q[1] - p[1]) * METERS_PER_DEGREE]
}

/**
 * The waypoints worth keeping, given the routed length of each leg between
 * them, or null when no leg is a detour or none can be left out. `spacing` is
 * how far apart waypoints are meant to be; shorter legs count as that long.
 */
export function withoutDetours(waypoints: Points, legs: number[], spacing: number): Points | null {
  if (legs.length !== waypoints.length - 1) return null
  const over = legs.map((routed, i) => routed / Math.max(spacing, Math.hypot(...offset(waypoints[i], waypoints[i + 1]))))
  if (!over.some(o => o > DETOUR)) return null
  const last = waypoints.length - 1
  const kept = waypoints.filter((_, i) => i === 0 || i === last || (over[i - 1] <= SUSPECT && over[i] <= SUSPECT))
  return kept.length < waypoints.length ? kept : null
}

/** The farthest any part of `line` lies from `other`, in metres. */
export function strays(line: Points, other: Points): number {
  let farthest = 0
  const check = (p: number[]) => {
    let nearest = Infinity
    let [ax, ay] = offset(p, other[0])
    for (let i = 0; i < other.length; i++) {
      const [bx, by] = offset(p, other[i])
      const ex = bx - ax, ey = by - ay, length = ex * ex + ey * ey
      const t = length ? Math.max(0, Math.min(1, -(ax * ex + ay * ey) / length)) : 0
      nearest = Math.min(nearest, (ax + t * ex) ** 2 + (ay + t * ey) ** 2)
      ax = bx; ay = by
    }
    farthest = Math.max(farthest, nearest)
  }
  check(line[0])
  for (let i = 1; i < line.length; i++) {
    const a = line[i - 1], b = line[i]
    const steps = Math.max(1, Math.ceil(Math.hypot(...offset(a, b)) / SAMPLE_METERS))
    for (let k = 1; k <= steps; k++) check([a[0] + ((b[0] - a[0]) * k) / steps, a[1] + ((b[1] - a[1]) * k) / steps])
  }
  return Math.sqrt(farthest)
}

/**
 * Whether `next` follows the trace no worse than `before`: it strays no
 * farther from it, and leaves no part of it out by more than `reach` metres
 * unless `before` did too.
 */
export function followsAsWell(trace: Points, before: Points, next: Points, reach: number): boolean {
  const offBefore = strays(before, trace), missedBefore = strays(trace, before)
  const missed = strays(trace, next)
  return Math.max(strays(next, trace), missed) <= Math.max(offBefore, missedBefore) && missed <= Math.max(missedBefore, reach)
}
