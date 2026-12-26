/**
 * How deep the water over a tunnel is likely to be. No open map of the depths
 * covers every river and harbour, so it is taken from the distance to the
 * nearest shore: a bed falling off evenly, down to the depth of a ship channel.
 */
import { metresPerUnit, type Point } from '../bridge-mesh/decks'
import type { WaterDepth } from './bores'

/** Metres a bed falls for each metre from the shore, and the most it is taken to. */
const FALL = 0.12
export const DEEPEST = 15
/** Metres from the shore beyond which the depth no longer changes. */
export const REACH = DEEPEST / FALL

/**
 * `waters` are areas of water as rings, with no two sharing an edge; `coasts`
 * are coastlines, the sea on their right as OSM draws them.
 */
export function waterDepth(waters: Point[][][], coasts: Point[][]): WaterDepth {
  const areas = waters.map(rings => {
    const xs = rings[0].map(p => p[0]), ys = rings[0].map(p => p[1])
    const least = (v: number[]) => v.reduce((a, b) => Math.min(a, b), Infinity)
    const most = (v: number[]) => v.reduce((a, b) => Math.max(a, b), -Infinity)
    return { rings, box: [least(xs), least(ys), most(xs), most(ys)] }
  })
  const memo = new Map<string, number>()
  const depthAt = (p: Point): number => {
    const unit = metresPerUnit(p[1])
    let depth = 0
    for (const { rings, box } of areas) {
      if (p[0] < box[0] || p[1] < box[1] || p[0] > box[2] || p[1] > box[3] || !inside(p, rings)) continue
      depth = Math.max(depth, Math.min(...rings.map(r => nearest(p, r, unit).metres)) * FALL)
    }
    let shore = { metres: Infinity, side: 0, off: 0 }
    for (const c of coasts) {
      const n = nearest(p, c, unit)
      // At a corner both its lines are as near; the one the point lies further off to the side of tells which side.
      if (n.metres < shore.metres - 0.01 || (n.metres < shore.metres + 0.01 && n.off > shore.off)) shore = n
    }
    if (shore.side > 0 && Number.isFinite(shore.metres)) depth = Math.max(depth, shore.metres * FALL)
    return Math.min(DEEPEST, depth)
  }
  return p => {
    const key = p.join()
    const known = memo.get(key)
    if (known !== undefined) return known
    const depth = depthAt(p)
    memo.set(key, depth)
    return depth
  }
}

function inside(p: Point, rings: Point[][]): boolean {
  let within = false
  for (const r of rings) for (let i = 0, j = r.length - 1; i < r.length; j = i++)
    if (r[i][1] > p[1] !== r[j][1] > p[1] && p[0] < ((r[j][0] - r[i][0]) * (p[1] - r[i][1])) / (r[j][1] - r[i][1]) + r[i][0]) within = !within
  return within
}

/** The nearest place on a line: metres to it, and the side the point lies on, 1 to the right running along on the map. */
function nearest(p: Point, line: Point[], unit: number): { metres: number; side: number; off: number } {
  let best = { metres: Infinity, side: 0, off: 0 }
  for (let i = 1; i < line.length; i++) {
    const [a, b] = [line[i - 1], line[i]]
    const [dx, dy] = [b[0] - a[0], b[1] - a[1]]
    const length = Math.hypot(dx, dy)
    if (!length) continue
    const t = Math.max(0, Math.min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / length ** 2))
    const metres = Math.hypot(a[0] + dx * t - p[0], a[1] + dy * t - p[1]) * unit
    // Mercator's y runs south, so a positive cross product is to the right.
    const cross = ((dx * (p[1] - a[1]) - dy * (p[0] - a[0])) / length) * unit
    if (metres < best.metres - 0.01 || (metres < best.metres + 0.01 && Math.abs(cross) > best.off)) best = { metres, side: Math.sign(cross), off: Math.abs(cross) }
  }
  return best
}
