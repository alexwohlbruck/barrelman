/** Which points of a road lie under a way above it, found through a grid over those ways' segments. */
import { metresPerUnit, type Point } from '../bridge-mesh/decks'

/** A way off the ground: its layer, the metres from its centreline to its edge, and its line. */
export type Above = { layer: number; half: number; points: Point[] }

/** Metres a side of the cells segments are indexed in. */
const INDEX_CELL = 50
const key = (cx: number, cy: number) => cx * 0x4000000 + cy

/**
 * Whether a point on `layer` lies within `reach` metres of the edge of any way
 * of `above` on a higher one.
 */
export function overhead(above: Above[], reach: number): (p: Point, layer: number) => boolean {
  const first = above.find(a => a.points.length)?.points[0]
  if (!first) return () => false
  const cell = INDEX_CELL / metresPerUnit(first[1])
  const widest = Math.max(...above.map(a => a.half))
  const segments: Array<{ a: Point; b: Point; way: Above }> = []
  const cells = new Map<number, number[]>()
  for (const way of above)
    for (let i = 1; i < way.points.length; i++) {
      const [a, b] = [way.points[i - 1], way.points[i]]
      const index = segments.push({ a, b, way }) - 1
      for (let cx = Math.floor(Math.min(a[0], b[0]) / cell); cx <= Math.floor(Math.max(a[0], b[0]) / cell); cx++)
        for (let cy = Math.floor(Math.min(a[1], b[1]) / cell); cy <= Math.floor(Math.max(a[1], b[1]) / cell); cy++) {
          const list = cells.get(key(cx, cy))
          if (list) list.push(index)
          else cells.set(key(cx, cy), [index])
        }
    }
  return ([x, y], layer) => {
    const unit = metresPerUnit(y)
    // Every segment in reach has its nearest point, so a cell it is indexed in, within the widest way's reach.
    const far = (widest + reach) / unit
    for (let cx = Math.floor((x - far) / cell); cx <= Math.floor((x + far) / cell); cx++)
      for (let cy = Math.floor((y - far) / cell); cy <= Math.floor((y + far) / cell); cy++)
        for (const index of cells.get(key(cx, cy)) ?? []) {
          const { a, b, way } = segments[index]
          if (way.layer <= layer) continue
          const [ex, ey] = [b[0] - a[0], b[1] - a[1]]
          const length2 = ex * ex + ey * ey
          const t = length2 ? Math.max(0, Math.min(1, ((x - a[0]) * ex + (y - a[1]) * ey) / length2)) : 0
          if (Math.hypot(a[0] + ex * t - x, a[1] + ey * t - y) < (way.half + reach) / unit) return true
        }
    return false
  }
}
