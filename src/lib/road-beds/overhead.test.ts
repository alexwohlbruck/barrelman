import { describe, expect, it } from 'bun:test'
import { metresPerUnit, type Point } from '../bridge-mesh/decks'
import { overhead, type Above } from './overhead'

const REACH = 5

/** Every segment of every higher way tested against the point: what the grid has to agree with. */
function scanned(above: Above[], [x, y]: Point, layer: number): boolean {
  return above.filter(a => a.layer > layer).some(({ points, half }) => {
    const reach = (half + REACH) / metresPerUnit(y)
    for (let i = 1; i < points.length; i++) {
      const [a, b] = [points[i - 1], points[i]]
      const [ex, ey] = [b[0] - a[0], b[1] - a[1]]
      const length2 = ex * ex + ey * ey
      const along = length2 ? ((x - a[0]) * ex + (y - a[1]) * ey) / length2 : 0
      // These ways share no ends, so each lands at both of its own.
      if ((i === 1 && along < 0) || (i === points.length - 1 && along > 1)) continue
      const t = Math.max(0, Math.min(1, along))
      if (Math.hypot(a[0] + ex * t - x, a[1] + ey * t - y) < reach) return true
    }
    return false
  })
}

function seeded(seed: number) {
  return () => {
    seed = (seed * 1664525 + 1013904223) >>> 0
    return seed / 2 ** 32
  }
}

const [X, Y] = [0.2945, 0.376]
const M = 1 / metresPerUnit(Y)

/** A city's worth of ramps and viaducts in three kilometres square: winding lines of short and long segments. */
function denseCell(random: () => number, ways: number): Above[] {
  return Array.from({ length: ways }, () => {
    let [x, y] = [X + random() * 3000 * M, Y + random() * 3000 * M]
    let heading = random() * Math.PI * 2
    const points: Point[] = [[x, y]]
    for (let k = 0, n = 2 + Math.floor(random() * 30); k < n; k++) {
      heading += (random() - 0.5) * 0.8
      const step = random() < 0.1 ? 400 * random() : random() < 0.1 ? 0 : 2 + 30 * random()
      x += Math.cos(heading) * step * M
      y += Math.sin(heading) * step * M
      points.push([x, y])
    }
    return { layer: 1 + Math.floor(random() * 3), half: 2 + random() * 28, points }
  })
}

describe('overhead', () => {
  it('agrees with a scan of every segment at every point of a dense cell', () => {
    const random = seeded(7)
    const above = denseCell(random, 150)
    const under = overhead(above, REACH)
    let hits = 0
    for (let k = 0; k < 4000; k++) {
      const p: Point = [X + (random() * 3400 - 200) * M, Y + (random() * 3400 - 200) * M]
      const layer = Math.floor(random() * 4) - 1
      const expected = scanned(above, p, layer)
      if (under(p, layer) !== expected) throw new Error(`point ${p} on layer ${layer}: expected ${expected}`)
      hits += Number(expected)
    }
    expect(hits).toBeGreaterThan(400)
    expect(hits).toBeLessThan(3600)
  })

  it('agrees along the ways themselves, where a point sits at the edge of their reach', () => {
    const random = seeded(11)
    const above = denseCell(random, 60)
    const under = overhead(above, REACH)
    for (const { points, half } of above)
      for (const [x, y] of points)
        for (const off of [half + REACH - 0.001, half + REACH, half + REACH + 0.001]) {
          const p: Point = [x + off * M, y]
          expect(under(p, 0)).toBe(scanned(above, p, 0))
        }
  })

  it('finds nothing above a road with no ways over it', () => {
    expect(overhead([], REACH)([X, Y], 0)).toBe(false)
    expect(overhead([{ layer: 1, half: 5, points: [[X, Y], [X + 100 * M, Y]] }], REACH)([X + 50 * M, Y], 1)).toBe(false)
  })

  it('does not reach past the end a bridge lands at, but does past one the next span carries on from', () => {
    const at = (m: number, across = 0): Point => [X + m * M, Y + across * M]
    const spans: Above[] = [{ layer: 1, half: 4, points: [at(0), at(50)] }, { layer: 1, half: 4, points: [at(50), at(100, 20)] }]
    const under = overhead(spans, REACH)
    expect(under(at(-3), 0)).toBe(false)
    expect(under(at(3), 0)).toBe(true)
    expect(under(at(51, -4), 0)).toBe(true)
    expect(overhead(spans.slice(0, 1), REACH)(at(51, -4), 0)).toBe(false)
  })
})
