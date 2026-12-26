import { describe, expect, test } from 'bun:test'
import { along, metresPerUnit, type Point } from '../bridge-mesh/decks'
import { layOut, pieces, solveBores, type BoreWay, type Known, type Mouth } from './bores'

const O: Point = [0.25, 0.4]
const U = metresPerUnit(O[1])
const at = (x: number, y = 0): Point => [O[0] + x / U, O[1] + y / U]
const metres = (p: Point) => (p[0] - O[0]) * U
const road = (id: number, points: Point[], more: Partial<BoreWay> = {}): BoreWay => ({ id, cls: 'primary', brunnel: 'tunnel', layer: -1, points, ...more })
const mouth = (x: number, inward: 1 | -1, floor: number): Mouth =>
  ({ kind: 'road', line: [0, 3, 6, 9].map(d => at(x + inward * d)), floor: [floor, floor, floor, floor], edges: [4, 4] })
const solve = (ways: BoreWay[], mouths: Mouth[], known: Partial<Known> = {}) => solveBores(layOut(ways, mouths), { ground: () => 100, ...known })
const steepest = (b: { points: Point[]; floor: number[] }) => {
  const d = along(b.points)
  return Math.max(...b.floor.slice(1).map((h, i) => Math.abs(h - b.floor[i]) / (d[i + 1] - d[i])))
}

describe('solveBores', () => {
  const ends = [mouth(0, 1, 50), mouth(1000, -1, 40)]

  test('runs straight from cut to cut, at the very height of each', () => {
    const [b] = solve([road(1, [at(0), at(1000)])], ends)
    expect(b.open).toEqual([true, true])
    expect(b.floor[0]).toBe(50)
    expect(b.floor.at(-1)).toBe(40)
    b.points.forEach((p, i) => expect(b.floor[i]).toBeCloseTo(50 - metres(p) / 100, 1))
  })

  test('starts at the portal where the cut opens inside or outside the mapped end', () => {
    const [b] = solve([road(1, [at(-4), at(1006)])], [mouth(0, 1, 50), mouth(1000, -1, 40)])
    expect(metres(b.points[0])).toBeCloseTo(0, 1)
    expect(metres(b.points.at(-1)!)).toBeCloseTo(1000, 1)
  })

  test('is one line through the ways it is mapped in', () => {
    const [a, b] = solve([road(1, [at(0), at(400)]), road(2, [at(400), at(1000)])], ends)
    expect(a.floor.at(-1)).toBe(b.floor[0])
    expect(a.floor.at(-1)).toBeCloseTo(46, 1)
    expect([a.open, b.open]).toEqual([[true, false], [false, true]])
  })

  test('goes under a river, no steeper than a road climbs', () => {
    const river = (p: Point) => (metres(p) > 400 && metres(p) < 600 ? 10 : 0)
    const [b] = solve([road(1, [at(0), at(1000)])], ends, { ground: () => 58, water: river })
    const least = Math.min(...b.floor)
    expect(least).toBeLessThan(58 - 10 - 3 - b.headroom)
    expect(steepest(b)).toBeLessThan(0.066)
    expect(b.floor[0]).toBe(50)
  })

  test('takes no notice of a pit one point wide', () => {
    const flat = { ground: () => 58 }
    const pit = { ground: (p: Point) => (Math.abs(metres(p) - 500) < 4 ? 40 : 58) }
    expect(solve([road(1, [at(0), at(1000)])], ends, pit)[0].floor).toEqual(solve([road(1, [at(0), at(1000)])], ends, flat)[0].floor)
  })

  test('leaves room under a tunnel on a higher layer', () => {
    const upper = road(1, [at(0), at(1000)])
    const lower = road(2, [at(500, -600), at(500, 600)], { layer: -2 })
    const [u, l] = solve([upper, lower], ends)
    const mid = (b: typeof u) => b.floor[Math.floor(b.floor.length / 2)]
    expect(mid(u) - mid(l)).toBeGreaterThan(l.headroom)
  })

  test('holds a height tagged inside it, but not one of the street above', () => {
    const tagged = (h: number) => ({ known: (p: Point) => (Math.abs(metres(p) - 500) < 1 ? h : undefined) })
    const way = road(1, [at(0), at(500), at(1000)])
    const middle = (h: number) => {
      const [b] = solve([way], ends, tagged(h))
      return b.floor[b.points.findIndex(p => Math.abs(metres(p) - 500) < 1)]
    }
    expect(middle(30)).toBeLessThan(32)
    expect(middle(100)).toBeCloseTo(45, 1)
  })

  test('meets the open road where there is no cut, and lies deep where no mouth is known', () => {
    const way = road(1, [at(0), at(1000)])
    const [b] = solve([way], [], { ground: () => 100, open: p => metres(p) < 1 })
    expect(b.floor[0]).toBe(100)
    expect(b.open).toEqual([true, false])
    const [deep] = solve([way], [])
    expect(deep.floor.every(h => h < 95)).toBe(true)
  })

  test('stays out of passages under buildings and of what has no terrain', () => {
    expect(solve([road(1, [at(0), at(50)], { layer: 0 })], [])).toEqual([])
    expect(solve([road(1, [at(0), at(50)])], [], { ground: () => NaN })).toEqual([])
  })
})

describe('width', () => {
  const half = (more: Partial<BoreWay>) => solve([road(1, [at(0), at(1000)], more)], [])[0].half
  test('comes from the tag, unless it is that of both carriageways', () => {
    expect(half({ width: 9, lanes: 2 })).toBe(4.5)
    expect(half({ width: 30, lanes: 2 })).toBeCloseTo(3.6)
    expect(half({ lanes: 4 })).toBeCloseTo(7.2)
  })
})

describe('pieces', () => {
  test('hold every height within 5 cm and join up', () => {
    const [b] = solve([road(1, [at(0), at(1400)])], [mouth(0, 1, 50), mouth(1400, -1, 50)], { ground: () => 58, water: p => (metres(p) > 500 && metres(p) < 800 ? 12 : 0) })
    const out = pieces(b)
    expect(out).toHaveLength(3)
    expect(out.map(p => p.open)).toEqual([[true, false], [false, false], [false, true]])
    for (const [i, p] of out.slice(1).entries()) {
      expect(p.points[0]).toEqual(out[i].points.at(-1)!)
      expect(p.floor[0]).toBe(out[i].floor.at(-1)!)
    }
    const all = out.flatMap((p, i) => p.points.slice(i ? 1 : 0).map((q, k) => [metres(q), p.floor[k + (i ? 1 : 0)]]))
    expect(all.length).toBeLessThan(b.points.length)
    b.points.forEach((p, i) => {
      const k = Math.max(1, all.findIndex(([x]) => x >= metres(p) - 1e-6))
      const [[x0, h0], [x1, h1]] = [all[k - 1], all[k]]
      expect(Math.abs(h0 + ((h1 - h0) * (metres(p) - x0)) / (x1 - x0) - b.floor[i])).toBeLessThan(0.051)
    })
  })
})
