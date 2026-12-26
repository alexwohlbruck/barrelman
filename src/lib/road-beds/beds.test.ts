import { describe, expect, it } from 'bun:test'
import { metresPerUnit, type Point } from '../bridge-mesh/decks'
import { BED, beds, joined, thinned, type BedRoad } from './beds'

const y0 = 0.376
const M = 1 / metresPerUnit(y0)
const x = (m: number) => 0.2945 + m * M
const along = (p: Point) => (p[0] - 0.2945) / M
// Ground by metres along (x) and across (y) the road.
const ground = (f: (along: number, across: number) => number) => ([px, py]: Point) => f((px - 0.2945) / M, (py - y0) / M)
const way = (id: number, from: number, to: number, over: Partial<BedRoad['ways'][number]> = {}): BedRoad['ways'][number] =>
  ({ id, points: [[x(from), y0], [x(to), y0]], half: 8, pins: [null, null], under: false, ...over })
const road = (...ways: BedRoad['ways']): BedRoad => ({ ways })

describe('road beds', () => {
  it('leaves a road on level ground alone', () => {
    expect(beds(road(way(1, 0, 200)), ground(() => 10))).toEqual([])
  })

  it('fills a road on an embankment whose sides fall away up to its height, past the stretch by its pad', () => {
    const embankment = ground((a, across) => (a > 80 && a < 120 && Math.abs(across) > 4 ? 6 : 10))
    const [bed, ...rest] = beds(road(way(1, 0, 200)), embankment)
    expect(rest).toEqual([])
    expect(along(bed.points[0])).toBeCloseTo(80 - BED.pad, -1)
    expect(along(bed.points.at(-1)!)).toBeCloseTo(120 + BED.pad, -1)
    expect(bed.floor.every(h => h === 10)).toBe(true)
    expect(bed.level).toBe(false)
  })

  it('takes the centreline\'s height, smoothed, along a road climbing across a hillside', () => {
    const [bed] = beds(road(way(1, 0, 100, { half: 6 })), ground((a, across) => a * 0.05 + across * 0.3))
    expect(bed.floor[0]).toBeCloseTo(0, 0)
    expect(bed.floor.at(-1)).toBeCloseTo(5, 0)
  })

  it('carries a covered stretch straight between the road either side, not down a hollow in the terrain under its cover', () => {
    const hollow = ground(a => (a > 100 && a < 160 ? 6 : 10 + a * 0.01))
    const found = beds(road(way(1, 0, 100), way(2, 100, 160, { under: true }), way(3, 160, 260)), hollow)
    const covered = found.find(b => b.way === 2)!
    expect(covered.level).toBe(true)
    for (const [k, p] of covered.points.entries()) expect(covered.floor[k]).toBeCloseTo(10 + along(p) * 0.01, 0)
    // Its beds on the ways either side meet it where the ways do.
    const before = found.find(b => b.way === 1)!
    expect(before.points.at(-1)).toEqual(covered.points[0])
    expect(before.floor.at(-1)).toBeCloseTo(covered.floor[0], 5)
  })

  it('lowers a road under a higher one to the heights OSM gives its nodes', () => {
    // The terrain takes the deck overhead for ground: 16 m, where the road runs at 12 m and 13 m.
    const stacked = ground(() => 16)
    const [bed] = beds(road(way(1, 0, 100, { under: true, pins: [12, 13] })), stacked)
    expect(bed.level).toBe(true)
    expect(bed.floor[0]).toBe(12)
    expect(bed.floor.at(-1)).toBe(13)
    expect(bed.floor[Math.round(bed.floor.length / 2)]).toBeCloseTo(12.5, 0)
  })

  it('runs an even bed on past a structure that shows in the terrain, at the road\'s own height', () => {
    // A railway bridge read as ground 5 m up, its banks running out either side, over a road falling 2 %.
    const falls = (a: number) => 30 - a * 0.02
    const hump = ground(a => falls(a) + (Math.abs(a - 200) < 10 ? 5 : 0))
    const [bed, ...rest] = beds(road(way(1, 0, 400, { half: 5, under: p => Math.abs(along(p) - 200) < 12 })), hump)
    expect(rest).toEqual([])
    expect(bed.level).toBe(true)
    expect(along(bed.points[0])).toBeCloseTo(188 - BED.run, -1)
    expect(along(bed.points.at(-1)!)).toBeCloseTo(212 + BED.run, -1)
    for (const [k, p] of bed.points.entries()) expect(Math.abs(bed.floor[k] - falls(along(p)))).toBeLessThan(0.1)
  })

  it('beds a road under a structure though the terrain there reads level, so a map with coarse ground keeps its banks off it', () => {
    const [bed] = beds(road(way(1, 0, 400, { under: p => Math.abs(along(p) - 200) < 12 })), ground(() => 10))
    expect(bed.level).toBe(true)
    expect(bed.floor.every(h => Math.abs(h - 10) < 1e-9)).toBe(true)
  })

  it('takes a short stretch between two structures for theirs where it lies off the road', () => {
    const between = (h: number) => ground(a => (a > 190 && a < 210 ? h : 10))
    const under = (p: Point) => Math.abs(Math.abs(along(p) - 200) - 25) < 15
    const middle = (h: number) => {
      const [bed] = beds(road(way(1, 0, 400, { under })), between(h))
      return bed.floor[bed.points.findIndex(p => Math.abs(along(p) - 200) < BED.step)]
    }
    expect(middle(14)).toBeCloseTo(10, 5)
    expect(middle(10.5)).toBeGreaterThan(10.3)
  })

  it('beds a narrow way under a structure alone, as far past it as it says', () => {
    const lean = ground((_, across) => across * 0.5)
    expect(beds(road(way(1, 0, 400, { half: 2, narrow: true })), lean)).toEqual([])
    const [bed] = beds(road(way(1, 0, 400, { half: 2, narrow: true, run: 24, under: p => Math.abs(along(p) - 200) < 12 })), lean)
    expect(along(bed.points[0])).toBeCloseTo(164, -1)
  })

  it('has two roads that cross beneath a structure meet at one height, nearer the one with terrain of its own close by', () => {
    // One runs level at 10 m for 200 m beneath, the other comes in at 12 m with terrain to trust 20 m off.
    const at = ([px, py]: Point) => (Math.abs((py - y0) / M) > 15 ? 12 : 10)
    const meet: Point = [x(200), y0]
    const long = road({ ...way(1, 0, 400), points: [[x(0), y0], meet, [x(400), y0]], pins: [null, null, null], under: p => Math.abs(along(p) - 200) < 100 })
    const cross = road({ id: 2, points: [[x(200), y0 - 80 * M], meet, [x(200), y0 + 80 * M]], half: 4, pins: [null, null, null], under: p => Math.abs(p[1] - y0) < 20 * M })
    const found = joined([long, cross], at).flatMap(r => beds(r, at))
    const heights = found.map(b => b.floor[b.points.findIndex(p => p[0] === meet[0] && p[1] === meet[1])])
    expect(heights.length).toBe(2)
    expect(heights[0]).toBeCloseTo(heights[1], 9)
    expect(heights[0]).toBeGreaterThan(11)
    expect(heights[0]).toBeLessThan(12)
  })

  it('leaves out the samples that say nothing more, keeping bends and changes of slope', () => {
    const at = (m: number, across = 0): Point => [x(m), y0 + across * M]
    const points = Array.from({ length: 41 }, (_, k) => at(k * 4, k > 20 ? (k - 20) * 2 : 0))
    const floor = points.map((_, k) => (k > 10 ? 12 : 10 + k * 0.2))
    const bed = thinned({ way: 1, points, floor, level: true })
    expect(bed.points).toEqual([points[0], points[10], points[20], points[40]])
    expect(bed.floor).toEqual([10, 12, 12, 12])
  })
})
