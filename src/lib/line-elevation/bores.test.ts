import { describe, expect, test } from 'bun:test'
import { metresPerUnit, type Point } from '../bridge-mesh/decks'
import { pathStructures, type Carrier, type PathLine, type TaggedStretch } from '../route-structures/profile'
import { boreLines, boreSource, withGroundPoints, type BorePiece, type CutLine } from './bores'

const O: Point = [0.25, 0.4]
const U = metresPerUnit(O[1])
const at = (x: number, y = 0): Point => [O[0] + x / U, O[1] + y / U]
const metres = (p: Point) => (p[0] - O[0]) * U

// Ground at 100 m; the road goes down from 0 to its portal at 60, runs at 94 to 91 m and comes out from 860 to 900.
const pieces: BorePiece[] = [
  { way: 7, piece: 1, kind: 'road', half: 4, floor: [92, 91, 94], starts: false, ends: true, points: [at(460), at(700), at(860)] },
  { way: 7, piece: 0, kind: 'road', half: 4, floor: [94, 92], starts: true, ends: false, points: [at(60), at(460)] },
]
const cuts: CutLine[] = [
  { kind: 'road', open: 1, at: 3, floor: [100, 100, 97, 94, 94], points: [at(-3), at(0), at(30), at(60), at(63)] },
  { kind: 'road', open: 0, at: 2, floor: [100, 97, 94, 94], points: [at(900), at(880), at(860), at(857)] },
]
const carrier = (ground: (p: Point) => number = () => 100, open = cuts): Carrier => {
  const [line] = boreLines(pieces, open)
  const source = boreSource({ ...line, ...withGroundPoints(line) }, ground, -8)
  return { ...source, kind: 'tunnel', source: 'estimated' }
}
const path: PathLine = { points: [at(-200), at(1100)], distances: [0, 1300] }
/** The path's height wherever a structure gives one. */
const heights = (tagged: TaggedStretch[], carriers = [carrier()], along = path) => pathStructures(along, tagged, carriers).flatMap(s => s.profile ?? [])
const tunnel = (from: number, to: number): TaggedStretch => ({ startDistance: from + 200, endDistance: to + 200, kind: 'tunnel', layer: -1, way: 7 })
const steepest = (p: Array<[number, number | null, number | null]>) => Math.max(...p.slice(1).map((q, i) => (q[0] - p[i][0] < 0.05 ? Math.abs(q[1]! - p[i][1]!) * 1000 : Math.abs(q[1]! - p[i][1]!) / (q[0] - p[i][0]))))

describe('boreLines', () => {
  test('runs down one cut, through every piece in order, and up the other', () => {
    const [line] = boreLines(pieces, cuts)
    expect(line.points.map(p => Math.round(metres(p)))).toEqual([0, 30, 60, 460, 700, 860, 880, 900])
    expect(line.heights).toEqual([100, 97, 94, 92, 91, 94, 97, 100])
  })

  test('takes no cut of another kind or at another height', () => {
    expect(boreLines(pieces, cuts.map(c => ({ ...c, kind: 'rail' as const })))[0].points).toHaveLength(4)
    expect(boreLines(pieces, cuts.map(c => ({ ...c, floor: c.floor.map(h => h + 1) })))[0].points).toHaveLength(4)
  })
})

describe('boreSource', () => {
  test('is never over the ground', () => {
    const [line] = boreLines(pieces, cuts)
    expect(boreSource(line, () => 93, -8).lifts).toEqual([0, 0, 0, -1, -2, 0, 0, 0])
  })

  test('lies at its usual depth where nothing is known of the ground', () => {
    const [line] = boreLines(pieces, [])
    expect(boreSource(line, () => NaN, -8).lifts.every(l => l === -8)).toBe(true)
  })

  test('without terrain is on the ground at the open end of a cut, and at its usual depth or deeper inside', () => {
    for (const open of [cuts, [cuts[0]]]) {
      const { points, lifts } = carrier(() => NaN, open)
      expect(lifts[0]).toBe(0)
      if (open.length === 2) expect(lifts.at(-1)).toBe(0)
      else expect(lifts.at(-1)).toBe(-8)
      points.forEach((p, i) => { if (metres(p) > 200 && metres(p) < 700) expect(lifts[i]).toBeLessThanOrEqual(-7.9) })
    }
  })

  test('has no step where the terrain is known for a part only', () => {
    const { points, lifts } = carrier(p => (metres(p) < 300 ? 100 : NaN))
    lifts.slice(1).forEach((l, i) => expect(Math.abs(l - lifts[i])).toBeLessThan(0.16 * (metres(points[i + 1]) - metres(points[i]))))
    expect(lifts.at(-1)).toBe(0)
  })
})

describe('a path through the tunnel', () => {
  // The tunnel is mapped from its portals, from a little inside them, and from a little outside.
  for (const [from, to] of [[60, 860], [72, 850], [50, 872]])
    test(`mapped from ${from} to ${to} leaves and meets the ground without a step`, () => {
      const p = heights([tunnel(from, to)])
      // Read every 6 m, so it is on the ground within that of the cuts' ends.
      expect(p[0].slice(1)).toEqual([100, 0])
      expect(p.at(-1)!.slice(1)).toEqual([100, 0])
      expect(Math.abs(p[0][0] - 200)).toBeLessThanOrEqual(6)
      expect(Math.abs(p.at(-1)![0] - 1100)).toBeLessThanOrEqual(6)
      expect(steepest(p)).toBeLessThan(0.16)
      expect(Math.min(...p.map(q => q[1]!))).toBeCloseTo(91, 1)
    })

  test('leaves and meets the ground without a step where the terrain could not be read', () => {
    const all = pathStructures(path, [tunnel(60, 860)], [carrier(() => NaN)])
    const p = all.flatMap(s => s.profile ?? [])
    expect(p[0].slice(1)).toEqual([100, 0])
    expect(p.at(-1)!.slice(1)).toEqual([100, 0])
    // Nothing is eased past the cuts: the path is on the ground from there on.
    expect(p[0][0]).toBeGreaterThanOrEqual(194)
    expect(p.at(-1)![0]).toBeLessThanOrEqual(1106)
    expect(steepest(p)).toBeLessThan(0.16)
    expect(steepest(p.map(([d, , above]) => [d, above, above]))).toBeLessThan(0.16)
  })

  test('has the same heights the other way round', () => {
    const back: PathLine = { points: [at(1100), at(-200)], distances: [0, 1300] }
    const there = heights([tunnel(60, 860)])
    const here = heights([{ ...tunnel(60, 860), startDistance: 240, endDistance: 1040 }], [carrier()], back)
    expect(here.map(([d, h]) => [Math.round(1300 - d), h]).reverse()).toEqual(there.map(([d, h]) => [Math.round(d), h]))
  })

  test('that turns off at the mouth leaves the cut there and eases to the ground', () => {
    const turning: PathLine = { points: [at(500), at(870), at(870, 200)], distances: [0, 370, 570] }
    const all = pathStructures(turning, [{ startDistance: 0, endDistance: 360, kind: 'tunnel', layer: -1, way: 7 }], [carrier()])
    const p = all.flatMap(s => s.profile ?? [])
    expect(p.at(-1)![2]).toBeCloseTo(0, 5)
    expect(all.filter(s => s.kind === 'ground').length).toBeGreaterThan(0)
  })

  test('starting in the cut starts at its floor', () => {
    const p = heights([{ ...tunnel(60, 860), startDistance: 30, endDistance: 830 }], [carrier()], { points: [at(30), at(1100)], distances: [0, 1070] })
    expect(p[0].slice(0, 2)).toEqual([0, 97])
  })
})
