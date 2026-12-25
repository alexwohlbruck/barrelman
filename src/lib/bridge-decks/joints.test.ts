import { describe, expect, it } from 'bun:test'
import type { Deck } from './build'
import { deckDefects } from './continuity'
import { easeJoints, JOINT_EASE } from './joints'
import { along, mercator, resample, type Point } from './profile'

// Metres east (and north) of a point in San Francisco, as mercator.
const east = (m: number, north = 0): Point => {
  const [lng, lat] = [-122.4 + m / (111320 * Math.cos((37.77 * Math.PI) / 180)), 37.77 + north / 110574]
  return mercator(lng, lat)
}
type D = { points: Point[]; edges: [number, number]; sides?: [number[], number[]]; kind: 'road' | 'rail' | 'path'; layer: number; lanes?: [number, number] }
const deck = (from: number, to: number, edges: [number, number], extra: Partial<D> = {}): D => {
  const points = resample([east(from), east(to)], 6)
  return { points, edges, kind: 'road', layer: 1, ...extra }
}

describe('easeJoints', () => {
  it('meets two decks carrying one road on halfway between their widths, easing back along each', () => {
    // A freeway: a deck shaped to its outline (7.2 m each side) runs on into one at its carriageway (5.4 m).
    const [a, b] = easeJoints([deck(0, 120, [7.2, 7.2]), deck(120, 240, [5.4, 5.4])])
    for (const side of [0, 1] as const) {
      expect(a.sides![side].at(-1)!).toBeCloseTo(6.3, 6)
      expect(b.sides![side][0]).toBeCloseTo(6.3, 6)
      // Back to each deck's own width a JOINT_EASE from the joint, and no step anywhere.
      const [da, db] = [along(a.points), along(b.points)]
      a.sides![side].forEach((v, i) => da.at(-1)! - da[i] >= JOINT_EASE && expect(v).toBeCloseTo(7.2, 6))
      b.sides![side].forEach((v, i) => db[i] >= JOINT_EASE && expect(v).toBeCloseTo(5.4, 6))
      for (const s of [a.sides![side], b.sides![side]]) s.slice(1).forEach((v, i) => expect(Math.abs(v - s[i])).toBeLessThan(0.5))
    }
    expect(a.edges).toEqual([7.2, 7.2])
  })

  it("matches one deck's left to the other's right where the two run head on", () => {
    // B runs west, from 240 back to 120: its right is A's left.
    const b = { ...deck(120, 240, [5.4, 3.4]), points: resample([east(240), east(120)], 6) }
    const [a, eased] = easeJoints([deck(0, 120, [7.4, 3.4]), b])
    // A's left (7.4) meets B's right (3.4) at 5.4; A's right (3.4) meets B's left (5.4) at 4.4.
    expect(a.sides![0].at(-1)!).toBeCloseTo(5.4, 6)
    expect(a.sides![1].at(-1)!).toBeCloseTo(4.4, 6)
    expect(eased.sides![1].at(-1)!).toBeCloseTo(5.4, 6)
    expect(eased.sides![0].at(-1)!).toBeCloseTo(4.4, 6)
  })

  it('eases across a change in layer, as where a road is split into decks', () => {
    const [a] = easeJoints([deck(0, 120, [7.2, 7.2]), deck(120, 240, [5.4, 5.4], { layer: 3 })])
    expect(a.sides![0].at(-1)!).toBeCloseTo(6.3, 6)
  })

  it('leaves a ramp leaving at an angle, a fork and a deck never below its lanes be', () => {
    const main = deck(0, 120, [7.2, 7.2])
    const ramp = { ...deck(0, 0, [5.4, 5.4]), points: resample([east(120), east(200, 60)], 6) }
    expect(easeJoints([main, ramp])[0].sides).toBeUndefined()
    const fork = easeJoints([main, deck(120, 240, [5.4, 5.4]), { ...deck(0, 0, [4, 4]), points: resample([east(120), east(240, 10)], 6) }])
    expect(fork[0].sides).toBeUndefined()
    const [held] = easeJoints([deck(0, 120, [7.2, 7.2], { lanes: [7, 7] }), deck(120, 240, [5.4, 5.4])])
    expect(Math.min(...held.sides![0])).toBeCloseTo(7, 6)
  })
})

describe('deckDefects at joints', () => {
  const built = (id: string, d: D) => {
    const n = d.points.length
    return { id, ...d, sides: d.sides ?? null, grounded: [false, false], heights: new Array(n).fill(20), ground: new Array(n).fill(0), length: along(d.points).at(-1)! } as unknown as Deck
  }

  it('reports a road whose parapets step where one deck carries it on into the next, and not once they are eased', () => {
    const raw = [deck(0, 120, [7.2, 7.2]), deck(120, 240, [5.4, 5.4], { layer: 3 })]
    const widths = (ds: D[]) => deckDefects(ds.map((d, k) => built(`d${k}`, d))).filter(f => f.kind === 'width')
    expect(widths(raw).map(f => f.size)).toEqual([1.8, 1.8])
    expect(widths(easeJoints(raw))).toEqual([])
    // A deck passing over the joint's end at another height is no joint.
    const over = (ds: D[]) => deckDefects(ds.map((d, k) => ({ ...built(`d${k}`, d), heights: new Array(d.points.length).fill(k ? 30 : 20) }) as Deck)).filter(f => f.kind === 'width')
    expect(over(raw)).toEqual([])
  })
})
