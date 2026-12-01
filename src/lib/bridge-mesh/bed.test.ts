import { describe, expect, test } from 'bun:test'
import { BED, bedHeight, bedsOf, onBeds } from './bed'
import { metresPerUnit, type Chain, type DeckSurface, type Point } from './decks'

const y0 = 0.4012
const metre = 1 / metresPerUnit(y0)
// A deck running east whose east end, 3 m over flat ground at 100 m, meets a road on the ground.
const at = (east: number, north = 0): Point => [0.2789 + east * metre, y0 - north * metre]
const points = [at(-60), at(-30), at(0)]
const chain = { points, grounded: [false, true], layer: 1, width: 8, kind: 'road', edges: [4, 4] } as Chain
const surface = { points, z: [109, 106, 103], d: [0, 30, 60], width: 8 } as DeckSurface
const flat = () => 100

describe('a road bed past a deck end', () => {
  const [bed] = bedsOf([{ chain, surface }], flat)

  test('starts at the deck\'s height and comes down to the ground no steeper than the grade, then ends', () => {
    expect(bedsOf([{ chain, surface }], flat)).toHaveLength(1)
    expect(bedHeight(bed, at(0), 100)).toBeCloseTo(103, 3)
    expect(bedHeight(bed, at(25), 100)).toBeCloseTo(103 - 25 * BED.grade, 3)
    expect(bedHeight(bed, at(3 / BED.grade - 0.01), 100)).toBeCloseTo(100, 2)
    expect(bedHeight(bed, at(3 / BED.grade + 3), 100)).toBeNull()
  })

  test('is level across the road and its shoulder, with banks down to the ground beside it and back under the deck', () => {
    expect(bedHeight(bed, at(10, 4 + BED.shoulder), 100)).toBeCloseTo(103 - 10 * BED.grade, 3)
    expect(bedHeight(bed, at(10, 4 + BED.shoulder + 2), 100)).toBeCloseTo(103 - 10 * BED.grade - 2 * BED.bank, 3)
    expect(bedHeight(bed, at(10, 4 + BED.shoulder + BED.bankOut + 1), 100)).toBeNull()
    expect(bedHeight(bed, at(-2), 100)).toBeCloseTo(103 - 2 * BED.under, 3)
    expect(bedHeight(bed, at(-BED.bankOut - 1), 100)).toBeNull()
  })

  test('waits for the ground, and leaves an end over another deck alone', () => {
    expect(bedsOf([{ chain, surface }], () => null)).toHaveLength(0)
    expect(bedsOf([{ chain: { ...chain, grounded: [false, false] }, surface }], flat)).toHaveLength(0)
  })

  test('the nearest of two beds holding a point is the ground there', () => {
    const other = { ...bed, key: 'other', at: at(0, 6), profile: bed.profile.map(z => z + 1) }
    expect(onBeds([other, bed], at(5, 1), 100)).toBeCloseTo(bedHeight(bed, at(5, 1), 100)!, 6)
    expect(onBeds([bed], at(-30), 100)).toBeNull()
  })
})
