import { describe, expect, test } from 'bun:test'
import { metresPerUnit, type Point } from '../bridge-mesh/decks'
import { DEEPEST, waterDepth } from './water'

const O: Point = [0.25, 0.4]
const U = metresPerUnit(O[1])
/** Metres east and south. */
const at = (x: number, y: number): Point => [O[0] + x / U, O[1] + y / U]
const square = (x: number, y: number, s: number) => [at(x, y), at(x + s, y), at(x + s, y + s), at(x, y + s), at(x, y)]

describe('waterDepth', () => {
  test('falls off from the shore to the depth of a channel, and round islands', () => {
    const depth = waterDepth([[square(0, 0, 1000), square(400, 400, 100)]], [])
    expect(depth(at(-5, 500))).toBe(0)
    expect(depth(at(50, 500))).toBeCloseTo(6, 1)
    expect(depth(at(200, 200))).toBe(DEEPEST)
    expect(depth(at(450, 450))).toBe(0)
    expect(depth(at(450, 390))).toBeCloseTo(1.2, 1)
  })

  test('lies to the right of a coastline, at a corner of it too', () => {
    // West, then north: the land is the quarter to the south-west.
    const depth = waterDepth([], [[at(0, 1000), at(0, 0), at(-1000, 0)]])
    expect(depth(at(20, 500))).toBeCloseTo(2.4, 1)
    expect(depth(at(-20, 500))).toBe(0)
    expect(depth(at(20, -20))).toBeCloseTo(3.4, 1)
    expect(depth(at(-20, 20))).toBe(0)
    const inlet = waterDepth([], [[at(-1000, 0), at(0, 0), at(0, 1000)]])
    expect(inlet(at(20, -20))).toBe(0)
    expect(inlet(at(-20, 20))).toBeCloseTo(2.4, 1)
  })
})
