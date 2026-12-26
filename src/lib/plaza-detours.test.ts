import { describe, expect, test } from 'bun:test'
import { followsAsWell, strays, withoutDetours } from './plaza-detours'

/** Metres east and north of a point in Manhattan. */
const at = (x: number, y: number) => [-74 + x / (111_320 * Math.cos((40.7 * Math.PI) / 180)), 40.7 + y / 111_320]
const walk = [at(0, 0), at(40, 0), at(80, 0), at(120, 0), at(160, 0)]

describe('withoutDetours', () => {
  test('leaves out the point between two legs that went the long way round', () => {
    expect(withoutDetours(walk, [40, 450, 500, 40], 30)).toEqual([walk[0], walk[4]])
    expect(withoutDetours([...walk, at(200, 0)], [40, 41, 450, 500, 40], 30)).toEqual([walk[0], walk[1], at(200, 0)])
  })

  test('keeps the ends, and has nothing to offer without a detour or without points to drop', () => {
    expect(withoutDetours(walk, [500, 40, 40, 40], 30)).toEqual([walk[0], walk[2], walk[3], walk[4]])
    expect(withoutDetours(walk, [100, 120, 40, 40], 30)).toBeNull()
    expect(withoutDetours(walk.slice(0, 2), [900], 30)).toBeNull()
    expect(withoutDetours(walk, [], 30)).toBeNull()
  })

  test('a short last leg counts as long as waypoints are meant to be apart', () => {
    expect(withoutDetours([at(0, 0), at(40, 0), at(45, 0)], [40, 60], 30)).toBeNull()
  })
})

describe('followsAsWell', () => {
  const detour = [at(0, 0), at(40, 0), at(40, 90), at(40, 0), at(160, 0)]

  test('measures between vertices too, not only at them', () => {
    expect(strays([at(0, 0), at(80, 60), at(160, 0)], walk)).toBeCloseTo(60, 0)
    expect(strays(walk, [at(0, 0), at(80, 60), at(160, 0)])).toBeGreaterThan(40)
  })

  test('takes a route that drops the detour', () => {
    expect(followsAsWell(walk, detour, [at(0, 0), at(160, 0)], 28)).toBe(true)
  })

  test('refuses one that strays farther, or cuts off a loop that was walked', () => {
    expect(followsAsWell(walk, detour, [at(0, 0), at(80, 120), at(160, 0)], 28)).toBe(false)
    const loop = [at(0, 0), at(60, 0), at(60, 60), at(100, 60), at(100, 0), at(160, 0)]
    const there = [at(0, 0), at(60, 0), at(60, 60), at(100, 60), at(100, 0), at(100, -90), at(100, 0), at(160, 0)]
    expect(followsAsWell(loop, there, [at(0, 0), at(160, 0)], 28)).toBe(false)
  })
})
