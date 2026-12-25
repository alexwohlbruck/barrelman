import { describe, expect, test } from 'bun:test'
import { crowdedSpaces } from './crowded'

const at = (east: number, north: number): [number, number] => [-74 + east / (111_320 * Math.cos((40.7 * Math.PI) / 180)), 40.7 + north / 111_320]

describe('crowdedSpaces', () => {
  // An L of 100 m, whose notch is the north east quarter; it lies over a cell's edge.
  const near = crowdedSpaces([{ rings: [[at(0, 0), at(100, 0), at(100, 50), at(50, 50), at(50, 100), at(0, 100), at(0, 0)]] }] as any)

  test('holds what is inside or within reach, and nothing else', () => {
    expect(near(...at(25, 75), 20)).toBe(true)
    expect(near(...at(-15, 50), 20)).toBe(true)
    expect(near(...at(-25, 50), 20)).toBe(false)
    expect(near(...at(80, 80), 20)).toBe(false)
    expect(near(...at(60, 80), 20)).toBe(true)
    expect(near(...at(5000, 0), 20)).toBe(false)
  })

  test('is nowhere without spaces', () => {
    expect(crowdedSpaces([])(-74, 40.7, 20)).toBe(false)
  })
})
