import { expect, test } from 'bun:test'
import { mercator, type Way } from './profile'
import { offSurvey, readSurveyed, surveyedWays, type Surveyed } from './surveyed'

const Y = 35.225
const M = 1 / 110940
const way = (id: number, ...line: [number, number][]): Way => ({ id, points: line.map(p => mercator(...p)), kind: 'road', layer: 1, width: 8 })
/** 457 m from west to east, 10 m high at its ends and 20 m in the middle. */
const roadway: Surveyed = { kind: 'road', layer: 1, ways: [7], line: [[-80.835, Y, 10], [-80.8325, Y, 20], [-80.83, Y, 10]] }
const heights = (w: Way) => w.pins!.map(p => Math.round(p.height * 100) / 100)

test('a way is pinned to its surveyed roadway every 20 m, between its own vertices', () => {
  const [w] = surveyedWays([{ ...way(7, [-80.835, Y], [-80.83, Y]), pins: [{ vertex: 0, height: 3 }] }], [roadway])
  expect(w.points.length).toBeGreaterThan(20)
  expect(w.pins!.length).toBe(w.points.length)
  expect(heights(w)[0]).toBe(10)
  expect(Math.max(...heights(w))).toBeCloseTo(20, 0)
  // Drawn the other way round it stands the same.
  const [back] = surveyedWays([way(7, [-80.83, Y], [-80.8325, Y], [-80.835, Y])], [roadway])
  expect(heights(back)[Math.floor(back.points.length / 2)]).toBe(20)
})

test('`ele` past the survey, or at an end left to the terrain, still holds', () => {
  const plain = way(7, [-80.835, Y], [-80.8325, Y], [-80.829, Y], [-80.828, Y])
  const tagged = { ...plain, pins: [{ vertex: 0, height: 9 }, { vertex: 1, height: 3 }, { vertex: 2, height: 7 }] }
  const [w] = surveyedWays([tagged], [roadway], new Set([plain.points[0].join(',')]))
  const own = w.pins!.filter(p => !p.surveyed)
  expect(own.map(p => p.height)).toEqual([9, 7])
  expect(own.map(p => w.points[p.vertex])).toEqual([plain.points[0], plain.points[2]])
  // Where the survey has the node, it goes before the tag.
  expect(Math.max(...heights(w))).toBeCloseTo(20, 0)
})

test('an end on the ground meets the terrain, not the survey', () => {
  const plain = way(7, [-80.835, Y], [-80.83, Y])
  const [w] = surveyedWays([plain], [roadway], new Set([plain.points[0].join(',')]))
  expect(w.pins![0].vertex).toBe(1)
  expect(w.pins![w.pins!.length - 1].vertex).toBe(w.points.length - 1)
})

test('a renumbered way is known by where it lies; others are left alone', () => {
  const near = way(8, [-80.834, Y + 1 * M], [-80.831, Y + 1 * M])
  const beside = way(9, [-80.834, Y + 8 * M], [-80.831, Y + 8 * M])
  const across = way(10, [-80.8325, Y - 40 * M], [-80.8325, Y + 40 * M])
  const above = { ...near, id: 11, layer: 2 }
  const path = { ...near, id: 12, kind: 'path' as const }
  const out = surveyedWays([near, beside, across, above, path], [roadway])
  expect(out.map(w => !!w.pins)).toEqual([true, false, false, false, false])
  expect(heights(out[0])[0]).toBeCloseTo(14, 1)
  // A stretch past the profile's end is not made up.
  const longer = surveyedWays([way(7, [-80.835, Y], [-80.828, Y])], [roadway])[0]
  expect(longer.pins!.length).toBeLessThan(longer.points.length)
  expect(longer.points.length - 1).toBeGreaterThan(longer.pins![longer.pins!.length - 1].vertex)
})

test('a way over several models follows each one\'s survey', () => {
  const next: Surveyed = { ...roadway, line: [[-80.83, Y, 10], [-80.829, Y, 14], [-80.828, Y, 18]] }
  const long = way(7, [-80.835, Y], [-80.828, Y])
  for (const surveys of [[roadway, next], [next, roadway]]) {
    const [w] = surveyedWays([long], surveys)
    expect(w.pins!.length).toBe(w.points.length)
    expect(heights(w)[0]).toBe(10)
    expect(Math.max(...heights(w).slice(0, -5))).toBeCloseTo(20, 0)
    expect(heights(w).at(-1)).toBe(18)
  }
})

test('a file is read whole or not at all', () => {
  expect(readSurveyed({ datum: 'NAVD88', roadways: [roadway] })).toEqual([roadway])
  // EGM96 stands above NAVD88 here.
  const [read] = readSurveyed({ datum: 'EGM96', roadways: [roadway] }) as Surveyed[]
  expect(read.line[0][2]).toBeLessThan(10)
  expect(read.line[0][2]).toBeGreaterThan(8.5)
  for (const bad of [null, {}, { datum: 'WGS84', roadways: [roadway] }, { datum: 'NAVD88' },
    { datum: 'NAVD88', roadways: [{ ...roadway, line: [[-80.8, Y, 10]] }] },
    { datum: 'NAVD88', roadways: [{ ...roadway, line: [[-80.8, Y, 10], [-80.7, Y, null]] }] },
    { datum: 'NAVD88', roadways: [{ ...roadway, kind: 'canal' }] }])
    expect(readSurveyed(bad)).toHaveProperty('skip')
})

test('a built deck is compared with its survey, height and side', () => {
  const deck = (rise: number, north = 0) => {
    const points = Array.from({ length: 101 }, (_, i) => mercator(-80.835 + i * 5e-5, Y + north * M))
    return { ways: [7], kind: 'road' as const, points, heights: points.map((_, i) => 20 - Math.abs(i - 50) / 5 + rise), grounded: [true, false] as [boolean, boolean], length: 455 }
  }
  expect(offSurvey([deck(0)], [roadway])).toEqual({ read: 2, off: [] })
  expect(offSurvey([deck(0.6)], [roadway]).off.map(o => Math.round(o.height * 10) / 10)).toEqual([0.6, 0.6])
  expect(offSurvey([deck(0, 1.5)], [roadway]).off.map(o => Math.round(o.side * 10) / 10)).toEqual([1.5, 1.5])
  expect(offSurvey([{ ...deck(5), ways: [8] }], [roadway])).toEqual({ read: 0, off: [] })
})
