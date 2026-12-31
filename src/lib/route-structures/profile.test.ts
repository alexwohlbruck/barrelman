import { describe, expect, test } from 'bun:test'
import { mercator, metresPerUnit, type Point } from '../bridge-mesh/decks'
import { pathStructures, simplified, type Carrier, type PathLine, type ProfilePoint } from './profile'

const origin = mercator([-80.85, 35.22])
const unit = metresPerUnit(origin[1])
/** A point so many metres east and south of the origin. */
const at = (x: number, y = 0): Point => [origin[0] + x / unit, origin[1] + y / unit]
const straight = (...xs: number[]): PathLine => ({ points: xs.map(x => at(x)), distances: xs.map(x => x - xs[0]) })
const every = (from: number, to: number, step: number) => Array.from({ length: Math.round((to - from) / step) + 1 }, (_, i) => from + i * step)

/** A deck from 100 to 500 m that arches 20 m up over ground at 10 m. */
const arch = (over: Partial<Carrier> = {}): Carrier => {
  const xs = every(100, 500, 6.25)
  const lifts = xs.map(x => 20 * Math.sin((Math.PI * (x - 100)) / 400))
  return { id: 'deck', kind: 'bridge', layer: 1, ways: [7], points: xs.map(x => at(x)), heights: lifts.map(l => l + 10), lifts, half: 5, source: 'surveyed', ...over }
}
const read = (profile: ProfilePoint[], d: number, k: 1 | 2 = 1) => {
  const i = Math.max(1, profile.findIndex(p => p[0] >= d))
  const [a, b] = [profile[i - 1], profile[i]]
  return a[k]! + ((b[k]! - a[k]!) * (d - a[0])) / (b[0] - a[0])
}
const bridge = { startDistance: 100, endDistance: 500, kind: 'bridge' as const, layer: 1, way: 7 }

describe('pathStructures', () => {
  test('a path with two points over a long bridge follows its arch', () => {
    const [s, ...rest] = pathStructures(straight(0, 600), [bridge], [arch()])
    expect(rest).toEqual([])
    expect(s).toMatchObject({ startDistance: 100, endDistance: 500, kind: 'bridge', layer: 1, ways: [7], deck: 'deck', source: 'surveyed' })
    for (const d of every(100, 500, 10)) expect(Math.abs(read(s.profile!, d) - 10 - 20 * Math.sin((Math.PI * (d - 100)) / 400))).toBeLessThan(0.17)
    expect(s.profile!.length).toBeLessThan(40)
    expect(s.profile![0]).toEqual([100, 10, 0])
  })

  test('the same bridge the other way round has the same heights', () => {
    const back: PathLine = { points: [at(600), at(0)], distances: [0, 600] }
    const lifts = every(0, 1, 1 / 64).map(t => 30 * t)
    const ramp = arch({ lifts, heights: lifts.map(l => l + 10) })
    expect(ramp.points.length).toBe(lifts.length)
    const s = pathStructures(back, [{ ...bridge }], [ramp]).find(x => x.kind === 'bridge')!
    expect(s.profile![0][1]).toBeCloseTo(40, 1)
    expect(s.profile!.at(-1)![1]).toBeCloseTo(10, 1)
  })

  test('a road under another keeps to its own deck, and a bridge without a deck stays unknown', () => {
    const upper = arch({ id: 'upper', ways: [8], layer: 2, lifts: arch().lifts.map(l => l + 8), heights: arch().heights!.map(h => h + 8) })
    expect(pathStructures(straight(0, 600), [bridge], [upper, arch()])[0].deck).toBe('deck')
    const [unknown] = pathStructures(straight(0, 600), [bridge], [upper])
    expect(unknown).toEqual({ startDistance: 100, endDistance: 500, kind: 'bridge', layer: 1, ways: [7] })
  })

  test('decks that should meet but do not are eased together, no steeper than a road', () => {
    const flat = (id: string, way: number, from: number, to: number, lift: number): Carrier => {
      const xs = every(from, to, 10)
      return { id, kind: 'bridge', ways: [way], points: xs.map(x => at(x)), heights: xs.map(() => lift + 10), lifts: xs.map(() => lift), half: 5, source: 'estimated' }
    }
    const all = pathStructures(straight(0, 400), [
      { startDistance: 0, endDistance: 200, kind: 'bridge', way: 1 }, { startDistance: 200, endDistance: 400, kind: 'bridge', way: 2 },
    ], [flat('a', 1, 0, 200, 6), flat('b', 2, 200, 400, 7)])
    expect(all.map(s => s.deck)).toEqual(['a', 'b'])
    expect(all[0].profile!.at(-1)![1]).toBe(all[1].profile![0][1])
    const line = [...all[0].profile!, ...all[1].profile!.slice(1)]
    for (let i = 1; i < line.length; i++) expect(Math.abs((line[i][1]! - line[i - 1][1]!) / (line[i][0] - line[i - 1][0]))).toBeLessThan(0.065)
    expect([line[0][1], line.at(-1)![1]]).toEqual([16, 17])
  })

  test('one deck over several ways is one structure', () => {
    const all = pathStructures(straight(0, 600), [
      { ...bridge, endDistance: 250 }, { ...bridge, startDistance: 250, way: 9 },
    ], [arch({ ways: [7, 9] })])
    expect(all).toHaveLength(1)
    expect(all[0]).toMatchObject({ startDistance: 100, endDistance: 500, ways: [7, 9] })
    const ds = all[0].profile!.map(p => p[0])
    expect(ds).toEqual([...ds].sort((a, b) => a - b))
  })

  test('a spiral keeps to the turn it is on', () => {
    const turn = every(0, 720, 5).map(a => { const r = (a * Math.PI) / 180; return at(60 * Math.sin(r), 60 - 60 * Math.cos(r)) })
    const lifts = turn.map((_, i) => (i / (turn.length - 1)) * 16)
    const distances = [0]
    for (let i = 1; i < turn.length; i++) distances.push(distances[i - 1] + Math.hypot(turn[i][0] - turn[i - 1][0], turn[i][1] - turn[i - 1][1]) * unit)
    const [s] = pathStructures({ points: turn, distances }, [{ startDistance: 0, endDistance: distances.at(-1)!, kind: 'bridge', way: 7 }],
      [arch({ points: turn, lifts, heights: lifts })])
    const heights = s.profile!.map(p => p[1]!)
    expect(heights).toEqual([...heights].sort((a, b) => a - b))
    expect(heights.at(-1)).toBeCloseTo(16, 1)
  })

  test('a tunnel sunk under ground of unknown height says only how deep it is', () => {
    const tunnel = arch({ id: undefined, kind: 'tunnel', layer: -1, heights: null, lifts: arch().points.map(() => -8), source: 'estimated' })
    const s = pathStructures(straight(0, 600), [{ ...bridge, kind: 'tunnel', layer: -1 }], [tunnel]).find(x => x.kind === 'tunnel')!
    expect(s.profile).toEqual([[100, null, -8], [500, null, -8]])
    expect('deck' in s).toBe(false)
  })

  const level = (id: string, way: number, from: number, to: number, lift: number): Carrier => {
    const xs = every(from, to, 10)
    return { id, kind: 'bridge', ways: [way], points: xs.map(x => at(x)), heights: xs.map(() => lift + 10), lifts: xs.map(() => lift), half: 5, source: 'surveyed' }
  }

  test('a way beside a bridge is on it only where a deck carries it', () => {
    const beside = { startDistance: 0, endDistance: 100, kind: 'bridge' as const, way: 3, beside: true }
    expect(pathStructures(straight(0, 100, 600), [beside, bridge], [arch()]).map(s => s.ways)).toEqual([[7]])
    expect(pathStructures(straight(0, 100, 600), [beside, bridge], [arch(), level('approach', 3, 0, 100, 0)]).map(s => s.deck)).toEqual(['approach', 'deck'])
  })

  test('past a deck that ends in the air the path eases to the ground', () => {
    const all = pathStructures(straight(0, 600), [{ ...bridge, startDistance: 200, endDistance: 400 }], [level('a', 7, 200, 400, 5)])
    expect(all.map(s => [s.kind, s.startDistance, s.endDistance])).toEqual([['ground', 150, 200], ['bridge', 200, 400], ['ground', 400, 450]])
    expect(all[2].profile).toEqual([[400, null, 5], [450, null, 0]])
  })

  test('between two decks in the air it goes straight across', () => {
    const all = pathStructures(straight(0, 700), [
      { startDistance: 100, endDistance: 200, kind: 'bridge', way: 1 }, { startDistance: 260, endDistance: 360, kind: 'bridge', way: 2 },
    ], [level('a', 1, 100, 200, 6), level('b', 2, 260, 360, 8)])
    expect(all[2]).toMatchObject({ kind: 'ground', startDistance: 200, endDistance: 260, profile: [[200, 16, 6], [260, 18, 8]] })
  })

  test('a mapped surface gap between two road tunnels still returns to ground', () => {
    const bore = (way: number, from: number, to: number): Carrier => ({ ...level('', way, from, to, -9), id: undefined, kind: 'tunnel' })
    const all = pathStructures(straight(0, 1000), [
      { startDistance: 0, endDistance: 400, kind: 'tunnel', way: 1 }, { startDistance: 700, endDistance: 1000, kind: 'tunnel', way: 2 },
    ], [bore(1, 0, 400), bore(2, 700, 1000)])
    expect(all.flatMap(s => s.profile!.map(p => p[2]))).toEqual([-9, -9, -9, 0, 0, -9, -9, -9])
  })

  test('a path that ends before it is down stays off the ground there', () => {
    const all = pathStructures(straight(0, 420), [{ ...bridge, startDistance: 0, endDistance: 400 }], [level('a', 7, 0, 400, 5)])
    expect(all.at(-1)!.profile).toEqual([[400, null, 5], [420, null, 3]])
  })

  test('nothing tagged is nothing', () => expect(pathStructures(straight(0, 600), [], [arch()])).toEqual([]))
})

test('simplified keeps a bend and drops what lies on a line', () => {
  const line: ProfilePoint[] = [[0, 0, 0], [10, 1, 1], [20, 2, 2], [30, 1, 1], [40, 0, 0]]
  expect(simplified(line)).toEqual([line[0], line[2], line[4]])
})

test('a deck of many segments is read as one of few', () => {
  const p = (m: number): Point => [0.3 + m / 40_000_000, 0.4]
  const deck = (n: number): Carrier => {
    const at = Array.from({ length: n + 1 }, (_, i) => (1000 * i) / n)
    return { id: 'd', kind: 'bridge', ways: [1], points: at.map(p), heights: at.map(m => 10 + m / 100), lifts: at.map(m => m / 100), half: 5 }
  }
  const path = { points: [p(5), p(995)], distances: [0, 750] }
  const read = (n: number) => pathStructures(path, [{ startDistance: 0, endDistance: 750, kind: 'bridge', way: 1 }], [deck(n)])[0].profile
  expect(read(16 * 9 + 1)).toEqual(read(1))
  expect(read(16)).toEqual(read(1))
})
