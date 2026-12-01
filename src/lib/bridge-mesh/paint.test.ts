import { describe, expect, test, mock } from 'bun:test'
import { boundsOf, deckMeshOut, metresPerUnit, topZ, type Point } from './decks'
import { isCycleway, layPaint, layWays } from './paint'
import { testSurface } from './test-surface'

const M = 1 / 32780000
const y0 = 0.4012
const line = (...xs: number[]): Point[] => xs.map(x => [0.2789 + x * M, y0])

describe('layWays', () => {
  const points = line(0, 50, 100)
  const deck = testSurface(points, [100, 106, 100], undefined, 7, { bias: [1.5, 0, 1.5], low: [0.9, 0.9, 0.9] })
  const colors = { walkway: [0.95, 0.94, 0.9], rail: [0.5, 0.5, 0.5], green: [0.45, 0.71, 0.58] }

  test('a sidewalk on a deck is drawn at its height, fading to the deck below street zoom', () => {
    const mesh = deckMeshOut()
    layWays(mesh, [{ kind: 'path', points: line(0, 100) }], [deck], colors, points[0])
    const heights = mesh.position.filter((_, k) => k % 3 === 2).map(z => z * metresPerUnit(y0))
    expect(Math.max(...heights)).toBeCloseTo(106.01, 1)
    expect(mesh.color.slice(0, 3)).toEqual(colors.walkway)
    expect(mesh.low.slice(0, 3)).toEqual(deck.low!)
    expect(mesh.bias[0]).toBeCloseTo(1.5, 1)
  })

  test('a cycleway is laid green, as a bike lane is painted', () => {
    const mesh = deckMeshOut()
    layWays(mesh, [{ kind: 'path', points: line(0, 100), cycle: true }], [deck], colors, points[0])
    expect(mesh.color.slice(0, 3)).toEqual(colors.green)
    expect(isCycleway({ highway: 'cycleway' })).toBe(true)
    expect(isCycleway({ highway: 'path', bicycle: 'designated' })).toBe(true)
    expect(isCycleway({ highway: 'path', bicycle: 'designated', foot: 'designated' })).toBe(false)
    expect(isCycleway({ highway: 'footway', bicycle: 'yes' })).toBe(false)
  })

  test('a cycleway is laid green on its own footbridge only where a model stands in for the footbridge', () => {
    const footbridge = { ...testSurface(points, [100, 106, 100], undefined, 4), kind: 'path' as const }
    const drawn = deckMeshOut()
    layWays(drawn, [{ kind: 'path', points: line(0, 100), cycle: true }], [footbridge], colors, points[0])
    expect(drawn.position.length).toBe(0)
    const modelled = deckMeshOut()
    layWays(modelled, [{ kind: 'path', points: line(0, 100), cycle: true }], [{ ...footbridge, modelled: [false, true, true] }], colors, points[0])
    expect(modelled.position.length).toBeGreaterThan(0)
    expect(modelled.color.slice(0, 3)).toEqual(colors.green)
    const xs = modelled.position.filter((_, k) => k % 3 === 0).map(x => x / M)
    expect(Math.min(...xs)).toBeGreaterThan(45)
    // Over the model's own bikeway, which runs within a few tenths of the deck.
    for (let k = 0; k < modelled.position.length; k += 3) {
      const x = modelled.position[k] / M
      expect(modelled.position[k + 2] * metresPerUnit(y0) - (106 - ((x - 50) * 6) / 50)).toBeCloseTo(0.3, 1)
    }
    const footway = deckMeshOut()
    layWays(footway, [{ kind: 'path', points: line(0, 100) }], [{ ...footbridge, modelled: [true, true, true] }], colors, points[0])
    expect(footway.position.length).toBe(0)
  })

  test('a strip lies on a deck that slopes across under it, not half sunk into it', () => {
    const tilted = testSurface(points, [100, 106, 100], undefined, 7)
    // 0.2 m higher per metre toward +y.
    tilted.tops = tilted.tops!.map(q => q.map(([x, y, z]) => [x, y, z + ((y - y0) / M) * 0.2]) as typeof q)
    const mesh = deckMeshOut()
    layWays(mesh, [{ kind: 'path', points: line(10, 90), cycle: true }], [tilted], colors, points[0])
    const scale = metresPerUnit(y0)
    for (let k = 0; k < mesh.position.length; k += 3) {
      const p: Point = [mesh.position[k] + points[0][0], mesh.position[k + 1] + points[0][1]]
      const segment = p[0] < points[1][0] ? 1 : 2
      expect(mesh.position[k + 2] * scale).toBeGreaterThanOrEqual(topZ(tilted, segment, p)! - 1e-6)
    }
  })

  test('a track is two rails, and nothing is laid off the deck', () => {
    const rails = deckMeshOut()
    layWays(rails, [{ kind: 'rail', points: line(0, 100) }], [deck], colors, points[0])
    const off = deckMeshOut()
    layWays(off, [{ kind: 'rail', points: line(200, 300) }], [deck], colors, points[0])
    const ys = new Set(rails.position.filter((_, k) => k % 3 === 1).map(y => Math.round(y / M * 100) / 100))
    expect(ys.size).toBe(4)
    expect(off.position).toHaveLength(0)
  })
})

describe('the road\'s paint over a deck end', () => {
  const points = line(0, 50, 100)
  const deck = testSurface(points, [100, 108, 100.2], [100, 100, 100], 7)
  const colors = { white: [1, 1, 1], yellow: [1, 1, 0], green: [0, 1, 0], red: [1, 0, 0] }

  test('is laid where the deck lies on the ground, never where it stands over a road', () => {
    const mesh = deckMeshOut()
    layPaint(mesh, [{ props: { kind: 'centre', pattern: 'solid', color: 'yellow' }, runs: [line(0, 100)], areas: [] }], [deck], colors, points[0], { atGrade: true })
    const xs = mesh.position.filter((_, k) => k % 3 === 0).map(x => x / M)
    expect(xs.length).toBeGreaterThan(0)
    expect(xs.some(x => x > 20 && x < 80)).toBe(false)
  })

  test('stops within a sample of the deck\'s drawn end, and rises with ground that climbs past it', () => {
    const mesh = deckMeshOut()
    // The road climbs away from the deck's west end, 0.1 m a metre.
    const ground = { at: ([x]: Point) => 100 + Math.max(0, -(x - points[0][0]) / M) * 0.1, near: [boundsOf(line(-30, 30))], low: [0, 0, 0] }
    layPaint(mesh, [{ props: { kind: 'centre', pattern: 'solid', color: 'yellow' }, runs: [line(-20, 10)], areas: [] }], [deck], colors, points[0], { atGrade: true, ground })
    const xs = mesh.position.filter((_, k) => k % 3 === 0).map(x => x / M)
    expect(Math.min(...xs)).toBeGreaterThan(-1)
    for (let k = 0; k < mesh.position.length; k += 3) {
      const x = mesh.position[k] / M
      if (x < 0) expect(mesh.position[k + 2] * metresPerUnit(y0)).toBeGreaterThanOrEqual(100 - x * 0.1)
    }
  })
})

describe('painted areas on a deck', () => {
  test('a long area mapped with many corners is cut to a few triangles a top triangle, keeping its area', () => {
    const points = line(...Array.from({ length: 21 }, (_, k) => k * 6))
    const deck = testSurface(points, points.map(() => 100), undefined, 7)
    const side = line(...Array.from({ length: 41 }, (_, k) => k * 3))
    const lane = [[...side, ...[...side].reverse().map(([x, y]) => [x, y + 1.5 * M] as Point)]]
    const mesh = deckMeshOut()
    layPaint(mesh, [{ props: { kind: 'bike_lane', pattern: 'fill', color: 'green' }, runs: [], areas: [lane] }], [deck], { white: [1, 1, 1], yellow: [1, 1, 0], green: [0, 1, 0], red: [1, 0, 0] }, points[0])
    const p = mesh.position, triangles = p.length / 9
    let area = 0
    for (let t = 0; t < p.length; t += 9) area += Math.abs((p[t + 3] - p[t]) * (p[t + 7] - p[t + 1]) - (p[t + 6] - p[t]) * (p[t + 4] - p[t + 1])) / 2
    expect(triangles).toBeLessThan(20 * 2 * 4)
    expect(area / (M * M)).toBeCloseTo(120 * 1.5, 0)
  })
})

describe('painted areas around islands and notches on a deck', () => {
  const points = line(...Array.from({ length: 21 }, (_, k) => k * 6))
  const deck = testSurface(points, points.map(() => 100), undefined, 7)
  const at = (x: number, y: number): Point => [0.2789 + x * M, y0 + y * M]
  const laidArea = (rings: Point[][]) => {
    const mesh = deckMeshOut()
    layPaint(mesh, [{ props: { kind: 'bike_lane', pattern: 'fill', color: 'green' }, runs: [], areas: [rings] }], [deck], { white: [1, 1, 1], yellow: [1, 1, 0], green: [0, 1, 0], red: [1, 0, 0] }, points[0])
    const p = mesh.position
    let area = 0
    for (let t = 0; t < p.length; t += 9) area += Math.abs((p[t + 3] - p[t]) * (p[t + 7] - p[t + 1]) - (p[t + 6] - p[t]) * (p[t + 4] - p[t + 1])) / 2
    return area / (M * M)
  }
  // An area takes its level from its corners on a deck: a speck of a hole on this one gives the outer rings below theirs.
  const speck = [at(10, 0), at(10.01, 0), at(10, 0.01)]

  test('an island crossing the deck\'s top triangles stays unpainted', () => {
    const carriageway = [at(-10, -10), at(130, -10), at(130, 10), at(-10, 10)]
    const island = [at(30, -8), at(30, 2), at(60, 2), at(60, -8)]
    expect(laidArea([carriageway, island])).toBeCloseTo(laidArea([carriageway, speck]) - laidArea([island]), 1)
  })

  test('a notch in an area stays unpainted', () => {
    const notched = [at(-10, -10), at(130, -10), at(130, 10), at(80, 10), at(80, 0), at(40, 0), at(40, 10), at(-10, 10)]
    const whole = [at(-10, -10), at(130, -10), at(130, 10), at(-10, 10)]
    const notch = [at(40, 0), at(80, 0), at(80, 10), at(40, 10)]
    expect(laidArea([notched, speck])).toBeCloseTo(laidArea([whole, speck]) - laidArea([notch]), 1)
  })
})

describe('painted areas on an arched deck', () => {
  test('never dip under the surface between their corners', () => {
    const points = line(...Array.from({ length: 21 }, (_, k) => k * 6))
    const z = points.map((_, k) => 100 + 6 - ((k - 10) ** 2) * 0.06)
    const deck = testSurface(points, z, undefined, 7)
    const lane = [[...line(0, 120), ...line(120, 0).map(([x, y]) => [x, y + 1.5 * M] as Point)].map(p => p)]
    const mesh = deckMeshOut()
    layPaint(mesh, [{ props: { kind: 'bike_lane', pattern: 'fill', color: 'green' }, runs: [], areas: [lane] }], [deck], { white: [1, 1, 1], yellow: [1, 1, 0], green: [0, 1, 0], red: [1, 0, 0] }, points[0])
    const s = metresPerUnit(y0)
    const surface = (x: number) => {
      const metres = (x - 0) / (M * s) * s * M
      const k = Math.min(19, Math.floor(metres / 6))
      const t = metres / 6 - k
      return z[k] + (z[k + 1] - z[k]) * t
    }
    const p = mesh.position
    for (let t = 0; t < p.length; t += 9) {
      const [cx, cz] = [(p[t] + p[t + 3] + p[t + 6]) / 3, (p[t + 2] + p[t + 5] + p[t + 8]) / 3 * s]
      expect(cz).toBeGreaterThan(surface(cx / M) - 0.01)
    }
  })
})

test('paint over a raised deck does not sample ground away from its ends', () => {
  const points = line(0, 50, 100)
  const deck = testSurface(points, [110, 110, 110], [100, 100, 100], 7)
  const ring = [...line(30, 70), ...line(70, 30).map(([x, y]) => [x, y + M] as Point)]
  const paint = [{ props: { kind: 'bike_lane', pattern: 'fill', color: 'green' }, runs: [], areas: [[ring]] }]
  const colors = { white: [1, 1, 1], yellow: [1, 1, 0], green: [0, 1, 0], red: [1, 0, 0] }
  const expected = deckMeshOut()
  layPaint(expected, paint, [deck], colors, points[0])
  const actual = deckMeshOut()
  const at = mock(() => 100)
  layPaint(actual, paint, [deck], colors, points[0], { ground: { at, near: [boundsOf(line(-5, 5))], low: colors.white } })
  expect(actual.position.length).toBeGreaterThan(0)
  expect(actual).toEqual(expected)
  expect(at).not.toHaveBeenCalled()
})

describe('another road\'s paint under a deck', () => {
  const points = line(0, 50, 100)
  const deck = { ...testSurface(points, [110, 110, 110], [100, 100, 100], 14), ways: [1] }
  const colors = { white: [1, 1, 1], yellow: [1, 1, 0], green: [0, 1, 0], red: [1, 0, 0] }
  const across: Point[] = [[0.2789 + 50 * M, y0 - 20 * M], [0.2789 + 50 * M, y0 + 20 * M]]
  const laid = (runs: Point[][], way?: number) => {
    const mesh = deckMeshOut()
    layPaint(mesh, [{ props: { kind: 'lane', pattern: 'solid', color: 'white', way }, runs, areas: [] }], [deck], colors, points[0])
    return mesh.position.length
  }

  test('is laid on it where it runs along it', () => {
    expect(laid([line(10, 90)], 2)).toBeGreaterThan(0)
  })

  test('is left off it where it crosses beneath, unless the deck is its own', () => {
    expect(laid([across], 2)).toBe(0)
    expect(laid([across], 1)).toBeGreaterThan(0)
    expect(laid([across])).toBeGreaterThan(0)
  })
})
