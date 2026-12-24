import { describe, expect, test } from 'bun:test'
import { graded, gradedTiles, gradeTerrain, TILE, toWorld, type World } from './grade'
import { interchangeHeights, type LngLat, type RoadWay } from './index'
import { solve } from './solve'

const [LNG, LAT] = [-84.4, 33.7]
const [MX, MY] = [Math.cos((LAT * Math.PI) / 180) * 111_320, 111_132]
const at = (east: number, north: number): LngLat => [LNG + east / MX, LAT + north / MY]
const eastOf = (p: LngLat) => (p[0] - LNG) * MX
const northOf = (p: LngLat) => (p[1] - LAT) * MY
const way = (id: number, tags: Record<string, string>, ...line: [node: number, east: number, north: number][]): RoadWay =>
  ({ id, tags, nodes: line.map(([n]) => n), points: line.map(([, e, n]) => at(e, n)) })

/** A street over a freeway in a cut, whose terrain is smoothed: 6 m deep in truth, 3 m as the terrain has it. */
const FREEWAY = { highway: 'motorway', lanes: '4' }
const cutting = [
  way(1, { highway: 'primary' }, [1, -600, 0], [2, -40, 0]),
  way(2, { highway: 'primary', bridge: 'yes' }, [2, -40, 0], [3, 40, 0]),
  way(3, { highway: 'primary' }, [3, 40, 0], [4, 600, 0]),
  way(4, FREEWAY, [5, 0, -600], [6, 0, 600]),
]
const smooth = (p: LngLat) => 100 - 3 * Math.max(0, 1 - Math.abs(eastOf(p)) / 40)
const heightOf = (solved: ReturnType<typeof interchangeHeights>, id: number, p: LngLat) => {
  const { points } = solved.roads.find((r) => r.way === id)!
  return points.reduce((best, q) => (Math.hypot(eastOf(q as never) - eastOf(p), northOf(q as never) - northOf(p)) < Math.hypot(eastOf(best as never) - eastOf(p), northOf(best as never) - northOf(p)) ? q : best))[2]
}

describe('solve', () => {
  test('a limit moves what pulls least', () => {
    const { z, settled } = solve(2, [{ of: [[0, 1]], to: 0, weight: 1 }, { of: [[1, 1]], to: 1, weight: 4 }], [{ of: [[1, 1], [0, -1]], least: 6 }])
    expect(settled).toBe(true)
    expect(z[1] - z[0]).toBeCloseTo(6, 1)
    expect(z[0]).toBeCloseTo(-4, 1)
  })
})

describe('interchangeHeights', () => {
  test('without a survey a street clears the freeway under it, and both climb no steeper than their class', () => {
    const solved = interchangeHeights(cutting, { ground: smooth })
    expect(solved.settled).toBe(true)
    expect(solved.crossings).toHaveLength(1)
    expect(solved.crossings[0]).toMatchObject({ over: 2, under: 4 })
    expect(solved.crossings[0].room).toBeGreaterThan(5.7)
    for (const { way: id, points } of solved.roads)
      for (let i = 1; i < points.length; i++) {
        const run = Math.hypot(eastOf(points[i] as never) - eastOf(points[i - 1] as never), northOf(points[i] as never) - northOf(points[i - 1] as never))
        expect(Math.abs(points[i][2] - points[i - 1][2]) / run).toBeLessThan(id === 4 ? 0.065 : 0.095)
      }
  })

  test('roads that meet are at one height there, and far off they are on the terrain', () => {
    const solved = interchangeHeights(cutting, { ground: smooth })
    const line = (id: number) => solved.roads.find((r) => r.way === id)!.points
    expect(line(1).at(-1)![2]).toBeCloseTo(line(2)[0][2], 6)
    expect(line(2).at(-1)![2]).toBeCloseTo(line(3)[0][2], 6)
    expect(line(1)[0][2]).toBeCloseTo(100, 6)
    expect(line(4)[0][2]).toBeCloseTo(97, 6)
  })

  test('a survey is followed, and one that reads the deck for the road under it is not', () => {
    const surveyed = (id: number, p: LngLat) => (id === 4 ? (Math.abs(northOf(p)) < 9 ? 100.4 : 93.5) : 100.4)
    const solved = interchangeHeights(cutting, { ground: smooth, surveyed })
    expect(heightOf(solved, 2, at(0, 0))).toBeCloseTo(100.4, 1)
    expect(Math.abs(heightOf(solved, 4, at(0, 0)) - 93.5)).toBeLessThan(0.3)
    // As surveyed even where that is less than a bridge would be given.
    const low = interchangeHeights(cutting, { ground: smooth, surveyed: (id) => (id === 4 ? 96 : 100.4) })
    expect(low.crossings[0].room).toBeCloseTo(4.4, 1)
  })

  test('a road hidden under a wide deck goes straight on, though the terrain there is the deck', () => {
    const covered = (p: LngLat) => Math.abs(northOf(p)) < 50
    const ground = (p: LngLat) => (covered(p) || Math.abs(eastOf(p)) > 40 ? 100 : 93.5)
    const surveyed = (id: number, p: LngLat) => (id !== 4 ? 100.4 : covered(p) ? null : 93.5)
    const solved = interchangeHeights(cutting, { ground, surveyed })
    for (let north = -60; north <= 60; north += 10) expect(Math.abs(heightOf(solved, 4, at(0, north)) - 93.5)).toBeLessThan(0.05)
  })

  test('a ramp surveyed on an embankment that the terrain lacks is on it, but a street under a roof is not on that', () => {
    const lone = (highway: string) => heightOf(interchangeHeights([way(1, { highway }, [1, -300, 0], [2, 300, 0])], { ground: () => 100, surveyed: () => 108 }), 1, at(0, 0))
    expect(lone('motorway_link')).toBeCloseTo(108, 1)
    expect(lone('service')).toBeCloseTo(100, 1)
  })

  test('a sidewalk of a bridge read far below its road is on the deck, and a path of its own is where it was read', () => {
    const beside = (tags: Record<string, string>) => [...cutting, way(6, { highway: 'footway', bridge: 'yes', ...tags }, [9, -40, -9], [10, 40, -9])]
    const surveyed = (id: number) => (id === 4 ? 93.5 : id === 6 ? 94 : 100.4)
    expect(heightOf(interchangeHeights(beside({ footway: 'sidewalk' }), { ground: smooth, surveyed }), 6, at(0, -9))).toBeCloseTo(100.4, 1)
    expect(heightOf(interchangeHeights(beside({ layer: '2' }), { ground: smooth, surveyed: (id) => (id === 6 ? 104 : surveyed(id)) }), 6, at(0, -9))).toBeCloseTo(104, 1)
  })

  test('does not depend on the order of the ways, and leaves out tunnels', () => {
    const more = [...cutting, way(5, { highway: 'service', tunnel: 'yes', layer: '-1' }, [7, -200, 50], [8, 200, 50])]
    expect(interchangeHeights([...more].reverse(), { ground: smooth })).toEqual(interchangeHeights(more, { ground: smooth }))
    expect(interchangeHeights(more, { ground: smooth }).roads.map((r) => r.way)).toEqual([1, 2, 3, 4])
    expect(interchangeHeights([], { ground: smooth }).roads).toEqual([])
  })
})

describe('gradeTerrain', () => {
  const zoom = 14
  const ground = ([x, y]: World) => {
    const s = Math.PI * (1 - 2 * y)
    return smooth([(x - 0.5) * 360, (Math.atan(Math.sinh(s)) * 180) / Math.PI])
  }
  const solved = interchangeHeights(cutting, { ground: smooth, surveyed: (id) => (id === 4 ? 93.5 : 100.4) })
  const grading = gradeTerrain(solved.roads, ground, zoom)
  const width = TILE * 2 ** zoom
  const tiles = new Map(gradedTiles(grading).map((key) => {
    const [x, y] = key.split('/').map(Number)
    const plain = Float32Array.from({ length: TILE * TILE }, (_, i) => ground([(x * TILE + (i % TILE) + 0.5) / width, (y * TILE + Math.floor(i / TILE) + 0.5) / width]))
    return [key, graded(grading, x, y, plain)] as const
  }))
  /** The ground as a map draws it: a grid of every fourth pixel's corner. */
  const drawn = (p: LngLat) => {
    const pixel = (c: number, r: number) => tiles.get(`${Math.floor(c / TILE)}/${Math.floor(r / TILE)}`)?.[(r % TILE) * TILE + (c % TILE)] ?? ground([(c + 0.5) / width, (r + 0.5) / width])
    const node = (c: number, r: number) => (pixel(4 * c - 1, 4 * r - 1) + pixel(4 * c, 4 * r)) / 2
    const [x, y] = toWorld(p).map((v) => (v * width) / 4)
    const [c, r] = [Math.floor(x), Math.floor(y)]
    const [u, v] = [x - c, y - r]
    return u >= v ? (1 - u) * node(c, r) + (u - v) * node(c + 1, r) + v * node(c + 1, r + 1) : (1 - v) * node(c, r) + (v - u) * node(c, r + 1) + u * node(c + 1, r + 1)
  }

  test('no ground stands over a road, or in the deck over the freeway', () => {
    for (let north = -140; north <= 140; north += 7) for (const east of [-7, 0, 7]) expect(drawn(at(east, north))).toBeLessThan(heightOf(solved, 4, at(0, north)) + 0.05)
    for (let east = -140; east <= 140; east += 7) expect(drawn(at(east, 0))).toBeLessThan(100.4)
  })

  test('the ground comes up to the road where nothing is in the way, and is left alone away from roads', () => {
    expect(drawn(at(-140, 0))).toBeGreaterThan(99.5)
    expect(drawn(at(-140, 90))).toBeCloseTo(100, 2)
  })
})
