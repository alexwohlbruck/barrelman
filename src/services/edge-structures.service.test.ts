import { expect, test } from 'bun:test'
import { buildStreetGraph, type StreetWay } from '../lib/offline/street-graph'
import { edgeStructures, structureEdges } from './edge-structures.service'
import { deckCarrier } from './route-structures.service'

const metre = 1 / 111_195
const at = (north: number, east = 0): [number, number] => [-80.85 + east * metre * 1.22, 35.2 + north * metre]

test('each edge of a bridge has its part of the deck', async () => {
  const ways: StreetWay[] = [
    { id: 'way/1', tags: { highway: 'primary' }, coords: [at(0), at(100)] },
    { id: 'way/2', tags: { highway: 'primary', bridge: 'yes', layer: '1' }, coords: [at(100), at(200), at(300)] },
    { id: 'way/3', tags: { highway: 'residential', bridge: 'yes' }, coords: [at(200), at(200, 80)] },
  ]
  const { found: edges, onEdge } = structureEdges()
  buildStreetGraph(ways, { bounds: [-81, 35, -80, 36], profile: 'driving', onEdge })
  expect(edges.map(e => [e.edge, e.way])).toEqual([[1, 2], [2, 2], [3, 3]])

  const deck = deckCarrier({
    id: 'd', layer: 1, kind: 'road', ways: ['2'], edges: [4, 4], step: 50, heights: [200, 205, 210, 210, 210], ground: [200, 200, 200, 200, 200], coords: [100, 150, 200, 250, 300].map(n => at(n)),
  })!
  const all = await edgeStructures(edges, { tags: async () => { throw new Error('known already') }, decks: async () => [{ ...deck, source: 'surveyed' }], tunnels: async () => [] })
  expect(all.map(s => [s.edge, s.kind, s.deck, s.source])).toEqual([[1, 'bridge', 'd', 'surveyed'], [2, 'bridge', 'd', 'surveyed'], [3, 'bridge', undefined, undefined]])
  expect(all[0].profile![0]).toEqual([0, 200, 0])
  expect(all[0].profile!.at(-1)![1]).toBeCloseTo(210, 0)
  expect(all[1].profile!.map(p => p[1])).toEqual([210, 210])
})

test('a graph without bridges asks nothing', async () => {
  const never = async () => { throw new Error('asked') }
  expect(await edgeStructures([], { tags: never, decks: never, tunnels: never })).toEqual([])
})

test('a walking graph lists its footbridge, and a tunnel past the time for tunnels without a height', async () => {
  const { found, onEdge } = structureEdges()
  buildStreetGraph([
    { id: 'way/1', tags: { highway: 'motorway', bridge: 'yes' }, coords: [at(0, 50), at(300, 50)] },
    { id: 'way/2', tags: { highway: 'footway', bridge: 'yes', layer: '1' }, coords: [at(100), at(200)] },
    { id: 'way/3', tags: { highway: 'footway', tunnel: 'yes', layer: '-1' }, coords: [at(200), at(300)] },
  ], { bounds: [-81, 35, -80, 36], onEdge })
  let asked = 0
  const source = { tags: async () => new Map(), decks: async () => [], tunnels: async () => { asked++; return [] } }
  expect(await edgeStructures(found, source, 0)).toEqual([
    { edge: 0, startDistance: 0, endDistance: 100, kind: 'bridge', layer: 1, ways: [2] },
    { edge: 1, startDistance: 0, endDistance: 100, kind: 'tunnel', layer: -1, ways: [3] },
  ])
  expect(asked).toBe(0)
  await edgeStructures(found, source)
  expect(asked).toBeGreaterThan(0)
})

test('slow decks and tunnels share a deadline and keep their mapped extents without a height', async () => {
  const edges = [
    { edge: 3, way: 10, tags: { bridge: 'yes', layer: '2' }, coords: [at(0), at(100)] },
    { edge: 5, way: 11, tags: { tunnel: 'yes', layer: '-1' }, coords: [at(100), at(200)] },
  ]
  let decks = 0, tunnels = 0
  let requested: number[] = []
  const source = {
    tags: async () => new Map(),
    decks: (ids: number[]) => { decks++; requested = ids; return new Promise<never>(() => {}) },
    tunnels: () => { tunnels++; return new Promise<never>(() => {}) },
  }
  const expected: Awaited<ReturnType<typeof edgeStructures>> = [
    { edge: 3, kind: 'bridge', layer: 2, ways: [10], startDistance: 0, endDistance: 100 },
    { edge: 5, kind: 'tunnel', layer: -1, ways: [11], startDistance: 0, endDistance: 100 },
  ]
  expect(await edgeStructures(edges, source, 0)).toEqual(expected)
  expect([decks, tunnels]).toEqual([0, 0])
  expect(await edgeStructures(edges, source, 100)).toEqual(expected)
  expect(await edgeStructures(edges, source, 40)).toEqual(expected)
  expect([decks, tunnels]).toEqual([1, 1])
  expect(requested).toEqual([10])
  const failed = async () => { throw new Error('height store unavailable') }
  expect(await edgeStructures(edges, { ...source, decks: failed, tunnels: failed })).toEqual(expected)
}, 1000)

test('an interrupted deck batch also leaves unstarted batches eligible for retry', async () => {
  const edges = Array.from({ length: 201 }, (_, edge) => ({
    edge, way: edge + 1, tags: { bridge: 'yes' }, coords: [at(0), at(100)],
  }))
  let reads = 0
  const source = {
    tags: async () => new Map(), tunnels: async () => [],
    decks: () => { reads++; return new Promise<never>(() => {}) },
  }
  for (const budget of [0, 50, 50]) {
    const interrupted = new Set<number>()
    const result = await edgeStructures(edges, source, budget, e => interrupted.add(e.edge))
    expect(interrupted.size).toBe(201)
    expect(result).toHaveLength(201)
    expect(result.every(s => !s.profile)).toBe(true)
  }
  expect(reads).toBe(1)
}, 1000)

test('a long tunnel can finish more tiles than the concurrent read limit', async () => {
  const edges = [{ edge: 0, way: 1, tags: { tunnel: 'yes' }, coords: [at(0), at(12000)] }]
  let reads = 0, active = 0, peak = 0, retries = 0
  const source = {
    tags: async () => new Map(), decks: async () => [],
    tunnels: async () => {
      reads++
      peak = Math.max(peak, ++active)
      await Promise.resolve()
      active--
      return []
    },
  }
  await edgeStructures(edges, source, 380, () => retries++)
  expect(reads).toBeGreaterThan(4)
  expect(peak).toBeLessThanOrEqual(4)
  expect(retries).toBe(0)
})
