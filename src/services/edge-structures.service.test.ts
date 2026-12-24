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
