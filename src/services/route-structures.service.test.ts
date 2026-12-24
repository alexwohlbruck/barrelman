import { describe, expect, test } from 'bun:test'
import { mercator } from '../lib/bridge-mesh/decks'
import type { Carrier } from '../lib/route-structures/profile'
import { deckCarrier, getRouteStructures, type RouteStructureSource } from './route-structures.service'

const metre = 1 / 111_320
/** Points due north, so many metres on. */
const north = (...metres: number[]) => metres.map(m => [-80.85, 35.2 + m * metre, 200])
const distances = [0, 100, 300, 400]
const details = { osm_way_id: [[0, 1, 1], [1, 2, 2], [2, 3, 3]], road_environment: [[0, 1, 'road'], [1, 2, 'bridge'], [2, 3, 'road']] }
const deck = deckCarrier({
  id: 'b/2', layer: 1, kind: 'road', ways: ['2'], edges: [4, 4], step: 50, heights: [200, 206, 206, 206, 200], ground: [200, 200, 199, 200, 200],
  coords: north(100, 200, 300).map(c => c.slice(0, 2)),
})!

const source = (over: Partial<RouteStructureSource> = {}): RouteStructureSource => ({
  tags: async () => new Map([[1, {}], [2, { bridge: 'yes', layer: '1' }], [3, {}]]),
  decks: async () => [deck],
  tunnels: async () => [],
  ...over,
})
const input = { coordinates: north(...distances), distances, details }

describe('getRouteStructures', () => {
  test('a bridge has the heights of its deck', async () => {
    const all = (await getRouteStructures(input, source()))!
    expect(all).toHaveLength(1)
    expect(all[0]).toMatchObject({ startDistance: 100, endDistance: 300, kind: 'bridge', layer: 1, ways: [2], deck: 'b/2' })
    expect(all[0]).not.toHaveProperty('source')
    expect(all[0].profile![0]).toEqual([100, 200, 0])
    // The vertex half way holds the sample there.
    expect(all[0].profile!.find(p => Math.abs(p[0] - 200) < 0.2)!.slice(1)).toEqual([206, 7])
  })

  test('a bridge says what its heights rest on', async () => {
    expect((await getRouteStructures(input, source({ decks: async () => [{ ...deck, source: 'mapped' }] })))![0].source).toBe('mapped')
  })

  test('looks for decks only around the bridge and the ways next to it', async () => {
    let asked: { ways: number[]; boxes: number[][] } | undefined
    const far = { coordinates: north(0, 100, 300, 400, 5000), distances: [0, 100, 300, 400, 5000], details: { osm_way_id: [...details.osm_way_id, [3, 4, 4]], road_environment: details.road_environment } }
    await getRouteStructures(far, source({ decks: async (ways, boxes) => (asked = { ways, boxes }, []) }))
    expect([...asked!.ways].sort()).toEqual([1, 2, 3, 4])
    expect(asked!.boxes).toHaveLength(4)
  })

  test('without decks in time the bridge is there, its height not', async () => {
    expect(await getRouteStructures(input, source({ decks: async () => [] }))).toEqual([{ startDistance: 100, endDistance: 300, kind: 'bridge', layer: 1, ways: [2] }])
  })

  test('without tags the graph still says where the bridge is', async () => {
    expect((await getRouteStructures(input, source({ tags: async () => new Map() })))![0]).toMatchObject({ kind: 'bridge', layer: 1, deck: 'b/2' })
  })

  test('a tunnel is read from the tiles it runs through', async () => {
    const points = north(50, 350).map(c => mercator([c[0], c[1]]))
    const bore: Carrier = { kind: 'tunnel', ways: [2], points, heights: [192, 192], lifts: [-8, -8], half: 4, source: 'estimated' }
    const tiles: string[] = []
    const all = await getRouteStructures(input, source({
      tags: async () => new Map([[1, {}], [2, { tunnel: 'yes', layer: '-1' }], [3, {}]]),
      decks: async () => { throw new Error('no bridge to ask about') },
      tunnels: async tile => { tiles.push(tile.join()); return [bore] },
    }))
    expect(new Set(tiles).size).toBe(tiles.length)
    expect(all!.find(s => s.kind === 'tunnel')).toMatchObject({ layer: -1, ways: [2], profile: [[100, 192, -8], [300, 192, -8]] })
  })

  test('a path on the ground has none, and one not looked up says nothing', async () => {
    expect(await getRouteStructures(input, source({ tags: async () => new Map([[1, {}], [2, {}], [3, {}]]), decks: async () => [] }))).toEqual([])
    expect(await getRouteStructures({ ...input, details: {} }, source())).toBeUndefined()
    expect(await getRouteStructures({ ...input, distances: [0, 100, 300, 300_001] }, source())).toBeUndefined()
    expect(await getRouteStructures(input, source({ tags: async () => { throw new Error('down') } }))).toBeUndefined()
  })
})
