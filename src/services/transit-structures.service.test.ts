import { describe, expect, test } from 'bun:test'
import { mercator } from '../lib/bridge-mesh/decks'
import type { HeightSource } from '../lib/line-elevation/sources'
import { addLegStructures, legPath, type LegStructureSource } from './transit-structures.service'

const metre = 1 / 111_320
const north = (from: number, to: number, step = 100, east = 0): [number, number][] =>
  Array.from({ length: Math.round((to - from) / step) + 1 }, (_, i) => [-73.9 + east * metre * 1.32, 40.7 + (from + i * step) * metre])
const track = (from: number, to: number, lift: number, over: Partial<HeightSource> = {}): HeightSource => {
  const points = north(from, to, 10).map(c => mercator(c))
  return { points, heights: points.map(() => 20 + lift), lifts: points.map(() => lift), relative: false, half: 4, kind: 'rail', ways: [7], deck: { id: 'el', layer: 2 }, ...over }
}
const leg = (mode: string, coordinates: [number, number][], transitLeg = true) => ({ mode, transitLeg, geometry: { coordinates } }) as Parameters<typeof addLegStructures>[0][number]['legs'][number]
const source = (sources: HeightSource[], over: Partial<LegStructureSource> = {}): LegStructureSource => ({ tile: async () => sources, heightSources: async () => new Map(), ...over })

describe('addLegStructures', () => {
  test('a train on an elevated line has its height, drawn a little off the track', async () => {
    const ride = leg('SUBWAY', north(0, 1000, 100, 10))
    await addLegStructures([{ legs: [ride] }], source([track(0, 1000, 9)]))
    expect(ride.structures).toHaveLength(1)
    expect(ride.structures![0]).toMatchObject({ kind: 'bridge', layer: 2, deck: 'el', ways: [7], startDistance: 0 })
    expect(ride.structures![0]).not.toHaveProperty('source')
    expect(ride.structures![0].profile!.every(p => p[1] === 29 && p[2] === 9)).toBe(true)
    const all = legPath(ride.geometry!.coordinates)!.distances
    expect(ride.structures![0].endDistance).toBeCloseTo(all[all.length - 1], 0)
  })

  test('one under the elevated line keeps to its tunnel, and a bus to the street', async () => {
    const [train, bus] = [leg('SUBWAY', north(0, 1000)), leg('BUS', north(0, 1000))]
    const tunnel = track(0, 1000, -9, { deck: undefined, ways: [8], relative: true, heights: north(0, 1000, 10).map(() => -9) })
    await addLegStructures([{ legs: [train, bus] }], source([tunnel, track(300, 700, 9)]))
    expect(train.structures!.map(s => [s.kind, s.ways])).toEqual([['tunnel', [8]]])
    expect(train.structures![0].profile!.every(p => p[1] === null && p[2] === -9)).toBe(true)
    expect(bus.structures).toEqual([])
  })

  test('a deck says what its heights rest on, and a ride in two itineraries is read once', async () => {
    let reads = 0
    const [a, b] = [leg('SUBWAY', north(0, 300)), leg('SUBWAY', north(0, 300))]
    await addLegStructures([{ legs: [a] }, { legs: [b] }], source([track(0, 300, 9)], { heightSources: async ids => { reads++; return new Map(ids.map(id => [id, 'surveyed'])) } }))
    expect([a, b].map(l => l.structures![0].source)).toEqual(['surveyed', 'surveyed'])
    expect(reads).toBe(1)
  })

  test('walks, ferries, stops joined by straight lines and late answers carry none', async () => {
    const legs = [leg('WALK', north(0, 300), false), leg('FERRY', north(0, 300)), leg('SUBWAY', north(0, 3000, 1500))]
    await addLegStructures([{ legs }], source([track(0, 3000, 9)]))
    expect(legs.map(l => l.structures)).toEqual([undefined, undefined, undefined])
    const late = leg('SUBWAY', north(0, 300))
    await addLegStructures([{ legs: [late] }], source([], { tile: () => new Promise(() => {}) }), 20)
    expect(late.structures).toBeUndefined()
    await addLegStructures([{ legs: [late] }], source([], { tile: async () => { throw new Error('down') } }), 20)
    expect(late.structures).toBeUndefined()
  })
})

test('a stalled source label cannot extend the shared deadline or discard the bridge', async () => {
  const ride = leg('SUBWAY', north(0, 300))
  await addLegStructures([{ legs: [ride] }], source([track(0, 300, 9)], { heightSources: () => new Promise(() => {}) }), 40)
  expect(ride.structures?.[0].kind).toBe('bridge')
  expect(ride.structures?.[0].source).toBeUndefined()
}, 1000)

test('past the deadline, no new tiles start and the response cannot change in the background', async () => {
  let reads = 0
  const ride = leg('SUBWAY', north(0, 30_000))
  let finish!: (sources: HeightSource[]) => void
  const wait = new Promise<HeightSource[]>(resolve => { finish = resolve })
  const slow = source([], { tile: async () => { reads++; return wait } })
  await addLegStructures([{ legs: [ride] }], slow, 0)
  expect(reads).toBe(0)
  await addLegStructures([{ legs: [ride] }], slow, 30)
  const started = reads
  expect(started).toBeGreaterThan(0)
  expect(started).toBeLessThanOrEqual(3)
  finish([])
  await Bun.sleep(1)
  expect(reads).toBe(started)
  expect(ride.structures).toBeUndefined()
})

test('a gap in a deep subway bore does not bring the ride to the surface', async () => {
  const ride = leg('SUBWAY', north(0, 1000))
  const bores = [track(0, 400, -9, { deck: undefined }), track(700, 1000, -9, { deck: undefined, ways: [8] })]
  await addLegStructures([{ legs: [ride] }], source(bores))
  expect(ride.structures?.map(s => s.kind)).toEqual(['tunnel', 'ground', 'tunnel'])
  expect(ride.structures!.flatMap(s => s.profile!.map(p => p[2]))).toEqual([-9, -9, -9, -9, -9, -9])
})
