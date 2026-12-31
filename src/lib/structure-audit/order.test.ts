import { describe, expect, it } from 'bun:test'
import { mercator, type Point } from '../bridge-decks/profile'
import { overs, turns, wronged, type Shape } from './order'

const east = (n: number, lat = 40.7): Point[] => Array.from({ length: n }, (_, i) => mercator(-74 + i / 15000, lat))
const north = (n: number, lng: number): Point[] => Array.from({ length: n }, (_, i) => mercator(lng, 40.699 + (i * 0.002) / (n - 1)))
const shape = (id: string, points: Point[], over: Partial<Shape> = {}): Shape => ({ id, kind: 'road', layer: 1, points, edges: [4, 4], sides: null, ...over })
const level = (s: Shape, z: number) => s.points.map(() => z)

describe('turns', () => {
  it('finds a crossing whose decks change places or lose their room, walkways too', () => {
    for (const kind of ['road', 'path', 'rail'] as const) {
      const decks = [shape('low', east(61), { kind }), shape('high', north(31, -73.998), { layer: 2 })]
      const to = (low: number, high: number) => turns(decks, [level(decks[0], 0), level(decks[1], 6)], [level(decks[0], low), level(decks[1], high)]).map(t => t.kind)
      expect(to(8, 6)).toEqual(['order'])
      expect(to(6, 6)).toEqual(['order'])
      expect(to(3, 6)).toEqual(['room'])
      expect(to(0.5, 6)).toEqual([])
      expect(to(20, 27)).toEqual([])
    }
  })

  it('finds a deck of three samples that rises onto the one it lies under', () => {
    const decks = [shape('low', east(3)), shape('high', east(3), { layer: 2 })]
    expect(turns(decks, [level(decks[0], 4), level(decks[1], 11)], [level(decks[0], 11), level(decks[1], 11)])).toHaveLength(1)
  })

  it('leaves decks alone that lie beside each other, and those nobody moved', () => {
    const decks = [shape('one', east(61)), shape('two', east(61, 40.7001))]
    expect(overs(decks)).toEqual([])
    const crossed = [shape('low', east(61)), shape('high', north(31, -73.998))]
    const z = [level(crossed[0], 0), level(crossed[1], 1)]
    expect(turns(crossed, z, z)).toEqual([])
    expect(overs(crossed, () => false)).toEqual([])
  })
})

describe('wronged', () => {
  const pair = (a: number, b: number): [Shape, Shape] => [shape('a', east(2), { layer: a }), shape('b', east(2), { layer: b })]
  it('lets decks that meet close up, and part only as their layers say', () => {
    expect(wronged(0.6, 0.1, pair(1, 1))).toBeNull()
    expect(wronged(0.1, 6, pair(2, 1))).toBeNull()
    expect(wronged(0.1, 6, pair(1, 2))).toBe('order')
    expect(wronged(0.1, 2, pair(2, 1))).toBe('room')
    expect(wronged(0.9, -0.9, pair(1, 1))).toBe('order')
  })
})
