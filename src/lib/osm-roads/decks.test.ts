import { describe, expect, test } from 'bun:test'
import { decodeRoadTile } from './decode'
import { decodeDecks, deckWithin, encodeDecks, type TileDeck } from './decks'
import { encodeRoadTile } from './format'

const line = (count: number) => Array.from({ length: count }, (_, i) => [-73.9985 + i * 6e-5, 40.7061 - i * 3e-5].map((v) => Math.round(v * 1e7) / 1e7) as [number, number])
const ROAD: TileDeck = {
  kind: 'road', layer: 1, what: 'primary', grounded: [true, false], whole: [true, true],
  ways: [1_400_000_000_000, 375_157_262], points: line(5), heights: [3.21, 9.4, 14.07, 17.9, -0.62], edges: [[4.5, 5.2]],
}
const RAIL: TileDeck = { ...ROAD, kind: 'rail', layer: -1, what: 'subway', grounded: [false, true], edges: ROAD.points.map((_, i) => [2.5 + i / 10, 2.4]) }

describe('decks in a road tile', () => {
  test('come back as they went in', () => {
    expect(decodeDecks(encodeDecks([ROAD, RAIL]))).toEqual([ROAD, RAIL])
  })

  test('lie after the ways, where a reader that knows none stops', () => {
    const roads = encodeRoadTile({ z: 15, x: 9649, y: 12315, margin: 250, fastMargin: 1000, nodes: [], ways: [] })
    const tile = decodeRoadTile(Buffer.concat([roads, encodeDecks([ROAD])]))
    expect(tile.end).toBe(roads.length)
    expect(tile.decks).toEqual([ROAD])
    expect(decodeRoadTile(roads).decks).toEqual([])
  })

  test('are read past other parts a later version may add', () => {
    const other = Buffer.concat([Buffer.from('NEXT'), Buffer.from([3, 1, 2, 3])])
    expect(decodeDecks(Buffer.concat([other, encodeDecks([RAIL]), other]))).toEqual([RAIL])
  })

  test('carry a road on the ground as one, which is no deck', () => {
    const road = { ...ROAD, onGround: true }
    expect(decodeDecks(encodeDecks([road, RAIL]))).toEqual([road, RAIL])
  })

  test('take about five bytes a height', () => {
    const points = line(300)
    const long = { ...ROAD, points, heights: points.map((_, i) => 40 - ((i - 150) / 25) ** 2) }
    expect(encodeDecks([long]).length).toBeLessThan(300 * 5)
  })
})

describe('deckWithin', () => {
  const [w, , e] = [ROAD.points[1][0], 0, ROAD.points[2][0]]
  test('keeps the stretch inside and one point beyond, and says it is cut', () => {
    const part = deckWithin(RAIL, [w + 1e-6, 40, e - 1e-6, 41])!
    expect(part.points).toEqual(RAIL.points.slice(1, 3))
    expect(part.heights).toEqual([9.4, 14.07])
    expect(part.edges).toEqual(RAIL.edges.slice(1, 3))
    expect(part.whole).toEqual([false, false])
    expect(deckWithin(RAIL, [-74, 40, e - 1e-6, 41])!.whole).toEqual([true, false])
  })
  test('is nothing outside', () => {
    expect(deckWithin(ROAD, [-73, 40, -72, 41])).toBeNull()
  })
})
