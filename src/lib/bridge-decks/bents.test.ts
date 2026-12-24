import { describe, expect, it } from 'bun:test'
import { bents, crossingsOf, BENT_SPACING } from './bents'
import { buildDecks, type DeckInput } from './build'
import { along, box, grow, mercator, type Point, type Way } from './profile'

const east = (m: number, north = 0): Point =>
  mercator(-87.63 + m / (111320 * Math.cos((41.88 * Math.PI) / 180)), 41.88 + north / 111070)
const ground = (metres: number) => ({ async load() {}, at: () => metres })
const track = (id: number, north: number, from = 0, to = 300): Way =>
  ({ id, points: [east(from, north), east(to, north)], kind: 'rail', layer: 1, width: 5, pins: [{ vertex: 0, height: 210 }, { vertex: 1, height: 210 }] })
const build = (ways: Way[], over: Partial<DeckInput> = {}) =>
  buildDecks({ ways, onGround: new Set(), outlines: [], kerbs: [], crossed: [], water: [], wikidata: new Map(), ...over }, ground(200))
/** A street under the tracks, `half` metres to either side of north 0. */
const street = (half = 7) => ({ kind: 'road' as const, points: [east(-50), east(350)], half })

describe('bents', () => {
  it('stand across a street under an elevated track, off its carriageway and evenly apart', async () => {
    const [deck] = await build([track(1, 0)], { crossed: [street()] })
    expect(deck.piers).toEqual([])
    expect(deck.bents!.length).toBeGreaterThan(15)
    for (const b of deck.bents!) {
      expect(b.left).toBeGreaterThanOrEqual(7 + 1)
      expect(b.right).toBeGreaterThanOrEqual(7 + 1)
      expect(Math.max(b.left, b.right)).toBeLessThan(12)
    }
    const steps = deck.bents!.slice(1).map((b, i) => b.at - deck.bents![i].at)
    expect(Math.min(...steps)).toBeCloseTo(BENT_SPACING, 0)
  })

  it('are none where piers stand, nor under a road', async () => {
    const [free] = await build([track(1, 0)])
    expect(free.piers.length).toBeGreaterThan(5)
    expect(free.bents).toEqual([])
    const [road] = await build([{ ...track(1, 0), kind: 'road' }], { crossed: [street()] })
    expect(road.bents).toEqual([])
  })

  it('carry the tracks side by side on one row of frames', async () => {
    const decks = await build([track(1, -2.2), track(2, 2.2, 1, 299)], { crossed: [street()] })
    const all = decks.flatMap(d => d.bents!)
    expect(all.length).toBeGreaterThan(15)
    expect(all.length).toBeLessThan(22)
    for (const b of all) expect(b.left + b.right).toBeGreaterThan(2 * (7 + 1))
  })

  it('leave a wide crossing street, a freeway and a crosswalk open', async () => {
    const [deck] = await build([track(1, 0)], {
      crossed: [street(), { kind: 'road', points: [east(150, -80), east(150, 80)], half: 12 }, { kind: 'path', points: [east(60, -9), east(60, 9)] }, { kind: 'path', points: [east(-50, 9), east(350, 9)] }],
    })
    // The sidewalk along the street does not keep the frames away.
    expect(deck.bents!.length).toBeGreaterThan(12)
    for (const { at } of deck.bents!) {
      expect(Math.abs(at - 150)).toBeGreaterThan(12)
      expect(Math.abs(at - 60)).toBeGreaterThan(2)
    }
    const [over] = await build([track(1, 0, 0, 80)], { crossed: [{ kind: 'road', points: [east(40, -80), east(40, 80)], half: 38 }] })
    expect(over.bents).toEqual([])
  })

  it('stand in no building, but may stand beside one', async () => {
    const house = (from: number, to: number, south: number, north: number) => [[east(from, south), east(to, south), east(to, north), east(from, north), east(from, south)]]
    // Houses right behind the sidewalk leave the row as it is.
    const beside = await build([track(1, 0)], { crossed: [street()], buildings: [house(0, 300, 12, 30), house(0, 300, -30, -12)] })
    const alone = await build([track(1, 0)], { crossed: [street()] })
    expect(beside[0].bents).toEqual(alone[0].bents)
    // One that reaches to the kerb on one side takes the frames away there.
    const [deck] = await build([track(1, 0)], { crossed: [street()], buildings: [house(100, 200, 7.5, 30)] })
    expect(deck.bents!.length).toBeGreaterThan(8)
    expect(deck.bents!.every(b => b.at < 100 || b.at > 200)).toBe(true)
    // Its yard is free.
    const [ring] = house(100, 200, 7.5, 30)
    const [yard] = await build([track(1, 0)], { crossed: [street()], buildings: [[ring, house(101, 199, 7.6, 29)[0]]] })
    expect(yard.bents!.some(b => b.at > 110 && b.at < 190)).toBe(true)
  })

  it('leave piers out of buildings too', async () => {
    const yard = [[east(100, -20), east(200, -20), east(200, 20), east(100, 20), east(100, -20)]]
    const [deck] = await build([{ ...track(1, 0), kind: 'road' }], { buildings: [yard] })
    const [open] = await build([{ ...track(1, 0), kind: 'road' }])
    expect(open.piers.some(p => p > 105 && p < 195)).toBe(true)
    expect(deck.piers.some(p => p > 100 && p < 200)).toBe(false)
    expect(deck.piers.length).toBeGreaterThan(3)
  })

  it('say which side is which', () => {
    const points = [east(0), east(100)]
    const d = along(points)
    const below = { ways: [], surfaces: [], decks: [{ points: [east(0, 4), east(100, 4)], half: 2, reach: grow(box([east(0, 4), east(100, 4)]), 5) }] }
    const [[one]] = bents([{ chain: { points, edges: [2.5, 2.5], kind: 'rail' }, d, z: [10, 10], piers: [], high: () => true, below }])
    // Mercator's y runs south, so the left in the sense of `edges` is the south, and what lies north pushes the right column out.
    expect(one.left).toBe(3)
    expect(one.right).toBeGreaterThan(4 + 2 + 1)
  })

  it('find a crossing only where a path meets a road', () => {
    const way = (kind: 'road' | 'path', points: Point[], half: number) => ({ kind, points, half, reach: grow(box(points), half + 1) })
    const ways = [way('road', [east(0), east(100)], 6), way('path', [east(50, -20), east(50, 20)], 1), way('path', [east(0, 8), east(100, 8)], 1)]
    const found = crossingsOf(ways, grow(box([east(0), east(100)]), 40))
    expect(found).toHaveLength(1)
    expect(along(found[0].points)[1]).toBeCloseTo(2 * (6 + 2), 0)
  })
})
