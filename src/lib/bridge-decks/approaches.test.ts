import { describe, expect, it } from 'bun:test'
import { approachHeights, betweenDecks, followed } from './approaches'
import { along, mercator, type Point } from './profile'

/** A road running east from (0, 40), as metres along it. */
const M = 1 / (111320 * Math.cos((40 * Math.PI) / 180))
const at = (x: number, y = 0): Point => mercator(-75 + x * M, 40 + y / 111320)
const d = Array.from({ length: 51 }, (_, i) => i * 3)
const slopes = (z: number[]) => z.slice(1).map((v, i) => (v - z[i]) / 3)

describe('the road on from a deck', () => {
  it('runs straight over the hole its approach was lost to, to where it lands', () => {
    // The deck ends at 10 m; the terrain lies at 4 m for 45 m, then the road is there again.
    const ground = d.map(s => (s < 45 ? 4 : 10))
    const z = approachHeights(10, ground, d, { land: { height: 10, run: 45 } })!
    for (const v of z) expect(v).toBeCloseTo(10, 1)
    expect(z.length * 3).toBeLessThan(75)
  })

  it('carries the road over a hollow of a few metres at the deck\'s end, and over the end alone', () => {
    for (const hole of [1, 4, 12]) {
      const z = approachHeights(10, d.map(s => (s < hole ? 6 : 10)), d, { land: { height: 10, run: 15 } })!
      for (const v of z) expect(v).toBeCloseTo(10, 1)
      expect(z.length * 3).toBeGreaterThan(hole)
      expect(z.length * 3).toBeLessThan(45)
    }
    // It ends just past the hollow, however uneven the ground is farther on.
    const uneven = approachHeights(10, d.map((s, i) => (s < 4 ? 8 : 10 + (i % 4 < 2 ? 0.1 : -0.1))), d, { land: { height: 10, run: 15 } })!
    expect(uneven.length * 3).toBeLessThan(30)
    // One low sample farther on is a flaw of the terrain, not a hollow.
    expect(approachHeights(10, d.map(s => (s === 30 ? 8 : 10)), d)).toBeNull()
  })

  it('stays on the ground past where it lands, though that was found a little under it', () => {
    const z = approachHeights(12, d.map(s => (s < 20 ? 4 : 10)), d, { land: { height: 9.5, run: 30 } })!
    for (const v of z.slice(20)) expect(v).toBeCloseTo(10, 1)
  })

  it('comes down evenly where it is not known to land, never under the ground', () => {
    const z = approachHeights(5, d.map(() => 0), d)!
    expect(z[0]).toBe(5)
    for (const g of slopes(z)) expect(g).toBeLessThanOrEqual(1e-9)
    expect(Math.min(...slopes(z))).toBeGreaterThan(-0.075)
    expect(z[z.length - 1]).toBeCloseTo(0, 1)
  })

  it('comes down by the next junction where it can', () => {
    const z = approachHeights(5, d.map(() => 0), d, { room: 60 })!
    // Rounded into the ground there, so not quite down.
    expect(z[20]).toBeLessThan(0.75)
    expect(z[z.length - 1]).toBeLessThan(0.1)
    expect(Math.min(...slopes(z))).toBeGreaterThan(-0.105)
  })

  it('runs straight from one deck to the next over a hole between them, but not through a rise', () => {
    const short = d.slice(0, 21)
    const z = approachHeights(8, short.map(() => 3), short, { meets: 10 })!
    expect(z[10]).toBeCloseTo(9)
    expect(z[20]).toBe(10)
    expect(approachHeights(8, short.map((_, i) => (i === 10 ? 3 : i > 7 && i < 13 ? 14 : 8)), short, { meets: 8 })).toBeNull()
  })

  it('comes up to a deck far on over the bank lost there as it came down from the last', () => {
    // 120 m on a bank at 26 between decks at 26.5, the last 9 m of it lost at either end.
    const long = d.slice(0, 41)
    const bank = long.map(s => (s < 9 || s > 111 ? 20 : 26))
    // Each deck's own row carries it over the hole there, onto the bank between them.
    const z = betweenDecks(26.5, 26.5, bank, long)!
    expect(z.length).toBeLessThan(15)
    for (const v of z) expect(Math.abs(v - 26.2)).toBeLessThan(0.45)
    // A deck higher over its bank has the road come down along it: one row then, from deck to deck.
    const high = betweenDecks(28.5, 28.5, bank, long)!
    expect(high).toHaveLength(41)
    expect(high[20]).toBeLessThan(26.6)
    expect(high[40]).toBe(28.5)
  })

  it('runs straight between decks far apart where it would stand over the ground all along', () => {
    const long = d.slice(0, 41)
    expect(betweenDecks(27, 25, long.map(() => 20), long)![20]).toBeCloseTo(26, 1)
    // Low decks have the ground between them.
    expect(betweenDecks(22, 22, long.map(() => 20), long)![20]).toBeCloseTo(20, 0)
  })

  it('has no heights of its own where the deck ends on the ground', () => {
    expect(approachHeights(5, d.map(s => 5 + s * 0.02), d)).toBeNull()
  })

  it('is followed from way to way, to where none carries on', () => {
    const deck = [at(-60), at(0)]
    const road = followed(deck, 1, [{ id: 1, points: [at(0), at(40)] }, { id: 2, points: [at(80), at(40)] }, { id: 3, points: [at(40), at(40, 50)] }])!
    expect(road.ways.map(w => w.id)).toEqual([1, 2])
    expect(road.whole).toBe(true)
    expect(along(road.points).at(-1)!).toBeCloseTo(80, 0)
    expect(followed(deck, 0, [{ id: 1, points: [at(0), at(40)] }])).toBeNull()
  })
})
