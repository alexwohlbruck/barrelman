import { describe, expect, it } from 'bun:test'
import { edgePoints, mercator, resample, type Point } from './profile'
import { CAP_MAX, heldTo, shapeDecks, within } from './shape'

// Metres east and north of a point in Charlotte. A deck running east has its
// left side to the south: left is the side `edgePoints` offsets toward.
const at = (east: number, north = 0): Point =>
  mercator(-80.83 + east / (111320 * Math.cos((35.22 * Math.PI) / 180)), 35.22 + north / 110574)
const deck = (from: number, to: number, north = 0, half = 4, layer = 1) =>
  ({ points: resample([at(from, north), at(to, north)], 6), edges: [half, half] as [number, number], layer, outline: 'way/1' })
const outline = (id: string, corners: Array<[number, number]>) => ({ id, rings: [[...corners, corners[0]].map(([e, n]) => at(e, n))] })

describe('shapeDecks', () => {
  it('follows an outline that widens along the deck', () => {
    // 6 m either side at the west end, 12 m at the east.
    const flare = outline('way/1', [[0, 6], [60, 12], [60, -12], [0, -6]])
    const [shape] = shapeDecks([deck(0, 60)], [flare], [[false, false]])
    const [left, right] = shape!.sides
    expect(left[1]).toBeCloseTo(6.6, 0)
    expect(left[5]).toBeCloseTo(9, 0)
    expect(right[8]).toBeCloseTo(10.8, 0)
    expect(left[0]).toBeLessThan(left[9])
  })

  it('keeps to its own outline where it passes under another bridge\'s', () => {
    // A ramp 5 m either side in its own outline, crossing under a bridge whose outline runs 40 m across it.
    const own = outline('way/1', [[0, 5], [120, 5], [120, -5], [0, -5]])
    const over = outline('way/2', [[50, 40], [70, 40], [70, -40], [50, -40]])
    const [shape] = shapeDecks([deck(0, 120)], [over, own], [[false, false]])
    expect(Math.max(...shape!.sides[0], ...shape!.sides[1])).toBeCloseTo(5, 0)
  })

  it('never narrows a deck below its carriageway', () => {
    const tight = outline('way/1', [[0, 2], [60, 2], [60, -2], [0, -2]])
    const [shape] = shapeDecks([deck(0, 60, 0, 4)], [tight], [[false, false]])
    expect(Math.min(...shape!.sides[0], ...shape!.sides[1])).toBe(4)
  })

  it('leaves a deck in no outline alone', () => {
    const far = outline('way/1', [[0, 100], [60, 100], [60, 90], [0, 90]])
    expect(shapeDecks([deck(0, 60)], [far], [[false, false]])).toEqual([null])
    // Nor one not named for the outline it lies in, as a rail deck is not.
    const wide = outline('way/1', [[0, 15], [60, 15], [60, -15], [0, -15]])
    expect(shapeDecks([{ ...deck(0, 60), outline: null }], [wide], [[false, false]])).toEqual([null])
  })

  it('splits an outline between twin carriageways, each reaching its own side', () => {
    // Centrelines 16 m apart in one outline 32 m across.
    const both = outline('way/1', [[0, 16], [60, 16], [60, -16], [0, -16]])
    const [north, south] = shapeDecks([deck(0, 60, 8), deck(0, 60, -8)], [both], [[false, false], [false, false]])
    const middle = 5
    // North deck: its right (north) side runs to the outline, its left meets the south deck's halfway.
    expect(north!.sides[1][middle]).toBeCloseTo(8, 0)
    expect(north!.sides[0][middle]).toBeCloseTo(8, 0)
    expect(south!.sides[1][middle] + north!.sides[0][middle]).toBeCloseTo(16, 0)
  })

  it('splits the room between twins of different widths so their edges meet', () => {
    const both = outline('way/1', [[0, 16], [60, 16], [60, -16], [0, -16]])
    const north = { ...deck(0, 60, 8), edges: [4, 7] as [number, number] }
    const [n, s] = shapeDecks([north, deck(0, 60, -8)], [both], [[false, false], [false, false]])
    // North's left (south) side and south's right (north) side meet halfway between their carriageways.
    expect(n!.sides[0][5]).toBeCloseTo(s!.sides[1][5], 2)
    expect(n!.sides[0][5] + s!.sides[1][5]).toBeCloseTo(16, 0)
  })

  // A main line 0-120 m in an outline 28 m across.
  const main = outline('way/1', [[-10, 14], [130, 14], [130, -14], [-10, -14]])
  const slope = (from: number, metres: number, degrees: number, north = 0) => {
    const r = (degrees * Math.PI) / 180
    return { ...deck(0, 0), points: resample([at(from, north), at(from + metres * Math.cos(r), north - metres * Math.sin(r))], 6) }
  }
  const unpinched = (side: number[]) => expect(Math.min(...side)).toBeGreaterThan(13.5)

  it('splits a main line with a ramp leaving it only on the ramp\'s side', () => {
    // The ramp leaves at 60 m, heading 11 degrees south: to the main line's left.
    const [shape] = shapeDecks([deck(0, 120), slope(60, 60, 11)], [main], [[true, true], [false, true]])
    unpinched(shape!.sides[1])
    unpinched(shape!.sides[0].slice(0, 10))
    expect(shape!.sides[0][14]).toBeLessThan(8)
  })

  it('splits a main line with a ramp ending short of it only on the ramp\'s side', () => {
    // A ramp 30 degrees off ending 4.5 m south of the main line at 70 m: run
    // on, it would cross it 9 m on, and run 11 m past on its far side.
    const ramp = slope(70, 50, 30, -4.5)
    ramp.points.reverse()
    const [shape] = shapeDecks([deck(0, 120, 0, 3), ramp], [main], [[true, true], [true, false]])
    unpinched(shape!.sides[1])
  })

  it('is not pinched by the next deck of its road, carrying on at a bend', () => {
    const next = { ...deck(0, 0), points: resample([at(60), at(120, 6)], 6) }
    const [shape] = shapeDecks([deck(0, 60), next], [main], [[true, false], [false, true]])
    unpinched(shape!.sides[0])
    unpinched(shape!.sides[1])
  })

  it('is not pinched by a deck crossing over it', () => {
    const wide = outline('way/1', [[0, 10], [60, 10], [60, -10], [0, -10]])
    const over = { points: resample([at(10, -40), at(50, 40)], 6), edges: [4, 4] as [number, number], layer: 2, outline: null }
    const [shape] = shapeDecks([deck(0, 60), over], [wide], [[false, false], [false, false]])
    expect(Math.min(...shape!.sides[0].slice(1, -1))).toBeCloseTo(10, 0)
  })

  it('holds decks near their lanes in an outline carrying a junction, which is drawn round the whole interchange', () => {
    const plaza = outline('way/1', [[0, 40], [120, 40], [120, -40], [0, -40]])
    const crossing = { ...deck(0, 0), points: resample([at(60, -38), at(60, 38)], 6) }
    const [main, cross] = shapeDecks([deck(0, 120), crossing], [plaza], [[false, false], [false, false]])
    for (const shape of [main!, cross!]) expect(Math.max(...shape.sides[0], ...shape.sides[1])).toBeLessThanOrEqual(heldTo(4) + 1e-9)
    // Alone in it, a deck reaches out to the outline.
    const [alone] = shapeDecks([deck(0, 120)], [plaza], [[false, false]])
    expect(Math.min(...alone!.sides[0].slice(1, -1))).toBeGreaterThan(heldTo(4) + 2)
  })

  it('tells an outline that is one deck with a junction on it', () => {
    const plaza = outline('way/1', [[0, 40], [120, 40], [120, -40], [0, -40]])
    const crossing = { ...deck(0, 0), points: resample([at(60, -38), at(60, 38)], 6) }
    const none: [boolean, boolean] = [false, false]
    const whole = (decks: Array<ReturnType<typeof deck>>) => shapeDecks(decks, [plaza], decks.map(() => none)).map(s => s!.whole)
    expect(whole([deck(0, 120), crossing])).toEqual([true, true])
    // A road over the junction on a layer of its own is a second deck.
    expect(whole([deck(0, 120), crossing, deck(0, 120, 20, 4, 2)])).toEqual([false, false, false])
    // Without a junction its roads share all of it between them.
    expect(whole([deck(0, 120, -15), deck(0, 120, 15)])).toEqual([false, false])
  })

  it('moves a grounded end to the skewed end of its outline', () => {
    // The west end of the outline is skewed: its south corner 8 m short of the
    // deck's start, its north corner 8 m past it; the east end is square.
    const skew = outline('way/1', [[-8, 6], [60, 6], [60, -6], [8, -6]])
    const [shape] = shapeDecks([deck(0, 60)], [skew], [[true, true]])
    const [startLeft, startRight, endLeft, endRight] = shape!.caps
    // Left is south: trimmed back to the outline; right (north) runs on past
    // the start. Each corner is taken half a metre in from the edge, 5.5 m out.
    expect(startLeft).toBeCloseTo(8 - 0.5 * (16 / 12), 0)
    expect(startRight).toBeCloseTo(-(8 - 0.5 * (16 / 12)), 0)
    expect(Math.abs(endLeft)).toBeLessThan(0.1)
    expect(Math.abs(endRight)).toBeLessThan(0.1)
  })

  it('leaves an end resting on another deck, and one far from its outline end, where it is', () => {
    const skew = outline('way/1', [[-8, 6], [60, 6], [60, -6], [8, -6]])
    expect(shapeDecks([deck(0, 60)], [skew], [[false, false]])[0]!.caps).toEqual([0, 0, 0, 0])
    const long = outline('way/1', [[-CAP_MAX - 30, 6], [60, 6], [60, -6], [-CAP_MAX - 30, -6]])
    expect(shapeDecks([deck(0, 60)], [long], [[true, false]])[0]!.caps).toEqual([0, 0, 0, 0])
  })

  it('keeps every member of a junction carried on a bridge inside its outline', () => {
    // A diamond 60 m across carrying a crossroads: no square line from either road may reach out of it.
    const diamond = outline('way/1', [[30, 0], [0, 30], [-30, 0], [0, -30]])
    // The same, a metre out all round: outlines are traced by hand.
    const slack = outline('way/1', [[31.5, 0], [0, 31.5], [-31.5, 0], [0, -31.5]])
    // Its ends run a little past the diamond's tips, onto the roads beyond, as wide as their carriageways.
    const tips = outline('way/2', [[-5, -33], [11, -33], [11, 33], [-5, 33]])
    const northward = { points: resample([at(3, -31), at(3, 31)], 6), edges: [4, 4] as [number, number], layer: 1, outline: 'way/1' }
    const eastward = { ...deck(-31, 31, 3), outline: 'way/1' }
    const eastTips = outline('way/3', [[-33, -5], [33, -5], [33, 11], [-33, 11]])
    const shapes = shapeDecks([northward, eastward], [diamond], [[true, true], [true, true]])
    for (const [k, d] of [northward, eastward].entries()) {
      const shape = shapes[k]!
      for (const side of edgePoints({ points: d.points, edges: d.edges, sides: shape.sides }))
        for (const p of side) expect(within(p, slack.rings) || within(p, (k ? eastTips : tips).rings)).toBe(true)
    }
  })
})
