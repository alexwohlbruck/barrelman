import { describe, expect, it } from 'bun:test'
import { buildDecks, CLEARANCE, numbered, STEP, TRACK_DEPTH, type DeckInput } from './build'
import { Dem, demConfigured, sampleHeights, type Heights } from './dem'
import { DECK_DEPTH, deckLevel } from './elevation'
import { along, heightAt, mercator, type Point, type Way } from './profile'
import type { Charted } from './charted'
import { recorded } from './recorded'

const east = (m: number, north = 0): Point =>
  mercator(-80.83 + m / (111320 * Math.cos((35.22 * Math.PI) / 180)), 35.22 + north / 110574)
const flat = (metres: number): Heights => ({ size: 4, data: new Float32Array(16).fill(metres) })
const ground = (metres: number) => ({ async load() {}, at: () => metres })
const way = (id: number, from: number, to: number, kind: Way['kind'] = 'road'): Way =>
  ({ id, points: [east(from), east(to)], kind, layer: 1, width: 8 })
const key = (p: Point) => p.join(',')
const input = (over: Partial<DeckInput>): DeckInput =>
  ({ ways: [], onGround: new Set(), outlines: [], kerbs: [], crossed: [], water: [], wikidata: new Map(), ...over })

describe('buildDecks', () => {
  it('a bridge between two roads lands on both and clears the road under it', async () => {
    const [deck] = await buildDecks(input({
      ways: [way(7, 0, 150), way(5, 150, 300)],
      onGround: new Set([key(east(0)), key(east(300))]),
      crossed: [{ kind: 'road', points: [east(150, -30), east(150, 30)] }],
    }), ground(200))
    expect(deck.ways).toEqual([7, 5])
    expect(deck.grounded).toEqual([true, true])
    expect(along(deck.points)[1]).toBeCloseTo(STEP, 5)
    expect(deck.heights[0]).toBe(200)
    expect(deck.heights[25]).toBeGreaterThanOrEqual(200 + CLEARANCE.road - 0.5)
    expect(deck.piers.length).toBeGreaterThan(0)
  })

  it('carries a track higher over a street than a road deck, by its girders\' depth', async () => {
    const over = (kind: Way['kind']) => buildDecks(input({
      ways: [way(7, 0, 300, kind)],
      onGround: new Set([key(east(0)), key(east(300))]),
      crossed: [{ kind: 'road', points: [east(150, -30), east(150, 30)] }],
    }), ground(200)).then(([deck]) => deck.heights[25])
    expect(await over('rail')).toBeCloseTo((await over('road')) + TRACK_DEPTH, 0)
  })

  it('piers keep off the ways and carriageways below', async () => {
    const [deck] = await buildDecks(input({
      ways: [way(7, 0, 300)],
      onGround: new Set([key(east(0)), key(east(300))]),
      crossed: [{ kind: 'road', points: [east(135, -30), east(135, 30)], half: 4 }, { kind: 'rail', points: [east(75, -30), east(75, 30)] }],
      surfaces: [[[east(193, -20), east(197, -20), east(197, 20), east(193, 20), east(193, -20)]]],
    }), ground(200))
    expect(deck.piers.length).toBeGreaterThan(3)
    for (const at of deck.piers) {
      expect(Math.abs(at - 135)).toBeGreaterThan(4 + 1)
      expect(Math.abs(at - 75)).toBeGreaterThan(2 + 2.5)
      expect(at <= 193 - 1 || at >= 197 + 1).toBe(true)
    }
  })

  it('runs on over a hollow at its end only where the road beyond reaches no junction first', async () => {
    const hollow = { async load() {}, at: ([x]: Point) => (x > east(97)[0] && x < east(112)[0] ? 193 : 200) }
    const build = (cross: boolean) => buildDecks(input({
      ways: [way(1, 0, 100), { id: 2, points: [east(100), east(114)], kind: 'road', layer: 0, width: 8 }],
      onGround: new Set([key(east(0)), key(east(100))]),
      crossed: [
        { kind: 'road', points: [east(-60), east(0)] },
        { kind: 'road', points: [east(100), east(114)] },
        { kind: 'road', points: [east(114), east(160)] },
        ...(cross ? [{ kind: 'road' as const, points: [east(114, -40), east(114), east(114, 40)] }] : []),
      ],
    }), hollow)
    const runOn = (deck: { caps: number[] | null }) => -Math.min(...(deck.caps ?? [0, 0, 0, 0]).slice(2))
    const [open] = (await build(false)).filter(d => d.ways.includes(1))
    const [junction] = (await build(true)).filter(d => d.ways.includes(1))
    expect(runOn(open)).toBeGreaterThan(10)
    expect(runOn(junction)).toBeLessThan(1)
  })

  it('carries a short bridge over a cut on to the top of each bank, with a street meeting it there', async () => {
    // The terrain's cut reaches past both ends of the way: each end lies partway up a bank, 6 m below the street.
    const cut = { async load() {}, at: ([x]: Point) => Math.min(205, Math.max(195, x < east(12)[0] ? 205 - (x - east(-6)[0]) / (east(4)[0] - east(-6)[0]) * 10 : 195 + (x - east(20)[0]) / (east(30)[0] - east(20)[0]) * 10)) }
    const build = (kind: Way['kind']) => buildDecks(input({
      ways: [way(1, 0, 24, kind)],
      onGround: new Set([key(east(0)), key(east(24))]),
      crossed: [
        { kind, points: [east(-60), east(0)] },
        { kind, points: [east(24), east(80)] },
        { kind: 'road', points: [east(-3, -40), east(-3), east(-3, 40)] },
        { kind: 'road', points: [east(27, -40), east(27), east(27, 40)] },
      ],
    }), cut)
    for (const kind of ['road', 'path'] as const) {
      const [deck] = (await build(kind)).filter(d => d.ways.includes(1))
      expect(deck).toBeDefined()
      for (const h of deck.heights) expect(Math.abs(h - 205)).toBeLessThan(0.5)
      expect(Math.min(...deck.caps!)).toBeLessThanOrEqual(-4)
    }
  })

  it('a deck over another clears it, and a ramp rests on the deck it joins', async () => {
    const upper: Way = { id: 3, points: [east(100, -300), east(100, 300)], kind: 'road', layer: 2, width: 8 }
    const ramp: Way = { id: 9, points: [east(60, -80), east(60, -1)], kind: 'road', layer: 1, width: 6 }
    const decks = await buildDecks(input({
      ways: [way(1, 0, 200), upper, ramp],
      onGround: new Set([key(east(0)), key(east(200)), key(east(100, -300)), key(east(100, 300)), key(east(60, -80))]),
      crossed: [{ kind: 'rail', points: [east(30, -30), east(30, 30)] }],
    }), ground(200))
    const low = decks.find(d => d.ways.includes(1))!
    const high = decks.find(d => d.ways.includes(3))!
    const joining = decks.find(d => d.ways.includes(9))!
    const under = low.heights[Math.round(100 / STEP)]
    expect(high.heights[Math.round(300 / STEP)]).toBeGreaterThanOrEqual(under + CLEARANCE.deck - 0.5)
    expect(joining.grounded).toEqual([true, false])
    expect(joining.heights.at(-1)!).toBeGreaterThan(201)
  })

  it('a walkway over a roadway clears its traffic; one between two roadways clears only their railings', async () => {
    const line = (id: number, north: number, kind: Way['kind'], layer: number, width: number): Way =>
      ({ id, points: [east(0, north), east(600, north + 300)], kind, layer, width })
    const decks = await buildDecks(input({
      ways: [line(1, -8, 'road', 1, 10), line(2, 8, 'road', 1, 10), line(3, 0, 'path', 2, 3), line(4, 9, 'path', 2, 3)],
      onGround: new Set([-8, 8, 0, 9].flatMap(n => [key(east(0, n)), key(east(600, n + 300))])),
      crossed: [{ kind: 'rail', points: [east(330, 90), east(270, 210)] }],
    }), ground(200))
    const at = (id: number) => decks.find(d => d.ways.includes(id))!.heights[Math.round(300 / STEP)]
    const road = Math.max(at(1), at(2))
    expect(at(4)).toBeGreaterThanOrEqual(road + CLEARANCE.deck - 0.5)
    expect(at(3)).toBeGreaterThanOrEqual(road + CLEARANCE.beside - 0.5)
    expect(at(3)).toBeLessThan(road + CLEARANCE.deck - 1)
  })

  it("a sidewalk beside its own level's roadway keeps clear of the roadway below", async () => {
    const line = (id: number, north: number, kind: Way['kind'], layer: number, width: number): Way =>
      ({ id, points: [east(0, north), east(600, north + 300)], kind, layer, width })
    const decks = await buildDecks(input({
      ways: [line(1, 0, 'road', 1, 10), line(2, -1, 'road', 2, 10), line(3, 7.5, 'path', 2, 3)],
      onGround: new Set([0, -1, 7.5].flatMap(n => [key(east(0, n)), key(east(600, n + 300))])),
      crossed: [{ kind: 'rail', points: [east(330, 90), east(270, 210)] }],
    }), ground(200))
    const at = (id: number) => decks.find(d => d.ways.includes(id))!.heights[Math.round(300 / STEP)]
    expect(at(3)).toBeGreaterThanOrEqual(at(1) + CLEARANCE.deck - 0.5)
  })

  it('a ramp merging alongside a main line takes its height along the merge; one meeting it square keeps its own grade', async () => {
    const main: Way = { id: 1, points: [east(0), east(400)], kind: 'road', layer: 1, width: 14 }
    // Runs in beside the main line's carriageway for its last 60 m, ending on it.
    const merging: Way = { id: 2, points: [east(60, -40), east(140, -4), east(200, -3)], kind: 'road', layer: 1, width: 4 }
    const square: Way = { id: 3, points: [east(300, -120), east(300, -1)], kind: 'road', layer: 1, width: 6 }
    const decks = await buildDecks(input({
      ways: [main, merging, square],
      onGround: new Set([key(east(0)), key(east(400)), key(east(60, -40)), key(east(300, -120))]),
      crossed: [{ kind: 'road', points: [east(200, -60), east(200, 60)] }],
    }), ground(200))
    const [m, r, t] = [1, 2, 3].map(w => decks.find(d => d.ways.includes(w))!)
    const zAt = (d: typeof m, p: Point) => { const k = d.points.reduce((b, q, i) => (Math.hypot(q[0] - p[0], q[1] - p[1]) < Math.hypot(d.points[b][0] - p[0], d.points[b][1] - p[1]) ? i : b), 0); return d.heights[k] }
    for (const x of [160, 180]) expect(Math.abs(zAt(r, east(x, -3.5)) - zAt(m, east(x)))).toBeLessThan(0.15)
    // Square to the main line the ramp is nowhere within it but its end, and climbs straight to it.
    const climb = t.heights.slice(1).map((z, i) => z - t.heights[i])
    expect(Math.max(...climb) - Math.min(...climb.slice(2, -2))).toBeLessThan(0.5)
  })

  it('starts from fill the terrain has lost, high enough to clear the road it crosses', async () => {
    const build = (from: number) => buildDecks(input({
      ways: [way(1, 0, from + 300)],
      onGround: new Set([key(east(0)), key(east(from + 300))]),
      crossed: [{ kind: 'road', points: [east(from, -30), east(from, 30)] }],
    }), ground(200)).then(([deck]) => deck)
    // A road 12 m from the end: no ramp climbs over it in that length.
    const near = await build(12)
    expect(near.grounded).toEqual([false, true])
    expect(near.heights[0]).toBeGreaterThan(205)
    expect(near.heights[0]).toBeLessThan(200 + CLEARANCE.road + 0.5)
    // One 200 m on can be cleared from the ground.
    const far = await build(200)
    expect(far.grounded[0]).toBe(true)
    expect(far.heights[0]).toBe(200)
  })

  it('raises no end off a bank the terrain still has', async () => {
    // Banks 5 m over a road in a cut, and a ramp joining nearly level with the deck.
    const cut = { async load() {}, at: ([x]: Point) => (x > east(5)[0] && x < east(35)[0] ? 200 : 205) }
    const [deck] = await buildDecks(input({
      ways: [way(1, 0, 70)], onGround: new Set([key(east(0)), key(east(70))]),
      crossed: [15, 50].map(x => ({ kind: 'road' as const, points: [east(x, -30), east(x, 30)] })),
    }), cut)
    expect(deck.grounded).toEqual([true, true])
    expect([deck.heights[0], deck.heights.at(-1)!]).toEqual([205, 205])
  })

  it('takes a hill a road is still to be dug through for no lost fill', async () => {
    // The road crossed lies 25 m up in the terrain, 240 m from the end: too high above it for any embankment.
    const hill = (top: number) => buildDecks(input({
      ways: [way(1, 0, 700)], onGround: new Set([key(east(0)), key(east(700))]),
      crossed: [{ kind: 'road', points: [east(240, -30), east(240, 30)] }],
    }), { async load() {}, at: ([x]: Point) => (x > east(200)[0] && x < east(280)[0] ? 200 + top : 200) }).then(([deck]) => deck)
    const deck = await hill(25)
    expect(deck.grounded).toEqual([true, true])
    expect(deck.heights[0]).toBe(200)
    // One up on a bank of its own is reached from an embankment.
    expect((await hill(8)).heights[0]).toBeGreaterThan(204)
  })

  it("ends a sidewalk level with its roadway where the terrain has lost the bank, and leaves another walkway low", async () => {
    // Water under the whole crossing but the roadway's own ends.
    const river = { async load() {}, at: ([x, y]: Point) => ((x < east(3)[0] || x > east(117)[0]) && y > east(0, 7)[1] ? 208 : 200) }
    const walk = (over: Partial<Way>) => buildDecks(input({
      ways: [way(1, 0, 120), { id: 2, points: [east(0, 12), east(120, 12)], kind: 'path', layer: 1, width: 3, ...over }],
      onGround: new Set([0, 12].flatMap(n => [key(east(0, n)), key(east(120, n))])),
    }), river).then(decks => decks.find(d => d.ways.includes(2))!.heights)
    const sidewalk = await walk({ sidewalk: true })
    expect(Math.min(...sidewalk)).toBeGreaterThan(207)
    expect(Math.max(...sidewalk)).toBeLessThan(210)
    const other = await walk({})
    expect([other[0], other.at(-1)!].every(z => z < 202)).toBe(true)
  })

  it('lands on the road past lost fill only where a deck can climb between its ends', async () => {
    // A step up of 5 m, 60 m past the end.
    const walled = (to: number) => ({ async load() {}, at: ([x]: Point) => (x > east(to + 60)[0] ? 205 : 200) })
    const end = (to: number) => buildDecks(input({ ways: [way(1, 0, to)], onGround: new Set([key(east(0)), key(east(to))]) }), walled(to)).then(([deck]) => deck.heights.at(-1)!)
    expect(await end(200)).toBeCloseTo(205, 0)
    expect(await end(30)).toBeCloseTo(200, 0)
  })

  it('leaves an end where a survey has it, whatever step the terrain has further on', async () => {
    // A step up of 5 m, 60 m past the end.
    const walled = { async load() {}, at: ([x]: Point) => (x > east(260)[0] ? 205 : 200) }
    const end = (pins?: Way['pins']) => buildDecks(input({
      ways: [{ ...way(1, 0, 200), points: [east(0), east(180), east(200)], ...(pins ? { pins } : {}) }],
      onGround: new Set([key(east(0)), key(east(200))]),
    }), walled).then(([deck]) => deck.heights.at(-1)!)
    expect(await end()).toBeCloseTo(205, 0)
    expect(await end([{ vertex: 0, height: 200, surveyed: true }, { vertex: 1, height: 200.5, surveyed: true }])).toBeLessThan(201)
  })

  it('a short road down to the ground keeps a deck off lost fill, a link lying on the deck rises with it', async () => {
    const build = (from: Point, to: Point) => buildDecks(input({
      ways: [way(1, 0, 312), { id: 2, points: [from, to], kind: 'road', layer: 1, width: 4 }],
      onGround: new Set([key(east(0)), key(east(312)), key(from), key(to)]),
      crossed: [{ kind: 'road', points: [east(12, -30), east(12, 30)] }],
    }), ground(200)).then(decks => [1, 2].map(w => decks.find(d => d.ways.includes(w))!.heights))
    const [low] = await build(east(5, 1), east(5, 26))
    expect(low[0]).toBeLessThan(201)
    const [high, link] = await build(east(4, 3), east(30, 3))
    expect(high[0]).toBeGreaterThan(204)
    expect(Math.min(...link)).toBeGreaterThan(203)
    // A long road is no link, and is not lifted with it.
    const [, road] = await build(east(40, 3), east(180, 70))
    expect(road[0]).toBeLessThan(203)
  })

  describe('an end whose ground the terrain has lost with the bridge', () => {
    // A river 60 m wide at 200 between streets at 207, and what the terrain has between it and the street on the far bank.
    const over = (far: (past: number) => number, near = 207) => ({ async load() {}, at: ([x]: Point) => (x < east(0)[0] ? near : x <= east(60)[0] ? 200 : far(((x - east(0)[0]) / (east(1)[0] - east(0)[0])) - 60)) })
    const heights = (far: (past: number) => number, near?: number) => buildDecks(input({ ways: [way(1, 0, 60)], onGround: new Set([key(east(0)), key(east(60))]) }), over(far, near)).then(([deck]) => deck.heights)
    const slanted = (s: number) => Math.min(207, 200 + Math.max(0, s - 6) * 0.23)
    const shelved = (s: number) => (s < 4 ? 200 + s * 0.75 : s < 40 ? 203 : Math.min(207, 203 + (s - 40)))

    it('lands on the street past a slanted bank or a shelf of it, not on the water', async () => {
      expect((await heights(slanted)).at(-1)!).toBeCloseTo(207, 0)
      expect((await heights(shelved)).at(-1)!).toBeCloseTo(207, 0)
    })
    it('stays down where the deck could not climb to it from its other end, whatever stands beside it', async () => {
      // The deck beside it is level with the street; this one starts at the water.
      const ground = over(slanted, 200.5)
      const [ramp, level] = await buildDecks(input({ ways: [way(1, 0, 60), { ...way(2, -200, 90), points: [east(-200, 25), east(90, 25)] }], onGround: new Set([key(east(0)), key(east(60)), key(east(-200, 25)), key(east(90, 25))]) }),
        { async load() {}, at: p => (p[1] < east(0, 15)[1] ? (p[0] < east(-190)[0] || p[0] > east(80)[0] ? 207 : 200) : ground.at(p)) })
      expect(level.heights.at(-1)!).toBeCloseTo(207, 0)
      expect(ramp.heights.at(-1)!).toBeLessThan(202)
    })
    it('stays down where another deck lands beside it on ground the terrain has', async () => {
      // The street beside runs on at 200 past its end.
      const ground = over(slanted)
      const [ramp, low] = await buildDecks(input({ ways: [way(1, 0, 60), { ...way(2, 0, 60), points: [east(0, 25), east(60, 25)] }], onGround: new Set([key(east(0)), key(east(60)), key(east(0, 25)), key(east(60, 25))]) }),
        { async load() {}, at: p => (p[1] > east(0, 15)[1] && p[0] > east(0)[0] ? 200 : ground.at(p)) }).then(d => [1, 2].map(w => d.find(x => x.ways.includes(w))!))
      expect(low.heights.at(-1)!).toBeLessThan(202)
      expect(ramp.heights.at(-1)!).toBeLessThan(202)
    })
    it('stays on the street found right past its end where that climbs on', async () => {
      const climbing = (s: number) => (s < 6 ? 200 + s * 1.1 : 206.6 + (s - 6) * 0.04)
      expect((await heights(climbing)).at(-1)!).toBeGreaterThan(206.5)
    })
    it('is not held down by a short bridge joining it whose own ground the terrain has lost', async () => {
      const ground = over(slanted), up = (p: Point) => (p[1] - east(0)[1]) / (east(0, 1)[1] - east(0)[1])
      const link = (far: (past: number) => number) => buildDecks(input({ ways: [way(1, 0, 60), { ...way(2, 0, 60), points: [east(57, 0), east(57, 23)] }], onGround: new Set([key(east(0)), key(east(60)), key(east(57, 23))]) }),
        { async load() {}, at: p => (up(p) > 8 ? far(up(p) - 23) : ground.at(p)) }).then(d => d.find(x => x.ways.includes(1))!.heights.at(-1)!)
      // Its street stands 2 m above this one's: neither bears the other out.
      expect(await link(s => slanted(s) + Math.min(2, Math.max(0, s - 6) / 10))).toBeCloseTo(207, 0)
      expect(await link(() => 200)).toBeLessThan(203)
    })
    it('stays where it is on a street that climbs a hill between two ends on the ground', async () => {
      // 7 m up over 60 m, and past the low end a bank as high as the other end.
      const m = (x: number) => (x - east(0)[0]) / (east(1)[0] - east(0)[0])
      const street = (climbs: boolean) => ({ async load() {}, at: ([x]: Point) => (m(x) < 0 ? 207 : m(x) <= 60 ? 207 - (climbs ? (7 * m(x)) / 60 : 7) : slanted(m(x) - 60)) })
      const end = (climbs: boolean) => buildDecks(input({ ways: [way(1, 0, 60)], onGround: new Set([key(east(0)), key(east(60))]) }), street(climbs)).then(([deck]) => deck.heights.at(-1)!)
      expect(await end(true)).toBeCloseTo(200, 0)
      expect(await end(false)).toBeCloseTo(207, 0)
    })
    it('stays down where the other end does, or where a street climbs from it', async () => {
      expect((await heights(slanted, 200.5)).at(-1)!).toBeLessThan(201)
      expect((await heights(s => Math.min(207, 200 + s * 0.12))).at(-1)!).toBeLessThan(203)
    })
  })

  describe('the ends of a track', () => {
    const track = (id: number, north = 0, over: Partial<Way> = {}): Way => ({ ...way(id, 0, 40), points: [east(0, north), east(40, north)], kind: 'rail', width: 5, road: 'light_rail/Blue', ...over })
    const ends = (d: { heights: number[] }) => [d.heights[0], d.heights.at(-1)!]
    const landed = (...norths: number[]) => new Set(norths.flatMap(n => [key(east(0, n)), key(east(40, n))]))

    it('stand level where the ground at one is the street\'s, too low for a train to climb from', async () => {
      const street = { async load() {}, at: ([x]: Point) => (x < east(38)[0] ? 219.8 : 225.5) }
      const [deck] = await buildDecks(input({ ways: [track(1)], onGround: landed(0) }), street)
      for (const h of ends(deck)) expect(h).toBeCloseTo(225.5, 0)
    })

    it('are left alone where neither stands on its own terrain', async () => {
      // Banks the terrain has lost at both ends, found farther on at 226 and at 221: 5 m apart over 40 m, and no telling which is the track's.
      const lost = { async load() {}, at: ([x]: Point) => (x < east(-9)[0] ? 226 : x > east(49)[0] ? 221 : 217) }
      const [deck] = await buildDecks(input({ ways: [track(1)], onGround: landed(0) }), lost)
      const known = { async load() {}, at: ([x]: Point) => (x < east(-9)[0] ? 226 : x > east(38)[0] ? 221 : 217) }
      const [level] = await buildDecks(input({ ways: [track(1)], onGround: landed(0) }), known)
      expect(Math.abs(ends(deck)[0] - ends(deck)[1])).toBeGreaterThan(4)
      expect(Math.abs(ends(level)[0] - ends(level)[1])).toBeLessThan(0.5)
      expect(ends(level)[0]).toBeCloseTo(221, 0)
    })

    it('keep a funicular on its hill, and a street with a former railway in it', async () => {
      // 25 m up over 40 m, the ground climbing with it but for a dip where it bridges a road.
      const hill = { async load() {}, at: ([x]: Point) => { const s = Math.min(1, Math.max(0, (x - east(0)[0]) / (east(40)[0] - east(0)[0]))); return 230 + 25 * s - (s > 0.3 && s < 0.5 ? 6 : 0) } }
      for (const over of [{ road: 'funicular/Incline' }, { road: 'primary/Hill Street' }, { road: 'rail/Cog Railway', rack: true }]) {
        const [deck] = await buildDecks(input({ ways: [track(1, 0, over)], onGround: landed(0) }), hill)
        expect(ends(deck)[0]).toBeCloseTo(230, 0)
        expect(ends(deck)[1]).toBeCloseTo(255, 0)
      }
      // A cutting's step, which no train climbs, is the street's all the same, but a funicular may.
      const step = { async load() {}, at: ([x]: Point) => (x < east(35)[0] ? 230 : 240) }
      const [train] = await buildDecks(input({ ways: [track(1)], onGround: landed(0) }), step)
      const [incline] = await buildDecks(input({ ways: [track(1, 0, { road: 'funicular/Incline' })], onGround: landed(0) }), step)
      expect(ends(train)[0]).toBeCloseTo(240, 0)
      expect(ends(incline)[0]).toBeCloseTo(230, 0)
    })

    it('stay where a train climbs between them', async () => {
      const slope = { async load() {}, at: ([x]: Point) => (x < east(20)[0] ? 200 : 201.2) }
      const [deck] = await buildDecks(input({ ways: [track(1)], onGround: landed(0) }), slope)
      expect(ends(deck)[0]).toBeCloseTo(200, 0)
    })

    it('stand as high as the next track\'s where they had to be corrected, and only then', async () => {
      // The next track has its bank at 226; this one is steep from 217 to 221.
      const bank = (low: number) => ({ async load() {}, at: ([x, y]: Point) => (y < east(0, 4)[1] ? 226 : x < east(20)[0] ? low : 221) })
      const both = (low: number) => buildDecks(input({ ways: [track(1), track(2, 7)], onGround: landed(0, 7) }), bank(low)).then(d => d.find(x => x.ways.includes(1))!)
      for (const h of ends(await both(217))) expect(h).toBeCloseTo(226, 0)
      for (const h of ends(await both(220.8))) expect(h).toBeLessThan(222)
    })

    // Three lines that only rest on each other, as at the corner of an elevated loop: none has an end on the ground.
    const corner = (more: Way[] = [], level = 180) => {
      const at: Point[] = [east(0), east(80), east(40, 70)]
      const lines = [0, 1, 2].map(i => ({ ...track(10 + i, 0, { layer: 2 }), points: [at[i], at[(i + 1) % 3]], road: `subway/${'ABC'[i]}` }))
      return buildDecks(input({ ways: [...lines, ...more] }), ground(level)).then(d => Math.max(...d.flatMap(x => (x.ways.some(w => w >= 10) ? x.heights : []))) - level)
    }

    it('stand one level up on a layer that means nothing, two where a track a layer below meets them', async () => {
      expect(await corner()).toBeLessThan(8)
      const below = [[east(40, -60), east(40, 30)], [east(90, 60), east(30, 20)], [east(-10, 60), east(50, 20)]].map((points, i): Way => ({ ...track(5 + i), points, layer: 1, road: `subway/${'DEF'[i]}` }))
      expect(await corner(below)).toBeGreaterThan(10)
    })

    it('keep their layer over water, whose piers stand as high as the approaches', async () => {
      expect(await corner([], -1.3)).toBeGreaterThan(10)
    })
  })

  describe('a station\'s passage', () => {
    // A line on stilts along a street, and a passage across it between two flights of steps, each up from its platform.
    const line: Way = { ...way(1, -300, 300, 'rail'), width: 5, layer: 2, road: 'subway/Loop' }
    const walk = (id: number, points: Point[], layer: number, road: string): Way => ({ id, points, kind: 'path', layer, width: 2, road })
    const steps = (layer: number) => [walk(3, [east(0, -14), east(0, -9)], layer, 'steps/'), walk(4, [east(0, 14), east(0, 9)], layer, 'steps/')]
    const passage = walk(2, [east(0, -9), east(0, 9)], 1, 'footway/')
    // Streets it crosses hold the line up.
    const crossed = [-60, 0, 60].map(x => ({ kind: 'road' as const, points: [east(x + 20, -40), east(x + 20, 40)] }))
    const build = (ways: Way[]) =>
      buildDecks(input({ ways, crossed, onGround: new Set([key(east(0, -14)), key(east(0, 14))]) }), ground(180)).then(decks => (id: number) => Math.max(...decks.find(d => d.ways.includes(id))!.heights) - 180)

    it('does not lift the line it is mapped under', async () => {
      const alone = (await build([line]))(1)
      const under = await build([line, passage, ...steps(2)])
      expect(alone).toBeGreaterThan(5)
      expect(under(1)).toBeCloseTo(alone, 1)
    })

    it('does not lift it either where it hangs between steps up from the street', async () => {
      const alone = (await build([line]))(1)
      // Each flight lands at its foot; the passage meets the head of one, and the other partway.
      const ways = [line, passage, walk(3, [east(-12, -9), east(0, -9)], 2, 'steps/'), walk(4, [east(-12, 9), east(0, 9), east(12, 9)], 2, 'steps/')]
      const decks = await buildDecks(input({ ways, crossed, onGround: new Set([key(east(-12, -9)), key(east(-12, 9)), key(east(12, 9))]) }), ground(180))
      expect(Math.max(...decks.find(d => d.ways.includes(1))!.heights) - 180).toBeCloseTo(alone, 1)
    })

    it('runs over the line where its steps on both sides do', async () => {
      const alone = (await build([line]))(1)
      const over = await build([line, passage, ...steps(3)])
      expect(over(1)).toBeCloseTo(alone, 1)
      expect(over(2)).toBeGreaterThan(alone + 4)
      // As high as it must to clear the line, not a clearance for each of three layers.
      expect(over(2)).toBeLessThan(alone + 8)
    })

    it('comes down from its layers only where nobody could climb to them', async () => {
      const crossed = [{ kind: 'road' as const, points: [east(-40), east(40)] }]
      const top = async (run: number) => {
        const ramps = [walk(3, [east(0, -9 - run), east(0, -9)], 2, 'cycleway/'), walk(4, [east(0, 9 + run), east(0, 9)], 2, 'cycleway/')]
        const decks = await buildDecks(input({ ways: [passage, ...ramps], crossed, onGround: new Set([key(east(0, -9 - run)), key(east(0, 9 + run))]) }), ground(180))
        return Math.max(...decks.find(d => d.ways.includes(2))!.heights) - 180
      }
      expect(await top(30)).toBeLessThan(7)
      expect(await top(150)).toBeGreaterThan(11)
    })

    it('stands no lower than the bank its steps come from', async () => {
      const bank = { async load() {}, at: ([, y]: Point) => (Math.abs(y - east(0)[1]) > Math.abs(east(0, 12)[1] - east(0)[1]) ? 192 : 180) }
      const crossed = [{ kind: 'road' as const, points: [east(-40), east(40)] }]
      const decks = await buildDecks(input({ ways: [passage, ...steps(2)], crossed, onGround: new Set([key(east(0, -14)), key(east(0, 14))]) }), bank)
      expect(Math.min(...decks.find(d => d.ways.includes(2))!.heights)).toBeGreaterThan(191)
    })

    it('lifts it as before where the walkway\'s own height is known', async () => {
      const bridge = walk(2, [east(0, -14), east(0, 14)], 1, 'footway/')
      const banks = { async load() {}, at: ([, y]: Point) => (Math.abs(y - east(0)[1]) > Math.abs(east(0, 6)[1] - east(0)[1]) ? 188 : 180) }
      const [alone, both] = await Promise.all([[line], [line, bridge]].map(ways => buildDecks(input({ ways, onGround: new Set([key(east(0, -14)), key(east(0, 14))]) }), banks)))
      const top = (d: typeof both) => Math.max(...d.find(x => x.ways.includes(1))!.heights)
      expect(top(both)).toBeGreaterThan(top(alone) + 3)
    })
  })

  describe('room for ships', () => {
    // A tidal river 300 m wide, mapped by its coast alone.
    const river = (level: number) => ({ async load() {}, at: ([x]: Point) => (x > east(200)[0] && x < east(500)[0] ? level : level + 2 + Math.abs(x - east(350)[0]) / 5e3) })
    const channel = [[east(350, -400), east(350, 400)]]
    const middle = (level: number, over: Partial<Way> = {}, more: Partial<DeckInput> = { shipping: channel }) => buildDecks(input({
      ways: [{ ...way(1, 0, 700), ...over }], onGround: new Set([key(east(0)), key(east(700))]), ...more,
    }), river(level)).then(([deck]) => deck.heights[Math.round(350 / STEP)] - level)

    it('is left where ships pass, not over water that is only wide', async () => {
      expect(await middle(-1)).toBeGreaterThan(15)
      expect(await middle(-1, {}, {})).toBeLessThan(10)
      // A channel beside the bridge, or one that crosses it over land, says nothing of the water under it.
      expect(await middle(-1, {}, { shipping: [[east(350, 100), east(350, 400)], [east(60, -400), east(60, 400)]] })).toBeLessThan(10)
      // One laid out as an area, whole round the water.
      expect(await middle(-1, {}, { shipping: [[east(-50, -300), east(750, -300), east(750, 300), east(-50, 300), east(-50, -300)]] })).toBeGreaterThan(15)
    })

    it('is not left under a boardwalk, a bridge that opens, or a road over ground as level', async () => {
      expect(await middle(-1, { kind: 'path', width: 3 })).toBeLessThan(13)
      expect(await middle(-1, { movable: true })).toBeLessThan(13)
      expect(await middle(40)).toBeLessThan(13)
    })

    it('is what a public record gives, wherever its point lies on the bridge', async () => {
      const charted = (clearance: number, over: Partial<Charted> = {}) => ({ charted: [{ point: east(80, 6), clearance, length: 700, ...over }] })
      // Over the middle of the river; less than the room guessed at where ships pass, too.
      expect(Math.abs((await middle(-1, {}, charted(12))) - 14)).toBeLessThan(1.5)
      expect(await middle(-1, {}, { shipping: channel, ...charted(5) })).toBeLessThan(10)
      // Of its own records the higher: the other is a ramp's.
      expect(Math.abs((await middle(-1, {}, { charted: [...charted(12).charted, ...charted(6).charted] })) - 14)).toBeLessThan(1.5)
      // A bridge that opens has its clearance closed.
      expect(Math.abs((await middle(-1, { movable: true }, charted(12))) - 14)).toBeLessThan(1.5)
      // Another bridge's, one it could not climb to, and water farther off than the bridge is long.
      expect(await middle(-1, {}, charted(12, { point: east(80, 60) }))).toBeLessThan(10)
      expect(await middle(-1, {}, charted(61))).toBeLessThan(10)
      expect(await middle(-1, {}, charted(12, { length: 40 }))).toBeLessThan(10)
      // A height on its nodes holds exactly.
      expect(await middle(-1, { points: [east(0), east(350), east(700)], pins: [{ vertex: 1, height: 8 }] }, charted(20))).toBeCloseTo(9, 1)
    })

    it('gives way to what records the height', async () => {
      const ring = [east(-5, 15), east(705, 15), east(705, -15), east(-5, -15), east(-5, 15)]
      const outlined = (tags: Record<string, string>) => middle(-1, {}, { shipping: channel, outlines: [{ id: 'way/9', rings: [ring], ...deckLevel(tags, []) }] })
      expect(await outlined({})).toBeGreaterThan(15)
      expect(await outlined({ maxheight: '3.8' })).toBeLessThan(10)
      expect(Math.abs((await outlined({ 'seamark:bridge:clearance_height': '9' })) - 11)).toBeLessThan(1)
      // `ele` on its nodes holds exactly.
      expect(await middle(-1, { points: [east(0), east(350), east(700)], pins: [{ vertex: 1, height: 8 }] })).toBeCloseTo(9, 1)
    })

    const crest = async (name: string, id: number) => {
      const { input, ground } = await recorded(name)
      const deck = (await buildDecks(input, ground)).find(d => d.ways.includes(id))!
      return Math.max(...deck.heights.map((h, i) => h - deck.ground[i]))
    }
    it('leaves the Harvard Bridge low over the wide Charles', async () => {
      expect(await crest('harvard-bridge', 89636663)).toBeLessThan(8)
    })
    it('leaves the toll bridge over Mountain Creek Lake low, 2 km of water with no way out to sea', async () => {
      expect(await crest('mountain-creek-lake-bridge', 25858382)).toBeLessThan(8)
    })
    it('keeps the Betsy Ross Bridge high over the ship channel of the Delaware', async () => {
      expect(await crest('betsy-ross-bridge', 30071247)).toBeGreaterThan(18)
      expect(await crest('betsy-ross-bridge', 11595934)).toBeGreaterThan(18)
    })
  })

  it('runs through every height on its nodes, also under the bank of a slope it is built into', async () => {
    // The second lies 2 m under the bank beside it, which the terrain takes across the deck.
    const pins = [[61, 210], [123, 208], [188, 210.5], [251, 207]] as const
    const points = [east(0), ...pins.map(p => east(p[0])), east(310)]
    const deck = await buildDecks(input({
      ways: [{ ...way(1, 0, 310), points, pins: pins.map(([, height], i) => ({ vertex: i + 1, height })) }],
      onGround: new Set([key(east(0)), key(east(310))]),
    }), { async load() {}, at: (p: Point) => 205 + 5 * Math.max(0, 1 - Math.abs(p[0] - east(123)[0]) / (east(40)[0] - east(0)[0])) })
    const d = along(deck[0].points)
    for (const [at, height] of pins) expect(Math.abs(heightAt(d, deck[0].heights, at) - height)).toBeLessThan(0.05)
  })

  it('comes out from under a higher deck on the road at its end, not below it', async () => {
    // The terrain is the deck over it until 270 m, then the road that goes on from it.
    const pins = [[60, 207], [180, 209], [274, 210]] as const
    const points = [east(0), ...pins.map(p => east(p[0])), east(310)]
    const end = async (height: number) => {
      const deck = await buildDecks(input({
        ways: [{ ...way(1, 0, 310), points, pins: pins.map(([, height], i) => ({ vertex: i + 1, height, under: true })) }],
        onGround: new Set([key(east(0)), key(east(310))]),
      }), { async load() {}, at: (p: Point) => (p[0] < east(270)[0] && p[0] > east(20)[0] ? 216 : p[0] >= east(270)[0] ? height : 206) })
      expect(Math.abs(heightAt(along(deck[0].points), deck[0].heights, 274) - 210)).toBeLessThan(0.05)
      return deck[0].heights.at(-1)!
    }
    expect(await end(211.5)).toBeCloseTo(211.5, 1)
    // Farther up than a road climbs from the last height, the terrain is still the roof.
    expect(await end(216)).toBeCloseTo(210, 1)
  })

  describe('terrain that steps up at an end', () => {
    const m = (p: Point) => (p[0] - east(0)[0]) / (east(1)[0] - east(0)[0])
    const land = (at: (m: number) => number) => ({ async load() {}, at: (p: Point) => at(m(p)) })
    const ends = (to: number) => new Set([key(east(0)), key(east(to))])

    it('is the street over a tunnel the deck runs into', async () => {
      const build = async (mouths: Set<string>) => (await buildDecks({ ...input({ ways: [way(1, 0, 72)], onGround: ends(72) }), mouths }, land(x => (x > 69 ? 205 : 200))))[0].heights
      const z = await build(new Set([key(east(72))]))
      expect(Math.max(...z)).toBeLessThan(200.1)
      expect((await build(new Set())).at(-1)).toBeCloseTo(205, 1)
    })

    it('is the hill a viaduct runs into, whatever lies below it', async () => {
      const valley = land(x => (x < 6 ? 200 : x > 297 ? 204 : 185))
      const z = (await buildDecks({ ...input({ ways: [way(1, 0, 300)], onGround: ends(300) }), mouths: new Set([key(east(300))]) }, valley))[0].heights
      expect(z.at(-1)).toBeCloseTo(204, 1)
      expect(Math.min(...z)).toBeGreaterThan(199)
    })

    it('is a wall where one deck goes on as another and the ground steps down from it along both', async () => {
      const ways = [way(1, 0, 90), { ...way(2, 90, 180), layer: 2 }]
      const wall = (to: number) => land(x => (Math.abs(x - 90) < 3 ? 206 : x < 90 ? 200 : to))
      const top = async (to: number) => Math.max(...(await buildDecks(input({ ways, onGround: ends(180) }), wall(to))).flatMap(d => d.heights))
      const [both, one] = [await top(200), await top(206)]
      expect(both).toBeLessThan(one - 1)
    })
  })

  it('leaves out a scrap of footbridge meeting nothing at either end, but keeps a short road bridge', async () => {
    const decks = await buildDecks(input({
      ways: [{ id: 1, points: [east(0), east(20)], kind: 'path', layer: 1, width: 3 }, { id: 2, points: [east(0, 50), east(20, 50)], kind: 'road', layer: 1, width: 8 }],
      raised: new Set([key(east(0)), key(east(20)), key(east(0, 50)), key(east(20, 50))]),
      onGround: new Set([key(east(0)), key(east(20)), key(east(0, 50)), key(east(20, 50))]),
      crossed: [{ kind: 'road', points: [east(10, -30), east(10, 80)] }],
    }), ground(200))
    expect(decks.map(d => d.kind)).toEqual(['road'])
  })

  it('an end rests on the deck it joins, not a lower one it lies over', async () => {
    // A layer-1 road runs north-south on the ground; a layer-2 deck crosses
    // over it, and a layer-2 ramp ends on that deck right above the road.
    const below: Way = { id: 1, points: [east(100, -300), east(100, 300)], kind: 'road', layer: 1, width: 8 }
    const over = (id: number, from: number, to: number): Way => ({ ...way(id, from, to), layer: 2 })
    const ramp: Way = { id: 4, points: [east(40, -80), east(100)], kind: 'road', layer: 2, width: 6 }
    const decks = await buildDecks(input({
      ways: [below, over(2, -100, 100), over(3, 100, 300), ramp],
      onGround: new Set([key(east(100, -300)), key(east(100, 300)), key(east(-100)), key(east(300)), key(east(40, -80))]),
    }), ground(200))
    const low = decks.find(d => d.ways.includes(1))!
    const high = decks.find(d => d.ways.includes(2))!
    const joining = decks.find(d => d.ways.includes(4))!
    const top = high.heights[Math.round(200 / STEP)]
    expect(low.heights[Math.round(300 / STEP)]).toBe(200)
    expect(top).toBeGreaterThanOrEqual(200 + CLEARANCE.deck - 0.5)
    expect(joining.grounded).toEqual([true, false])
    expect(joining.heights.at(-1)!).toBeCloseTo(top, 0)
  })

  it('an end held on an embankment stays on it, not on a deck alongside', async () => {
    // The upper carriageway of a double-deck road crosses a street 4 m south of the lower one, each between embankments.
    const upper: Way = { id: 1, points: [east(0), east(20)], kind: 'road', layer: 2, width: 10 }
    const lower: Way = { id: 2, points: [east(0, 4), east(20, 4)], kind: 'road', layer: 1, width: 8 }
    const ends = [east(0), east(20), east(0, 4), east(20, 4)].map(key)
    const decks = await buildDecks(input({ ways: [upper, lower], onGround: new Set(ends), raised: new Set(ends) }), {
      async load() {},
      // The ground falls 1.5 m a metre north, so each carriageway's ends are on ground of their own.
      at: (p: Point) => 20 - 1.5 * Math.max(0, (east(0)[1] - p[1]) / (east(0)[1] - east(0, 1)[1])),
    })
    const [top, below] = [1, 2].map(w => decks.find(d => d.ways.includes(w))!)
    for (const d of [top, below]) expect([d.heights[0], d.heights.at(-1)!]).toEqual([d.ground[0], d.ground.at(-1)!])
  })

  it('starts an end held on an embankment at the road it lands on, past the hollow the terrain blurs its end into', async () => {
    // A short bridge over a street, its far end meeting an embankment whose wall the terrain blurs into a slope.
    const blurred = { async load() {}, at: ([x]: Point) => (x > east(15)[0] && x < east(25)[0] ? 12 : x > east(36)[0] && x < east(46)[0] ? 16 : 20) }
    const ends = [east(0), east(40)].map(key)
    const [deck] = (await buildDecks(input({
      ways: [way(1, 0, 40), { id: 2, points: [east(40), east(120)], kind: 'road', layer: 0, width: 8 }],
      onGround: new Set(ends),
      raised: new Set([key(east(40))]),
      crossed: [{ kind: 'road', points: [east(20, -30), east(20, 30)] }, { kind: 'road', points: [east(40), east(120)] }],
    }), blurred)).filter(d => d.ways.includes(1))
    expect(deck.heights.at(-1)!).toBeGreaterThanOrEqual(19.5)
  })

  it('holds a deck under a higher one to pins below the terrain, which takes the higher deck for ground', async () => {
    const upper: Way = { id: 1, points: [east(0), east(60)], kind: 'road', layer: 2, width: 12 }
    const lower: Way = { id: 2, points: [east(0, 3), east(30, 3), east(60, 3)], kind: 'road', layer: 1, width: 8, pins: [{ vertex: 0, height: 14 }, { vertex: 1, height: 13 }, { vertex: 2, height: 14 }] }
    const ends = [east(0), east(60), east(0, 3), east(60, 3)].map(key)
    const decks = await buildDecks(input({ ways: [upper, lower], onGround: new Set(ends) }), ground(20))
    const below = decks.find(d => d.ways.includes(2))!
    expect(below.heights[0]).toBeCloseTo(14, 1)
    expect(below.heights[Math.round(30 / STEP)]).toBeCloseTo(13, 1)
  })

  it('names a deck by where it lies and a bridge by its outline or wikidata item', async () => {
    const outline = [[east(-5, 10), east(105, 10), east(105, -10), east(-5, -10)]]
    const [a] = await buildDecks(input({ ways: [way(1, 0, 100)], outlines: [{ id: 'way/77', rings: outline }] }), ground(0))
    const [b] = await buildDecks(input({ ways: [way(2, 0, 50), way(4, 50, 100)], outlines: [{ id: 'way/77', rings: outline }] }), ground(0))
    expect(a.id).toBe(b.id)
    expect(a.bridge).toBe('way/77')
    const [c] = await buildDecks(input({ ways: [way(1, 0, 100)], wikidata: new Map([[1, 'Q42']]) }), ground(0))
    expect(c.bridge).toBe('wikidata/Q42')
  })

  it('numbers decks that share a place the same way whatever order a cell builds them in', () => {
    const [a, b, c]: Point[] = [[0.3, 0.4], [0.3, 0.5], [0.2, 0.9]]
    expect(numbered(['x', 'x', 'y'], [a, b, c], [[1], [2], [3]])).toEqual(['x', 'x/1', 'y'])
    expect(numbered(['y', 'x', 'x'], [c, b, a], [[3], [2], [1]])).toEqual(['y', 'x/1', 'x'])
  })

  it('breaks a tie between decks at one midpoint by their ways, in any order', () => {
    const p: Point = [0.3, 0.4]
    expect(numbered(['x', 'x'], [p, p], [[9, 4], [5]])).toEqual(['x', 'x/1'])
    expect(numbered(['x', 'x'], [p, p], [[5], [4, 9]])).toEqual(['x/1', 'x'])
  })
})

describe('buildDecks on a lid over a sunken road', () => {
  // A street 0-300 m east on a lid 120 m wide, over a motorway running north in a trench 8 m down.
  // The terrain keeps the lid as ground: 200 m on it, 192 m in the trench beyond it.
  const lid = { id: 'way/9', rings: [[east(-10, 60), east(310, 60), east(310, -60), east(-10, -60), east(-10, 60)]] }
  const [band, lidEdge] = [east(160)[0] - east(150)[0], Math.abs(east(0, 60)[1] - east(0)[1])]
  const trench = { async load() {}, at: ([x, y]: Point) => (Math.abs(x - east(150)[0]) < band && Math.abs(y - east(0)[1]) > lidEdge ? 192 : 200) }
  const motorway = (covered?: boolean) => ({ kind: 'road' as const, points: [east(150, -200), east(150, 200)], ...(covered ? { covered } : {}) })
  const street = (crossed: DeckInput['crossed'], terrain: { load(): Promise<void>; at: (p: Point) => number } = trench) => buildDecks(input({
    ways: [way(1, 0, 300)], outlines: [lid], onGround: new Set([key(east(0)), key(east(300))]), crossed,
  }), terrain).then(([deck]) => Math.max(...deck.heights))

  it('lays every road of a junction on the lid, which falls and rises with the streets', async () => {
    // The lid sags by 1.5 m in its middle, and an aisle ends 15 m past the crossing, too short to tell by itself.
    const sag = ([x]: Point) => 1.5 * (1 - Math.min(1, Math.abs(x - east(150)[0]) / (east(300)[0] - east(150)[0])) ** 2)
    const ground = { async load() {}, at: (p: Point) => trench.at(p) - (trench.at(p) === 200 ? sag(p) : 0) }
    const aisle = { ...way(2, 0, 0), points: [east(120), east(120, 30), east(165, 30)] }
    const decks = await buildDecks(input({
      ways: [way(1, 0, 120), way(3, 120, 300), aisle], outlines: [lid], onGround: new Set([key(east(0)), key(east(300))]), crossed: [motorway(true)],
    }), ground)
    expect(decks.flatMap(d => d.ways).sort()).toEqual([1, 2, 3])
    for (const d of decks) {
      d.heights.forEach((h, i) => expect(Math.abs(h - ground.at(d.points[i]))).toBeLessThan(0.2))
      // And each tells the whole of the lid.
      expect(d.whole).toEqual(lid.rings)
    }
  })

  /** A street with an aisle off it on the lid, over the motorway, and whatever else `over` adds. */
  const junction = (aisle: Partial<Way> = {}, over: Partial<DeckInput> = {}, terrain: { load(): Promise<void>; at: (p: Point) => number } = trench) => buildDecks(input({
    ways: [way(1, 0, 120), way(3, 120, 300), { ...way(2, 0, 0), points: [east(120), east(120, 30), east(165, 30)], ...aisle }, ...(over.ways ?? [])],
    outlines: over.outlines ?? [lid], onGround: over.onGround ?? new Set([key(east(0)), key(east(300))]), crossed: over.crossed ?? [motorway(true)],
  }), terrain)
  const on = <T extends { ways: number[] }>(decks: T[], id: number) => decks.find(d => d.ways.includes(id))!

  it('keeps an aisle on a lid at the height its way or its outline is mapped at', async () => {
    // The aisle runs 37.5 m: it is up at 203 m in its middle, as its `ele` says.
    const up = on(await junction({ ele: 203 }), 2)
    expect(Math.max(...up.heights)).toBeGreaterThanOrEqual(202.9)
    expect(on(await junction({ ele: 203 }), 1).heights[0]).toBeCloseTo(200, 1)
    // A lid whose outline is mapped higher than its terrain is, all the way across.
    const mapped = await junction({}, { outlines: [{ ...lid, top: 202 }] })
    expect(Math.max(...mapped.flatMap(d => d.heights))).toBeGreaterThanOrEqual(201.9)
  })

  it('leaves a bridge on another island of the same relation alone', async () => {
    // 300 m east of the lid and its junction, a bridge of its own over a dip the terrain has.
    const island = { id: lid.id, rings: [[east(590, 8), east(710, 8), east(710, -8), east(590, -8), east(590, 8)]] }
    const dip = { async load() {}, at: (p: Point) => (Math.abs(p[0] - east(650)[0]) < 3 * band ? 192 : trench.at(p)) }
    const over = (outlines: DeckInput['outlines']) => junction({}, { ways: [way(4, 600, 700)], outlines, onGround: new Set([0, 300, 600, 700].map(m => key(east(m)))) }, dip)
    const [together, apart] = [on(await over([lid, island]), 4), on(await over([lid, { ...island, id: 'way/10' }]), 4)]
    expect(together.whole).toBeUndefined()
    expect(together.heights).toEqual(apart.heights)
    expect(together.sides).toEqual(apart.sides)
    expect(Math.min(...together.heights)).toBeGreaterThan(199)
    // It is still named for the relation, and the lid still one deck.
    expect(together.bridge).toBe(lid.id)
    expect(on(await over([lid, island]), 1).whole).toEqual(lid.rings)
  })

  it('takes roads that cross without a shared node, or on levels of their own, for separate decks', async () => {
    const across: Way = { ...way(5, 0, 0), points: [east(200, -55), east(200, 55)] }
    for (const d of await junction({}, { ways: [across] })) expect(d.whole).toBeUndefined()
    // With a node of the street where it crosses, it is a junction like the aisle's.
    const met = await buildDecks(input({
      ways: [way(1, 0, 200), way(3, 200, 300), { ...across, points: [across.points[0], east(200), across.points[1]] }],
      outlines: [lid], onGround: new Set([key(east(0)), key(east(300))]), crossed: [motorway(true)],
    }), trench)
    for (const d of met) expect(d.whole).toEqual(lid.rings)
    // So do a `layer` or a `level` that differ, though both count as the lowest layer.
    for (const storey of [{ storey: '0/1' }, { storey: '1/2' }]) for (const d of await junction(storey, { ways: [{ ...way(6, 0, 300), points: [east(0, 40), east(300, 40)], storey: '1/1' }] })) expect(d.whole).toBeUndefined()
  })

  it('tells the outline that holds most of a road, whichever comes first', async () => {
    // Another outline covers the west half of the lid, as where one bridge was drawn over by its neighbour.
    const half = { id: 'way/8', rings: [[east(-10, 60), east(180, 60), east(180, -60), east(-10, -60), east(-10, 60)]] }
    for (const outlines of [[half, lid], [lid, half]]) {
      const street = on(await junction({}, { outlines }), 3)
      expect(street.bridge).toBe(lid.id)
      expect(street.whole ?? lid.rings).toEqual(lid.rings)
    }
  })

  it('stays on the lid over a covered road under it, cleared from the road\'s own level beyond it', async () => {
    expect(await street([motorway(true)])).toBeLessThan(200.5)
    // So it does over one not mapped as covered, where the terrain shows no cutting under it: that is the lid.
    expect(await street([motorway()])).toBeLessThan(200.5)
    // Under a viaduct, terrain level across the road for a little is not the deck: it lies well under the deck's ends.
    const low = { async load() {}, at: ([x, y]: Point) => (x < east(20)[0] || x > east(280)[0] ? 200 : Math.abs(x - east(150)[0]) < band && Math.abs(y - east(0)[1]) > lidEdge ? 190 : 196) }
    expect(await street([motorway()], low)).toBeGreaterThan(200)
    // Where the terrain has the road under the deck, in its cutting or on the level, the deck clears it.
    const wide = east(170)[0] - east(150)[0]
    const cut = { async load() {}, at: ([x]: Point) => (Math.abs(x - east(150)[0]) < wide ? 197 : 200) }
    expect(await street([motorway()], cut)).toBeGreaterThan(197 + CLEARANCE.road - 0.5)
    expect(await street([motorway()], ground(200))).toBeGreaterThan(200 + CLEARANCE.road - 0.5)
  })

  it('reads the road through the ways it is split into under the lid', async () => {
    const [a, b, c] = [[east(150, -200), east(150, -20)], [east(150, -20), east(150, 20)], [east(150, 20), east(150, 200)]]
    expect(await street([a, b, c].map(points => ({ kind: 'road' as const, points, covered: true })))).toBeLessThan(200.5)
  })

  it('reads a road climbing out from under the lid at its level there, between its two sides by distance', async () => {
    // The lid reaches 20 m south of the street and 100 m north; the road is in its trench to the south and at the street to the north.
    const edge = { id: 'way/9', rings: [[east(-10, 100), east(310, 100), east(310, -20), east(-10, -20), east(-10, 100)]] }
    const south = Math.abs(east(0, -20)[1] - east(0)[1])
    const ramp = { async load() {}, at: ([x, y]: Point) => (Math.abs(x - east(150)[0]) < band && y - east(0)[1] > south ? 192 : 200) }
    const [deck] = await buildDecks(input({
      ways: [way(1, 0, 300)], outlines: [edge], onGround: new Set([key(east(0)), key(east(300))]), crossed: [motorway(true)],
    }), ramp)
    expect(Math.max(...deck.heights)).toBeLessThan(200.5)
  })

  it('meets a way it shares a node with where they cross, rather than clearing it', async () => {
    const node = east(150)
    const footway = { kind: 'path' as const, points: [east(150, -40), node, east(150, 40)] }
    const crossing = (shared: boolean) => buildDecks(input({
      ways: [{ ...way(1, 0, 300), points: shared ? [east(0), node, east(300)] : [east(0), east(300)] }],
      onGround: new Set([key(east(0)), key(east(300))]), crossed: [footway],
    }), ground(200)).then(([deck]) => Math.max(...deck.heights))
    expect(await crossing(true)).toBeLessThan(200.5)
    expect(await crossing(false)).toBeGreaterThan(200 + CLEARANCE.path - 0.5)
  })
})

describe('buildDecks at a junction', () => {
  it('rests the two halves of a road ending at a junction on the road running through it', async () => {
    // Memorial runs straight through the junction; Capitol, bending a little there, is split into two decks ending at its node.
    const node = east(150)
    const decks = await buildDecks(input({
      ways: [{ ...way(5, 0, 150), road: 'primary/Memorial' }, { ...way(6, 150, 300), road: 'primary/Memorial' },
        { id: 2, points: [east(150, -120), node], kind: 'road', layer: 1, width: 8, road: 'secondary/Capitol' },
        { id: 3, points: [node, east(156, 120)], kind: 'road', layer: 1, width: 8, road: 'secondary/Capitol' }],
      onGround: new Set([key(east(0)), key(east(300)), key(east(150, -120)), key(east(150, 120))]),
      // A road under Capitol's south half, close to the junction: resting on the north half, the joint stood clear of it.
      crossed: [{ kind: 'road', points: [east(100, -30), east(200, -30)] }],
    }), ground(200))
    const through = decks.find(d => d.ways.includes(5))!
    for (const id of [2, 3]) {
      const half = decks.find(d => d.ways.includes(id))!
      const end = half.points.reduce((b, p, i) => (Math.hypot(p[0] - node[0], p[1] - node[1]) < Math.hypot(half.points[b][0] - node[0], half.points[b][1] - node[1]) ? i : b), 0)
      expect(Math.abs(half.heights[end] - through.heights[Math.round(150 / STEP)])).toBeLessThan(0.3)
    }
  })
})

describe('buildDecks in an outline', () => {
  it('shapes twin carriageways to their outline, side by side and at one height', async () => {
    const twin = (id: number, north: number): Way => ({ id, points: [east(0, north), east(120, north)], kind: 'road', layer: 1, width: 8 })
    const outline = { id: 'way/9', rings: [[east(-10, 14), east(130, 14), east(130, -14), east(-10, -14), east(-10, 14)]] }
    const decks = await buildDecks(input({
      ways: [twin(1, 7), twin(2, -7)],
      onGround: new Set([key(east(0, 7)), key(east(120, 7)), key(east(0, -7)), key(east(120, -7))]),
      outlines: [outline],
      crossed: [{ kind: 'road', points: [east(60, -40), east(60, 40)] }],
    }), ground(100))
    const [north, south] = [decks.find(d => d.ways.includes(1))!, decks.find(d => d.ways.includes(2))!]
    expect(north.bridge).toBe('way/9')
    // Each reaches 7 m out to the outline and 7 m in, to meet its twin.
    expect(north.sides![0][10]).toBeCloseTo(7, 0)
    expect(north.sides![1][10]).toBeCloseTo(7, 0)
    expect(north.edges).toEqual([Math.max(...north.sides![0]), Math.max(...north.sides![1])])
    // Both ends run on 10 m to the outline's.
    expect(north.caps!.every(c => Math.abs(c + 10) < 0.6)).toBe(true)
    expect(north.heights[10]).toBeCloseTo(south.heights[10], 1)
  })

  // A main line 0-120 m with a 10.5 m carriageway in an outline 24 m across,
  // drawn with points alongside it so the outline fits it.
  const wide = { id: 'way/9', rings: [[east(-10, 12), east(60, 12), east(130, 12), east(130, -12), east(60, -12), east(-10, -12), east(-10, 12)]] }
  const main: Way = { ...way(1, 0, 120), width: 10.5 }
  const landed = new Set([key(east(0)), key(east(120))])

  it('rests a ramp ending within its outline\'s reach of the deck it meets, not only its carriageway\'s', async () => {
    // Ends 8 m from the main line's centre: past its carriageway, inside its outline.
    const ramp: Way = { id: 2, points: [east(60, -60), east(60, -8)], kind: 'road', layer: 1, width: 6 }
    const decks = await buildDecks(input({ ways: [main, ramp], outlines: [wide], onGround: new Set([...landed, key(east(60, -60))]) }), ground(100))
    expect(decks.find(d => d.ways.includes(2))!.grounded).toEqual([true, false])
  })

  it('takes in a sidewalk within its outline\'s reach, not only its carriageway\'s', async () => {
    // 11.5 m out from a 6 m carriageway: past its reach of 3 + MAX_REACH / 2, inside the outline's 12 + MAX_REACH / 2.
    const narrow: Way = { ...way(1, 0, 120), width: 6 }
    const sidewalk: Way = { id: 3, points: [east(0, 11.5), east(120, 11.5)], kind: 'path', layer: 1, width: 3 }
    const decks = await buildDecks(input({ ways: [narrow, sidewalk], outlines: [wide], onGround: landed }), ground(100))
    expect(decks.map(d => d.ways)).toEqual([[1, 3]])
  })

  it('keeps the edges fitted to its outline where it cannot be shaped to it', async () => {
    // Most of its points lie in a sliver of outline that no 6 m sample falls in.
    const crossing: Way = { id: 4, points: [east(0), east(50), east(50.5), east(51), east(100)], kind: 'road', layer: 1, width: 8 }
    const sliver = { id: 'way/5', rings: [[east(49.8, 10), east(50.5, 10), east(51.2, 10), east(51.2, -10), east(50.5, -10), east(49.8, -10), east(49.8, 10)]] }
    const [deck] = await buildDecks(input({ ways: [crossing], outlines: [sliver], onGround: new Set([key(east(0)), key(east(100))]) }), ground(100))
    expect(deck.bridge).toBe('way/5')
    expect(deck.sides).toBeNull()
    expect(deck.edges[0]).toBeCloseTo(10, 0)
    expect(deck.edges[1]).toBeCloseTo(10, 0)
  })

  it('shapes only road decks: a railway in an outline keeps its own width and name', async () => {
    const rail: Way = { id: 6, points: [east(0), east(120)], kind: 'rail', layer: 1, width: 3 }
    const [deck] = await buildDecks(input({ ways: [rail], outlines: [wide], onGround: landed }), ground(100))
    expect(deck.sides).toBeNull()
    expect(deck.edges).toEqual([1.5, 1.5])
    expect(deck.bridge).not.toBe('way/9')
  })

  it('holds a track to the height of the bridge it crosses, though it runs on far beyond', async () => {
    const span = { id: 'way/8', rings: [[east(380, 10), east(720, 10), east(720, -10), east(380, -10), east(380, 10)]], deck: 30, source: 'height' as const }
    const rail = (id: number, at: number[]): Way => ({ id, points: at.map(m => east(m)), kind: 'rail', layer: 1, width: 3 })
    const tracks = [rail(5, [0, 100, 200, 300, 400]), rail(6, [400, 550, 700]), rail(7, [700, 800, 900, 1000, 1100, 1200])]
    const decks = await buildDecks(input({ ways: tracks, outlines: [span], onGround: new Set([key(east(0)), key(east(1200))]) }), ground(0))
    const bridge = decks.find(d => d.ways.includes(6))!
    expect(bridge.ways).toEqual([6])
    expect(Math.max(...bridge.heights)).toBeGreaterThan(29)
  })

  it('leaves a deck in no outline with its edges throughout', async () => {
    const [deck] = await buildDecks(input({ ways: [way(1, 0, 60)], onGround: new Set([key(east(0)), key(east(60))]) }), ground(100))
    expect(deck.sides).toBeNull()
    expect(deck.caps).toBeNull()
  })
})

describe('heights OSM gives a deck', () => {
  // The San Diego–Coronado Bridge as profile.test.ts has it, on its two ways
  // (split at the crest's node), landing at both ends on approaches that
  // carry its grades on, over the bay.
  const [up, down, from, curve] = [0.0469091, 0.0502002, 1051.872, 857.198]
  const truth = (s: number) => {
    const u = Math.min(Math.max(s, from), from + curve) - from
    const z = 16 + up * from + up * u - ((up + down) / (2 * curve)) * u * u
    return s < from ? 16 + up * s : s > from + curve ? z - down * (s - from - curve) : z
  }
  const along_ = (p: Point) => (p[0] - east(0)[0]) / (east(1)[0] - east(0)[0])
  const terrain = { async load() {}, at: (p: Point) => {
    const s = along_(p)
    return s < 0 ? 16 + up * s : s > 2585 ? 30 - down * (s - 2585) : s < 40 || s > 2545 ? truth(s) : 0
  } }
  const bay = [[east(40, -200), east(2545, -200), east(2545, 200), east(40, 200), east(40, -200)]]
  const ends = new Set([key(east(0)), key(east(2585))])

  it('holds the San Diego–Coronado Bridge to its tagged nodes on its true grades and crest, built whole', async () => {
    const decks = await buildDecks(input({
      ways: [
        { id: 1, points: [east(0), east(1150), east(1435)], kind: 'road', layer: 1, width: 10, pins: [{ vertex: 1, height: 69.4 }, { vertex: 2, height: 75 }] },
        { id: 2, points: [east(1435), east(1740), east(2585)], kind: 'road', layer: 1, width: 10, pins: [{ vertex: 0, height: 75 }, { vertex: 1, height: 70.8 }] },
      ],
      onGround: ends,
      water: bay,
    }), terrain)
    expect(decks).toHaveLength(1)
    const d = along(decks[0].points)
    for (const [i, s] of d.entries()) expect(Math.abs(decks[0].heights[i] - truth(s))).toBeLessThan(0.3)
  })

  it('holds twin carriageways side by side each to its own tagged nodes', async () => {
    const twin = (id: number, north: number, height: number): Way =>
      ({ id, points: [east(0, north), east(300, north), east(600, north)], kind: 'road', layer: 1, width: 8, pins: [{ vertex: 1, height }] })
    const decks = await buildDecks(input({
      ways: [twin(1, 0, 215), twin(2, 9, 216)],
      onGround: new Set([0, 9].flatMap(n => [key(east(0, n)), key(east(600, n))])),
    }), ground(200))
    const at = (w: number) => { const deck = decks.find(x => x.ways.includes(w))!; return deck.heights[Math.round(300 / STEP)] }
    expect(at(1)).toBeCloseTo(215, 1)
    expect(at(2)).toBeCloseTo(216, 1)
  })

  it('leaves out a tagged height below the ground under it', async () => {
    const [deck] = await buildDecks(input({ ways: [{ ...way(1, 0, 300), points: [east(0), east(150), east(300)], pins: [{ vertex: 1, height: 150 }] }], onGround: ends }), ground(200))
    expect(deck.heights[25]).toBe(200)
  })

  it('clears a seamark charting the clearance under the bridge', async () => {
    const [deck] = await buildDecks(input({
      ways: [way(1, 0, 1000)],
      onGround: new Set([key(east(0)), key(east(1000))]),
      seamarks: [{ point: east(500, 12), clearance: 20 }],
    }), ground(0))
    expect(deck.heights[Math.round(500 / STEP)]).toBeGreaterThanOrEqual(20 + DECK_DEPTH - 0.5)
  })
})

describe('Dem', () => {
  it('falls back to a parent tile where the source has none', async () => {
    const asked: string[] = []
    const dem = new Dem(async (z, x, y) => {
      asked.push(`${z}/${x}/${y}`)
      return z === 15 ? null : flat(42)
    }, { zoom: 15, minZoom: 12, capacity: 8, concurrency: 2 })
    await dem.load([east(0), east(10)])
    expect(dem.at(east(0))).toBe(42)
    expect(asked.map(k => k.split('/')[0])).toEqual(['15', '14'])
  })

  it('keeps to its capacity as it loads, never dropping a tile the same load needs', async () => {
    let fetched = 0
    const dem = new Dem(async () => (fetched++, flat(7)), { zoom: 15, minZoom: 15, capacity: 2, concurrency: 2 })
    // Three tiles in one load: more than fit, but all are kept until it ends.
    const spread = [east(0), east(2000), east(4000)]
    await dem.load(spread)
    expect(fetched).toBe(3)
    expect(spread.map(p => dem.at(p))).toEqual([7, 7, 7])
    // The next load trims back to capacity, oldest first.
    await dem.load([east(6000)])
    expect(dem.size).toBe(2)
    await dem.load([east(4000)])
    expect(fetched).toBe(4)
    await dem.load([east(0)])
    expect(fetched).toBe(5)
  })

  it('counts a source configured only as a {z}/{x}/{y} template', () => {
    expect(demConfigured('https://tiles.mapterhorn.com/{z}/{x}/{y}.webp')).toBe(true)
    expect(demConfigured('off')).toBe(false)
  })

  it('samples pixel corners as MapLibre does', () => {
    const ramp = { size: 4, data: Float32Array.from({ length: 16 }, (_, i) => (i % 4) * 10) }
    expect(sampleHeights(ramp, 0.5, 0.5)).toBeCloseTo(20)
  })

  describe('beside a survey', () => {
    /** Pins every 20 m at `height`, between the ways' own ends, as surveyedWays leaves them. */
    const surveyed = (id: number, from: number, to: number, height: number, [first, last] = [from, to]): Way => {
      const at = [from, ...Array.from({ length: Math.floor((last - first) / 20) + 1 }, (_, k) => first + k * 20).filter(m => m > from && m < to), to]
      return { ...way(id, from, to), points: at.map(m => east(m)), pins: at.flatMap((m, vertex) => (m >= first && m <= last ? [{ vertex, height, surveyed: true }] : [])) }
    }
    const steepest = (d: { heights: number[] }) => Math.max(...d.heights.slice(1).map((h, i) => Math.abs(h - d.heights[i]) / STEP))
    /** The sharpest bend of a deck: how much its slope changes from one sample to the next. */
    const sharpest = ({ heights: h }: { heights: number[] }) => Math.max(...h.slice(2).map((_, i) => Math.abs(h[i + 2] - 2 * h[i + 1] + h[i]) / STEP))
    const of = (decks: Awaited<ReturnType<typeof buildDecks>>, id: number) => decks.find(d => d.ways.includes(id))!
    const gone = (ways: Way[]) => ways.map(({ pins, ...w }) => w as Way)

    it('a deck surveyed high over the road at its ends comes down to it by itself, and is as surveyed further on', async () => {
      const deck = of(await buildDecks(input({ ways: [surveyed(1, 0, 1000, 220, [12, 988])], onGround: new Set([key(east(0)), key(east(1000))]) }), ground(200)), 1)
      expect(steepest(deck)).toBeLessThan(0.12)
      for (const end of [deck.heights[0], deck.heights.at(-1)!]) expect(end).toBeLessThan(201.5)
      expect(deck.grounded).toEqual([true, true])
      for (const m of [260, 500, 740]) expect(deck.heights[Math.round(m / STEP)]).toBeCloseTo(220, 0)
    })

    it('a track keeps its survey to its end, as it climbs far too little to come down', async () => {
      const track: Way = { ...surveyed(1, 0, 1000, 220, [12, 988]), kind: 'rail' }
      const deck = of(await buildDecks(input({ ways: [track], onGround: new Set([key(east(0)), key(east(1000))]) }), ground(200)), 1)
      expect(deck.heights[4]).toBeCloseTo(220, 1)
      expect(deck.grounded).toEqual([false, false])
    })

    it('a deck surveyed high over a gully keeps its survey, where the road beyond is soon at its height', async () => {
      const bank = { async load() {}, at: ([x]: Point) => (x > east(1030)[0] || x < east(-30)[0] ? 220 : 200) }
      const deck = of(await buildDecks(input({ ways: [surveyed(1, 0, 1000, 220, [12, 988])], onGround: new Set([key(east(0)), key(east(1000))]) }), bank), 1)
      // Past the last places surveyed, 12 and 28 m from the ends, it only starts to give way.
      for (const h of deck.heights) expect(Math.abs(h - 220)).toBeLessThan(3.5)
      expect(deck.heights[4]).toBeCloseTo(220, 1)
      expect(deck.grounded).toEqual([false, false])
    })

    describe('that falls 5% to an end whose bank the terrain has lost', () => {
      // Surveyed at 205.6 to 215 between 12 and 200 m, so 205 at its end; the street is under that slope from 40 m on, at 203.
      const falling = (kind: Way['kind'] = 'road'): Way => {
        const w = surveyed(1, 0, 200, 0, [12, 200])
        const at = w.points.map(p => ((p[0] - east(0)[0]) / (east(1)[0] - east(0)[0])))
        return { ...w, kind, pins: w.pins!.map(p => ({ ...p, height: 205 + at[p.vertex] * 0.05 })) }
      }
      const beyond = (street: number, kind?: Way['kind']) => buildDecks(input({ ways: [falling(kind)], onGround: new Set([key(east(0))]) }),
        { async load() {}, at: ([x]: Point) => (x < east(-39)[0] ? street : 200) }).then(d => of(d, 1))

      it('is as surveyed to its very end, where the survey carried on comes down to the street', async () => {
        const deck = await beyond(203)
        expect(deck.heights[0]).toBeCloseTo(205, 0)
        expect(deck.heights[3]).toBeCloseTo(205 + 3 * STEP * 0.05, 0)
        expect(deck.grounded[0]).toBe(false)
        // Along the survey all the way, with nothing left of the climb from the lost bank.
        for (let i = 0; i * STEP < 60; i++) expect(Math.abs(deck.heights[i] - 205 - i * STEP * 0.05)).toBeLessThan(0.3)
      })
      it('comes down by itself where it does not, and where it is a path', async () => {
        expect((await beyond(200)).heights[0]).toBeLessThan(202)
        expect((await beyond(203, 'path')).heights[0]).toBeLessThan(204)
      })
    })

    it('a deck whose survey comes down to the ground still lands on it', async () => {
      const deck = of(await buildDecks(input({ ways: [surveyed(1, 0, 600, 201, [12, 588])], onGround: new Set([key(east(0)), key(east(600))]) }), ground(200)), 1)
      expect(deck.grounded).toEqual([true, true])
      expect(deck.heights[0]).toBeCloseTo(200, 1)
    })

    it('a ramp joined to a survey climbs to it over its own length, and one too short ends in the air', async () => {
      const build = (metres: number) => {
        const ramp: Way = { ...way(2, 0, 0), points: [east(300), east(300, metres)] }
        return buildDecks(input({ ways: [surveyed(1, 0, 600, 220), ramp], onGround: new Set([key(east(300, metres))]) }), ground(200)).then(d => of(d, 2))
      }
      const [long, short] = [await build(400), await build(40)]
      for (const ramp of [long, short]) {
        expect(steepest(ramp)).toBeLessThan(0.13)
        expect(ramp.heights[0]).toBeCloseTo(220, 1)
      }
      expect(long.grounded[1]).toBe(true)
      expect(long.heights.at(-1)).toBeCloseTo(200, 1)
      expect(short.grounded[1]).toBe(false)
      expect(short.heights.at(-1)).toBeGreaterThan(215)
    })

    it('a long viaduct on from a survey is itself again further on, and the ramps there as they were', async () => {
      const ways: Way[] = [surveyed(1, 0, 400, 240), { ...way(2, 400, 3400), layer: 2 }, { ...way(3, 0, 0), points: [east(2000), east(2000, 60)] }]
      const from = input({ ways, onGround: new Set([key(east(3400)), key(east(2000, 60))]), crossed: [500, 1000, 1500, 2000, 2500].map(m => ({ kind: 'road' as const, points: [east(m, -300), east(m, -20), east(m, 20)] })) })
      const [with_, without] = [await buildDecks(from, ground(200)), await buildDecks({ ...from, ways: gone(ways) }, ground(200))]
      expect(steepest(of(with_, 2))).toBeLessThan(0.12)
      expect(of(with_, 2).heights[0]).toBeCloseTo(240, 0)
      expect(Math.abs(of(with_, 2).heights[400] - of(without, 2).heights[400])).toBeLessThan(0.2)
      expect(steepest(of(with_, 3))).toBeLessThan(steepest(of(without, 3)) + 0.01)
    })

    it('a deck runs straight between two surveyed places near each other, whatever it seems to cross there', async () => {
      // Surveyed at 220 to 200 m and from 300 m on; between them the terrain is the roof of an anchorage at 219, with a path mapped under it.
      const roof = { async load() {}, at: ([x]: Point) => (x > east(195)[0] && x < east(305)[0] ? 219 : 200) }
      const gap = (from: number): Way => { const w = surveyed(1, 0, 600, 220); return { ...w, pins: w.pins!.filter(p => { const m = (w.points[p.vertex][0] - east(0)[0]) / (east(1)[0] - east(0)[0]); return m < 201 || m > from - 1 }) } }
      const path = { kind: 'path' as const, points: [east(250, -100), east(250, 100)] }
      const top = async (from: number) => Math.max(...of(await buildDecks(input({ ways: [gap(from)], crossed: [path] }), roof), 1).heights)
      expect(await top(300)).toBeLessThan(220.6)
      expect(await top(400)).toBeGreaterThan(221.5)
    })

    it('stairs from a surveyed deck still reach the ground', async () => {
      const stairs: Way = { ...way(2, 0, 0), kind: 'path', road: 'steps/', points: [east(300), east(300, 20)] }
      const deck = of(await buildDecks(input({ ways: [surveyed(1, 0, 600, 210), stairs], onGround: new Set([key(east(300, 20))]) }), ground(200)), 2)
      expect(deck.heights[0]).toBeCloseTo(210, 0)
      expect(deck.heights.at(-1)).toBeCloseTo(200, 1)
      expect(deck.grounded[1]).toBe(true)
    })

    it('a deck between two surveys runs from one to the other without sagging', async () => {
      const ways: Way[] = [surveyed(1, 0, 400, 230), { ...way(2, 400, 600), layer: 2 }, surveyed(3, 600, 1000, 230)]
      const deck = of(await buildDecks(input({ ways, onGround: new Set([key(east(0)), key(east(1000))]) }), ground(200)), 2)
      expect(Math.min(...deck.heights)).toBeGreaterThan(227)
    })

    it('bends no deck sharply: not where it comes down, nor on from a survey, nor over a deck the survey raised', async () => {
      const comesDown = input({ ways: [surveyed(1, 0, 1000, 220, [12, 988])], onGround: new Set([key(east(0)), key(east(1000))]) })
      const goesOn = input({ ways: [surveyed(1, 0, 800, 230, [0, 800]), { ...way(2, 800, 2000), layer: 2 }], onGround: new Set([key(east(2000))]) })
      const over: Way = { ...way(2, 0, 0), points: [east(300, -600), east(300, 600)], layer: 2 }
      const crosses = input({ ways: [surveyed(1, 0, 600, 212), over], onGround: new Set([key(over.points[0]), key(over.points[1])]) })
      for (const from of [comesDown, goesOn, crosses])
        for (const deck of await buildDecks(from, ground(200))) expect(sharpest(deck)).toBeLessThan(0.05)
    })

    it('bends no deck sharply where the points of a survey disagree', async () => {
      const deck = surveyed(1, 0, 600, 215)
      deck.pins = deck.pins!.map(p => ({ ...p, height: p.height + (p.vertex % 2 ? 0.6 : 0) }))
      const [built] = await buildDecks(input({ ways: [deck], onGround: new Set() }), ground(200))
      expect(sharpest(built)).toBeLessThan(0.05)
      for (let m = 200; m <= 400; m += 10) expect(Math.abs(built.heights[Math.round(m / STEP)] - 215.3)).toBeLessThan(0.6)
    })

    it('a survey that ends beside a lower height known otherwise does not sag past it', async () => {
      const half = surveyed(1, 0, 2000, 240, [0, 1000])
      const at = half.points.findIndex(p => p[0] > east(1010)[0])
      half.points.splice(at, 0, east(1020))
      half.pins!.push({ vertex: at, height: 236 })
      const without = { ...half, pins: half.pins!.filter(p => !p.surveyed) }
      const [deck, before] = await Promise.all([half, without].map(async w => of(await buildDecks(input({ ways: [w], onGround: new Set() }), ground(200)), 1)))
      for (let m = 1000; m < 2000; m += 20) expect(deck.heights[Math.round(m / STEP)]).toBeGreaterThan(before.heights[Math.round(m / STEP)] - 0.1)
      expect(sharpest(deck)).toBeLessThan(0.05)
    })

    it('a road over a deck the survey raised still clears it', async () => {
      const over: Way = { ...way(2, 0, 0), points: [east(300, -400), east(300, 400)], layer: 2 }
      const decks = await buildDecks(input({ ways: [surveyed(1, 0, 600, 220), over], onGround: new Set([key(east(0)), key(east(600)), key(over.points[0]), key(over.points[1])]) }), ground(200))
      expect(Math.max(...of(decks, 2).heights)).toBeGreaterThan(220 + CLEARANCE.deck - 1)
      expect(steepest(of(decks, 2))).toBeLessThan(0.12)
    })
  })

})
