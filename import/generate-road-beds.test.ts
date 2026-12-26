import { describe, expect, it } from 'bun:test'
import { metresPerUnit, type Point } from '../src/lib/bridge-mesh/decks'
import { overhead, type Above } from '../src/lib/road-beds/overhead'
import { chainsOf, halfWidth, layerNear } from './generate-road-beds'

const way = (id: string, road: string, ...coords: number[][]) => ({ id, road, coords })

describe('chainsOf', () => {
  it('joins ways that run straight on, whichever way round each is drawn and whatever it is called', () => {
    const west = way('1', 'residential/Elm/', [0, 0], [0.001, 0])
    const under = way('2', 'residential//', [0.002, 0], [0.001, 0])
    const east = way('3', 'residential/Elm/', [0.002, 0], [0.003, 0])
    for (const order of [[west, under, east], [under, east, west], [east, west, under]]) {
      const chains = chainsOf(order)
      expect(chains.length).toBe(1)
      const line = chains[0].flatMap(w => w.coords.map(c => c[0]))
      expect([...line].sort()).toEqual(line[0] < line[5] ? line : [...line].reverse())
      expect(new Set(chains[0].map(w => w.id)).size).toBe(3)
    }
  })

  it('stays on the same road at a fork, and does not turn a corner', () => {
    const chains = chainsOf([
      way('1', 'service/A/', [0, 0], [0.001, 0]),
      way('2', 'service/B/', [0.001, 0], [0.002, 0]),
      way('3', 'service/A/', [0.001, 0], [0.002, 0.0003]),
      way('4', 'service/A/', [0.002, 0.0003], [0.002, 0.002]),
    ])
    expect(chains.map(c => c.map(w => w.id))).toEqual([['1', '3'], ['2'], ['4']])
  })

  it('goes round a loop once', () => {
    const p = [0, 1, 2, 3, 4, 5, 6, 7].map(k => [Math.cos((k * Math.PI) / 4) / 1000, Math.sin((k * Math.PI) / 4) / 1000])
    const ways = p.map((c, k) => way(String(k), 'track//', c, p[(k + 1) % 8]))
    expect(chainsOf(ways).flat().length).toBe(8)
  })
})

describe('halfWidth', () => {
  it('takes a tagged width, then lanes, then what its class usually has', () => {
    expect(halfWidth({ highway: 'residential', width: '9', lanes: null })).toBe(4.5)
    expect(halfWidth({ highway: 'secondary', width: null, lanes: '4' })).toBeCloseTo(7.6)
    expect(halfWidth({ highway: 'footway', width: null, lanes: null })).toBe(1.5)
    expect(halfWidth({ highway: 'primary', width: null, lanes: null })).toBeCloseTo(4.3)
    expect(halfWidth({ highway: null, width: null, lanes: null })).toBe(2.2)
  })
})

describe('layerNear', () => {
  const [X, Y] = [0.256, 0.372]
  const M = 1 / metresPerUnit(Y)
  const at = (x: number, y: number): Point => [X + x * M, Y + y * M]
  // A street runs onto a bridge, whose sidewalk has a deck of its own that starts a little earlier.
  const street = [at(-100, 0), at(0, 0)]
  const bridge: Above = { layer: 1, half: 4, points: [at(0, 0), at(60, 0)] }
  const sidewalk: Above = { layer: 1, half: 1.5, points: [at(-3, 6), at(60, 6)] }
  const under = (above: Above[]) => {
    const [beneath, near] = [overhead(above, 5), layerNear([street], [bridge], above)]
    return (x: number) => beneath(at(x, 0), near(at(x, 0), 0))
  }

  it('does not take a road for one beneath the sidewalk of the bridge it goes onto', () => {
    const beneath = overhead([bridge, sidewalk], 5)
    expect(beneath(at(-1, 0), 0)).toBe(true)
    for (let x = -40; x <= 0; x++) expect(under([bridge, sidewalk])(x)).toBe(false)
  })

  it('still has it beneath a deck that crosses it, even right before the bridge, and one higher than its bridge', () => {
    const across = (x: number, layer: number): Above => ({ layer, half: 4, points: [at(x, -50), at(x, 50)] })
    expect(under([bridge, across(-40, 1)])(-40)).toBe(true)
    expect(under([bridge, across(-9, 1)])(-9)).toBe(true)
    expect(under([bridge, across(-5, 2)])(-5)).toBe(true)
  })
})
