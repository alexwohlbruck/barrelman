import { describe, expect, it } from 'bun:test'
import { chainsOf, halfWidth } from './generate-road-beds'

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
