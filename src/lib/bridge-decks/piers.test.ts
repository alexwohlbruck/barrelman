import { describe, expect, it } from 'bun:test'
import type { DeckInput } from './build'
import { settlePiers } from './piers'
import { mercator, type Point, type Way } from './profile'

const M = 1 / (111320 * Math.cos((40 * Math.PI) / 180))
const at = (x: number): Point => mercator(-75 + x * M, 40)
const way = (id: number, from: number, to: number, pier = false): Way => ({ id, points: [at(from), at(to)], kind: 'road', layer: 1, width: 7, road: 'primary/A', ...(pier ? { pier } : {}) })
const input = (ways: Way[]): DeckInput => ({ ways, onGround: new Set(), outlines: [], kerbs: [], crossed: [], water: [] } as unknown as DeckInput)
const terrain = (z: (x: number) => number) => ({ async load() {}, at: ([x]: Point) => z((x - at(0)[0]) / (at(1)[0] - at(0)[0])) })

describe('settlePiers', () => {
  // Two spans of 70 m with 18 m between them.
  const bridge = [way(1, 0, 70), way(2, 70, 88, true), way(3, 88, 158)]

  it('leaves a piece to its bridge where the terrain has only the river there', async () => {
    const out = await settlePiers(input(bridge), terrain(x => (x < 2 || x > 156 ? 186 : x > 66 && x < 92 ? 177 : 175.6)))
    expect(out.ways.map(w => w.id)).toEqual([1, 2, 3])
  })

  it('puts it on the ground where the terrain has a bank or an island for it', async () => {
    const out = await settlePiers(input(bridge), terrain(x => (x > 66 && x < 92 ? 181 : 175.6)))
    expect(out.ways.map(w => w.id)).toEqual([1, 3])
    expect(out.onGround.size).toBe(2)
    expect(out.crossed.map(c => c.id)).toEqual([2])
  })

  it('does so between short bridges too, over streets', async () => {
    const out = await settlePiers(input([way(1, 50, 70), way(2, 70, 88, true), way(3, 88, 158)]), terrain(() => 100))
    expect(out.ways.map(w => w.id)).toEqual([1, 3])
  })
})
