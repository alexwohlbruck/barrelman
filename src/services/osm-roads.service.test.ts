import { describe, expect, spyOn, test } from 'bun:test'
import { decodeRoadTile } from '../lib/osm-roads/decode'
import type { TileDeck } from '../lib/osm-roads/decks'
import { createRoadTiles, tileBounds, type Bounds, type RoadRows } from './osm-roads.service'

const ROWS: RoadRows = {
  ways: [{ id: 7, nodes: [1, 2], tags: { highway: 'service', source: 'survey' } }],
  nodes: [
    { id: 1, lat: 407_644_228, lng: -739_923_918, tags: { highway: 'stop' } },
    { id: 2, lat: 407_644_230, lng: -739_923_910, tags: null },
  ],
}

describe('tileBounds', () => {
  const metres = (degrees: number, lat = 0) => degrees * 111_320 * Math.cos((lat * Math.PI) / 180)

  test('neighbours share an edge, and a margin reaches past it', () => {
    const [, , east] = tileBounds(15, 9649, 12315)
    expect(tileBounds(15, 9650, 12315)[0]).toBe(east)
    const [west, south, , north] = tileBounds(15, 9649, 12315)
    const grown = tileBounds(15, 9649, 12315, 250)
    expect(metres(west - grown[0], north)).toBeCloseTo(250, 0)
    expect(metres(south - grown[1])).toBeGreaterThan(249)
    expect(metres(grown[3] - north)).toBeGreaterThan(249)
  })

  test('stays on the globe at its edges', () => {
    const [west, south, east, north] = tileBounds(15, 0, 0, 1000)
    expect(west).toBe(-180)
    expect(east).toBeLessThan(180)
    expect(south).toBeLessThan(north)
    expect(north).toBeLessThanOrEqual(90)
  })
})

describe('createRoadTiles', () => {
  test('encodes the rows, keeping only street tags', async () => {
    const tile = decodeRoadTile((await createRoadTiles(async () => ROWS)(15, 9649, 12315)).bytes)
    expect(tile.ways).toEqual([{ id: 7, nodes: [1, 2], tags: { highway: 'service' } }])
    expect(tile.nodes[0].tags).toEqual({ highway: 'stop' })
  })

  test('is empty where there are no roads', async () => {
    expect(await createRoadTiles(async () => ({ ways: [], nodes: [] }))(15, 1, 1)).toEqual({ bytes: new Uint8Array(0) })
  })

  const deck = {
    kind: 'road', layer: 1, what: 'service', grounded: [true, true], whole: [true, true], ways: [7],
    points: [[-73.99, 40.76], [-73.9899, 40.76]], heights: [5, 6.25], edges: [[3, 3]],
  } satisfies TileDeck

  test('puts the decks near a tile after its roads', async () => {
    let asked: Bounds | undefined
    const tile = createRoadTiles(async () => ROWS, 1, async (near) => ((asked = near), [deck]))
    const read = decodeRoadTile((await tile(15, 9649, 12315)).bytes)
    expect(read.ways).toHaveLength(1)
    expect(read.decks).toEqual([deck])
    expect(asked).toEqual(tileBounds(15, 9649, 12315, 400))
  })

  test('sends the roads when the decks cannot be read, says so once, and the decks come back by themselves', async () => {
    const errors = spyOn(console, 'error').mockImplementation(() => {})
    const logs = spyOn(console, 'log').mockImplementation(() => {})
    try {
      let [fail, asked] = [true, 0]
      const tile = createRoadTiles(async () => ROWS, 4, async () => {
        asked++
        if (fail) throw Object.assign(new Error('canceling statement due to user request'), { code: '57014' })
        return [deck]
      }, 20)
      const without = await tile(15, 1, 1)
      expect(without.withoutDecks).toBe(true)
      expect(decodeRoadTile(without.bytes)).toMatchObject({ ways: [{ id: 7 }], decks: [] })
      // Right after, other tiles do not wait to find out too.
      expect((await tile(15, 2, 1)).withoutDecks).toBe(true)
      expect(asked).toBe(1)
      await Bun.sleep(30)
      expect((await tile(15, 3, 1)).withoutDecks).toBe(true)
      expect(asked).toBe(2)
      expect(errors).toHaveBeenCalledTimes(1)
      fail = false
      await Bun.sleep(30)
      const back = await tile(15, 4, 1)
      expect(back.withoutDecks).toBeUndefined()
      expect(decodeRoadTile(back.bytes).decks).toEqual([deck])
    } finally {
      errors.mockRestore()
      logs.mockRestore()
    }
  })

  test('keeps a tile without its decks for a minute, one with them for an hour', async () => {
    const errors = spyOn(console, 'error').mockImplementation(() => {})
    const logs = spyOn(console, 'log').mockImplementation(() => {})
    const now = spyOn(performance, 'now')
    try {
      let [fail, reads, at] = [true, 0, 1_000_000]
      // The cache reads the clock once a millisecond.
      const pass = (ms: number) => ((at += ms), Bun.sleep(5))
      now.mockImplementation(() => at)
      const tile = createRoadTiles(async () => (reads++, ROWS), 4, async () => {
        if (fail) throw new Error('timeout')
        return [deck]
      })
      await tile(15, 1, 1)
      fail = false
      await pass(50_000)
      expect((await tile(15, 1, 1)).withoutDecks).toBe(true)
      await pass(20_000)
      expect((await tile(15, 1, 1)).withoutDecks).toBeUndefined()
      await pass(50 * 60_000)
      await tile(15, 1, 1)
      expect(reads).toBe(2)
    } finally {
      now.mockRestore()
      errors.mockRestore()
      logs.mockRestore()
    }
  })

  test('reads a tile once for callers at the same time and after', async () => {
    let reads = 0
    const tile = createRoadTiles(async () => (reads++, ROWS))
    await Promise.all([tile(15, 1, 1), tile(15, 1, 1)])
    await tile(15, 1, 1)
    expect(reads).toBe(1)
  })

  test('never reads more tiles at once than allowed, and serves them all', async () => {
    let [running, most] = [0, 0]
    const tile = createRoadTiles(async () => {
      most = Math.max(most, ++running)
      await Bun.sleep(1)
      running--
      return ROWS
    }, 2)
    const tiles = await Promise.all(Array.from({ length: 9 }, (_, x) => tile(15, x, 1)))
    expect(tiles.every(({ bytes }) => bytes.length > 0)).toBe(true)
    expect(most).toBe(2)
  })

  test('a failed read frees its place and is not remembered', async () => {
    let fail = true
    const tile = createRoadTiles(async () => {
      if (fail) throw new Error('cancelled')
      return ROWS
    }, 1)
    await expect(tile(15, 1, 1)).rejects.toThrow('cancelled')
    fail = false
    expect((await tile(15, 1, 1)).bytes.length).toBeGreaterThan(0)
  })
})
