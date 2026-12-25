import { describe, expect, test } from 'bun:test'
import { cachedLineSources } from './lookup'

describe('cachedLineSources', () => {
  const counting = (options: Parameters<typeof cachedLineSources>[1]) => {
    let reads = 0
    return { read: cachedLineSources(async () => [++reads], options), reads: () => reads }
  }

  test('a tile asked for twice at once is read once', async () => {
    const { read, reads } = counting({})
    expect(await Promise.all([read(14, 1, 1), read(14, 1, 1)])).toEqual([[1], [1]])
    expect(reads()).toBe(1)
  })

  test('a tile past its time is answered from while it is read again', async () => {
    const { read } = counting({ ttl: 5, stale: true })
    await read(14, 1, 1)
    await Bun.sleep(15)
    expect(await read(14, 1, 1)).toEqual([1])
    await Bun.sleep(0)
    expect(await read(14, 1, 1)).toEqual([2])
  })

  test('without `stale` it is read again first', async () => {
    const { read } = counting({ ttl: 5 })
    await read(14, 1, 1)
    await Bun.sleep(15)
    expect(await read(14, 1, 1)).toEqual([2])
  })
})
