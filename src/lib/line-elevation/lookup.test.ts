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

  describe('an answer that is not whole', () => {
    /** Answers in order, the last for good; a negative one is not whole. */
    const answering = (answers: number[], options: Parameters<typeof cachedLineSources<number>>[1]) => {
      let reads = 0
      return { read: cachedLineSources(async () => [answers[Math.min(reads++, answers.length - 1)]], { whole: ([n]) => n > 0, ...options }), reads: () => reads }
    }

    test('is read again soon, and not answered from meanwhile', async () => {
      const { read, reads } = answering([-1, 2], { ttl: 60_000, stale: true, retry: 5 })
      expect(await read(14, 1, 1)).toEqual([-1])
      expect(await read(14, 1, 1)).toEqual([-1])
      expect(reads()).toBe(1)
      await Bun.sleep(15)
      expect(await read(14, 1, 1)).toEqual([2])
      await Bun.sleep(15)
      expect(await read(14, 1, 1)).toEqual([2])
      expect(reads()).toBe(2)
    })

    test('does not take the place of one that is', async () => {
      const { read, reads } = answering([1, -2, 3], { ttl: 20, stale: true, retry: 5 })
      await read(14, 1, 1)
      await Bun.sleep(30)
      expect(await read(14, 1, 1)).toEqual([1])
      await Bun.sleep(15)
      expect(reads()).toBe(2)
      expect(await read(14, 1, 1)).toEqual([1])
      await Bun.sleep(0)
      expect(await read(14, 1, 1)).toEqual([3])
    })
  })
})
