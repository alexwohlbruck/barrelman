import { describe, expect, test } from 'bun:test'
import { mapPool } from './pool'

/** A task that reports how many of its kind ran at once. */
function tracker() {
  let running = 0
  const byKey = new Map<string, number>()
  const peak = { all: 0, key: 0 }
  return {
    peak,
    async run(key: string) {
      running++
      byKey.set(key, (byKey.get(key) ?? 0) + 1)
      peak.all = Math.max(peak.all, running)
      peak.key = Math.max(peak.key, byKey.get(key)!)
      await new Promise((resolve) => setTimeout(resolve, 1))
      running--
      byKey.set(key, byKey.get(key)! - 1)
    },
  }
}

describe('mapPool', () => {
  test('runs every item, in order, never more than the limit at once', async () => {
    const { peak, run } = tracker()
    const items = Array.from({ length: 50 }, (_, i) => i)
    const out = await mapPool(items, async (n) => { await run('x'); return n * 2 }, { limit: 16 })
    expect(out).toEqual(items.map((n) => n * 2))
    expect(peak.all).toBe(16)
  })

  test('holds items that share a key to the per-key limit, and fills the pool with the others', async () => {
    const { peak, run } = tracker()
    const hosts = [...Array.from({ length: 30 }, () => 'big.example'), ...Array.from({ length: 30 }, (_, i) => `small-${i}.example`)]
    await mapPool(hosts, run, { limit: 16, keyOf: (host) => host, perKey: 4 })
    expect(peak.key).toBe(4)
    expect(peak.all).toBe(16)
  })

  test('resolves for an empty list and rejects when a task does', async () => {
    expect(await mapPool([], async () => 1, { limit: 4 })).toEqual([])
    await expect(mapPool([1], async () => { throw new Error('boom') }, { limit: 4 })).rejects.toThrow('boom')
  })
})
