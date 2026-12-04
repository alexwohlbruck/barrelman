import { describe, expect, it } from 'bun:test'
import { pooled } from './ordered-pool'

const tick = (ms = 1) => new Promise(resolve => setTimeout(resolve, ms))
const range = (n: number) => Array.from({ length: n }, (_, i) => i)

describe('pooled', () => {
  it('never runs more tasks at once than it has workers, and uses them all', async () => {
    let [running, peak] = [0, 0]
    await pooled(range(20), 3, async () => {
      peak = Math.max(peak, ++running)
      await tick()
      running--
    }, () => {})
    expect(peak).toBe(3)
  })

  it('commits every result in the items\' order, one at a time, whichever task finishes first', async () => {
    const committed: number[] = []
    let committing = 0
    await pooled([30, 1, 15, 2, 20, 1, 1, 9], 4, async ms => {
      await tick(ms)
      return ms * 2
    }, async result => {
      expect(++committing).toBe(1)
      await tick()
      committed.push(result)
      committing--
    })
    expect(committed).toEqual([60, 2, 30, 4, 40, 2, 2, 18])
  })

  it('gives each worker one task at a time', async () => {
    const busy = new Set<number>()
    await pooled(range(12), 4, async (_, worker) => {
      expect(busy.has(worker)).toBe(false)
      busy.add(worker)
      await tick()
      busy.delete(worker)
    }, () => {})
  })

  it('keeps working past a slow task, but no further than `ahead` items', async () => {
    const started: number[] = []
    let release = () => {}
    const slow = new Promise<void>(resolve => (release = resolve))
    const run = pooled(range(20), 2, async i => {
      started.push(i)
      if (i === 0) await slow
      else await tick()
    }, () => {}, 5)
    await tick(50)
    expect(started).toEqual([0, 1, 2, 3, 4])
    release()
    await run
    expect(started).toEqual(range(20))
  })

  it('throws a task\'s error once the running ones settle, starting and committing no more', async () => {
    const started: number[] = []
    const committed: number[] = []
    const run = pooled(range(8), 2, async i => {
      started.push(i)
      await tick(i === 0 ? 20 : 1)
      if (i === 2) throw new Error('cell 2 failed')
      return i
    }, i => void committed.push(i))
    await expect(run).rejects.toThrow('cell 2 failed')
    expect(started).toEqual([0, 1, 2])
    expect(committed).toEqual([])
  })

  it('throws a commit\'s error and commits nothing after it', async () => {
    const committed: number[] = []
    const run = pooled(range(8), 3, async i => i, i => {
      if (i === 3) throw new Error('write failed')
      committed.push(i)
    })
    await expect(run).rejects.toThrow('write failed')
    expect(committed).toEqual([0, 1, 2])
  })

  it('takes no items, and more workers than items', async () => {
    const committed: number[] = []
    await pooled([], 4, async () => 1, i => void committed.push(i))
    await pooled([7], 4, async i => i, i => void committed.push(i))
    expect(committed).toEqual([7])
  })
})
