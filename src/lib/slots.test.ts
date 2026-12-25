import { describe, expect, test } from 'bun:test'
import { createSlots } from './slots'

describe('createSlots', () => {
  test('gives out no more than there are, and passes one on when it comes back', async () => {
    const slots = createSlots(2)
    const first = await slots.take('a', 0)
    await slots.take('b', 0)
    expect(await slots.take('c', 0)).toBeNull()

    const waiting = slots.take('c', 1000)
    first!()
    first!() // giving it back twice frees it once
    expect(await waiting).toBeFunction()
    expect(slots.taken).toBe(2)
  })

  test('one client may use all that are free, but the next goes to whoever holds fewest', async () => {
    const slots = createSlots(3)
    const mine = [await slots.take('a', 0), await slots.take('a', 0), await slots.take('a', 0)]
    const order: string[] = []
    const again = slots.take('a', 1000).then(() => order.push('a'))
    const other = slots.take('b', 1000).then(() => order.push('b'))
    mine[0]!()
    await other
    expect(order).toEqual(['b'])
    mine[1]!()
    await again
    expect(order).toEqual(['b', 'a'])
    expect(slots.taken).toBe(3)
  })

  test('gives up after the wait and leaves the queue', async () => {
    const slots = createSlots(1)
    const release = await slots.take('a', 0)
    expect(await slots.take('b', 10)).toBeNull()
    release!()
    expect(slots.taken).toBe(0)
  })
})
