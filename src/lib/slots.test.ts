import { describe, expect, test } from 'bun:test'
import { createSlots } from './slots'

describe('createSlots', () => {
  test('gives out no more than there are, and passes one on when it comes back', async () => {
    const slots = createSlots(2, 2)
    const first = await slots.take('a', 0)
    await slots.take('b', 0)
    expect(await slots.take('c', 0)).toBeNull()

    const waiting = slots.take('c', 1000)
    first!()
    first!() // giving it back twice frees it once
    expect(await waiting).toBeFunction()
    expect(slots.taken).toBe(2)
  })

  test('one client cannot take them all, nor hold up another while it waits', async () => {
    const slots = createSlots(3, 2)
    const mine = [await slots.take('a', 0), await slots.take('a', 0)]
    let third = false
    const waiting = slots.take('a', 1000).then((release) => ((third = true), release))
    expect(await slots.take('b', 0)).toBeFunction()
    expect(third).toBe(false)

    mine[0]!()
    expect(await waiting).toBeFunction()
  })

  test('gives up after the wait and leaves the queue', async () => {
    const slots = createSlots(1, 1)
    const release = await slots.take('a', 0)
    expect(await slots.take('b', 10)).toBeNull()
    release!()
    expect(slots.taken).toBe(0)
  })
})
