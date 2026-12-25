/**
 * A fixed number of slots for work on an engine that cannot be told to stop.
 * Anyone may use all that are free. Whoever finds none waits, and the next one
 * goes to the waiting client that holds the fewest, so a single caller cannot
 * shut out the others, nor is a server that asks for many people held back
 * while there is room.
 */
export interface Slots {
  /** A function that gives the slot back, or null if none came free within `waitMs`. */
  take(client: string, waitMs: number): Promise<(() => void) | null>
  /** Slots taken now. */
  readonly taken: number
}

interface Waiting {
  client: string
  start: () => void
}

export function createSlots(total: number): Slots {
  const held = new Map<string, number>()
  const queue: Waiting[] = []
  let taken = 0

  const holds = (client: string) => held.get(client) ?? 0

  function hold(client: string): () => void {
    taken++
    held.set(client, holds(client) + 1)
    let given = false
    return () => {
      if (given) return
      given = true
      taken--
      const left = holds(client) - 1
      if (left) held.set(client, left)
      else held.delete(client)
      let next = 0
      for (let i = 1; i < queue.length; i++) if (holds(queue[i].client) < holds(queue[next].client)) next = i
      queue.splice(next, 1)[0]?.start()
    }
  }

  return {
    get taken() {
      return taken
    },
    take(client, waitMs) {
      if (taken < total) return Promise.resolve(hold(client))
      if (waitMs <= 0) return Promise.resolve(null)
      return new Promise((resolve) => {
        const waiting: Waiting = {
          client,
          start: () => {
            clearTimeout(timer)
            resolve(hold(client))
          },
        }
        const timer = setTimeout(() => {
          queue.splice(queue.indexOf(waiting), 1)
          resolve(null)
        }, waitMs)
        queue.push(waiting)
      })
    },
  }
}
