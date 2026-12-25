/**
 * A fixed number of slots for work on an engine that cannot be told to stop,
 * with fewer for any one client. Whoever finds none free waits its turn; a
 * waiting client at its own limit does not hold up the next one.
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

export function createSlots(total: number, perClient: number): Slots {
  const held = new Map<string, number>()
  const queue: Waiting[] = []
  let taken = 0

  const fits = (client: string) => taken < total && (held.get(client) ?? 0) < perClient

  function hold(client: string): () => void {
    taken++
    held.set(client, (held.get(client) ?? 0) + 1)
    let given = false
    return () => {
      if (given) return
      given = true
      taken--
      const left = held.get(client)! - 1
      if (left) held.set(client, left)
      else held.delete(client)
      for (let next; (next = queue.findIndex((w) => fits(w.client))) >= 0; ) queue.splice(next, 1)[0].start()
    }
  }

  return {
    get taken() {
      return taken
    },
    take(client, waitMs) {
      if (fits(client)) return Promise.resolve(hold(client))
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
