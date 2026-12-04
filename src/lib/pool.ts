export interface PoolOptions<T> {
  /** How many tasks run at once. */
  limit: number
  /** Items sharing a key are further held to `perKey` at once, so one host is not handed the whole pool. */
  keyOf?: (item: T) => string
  perKey?: number
}

/** Run `task` over `items` with bounded concurrency. Results keep the order of `items`. */
export function mapPool<T, R>(
  items: readonly T[],
  task: (item: T, index: number) => Promise<R>,
  { limit, keyOf, perKey = limit }: PoolOptions<T>,
): Promise<R[]> {
  const results = new Array<R>(items.length)
  const waiting = items.map((_, index) => index)
  const runningByKey = new Map<string, number>()
  let running = 0

  return new Promise((resolve, reject) => {
    const fill = () => {
      if (!waiting.length && running === 0) return resolve(results)
      for (let at = 0; at < waiting.length && running < limit; ) {
        const index = waiting[at]
        const key = keyOf?.(items[index])
        if (key !== undefined && (runningByKey.get(key) ?? 0) >= perKey) {
          at++
          continue
        }
        waiting.splice(at, 1)
        running++
        if (key !== undefined) runningByKey.set(key, (runningByKey.get(key) ?? 0) + 1)
        task(items[index], index).then((result) => {
          results[index] = result
          running--
          if (key !== undefined) runningByKey.set(key, runningByKey.get(key)! - 1)
          fill()
        }, reject)
      }
    }
    fill()
  })
}
