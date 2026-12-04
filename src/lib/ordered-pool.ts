import { envNumber } from '../config/env'

/** How many cells a cell-by-cell generator works out at once: GENERATOR_WORKERS, 4 unless set. */
export function generatorWorkers(): number {
  const workers = envNumber('GENERATOR_WORKERS', 4)
  if (!Number.isInteger(workers) || workers < 1) throw new Error(`GENERATOR_WORKERS must be a whole number of at least 1, got ${workers}`)
  return workers
}

/**
 * Runs `task` over `items`, at most `workers` at a time, and hands each result
 * to `commit` one at a time in the items' order: what `commit` writes is what
 * a loop over the items would have written, whichever task finishes first.
 * Each task is told which worker runs it, so a caller can keep one of
 * something per worker.
 *
 * No task starts more than `ahead` items past the one next to commit, which
 * bounds the results held for a slow one. After a task or a commit fails
 * nothing more is started or committed, and the error is thrown once the
 * tasks already running have settled.
 */
export async function pooled<T, R>(
  items: readonly T[],
  workers: number,
  task: (item: T, worker: number) => Promise<R>,
  commit: (result: R, item: T) => Promise<void> | void,
  ahead = workers * 8,
): Promise<void> {
  if (!Number.isInteger(workers) || workers < 1) throw new Error(`a pool needs at least 1 worker, got ${workers}`)
  const ready = new Map<number, R>()
  let [next, committed] = [0, 0]
  let failure: { error: unknown } | null = null
  let waiting: Array<() => void> = []
  const moved = () => new Promise<void>(resolve => waiting.push(resolve))
  const wake = () => {
    for (const resolve of waiting.splice(0)) resolve()
  }
  const fail = (error: unknown) => {
    failure ??= { error }
    wake()
  }
  let draining = false
  const drain = async () => {
    if (draining) return
    draining = true
    try {
      while (!failure && ready.has(committed)) {
        const result = ready.get(committed)!
        ready.delete(committed)
        await commit(result, items[committed])
        committed++
        wake()
      }
    } catch (error) {
      fail(error)
    } finally {
      draining = false
    }
  }
  const work = async (worker: number) => {
    for (;;) {
      while (!failure && next < items.length && next - committed >= Math.max(ahead, workers)) await moved()
      if (failure || next >= items.length) return
      const i = next++
      try {
        ready.set(i, await task(items[i], worker))
      } catch (error) {
        return fail(error)
      }
      await drain()
    }
  }
  await Promise.all(Array.from({ length: Math.min(workers, items.length) }, (_, worker) => work(worker)))
  if (failure) throw (failure as { error: unknown }).error
}
