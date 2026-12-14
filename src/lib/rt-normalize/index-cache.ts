/**
 * Static indexes for the relay, kept per feed until MOTIS loads a new dataset rather than whenever
 * its zip changes: gtfs-watch rewrites each zip several times before MOTIS rebuilds.
 */
import type { StaticIndex } from './static-index'

export interface IndexCacheOptions {
  load: (path: string) => Promise<StaticIndex>
  /** What a cached index must have been built under; a change rebuilds it in the background. */
  generation: (path: string) => string
  maxBytes: number
  /** Builds at once for feeds with no index yet, which have nothing to serve meanwhile. */
  concurrency: number
  /** Builds at once after a dataset swap. The old index serves meanwhile, so each one in flight holds both copies. */
  rebuildConcurrency: number
  onEvict?: (path: string, bytes: number) => void
}

interface Entry {
  generation: string
  index?: StaticIndex
  bytes: number
  pending?: Promise<StaticIndex>
}

/** Heap per stop time and per trip, measured on US feeds (45M stop times took about 2.4 GB). */
const BYTES_PER_CALL = 48
const BYTES_PER_TRIP = 200

/** A rough heap size for an index, for the cache's limit. */
export function estimateIndexBytes(index: StaticIndex): number {
  let bytes = index.stopIds.size * 64
  for (const trip of index.trips) bytes += BYTES_PER_TRIP + trip.stopIds.length * BYTES_PER_CALL
  for (const dates of index.serviceDates.values()) bytes += 64 + dates.size * 48
  return bytes
}

function limiter(concurrency: number) {
  let running = 0
  const waiting: Array<() => void> = []
  return {
    async run<T>(work: () => Promise<T>): Promise<T> {
      if (running >= concurrency) await new Promise<void>(resolve => waiting.push(resolve))
      running++
      try {
        return await work()
      } finally {
        running--
        waiting.shift()?.()
      }
    },
    get running() { return running },
    get queued() { return waiting.length },
  }
}

export function createIndexCache(options: IndexCacheOptions) {
  const entries = new Map<string, Entry>()
  let total = 0
  const firstLoads = limiter(options.concurrency)
  const rebuilds = limiter(options.rebuildConcurrency)

  function evict(keep: string) {
    for (const [path, entry] of entries) {
      if (total <= options.maxBytes) return
      if (path === keep || entry.pending) continue
      entries.delete(path)
      total -= entry.bytes
      options.onEvict?.(path, entry.bytes)
    }
  }

  function build(path: string, entry: Entry): Promise<StaticIndex> {
    const generation = options.generation(path)
    const queue = entry.index ? rebuilds : firstLoads
    const pending = queue.run(() => options.load(path))
      .then(index => {
        const bytes = estimateIndexBytes(index)
        total += bytes - entry.bytes
        Object.assign(entry, { index, generation, bytes })
        evict(path)
        return index
      })
      .catch(err => {
        // A rebuild that fails keeps serving the old index until the next dataset.
        if (entry.index) entry.generation = generation
        else if (entries.get(path) === entry) entries.delete(path)
        throw err
      })
      .finally(() => { entry.pending = undefined })
    entry.pending = pending
    return pending
  }

  return {
    get(path: string): Promise<StaticIndex> {
      const generation = options.generation(path)
      const entry = entries.get(path)
      if (!entry) {
        const fresh: Entry = { generation, bytes: 0 }
        entries.set(path, fresh)
        return build(path, fresh)
      }
      entries.delete(path)
      entries.set(path, entry)
      if (entry.index) {
        if (entry.generation !== generation && !entry.pending) build(path, entry).catch(() => {})
        return Promise.resolve(entry.index)
      }
      return entry.pending ?? build(path, entry)
    },
    stats: () => ({
      entries: entries.size,
      bytes: total,
      building: firstLoads.running + rebuilds.running,
      queued: firstLoads.queued + rebuilds.queued,
    }),
  }
}
