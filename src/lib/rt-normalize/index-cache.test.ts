import { describe, expect, it } from 'bun:test'
import { createIndexCache, estimateIndexBytes } from './index-cache'
import type { StaticIndex, StaticTrip } from './static-index'

const trip = (tripId: string, stops: number): StaticTrip => ({
  tripId, routeId: 'R', directionId: 0, serviceId: 'WK', blockId: '',
  stopIds: Array.from({ length: stops }, (_, i) => `S${i}`), times: new Int32Array(stops),
})

const index = (label: string, stops = 10): StaticIndex => {
  const trips = [trip(label, stops)]
  return {
    timezone: 'UTC', trips, byTripId: new Map([[label, trips]]), byTripPrefix: new Map(), byRoute: new Map([['R', trips]]),
    routeIds: new Set(['R']), stopIds: new Set(trips[0]!.stopIds), serviceDates: new Map(),
  }
}

function harness(opts: { maxBytes?: number; concurrency?: number } = {}) {
  let generation = 'build-1'
  const loads: string[] = []
  let failing = false
  const cache = createIndexCache({
    load: async path => {
      loads.push(path)
      await Bun.sleep(5)
      if (failing) throw new Error('unreadable')
      return index(`${path}@${generation}`)
    },
    generation: () => generation,
    maxBytes: opts.maxBytes ?? Number.MAX_SAFE_INTEGER,
    concurrency: opts.concurrency ?? 2,
    rebuildConcurrency: 1,
  })
  return {
    cache, loads,
    rebuildMotis: (next: string) => { generation = next },
    fail: (on: boolean) => { failing = on },
  }
}

describe('relay index cache', () => {
  it('loads a feed once and shares one load between concurrent callers', async () => {
    const { cache, loads } = harness()
    const [a, b] = await Promise.all([cache.get('1.zip'), cache.get('1.zip')])
    expect(a).toBe(b)
    expect(await cache.get('1.zip')).toBe(a)
    expect(loads).toEqual(['1.zip'])
  })

  it('keeps serving the old index while a new MOTIS dataset is indexed, then switches', async () => {
    const { cache, loads, rebuildMotis } = harness()
    const old = await cache.get('1.zip')
    rebuildMotis('build-2')
    expect(await cache.get('1.zip')).toBe(old)
    await Bun.sleep(20)
    expect((await cache.get('1.zip')).trips[0]!.tripId).toBe('1.zip@build-2')
    expect(loads).toEqual(['1.zip', '1.zip'])
  })

  it('drops the least recently used index past its size limit', async () => {
    const one = estimateIndexBytes(index('x'))
    const { cache, loads } = harness({ maxBytes: one * 2 })
    await cache.get('a.zip')
    await cache.get('b.zip')
    await cache.get('a.zip')
    await cache.get('c.zip')
    expect(cache.stats()).toMatchObject({ entries: 2, bytes: one * 2 })
    await cache.get('a.zip')
    await cache.get('b.zip')
    expect(loads).toEqual(['a.zip', 'b.zip', 'c.zip', 'b.zip'])
  })

  it('builds no more indexes at once than its concurrency', async () => {
    let running = 0, most = 0
    const cache = createIndexCache({
      load: async path => {
        most = Math.max(most, ++running)
        await Bun.sleep(5)
        running--
        return index(path)
      },
      generation: () => 'g',
      maxBytes: Number.MAX_SAFE_INTEGER,
      concurrency: 2,
      rebuildConcurrency: 1,
    })
    await Promise.all(Array.from({ length: 6 }, (_, i) => cache.get(`${i}.zip`)))
    expect(most).toBe(2)
  })

  it('after a dataset swap, rebuilds one feed at a time while each keeps serving its old index', async () => {
    let generation = 'build-1'
    let rebuilding = 0, mostRebuilding = 0
    const release = new Map<string, () => void>()
    const cache = createIndexCache({
      load: async path => {
        if (generation === 'build-2') {
          mostRebuilding = Math.max(mostRebuilding, ++rebuilding)
          await new Promise<void>(resolve => release.set(path, resolve))
          rebuilding--
        }
        return index(`${path}@${generation}`)
      },
      generation: () => generation,
      maxBytes: Number.MAX_SAFE_INTEGER,
      concurrency: 4,
      rebuildConcurrency: 1,
    })
    const label = async (path: string) => (await cache.get(path)).trips[0]!.tripId
    const settle = () => Bun.sleep(1)
    const feeds = ['a.zip', 'b.zip', 'c.zip']
    await Promise.all(feeds.map(path => cache.get(path)))

    generation = 'build-2'
    for (const path of feeds) expect(await label(path)).toBe(`${path}@build-1`)
    await settle()
    expect([...release.keys()]).toEqual(['a.zip'])
    expect(cache.stats()).toMatchObject({ building: 1, queued: 2 })

    release.get('a.zip')!()
    await settle()
    expect(await label('a.zip')).toBe('a.zip@build-2')
    expect(await label('b.zip')).toBe('b.zip@build-1')
    expect([...release.keys()]).toEqual(['a.zip', 'b.zip'])

    release.get('b.zip')!()
    await settle()
    release.get('c.zip')!()
    await settle()
    expect(await Promise.all(feeds.map(label))).toEqual(feeds.map(path => `${path}@build-2`))
    expect(mostRebuilding).toBe(1)
    expect(cache.stats()).toMatchObject({ building: 0, queued: 0 })
  })

  it('retries a feed that failed to load, and keeps the old index when a rebuild fails', async () => {
    const { cache, loads, rebuildMotis, fail } = harness()
    fail(true)
    await expect(cache.get('1.zip')).rejects.toThrow('unreadable')
    fail(false)
    const first = await cache.get('1.zip')
    fail(true)
    rebuildMotis('build-2')
    expect(await cache.get('1.zip')).toBe(first)
    await Bun.sleep(20)
    expect(await cache.get('1.zip')).toBe(first)
    expect(loads).toEqual(['1.zip', '1.zip', '1.zip'])
  })
})
