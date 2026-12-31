import { expect, spyOn, test } from 'bun:test'
import { buildCorridorPackage } from './offline-packages.service'
import { dbRouteStructureSource, deckCarrier, routeStructureSource } from './route-structures.service'

const at = (m: number): [number, number] => [-80.85, 35.2 + m / 111_195]
const deck = deckCarrier({
  id: 'a', kind: 'road', ways: ['1'], layer: 1, edges: [4, 4], step: 50,
  coords: [0, 50, 100].map(at), heights: [200, 205, 200], ground: [200, 200, 200],
})!

function corridor(radius: number) {
  const ways = [
    { id: 'way/1', tags: { highway: 'primary', bridge: 'yes' }, coords: [at(0), at(100)] },
    { id: 'way/2', tags: { highway: 'primary', tunnel: 'yes' }, coords: [at(100), at(200)] },
  ]
  let queries = 0
  const run = async <T>() => (++queries <= 2 ? ways : [{ present: false }]) as T[]
  return {
    build: () => buildCorridorPackage({ line: [at(0), at(200)], radius, majorRadius: 500, destinationRadius: 500 }, run),
    queries: () => queries,
  }
}

test('retry only interrupted edges, sharing the retry and preserving the first download', async () => {
  const { build, queries } = corridor(310)
  const decks = spyOn(dbRouteStructureSource, 'decks').mockRejectedValueOnce(Error('offline')).mockResolvedValue([deck])
  const tunnels = spyOn(dbRouteStructureSource, 'tunnels').mockResolvedValue([])
  try {
    const cold = build()
    expect(build()).toBe(cold)
    const partial = await cold
    const reads = queries()
    const retry = build()
    expect(build()).toBe(retry)
    const complete = await retry
    expect(complete.structures?.map(s => [s.edge, s.kind, s.deck])).toEqual([[0, 'bridge', 'a'], [1, 'tunnel', undefined]])
    expect(complete.structures?.[0].profile).toBeDefined()
    expect(partial.structures?.[0].profile).toBeUndefined()
    expect(await build()).toBe(complete)
    expect(queries()).toBe(reads)
    expect(decks).toHaveBeenCalledTimes(2)
    expect(tunnels).toHaveBeenCalledTimes(1)
  } finally {
    decks.mockRestore()
    tunnels.mockRestore()
  }
})

test('a cut-short SQL result and a stalled tunnel retry, confirmed absence sticks', async () => {
  const { build } = corridor(320)
  let queries = 0
  const source = routeStructureSource(async () => ++queries === 1 ? [] : [{ id: null, known: ['1'] }])
  const decks = spyOn(dbRouteStructureSource, 'decks').mockImplementation(source.decks)
  let finish!: () => void
  const stalled = new Promise<[]>(resolve => { finish = () => resolve([]) })
  const tunnels = spyOn(dbRouteStructureSource, 'tunnels').mockReturnValueOnce(stalled).mockResolvedValue([])
  try {
    const partial = await build()
    expect(partial.structures?.map(s => s.kind)).toEqual(['bridge', 'tunnel'])
    finish()
    const complete = await build()
    expect(complete).not.toBe(partial)
    expect(complete.structures).toEqual(partial.structures)
    expect(await build()).toBe(complete)
    expect(queries).toBe(2)
    expect(tunnels).toHaveBeenCalledTimes(2)
  } finally {
    finish()
    decks.mockRestore()
    tunnels.mockRestore()
  }
}, 1000)

test('an adjacent tile can supply a tunnel while its preferred tile retries without losing the first profile', async () => {
  const coords: [number, number][] = [[-80.86, 35.2], [-80.84, 35.2]]
  const way = { id: 'way/3', tags: { highway: 'primary', tunnel: 'yes' }, coords }
  let queries = 0
  const run = async <T>() => (++queries <= 2 ? [way] : [{ present: false }]) as T[]
  const build = () => buildCorridorPackage({ line: coords, radius: 330, majorRadius: 500, destinationRadius: 500 }, run)
  const bore = deckCarrier({
    id: 'b', kind: 'road', ways: ['3'], layer: -1, edges: [4, 4], step: 2000,
    coords, heights: [190, 190], ground: [200, 200],
  })!
  const tunnel = { ...bore, kind: 'tunnel' as const, id: undefined }
  const tunnels = spyOn(dbRouteStructureSource, 'tunnels')
    .mockRejectedValueOnce(Error('offline')).mockResolvedValueOnce([{ ...tunnel, heights: null }])
    .mockRejectedValueOnce(Error('offline')).mockResolvedValueOnce([])
    .mockResolvedValue([tunnel])
  try {
    const first = await build()
    expect(first.structures?.[0].profile?.[0][1]).toBeNull()
    const reads = queries
    const interrupted = await build()
    expect(interrupted.structures).toEqual(first.structures)
    const complete = await build()
    expect(complete.structures?.[0].profile?.[0][1]).toBe(190)
    expect(first.structures?.[0].profile?.[0][1]).toBeNull()
    expect(await build()).toBe(complete)
    expect(queries).toBe(reads)
  } finally {
    tunnels.mockRestore()
  }
})
