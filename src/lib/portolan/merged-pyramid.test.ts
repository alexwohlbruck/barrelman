import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, utimesSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { encodeLayer, readLayer } from '../line-elevation/mvt'
import { canonicalJson, mergeIsStale, mergePyramids, planMerge, TIERS, unionBounds } from './merged-pyramid'

const MODES = { bus: { width: 0.5, opacity: 0.9 }, metro: { width: 1, opacity: 1 } }

describe('planMerge', () => {
  const plan = (index: Array<{ feed: string; maxzoom: number }>, modes: Record<string, unknown>) => planMerge(index, feed => modes[feed])

  test('puts continent-wide feeds in the intercity tier and the rest in local', () => {
    const { tiers, left } = plan(
      [
        { feed: 'a', maxzoom: 18 },
        { feed: 'b', maxzoom: 18 },
        { feed: 'amtrak', maxzoom: 15 },
        { feed: 'viarail', maxzoom: 15 },
      ],
      { a: MODES, b: { metro: MODES.metro, bus: MODES.bus }, amtrak: MODES, viarail: MODES },
    )
    expect(tiers).toEqual([
      { name: 'local', dir: '_local', maxzoom: 18, feeds: ['a', 'b'], modes: MODES },
      { name: 'intercity', dir: '_intercity', maxzoom: 15, feeds: ['amtrak', 'viarail'], modes: MODES },
    ])
    expect(left).toEqual([])
  })

  test('leaves a feed that differs from the rest of its tier on its own', () => {
    const { tiers, left } = plan(
      [
        { feed: 'a', maxzoom: 18 },
        { feed: 'odd', maxzoom: 18 },
        { feed: 'bare', maxzoom: 18 },
        { feed: 'amtrak', maxzoom: 15 },
        { feed: 'viarail', maxzoom: 15 },
        { feed: 'trans-siberian', maxzoom: 13 },
      ],
      { a: MODES, odd: { metro: { width: 2, opacity: 1 } }, amtrak: MODES, viarail: MODES, 'trans-siberian': MODES },
    )
    expect(tiers.map(t => t.feeds)).toEqual([['a'], ['amtrak', 'viarail']])
    expect(left).toEqual([
      { feed: 'odd', reason: 'its own mode widths' },
      { feed: 'bare', reason: 'no style manifest' },
      { feed: 'trans-siberian', reason: "max zoom 13, not intercity's 15" },
    ])
  })

  test('merges nothing from an empty index', () => {
    expect(plan([], {})).toMatchObject({ tiers: [{ feeds: [] }, { feeds: [] }], left: [] })
  })
})

test('canonicalJson ignores key order', () => {
  expect(canonicalJson({ b: 1, a: [{ d: 2, c: 3 }] })).toBe(canonicalJson({ a: [{ c: 3, d: 2 }], b: 1 }))
})

test('unionBounds spans every box and ignores missing ones', () => {
  expect(unionBounds([[-74, 40, -73, 41], undefined, [-75, 39.5, -73.5, 40.5]])).toEqual([-75, 39.5, -73, 41])
  expect(unionBounds([undefined])).toBeUndefined()
})

describe('mergePyramids', () => {
  let dir: string
  const tile = (route: string) => encodeLayer('ribbons', [{ properties: { routes: route }, lines: [[[0, 0], [10, 10]]] }])
  const put = (feed: string, z: number, x: number, y: number, bytes: Uint8Array) => {
    mkdirSync(join(dir, feed, `${z}`, `${x}`), { recursive: true })
    const path = join(dir, feed, `${z}`, `${x}`, `${y}.mvt`)
    writeFileSync(`${path}.tmp`, bytes)
    renameSync(`${path}.tmp`, path)
  }
  const feed = (name: string, bounds: number[], maxzoom = 18) => {
    mkdirSync(join(dir, name), { recursive: true })
    writeFileSync(join(dir, name, 'style.json'), JSON.stringify({ modes: MODES, colors: { [name]: 'fff' } }))
    writeFileSync(join(dir, name, 'tiles.json'), JSON.stringify({ vector_layers: [{ id: 'ribbons' }] }))
    return { feed: name, bounds, maxzoom }
  }
  const index = (entries: unknown[]) => writeFileSync(join(dir, 'index.json'), JSON.stringify(entries))
  const merged = (z: number, x: number, y: number, tier: string = TIERS.local) => join(dir, tier, `${z}`, `${x}`, `${y}.mvt`)
  const tileJson = (tier: string = TIERS.local) => JSON.parse(readFileSync(join(dir, tier, 'tiles.json'), 'utf8'))
  const feedsAt = (z: number, x: number, y: number, tier?: string) =>
    readLayer(new Uint8Array(readFileSync(merged(z, x, y, tier))), 'ribbons')!.features.map(f => `${f.properties._feed}:${f.properties.routes}`)

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'merged-pyramid-'))
  })
  afterEach(() => rmSync(dir, { recursive: true, force: true }))

  test('merges each tile across feeds, then rewrites only what changed', () => {
    const a = feed('a', [-74, 40, -73, 41])
    const b = feed('b', [-75, 40, -74, 41])
    index([a, b])
    put('a', 0, 0, 0, tile('A'))
    put('b', 0, 0, 0, tile('B'))
    put('a', 1, 0, 0, tile('A1'))
    put('b', 1, 1, 1, tile('B1'))

    const [first] = mergePyramids(dir)
    expect(first).toMatchObject({ tier: 'local', feeds: 2, tiles: 3, written: 3, removed: 0, failed: 0 })
    expect(feedsAt(0, 0, 0)).toEqual(['a:A', 'b:B'])
    expect(feedsAt(1, 0, 0)).toEqual(['a:A1'])
    expect(feedsAt(1, 1, 1)).toEqual(['b:B1'])
    expect(tileJson()).toMatchObject({ maxzoom: 18, bounds: [-75, 40, -73, 41], feeds: ['a', 'b'], tiles: ['{z}/{x}/{y}.mvt'], vector_layers: [{ id: 'ribbons' }] })
    expect(JSON.parse(readFileSync(join(dir, TIERS.local, 'style.json'), 'utf8'))).toEqual({ modes: MODES })

    expect(mergePyramids(dir)[0]).toMatchObject({ written: 0, removed: 0, version: first.version })

    put('b', 0, 0, 0, tile('B2'))
    expect(mergePyramids(dir)[0]).toMatchObject({ written: 1, removed: 0 })
    expect(feedsAt(0, 0, 0)).toEqual(['a:A', 'b:B2'])
  })

  test("names each feed's time zone and keeps one it can no longer read", () => {
    const entries = [feed('a', [0, 0, 1, 1]), feed('b', [0, 0, 1, 1])]
    index(entries)
    put('a', 0, 0, 0, tile('A'))
    put('b', 0, 0, 0, tile('B'))
    const [first] = mergePyramids(dir)
    expect(tileJson()).not.toHaveProperty('timezones')

    const [zoned] = mergePyramids(dir, undefined, () => ({ a: 'Asia/Tokyo', gone: 'Europe/Paris' }))
    expect(tileJson().timezones).toEqual({ a: 'Asia/Tokyo' })
    expect(zoned).toMatchObject({ written: 0, version: first.version })

    mergePyramids(dir, undefined, () => ({ b: 'America/Chicago' }))
    expect(tileJson().timezones).toEqual({ a: 'Asia/Tokyo', b: 'America/Chicago' })
  })

  test('drops what a feed leaving the index drew', () => {
    const a = feed('a', [0, 0, 1, 1])
    const b = feed('b', [0, 0, 1, 1])
    index([a, b])
    put('a', 0, 0, 0, tile('A'))
    put('b', 0, 0, 0, tile('B'))
    put('b', 1, 1, 1, tile('B1'))
    mergePyramids(dir)

    index([a])
    const [tally] = mergePyramids(dir)
    expect(tally).toMatchObject({ feeds: 1, written: 1, removed: 1 })
    expect(feedsAt(0, 0, 0)).toEqual(['a:A'])
    expect(existsSync(merged(1, 1, 1))).toBe(false)
    expect(tileJson().feeds).toEqual(['a'])
  })

  test('builds intercity rail into its own pyramid, and removes a tier left empty', () => {
    const a = feed('a', [-74, 40, -73, 41])
    const amtrak = feed('amtrak', [-126, 24, -66, 50.5], 15)
    index([a, amtrak])
    put('a', 0, 0, 0, tile('A'))
    put('amtrak', 0, 0, 0, tile('NE'))

    expect(mergePyramids(dir).map(t => [t.tier, t.feeds, t.written])).toEqual([['local', 1, 1], ['intercity', 1, 1]])
    expect(feedsAt(0, 0, 0)).toEqual(['a:A'])
    expect(feedsAt(0, 0, 0, TIERS.intercity)).toEqual(['amtrak:NE'])
    expect(tileJson(TIERS.intercity)).toMatchObject({ name: 'Intercity rail', maxzoom: 15, feeds: ['amtrak'] })

    index([a])
    mergePyramids(dir)
    expect(existsSync(join(dir, TIERS.intercity))).toBe(false)
  })

  describe('mergeIsStale', () => {
    const later = (path: string) => {
      const t = new Date(Date.now() + 60_000)
      utimesSync(path, t, t)
    }

    test('is stale until a merge runs, then until a member pyramid is rebuilt', () => {
      const a = feed('a', [0, 0, 1, 1])
      index([a])
      put('a', 0, 0, 0, tile('A'))
      expect(mergeIsStale(dir)).toBe(true)

      mergePyramids(dir)
      expect(mergeIsStale(dir)).toBe(false)

      later(join(dir, 'a', 'tiles.json'))
      expect(mergeIsStale(dir)).toBe(true)
    })

    test('is stale when index.json moves, as when a feed joins', () => {
      index([feed('a', [0, 0, 1, 1])])
      put('a', 0, 0, 0, tile('A'))
      mergePyramids(dir)

      later(join(dir, 'index.json'))
      expect(mergeIsStale(dir)).toBe(true)
    })

    test('retries a merge that left failed tiles', () => {
      index([feed('a', [0, 0, 1, 1])])
      put('a', 0, 0, 0, new Uint8Array([0xff, 0xff, 0xff]))
      const [tally] = mergePyramids(dir)
      expect(tally.failed).toBeGreaterThan(0)
      expect(mergeIsStale(dir)).toBe(true)
    })
  })
})
