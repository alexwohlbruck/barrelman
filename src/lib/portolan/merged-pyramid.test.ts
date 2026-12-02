import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { encodeLayer, readLayer } from '../line-elevation/mvt'
import { canonicalJson, MERGED_DIR, mergePyramids, planMerge, unionBounds } from './merged-pyramid'

const MODES = { bus: { width: 0.5, opacity: 0.9 }, metro: { width: 1, opacity: 1 } }

describe('planMerge', () => {
  test('takes the feeds that share the commonest max zoom and mode widths', () => {
    const index = [
      { feed: 'a', maxzoom: 18 },
      { feed: 'b', maxzoom: 18 },
      { feed: 'amtrak', maxzoom: 15 },
      { feed: 'odd', maxzoom: 18 },
      { feed: 'bare', maxzoom: 18 },
    ]
    const modes: Record<string, unknown> = { a: MODES, b: { metro: MODES.metro, bus: MODES.bus }, amtrak: MODES, odd: { metro: { width: 2, opacity: 1 } } }
    const plan = planMerge(index, feed => modes[feed])
    expect(plan.maxzoom).toBe(18)
    expect(plan.feeds).toEqual(['a', 'b'])
    expect(plan.modes).toEqual(MODES)
    expect(plan.left).toEqual([
      { feed: 'amtrak', reason: 'max zoom 15, not 18' },
      { feed: 'odd', reason: 'its own mode widths' },
      { feed: 'bare', reason: 'no style manifest' },
    ])
  })

  test('merges nothing from an empty index', () => {
    expect(planMerge([], () => undefined)).toMatchObject({ feeds: [], left: [] })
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
  const feed = (name: string, bounds: number[]) => {
    mkdirSync(join(dir, name), { recursive: true })
    writeFileSync(join(dir, name, 'style.json'), JSON.stringify({ modes: MODES, colors: { [name]: 'fff' } }))
    writeFileSync(join(dir, name, 'tiles.json'), JSON.stringify({ vector_layers: [{ id: 'ribbons' }] }))
    return { feed: name, bounds, maxzoom: 1 }
  }
  const index = (entries: unknown[]) => writeFileSync(join(dir, 'index.json'), JSON.stringify(entries))
  const merged = (z: number, x: number, y: number) => join(dir, MERGED_DIR, `${z}`, `${x}`, `${y}.mvt`)
  const feedsAt = (z: number, x: number, y: number) =>
    readLayer(new Uint8Array(readFileSync(merged(z, x, y))), 'ribbons')!.features.map(f => `${f.properties._feed}:${f.properties.routes}`)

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

    const first = mergePyramids(dir)
    expect(first).toMatchObject({ feeds: 2, tiles: 3, written: 3, removed: 0, failed: 0 })
    expect(feedsAt(0, 0, 0)).toEqual(['a:A', 'b:B'])
    expect(feedsAt(1, 0, 0)).toEqual(['a:A1'])
    expect(feedsAt(1, 1, 1)).toEqual(['b:B1'])
    const tileJson = JSON.parse(readFileSync(join(dir, MERGED_DIR, 'tiles.json'), 'utf8'))
    expect(tileJson).toMatchObject({ maxzoom: 1, bounds: [-75, 40, -73, 41], feeds: ['a', 'b'], tiles: ['{z}/{x}/{y}.mvt'], vector_layers: [{ id: 'ribbons' }] })
    expect(JSON.parse(readFileSync(join(dir, MERGED_DIR, 'style.json'), 'utf8'))).toEqual({ modes: MODES })

    expect(mergePyramids(dir)).toMatchObject({ written: 0, removed: 0, version: first.version })

    put('b', 0, 0, 0, tile('B2'))
    expect(mergePyramids(dir)).toMatchObject({ written: 1, removed: 0 })
    expect(feedsAt(0, 0, 0)).toEqual(['a:A', 'b:B2'])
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
    const tally = mergePyramids(dir)
    expect(tally).toMatchObject({ feeds: 1, written: 1, removed: 1 })
    expect(feedsAt(0, 0, 0)).toEqual(['a:A'])
    expect(existsSync(merged(1, 1, 1))).toBe(false)
    expect(JSON.parse(readFileSync(join(dir, MERGED_DIR, 'tiles.json'), 'utf8')).feeds).toEqual(['a'])
  })
})
