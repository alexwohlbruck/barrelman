import { describe, expect, test } from 'bun:test'
import { encodeLayer, layerNames, readLayer } from '../line-elevation/mvt'
import { FEED_KEY, mergeTiles, scaleGeometry } from './merge-tiles'

const concat = (...parts: Uint8Array[]) => {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0))
  let at = 0
  for (const p of parts) {
    out.set(p, at)
    at += p.length
  }
  return out
}

const line = (props: Record<string, string | number | boolean>, lines: Array<Array<[number, number]>>, id?: number) => ({ id, properties: props, lines })

describe('mergeTiles', () => {
  test('puts every feed of a layer into one layer, each feature tagged with its feed', () => {
    const subway = encodeLayer('ribbons', [line({ routes: 'A,C,E', mode: 'metro' }, [[[0, 0], [100, 50]]], 1)])
    const bus = encodeLayer('ribbons', [line({ routes: 'M15', mode: 'bus' }, [[[10, 10], [20, 20], [30, 10]]], 1)])
    const merged = mergeTiles([{ feed: 'nyc-subway', bytes: subway }, { feed: 'mta-bus', bytes: bus }])

    expect(layerNames(merged)).toEqual(['ribbons'])
    const { features, extent } = readLayer(merged, 'ribbons')!
    expect(extent).toBe(4096)
    expect(features.map(f => f.properties)).toEqual([
      { routes: 'A,C,E', mode: 'metro', [FEED_KEY]: 'nyc-subway' },
      { routes: 'M15', mode: 'bus', [FEED_KEY]: 'mta-bus' },
    ])
    expect(features.map(f => f.lines)).toEqual([[[[0, 0], [100, 50]]], [[[10, 10], [20, 20], [30, 10]]]])
    expect(features.map(f => f.id)).toEqual([1, 1])
  })

  test('keeps layers apart and in the order they first appear', () => {
    const a = concat(encodeLayer('ribbons', [line({ k: 'a' }, [[[0, 0], [1, 1]]])]), encodeLayer('stations', [{ properties: { name: 'Fulton St' }, lines: [[[5, 5]]], type: 1 }]))
    const b = encodeLayer('cat', [{ properties: { route: '2' }, lines: [[[7, 7]]], type: 1 }])
    const merged = mergeTiles([{ feed: 'a', bytes: a }, { feed: 'b', bytes: b }])
    expect(layerNames(merged)).toEqual(['ribbons', 'stations', 'cat'])
    expect(readLayer(merged, 'stations')!.features[0]).toMatchObject({ type: 1, properties: { name: 'Fulton St', [FEED_KEY]: 'a' }, lines: [[[5, 5]]] })
  })

  test('replaces a feed tag the input already carries, so a rerun cannot stack them', () => {
    const tagged = encodeLayer('ribbons', [line({ [FEED_KEY]: 'stale', mode: 'tram' }, [[[0, 0], [1, 1]]])])
    const { features } = readLayer(mergeTiles([{ feed: 'fresh', bytes: tagged }]), 'ribbons')!
    expect(features[0].properties).toEqual({ mode: 'tram', [FEED_KEY]: 'fresh' })
  })

  test('keeps every property type through the shared value table', () => {
    const a = encodeLayer('ribbons', [line({ band_min: 13, off: -2.5, ghost: true, route_color: 'EE352E' }, [[[0, 0], [1, 1]]])])
    const b = encodeLayer('ribbons', [line({ band_min: 13, off: 1.25, ghost: false, route_color: '0039A6' }, [[[0, 0], [1, 1]]])])
    const { features } = readLayer(mergeTiles([{ feed: 'a', bytes: a }, { feed: 'b', bytes: b }]), 'ribbons')!
    expect(features.map(f => f.properties)).toEqual([
      { band_min: 13, off: -2.5, ghost: true, route_color: 'EE352E', [FEED_KEY]: 'a' },
      { band_min: 13, off: 1.25, ghost: false, route_color: '0039A6', [FEED_KEY]: 'b' },
    ])
  })

  test('scales a coarser input up to the finest extent', () => {
    const coarse = encodeLayer('ribbons', [line({}, [[[100, 200], [300, 400]]])], 4096)
    const fine = encodeLayer('ribbons', [line({}, [[[1, 1], [2, 2]]])], 8192)
    const { features, extent } = readLayer(mergeTiles([{ feed: 'coarse', bytes: coarse }, { feed: 'fine', bytes: fine }]), 'ribbons')!
    expect(extent).toBe(8192)
    expect(features[0].lines).toEqual([[[200, 400], [600, 800]]])
    expect(features[1].lines).toEqual([[[1, 1], [2, 2]]])
  })

  test('is deterministic for the same inputs', () => {
    const a = encodeLayer('ribbons', [line({ m: 'x' }, [[[0, 0], [9, 9]]])])
    const b = encodeLayer('ribbons', [line({ m: 'y' }, [[[3, 3], [4, 4]]])])
    const inputs = [{ feed: 'a', bytes: a }, { feed: 'b', bytes: b }]
    expect(mergeTiles(inputs)).toEqual(mergeTiles(inputs))
  })
})

describe('scaleGeometry', () => {
  test('keeps commands and doubles each coordinate', () => {
    // MoveTo(1) to (2,3), LineTo(2) by (+1,+1), (-2,0), ClosePath
    const zz = (n: number) => (n < 0 ? -2 * n - 1 : 2 * n)
    const g = [(1 << 3) | 1, zz(2), zz(3), (2 << 3) | 2, zz(1), zz(1), zz(-2), zz(0), (1 << 3) | 7]
    expect(scaleGeometry(g, 2)).toEqual([(1 << 3) | 1, zz(4), zz(6), (2 << 3) | 2, zz(2), zz(2), zz(-4), zz(0), (1 << 3) | 7])
  })
})
