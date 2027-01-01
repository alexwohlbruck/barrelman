import { afterEach, describe, expect, it } from 'bun:test'
import {
  FETCH_ATTEMPTS, landmarkRow, landmarkSources, MAX_RETRY_AFTER_MS, openingText, readSource, type LandmarkAsset, type LandmarkSource,
} from './landmark-import.service'
import { landmarkSourcePriority } from './landmarks.service'

const sha = (c: string) => c.repeat(64)
const asset = (over: Partial<LandmarkAsset> = {}): LandmarkAsset => ({
  id: 'arc-de-triomphe',
  name: 'Arc de Triomphe',
  anchor: [2.295, 48.8737],
  heading: 0,
  axes: 'X east / Y up / Z south',
  minZoom: 15,
  detailZoom: 17,
  lods: {
    low: { url: '/models/arc/a/low.glb', bytes: 100, sha256: sha('a') },
    detail: { url: '/models/arc/b/detail.glb', bytes: 900, sha256: sha('b') },
  },
  osm: { type: 'way', id: 226413508 },
  additionalOsm: [{ type: 'relation', id: 7 }],
  attribution: 'Open Landmarks; contains © OpenStreetMap contributors, ODbL-1.0',
  authors: ['Open Landmarks contributors'],
  artisticLicense: 'CC-BY-4.0',
  ...over,
})

const ENV = ['OPEN_LANDMARKS_URL', 'BARRELMAN_LANDMARKS_URL', 'LANDMARK_SOURCE_PRIORITY'] as const
const saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]))
afterEach(() => {
  for (const k of ENV) {
    if (saved[k] === undefined) delete process.env[k]
    else process.env[k] = saved[k]
  }
})

const source = (id: string): LandmarkSource => {
  for (const k of ENV) delete process.env[k]
  return landmarkSources().find((s) => s.id === id)!
}
const row = (src: LandmarkSource, a: LandmarkAsset) => {
  const r = landmarkRow(src, a)
  if ('skip' in r) throw new Error(r.skip)
  return r
}

describe('landmarkSources', () => {
  it('reads both datasets by default, Open Landmarks namespaced and ours not', () => {
    for (const k of ENV) delete process.env[k]
    expect(landmarkSources().map((s) => [s.id, s.base, s.idPrefix])).toEqual([
      ['openlandmarks', 'https://open-landmarks.benmaps.fr', 'ol-'],
      ['barrelman', 'https://alexwohlbruck.github.io/landmarks', ''],
    ])
  })

  it('switches a source off, and takes a local release directory', () => {
    process.env.OPEN_LANDMARKS_URL = 'off'
    process.env.BARRELMAN_LANDMARKS_URL = './dist/'
    const [ol, ours] = landmarkSources()
    expect(ol.base).toBeNull()
    expect(ours.base).toStartWith('/')
    expect(ours.base).toEndWith('/dist')
  })

  it('drops a trailing slash from a URL, and treats a blank one as unset', () => {
    process.env.OPEN_LANDMARKS_URL = 'https://example.org/ol/'
    process.env.BARRELMAN_LANDMARKS_URL = ''
    const [ol, ours] = landmarkSources()
    expect(ol.base).toBe('https://example.org/ol')
    expect(ours.base).toBe('https://alexwohlbruck.github.io/landmarks')
  })
})

describe('landmarkRow', () => {
  it('prefixes Open Landmarks ids so they cannot collide with ours', () => {
    const r = row(source('openlandmarks'), asset())
    expect(r.id).toBe('ol-arc-de-triomphe')
    expect(r.sourceId).toBe('arc-de-triomphe')
    expect(r.low.modelId).toBe('ol-arc-de-triomphe-low')
    expect(r.detail?.modelId).toBe('ol-arc-de-triomphe-detail')
  })

  it('keeps our ids as they were in the bundled catalog', () => {
    const r = row(source('barrelman'), asset({ id: 'eiffel-tower' }))
    expect(r.id).toBe('eiffel-tower')
    expect(r.low.modelId).toBe('eiffel-tower-low')
  })

  it('replaces the primary and additional OSM elements', () => {
    expect(row(source('openlandmarks'), asset()).replaces).toEqual(['way/226413508', 'relation/7'])
    expect(row(source('barrelman'), asset({ osm: null, additionalOsm: [] })).replaces).toEqual([])
  })

  it('keeps the CC BY credit on the model', () => {
    const r = row(source('openlandmarks'), asset())
    expect(r.license).toBe('CC-BY-4.0')
    expect(r.attribution).toContain('OpenStreetMap')
  })

  it('falls back to the source’s licence and credit where an asset states none', () => {
    const bare = asset({ artisticLicense: undefined, authors: undefined, attribution: undefined })
    expect(row(source('openlandmarks'), bare)).toMatchObject({
      license: 'CC-BY-4.0', author: 'Open Landmarks contributors', attribution: 'Open Landmarks; © OpenStreetMap contributors',
    })
    expect(row(source('barrelman'), bare)).toMatchObject({ license: 'CC0-1.0', author: 'Barrelman', attribution: null })
  })

  it('keeps a well-formed Wikidata id, for matching across sources', () => {
    expect(row(source('barrelman'), asset({ wikidata: 'Q243' })).wikidata).toBe('Q243')
    expect(row(source('barrelman'), asset({ wikidata: 'Eiffel' })).wikidata).toBeNull()
    expect(row(source('openlandmarks'), asset()).wikidata).toBeNull()
  })

  it('takes a bridge’s surveyed roadways, and leaves out a file it could not check', () => {
    const file = { url: '/roadways/golden-gate/x.json', bytes: 9, sha256: sha('c') }
    const ours = source('barrelman')
    expect(row(ours, asset({ roadways: file })).roadways).toEqual(file)
    expect(row(ours, asset()).roadways).toBeNull()
    expect(row(ours, asset({ roadways: { ...file, sha256: 'nope' } })).roadways).toBeNull()
    expect(row(ours, asset({ roadways: { ...file, url: 'https://example.org/x.json' } })).roadways).toBeNull()
  })

  it('drops the detail zoom when there is no detail model', () => {
    const r = row(source('openlandmarks'), asset({ lods: { low: asset().lods.low } }))
    expect(r.detail).toBeNull()
    expect(r.detailZoom).toBeNull()
  })

  it('skips what it cannot place correctly rather than guessing', () => {
    const ol = source('openlandmarks')
    expect(landmarkRow(ol, asset({ heading: 90 }))).toEqual({ skip: 'arc-de-triomphe: heading 90 is not baked' })
    expect('skip' in landmarkRow(ol, asset({ axes: 'X east / Y north / Z up' }))).toBe(true)
    expect('skip' in landmarkRow(ol, asset({ id: '../etc' }))).toBe(true)
    expect('skip' in landmarkRow(ol, asset({ lods: { low: { url: '/x', bytes: 1, sha256: 'nope' } } }))).toBe(true)
  })

  it('carries a signed elevation, and stands an asset without one on the ground', () => {
    expect(row(source('barrelman'), asset({ elevation: 10 })).elevation).toBe(10)
    expect(row(source('barrelman'), asset({ elevation: -7 })).elevation).toBe(-7)
    // Open Landmarks has no such field, and every release before it had none.
    expect(row(source('openlandmarks'), asset()).elevation).toBe(0)
  })

  it('fills holes only where the release says the terrain is wrong', () => {
    expect(row(source('barrelman'), asset({ fillHoles: true })).fillHoles).toBe(true)
    expect(row(source('openlandmarks'), asset()).fillHoles).toBe(false)
  })

  it('skips an elevation it could only draw wildly off the ground', () => {
    const ours = source('barrelman')
    expect(landmarkRow(ours, asset({ elevation: 250 }))).toEqual({
      skip: 'arc-de-triomphe: elevation 250 is not within ±200 m',
    })
    expect('skip' in landmarkRow(ours, asset({ elevation: Number.NaN }))).toBe(true)
    expect('skip' in landmarkRow(ours, asset({ elevation: '10' as unknown as number }))).toBe(true)
  })

  it('takes an opening in the ground with the model for what is below', () => {
    const ours = source('barrelman')
    const outline: [number, number][][] = [[[-5, -5], [5.126, -5], [5, 5]], [[-1, -1], [1, -1], [0, 1]]]
    const below = { url: '/models/arc/c/below.glb', bytes: 300, sha256: sha('c') }
    const open = row(ours, asset({ opening: { outline, below } }))
    expect(open.opening).toBe('-5 -5 5.13 -5 5 5;-1 -1 1 -1 0 1')
    expect(open.below).toEqual({ modelId: 'arc-de-triomphe-below', lod: below })
    expect(row(ours, asset({ opening: { outline } }))).toMatchObject({ opening: open.opening, below: null })
    expect(row(ours, asset())).toMatchObject({ opening: null, below: null })
    // An unsound outline leaves the ground closed, so its model must not come alone.
    expect(row(ours, asset({ opening: { outline: [], below } }))).toMatchObject({ opening: null, below: null })
    expect(row(ours, asset({ opening: { outline, below: { ...below, sha256: 'nope' } } })).below).toBeNull()
  })

  it('refuses an outline with too few, too far or broken points', () => {
    expect(openingText([[[0, 0], [1, 0]]])).toBeNull()
    expect(openingText([[[0, 0], [1, 0], [0, 2001]]])).toBeNull()
    expect(openingText([[[0, 0], [1, 0], [0, Number.NaN]]])).toBeNull()
    expect(openingText([[[0, 0], [1, 0], '; DROP']])).toBeNull()
    expect(openingText(Array(65).fill([[0, 0], [1, 0], [0, 1]]))).toBeNull()
    expect(openingText('0 0 1 0 0 1')).toBeNull()
  })

  it('keeps only well-formed entrance points', () => {
    const r = row(source('openlandmarks'), asset({ entranceLights: [[1, 0, 2], [Number.NaN, 0, 0], [1, 2]] as number[][] }))
    expect(r.entrances).toEqual([[1, 0, 2]])
  })
})

describe('landmarkSourcePriority', () => {
  it('defaults to Open Landmarks first', () => {
    delete process.env.LANDMARK_SOURCE_PRIORITY
    expect(landmarkSourcePriority()).toEqual(['openlandmarks', 'barrelman'])
  })

  it('ranks a source left off the list last, and ignores unknown names', () => {
    process.env.LANDMARK_SOURCE_PRIORITY = 'barrelman, bogus'
    expect(landmarkSourcePriority()).toEqual(['barrelman', 'openlandmarks'])
  })

  it('reads the retired `catalog` as our dataset', () => {
    process.env.LANDMARK_SOURCE_PRIORITY = 'catalog,openlandmarks'
    expect(landmarkSourcePriority()).toEqual(['barrelman', 'openlandmarks'])
  })
})

describe('readSource', () => {
  const realFetch = globalThis.fetch
  afterEach(() => { globalThis.fetch = realFetch })

  /** Answers in turn, repeating the last, and reads one file while noting each pause instead of taking it. */
  const read = async (...answers: (() => Response)[]) => {
    let calls = 0
    const pauses: number[] = []
    globalThis.fetch = (async () => answers[Math.min(calls++, answers.length - 1)]()) as unknown as typeof fetch
    const got = await readSource('https://example.org', '/a.glb.gz', 1000, async (ms) => { pauses.push(ms) })
      .then((bytes) => new TextDecoder().decode(bytes), (err: Error) => err)
    return { got, calls, pauses }
  }
  const ok = () => new Response('model')
  const status = (code: number, retryAfter?: string) => () =>
    new Response('no', { status: code, headers: retryAfter ? { 'retry-after': retryAfter } : {} })
  const dropped = () => { throw new TypeError('connection closed') }
  const cutShort = () => new Response(new ReadableStream({ start: (c) => c.error(new Error('cut short')) }))

  it('tries again after a 503, a dropped connection and a body cut short', async () => {
    const { got, calls } = await read(status(503), dropped, cutShort, ok)
    expect(got).toBe('model')
    expect(calls).toBe(4)
  })

  it('pauses longer each time, then gives up naming the file and the reason', async () => {
    const { got, calls, pauses } = await read(status(503))
    expect((got as Error).message).toBe(`https://example.org/a.glb.gz: HTTP 503, after ${FETCH_ATTEMPTS} tries`)
    expect(calls).toBe(FETCH_ATTEMPTS)
    expect(pauses).toHaveLength(FETCH_ATTEMPTS - 1)
    pauses.forEach((ms, i) => {
      expect(ms).toBeGreaterThanOrEqual(1000 * 2 ** i)
      expect(ms).toBeLessThanOrEqual(1500 * 2 ** i)
    })
  })

  it('waits as long as Retry-After asks, in seconds or until a date', async () => {
    expect((await read(status(429, '30'), ok)).pauses).toEqual([30_000])
    const { pauses } = await read(status(503, new Date(Date.now() + 60_000).toUTCString()), ok)
    expect(pauses[0]).toBeGreaterThan(55_000)
    expect(pauses[0]).toBeLessThanOrEqual(60_000)
  })

  it('does not shorten its own pause for a Retry-After of 0, or trip over an unreadable one', async () => {
    expect((await read(status(503, '0'), ok)).pauses[0]).toBeGreaterThanOrEqual(1000)
    expect((await read(status(503, 'soon'), ok)).got).toBe('model')
  })

  it('leaves a longer wait to the next import', async () => {
    const { got, calls } = await read(status(503, String(MAX_RETRY_AFTER_MS / 1000 + 1)), ok)
    expect((got as Error).message).toContain('asked to wait 121 s')
    expect(calls).toBe(1)
  })

  it('does not repeat a request that was refused', async () => {
    const { got, calls } = await read(status(404), ok)
    expect((got as Error).message).toBe('https://example.org/a.glb.gz: HTTP 404')
    expect(calls).toBe(1)
  })
})
