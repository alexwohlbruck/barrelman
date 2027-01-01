/**
 * A dataset release with a landmark that goes below the ground, through the
 * import and into a tile, on a real PostGIS.
 *
 * The import owns the landmark tables, so this runs only where there are none
 * yet, as in CI; anywhere else it skips itself rather than replace real rows.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=… bun test src/services/landmark-openings.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import postgres from 'postgres'
import { readLayer } from '../lib/line-elevation/mvt'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const TABLES = 'landmark_roadways, landmarks, landmark_models, landmark_sources'
const client = DATABASE_URL ? postgres(DATABASE_URL, { max: 1, onnotice: () => {} }) : null
const [{ taken }] = client ? await client<{ taken: boolean }[]>`SELECT to_regclass('landmark_models') IS NOT NULL AS taken` : [{ taken: true }]
if (client && taken) console.log('landmark openings: skipped, this database has landmarks')

/** A model that is only its box: `r` metres each way and from y0 to y1. */
function glb(r: number, y0: number, y1: number): Uint8Array {
  const json = JSON.stringify({
    asset: { version: '2.0' }, scene: 0, scenes: [{ nodes: [0] }], nodes: [{ mesh: 0 }],
    meshes: [{ primitives: [{ attributes: { POSITION: 0 } }] }],
    accessors: [{ type: 'VEC3', componentType: 5126, count: 2, min: [-r, y0, -r], max: [r, y1, r] }],
  })
  const body = new TextEncoder().encode(json.padEnd(Math.ceil(json.length / 4) * 4))
  const out = new Uint8Array(20 + body.length), view = new DataView(out.buffer)
  ;[0x46546c67, 2, out.length, body.length, 0x4e4f534a].forEach((v, i) => view.setUint32(i * 4, v, true))
  out.set(body, 20)
  return out
}
const [lng, lat] = [-74.0131756, 40.7121392]
const z = 16, n = 2 ** z
const x = Math.floor(((lng + 180) / 360) * n)
const y = Math.floor(((1 - Math.asinh(Math.tan((lat * Math.PI) / 180)) / Math.PI) / 2) * n)
let dir = ''

/** Publish a release holding one pool, with or without its opening. */
async function publish(release: string, open: boolean) {
  const lod = async (name: string, bytes: Uint8Array) => {
    await Bun.write(join(dir, `models/${name}.glb`), bytes)
    return { url: `/models/${name}.glb`, bytes: bytes.length, sha256: new Bun.CryptoHasher('sha256').update(bytes).digest('hex') }
  }
  const asset = {
    id: 'pool', name: 'Pool', anchor: [lng, lat], heading: 0, axes: 'X east / Y up / Z south', minZoom: 14,
    lods: { low: await lod('low', glb(30, 0, 1)) },
    ...(open && { fillHoles: true, opening: { outline: [[[-5, -5], [5, -5], [5, 5]]], below: await lod('below', glb(31, -15, 1)) } }),
  }
  await Bun.write(join(dir, 'api/v1/latest.json'), JSON.stringify({ release, catalogue: '/catalogue.json' }))
  await Bun.write(join(dir, 'catalogue.json'), JSON.stringify({ assets: '/assets.json' }))
  await Bun.write(join(dir, 'assets.json'), JSON.stringify({ assets: [asset] }))
  const { importLandmarks } = await import('./landmark-import.service')
  const { sources } = await importLandmarks()
  return sources.find((s) => s.landmarks || s.unchanged)?.unchanged
}

const ENV = ['OPEN_LANDMARKS_URL', 'BARRELMAN_LANDMARKS_URL', 'LANDMARKS_CACHE_DIR'] as const
const saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]))

;(client && !taken ? describe : describe.skip)('landmark openings', () => {
  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), 'landmarks-'))
    process.env.OPEN_LANDMARKS_URL = 'off'
    process.env.BARRELMAN_LANDMARKS_URL = dir
    process.env.LANDMARKS_CACHE_DIR = join(dir, 'cache')
  })
  afterAll(async () => {
    for (const k of ENV) {
      if (saved[k] === undefined) delete process.env[k]
      else process.env[k] = saved[k]
    }
    await client!.unsafe(`DROP TABLE IF EXISTS ${TABLES} CASCADE`)
    await rm(dir, { recursive: true, force: true })
  })

  test('reach the tile with a model that is served, and go again with the release', async () => {
    const { landmarkTile, modelPath, refreshModelFiles } = await import('./landmarks.service')
    const tile = async () => Buffer.from(await landmarkTile(z, x, y)).toString('latin1')
    const properties = async () => readLayer(new Uint8Array(await landmarkTile(z, x, y)), 'landmarks')!.features[0].properties

    await publish('1', true)
    const open = await tile()
    expect(open).toContain('opening')
    expect(open).toContain('-5 -5 5 -5 5 5')
    const file = open.match(/pool-below\.[0-9a-f]{12}\.glb/)?.[0]
    expect(file).toBeDefined()
    const { opening, below, fillholes, ...rest } = await properties()
    expect([opening, below, fillholes]).toEqual(['-5 -5 5 -5 5 5', file!, true])
    await refreshModelFiles()
    expect(await modelPath(file!)).toStartWith(dir)
    // The tile's height is still the model's own, not the depth of the pit.
    const [row] = await client!`SELECT m.height_m, l.below_model_id FROM landmarks l JOIN landmark_models m ON m.id = l.model_id`
    expect(row).toMatchObject({ height_m: 1, below_model_id: 'pool-below' })

    // The same release is left alone, unless a server that knew no openings
    // was the last to take one in.
    expect(await publish('1', true)).toBe(true)
    await client!`UPDATE landmark_sources SET read_mark = NULL`
    await client!`UPDATE landmarks SET opening = NULL, below_model_id = NULL`
    expect(await publish('1', true)).toBe(false)
    expect(await tile()).toContain('opening')

    // Such a server can also drop the model below, not knowing it is in use.
    await client!`DELETE FROM landmark_models WHERE id = 'pool-below'`
    expect((await client!`SELECT below_model_id FROM landmarks`)[0].below_model_id).toBeNull()

    await publish('2', false)
    const closed = await tile()
    expect(closed).toContain('pool-low')
    // ST_AsMVT names every column in the layer's keys, so it is the values that must be gone.
    expect(closed).not.toContain('-5 -5 5 -5 5 5')
    expect(closed).not.toContain('pool-below')
    // All else is the same either way, for clients that know neither.
    expect(await properties()).toEqual(rest)
    expect((await client!`SELECT id FROM landmark_models`).map((m) => m.id)).toEqual(['pool-low'])
  })
})

afterAll(async () => { await client?.end() })
