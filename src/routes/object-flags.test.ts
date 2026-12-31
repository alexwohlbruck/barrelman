/**
 * /tiles/objects/flags: pictures of the flags on flagpoles. Read from the files
 * that ship, against the keys the database may put in a tile.
 */
import { afterEach, beforeEach, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import Elysia from 'elysia'
import { createObjectFlagRoutes, flagKeys } from './object-flags'
import { createTileRoutes } from './tiles'

const savedApiKey = process.env.BARRELMAN_API_KEY
beforeEach(() => {
  delete process.env.BARRELMAN_API_KEY
})
afterEach(() => {
  if (savedApiKey === undefined) delete process.env.BARRELMAN_API_KEY
  else process.env.BARRELMAN_API_KEY = savedApiKey
})

const file = (path: string) => join(import.meta.dir, '../..', path)
// Mounted the way src/index.ts mounts them, ahead of the Martin proxy.
const app = new Elysia()
  .use(createObjectFlagRoutes())
  .use(createTileRoutes({ fetchTile: async () => new Response('martin') }))
const get = (key: string) => app.handle(new Request(`http://localhost/tiles/objects/flags/${key}`))

/** Width and height of a PNG of eight bits a channel without a palette, which is what clients read. */
function sizeOf(png: Buffer) {
  expect(png.subarray(1, 4).toString()).toBe('PNG')
  expect(png[24]).toBe(8)
  expect([2, 6]).toContain(png[25])
  expect(png[28]).toBe(0)
  return [png.readUInt32BE(16), png.readUInt32BE(20)]
}

test('gives a flag in its own proportions', async () => {
  for (const [key, ratio] of [['US', 1.9], ['CH', 1], ['QA', 28 / 11], ['US-NC', 1.5]] as const) {
    const res = await get(key)
    expect(res.headers.get('content-type')).toBe('image/png')
    expect(res.headers.get('access-control-allow-origin')).toBe('*')
    expect(res.headers.get('cache-control')).toContain('max-age=604800')
    const [across, down] = sizeOf(Buffer.from(await res.arrayBuffer()))
    expect(Math.abs(across / down / ratio - 1)).toBeLessThan(0.02)
  }
})

test('every key a tile may name has a picture with its source and licence', () => {
  const sql = readFileSync(file('import/create-detail-views.sql'), 'utf8')
  const rows: string[][] = JSON.parse(
    sql.split('-- <flags: written by tools/flags/build.py>\n')[1].split('-- </flags>')[0].trim().slice(1, -1).replaceAll("''", "'"),
  )
  const named = new Set(rows.map(([, , key]) => key).filter(Boolean))
  const index = JSON.parse(readFileSync(file('assets/objects/flags/index.json'), 'utf8'))
  const keys = flagKeys()
  expect(named).toEqual(keys)
  expect(new Set(Object.keys(index))).toEqual(keys)
  for (const { licence, limits, author } of Object.values<{ licence: string; limits: string[]; author?: string }>(index)) {
    if (!['Public domain', 'CC0', 'Copyrighted free use'].includes(licence)) {
      expect(licence).toMatch(/^CC BY(-SA)? \d\.\d( [a-z]{2,3})?$/)
      expect(author).toBeTruthy()
    }
    expect(Array.isArray(limits)).toBe(true)
  }
  expect(index.CA.limits).toContain('trademarked')
  for (const key of keys) sizeOf(readFileSync(file(`assets/objects/flags/${key}.png`)))
})

test('no flag of another place stands in for one that is not known', () => {
  const pictures = new Map<string, string>()
  for (const key of flagKeys()) {
    const bytes = readFileSync(file(`assets/objects/flags/${key}.png`)).toString('base64')
    expect([key, pictures.get(bytes)]).toEqual([key, undefined])
    pictures.set(bytes, key)
  }
})

test('the index names whoever has to be credited, in plain words', () => {
  const index: Record<string, Record<string, string>> = JSON.parse(readFileSync(file('assets/objects/flags/index.json'), 'utf8'))
  const asked = Object.values(index).filter((flag) => flag.licence.startsWith('CC BY'))
  expect(asked.length).toBeGreaterThan(20)
  for (const flag of asked) {
    for (const text of [flag.title, flag.author, flag.changes]) {
      expect(text).toBeTruthy()
      expect(text).not.toMatch(/[<>]|&\w+;|\n|machine-readable/)
    }
    expect(flag.licenceUrl).toMatch(/^https:\/\/creativecommons\.org\/licenses\/by(-sa)?\/\d/)
    expect(flag.page).toMatch(/^https:\/\/commons\.wikimedia\.org\/wiki\/File:/)
  }
  expect(asked.find((flag) => flag.title === 'Flag of New York City')).toMatchObject({ author: 'Zscout370', licence: 'CC BY-SA 3.0' })
})

test('serves no other file', async () => {
  for (const key of ['ZZ', 'us', 'credits', 'index', 'index.json', 'US.png', '..%2F..%2FLICENSE.md']) {
    const res = await get(key)
    expect(res.status).toBe(404)
    expect(res.headers.get('cache-control')).toBe('no-store')
  }
})

test('needs a key where the server has one', async () => {
  process.env.BARRELMAN_API_KEY = 'secret'
  expect((await get('US')).status).toBe(401)
})
