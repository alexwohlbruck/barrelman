/**
 * The queries behind a path's structures, against a few ways and decks in a
 * throwaway schema. Opt-in: `bun run test:integration`.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'bun:test'
import { drizzle } from 'drizzle-orm/postgres-js'
import postgres from 'postgres'
import { deckHeightSources, getRouteStructures, routeStructureSource, type RouteStructureSource } from './route-structures.service'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'route_structures_test'
const run = DATABASE_URL ? describe : describe.skip

let client: postgres.Sql
let source: RouteStructureSource
let execute: Parameters<typeof routeStructureSource>[0]
let fresh: () => RouteStructureSource

run('route structure queries', () => {
  beforeAll(async () => {
    const admin = postgres(DATABASE_URL!, { max: 1, onnotice: () => {} })
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA}`)
    await admin.end()
    client = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const line = (...lngs: number[]) => `ST_GeomFromText('LINESTRING(${lngs.map(lng => `${lng} 35.2`).join(', ')})', 4326)`
    await client.unsafe(`
      CREATE TABLE geo_places (osm_type char(1), osm_id bigint, tags jsonb, geom geometry(LineString, 4326));
      INSERT INTO geo_places VALUES
        ('W', 1, '{"highway": "primary"}', ${line(-80.852, -80.849)}), ('W', 2, '{"highway": "primary", "bridge": "yes", "layer": "2"}', ${line(-80.849, -80.847)}),
        ('N', 2, '{"tunnel": "yes"}', NULL);
      CREATE TABLE bridge_decks (id text, layer int, kind text, ways bigint[], edges real[], heights real[], ground real[], step real, geom geometry(LineString, 4326));
      INSERT INTO bridge_decks VALUES
        ('here', 2, 'road', '{2}', '{4,4}', '{210,215,210}', '{205,205,205}', 91, ${line(-80.849, -80.848, -80.847)}),
        ('over', 3, 'road', '{9}', '{4,4}', '{220,220}', '{205,205}', 182, ${line(-80.849, -80.847)}),
        ('far', 2, 'road', '{2}', '{4,4}', '{210,210}', '{205,205}', 182, ${line(-81.849, -81.847)});
    `)
    const db = drizzle(client)
    execute = query => db.execute(query).then(rows => Array.from(rows) as any[])
    fresh = () => ({ ...routeStructureSource(execute), tunnels: async () => [] })
  })

  // Each test asks anew: a source remembers what it was told.
  beforeEach(() => {
    source = fresh()
  })

  afterAll(async () => {
    await client?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await client?.end()
  })

  const box: [number, number, number, number] = [-80.85, 35.199, -80.846, 35.201]

  test('tags come from the ways alone', async () => {
    expect([...await source.tags([1, 2, 3])]).toEqual([
      [1, { bridge: null, tunnel: null, covered: null, layer: null }], [2, { bridge: 'yes', tunnel: null, covered: null, layer: '2' }],
    ])
  })

  test('a deck is found once, by its way and its place', async () => {
    const decks = await source.decks([1, 2], [box, box])
    expect(decks.map(d => [d.id, d.layer, d.ways])).toEqual([['here', 2, [2]]])
    expect(decks[0].heights!.map(h => Math.round(h))).toEqual([210, 215, 210])
  })

  test('what a deck rests on is read where it is kept, and missing where it is not', async () => {
    expect((await source.decks([2], [box]))[0]).not.toHaveProperty('source')
    expect(await deckHeightSources(['here'], execute)).toEqual(new Map())
    await client.unsafe(`ALTER TABLE bridge_decks ADD COLUMN height_source text; UPDATE bridge_decks SET height_source = 'surveyed' WHERE id = 'here'`)
    expect((await source.decks([2], [box]))[0]).not.toHaveProperty('source')
    source = fresh()
    expect((await source.decks([2], [box]))[0].source).toBe('surveyed')
    expect(await deckHeightSources(['here', 'over', 'none'], execute)).toEqual(new Map([['here', 'surveyed']]))
    expect((await source.decks([9], [box]))[0]).not.toHaveProperty('source')
  })

  test('a path over the bridge gets its heights', async () => {
    const all = await getRouteStructures({
      coordinates: [[-80.852, 35.2], [-80.849, 35.2], [-80.847, 35.2], [-80.845, 35.2]], distances: [0, 272, 454, 636],
      details: { osm_way_id: [[0, 1, 1], [1, 2, 2], [2, 3, 1]] },
    }, source)
    expect(all!.map(s => s.kind)).toEqual(['ground', 'bridge', 'ground'])
    expect(all![1]).toMatchObject({ deck: 'here', source: 'surveyed', layer: 2 })
    expect(Math.max(...all![1].profile!.map(p => p[1]!))).toBeCloseTo(215, 0)
  })
})
