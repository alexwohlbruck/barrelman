/** The driving corridor's queries against real PostGIS, in a throwaway schema. Opt-in: `bun run test:integration`. */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { drizzle } from 'drizzle-orm/postgres-js'
import type { SQL } from 'drizzle-orm'
import { dbUrl } from '../db'
import type { CorridorParams } from '../lib/offline/corridor'
import { buildCorridorPackage } from './offline-packages.service'

const SCHEMA = 'corridor_test'
const enabled = process.env.BARRELMAN_INTEGRATION_TESTS === '1'
const metre = 1 / 111_320

describe.skipIf(!enabled)('buildCorridorPackage', () => {
  let client: postgres.Sql
  const run = async <T>(query: SQL) => Array.from(await drizzle(client).execute(query)) as T[]
  const build = (line: CorridorParams['line']) =>
    buildCorridorPackage({ line, radius: 500, majorRadius: 2000, destinationRadius: 1000 }, run)
  const way = (id: number, name: string, highway: string, points: [east: number, north: number][]) =>
    client`INSERT INTO geo_places VALUES (${`way/${id}`}, 'line', ${client.json({ highway, name })},
      ST_GeomFromText(${`LINESTRING(${points.map(([e, n]) => `${-80 + e * metre} ${n * metre}`).join(', ')})`}, 4326))`
  const eastward = (id: number, name: string, highway: string, north: number) => way(id, name, highway, [[0, north], [1000, north]])
  const route = (metres: number): CorridorParams['line'] => [[-80, 0], [-80 + metres * metre, 0]]

  beforeAll(async () => {
    client = postgres(dbUrl, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await client.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, geom_type text, tags jsonb, geom geometry(Geometry, 4326))`)
    await eastward(1, 'Near St', 'residential', 100)
    await eastward(2, 'Far St', 'residential', 1500)
    await eastward(3, 'Main Rd', 'primary', 1500)
    await eastward(4, 'Footpath', 'footway', 100)
    await eastward(5, 'Beyond Rd', 'primary', 2500)
    await way(6, 'Cross St', 'residential', [[1000, 100], [1000, 400]])
  })
  afterAll(async () => {
    await client?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await client?.end()
  })
  test('takes every drivable street near the route, and main roads from further out', async () => {
    const { names, restrictions } = await build(route(1000))
    expect(names.filter(Boolean).sort()).toEqual(['Cross St', 'Main Rd', 'Near St'])
    expect(restrictions).toEqual([])
  })

  test('carries the turn restrictions between those streets', async () => {
    await client.unsafe(`
      CREATE TABLE turn_restrictions (relation_id int8, restriction text, from_way int8, via_node int8, to_way int8);
      INSERT INTO turn_restrictions VALUES (1, 'no_left_turn', 1, 1, 6), (2, 'no_left_turn', 1, 1, 99)`)
    const { restrictions } = await build(route(900))
    expect(restrictions).toHaveLength(3)
    expect(restrictions![2]).toBe(0)
  })
})
