/**
 * A new definition of a materialized map view takes the place of the served one
 * only once it is filled. Two versions of a small view in a throwaway schema.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/map-views.integration.test.ts
 */
import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'bun:test'
import { readFileSync } from 'fs'
import { join } from 'path'
import postgres from 'postgres'
import { fillMapLayers } from '../src/lib/map-layer-fill'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'map_views_test'
let sql: postgres.Sql

const start = 'SELECT begin_view'
const define = (version: string, value: string) => `${start}('names', '${version}');
  CREATE MATERIALIZED VIEW IF NOT EXISTS names AS SELECT n AS fid, ${value} AS name FROM source WITH NO DATA;
  CREATE UNIQUE INDEX IF NOT EXISTS names_fid_idx ON names (fid);
  SELECT settle_view('names', '${version}');`
const OLD = define('v1', "'old'::text")
const NEW = define('v2', "'new'::text")
const served = async () => [...await sql`SELECT DISTINCT name FROM names`].map((r) => r.name)
const fill = (pauses: number[] = []) => fillMapLayers((text) => sql.unsafe(text), { views: ['names'], layers: [], pauses, sleep: async () => {} })
const names = async () =>
  [...await sql`SELECT relname FROM pg_class WHERE relnamespace = ${SCHEMA}::regnamespace AND relname LIKE 'names%' ORDER BY 1`].map((r) => r.relname)

describe.skipIf(!DATABASE_URL)('a materialized view of another version', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA}; CREATE TABLE source AS SELECT 1 AS n;`)
    const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')
    await sql.unsafe(ddl.slice(ddl.indexOf('CREATE OR REPLACE FUNCTION rename_view'), ddl.indexOf('-- Rows are stored along a Hilbert curve')))
  })
  beforeEach(async () => {
    await sql.unsafe(`DROP MATERIALIZED VIEW IF EXISTS names, names_next, names_before; ${OLD}`)
    expect(await fill()).toEqual([])
  })
  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('serves until the new one is filled, however often the API starts', async () => {
    expect(await served()).toEqual(['old'])
    for (let starts = 0; starts < 3; starts++) await sql.unsafe(NEW)
    expect(await served()).toEqual(['old'])
    expect(await names()).toEqual(['names', 'names_fid_idx', 'names_next', 'names_next_fid_idx'])
    expect(await fill()).toEqual([])
    expect(await served()).toEqual(['new'])
    expect(await names()).toEqual(['names', 'names_fid_idx'])
    await sql.unsafe(NEW)
    await sql.unsafe('REFRESH MATERIALIZED VIEW CONCURRENTLY names')
    expect(await served()).toEqual(['new'])
  })

  test('serves on when the new one cannot be filled, and is not called done', async () => {
    await sql.unsafe(define('v2', '(1 / (n - 1))::text'))
    expect(await fill([1])).toEqual(['names'])
    expect(await served()).toEqual(['old'])
    // The repair takes the place of what failed.
    await sql.unsafe(define('v3', "'mended'::text"))
    expect(await fill()).toEqual([])
    expect(await served()).toEqual(['mended'])
  })

  test('comes back where a start broke off between the two', async () => {
    await sql.unsafe(`${start}('names', 'v2')`)
    expect(await names()).toEqual(['names_before', 'names_before_fid_idx'])
    await sql.unsafe(NEW)
    expect(await served()).toEqual(['old'])
    expect(await fill()).toEqual([])
    expect(await served()).toEqual(['new'])
  })
})
