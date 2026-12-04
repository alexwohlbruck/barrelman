/**
 * The two parts of the GBFS catalog import that are SQL: the batched station
 * upsert, and which countries a region's boxes reach.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=… bun test import/gbfs-catalog.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, spyOn, test } from 'bun:test'
import { sql } from 'drizzle-orm'
import { connection, db, ensureGbfsSchema } from '../src/db'
import { countriesTouching, ensureBoundarySchema } from '../src/services/boundary-catalog.service'
import { STATION_BATCH, upsertStations, type StationRow } from './gbfs-catalog'

const ENABLED = Boolean(process.env.BARRELMAN_INTEGRATION_TESTS && process.env.DATABASE_URL)
const SYSTEM = 'gbfs-catalog-test'
const BOUNDARY_PREFIX = 'gbfs-catalog-test/'

const station = (n: number, over: Partial<StationRow> = {}): StationRow => ({
  stationId: `s${n}`,
  name: `Station ${n}`,
  lat: 40 + n / 10_000,
  lon: -74,
  capacity: 10,
  ...over,
})

const stored = async () => (await db.execute(sql`
  SELECT station_id, name FROM gbfs_stations WHERE system_id = ${SYSTEM} ORDER BY station_id
`)) as unknown as Array<{ station_id: string; name: string }>

describe.if(ENABLED)('GBFS catalog import', () => {
  beforeAll(async () => {
    await ensureGbfsSchema()
    await ensureBoundarySchema()
    await db.execute(sql`DELETE FROM gbfs_stations WHERE system_id = ${SYSTEM}`)
    await connection`DELETE FROM boundary_catalog WHERE id LIKE ${BOUNDARY_PREFIX + '%'}`
  })
  afterAll(async () => {
    await db.execute(sql`DELETE FROM gbfs_stations WHERE system_id = ${SYSTEM}`)
    await connection`DELETE FROM boundary_catalog WHERE id LIKE ${BOUNDARY_PREFIX + '%'}`
  })

  test('stores a system in one statement per batch, and updates on a second run', async () => {
    const rows = Array.from({ length: STATION_BATCH + 20 }, (_, i) => station(i))
    const execute = spyOn(db, 'execute')
    try {
      const result = await upsertStations(SYSTEM, rows)
      expect(execute).toHaveBeenCalledTimes(2)
      expect(result).toMatchObject({ stored: rows.length, first: rows[0], failed: 0, firstError: null })
    } finally { execute.mockRestore() }
    expect(await stored()).toHaveLength(rows.length)

    await upsertStations(SYSTEM, [station(3, { name: 'Renamed' })])
    const after = await stored()
    expect(after).toHaveLength(rows.length)
    expect(after.find((r) => r.station_id === 's3')?.name).toBe('Renamed')
  })

  test('one station Postgres refuses costs that station, not its batch', async () => {
    await db.execute(sql`DELETE FROM gbfs_stations WHERE system_id = ${SYSTEM}`)
    const result = await upsertStations(SYSTEM, [station(1), station(2, { capacity: 12.5 }), station(3)])
    expect(result).toMatchObject({ stored: 2, failed: 1 })
    expect(result.firstError).toBeTruthy()
    expect((await stored()).map((r) => r.station_id)).toEqual(['s1', 's3'])
  })

  test('finds the countries a box reaches, counting a subdivision for its country', async () => {
    const square = (w: number, s: number, e: number, n: number) =>
      JSON.stringify({ type: 'MultiPolygon', coordinates: [[[[w, s], [e, s], [e, n], [w, n], [w, s]]]] })
    const boundary = (id: string, iso1: string[], iso2: string[], geom: string) => connection`
      INSERT INTO boundary_catalog (id, label, name, iso3166_1, iso3166_2, pbf_url, bbox, geom)
      VALUES (${BOUNDARY_PREFIX + id}, ${id}, ${id}, ${iso1}, ${iso2}, 'https://example.com/x.pbf', '[]'::jsonb,
              ST_SetSRID(ST_GeomFromGeoJSON(${geom}), 4326))`
    // Made-up codes, so a catalog already in this database cannot answer for them.
    await boundary('mainland', ['Q1'], [], square(0, 0, 10, 10))
    await boundary('island', [], ['Q1-IS'], square(40, 0, 41, 1))
    await boundary('neighbour', ['Q2'], [], square(10, 0, 20, 10))
    await boundary('faraway', ['Q3'], [], square(100, 0, 110, 10))

    const pick = (c: Awaited<ReturnType<typeof countriesTouching>>) =>
      ['Q1', 'Q2', 'Q3'].filter((code) => c!.touching.has(code))

    const near = await countriesTouching([[8, 4, 12, 6]])
    expect(['Q1', 'Q2', 'Q3'].every((code) => near!.known.has(code))).toBe(true)
    expect(pick(near)).toEqual(['Q1', 'Q2'])
    expect(pick(await countriesTouching([[40.2, 0.2, 40.4, 0.4], [105, 5, 106, 6]]))).toEqual(['Q1', 'Q3'])
  })
})
