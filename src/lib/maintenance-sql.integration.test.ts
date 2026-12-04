/**
 * The connection in-process SQL jobs run on, and what an index file does about
 * a build that was cut off, against a table of its own.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test src/lib/maintenance-sql.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { runStatements, withMaintenanceConnection } from './maintenance-sql'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const TABLE = 'maintenance_sql_test'
const INDEX = `${TABLE}_n_idx`
const run = DATABASE_URL ? describe : describe.skip

const indexState = () =>
  withMaintenanceConnection(async (client) => {
    const [row] = await client`
      SELECT i.indisvalid AS valid, i.indisunique AS "unique" FROM pg_index i
      JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = ${INDEX}`
    return row && { valid: row.valid, unique: row.unique }
  })

run('maintenance SQL', () => {
  beforeAll(async () => {
    await withMaintenanceConnection((client) =>
      client.unsafe(`DROP TABLE IF EXISTS ${TABLE}; CREATE TABLE ${TABLE} (n int); INSERT INTO ${TABLE} VALUES (1), (1), (2)`),
    )
  })

  afterAll(async () => {
    await withMaintenanceConnection((client) => client.unsafe(`DROP TABLE IF EXISTS ${TABLE}`))
  })

  test('has no statement timeout, unlike the API pool', async () => {
    const pool = postgres(DATABASE_URL!, { max: 1, connection: { statement_timeout: 100 } })
    await expect(pool`SELECT pg_sleep(0.5)`.execute()).rejects.toThrow(/statement timeout/)
    await pool.end()

    const [{ statement_timeout }] = await withMaintenanceConnection((client) => client`SHOW statement_timeout`)
    expect(statement_timeout).toBe('0')
    await withMaintenanceConnection((client) => client`SELECT pg_sleep(0.5)`)
  })

  test('rebuilds an index a failed concurrent build left invalid', async () => {
    const failed = withMaintenanceConnection((client) =>
      client.unsafe(`CREATE UNIQUE INDEX CONCURRENTLY ${INDEX} ON ${TABLE} (n)`),
    )
    await expect(failed).rejects.toThrow(/could not create unique index/)
    expect(await indexState()).toEqual({ valid: false, unique: true })

    const steps: string[] = []
    await withMaintenanceConnection((client) =>
      runStatements(client, [`CREATE INDEX CONCURRENTLY IF NOT EXISTS ${INDEX} ON ${TABLE} (n)`, 'SELECT 1'], (i, statement) =>
        steps.push(`${i} ${statement.slice(0, 6)}`),
      ),
    )
    expect(await indexState()).toEqual({ valid: true, unique: false })
    expect(steps).toEqual(['0 CREATE', '1 SELECT'])
  })

  test('leaves a valid index as it is', async () => {
    await withMaintenanceConnection((client) =>
      runStatements(client, [`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ${INDEX} ON ${TABLE} (n)`]),
    )
    expect(await indexState()).toEqual({ valid: true, unique: false })
  })
})
