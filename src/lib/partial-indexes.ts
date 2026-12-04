import { maintenanceConnection } from '../db'

type Sql = ReturnType<typeof maintenanceConnection>

/**
 * Whether `name` is already a usable index. A concurrent build that failed
 * leaves an INVALID one behind, which IF NOT EXISTS would then skip forever,
 * so that is dropped here for the caller to build again.
 */
export async function hasValidIndex(client: Sql, name: string): Promise<boolean> {
  const [existing] = await client<{ valid: boolean }[]>`
    SELECT i.indisvalid AS valid FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    WHERE c.relname = ${name} AND pg_table_is_visible(c.oid)
  `
  if (existing && !existing.valid) await client.unsafe(`DROP INDEX CONCURRENTLY IF EXISTS ${name}`)
  return existing?.valid ?? false
}

/**
 * Build partial indexes on geo_places in the background, in order.
 *
 * CONCURRENTLY, because each build still scans the whole table (minutes on a
 * national import) and a plain build would hold off replication writes for
 * that long. That rules out the startup DDL batch — CONCURRENTLY cannot run in
 * a transaction. Throws on failure; the caller decides what that costs.
 */
export async function buildPartialIndexes(indexes: [name: string, definition: string][]): Promise<void> {
  const client = maintenanceConnection()
  try {
    for (const [name, definition] of indexes) {
      if (await hasValidIndex(client, name)) continue
      console.log(`[schema] building ${name}`)
      await client.unsafe(`CREATE INDEX CONCURRENTLY IF NOT EXISTS ${name} ON geo_places ${definition}`)
    }
  } finally {
    await client.end({ timeout: 5 })
  }
}
