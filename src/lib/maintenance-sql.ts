import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { maintenanceConnection } from '../db'
import { hasValidIndex } from './partial-indexes'

const IMPORT_DIR = join(import.meta.dir, '../../import')

export type MaintenanceSql = ReturnType<typeof maintenanceConnection>

/**
 * Run a job's SQL on a connection of its own, with no statement timeout. The
 * API pool cuts every statement off at BARRELMAN_STATEMENT_TIMEOUT_MS, which
 * is right for a request and ends a whole-table UPDATE or an index build
 * partway through.
 */
export async function withMaintenanceConnection<T>(job: (client: MaintenanceSql) => Promise<T>): Promise<T> {
  const client = maintenanceConnection()
  try {
    return await job(client)
  } finally {
    await client.end({ timeout: 5 })
  }
}

export const readImportSql = (filename: string) => readFileSync(join(IMPORT_DIR, filename), 'utf-8')

/**
 * The statements of a SQL file, without its comments.
 *
 * The split is deliberately naive (semicolon at end of line) because the files
 * that use this are deliberately simple. Anything with a function body or a
 * dollar-quoted string has to be sent whole.
 */
export function splitStatements(content: string): string[] {
  return content
    .split(/;\s*$/m)
    .map((chunk) =>
      chunk
        .split('\n')
        .filter((line) => !line.trim().startsWith('--'))
        .join('\n')
        .trim(),
    )
    .filter(Boolean)
}

/** The index a `CREATE INDEX CONCURRENTLY IF NOT EXISTS` statement builds, if it is one. */
export function concurrentIndexName(statement: string): string | undefined {
  return /^CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY\s+IF\s+NOT\s+EXISTS\s+(\w+)/i.exec(statement)?.[1]
}

/**
 * Run statements one at a time, the way psql sends a file. Sent as one string
 * they would share an implicit transaction, which CREATE INDEX CONCURRENTLY
 * refuses to run inside.
 */
export async function runStatements(
  client: MaintenanceSql,
  statements: string[],
  onStep?: (index: number, statement: string, durationMs: number) => void,
): Promise<void> {
  for (const [i, statement] of statements.entries()) {
    const start = performance.now()
    const index = concurrentIndexName(statement)
    if (!index || !(await hasValidIndex(client, index))) await client.unsafe(statement)
    onStep?.(i, statement, Math.round(performance.now() - start))
  }
}
