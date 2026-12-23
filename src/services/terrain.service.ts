/**
 * Elevation tiles whose ground was fitted to the roads of an interchange, as
 * Build Interchanges draws them (import/build-interchanges.ts). There are a
 * few dozen per place and none elsewhere, so a client asks once which there
 * are and reads every other tile from its usual source.
 */
import type { Sql } from 'postgres'
import { connection } from '../db'

const UNDEFINED_TABLE = '42P01'
const orNone = <T>(none: T) => (error: unknown): T => {
  if ((error as { code?: string }).code === UNDEFINED_TABLE) return none
  throw error
}

/** The fitted tiles, as `z/x/y` with the time each last changed, in seconds. */
export async function fittedTiles(sql: Sql = connection): Promise<Record<string, number>> {
  const rows = await sql<{ key: string; at: number }[]>`
    SELECT z || '/' || x || '/' || y AS key, floor(extract(epoch FROM updated_at))::float8 AS at FROM terrain_tiles ORDER BY z, x, y`.catch(orNone([]))
  return Object.fromEntries(rows.map(({ key, at }) => [key, at]))
}

/** One of them, a lossless WebP, or null where the ground is as its source has it. */
export async function fittedTile(z: number, x: number, y: number, sql: Sql = connection): Promise<Uint8Array | null> {
  const [row] = await sql<{ webp: Uint8Array }[]>`SELECT webp FROM terrain_tiles WHERE (z, x, y) = (${z}, ${x}, ${y})`.catch(orNone([]))
  return row?.webp ?? null
}
