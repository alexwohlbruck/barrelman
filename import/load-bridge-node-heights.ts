/**
 * Fill bridge_node_heights from config/bridge-node-heights/ (see the README
 * there): the table holds exactly the file's rows afterwards. Decks take the
 * heights the next time their area is built.
 *
 *   bun run import/load-bridge-node-heights.ts
 */
import { readFileSync } from 'node:fs'
import postgres from 'postgres'
import { dbUrl, onnotice } from '../src/db'

export type NodeHeight = { node: string; lng: number; lat: number; ele: number; source: string }

export const readNodeHeights = (): NodeHeight[] =>
  readFileSync(new URL('../config/bridge-node-heights/us.csv', import.meta.url), 'utf8').trim().split('\n').slice(1).map(line => {
    const [node, , lng, lat, ele, source] = line.split(',')
    return { node, lng: Number(lng), lat: Number(lat), ele: Number(ele), source }
  })

export async function loadNodeHeights(sql: postgres.Sql, rows: NodeHeight[]): Promise<void> {
  await sql.begin(async tx => {
    await tx`DELETE FROM bridge_node_heights`
    await tx`INSERT INTO bridge_node_heights (node, ele, source, geom)
      SELECT node, ele, source, ST_SetSRID(ST_MakePoint(lng, lat), 4326)
      FROM unnest(${rows.map(r => r.node)}::bigint[], ${rows.map(r => r.ele)}::float8[], ${rows.map(r => r.source)}::text[],
        ${rows.map(r => r.lng)}::float8[], ${rows.map(r => r.lat)}::float8[]) AS t(node, ele, source, lng, lat)`
  })
}

if (import.meta.main) {
  const sql = postgres(dbUrl, { onnotice, max: 1 })
  const rows = readNodeHeights()
  await loadNodeHeights(sql, rows)
  console.log(`Bridge node heights: ${rows.length} loaded.`)
  await sql.end({ timeout: 5 })
}
