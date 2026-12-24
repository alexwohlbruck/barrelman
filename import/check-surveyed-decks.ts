/**
 * Compare bridge_decks with the surveyed roadways of the landmark models:
 * every deck on one must stand within 0.5 m of the survey's height and 1 m of
 * its line, or the road is drawn off the model's deck. Only reads.
 *
 *   bun run import/check-surveyed-decks.ts                 every surveyed bridge
 *   bun run import/check-surveyed-decks.ts brooklyn-bridge those landmarks
 *
 * Run it after Build Bridge Decks or Update Bridge Decks. Exits with 1 when
 * a deck is off its survey. Bridges with no deck built on them are only
 * listed: their area has not been built, or OSM has renumbered their ways.
 */
import postgres from 'postgres'
import { dbUrl, onnotice } from '../src/db'
import { offSurvey, type Off, type Surveyed } from '../src/lib/bridge-decks/surveyed'
import { mercator, type Kind } from '../src/lib/bridge-decks/profile'

type Sql = postgres.Sql

export async function checkSurveyed(sql: Sql, only: string[] = []) {
  const profiles: Array<{ landmark: string; kind: Kind; layer: number; ways: string[]; heights: number[]; coords: [number, number][] }> = await sql`
    SELECT landmark_id AS landmark, kind, layer, ways::text[] AS ways, heights, ST_AsGeoJSON(geom, 9)::json->'coordinates' AS coords
    FROM landmark_roadways WHERE ${only.length ? sql`landmark_id = ANY(${only})` : sql`true`} ORDER BY landmark_id, position`
  const result = { read: 0, bridges: 0, missing: [] as string[], off: [] as Array<Off & { landmark: string }> }
  for (const landmark of new Set(profiles.map(p => p.landmark))) {
    const mine = profiles.filter(p => p.landmark === landmark)
    const surveyed: Surveyed[] = mine.map(p => ({ kind: p.kind, layer: p.layer, ways: p.ways.map(Number), line: p.coords.map(([lng, lat], i) => [lng, lat, p.heights[i]]) }))
    const decks: Array<{ ways: string[]; kind: Kind; heights: number[]; grounded: [boolean, boolean]; length: number; coords: [number, number][] }> = await sql`
      SELECT ways::text[] AS ways, kind, heights, grounded, length, ST_AsGeoJSON(geom, 9)::json->'coordinates' AS coords FROM bridge_decks d
      WHERE EXISTS (SELECT 1 FROM landmark_roadways r WHERE r.landmark_id = ${landmark} AND d.geom && ST_Expand(r.geom, 0.0002) AND d.ways && r.ways)`
    const { read, off } = offSurvey(decks.map(d => ({ ...d, ways: d.ways.map(Number), points: d.coords.map(([lng, lat]) => mercator(lng, lat)) })), surveyed)
    result.bridges++
    result.read += read
    if (!read) result.missing.push(landmark)
    for (const o of off) result.off.push({ landmark, ...o })
  }
  return result
}

if (import.meta.main) {
  const sql = postgres(dbUrl, { max: 1, onnotice })
  const { read, bridges, missing, off } = await checkSurveyed(sql, process.argv.slice(2)).finally(() => sql.end())
  for (const id of new Set(off.map(o => o.landmark))) {
    const mine = off.filter(o => o.landmark === id)
    const worst = mine.reduce((a, b) => (Math.abs(b.height) + b.side > Math.abs(a.height) + a.side ? b : a))
    console.log(`${id}: ${mine.length} places off, worst ${worst.height.toFixed(2)} m in height and ${worst.side.toFixed(2)} m sideways at ${worst.lat.toFixed(6)}, ${worst.lng.toFixed(6)} (way ${worst.ways[0]})`)
  }
  if (missing.length) console.log(`No deck on: ${missing.join(', ')}`)
  console.log(`${read} places on ${bridges} surveyed bridges compared, ${off.length} off.`)
  if (off.length) process.exit(1)
}
