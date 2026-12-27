/**
 * Builds config/bridge-clearances/us.csv: the room for ships charted under US
 * road bridges, from the National Bridge Inventory (see the README there). A
 * maintainer tool, run when a new year's inventory is published; the decks near
 * a changed record keep their height until they are next rebuilt.
 *
 *   bun run scripts/build-bridge-clearances.ts
 */
import { LIFT, trusted } from '../src/lib/bridge-decks/charted'

const SOURCE = 'https://services.arcgis.com/xOi1kZaI0eWDREZv/arcgis/rest/services/NTAD_National_Bridge_Inventory/FeatureServer/0/query'
const PAGE = 1000
const FIELDS = ['STATE_CODE_001', 'STRUCTURE_NUMBER_008', 'FACILITY_CARRIED_007', 'STRUCTURE_TYPE_043B', 'NAV_VERT_CLR_MT_039', 'MIN_NAV_CLR_MT_116', 'STRUCTURE_LEN_MT_049']

type Feature = { attributes: Record<string, string | number | null>; geometry?: { x: number; y: number } }

const out: string[] = []
let [read, left] = [0, 0]
for (let offset = 0; ; offset += PAGE) {
  const query = new URLSearchParams({ f: 'json', where: "NAVIGATION_038='1'", outFields: FIELDS.join(','), outSR: '4326', orderByFields: 'STATE_CODE_001,STRUCTURE_NUMBER_008,OBJECTID', resultOffset: String(offset), resultRecordCount: String(PAGE) })
  const response = await fetch(SOURCE, { method: 'POST', body: query })
  const { features, error } = (await response.json()) as { features?: Feature[]; error?: unknown }
  if (!features) throw new Error(`the inventory did not answer: ${response.status} ${JSON.stringify(error)}`)
  for (const { attributes: a, geometry } of features) {
    read++
    // A lift bridge's clearance is the raised one; closed, as its deck stands, is a field of its own.
    const clearance = Number(a.STRUCTURE_TYPE_043B === LIFT ? a.MIN_NAV_CLR_MT_116 : a.NAV_VERT_CLR_MT_039)
    if (!geometry || !trusted(clearance)) { left++; continue }
    const text = (v: unknown) => String(v ?? '').replace(/[",\s]+/g, ' ').trim()
    out.push([geometry.x.toFixed(5), geometry.y.toFixed(5), clearance, Math.round(Number(a.STRUCTURE_LEN_MT_049)), text(a.STATE_CODE_001) + '/' + text(a.STRUCTURE_NUMBER_008), text(a.FACILITY_CARRIED_007)].join(','))
  }
  if (features.length < PAGE) break
}
await Bun.write(new URL('../config/bridge-clearances/us.csv', import.meta.url), ['lng,lat,clearance,length,structure,carries', ...new Set(out)].join('\n') + '\n')
console.log(`${read} bridges over navigable water, ${left} without a clearance to trust, ${new Set(out).size} written`)
