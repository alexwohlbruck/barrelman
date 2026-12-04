/**
 * The parts of the GBFS catalog import that can be tested on their own.
 * import-gbfs-systems.ts runs on load, so it cannot be imported for them.
 */

import { sql } from 'drizzle-orm'
import { db } from '../src/db'
import { inBoxes, type Bbox } from '../src/config/regions'
import { gbfsId, gbfsNumber, localizedText } from '../src/lib/gbfs'
import type { RegionCountries } from '../src/services/boundary-catalog.service'

/**
 * The catalog rows worth fetching. systems.csv has no coordinates, only a
 * country, so a system is left out when its country lies outside every region
 * box. One with no country, or a country the boundary catalog cannot place, is
 * kept and filtered by its stations as before.
 */
export function systemsInCountries<T extends Record<string, string>>(rows: T[], countries: RegionCountries): T[] {
  return rows.filter((row) => {
    const code = row['Country Code']?.trim().toUpperCase()
    return !code || !countries.known.has(code) || countries.touching.has(code)
  })
}

export interface StationRow {
  stationId: string
  name: string
  lat: number
  lon: number
  capacity: number | null
}

/**
 * A feed's stations as rows to store: those with an id and a position, inside
 * `boxes` when there are any. A station listed twice keeps its last entry,
 * which is what upserting them one after another left.
 */
export function stationRows(stations: any[], boxes: Bbox[] | null): StationRow[] {
  const rows = new Map<string, StationRow>()
  for (const s of stations) {
    const stationId = gbfsId(s.station_id)
    const lat = gbfsNumber(s.lat ?? s.latitude)
    const lon = gbfsNumber(s.lon ?? s.longitude)
    // Without an id every such station would upsert into one row.
    if (!stationId || lat === null || lon === null) continue
    if (boxes && !inBoxes(lon, lat, boxes)) continue
    rows.set(stationId, { stationId, name: localizedText(s.name), lat, lon, capacity: gbfsNumber(s.capacity) })
  }
  return [...rows.values()]
}

export const STATION_BATCH = 500

export interface StationUpsert {
  stored: number
  /** The first station stored, which stands in for the system's position. */
  first: StationRow | null
  failed: number
  firstError: string | null
}

// Values are bound, never spliced into the SQL: they come from third-party feeds.
async function insertStations(systemId: string, rows: StationRow[]) {
  await db.execute(sql`
    INSERT INTO gbfs_stations (system_id, station_id, name, lat, lon, capacity)
    VALUES ${sql.join(rows.map((r) => sql`(${systemId}, ${r.stationId}, ${r.name}, ${r.lat}, ${r.lon}, ${r.capacity})`), sql`, `)}
    ON CONFLICT (system_id, station_id) DO UPDATE SET
      name = EXCLUDED.name,
      lat = EXCLUDED.lat,
      lon = EXCLUDED.lon,
      capacity = EXCLUDED.capacity,
      updated_at = NOW()
  `)
}

/** Upsert a system's stations a batch at a time. `rows` must not repeat a station id. */
export async function upsertStations(systemId: string, rows: StationRow[]): Promise<StationUpsert> {
  const result: StationUpsert = { stored: 0, first: null, failed: 0, firstError: null }
  for (let i = 0; i < rows.length; i += STATION_BATCH) {
    const batch = rows.slice(i, i + STATION_BATCH)
    try {
      await insertStations(systemId, batch)
      result.stored += batch.length
      result.first ??= batch[0]
    } catch {
      // One malformed station costs that station, not the rest of its batch.
      for (const row of batch) {
        try {
          await insertStations(systemId, [row])
          result.stored++
          result.first ??= row
        } catch (err) {
          if (result.failed++ === 0) result.firstError = err instanceof Error ? err.message : String(err)
        }
      }
    }
  }
  return result
}
