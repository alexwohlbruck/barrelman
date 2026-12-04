#!/usr/bin/env bun
/**
 * GBFS System Catalog Importer
 *
 * Fetches the MobilityData GBFS systems catalog (1,050+ systems globally),
 * resolves each system's auto-discovery URL to discover feed endpoints,
 * and imports station locations into the barrelman DB.
 *
 * Usage:
 *   bun run import/import-gbfs-systems.ts [--country US] [--bbox "-74.3,40.5,-73.7,40.9"] [--all-countries]
 *
 * When --bbox is omitted it defaults to the REGIONS areas (config/
 * regions.json via the REGIONS env var); a global selection imports worldwide.
 * Systems in countries the boxes do not reach are not fetched, going by the
 * boundary catalog; --all-countries fetches every system regardless.
 */

import { parse } from 'csv-parse/sync'
import { db } from '../src/db'
import { sql } from 'drizzle-orm'
import { ensureGbfsSchema } from '../src/db'
import { resolveRegions, type Bbox } from '../src/config/regions'
import { gbfsNumber } from '../src/lib/gbfs'
import { mapPool } from '../src/lib/pool'
import { countriesTouching } from '../src/services/boundary-catalog.service'
import { stationRows, systemsInCountries, upsertStations } from './gbfs-catalog'
import { argValue } from '../src/lib/cli-args'
import { parseGbfsLicense, type GbfsLicense } from '../src/lib/feed-license'

// ── CLI args ────────────────────────────────────────────────────────

const args = process.argv.slice(2)
const getArg = (name: string) => argValue(args, name)

const countryFilter = getArg('country')?.toUpperCase()
const bboxArg = getArg('bbox')
const allCountries = args.includes('--all-countries')
// Stations are kept when they fall in any of these boxes; null keeps them all.
let boxes: Bbox[] | null = null
if (bboxArg) {
  boxes = [bboxArg.split(',').map(Number) as Bbox]
} else {
  // Default to the REGIONS areas, one box per area rather than their union, so
  // a region like the US with Alaska and Hawaii does not also take in Canada
  // and Mexico. A global selection means no filter.
  const r = await resolveRegions()
  if (!r.isGlobal) boxes = r.boxes
}

console.log('GBFS Systems Importer')
console.log(`  Country filter: ${countryFilter || 'none (all countries)'}`)
console.log(`  Bounding boxes: ${boxes ? boxes.map((b) => b.join(',')).join('; ') : 'none'}`)

// ── Ensure schema ───────────────────────────────────────────────────

console.log('[1/3] Ensuring GBFS schema')
await ensureGbfsSchema()

// ── Fetch systems catalog ───────────────────────────────────────────

const SYSTEMS_CSV_URL =
  'https://raw.githubusercontent.com/MobilityData/gbfs/master/systems.csv'

console.log('\n[2/3] Fetching MobilityData systems catalog...')
const csvResponse = await fetch(SYSTEMS_CSV_URL)
if (!csvResponse.ok) {
  console.error(`Failed to fetch systems.csv: ${csvResponse.status}`)
  process.exit(1)
}

const csvText = await csvResponse.text()
const records = parse<Record<string, string>>(csvText, {
  columns: true,
  skip_empty_lines: true,
  trim: true,
  relax_column_count: true,
})

console.log(`  Found ${records.length} systems in catalog`)

// ── Filter ──────────────────────────────────────────────────────────

let filtered = records.filter((r: any) => r['Auto-Discovery URL'])

if (countryFilter) {
  filtered = filtered.filter((r: any) =>
    r['Country Code']?.toUpperCase() === countryFilter,
  )
  console.log(`  After country filter (${countryFilter}): ${filtered.length}`)
}

// systems.csv has no coordinates, so the box itself can only be applied to the
// stations each system lists. Its country column rules out most of the catalog
// before anything is fetched.
if (boxes && !countryFilter && !allCountries) {
  const countries = await countriesTouching(boxes).catch(() => null)
  if (countries) {
    filtered = systemsInCountries(filtered, countries)
    console.log(`  In countries the regions reach (${[...countries.touching].sort().join(', ') || 'none'}): ${filtered.length}`)
  } else {
    console.log('  Boundary catalog not fetched, so systems cannot be narrowed by country; fetching them all')
  }
}

console.log(`\n[3/3] Importing ${filtered.length} systems...\n`)

// ── Import each system ──────────────────────────────────────────────

const SYSTEM_CONCURRENCY = 16
/** Operators such as nextbike publish hundreds of systems from one host. */
const PER_HOST_CONCURRENCY = 4

const hostOf = (url: string) => {
  try {
    return new URL(url).host
  } catch {
    return url
  }
}

/** Import one catalog row. Returns the stations stored, or null when the system failed. */
async function importSystem(row: Record<string, string>): Promise<number | null> {
  const systemId = row['System ID']
  const name = row.Name || null
  const discoveryUrl = row['Auto-Discovery URL']
  const countryCode = row['Country Code'] || null

  try {
    // Fetch auto-discovery document
    const gbfsResponse = await fetch(discoveryUrl, {
      signal: AbortSignal.timeout(10_000),
    })
    if (!gbfsResponse.ok) {
      console.log(`  ${systemId}... ✗ discovery ${gbfsResponse.status}`)
      return null
    }

    const gbfsData = await gbfsResponse.json() as any

    // Extract feed URLs from the auto-discovery document
    // GBFS v3: data.feeds[], GBFS v2: data.{lang}.feeds[]
    let feeds: Array<{ name: string; url: string }> = []
    if (gbfsData.data?.feeds) {
      feeds = gbfsData.data.feeds
    } else if (gbfsData.data) {
      // v2 format: pick first language
      const firstLang = Object.keys(gbfsData.data)[0]
      if (firstLang) feeds = gbfsData.data[firstLang]?.feeds ?? []
    }

    const feedUrls: Record<string, string> = {}
    for (const feed of feeds) {
      feedUrls[feed.name] = feed.url
    }

    const hasStations = !!feedUrls.station_information
    const hasFreeFloating = !!feedUrls.vehicle_status || !!feedUrls.free_bike_status

    // Fetch vehicle types if available
    let vehicleTypes: any[] = []
    if (feedUrls.vehicle_types) {
      try {
        const vtRes = await fetch(feedUrls.vehicle_types, {
          signal: AbortSignal.timeout(5_000),
        })
        if (vtRes.ok) {
          const vtData = await vtRes.json() as any
          vehicleTypes = vtData?.data?.vehicle_types ?? []
        }
      } catch { /* non-fatal */ }
    }

    const ttl = gbfsData.ttl ?? gbfsData.data?.ttl ?? 300

    // Licence and attribution, published in system_information from GBFS
    // v2.3 on. systems.csv has no licence column, so this is the only source.
    let license: GbfsLicense | null = null
    if (feedUrls.system_information) {
      try {
        const infoRes = await fetch(feedUrls.system_information, {
          signal: AbortSignal.timeout(5_000),
        })
        if (infoRes.ok) license = parseGbfsLicense(((await infoRes.json()) as any)?.data)
      } catch { /* non-fatal */ }
    }

    // UPSERT system. Values are bound, never spliced into the SQL: everything
    // here comes from third-party feeds and a public catalog. The position is
    // filled in below, from the first station.
    await db.execute(sql`
      INSERT INTO gbfs_systems (system_id, name, operator, url, country_code, lat, lon,
        vehicle_types, has_stations, has_free_floating, feed_urls, ttl,
        license_id, license_url, attribution_organization_name, attribution_url)
      VALUES (
        ${systemId}, ${name || ''}, ${row.Operator || ''}, ${discoveryUrl},
        ${countryCode || ''}, ${null}, ${null},
        ${JSON.stringify(vehicleTypes)}::jsonb,
        ${hasStations}, ${hasFreeFloating},
        ${JSON.stringify(feedUrls)}::jsonb,
        ${gbfsNumber(ttl) ?? 300},
        ${license?.licenseId ?? null}, ${license?.licenseUrl ?? null},
        ${license?.attributionOrganizationName ?? null}, ${license?.attributionUrl ?? null}
      )
      ON CONFLICT (system_id) DO UPDATE SET
        name = EXCLUDED.name,
        operator = EXCLUDED.operator,
        url = EXCLUDED.url,
        country_code = EXCLUDED.country_code,
        lat = EXCLUDED.lat,
        lon = EXCLUDED.lon,
        vehicle_types = EXCLUDED.vehicle_types,
        has_stations = EXCLUDED.has_stations,
        has_free_floating = EXCLUDED.has_free_floating,
        feed_urls = EXCLUDED.feed_urls,
        ttl = EXCLUDED.ttl,
        license_id = EXCLUDED.license_id,
        license_url = EXCLUDED.license_url,
        attribution_organization_name = EXCLUDED.attribution_organization_name,
        attribution_url = EXCLUDED.attribution_url,
        imported_at = NOW()
    `)

    // Import stations if available
    let stationCount = 0
    let stationError: string | null = null
    if (feedUrls.station_information) {
      try {
        const stationRes = await fetch(feedUrls.station_information, {
          signal: AbortSignal.timeout(10_000),
        })
        if (stationRes.ok) {
          const stationData = await stationRes.json() as any
          const upsert = await upsertStations(systemId, stationRows(stationData?.data?.stations ?? [], boxes))
          stationCount = upsert.stored
          stationError = upsert.failed > 1
            ? `${upsert.failed} stations failed; first: ${upsert.firstError}`
            : upsert.firstError

          if (upsert.first) {
            await db.execute(sql`
              UPDATE gbfs_systems SET lat = ${upsert.first.lat}, lon = ${upsert.first.lon}
              WHERE system_id = ${systemId}
            `)
          }
        } else {
          stationError = `station_information ${stationRes.status}`
        }
      } catch (err) {
        // Non-fatal for the system, but never silent: a parse error here once
        // left every GBFS v3 system with zero stations, reported as success.
        stationError = err instanceof Error ? err.message : String(err)
      }
    }

    const vTypes = vehicleTypes.map((v: any) => v.form_factor || 'unknown').join(', ')
    console.log(`  ${systemId}... ` + (stationError
      ? `⚠ ${stationCount} stations (${stationError})${vTypes ? ` [${vTypes}]` : ''}`
      : `✓ ${stationCount} stations${vTypes ? ` [${vTypes}]` : ''}`))
    return stationCount
  } catch (err) {
    console.log(`  ${systemId}... ✗ ${err instanceof Error ? err.message : err}`)
    return null
  }
}

const stationCounts = await mapPool(filtered, importSystem, {
  limit: SYSTEM_CONCURRENCY,
  keyOf: (row) => hostOf(row['Auto-Discovery URL']),
  perKey: PER_HOST_CONCURRENCY,
})

const imported = stationCounts.filter((n) => n !== null)
const stationsImported = imported.reduce((sum, n) => sum + n, 0)
console.log(`\nDone: ${imported.length} systems imported, ${stationsImported} stations, ${stationCounts.length - imported.length} failed`)
