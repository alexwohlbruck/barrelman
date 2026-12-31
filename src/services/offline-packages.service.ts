import { sql } from 'drizzle-orm'
import { edgeStructures, structureEdges, type StructureEdge } from './edge-structures.service'
import { db } from '../db'
import {
  OFFLINE_PACKAGE_VERSION,
  type PackageBounds,
  type PackagePlace,
  type PlacesPackage,
  type StreetsPackage,
  type TimetablePackage,
} from '../types/offline-package.types'
import { ownString } from '../lib/csv'
import { bboxCells, inBounds, round6 } from '../lib/offline/bbox'
import { dedupePlaces, packagePlace, packageStop, SKIPPED_CATEGORY_PREFIXES, type PlaceRow, type StopRow } from '../lib/offline/places'
import { buildStreetGraph, CAR_HIGHWAYS, MAJOR_HIGHWAYS, type StreetWay, type WayRestriction } from '../lib/offline/street-graph'
import {
  chunkLine,
  CORRIDOR_CHUNK_M,
  expandedBounds,
  restrictionKind,
  type CorridorParams,
  type LngLat,
} from '../lib/offline/corridor'
import {
  addDays,
  createTimetableBuilder,
  parseGtfsTime,
  type CalendarDate,
  type CalendarRow,
  type FeedCall,
  type FeedRoute,
  type FeedStop,
  type FeedTimetable,
  type FeedTransfer,
  type FeedTrip,
} from '../lib/offline/timetable'
import { eachZipCsvRow, listZipEntries } from '../lib/offline/zip-stream'

/** About 2 km: each cell's query stays far inside the API's statement timeout. */
const CELL_DEGREES = 0.02
/** Larger saved areas may include thousands of bridges. Bound all enrichment together. */
const MAX_REGION_HEIGHT_MS = 1500
const gtfsDir = () => process.env.GTFS_DATA_DIR || '/gtfs-zips'

const rows = async <T>(query: ReturnType<typeof sql>): Promise<T[]> => Array.from((await db.execute(query)) as unknown as T[])
type Rows = typeof rows
const envelope = ([w, s, e, n]: PackageBounds) => sql`ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`

/** Run package builds one at a time, so a burst of downloads can't exhaust memory. */
let queue: Promise<unknown> = Promise.resolve()
function serialized<T>(build: () => Promise<T>): Promise<T> {
  const run = queue.then(build, build)
  queue = run.catch(() => undefined)
  return run
}

const CACHE_SIZE = 4
type Build<T> = (retry: (next: Build<T>) => void) => Promise<T>
const cache = new Map<string, Promise<unknown> | Build<unknown>>()
function cached<T>(key: string, build: Build<T>): Promise<T> {
  const hit = cache.get(key)
  if (hit) cache.delete(key)
  if (hit && typeof hit !== 'function') {
    cache.set(key, hit)
    return hit as Promise<T>
  }
  // A partial build leaves a continuation for the next caller. Concurrent
  // callers still share one promise, and an evicted build cannot replace a newer one.
  const run = (hit as Build<T> | undefined) ?? build
  const result: Promise<T> = serialized(() => run(next => {
    if (cache.get(key) === result) cache.set(key, next)
  }))
  cache.set(key, result)
  result.catch(() => { if (cache.get(key) === result) cache.delete(key) })
  while (cache.size > CACHE_SIZE) cache.delete(cache.keys().next().value!)
  return result
}

const boundsKey = (b: PackageBounds) => b.map(v => v.toFixed(3)).join(',')

// ── Places ────────────────────────────────────────────────────────────

const skippedCategories = sql.join(
  SKIPPED_CATEGORY_PREFIXES.map(prefix => sql`categories[1] LIKE ${`${prefix}%`}`),
  sql` OR `,
)

async function placesInCell(cell: PackageBounds): Promise<PackagePlace[]> {
  const env = envelope(cell)
  const places = await rows<PlaceRow>(sql`
    SELECT id, name, categories[1] AS category, ST_X(centroid) AS lng, ST_Y(centroid) AS lat,
      address, hours, phones[1] AS phone, websites[1] AS website
    FROM geo_places
    WHERE centroid && ${env} AND name IS NOT NULL AND geom_type <> 'line' AND osm_type <> 'X'
      AND cardinality(categories) > 0 AND NOT (${skippedCategories})
  `)
  const streets = await rows<PlaceRow>(sql`
    SELECT DISTINCT ON (name) id, name,
      'highway/' || (tags->>'highway') AS category,
      ST_X(ST_ClosestPoint(geom, ST_Centroid(geom))) AS lng, ST_Y(ST_ClosestPoint(geom, ST_Centroid(geom))) AS lat
    FROM geo_places
    WHERE geom && ${env} AND geom_type = 'line' AND tags ? 'highway' AND name IS NOT NULL
    ORDER BY name, ST_Length(geom) DESC
  `)
  return [...places, ...streets].filter(p => inBounds(cell, p.lng, p.lat)).map(packagePlace)
}

async function stopsInBounds(bounds: PackageBounds): Promise<PackagePlace[]> {
  const stops = await rows<StopRow>(sql`
    SELECT s.feed_id AS "feedId", s.stop_id AS "stopId", s.stop_name AS name, s.stop_lon AS lng, s.stop_lat AS lat,
      (SELECT json_agg(json_build_object(
          'shortName', COALESCE(NULLIF(r.route_short_name, ''), r.route_long_name),
          'color', NULLIF(r.route_color, ''), 'type', r.route_type))
        FROM gtfs_stop_routes sr
        JOIN gtfs_routes r ON r.feed_id = sr.feed_id AND r.route_id = sr.route_id
        WHERE sr.feed_id = s.feed_id AND (sr.stop_id = s.stop_id OR sr.stop_id IN (
          SELECT c.stop_id FROM gtfs_stops c WHERE c.feed_id = s.feed_id AND c.parent_station = s.stop_id))
      ) AS routes
    FROM gtfs_stops s
    WHERE s.geom && ${envelope(bounds)} AND s.stop_name IS NOT NULL
      AND (s.location_type = 1 OR (COALESCE(s.location_type, 0) = 0 AND COALESCE(s.parent_station, '') = ''))
  `)
  return stops.map(packageStop)
}

export function buildPlacesPackage(bounds: PackageBounds): Promise<PlacesPackage> {
  return cached(`places:${boundsKey(bounds)}`, async () => {
    const places: PackagePlace[] = []
    for (const cell of bboxCells(bounds, CELL_DEGREES)) places.push(...(await placesInCell(cell)))
    places.push(...(await stopsInBounds(bounds)))
    return {
      version: OFFLINE_PACKAGE_VERSION,
      bounds,
      generatedAt: new Date().toISOString(),
      places: dedupePlaces(places),
    }
  })
}

// ── Streets ───────────────────────────────────────────────────────────

/** Keep the graph and completed edges. Revisit only interrupted lookups, never
 * infer incompleteness from a mapped structure having no height. */
function enrich(graph: StreetsPackage, edges: StructureEdge[], budget?: number): Build<StreetsPackage> {
  return async retry => {
    const pending = new Set<StructureEdge>()
    const updated = await edgeStructures(edges, undefined, budget, edge => pending.add(edge))
    // A shared deck completes a bridge. A neighbouring tunnel tile can give
    // a provisional profile while the first tile in route order is missing.
    const ready = new Set(updated.filter(s => s.kind === 'bridge' && s.profile).map(s => s.edge))
    const remaining = edges.filter(e => pending.has(e) && !ready.has(e.edge))
    let structures = updated
    if (graph.structures) {
      // Keep each edge intact, including its landings. A failed retry must
      // never replace an earlier profile with less information.
      const quality = (s: typeof updated[number]) => !s.profile ? 0 : s.profile[0]?.[1] == null ? 1 : 2
      const replacements = new Map(updated.filter(s => s.kind !== 'ground').map(s => [s.edge, quality(s)]))
      for (const s of graph.structures) {
        if (s.kind !== 'ground' && quality(s) > (replacements.get(s.edge) ?? 0)) replacements.delete(s.edge)
      }
      structures = [...graph.structures.filter(s => !replacements.has(s.edge)), ...updated.filter(s => replacements.has(s.edge))]
        .sort((a, b) => a.edge - b.edge)
    }
    const result = { ...graph, structures }
    if (remaining.length) retry(enrich(result, remaining, budget))
    return result
  }
}

export function buildStreetsPackage(bounds: PackageBounds): Promise<StreetsPackage> {
  return cached(`streets:${boundsKey(bounds)}`, async retry => {
    const ways = new Map<string, StreetWay>()
    for (const cell of bboxCells(bounds, CELL_DEGREES)) {
      const found = await rows<{ id: string; tags: Record<string, string>; coords: [number, number][] }>(sql`
        SELECT id, tags, (ST_AsGeoJSON(geom, 7)::json)->'coordinates' AS coords
        FROM geo_places
        WHERE geom && ${envelope(cell)} AND geom_type = 'line' AND tags ? 'highway'
          AND GeometryType(geom) = 'LINESTRING'
      `)
      for (const way of found) if (!ways.has(way.id)) ways.set(way.id, way)
    }
    const { found, onEdge } = structureEdges()
    const graph = buildStreetGraph([...ways.values()], { bounds, onEdge })
    return enrich(graph, found, Math.min(MAX_REGION_HEIGHT_MS, Math.max(380, found.length * 0.3)))(retry)
  })
}

// ── Driving corridor ──────────────────────────────────────────────────

type WayRow = { id: string; tags: Record<string, string>; coords: [number, number][] }

const highwayList = (values: readonly string[]) => sql.join(values.map(v => sql`${v}`), sql`, `)
const carHighways = highwayList(CAR_HIGHWAYS)
const majorHighways = highwayList(MAJOR_HIGHWAYS)
const geography = (geometry: object) => sql`ST_SetSRID(ST_GeomFromGeoJSON(${JSON.stringify(geometry)}), 4326)::geography`

function drivableWaysNear(run: Rows, bounds: PackageBounds, near: ReturnType<typeof sql>, radius: ReturnType<typeof sql>) {
  return run<WayRow>(sql`
    SELECT id, tags, (ST_AsGeoJSON(geom, 7)::json)->'coordinates' AS coords
    FROM geo_places
    WHERE geom && ${envelope(bounds)} AND geom_type = 'line' AND tags ? 'highway'
      AND GeometryType(geom) = 'LINESTRING' AND tags->>'highway' IN (${carHighways})
      AND ST_DWithin(geom::geography, ${near}, ${radius})
  `)
}

async function turnRestrictions(run: Rows, wayIds: Iterable<string>): Promise<WayRestriction[]> {
  const [{ present }] = await run<{ present: boolean }>(sql`SELECT to_regclass('turn_restrictions') IS NOT NULL AS present`)
  if (!present) return []
  const ids = [...wayIds].filter(id => id.startsWith('way/')).map(id => id.slice(4))
  if (!ids.length) return []
  const list = `{${ids.join(',')}}`
  const found = await run<{ restriction: string; fromWay: string; toWay: string }>(sql`
    SELECT restriction, from_way::text AS "fromWay", to_way::text AS "toWay"
    FROM turn_restrictions
    WHERE from_way = ANY(${list}::bigint[]) AND to_way = ANY(${list}::bigint[])
  `)
  return found.flatMap(r => {
    const kind = restrictionKind(r.restriction)
    return kind === null ? [] : [{ fromWay: `way/${r.fromWay}`, toWay: `way/${r.toWay}`, kind }]
  })
}

const corridorKey = ({ line, radius, majorRadius, destinationRadius }: CorridorParams) =>
  `corridor:${Bun.hash(JSON.stringify(line)).toString(36)}:${radius}:${majorRadius}:${destinationRadius}`

/** Every drivable way near a route and its destination, as a driving street graph with turn restrictions. */
export function buildCorridorPackage(params: CorridorParams, run: Rows = rows): Promise<StreetsPackage> {
  return cached(corridorKey(params), async retry => {
    const { line, radius, majorRadius, destinationRadius } = params
    const reach = sql`CASE WHEN tags->>'highway' IN (${majorHighways}) THEN ${majorRadius}::float8 ELSE ${radius}::float8 END`
    const ways = new Map<string, StreetWay>()
    const add = (found: WayRow[]) => { for (const way of found) if (!ways.has(way.id)) ways.set(way.id, way) }
    for (const chunk of chunkLine(line, CORRIDOR_CHUNK_M)) {
      add(await drivableWaysNear(run, expandedBounds(chunk, majorRadius), geography({ type: 'LineString', coordinates: chunk }), reach))
    }
    const destination: LngLat = line[line.length - 1]
    add(await drivableWaysNear(
      run,
      expandedBounds([destination], destinationRadius),
      geography({ type: 'Point', coordinates: destination }),
      sql`${destinationRadius}::float8`,
    ))
    const restrictions = await turnRestrictions(run, ways.keys())
    const bounds = expandedBounds(line, Math.max(majorRadius, destinationRadius)).map(round6) as PackageBounds
    const { found, onEdge } = structureEdges()
    const graph = buildStreetGraph([...ways.values()], {
      bounds, profile: 'driving', restrictions, onEdge,
    })
    return enrich(graph, found)(retry)
  })
}

// ── Timetable ─────────────────────────────────────────────────────────

const flag = (v: string | undefined) => v?.trim() === '1'
const cell = (cells: string[], i: number) => (i >= 0 ? cells[i]?.trim() ?? '' : '')

/** Today as `YYYYMMDD` in a time zone. */
export function localDate(timezone: string, now = new Date()): string {
  const parts = new Intl.DateTimeFormat('en-CA', { timeZone: timezone, year: 'numeric', month: '2-digit', day: '2-digit' })
    .formatToParts(now)
  const part = (type: string) => parts.find(p => p.type === type)!.value
  return `${part('year')}${part('month')}${part('day')}`
}

async function readFeed(feedId: string, bounds: PackageBounds): Promise<FeedTimetable | null> {
  const path = `${gtfsDir()}/${feedId}.zip`
  if (!(await Bun.file(path).exists())) return null
  const entries = await listZipEntries(path)
  const each = (name: string, onRow: Parameters<typeof eachZipCsvRow>[3]) => eachZipCsvRow(path, entries, name, onRow)

  let timezone = 'UTC'
  const agencies = new Map<string, string>()
  await each('agency.txt', (c, col) => {
    if (timezone === 'UTC' && cell(c, col('agency_timezone'))) timezone = cell(c, col('agency_timezone'))
    agencies.set(cell(c, col('agency_id')), cell(c, col('agency_name')))
  })

  const allStops = new Map<string, FeedStop & { id: string; inside: boolean }>()
  await each('stops.txt', (c, col) => {
    const lat = Number(cell(c, col('stop_lat')))
    const lng = Number(cell(c, col('stop_lon')))
    const id = ownString(cell(c, col('stop_id')))
    allStops.set(id, {
      id,
      name: ownString(cell(c, col('stop_name'))),
      lat,
      lng,
      parent: ownString(cell(c, col('parent_station'))) || undefined,
      inside: Number.isFinite(lat) && Number.isFinite(lng) && inBounds(bounds, lng, lat),
    })
  })
  const stops = new Map<string, FeedStop>()
  for (const [id, stop] of allStops) {
    if (!stop.inside) continue
    stops.set(id, { name: stop.name, lat: stop.lat, lng: stop.lng, parent: stop.parent })
    const parent = stop.parent && allStops.get(stop.parent)
    if (parent && parent.inside) stops.set(stop.parent!, { name: parent.name, lat: parent.lat, lng: parent.lng })
  }

  // Each trip keeps its calls inside the region plus the nearest one on either
  // side, so a line with a single stop in the region still shows on that stop's
  // board, and a ride can start or end just past the edge.
  const calls = new Map<string, FeedCall[]>()
  const lastStop = new Map<string, { seq: number; stopId: string }>()
  const before = new Map<string, FeedCall>()
  const after = new Set<string>()
  await each('stop_times.txt', (c, col) => {
    const rawTrip = cell(c, col('trip_id'))
    const stop = allStops.get(cell(c, col('stop_id')))
    if (!stop) return
    const stopId = stop.id
    const seq = Number(cell(c, col('stop_sequence')))
    const last = lastStop.get(rawTrip)
    if (!last) lastStop.set(ownString(rawTrip), { seq, stopId })
    else if (seq > last.seq) { last.seq = seq; last.stopId = stopId }
    const call = () => ({
      seq,
      stopId,
      arrival: parseGtfsTime(cell(c, col('arrival_time'))),
      departure: parseGtfsTime(cell(c, col('departure_time'))),
    })
    let list = calls.get(rawTrip)
    if (!stops.has(stopId)) {
      if (!list) {
        const previous = before.get(rawTrip)
        if (!previous || seq > previous.seq) before.set(previous ? rawTrip : ownString(rawTrip), call())
      } else if (!after.has(rawTrip) && seq > list[list.length - 1].seq) {
        list.push(call())
        after.add(ownString(rawTrip))
      }
      return
    }
    if (!list) {
      calls.set(ownString(rawTrip), (list = []))
      const previous = before.get(rawTrip)
      if (previous && previous.seq < seq) list.push(previous)
    }
    list.push(call())
  })
  before.clear()
  after.clear()
  for (const [tripId, list] of calls) {
    if (!list.some(call => stops.has(call.stopId)) || list.length < 2) calls.delete(tripId)
  }
  // Neighbours just outside the region become stops of the package too.
  for (const list of calls.values()) {
    for (const { stopId } of list) {
      if (stops.has(stopId)) continue
      const stop = allStops.get(stopId)!
      stops.set(stopId, { name: stop.name, lat: stop.lat, lng: stop.lng })
    }
  }

  const trips = new Map<string, FeedTrip>()
  await each('trips.txt', (c, col) => {
    const tripId = cell(c, col('trip_id'))
    if (!calls.has(tripId)) return
    const direction = cell(c, col('direction_id'))
    const last = lastStop.get(tripId)
    trips.set(tripId, {
      routeId: cell(c, col('route_id')),
      serviceId: cell(c, col('service_id')),
      headsign: cell(c, col('trip_headsign')) || (last && allStops.get(last.stopId)?.name) || '',
      ...(direction !== '' && { directionId: Number(direction) }),
    })
  })
  lastStop.clear()

  const usedRoutes = new Set([...trips.values()].map(t => t.routeId))
  const routes = new Map<string, FeedRoute>()
  await each('routes.txt', (c, col) => {
    const routeId = cell(c, col('route_id'))
    if (!usedRoutes.has(routeId)) return
    const agency = agencies.get(cell(c, col('agency_id'))) ?? (agencies.size === 1 ? [...agencies.values()][0] : '')
    const color = cell(c, col('route_color'))
    const textColor = cell(c, col('route_text_color'))
    routes.set(routeId, {
      shortName: cell(c, col('route_short_name')),
      longName: cell(c, col('route_long_name')),
      type: Number(cell(c, col('route_type'))) || 0,
      ...(color && { color }),
      ...(textColor && { textColor }),
      ...(agency && { agency }),
    })
  })

  const usedServices = new Set([...trips.values()].map(t => t.serviceId))
  const calendar: CalendarRow[] = []
  await each('calendar.txt', (c, col) => {
    const serviceId = cell(c, col('service_id'))
    if (!usedServices.has(serviceId)) return
    calendar.push({
      serviceId,
      weekdays: ['monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday'].map(d => flag(cell(c, col(d)))),
      start: cell(c, col('start_date')),
      end: cell(c, col('end_date')),
    })
  })
  const calendarDates: CalendarDate[] = []
  await each('calendar_dates.txt', (c, col) => {
    const serviceId = cell(c, col('service_id'))
    if (!usedServices.has(serviceId)) return
    calendarDates.push({ serviceId, date: cell(c, col('date')), type: Number(cell(c, col('exception_type'))) })
  })

  const transfers: FeedTransfer[] = []
  await each('transfers.txt', (c, col) => {
    const from = cell(c, col('from_stop_id'))
    const to = cell(c, col('to_stop_id'))
    const type = Number(cell(c, col('transfer_type')) || 0)
    if (type === 3 || type > 3 || !stops.has(from) || !stops.has(to)) return
    const time = cell(c, col('min_transfer_time'))
    transfers.push({ from, to, ...(time !== '' && { seconds: Number(time) }) })
  })

  return { feedId, timezone, stops, calls, trips, routes, calendar, calendarDates, transfers }
}

export const MAX_TIMETABLE_DAYS = 21

/**
 * Starts the day before today, so trips of last night's service day that run
 * past midnight are in the package.
 */
export async function buildTimetablePackage(bounds: PackageBounds, days: number): Promise<TimetablePackage> {
  const feedIds = (await rows<{ feedId: string }>(sql`
    SELECT DISTINCT feed_id AS "feedId" FROM gtfs_stops WHERE geom && ${envelope(bounds)} ORDER BY 1
  `)).map(r => r.feedId)
  const dateKey = new Date().toISOString().slice(0, 10)
  return cached(`timetable:${boundsKey(bounds)}:${days}:${dateKey}`, async () => {
    let builder: ReturnType<typeof createTimetableBuilder> | null = null
    for (const feedId of feedIds) {
      const feed = await readFeed(feedId, bounds)
      if (!feed?.calls.size) continue
      builder ??= createTimetableBuilder({ bounds, startDate: addDays(localDate(feed.timezone), -1), days: days + 1 })
      builder.addFeed(feed)
    }
    return (builder ?? createTimetableBuilder({ bounds, startDate: addDays(localDate('UTC'), -1), days: days + 1 })).finish()
  })
}
