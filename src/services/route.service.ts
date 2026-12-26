/**
 * Enriched Route Service (GraphHopper)
 *
 * Calls GraphHopper /route with elevation and path details, returning a
 * unified enriched response with per-edge attributes (surface, road class,
 * bike network, smoothness, slope, speed, etc.) and elevation statistics.
 *
 * GraphHopper returns all of this in a single /route call — no need for a
 * separate trace_attributes call like Valhalla required.
 */

import { graphHopperUrl } from '../lib/graphhopper'
import { nameSegments } from '../lib/sidewalk-names/stretches'
import { pathStreetStretches, lookupWays, type WayLookup } from './sidewalk-names.service'
import { dbRouteContextSource, getRouteContext, type RouteContextSource } from './route-context.service'
import { dbRouteStructureSource, getRouteStructures, type RouteStructureSource } from './route-structures.service'
import type { PathStructure } from '../lib/route-structures/profile'
import type { CrossingName } from '../lib/route-context/crossing-names'
import type { Overpass } from '../lib/route-context/overpasses'
import type { AreaStretch } from '../lib/route-context/area-stretches'
import { tagEdgeSegments, type EdgeTags } from '../lib/route-context/edge-tags'
import { AREA_PATH_WAY_ID_BASE, areaPathWays, foldAreaManeuvers, roundPath } from '../lib/area-paths/round-path'
import { spacesFor } from './area-spaces.service'
import { pathScore, scoreSegments, wayStretches } from '../lib/bike-suitability/route-cost'
import {
  lookupFacilities, lookupScores, scoresFor, suitableCustomModel, type FacilityLookup, type ScoreLookup,
} from './bike-suitability-route.service'

// ── Types ───────────────────────────────────────────────────────────

/** EdgeTags: on foot or by bike, what the edge's OSM ways and nodes are tagged, for guidance. */
export interface RouteEdgeSegment extends EdgeTags {
  startDistance: number  // meters from leg start
  endDistance: number    // meters from leg start
  surface?: string
  roadClass?: string
  roadEnvironment?: string
  roadAccess?: string
  bikeNetwork?: string
  getOffBike?: boolean
  smoothness?: string
  trackType?: string
  averageSlope?: number
  maxSlope?: number
  averageSpeed?: number   // km/h — actual routing speed (from maxspeed tag or class default)
  speedLimit?: number     // km/h — OSM max_speed tag (often undefined on US urban roads)
  bikePriority?: number   // 0–1 — GraphHopper's bike_priority encoded value (higher = friendlier for cycling)
  crossing?: string       // GH Crossing EV: MISSING | TRAFFIC_SIGNALS | MARKED | UNMARKED | UNCONTROLLED | RAILWAY | RAILWAY_BARRIER
  osmWayId?: number       // the OSM way the edge belongs to, for POST /route/lanes
  plaza?: boolean         // across a pedestrian area, on a path the graph adds rather than an OSM way
  bikeSuitability?: number // 0-100 comfort score of that way, on a bike route asked for it
  bikeFacility?: string   // the way's bike facility (path, track, lane, sharrow, none, ...), on the same routes
  country?: string        // ISO 3166-1 alpha-3
  streetName?: string     // the street an unnamed sidewalk runs beside, from sidewalk_street_names
  streetNameSource?: 'tag' | 'geometry'
  crossingName?: string   // the road a crossing crosses, where the crossing way has no name
}

export interface ElevationStats {
  totalGain: number
  totalLoss: number
  maxElevation: number
  minElevation: number
}

export interface EnrichedLeg {
  distance: number       // meters
  time: number           // milliseconds
  ascend: number         // meters
  descend: number        // meters
  points: Array<{ lat: number; lon: number; elevation?: number }>
  instructions: any[]
  edge_segments: RouteEdgeSegment[]
  elevation_stats: ElevationStats
  bbox: number[]
}

export interface EnrichedRouteResponse {
  paths: Array<{
    distance: number
    time: number
    ascend: number
    descend: number
    points: { type: string; coordinates: number[][] }
    instructions: any[]
    edge_segments: RouteEdgeSegment[]
    elevation_stats: ElevationStats
    bbox: number[]
    details: Record<string, any[]>
    overpasses: Overpass[]
    states: RouteState[]
    parks: RoutePark[]
    /** Bridges, tunnels and covered ways along the path; absent where they were not looked up. */
    structures?: PathStructure[]
  }>
}

/** A stretch inside one state or province (admin_level 4). */
export interface RouteState {
  startDistance: number
  endDistance: number
  name?: string
  code?: string   // ISO 3166-2, e.g. US-NC
}

/** A stretch inside a park, on a walking route. */
export interface RoutePark {
  startDistance: number
  endDistance: number
  name?: string
}

export type FetchFn = (url: string, init: RequestInit) => Promise<Response>

// ── Distance computation ────────────────────────────────────────────

const DEG_TO_RAD = Math.PI / 180
const EARTH_RADIUS = 6371000 // meters

/** Haversine distance between two points in meters */
export function haversine(
  lat1: number, lon1: number,
  lat2: number, lon2: number,
): number {
  const dLat = (lat2 - lat1) * DEG_TO_RAD
  const dLon = (lon2 - lon1) * DEG_TO_RAD
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(lat1 * DEG_TO_RAD) *
      Math.cos(lat2 * DEG_TO_RAD) *
      Math.sin(dLon / 2) ** 2
  return 2 * EARTH_RADIUS * Math.asin(Math.sqrt(a))
}

/** Build cumulative distance array for coordinate array */
export function buildCumulativeDistances(
  coordinates: number[][],
): number[] {
  const distances = [0]
  for (let i = 1; i < coordinates.length; i++) {
    const [lon1, lat1] = coordinates[i - 1]
    const [lon2, lat2] = coordinates[i]
    const d = haversine(lat1, lon1, lat2, lon2)
    distances.push(distances[i - 1] + d)
  }
  return distances
}

// ── Elevation stats ─────────────────────────────────────────────────

export function computeElevationStats(coordinates: number[][]): ElevationStats {
  let totalGain = 0
  let totalLoss = 0
  let maxElevation = -Infinity
  let minElevation = Infinity

  for (let i = 0; i < coordinates.length; i++) {
    const e = coordinates[i][2] // [lon, lat, elevation]
    if (e == null) continue

    if (e > maxElevation) maxElevation = e
    if (e < minElevation) minElevation = e

    if (i > 0 && coordinates[i - 1][2] != null) {
      const diff = e - coordinates[i - 1][2]
      if (diff > 0) totalGain += diff
      else totalLoss += Math.abs(diff)
    }
  }

  if (maxElevation === -Infinity) maxElevation = 0
  if (minElevation === Infinity) minElevation = 0

  return {
    totalGain: Math.round(totalGain * 10) / 10,
    totalLoss: Math.round(totalLoss * 10) / 10,
    maxElevation: Math.round(maxElevation * 10) / 10,
    minElevation: Math.round(minElevation * 10) / 10,
  }
}

// ── Path details → edge segments ────────────────────────────────────

/**
 * GraphHopper returns details as arrays of [fromIndex, toIndex, value].
 * Merge all detail types into unified edge segments keyed by distance ranges.
 */
export function buildEdgeSegments(
  details: Record<string, any[]>,
  cumulativeDistances: number[],
): RouteEdgeSegment[] {
  // Build a map of unique segment boundaries from all detail types
  const breakpoints = new Set<number>()
  for (const key of Object.keys(details)) {
    for (const [from, to] of details[key]) {
      breakpoints.add(from)
      breakpoints.add(to)
    }
  }

  const sorted = Array.from(breakpoints).sort((a, b) => a - b)
  if (sorted.length < 2) return []

  // Detail arrays are monotonically sorted by [from, to], so keep one forward
  // cursor per key instead of restarting from index 0 on every breakpoint.
  const detailEntries = Object.entries(details)
  const cursors = new Int32Array(detailEntries.length)

  // For each segment boundary, find the detail value that covers it
  const segments: RouteEdgeSegment[] = []

  for (let i = 0; i < sorted.length - 1; i++) {
    const fromIdx = sorted[i]
    const toIdx = sorted[i + 1]

    const startDistance = Math.round((cumulativeDistances[fromIdx] ?? 0) * 10) / 10
    const endDistance = Math.round((cumulativeDistances[toIdx] ?? startDistance) * 10) / 10

    if (endDistance - startDistance < 0.1) continue

    const seg: RouteEdgeSegment = { startDistance, endDistance }

    // Advance each detail cursor past entries that ended at or before fromIdx
    for (let d = 0; d < detailEntries.length; d++) {
      const [key, entries] = detailEntries[d]
      let c = cursors[d]
      while (c < entries.length && entries[c][1] <= fromIdx) c++
      cursors[d] = c
      if (c >= entries.length) continue
      const [from, to, value] = entries[c]
      if (from <= fromIdx && to >= toIdx) {
        switch (key) {
          case 'surface': seg.surface = value; break
          case 'road_class': seg.roadClass = value; break
          case 'road_environment': seg.roadEnvironment = value; break
          case 'road_access': seg.roadAccess = value; break
          case 'bike_network': seg.bikeNetwork = value; break
          case 'get_off_bike': seg.getOffBike = value; break
          case 'smoothness': seg.smoothness = value; break
          case 'track_type': seg.trackType = value; break
          case 'average_slope': seg.averageSlope = value; break
          case 'max_slope': seg.maxSlope = value; break
          case 'average_speed': seg.averageSpeed = value; break
          // max_speed can be null when OSM has no maxspeed tag — skip so
          // downstream consumers see `speedLimit: undefined` rather than null.
          case 'max_speed':
            if (typeof value === 'number') seg.speedLimit = value
            break
          case 'bike_priority':
            if (typeof value === 'number') seg.bikePriority = value
            break
          case 'crossing':
            if (typeof value === 'string') seg.crossing = value
            break
          case 'osm_way_id':
            if (typeof value === 'number') seg.osmWayId = value
            break
          case 'country':
            if (typeof value === 'string' && value !== 'MISSING') seg.country = value
            break
        }
      }
    }

    segments.push(seg)
  }

  // Merge consecutive segments with identical attributes
  const merged: RouteEdgeSegment[] = []
  for (const seg of segments) {
    const prev = merged[merged.length - 1]
    if (prev &&
        prev.surface === seg.surface &&
        prev.roadClass === seg.roadClass &&
        prev.roadEnvironment === seg.roadEnvironment &&
        prev.bikeNetwork === seg.bikeNetwork &&
        prev.smoothness === seg.smoothness &&
        prev.averageSlope === seg.averageSlope &&
        prev.averageSpeed === seg.averageSpeed &&
        prev.speedLimit === seg.speedLimit &&
        prev.bikePriority === seg.bikePriority &&
        prev.crossing === seg.crossing &&
        prev.osmWayId === seg.osmWayId &&
        prev.country === seg.country &&
        prev.getOffBike === seg.getOffBike) {
      prev.endDistance = seg.endDistance
    } else {
      merged.push({ ...seg })
    }
  }

  return merged
}

/** Names the crossing segments with the road each crosses. */
export function nameCrossingSegments(segments: RouteEdgeSegment[], names: CrossingName[]): RouteEdgeSegment[] {
  if (!names.length) return segments
  const sortedNames = names.slice().sort((a, b) => a.startDistance - b.startDistance)
  let cursor = 0
  return segments.map(seg => {
    if (!seg.crossing) return seg
    const mid = (seg.startDistance + seg.endDistance) / 2
    while (cursor < sortedNames.length && sortedNames[cursor].endDistance + 0.1 < mid) cursor++
    for (let j = cursor; j < sortedNames.length && sortedNames[j].startDistance - 0.1 <= mid; j++) {
      if (mid <= sortedNames[j].endDistance + 0.1) {
        return { ...seg, crossingName: sortedNames[j].name }
      }
    }
    return seg
  })
}

const SIDEWALK_ROAD_CLASSES = new Set(['footway', 'path', 'steps', 'pedestrian', 'cycleway', 'track'])

/** Whether a car path actually touches a pedestrian/cycle class that could appear in sidewalk_street_names. */
function mayUseSidewalk(profile: string | undefined, details: Record<string, any[]> | undefined): boolean {
  if (profile !== 'car') return true
  const classes = details?.road_class
  if (!Array.isArray(classes) || !classes.length) return false
  return classes.some(entry => Array.isArray(entry) && typeof entry[2] === 'string' && SIDEWALK_ROAD_CLASSES.has(entry[2].toLowerCase()))
}

const stretch = ({ startDistance, endDistance, name }: AreaStretch) => ({ startDistance, endDistance, ...(name && { name }) })

// ── Main service function ───────────────────────────────────────────

/** All path details we request from GraphHopper for enriched responses */
export const DETAIL_KEYS = [
  'surface',
  'road_class',
  'road_environment',
  'road_access',
  'bike_network',
  'get_off_bike',
  'smoothness',
  'track_type',
  'average_slope',
  'max_slope',
  'average_speed',
  'max_speed',
  'bike_priority',
  'crossing',
]

/** Details asked for only where the graph was built with them: an older graph rejects the whole request. */
export const OPTIONAL_DETAIL_KEYS = ['osm_way_id', 'country']

const INFO_TTL_MS = 10 * 60_000
let encodedValues: { at: number; keys: Set<string> } | null = null

/** The encoded values GraphHopper's graph carries, from /info; empty when it can't say. */
export async function graphEncodedValues(fetchFn: FetchFn = (url, init) => fetch(url, init)): Promise<Set<string>> {
  if (encodedValues && Date.now() - encodedValues.at < INFO_TTL_MS) return encodedValues.keys
  try {
    const res = await fetchFn(`${graphHopperUrl()}/info`, { signal: AbortSignal.timeout(3000) })
    const info = res.ok ? ((await res.json()) as { encoded_values?: Record<string, unknown> }) : null
    const keys = new Set(Object.keys(info?.encoded_values ?? {}))
    encodedValues = { at: Date.now(), keys }
    return keys
  } catch {
    return new Set()
  }
}

/** Forget the cached /info, after a graph rebuild or in tests. */
export function resetEncodedValues(): void {
  encodedValues = null
}

export type SpaceLookup = typeof spacesFor

/** A path across pedestrian areas as one step each, its bends rounded; unrounded if the spaces can't be read. */
export async function roundAreaBends(path: any, spaces: SpaceLookup = spacesFor): Promise<any> {
  const ways = areaPathWays(path)
  if (!ways.length) return path
  const folded = foldAreaManeuvers(path)
  try {
    return roundPath(folded, await spaces(ways))
  } catch {
    return folded
  }
}

export async function getEnrichedRoute(
  requestBody: any,
  fetchFn: FetchFn = (url, init) => fetch(url, init),
  lookup: WayLookup = lookupWays,
  context: RouteContextSource = dbRouteContextSource,
  scoreLookup: ScoreLookup = lookupScores,
  facilityLookup: FacilityLookup = lookupFacilities,
  spaces: SpaceLookup = spacesFor,
  structureSource: RouteStructureSource = dbRouteStructureSource,
): Promise<EnrichedRouteResponse> {
  const ghUrl = graphHopperUrl()
  const available = await graphEncodedValues(fetchFn)

  const { bike_suitability: suitability, ...ghBody } = requestBody ?? {}
  const scored = ghBody.profile === 'bike' && suitability && available.has('osm_way_id')
  const weight = Math.min(1, Math.max(0, Number(suitability?.weight) || 0))
  let scores = new Map<number, number>()
  if (scored && weight > 0 && Array.isArray(ghBody.points) && ghBody.points.length >= 2) {
    const steered = await suitableCustomModel(ghBody, weight, fetchFn, scoreLookup)
    scores = steered.scores
    if (steered.model) ghBody.custom_model = steered.model
  }

  // Build the GraphHopper route request with all enrichment details
  const routeRequest = {
    ...ghBody,
    elevation: true,
    points_encoded: false,
    instructions: requestBody.instructions ?? true,
    details: [...new Set([
      ...(ghBody.details || []),
      ...DETAIL_KEYS,
      ...OPTIONAL_DETAIL_KEYS.filter(key => available.has(key)),
    ])],
  }

  if (!routeRequest.points || !Array.isArray(routeRequest.points) || routeRequest.points.length < 2) {
    throw new GraphHopperError(400, 'Request must include at least 2 points')
  }

  const routeResponse = await fetchFn(`${ghUrl}/route`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(routeRequest),
  })

  if (!routeResponse.ok) {
    const errorBody = await routeResponse.text()
    throw new GraphHopperError(routeResponse.status, errorBody)
  }

  const routeData = await routeResponse.json() as any

  // Enrich each path with edge segments and elevation stats
  const enrichedPaths = await Promise.all((routeData.paths || []).map(async (raw: any) => {
    const path = await roundAreaBends(raw, spaces)
    const coordinates: number[][] = path.points?.coordinates || []
    const cumulativeDistances = buildCumulativeDistances(coordinates)
    const elevationStats = computeElevationStats(coordinates)
    const ways = scored ? wayStretches(path.details, cumulativeDistances) : []
    const wayIds = ways.map(w => w.wayId)
    const [stretches, around, , facilities, structures] = await Promise.all([
      mayUseSidewalk(ghBody.profile, path.details)
        ? pathStreetStretches(coordinates, cumulativeDistances, path.details, lookup)
        : Promise.resolve([]),
      getRouteContext({ coordinates, distances: cumulativeDistances, details: path.details, profile: ghBody.profile }, context),
      scored ? scoresFor(wayIds, scores, scoreLookup) : Promise.resolve(scores),
      scored ? facilityLookup(wayIds).catch(() => new Map<number, string>()) : Promise.resolve(new Map<number, string>()),
      getRouteStructures({ coordinates, distances: cumulativeDistances, details: path.details }, structureSource),
    ])
    const edgeSegments = tagEdgeSegments(
      nameCrossingSegments(nameSegments(buildEdgeSegments(path.details || {}, cumulativeDistances), stretches), around.crossingNames),
      around.edgeTags,
      around.edgeMarks,
    ).map(seg => (seg.osmWayId ?? 0) >= AREA_PATH_WAY_ID_BASE ? { ...seg, plaza: true } : seg)

    return {
      ...path,
      ...(scored && { bike_suitability: { score: pathScore(ways, scores), segments: scoreSegments(ways, scores) } }),
      edge_segments: scored
        ? edgeSegments.map(seg => seg.osmWayId == null ? seg : {
          ...seg,
          ...(scores.has(seg.osmWayId) && { bikeSuitability: scores.get(seg.osmWayId) }),
          ...(facilities.has(seg.osmWayId) && { bikeFacility: facilities.get(seg.osmWayId) }),
        })
        : edgeSegments,
      elevation_stats: elevationStats,
      overpasses: around.overpasses,
      states: around.states.map(s => ({ ...stretch(s), ...(s.code && { code: s.code }) })),
      parks: around.parks.map(stretch),
      ...(structures && { structures }),
    }
  }))

  return {
    paths: enrichedPaths,
  }
}

/** Custom error for GraphHopper upstream failures */
export class GraphHopperError extends Error {
  constructor(
    public readonly statusCode: number,
    public readonly body: string,
  ) {
    super(`GraphHopper returned ${statusCode}`)
    this.name = 'GraphHopperError'
  }
}
