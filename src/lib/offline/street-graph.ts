import {
  MAXSPEED_MASK,
  MAXSPEED_SHIFT,
  OFFLINE_PACKAGE_VERSION,
  ROAD_CLASS,
  ROAD_CLASS_SHIFT,
  STREET_EDGE_STRIDE,
  STREET_FLAGS,
  type PackageBounds,
  type StreetsPackage,
} from '../../types/offline-package.types'
import { haversineM } from './bbox'

export interface StreetWay {
  id: string
  tags: Record<string, string>
  /** `[lng, lat]` in way order. */
  coords: [number, number][]
}

const FOOT_HIGHWAYS = new Set([
  'footway', 'path', 'pedestrian', 'steps', 'living_street', 'residential', 'service', 'unclassified',
  'tertiary', 'tertiary_link', 'secondary', 'secondary_link', 'primary', 'primary_link', 'track',
  'corridor', 'cycleway', 'road', 'bridleway',
])
const BIKE_HIGHWAYS = new Set([
  'cycleway', 'path', 'residential', 'service', 'unclassified', 'tertiary', 'tertiary_link',
  'secondary', 'secondary_link', 'primary', 'primary_link', 'living_street', 'track', 'road',
])
const CAR_FREE_HIGHWAYS = new Set(['footway', 'path', 'pedestrian', 'cycleway', 'steps', 'track', 'corridor', 'bridleway'])
const BUSY_HIGHWAYS = new Set(['primary', 'primary_link', 'secondary', 'secondary_link', 'trunk', 'trunk_link'])
const ALLOW = new Set(['yes', 'designated', 'permissive', 'official'])
const DENY = new Set(['no', 'private', 'use_sidepath', 'discouraged'])
const BIKE_LANE_VALUES = new Set(['lane', 'track', 'separate', 'shared_lane', 'opposite_lane', 'opposite_track'])

/** Who may use a way and how it rides, as `STREET_FLAGS`. */
export function streetFlags(tags: Record<string, string>): number {
  const highway = tags.highway
  if (!highway || tags.area === 'yes') return 0
  const access = tags.access
  const foot = tags.foot
  const bicycle = tags.bicycle
  const blocked = access !== undefined && DENY.has(access)
  let flags = 0

  const footAllowed = ALLOW.has(foot ?? '')
    || (foot === undefined || !DENY.has(foot))
      && !blocked
      && (FOOT_HIGHWAYS.has(highway)
        || (highway === 'trunk' || highway === 'trunk_link')
          && (tags.sidewalk ?? 'no') !== 'no' && tags.sidewalk !== 'none')
  if (footAllowed && highway !== 'motorway' && highway !== 'motorway_link') flags |= STREET_FLAGS.FOOT

  const bikeAllowed = highway !== 'steps' && highway !== 'motorway' && highway !== 'motorway_link' && (
    ALLOW.has(bicycle ?? '')
    || (bicycle === undefined || !DENY.has(bicycle)) && !blocked && BIKE_HIGHWAYS.has(highway)
  )
  if (bikeAllowed) {
    flags |= STREET_FLAGS.BIKE
    const oneway = tags['oneway:bicycle'] ?? tags.oneway
    const contraflow = tags['oneway:bicycle'] === 'no'
      || Object.entries(tags).some(([k, v]) => k.startsWith('cycleway') && v.startsWith('opposite'))
    if (!contraflow) {
      if (oneway === 'yes' || oneway === 'true' || oneway === '1') flags |= STREET_FLAGS.BIKE_FORWARD_ONLY
      else if (oneway === '-1' || oneway === 'reverse') flags |= STREET_FLAGS.BIKE_BACKWARD_ONLY
      else if (oneway === undefined && (tags.junction === 'roundabout' || tags.junction === 'circular')) {
        flags |= STREET_FLAGS.BIKE_FORWARD_ONLY
      }
    }
  }

  if (highway === 'steps') flags |= STREET_FLAGS.STEPS
  if (highway === 'cycleway'
    || Object.entries(tags).some(([k, v]) => k.startsWith('cycleway') && BIKE_LANE_VALUES.has(v))) {
    flags |= STREET_FLAGS.BIKE_LANE
  }
  if (CAR_FREE_HIGHWAYS.has(highway)) flags |= STREET_FLAGS.CAR_FREE
  if (BUSY_HIGHWAYS.has(highway)) flags |= STREET_FLAGS.BUSY
  return flags & (STREET_FLAGS.FOOT | STREET_FLAGS.BIKE) ? flags : 0
}

const ROAD_CLASS_BY_HIGHWAY: Record<string, number> = {
  motorway: ROAD_CLASS.MOTORWAY,
  trunk: ROAD_CLASS.TRUNK,
  primary: ROAD_CLASS.PRIMARY,
  secondary: ROAD_CLASS.SECONDARY,
  tertiary: ROAD_CLASS.TERTIARY,
  unclassified: ROAD_CLASS.UNCLASSIFIED,
  residential: ROAD_CLASS.RESIDENTIAL,
  living_street: ROAD_CLASS.LIVING_STREET,
  service: ROAD_CLASS.SERVICE,
  motorway_link: ROAD_CLASS.LINK,
  trunk_link: ROAD_CLASS.LINK,
  primary_link: ROAD_CLASS.LINK,
  secondary_link: ROAD_CLASS.LINK,
  tertiary_link: ROAD_CLASS.LINK,
  road: ROAD_CLASS.OTHER,
}
export const CAR_HIGHWAYS: readonly string[] = Object.keys(ROAD_CLASS_BY_HIGHWAY)
export const MAJOR_HIGHWAYS: readonly string[] = [
  'motorway', 'trunk', 'primary', 'secondary', 'tertiary',
  'motorway_link', 'trunk_link', 'primary_link', 'secondary_link', 'tertiary_link',
]
const CAR_DENY = new Set(['no', 'private'])
const NOT_THROUGH_SERVICE = new Set(['driveway', 'parking_aisle', 'drive-through'])
const KMH_PER_UNIT: Record<string, number> = { 'km/h': 1, kmh: 1, kph: 1, mph: 1.609344, knots: 1.852 }

/** `maxspeed` in whole km/h, or 0 when missing, symbolic (`none`, `signals`, `US:urban`) or unparseable. */
export function parseMaxspeed(raw: string | undefined): number {
  const match = raw?.trim().match(/^(\d+(?:\.\d+)?)\s*(km\/h|kmh|kph|mph|knots)?$/)
  if (!match) return 0
  return Math.min(MAXSPEED_MASK, Math.round(Number(match[1]) * KMH_PER_UNIT[match[2] ?? 'km/h']))
}

/** Whether and how cars may drive a way: `CAR`, its one-way bits, road class and `maxspeed`. */
export function carFlags(tags: Record<string, string>): number {
  const highway = tags.highway
  const roadClass = highway === undefined ? undefined : ROAD_CLASS_BY_HIGHWAY[highway]
  if (roadClass === undefined || tags.area === 'yes') return 0
  if (tags.service !== undefined && NOT_THROUGH_SERVICE.has(tags.service)) return 0
  const access = tags.motorcar ?? tags.motor_vehicle ?? tags.vehicle ?? tags.access
  if (access !== undefined && CAR_DENY.has(access)) return 0

  const oneway = tags['oneway:motorcar'] ?? tags['oneway:motor_vehicle'] ?? tags.oneway
  if (oneway === 'reversible' || oneway === 'alternating') return 0
  let flags = STREET_FLAGS.CAR
  if (oneway === 'yes' || oneway === 'true' || oneway === '1') flags |= STREET_FLAGS.CAR_FORWARD_ONLY
  else if (oneway === '-1' || oneway === 'reverse') flags |= STREET_FLAGS.CAR_BACKWARD_ONLY
  else if (oneway === undefined && (tags.junction === 'roundabout' || tags.junction === 'circular'
    || highway === 'motorway' || highway === 'motorway_link')) {
    flags |= STREET_FLAGS.CAR_FORWARD_ONLY
  }
  return flags | (roadClass << ROAD_CLASS_SHIFT) | (parseMaxspeed(tags.maxspeed) << MAXSPEED_SHIFT)
}

/** A turn restriction between two OSM ways (`way/123`), at the node they share. */
export interface WayRestriction {
  fromWay: string
  toWay: string
  kind: 0 | 1
}

const E7 = 1e7
const keyOf = ([lng, lat]: [number, number]) => `${Math.round(lng * E7)},${Math.round(lat * E7)}`
const toE6 = (v: number) => Math.round(v * 1e6)

/**
 * A walk and bike graph from OSM ways, or a driving one with `profile:
 * 'driving'`. Ways meet where they share a vertex, as OSM ways do at junctions;
 * a bridge over a street shares none, so it stays unconnected.
 */
export function buildStreetGraph(
  ways: StreetWay[],
  options: {
    bounds: PackageBounds
    generatedAt?: string
    profile?: 'driving'
    restrictions?: WayRestriction[]
    /** Told of each edge: its index, its way and its line. */
    onEdge?: (edge: number, way: StreetWay, coords: [number, number][]) => void
  },
): StreetsPackage {
  const driving = options.profile === 'driving'
  const flagsOf = driving ? carFlags : streetFlags
  const usable = ways
    .map(way => ({ way, flags: flagsOf(way.tags) }))
    .filter(({ way, flags }) => flags && way.coords.length >= 2)

  const uses = new Map<string, number>()
  for (const { way } of usable) {
    way.coords.forEach((c, i) => {
      const key = keyOf(c)
      const endpoint = i === 0 || i === way.coords.length - 1
      uses.set(key, (uses.get(key) ?? 0) + (endpoint ? 2 : 1))
    })
  }

  const nodeIndex = new Map<string, number>()
  const nodeCoords: [number, number][] = []
  const nodeFor = (c: [number, number]) => {
    const key = keyOf(c)
    let index = nodeIndex.get(key)
    if (index === undefined) {
      index = nodeCoords.length
      nodeCoords.push(c)
      nodeIndex.set(key, index)
    }
    return index
  }

  const names: string[] = []
  const nameIndex = new Map<string, number>()
  const edges: number[] = []
  const shapes: number[] = []
  const edgesOfWay = new Map<string, number[]>()

  for (const { way, flags } of usable) {
    const name = way.tags.name
    let nameRef = -1
    if (name) {
      nameRef = nameIndex.get(name) ?? names.length
      if (nameRef === names.length) { names.push(name); nameIndex.set(name, nameRef) }
    }
    let start = 0
    for (let i = 1; i < way.coords.length; i++) {
      if (i < way.coords.length - 1 && (uses.get(keyOf(way.coords[i])) ?? 0) < 2) continue
      const segment = way.coords.slice(start, i + 1)
      let length = 0
      for (let j = 1; j < segment.length; j++) {
        length += haversineM(segment[j - 1][0], segment[j - 1][1], segment[j][0], segment[j][1])
      }
      const from = nodeFor(segment[0])
      const to = nodeFor(segment[segment.length - 1])
      if (from !== to || segment.length > 2) {
        const inner = segment.slice(1, -1)
        if (driving) {
          const list = edgesOfWay.get(way.id)
          const edge = edges.length / STREET_EDGE_STRIDE
          if (list) list.push(edge)
          else edgesOfWay.set(way.id, [edge])
        }
        options.onEdge?.(edges.length / STREET_EDGE_STRIDE, way, segment)
        edges.push(from, to, Math.max(1, Math.round(length * 10)), flags, nameRef, inner.length)
        let prev = [toE6(segment[0][0]), toE6(segment[0][1])]
        for (const c of inner) {
          const cur = [toE6(c[0]), toE6(c[1])]
          shapes.push(cur[0] - prev[0], cur[1] - prev[1])
          prev = cur
        }
      }
      start = i
    }
  }

  const nodes: number[] = []
  let prevLng = 0
  let prevLat = 0
  for (const [lng, lat] of nodeCoords) {
    const x = toE6(lng)
    const y = toE6(lat)
    nodes.push(x - prevLng, y - prevLat)
    prevLng = x
    prevLat = y
  }

  return {
    version: OFFLINE_PACKAGE_VERSION,
    bounds: options.bounds,
    generatedAt: options.generatedAt ?? new Date().toISOString(),
    nodes,
    edges,
    shapes,
    names,
    ...(driving && {
      profile: 'driving' as const,
      restrictions: restrictionRecords(options.restrictions ?? [], edges, edgesOfWay),
    }),
  }
}

/** Each restriction as `[fromEdge, toEdge, kind]` for every pair of its ways' edges that share a node. */
function restrictionRecords(
  restrictions: WayRestriction[],
  edges: number[],
  edgesOfWay: Map<string, number[]>,
): number[] {
  const ends = (edge: number) => [edges[edge * STREET_EDGE_STRIDE], edges[edge * STREET_EDGE_STRIDE + 1]]
  const records: number[] = []
  const seen = new Set<string>()
  for (const { fromWay, toWay, kind } of restrictions) {
    if (fromWay === toWay) continue
    for (const from of edgesOfWay.get(fromWay) ?? []) {
      const [a, b] = ends(from)
      for (const to of edgesOfWay.get(toWay) ?? []) {
        const [c, d] = ends(to)
        const key = `${from},${to},${kind}`
        if ((a === c || a === d || b === c || b === d) && !seen.has(key)) {
          seen.add(key)
          records.push(from, to, kind)
        }
      }
    }
  }
  return records
}
