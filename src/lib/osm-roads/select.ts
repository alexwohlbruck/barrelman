/**
 * Which OSM ways are roads for `osm_roads`, and whether one comes near a box.
 *
 * The same rules as the query in osm-roads.service.ts, for ways read from a
 * file rather than the database, and as import/osm2pgsql.lua for what counts
 * as an area.
 */
import { isPaintedArea, isRaisedPlanting, type RawTags } from './tags'

export const MOTOR = [
  'motorway', 'motorway_link', 'trunk', 'trunk_link', 'primary', 'primary_link', 'secondary', 'secondary_link',
  'tertiary', 'tertiary_link', 'unclassified', 'residential', 'living_street', 'service', 'road', 'busway',
]
export const FAST = MOTOR.slice(0, 4)
/** What people walk, ride and lead horses on. */
export const PATHWAYS = ['cycleway', 'footway', 'path', 'pedestrian', 'steps', 'bridleway', 'track']
export const RAILWAYS = ['rail', 'light_rail', 'subway', 'tram', 'narrow_gauge', 'platform']

const motor = new Set(MOTOR)
const fast = new Set(FAST)
const pathway = new Set(PATHWAYS)
const railway = new Set(RAILWAYS)
const AREA_KEYS = [
  'building', 'building:part', 'indoor', 'landuse', 'leisure', 'amenity', 'natural', 'man_made', 'tourism', 'shop',
]

/**
 * The ways osmium takes from an extract before `roadReach` looks at them, for
 * `osmium tags-filter`. Whatever `roadReach` wants has to be in here too, or a
 * road file never holds it.
 */
export const ROAD_FILTERS = [
  `w/highway=${[...MOTOR, ...PATHWAYS].join(',')}`, 'w/footway=sidewalk,crossing,traffic_island',
  `w/railway=${RAILWAYS.join(',')}`, 'w/public_transport=platform', 'w/man_made=pier', 'w/barrier=kerb', 'w/aeroway=runway',
  'w/path=sidewalk,crossing', 'w/cycleway=crossing', 'w/area:highway', 'w/amenity=parking,parking_space',
  'w/road_marking=restriction', 'w/traffic_calming=painted_island',
  // For planting above the ground. By layer, as there is far more planting on the ground.
  `w/layer=${Array.from({ length: 99 }, (_, i) => i + 1).join(',')}`,
]

/** `fast` roads reach further into neighbouring tiles than the rest. */
export type RoadReach = 'near' | 'fast'

export function roadReach(tags: NonNullable<RawTags>, closed: boolean): RoadReach | null {
  const highway = tags.highway
  const isMotor = highway !== undefined && motor.has(highway)
  if (isArea(tags, closed)) {
    const wanted =
      // Part of an area mapped as a relation (rings.ts).
      'ring' in tags ||
      tags.amenity === 'parking' ||
      tags.amenity === 'parking_space' ||
      'area:highway' in tags ||
      isPaintedArea(tags) ||
      isRaisedPlanting(tags) ||
      (isMotor && (tags.area ?? 'no') === 'no') ||
      pathway.has(highway) ||
      isStructure(tags)
    return wanted ? 'near' : null
  }
  if (fast.has(highway)) return 'fast'
  const wanted =
    isMotor ||
    pathway.has(highway) ||
    // A road still being built can have its sidewalk mapped already.
    (highway !== undefined &&
      (['sidewalk', 'crossing', 'traffic_island'].includes(tags.footway) ||
        ['sidewalk', 'crossing'].includes(tags.path) ||
        tags.cycleway === 'crossing')) ||
    isStructure(tags)
  return wanted ? 'near' : null
}

/**
 * Kerbs, rails, platforms and piers, as lines or closed: a traffic island's kerb is a ring.
 * Runways too: a service road that crosses one is not paving of its own there.
 */
function isStructure(tags: NonNullable<RawTags>): boolean {
  return tags.aeroway === 'runway' || tags.barrier === 'kerb' || railway.has(tags.railway) || tags.public_transport === 'platform' || tags.man_made === 'pier'
}

/**
 * How a road file keeps a way of which only some nodes have a position, as at
 * the edge of an extract: as an area, a line, or not at all. `refs` are all of
 * its nodes, `placed` those with a position.
 */
export function keptAs(tags: NonNullable<RawTags>, refs: readonly number[], placed: readonly number[]): 'area' | 'line' | null {
  const closed = refs.length > 2 && refs[0] === refs.at(-1)
  if (placed.length < 2 || !roadReach(tags, closed)) return null
  if (!isArea(tags, closed)) return 'line'
  // What is left of an outline is another shape: closed across the gap, or open.
  return placed.length === refs.length ? 'area' : null
}

/** A closed way is a surface, except a road that only loops back to where it began. */
export function isArea(tags: NonNullable<RawTags>, closed: boolean): boolean {
  if (!closed || tags.area === 'no') return false
  return !tags.highway || tags.area === 'yes' || AREA_KEYS.some((key) => key in tags)
}

export type Box = readonly [west: number, south: number, east: number, north: number]

/** Does a line (or the outline and inside of an area) touch the box? Any one unit for both. */
export function touches(lng: ArrayLike<number>, lat: ArrayLike<number>, area: boolean, box: Box): boolean {
  const [west, south, east, north] = box
  const last = lng.length - 1
  for (let i = 0; i <= last; i++) {
    if (lng[i] >= west && lng[i] <= east && lat[i] >= south && lat[i] <= north) return true
  }
  for (let i = 0; i < last; i++) {
    if (crosses(lng[i], lat[i], lng[i + 1], lat[i + 1], box)) return true
  }
  // Nothing of the outline is in the box, so the area holds all of it or none.
  return area && contains(lng, lat, west, south)
}

/** Clip a segment against the four sides, Liang and Barsky's way. */
function crosses(ax: number, ay: number, bx: number, by: number, [west, south, east, north]: Box): boolean {
  let [from, to] = [0, 1]
  const [dx, dy] = [bx - ax, by - ay]
  for (const [step, room] of [[-dx, ax - west], [dx, east - ax], [-dy, ay - south], [dy, north - ay]]) {
    if (step === 0) {
      if (room < 0) return false
    } else if (step < 0) from = Math.max(from, room / step)
    else to = Math.min(to, room / step)
  }
  return from <= to
}

function contains(lng: ArrayLike<number>, lat: ArrayLike<number>, x: number, y: number): boolean {
  let inside = false
  for (let i = 0, j = lng.length - 1; i < lng.length; j = i++) {
    if (lat[i] > y !== lat[j] > y && x < ((lng[j] - lng[i]) * (y - lat[i])) / (lat[j] - lat[i]) + lng[i]) inside = !inside
  }
  return inside
}
