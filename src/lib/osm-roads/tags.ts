/**
 * Which raw OSM tags an `osm_roads` tile carries.
 *
 * The tile is for drawing the street itself (carriageway, lanes, kerbs, paint)
 * the paths, rails, platforms and piers beside it, and the runways it crosses,
 * so tags that say nothing about its shape are left out: names in other
 * languages, TIGER and import bookkeeping, addresses. Values are never changed.
 * Adding a key is not a format change; a reader looks keys up by name.
 */

const WAY_KEYS = new Set([
  'access', 'aeroway', 'amenity', 'area', 'area:highway', 'barrier', 'bicycle', 'bridge', 'bridge:structure', 'bus', 'bus_bay',
  'busway', 'capacity', 'change', 'covered', 'crossing', 'cutting', 'cycleway', 'direction', 'divider', 'electrified',
  'embankment', 'embedded_rails', 'est_width', 'foot', 'footway', 'gauge', 'handrail', 'height', 'highway', 'incline',
  'indoor', 'junction', 'kerb', 'lane_markings', 'lanes', 'layer', 'level', 'location', 'man_made', 'maxspeed',
  'motor_vehicle', 'motorroad', 'name', 'narrow', 'oneway', 'orientation', 'overtaking', 'parking', 'path',
  'placement', 'psv', 'public_transport', 'railway', 'ramp', 'ref', 'sac_scale', 'segregated', 'service', 'shoulder',
  'sidewalk', 'smoothness', 'step_count', 'surface', 'surface:colour', 'tracktype', 'traffic_calming', 'tunnel',
  'turn', 'usage', 'verge', 'width',
  // Whose outline a ring of a relation is (rings.ts).
  'relation', 'ring', 'ring:of',
])

const WAY_PREFIXES = [
  'access:lanes', 'bicycle:lanes', 'bus:lanes', 'busway:', 'change:', 'crossing:', 'cycleway:', 'footway:', 'hgv:lanes',
  'kerb:', 'lanes:', 'maxspeed:', 'motor_vehicle:lanes', 'oneway:', 'parking:', 'placement:', 'psv:lanes', 'ramp:', 'shoulder:',
  'sidewalk:', 'surface:lanes', 'traffic_signals:', 'turn:', 'vehicle:lanes', 'verge:', 'width:',
]

const NODE_KEYS = new Set([
  'barrier', 'bus', 'button_operated', 'crossing', 'cycleway', 'direction', 'flashing_lights', 'footway', 'give_way',
  'highway', 'junction', 'kerb', 'noexit', 'public_transport', 'railway', 'ref', 'stop', 'tactile_paving',
  'traffic_calming', 'traffic_signals',
])

const NODE_PREFIXES = ['crossing:', 'kerb:', 'railway:', 'traffic_calming:', 'traffic_signals:']

const DISPOSAL_KEYS = new Set([...NODE_KEYS, 'amenity'])

/** A node with only these says nothing by itself. */
const NODE_QUALIFIERS = new Set(['bus', 'direction', 'ref'])

export type RawTags = Record<string, string> | null | undefined

function kept(tags: RawTags, keys: ReadonlySet<string>, prefixes: readonly string[]): [string, string][] {
  if (!tags) return []
  return Object.entries(tags)
    .filter(([key]) => keys.has(key) || prefixes.some((prefix) => key.startsWith(prefix)))
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
}

/** Whether an outline is a hatched area painted on the road. */
export const isPaintedArea = (tags: RawTags) =>
  tags?.road_marking === 'restriction' || tags?.traffic_calming === 'painted_island'

/** How a painted area looks. Only painted areas carry these; a path's `colour` says nothing about the street. */
const PAINTED_KEYS = new Set([...WAY_KEYS, 'colour', 'pattern', 'road_marking', 'stroke'])

/** Planted ground, by the key it is tagged with. */
export const PLANTED = {
  landuse: ['grass', 'flowerbed', 'meadow', 'village_green'],
  leisure: ['garden'],
  natural: ['shrubbery', 'scrub', 'grassland', 'heath'],
}
/** A `layer` above the ground, for Postgres too. */
export const RAISED = '^[1-9][0-9]?$'
const raised = new RegExp(RAISED)

/**
 * Whether an outline is a bed or lawn above the ground: on a deck over a
 * freeway, say. A map lays all other planting on the terrain, where this
 * would lie hidden under the deck it is on.
 */
export const isRaisedPlanting = (tags: RawTags) =>
  !!tags && raised.test(tags.layer ?? '') && Object.entries(PLANTED).some(([key, values]) => values.includes(tags[key] ?? ''))

/** What grows there. On other ways these say nothing about the street. */
const PLANTED_KEYS = new Set([...WAY_KEYS, ...Object.keys(PLANTED)])

/** What stops at a platform, whose it is, and what stands on it. On a road these say nothing about the street. */
const PLATFORM_KEYS = new Set([
  ...WAY_KEYS, 'light_rail', 'network', 'shelter', 'subway', 'tactile_paving', 'train', 'tram', 'wheelchair',
])

/** Also the outline of one that is a relation (rings.ts). */
const isPlatform = (tags: RawTags) =>
  tags?.railway === 'platform' || tags?.public_transport === 'platform' || tags?.['ring:of'] === 'platform'

function wayKeys(tags: RawTags): ReadonlySet<string> {
  if (isPaintedArea(tags)) return PAINTED_KEYS
  if (isPlatform(tags)) return PLATFORM_KEYS
  return isRaisedPlanting(tags) ? PLANTED_KEYS : WAY_KEYS
}

/** The tags of a way that shape a street, sorted by key. */
export const roadWayTags = (tags: RawTags) => kept(tags, wayKeys(tags), WAY_PREFIXES)

/** The tags of a node that mark something on a road (signals, crossings, signs, kerbs), sorted by key. */
export function roadNodeTags(tags: RawTags): [string, string][] {
  const out = kept(tags, tags?.amenity === 'waste_disposal' ? DISPOSAL_KEYS : NODE_KEYS, NODE_PREFIXES)
  return out.every(([key]) => NODE_QUALIFIERS.has(key)) ? [] : out
}
