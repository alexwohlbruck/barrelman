/**
 * The outlines of parking lots and platforms that OSM maps as multipolygon
 * relations, as closed ways of an `osm_roads` tile.
 *
 * Such a relation says where the area is, and its members, mostly ways without
 * a tag, only how its edge runs. So the members are joined into rings, and each
 * ring becomes one closed way with an id of its own range, the tags below and
 * those of the relation that shape a street. It has none of `amenity`,
 * `railway` and the like: a reader that does not know rings passes over it, and
 * does not take a lot with islands for one without.
 *
 *   relation  the id of the relation
 *   ring      `outer` or `inner`
 *   ring:of   `parking` or `platform`
 */
import type { TagList } from './format'
import { roadWayTags, type RawTags } from './tags'

/** What osmium takes from an extract for these, with the ways and nodes they refer to. */
export const RING_FILTERS = ['r/amenity=parking', 'r/public_transport=platform', 'r/railway=platform']

/** Ids of rings start here, far above those of OSM: this, plus a thousand times the relation's, plus a number. */
export const RING_IDS = 1e12
const MOST_RINGS = 1000

/** Tags that would make a ring something else to a reader. */
const LEFT_OUT = new Set([
  'aeroway', 'amenity', 'area', 'area:highway', 'barrier', 'highway', 'indoor', 'man_made', 'public_transport', 'railway',
])

export interface AreaRelation {
  id: number
  tags: NonNullable<RawTags>
  /** Its ways, in order. */
  members: readonly { way: number; inner: boolean }[]
}

export interface Ring {
  id: number
  tags: TagList
  /** Node ids, the first again at the end. */
  nodes: number[]
}

export function ringOf(tags: NonNullable<RawTags>): 'parking' | 'platform' | null {
  if (tags.type !== 'multipolygon') return null
  if (tags.amenity === 'parking') return 'parking'
  return tags.public_transport === 'platform' || tags.railway === 'platform' ? 'platform' : null
}

/**
 * Joins ways end to end until each ring is closed. `null` if one stays open or
 * a fork leaves the way on unclear: half an outline is worse than none.
 */
export function joinRings(ways: readonly (readonly number[])[]): number[][] | null {
  const rings: number[][] = []
  const open: (readonly number[])[] = []
  for (const way of ways) {
    if (way.length > 3 && way[0] === way.at(-1)) rings.push([...way])
    else if (way.length > 1 && way[0] !== way.at(-1)) open.push(way)
    else return null
  }
  const ends = new Map<number, number[]>()
  open.forEach((way, i) => {
    for (const end of [way[0], way.at(-1)!]) ends.set(end, [...(ends.get(end) ?? []), i])
  })
  if ([...ends.values()].some((at) => at.length !== 2)) return null
  const used = new Set<number>()
  for (let first = 0; first < open.length; first++) {
    if (used.has(first)) continue
    used.add(first)
    const ring = [...open[first]]
    while (ring[0] !== ring.at(-1)) {
      const end = ring.at(-1)!
      const next = ends.get(end)!.find((i) => !used.has(i))
      if (next === undefined) return null
      used.add(next)
      const way = open[next][0] === end ? open[next] : [...open[next]].reverse()
      ring.push(...way.slice(1))
    }
    if (ring.length < 4) return null
    rings.push(ring)
  }
  return rings
}

/** The rings of a relation, or none unless all of its ways are there and close. `nodesOf` gives the node ids of a way. */
export function relationRings(relation: AreaRelation, nodesOf: (way: number) => readonly number[] | undefined): Ring[] {
  const kind = ringOf(relation.tags)
  if (!kind) return []
  const out: Ring[] = []
  const kept = roadWayTags(relation.tags).filter(([key]) => !LEFT_OUT.has(key))
  for (const inner of [false, true]) {
    const ways = relation.members.filter((member) => member.inner === inner).map((member) => nodesOf(member.way))
    if (ways.some((way) => !way) || (!inner && !ways.length)) return []
    const rings = joinRings(ways as (readonly number[])[])
    if (!rings) return []
    const own = [['relation', String(relation.id)], ['ring', inner ? 'inner' : 'outer'], ['ring:of', kind]] as const
    const tags = [...kept, ...own].sort(([a], [b]) => (a < b ? -1 : 1))
    for (const nodes of rings) out.push({ id: RING_IDS + relation.id * MOST_RINGS + out.length, tags, nodes })
  }
  return out.slice(0, MOST_RINGS)
}
