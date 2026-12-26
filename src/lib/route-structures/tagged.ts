/** Which stretches of a path are on, in or under something, from its ways' OSM tags and the routing graph's own detail. */
import type { StructureKind, TaggedStretch } from './profile'

export interface StructureTags {
  bridge?: string | null
  tunnel?: string | null
  covered?: string | null
  layer?: string | null
}

const no = (value: string | null | undefined) => value == null || ['no', 'false', '0'].includes(value)
/** Ways through or under a building, in the open air's height: a roof over the path, not a bore. */
const ROOFED = new Set(['building_passage', 'covered', 'avalanche_protector'])

/** What the way is to someone on it, or null in the open; undefined where its tags are not known. */
export function structureOf(tags: StructureTags | undefined): StructureKind | null | undefined {
  if (!tags) return undefined
  if (!no(tags.bridge)) return 'bridge'
  if (!no(tags.tunnel)) return ROOFED.has(tags.tunnel!) ? 'covered' : 'tunnel'
  return no(tags.covered) ? null : 'covered'
}

/** Metres from a bridge within which a way on none may still be on its deck. */
const BESIDE = 300

type Detail = [from: number, to: number, value: unknown]
const detail = (entries: unknown[] | undefined): Detail[] => (entries ?? []).filter((e): e is Detail => Array.isArray(e) && e.length === 3)

/** The way ids of a path's details, each once. */
export const wayIdsOf = (details: Record<string, unknown[]> | undefined): number[] =>
  [...new Set(detail(details?.osm_way_id).map(e => Number(e[2])).filter(id => Number.isSafeInteger(id) && id > 0))]

/** The coordinate intervals of a path that are a bridge or tunnel in the graph, or whose way is tagged as a structure. */
export function taggedStretches(distances: number[], details: Record<string, unknown[]> | undefined, tags: Map<number, StructureTags>): TaggedStretch[] {
  const environments = detail(details?.road_environment)
  const ways = detail(details?.osm_way_id)
  const cuts = [...new Set([...environments, ...ways].flatMap(e => [e[0], e[1]]))].filter(i => i >= 0 && i < distances.length).sort((a, b) => a - b)
  const reader = (entries: Detail[]) => {
    let i = 0
    return (from: number) => {
      while (i < entries.length && entries[i][1] <= from) i++
      return i < entries.length && entries[i][0] <= from ? entries[i][2] : undefined
    }
  }
  const [environmentAt, wayAt] = [reader(environments), reader(ways)]
  const out: TaggedStretch[] = []
  const open: TaggedStretch[] = []
  for (let i = 1; i < cuts.length; i++) {
    const id = Number(wayAt(cuts[i - 1]))
    const routed = String(environmentAt(cuts[i - 1]) ?? '').toLowerCase()
    const known = tags.get(id)
    const kind = structureOf(known) ?? (known ? null : routed === 'bridge' || routed === 'tunnel' ? routed : null)
    const [startDistance, endDistance] = [distances[cuts[i - 1]], distances[cuts[i]]]
    if (!kind) {
      if (Number.isSafeInteger(id) && id > 0) open.push({ startDistance, endDistance, kind: 'bridge', way: id, beside: true })
      continue
    }
    const layer = Number.parseInt(known?.layer ?? '')
    out.push({
      startDistance, endDistance, kind,
      ...(Number.isFinite(layer) && { layer }), ...(Number.isSafeInteger(id) && id > 0 && { way: id }),
    })
  }
  return [...out, ...besideBridges(open, out.filter(s => s.kind === 'bridge'))].sort((a, b) => a.startDistance - b.startDistance)
}

/** Those of `open` that begin or end near one of `bridges`, both in order. */
function besideBridges(open: TaggedStretch[], bridges: TaggedStretch[]): TaggedStretch[] {
  let next = 0
  return open.filter(s => {
    while (next < bridges.length && bridges[next].endDistance <= s.startDistance) next++
    const [before, after] = [bridges[next - 1], bridges[next]]
    return (before && s.startDistance - before.endDistance <= BESIDE) || (after && after.startDistance - s.endDistance <= BESIDE)
  })
}
