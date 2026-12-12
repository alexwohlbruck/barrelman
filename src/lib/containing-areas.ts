export interface AreaRow {
  name?: string | null
  admin_level?: number | null
  tags?: Record<string, string> | null
}

/** Boundaries that partition the map for some system rather than naming a place you are "in". */
export const NON_PLACE_BOUNDARIES = ['timezone', 'postal_code', 'political', 'census', 'statistical', 'maritime'] as const

const NEIGHBOURHOOD_PLACES = new Set(['suburb', 'quarter', 'neighbourhood'])

function isNeighbourhoodScale(area: AreaRow): boolean {
  const tags = area.tags ?? {}
  return NEIGHBOURHOOD_PLACES.has(tags.place)
    || (area.admin_level ?? 0) >= 9
    || tags.boundary === 'neighborhood' || tags.boundary === 'neighbourhood'
}

function isLocalityScale(area: AreaRow): boolean {
  return area.admin_level != null || area.tags?.place != null
}

/**
 * Most neighbourhoods are mapped as a single node, so no polygon contains the
 * point. Slot the nearest one in where its polygon would have sorted: after the
 * parks and buildings, before the first town, borough or county.
 */
export function insertNearbyNeighbourhood<T extends AreaRow>(areas: T[], neighbourhood: T | undefined): T[] {
  if (!neighbourhood) return areas
  if (areas.some((a) => isNeighbourhoodScale(a) || a.name === neighbourhood.name)) return areas
  const at = areas.findIndex(isLocalityScale)
  return at === -1 ? [...areas, neighbourhood] : [...areas.slice(0, at), neighbourhood, ...areas.slice(at)]
}
