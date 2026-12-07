import { describe, test, expect } from 'bun:test'
import { insertNearbyNeighbourhood, type AreaRow } from './containing-areas'

const crownHeights: AreaRow = { name: 'Crown Heights', tags: { place: 'neighbourhood' } }
const park: AreaRow = { name: 'Brower Park', tags: { leisure: 'park' } }
const brooklyn: AreaRow = { name: 'Brooklyn', admin_level: 7, tags: { boundary: 'administrative' } }
const kings: AreaRow = { name: 'Kings County', admin_level: 6, tags: { place: 'county' } }

describe('insertNearbyNeighbourhood', () => {
  test('goes before the first locality-scale area', () => {
    const out = insertNearbyNeighbourhood([park, brooklyn, kings], crownHeights)
    expect(out.map((a) => a.name)).toEqual(['Brower Park', 'Crown Heights', 'Brooklyn', 'Kings County'])
  })

  test('appends when nothing is locality-scale', () => {
    expect(insertNearbyNeighbourhood([park], crownHeights).map((a) => a.name)).toEqual(['Brower Park', 'Crown Heights'])
  })

  test('skips when a neighbourhood polygon already contains the point', () => {
    const polygon: AreaRow = { name: 'Flatbush', admin_level: 10, tags: { boundary: 'administrative' } }
    expect(insertNearbyNeighbourhood([polygon, brooklyn], crownHeights)).toEqual([polygon, brooklyn])
  })

  test('skips a duplicate of a containing area', () => {
    const area: AreaRow = { name: 'Crown Heights', tags: { landuse: 'residential' } }
    expect(insertNearbyNeighbourhood([area, brooklyn], crownHeights)).toEqual([area, brooklyn])
  })

  test('leaves the list alone without a neighbourhood', () => {
    const areas: AreaRow[] = [brooklyn]
    expect(insertNearbyNeighbourhood(areas, undefined)).toBe(areas)
  })
})
