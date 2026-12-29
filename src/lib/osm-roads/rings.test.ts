import { describe, expect, test } from 'bun:test'
import { decodeRoadTile } from './decode'
import { encodeRoadTile } from './format'
import { joinRings, relationRings, RING_IDS, type AreaRelation } from './rings'
import { isArea, roadReach } from './select'
import { roadWayTags } from './tags'

const LOT = { type: 'multipolygon', amenity: 'parking', parking: 'surface', capacity: '40', name: 'Lot 3', note: 'x' }
const lot = (members: [number, boolean][], tags: Record<string, string> = LOT): AreaRelation => ({
  id: 20429397, tags, members: members.map(([way, inner]) => ({ way, inner })),
})
const WAYS: Record<number, number[]> = {
  1: [1, 2, 3, 4, 1], 2: [11, 12, 13, 11], 3: [21, 22, 23, 21],
  // One outline in three ways, the second drawn the other way round.
  4: [1, 2, 3], 5: [5, 4, 3], 6: [5, 6, 1],
}
const nodesOf = (way: number) => WAYS[way]

describe('joinRings', () => {
  test('joins ways end to end, whichever way they were drawn', () => {
    expect(joinRings([WAYS[4], WAYS[5], WAYS[6]])).toEqual([[1, 2, 3, 4, 5, 6, 1]])
  })

  test('keeps closed ways and finds several rings', () => {
    expect(joinRings([WAYS[1], [31, 32, 33], [33, 34, 31]])).toEqual([WAYS[1], [31, 32, 33, 34, 31]])
  })

  test('gives nothing for an outline left open, or one that forks', () => {
    expect(joinRings([WAYS[4], WAYS[5]])).toBeNull()
    expect(joinRings([[1, 2, 3], [3, 4, 1], [3, 5, 1]])).toBeNull()
    expect(joinRings([[1]])).toBeNull()
  })
})

describe('relationRings', () => {
  test('makes a closed way of each ring, with an id of its own and no tag that makes it a lot', () => {
    const rings = relationRings(lot([[1, false], [2, true], [3, true]]), nodesOf)
    expect(rings.map(({ id, nodes }) => [id - RING_IDS, nodes])).toEqual([
      [20429397000, WAYS[1]], [20429397001, WAYS[2]], [20429397002, WAYS[3]],
    ])
    expect(Object.fromEntries(rings[1].tags)).toEqual({
      capacity: '40', name: 'Lot 3', parking: 'surface', relation: '20429397', ring: 'inner', 'ring:of': 'parking',
    })
    for (const ring of rings) {
      const tags = Object.fromEntries(ring.tags)
      expect(roadReach(tags, true)).toBe('near')
      expect(isArea(tags, true)).toBe(true)
      // The tags are sifted once more when a tile is made.
      expect(roadWayTags(tags)).toEqual([...ring.tags] as [string, string][])
    }
  })

  test('takes platforms too, and nothing that is no multipolygon', () => {
    const platform = lot([[1, false]], { type: 'multipolygon', railway: 'platform', height: '1.2' })
    expect(Object.fromEntries(relationRings(platform, nodesOf)[0].tags)).toEqual({
      height: '1.2', relation: '20429397', ring: 'outer', 'ring:of': 'platform',
    })
    // What stops there comes along, and is still there after the second sifting.
    const served = lot([[1, false]], { type: 'multipolygon', public_transport: 'platform', subway: 'yes', wheelchair: 'yes', shelter: 'yes' })
    const [ring] = relationRings(served, nodesOf)
    const tags = Object.fromEntries(ring.tags)
    expect(tags).toMatchObject({ 'ring:of': 'platform', shelter: 'yes', subway: 'yes', wheelchair: 'yes' })
    expect(roadWayTags(tags)).toEqual([...ring.tags] as [string, string][])
    expect(relationRings(lot([[1, false]], { type: 'site', amenity: 'parking' }), nodesOf)).toEqual([])
    expect(relationRings(lot([[1, false]], { type: 'multipolygon', building: 'yes' }), nodesOf)).toEqual([])
  })

  test('leaves a relation out whole if one of its ways is missing or open', () => {
    expect(relationRings(lot([[1, false], [99, true]]), nodesOf)).toEqual([])
    expect(relationRings(lot([[1, false], [4, true]]), nodesOf)).toEqual([])
    expect(relationRings(lot([[2, true]]), nodesOf)).toEqual([])
  })

  test('its rings survive a tile', () => {
    const rings = relationRings(lot([[4, false], [5, false], [6, false], [2, true]]), nodesOf)
    const nodes = [1, 2, 3, 4, 5, 6, 11, 12, 13].map((id) => ({ id, lat: id, lng: -id, tags: [] }))
    const road = { id: 7, nodes: [1, 11], tags: [['highway', 'service']] as [string, string][] }
    const tile = decodeRoadTile(encodeRoadTile({ z: 15, x: 0, y: 0, margin: 250, fastMargin: 1000, nodes, ways: [...rings, road] }))
    expect(tile.ways.map((way) => way.id)).toEqual([7, ...rings.map((ring) => ring.id)])
    expect(tile.ways[1].nodes).toEqual([1, 2, 3, 4, 5, 6, 1])
    expect(tile.ways[2].tags.ring).toBe('inner')
  })
})
