import { describe, expect, test } from 'bun:test'
import { structureOf, taggedStretches, wayIdsOf } from './tagged'

test('structureOf tells a bore from a roof', () => {
  expect(structureOf({ bridge: 'viaduct' })).toBe('bridge')
  expect(structureOf({ tunnel: 'yes' })).toBe('tunnel')
  expect(structureOf({ tunnel: 'building_passage' })).toBe('covered')
  expect(structureOf({ covered: 'yes', bridge: 'no' })).toBe('covered')
  expect(structureOf({ covered: 'no', tunnel: 'no' })).toBeNull()
  expect(structureOf(undefined)).toBeUndefined()
})

describe('taggedStretches', () => {
  const distances = [0, 100, 300, 450, 600]
  const details = {
    osm_way_id: [[0, 1, 1], [1, 2, 2], [2, 3, 3], [3, 4, 4]],
    road_environment: [[0, 1, 'road'], [1, 2, 'bridge'], [2, 3, 'tunnel'], [3, 4, 'road']],
  }

  test('takes tags first, and the graph where a way has none', () => {
    const tags = new Map([[2, { bridge: 'yes', layer: '2' }], [4, { covered: 'yes' }]])
    expect(taggedStretches(distances, details, tags)).toEqual([
      { startDistance: 0, endDistance: 100, kind: 'bridge', way: 1, beside: true },
      { startDistance: 100, endDistance: 300, kind: 'bridge', layer: 2, way: 2 },
      { startDistance: 300, endDistance: 450, kind: 'tunnel', way: 3 },
      { startDistance: 450, endDistance: 600, kind: 'covered', way: 4 },
    ])
  })

  test('a way whose tags say it is in the open is, whatever the graph was built from', () => {
    expect(taggedStretches(distances, details, new Map([[2, {}], [3, {}]]))).toEqual([])
  })

  test('works on a graph without way ids', () => {
    expect(taggedStretches(distances, { road_environment: details.road_environment }, new Map())).toEqual([
      { startDistance: 100, endDistance: 300, kind: 'bridge' }, { startDistance: 300, endDistance: 450, kind: 'tunnel' },
    ])
  })

  test('an open way is taken along only near a bridge', () => {
    const far = { osm_way_id: [[0, 1, 1], [1, 2, 2], [2, 3, 3], [3, 4, 4]], road_environment: [[0, 1, 'bridge'], [1, 4, 'road']] }
    expect(taggedStretches([0, 50, 340, 900, 950], far, new Map()).map(s => [s.way, s.beside ?? false])).toEqual([[1, false], [2, true], [3, true]])
  })

  test('nothing to go by is nothing', () => expect(taggedStretches(distances, undefined, new Map())).toEqual([]))
})

test('wayIdsOf lists each way once', () => {
  expect(wayIdsOf({ osm_way_id: [[0, 1, 5], [1, 2, 6], [2, 3, 5], [3, 4, null]] as unknown[] })).toEqual([5, 6])
  expect(wayIdsOf(undefined)).toEqual([])
})
