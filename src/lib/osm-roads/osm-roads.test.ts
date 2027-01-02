import { describe, expect, test } from 'bun:test'
import { decodeRoadTile } from './decode'
import { encodeRoadTile, type RoadTile } from './format'
import { roadNodeTags, roadWayTags } from './tags'

const TILE: RoadTile = {
  z: 15,
  x: 9649,
  y: 12315,
  margin: 250,
  fastMargin: 1000,
  nodes: [
    // Ids past 32 bits, and coordinates on both sides of zero.
    { id: 13_000_000_007, lat: -338_567_891, lng: 1_512_093_211, tags: [] },
    { id: 42, lat: 407_644_228, lng: -739_923_918, tags: [['highway', 'traffic_signals']] },
    { id: 43, lat: 407_644_229, lng: -739_923_917, tags: [] },
    { id: 9_000_000_000, lat: 0, lng: -1, tags: [['highway', 'crossing'], ['kerb', 'lowered']] },
  ],
  ways: [
    { id: 1_400_000_000_000, nodes: [13_000_000_007, 42, 9_000_000_000], tags: [['highway', 'primary'], ['name', 'Avenida Juárez']] },
    { id: 5, nodes: [42, 43, 9_000_000_000, 42], tags: [['highway', 'residential']] },
  ],
}

describe('encodeRoadTile', () => {
  test('keeps ids, exact coordinates, node sharing and tags', () => {
    const bytes = encodeRoadTile(TILE)
    const read = decodeRoadTile(bytes)
    expect(read).toMatchObject({ magic: 'OSMR', version: 1, z: 15, x: 9649, y: 12315, margin: 250, fastMargin: 1000, end: bytes.length })
    expect(read.nodes).toEqual(
      [...TILE.nodes].sort((a, b) => a.id - b.id).map((n) => ({ ...n, tags: Object.fromEntries(n.tags) })),
    )
    expect(read.ways).toEqual(
      [...TILE.ways].sort((a, b) => a.id - b.id).map((w) => ({ ...w, nodes: [...w.nodes], tags: Object.fromEntries(w.tags) })),
    )
  })

  test('gives the same bytes whatever order the rows come in', () => {
    const shuffled = { ...TILE, nodes: [...TILE.nodes].reverse(), ways: [...TILE.ways].reverse() }
    expect(encodeRoadTile(shuffled)).toEqual(encodeRoadTile(TILE))
  })

  test('drops references to nodes the extract lacks, and ways left with one', () => {
    const read = decodeRoadTile(
      encodeRoadTile({
        ...TILE,
        ways: [
          { id: 1, nodes: [42, 999, 43], tags: [] },
          { id: 2, nodes: [42, 999], tags: [] },
        ],
      }),
    )
    expect(read.ways).toEqual([{ id: 1, nodes: [42, 43], tags: {} }])
  })

  test('grows past its first buffer', () => {
    const nodes = Array.from({ length: 30_000 }, (_, i) => ({ id: i * 1000 + 1, lat: i * 7919, lng: -i * 104_729, tags: [] }))
    const read = decodeRoadTile(encodeRoadTile({ ...TILE, nodes, ways: [{ id: 1, nodes: nodes.map((n) => n.id), tags: [] }] }))
    expect(read.nodes.at(-1)).toEqual({ ...nodes.at(-1)!, tags: {} })
    expect(read.ways[0].nodes).toHaveLength(30_000)
  })
})

describe('tag selection', () => {
  test('keeps what shapes a street and leaves the rest', () => {
    expect(
      roadWayTags({ 'turn:lanes:forward': 'left|through', highway: 'primary', 'tiger:cfcc': 'A41', 'name:ru': 'x', 'parking:left': 'lane' }),
    ).toEqual([['highway', 'primary'], ['parking:left', 'lane'], ['turn:lanes:forward', 'left|through']])
  })

  test('keeps who uses a path and what it is made of', () => {
    const path = {
      bicycle: 'designated', 'cycleway:surface:colour': 'green', foot: 'designated', 'footway:surface': 'concrete',
      'footway:width': '1.5', highway: 'cycleway', lane_markings: 'yes', segregated: 'yes', surface: 'asphalt',
      'surface:colour': 'red', width: '4',
    }
    expect(roadWayTags(path)).toEqual(Object.entries(path))
  })

  test('keeps how a hatched area is painted', () => {
    const area = { colour: 'yellow', pattern: 'chevron', road_marking: 'restriction', stroke: 'solid' }
    expect(roadWayTags(area)).toEqual(Object.entries(area))
    expect(roadWayTags({ colour: 'red', highway: 'footway' })).toEqual([['highway', 'footway']])
  })

  test('keeps what grows on a deck', () => {
    const lawn = { landuse: 'grass', layer: '1' }
    expect(roadWayTags(lawn)).toEqual(Object.entries(lawn))
    expect(roadWayTags({ highway: 'service', landuse: 'grass' })).toEqual([['highway', 'service']])
  })

  test('keeps what stops at a platform and what stands on it', () => {
    const platform = {
      height: "4'", network: 'Metro', public_transport: 'platform', railway: 'platform', shelter: 'yes',
      tactile_paving: 'no', train: 'yes', wheelchair: 'yes',
    }
    expect(roadWayTags(platform)).toEqual(Object.entries(platform))
    const bus = { bus: 'yes', public_transport: 'platform', shelter: 'no' }
    expect(roadWayTags(bus)).toEqual(Object.entries(bus))
    // On a road they would only make the tile larger.
    expect(roadWayTags({ highway: 'primary', network: 'US:NC', wheelchair: 'yes' })).toEqual([['highway', 'primary']])
  })

  test('leaves a node with only qualifiers untagged', () => {
    expect(roadNodeTags({ direction: 'forward', source: 'survey' })).toEqual([])
    expect(roadNodeTags({ direction: 'forward', highway: 'stop' })).toEqual([['direction', 'forward'], ['highway', 'stop']])
    expect(roadNodeTags(null)).toEqual([])
  })
})
