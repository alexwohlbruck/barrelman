import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  buildRoadTile, createRoadFileReader, OSM_ROADS_FAST_MARGIN_M, OSM_ROADS_MARGIN_M, RawOsmUnavailable, readEither, tileBounds,
  type Bounds, type RoadRows,
} from '../../services/osm-roads.service'
import { decodeRoadTile } from './decode'
import { cellAt, cellKey, RoadFile, RoadFileWriter } from './file'
import { encodeRoadTile } from './format'
import { keptAs, isArea, MOTOR, PATHWAYS, RAILWAYS, ROAD_FILTERS, roadReach, touches } from './select'

const INFO = { zoom: 13, osmDate: '2026-12-21T21:21:00Z', builtAt: '2026-12-22T00:00:00Z', ways: 3, attribution: '', licence: '' }
const TILE = [15, 9649, 12315] as const
const [WEST, SOUTH, EAST, NORTH] = tileBounds(...TILE)
const e7 = (degrees: number) => Math.round(degrees * 1e7)
const LAT = (SOUTH + NORTH) / 2

/** Metres east of the tile's east side, half way up it. */
const east = (id: number, metres: number, tags: [string, string][] = []) => ({
  id, lat: e7(LAT), lng: e7(EAST + metres / (111_320 * Math.cos((LAT * Math.PI) / 180))), tags,
})

let dir: string
let path: string

/** Writes one cell holding everything, under every key the tile looks in. */
async function write(to: string) {
  const nodes = [
    east(1, -500, [['highway', 'stop']]), east(2, 50), east(3, 500), east(4, 600), east(5, 700), east(6, 800),
    east(10, 150, [['amenity', 'waste_disposal']]), east(20, 400, [['amenity', 'waste_disposal']]),
  ]
  const ways = [
    { id: 10, nodes: [1, 2], tags: [['highway', 'residential']] as [string, string][] },
    { id: 11, nodes: [3, 4], tags: [['highway', 'residential']] as [string, string][] },
    { id: 12, nodes: [5, 6], tags: [['highway', 'motorway']] as [string, string][] },
  ]
  const tile = encodeRoadTile({ z: 13, x: 0, y: 0, margin: 0, fastMargin: 0, nodes, ways })
  const [x, y] = cellAt((WEST + EAST) / 2, LAT)
  const writer = await RoadFileWriter.create(to)
  for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++) await writer.add(cellKey(x + dx, y + dy), tile)
  await writer.finish(INFO)
}

const read = (from: (near: Bounds, far: Bounds) => Promise<RoadRows>) =>
  from(tileBounds(...TILE, OSM_ROADS_MARGIN_M), tileBounds(...TILE, OSM_ROADS_FAST_MARGIN_M))

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'osm-roads-'))
  path = join(dir, 'roads.osmr')
  await write(path)
})
afterAll(() => rmSync(dir, { recursive: true, force: true }))

describe('a road file', () => {
  test('gives a tile the roads around it, each once, and motorways from further off', async () => {
    const file = await RoadFile.open(path)
    const rows = await read((near, far) => file.read(near, far))
    expect(rows.ways.map((way) => way.id)).toEqual([10, 12])
    const tile = decodeRoadTile(buildRoadTile(...TILE, rows))
    expect(tile.nodes.map((node) => node.id)).toEqual([1, 2, 5, 6, 10])
    expect(tile.nodes.at(-1)?.tags).toEqual({ amenity: 'waste_disposal' })
    expect(tile.nodes[0]).toEqual({ id: 1, lat: e7(LAT), lng: east(1, -500).lng, tags: { highway: 'stop' } })
    expect(file.info.osmDate).toBe(INFO.osmDate)
    await file.close()
  })

  test('keeps a disposal point even when no way crosses the box', async () => {
    const file = await RoadFile.open(path)
    try {
      const x = east(10, 150).lng / 1e7
      const box: Bounds = [x - 0.0001, SOUTH, x + 0.0001, NORTH]
      const tile = decodeRoadTile(buildRoadTile(...TILE, await file.read(box, box)))
      expect(tile.ways).toEqual([])
      expect(tile.nodes.map(n => n.id)).toEqual([10])
    } finally {
      await file.close()
    }
  })

  test('is empty where it has no cells', async () => {
    const file = await RoadFile.open(path)
    expect(await file.read([10, 10, 10.01, 10.01], [10, 10, 10.02, 10.02])).toEqual({ ways: [], nodes: [] })
    await file.close()
  })

  test('takes cells in order only', async () => {
    const writer = await RoadFileWriter.create(join(dir, 'order'))
    await writer.add(5, new Uint8Array(1))
    expect(writer.add(5, new Uint8Array(1))).rejects.toThrow()
    await writer.abandon()
  })
})

describe('reading from a file on disk', () => {
  const quiet = async <T>(work: () => Promise<T>) => {
    const { error, log } = console
    console.error = console.log = () => {}
    try {
      return await work()
    } finally {
      Object.assign(console, { error, log })
    }
  }
  const unavailable = (at: string) =>
    quiet(async () => expect(await read(createRoadFileReader(at)).catch((error) => error)).toBeInstanceOf(RawOsmUnavailable))

  test('a missing, cut or altered file is unavailable, never a crash', async () => {
    await unavailable(join(dir, 'missing'))
    await unavailable(dir)
    const good = readFileSync(path)
    const broken = join(dir, 'broken')
    for (const bytes of [
      good.subarray(0, 0), good.subarray(0, 20), good.subarray(0, good.length - 1), good.subarray(100), Buffer.alloc(5000, 7),
      Buffer.from(good).fill(0, 8, 900), flipped(good, good.length - 60), flipped(good, good.length - 30),
    ]) {
      writeFileSync(broken, bytes)
      await unavailable(broken)
    }
  })

  test('finds a file that arrives, is replaced or goes, without a restart', async () => {
    const at = join(dir, 'moving')
    const reader = createRoadFileReader(at, 0)
    await quiet(async () => {
      expect(read(reader)).rejects.toBeInstanceOf(RawOsmUnavailable)
      await write(join(dir, 'next'))
      renameSync(join(dir, 'next'), at)
      expect((await read(reader)).ways).toHaveLength(2)
      writeFileSync(join(dir, 'next'), 'not a road file')
      renameSync(join(dir, 'next'), at)
      expect(read(reader)).rejects.toBeInstanceOf(RawOsmUnavailable)
      await write(join(dir, 'next'))
      renameSync(join(dir, 'next'), at)
      expect((await read(reader)).ways).toHaveLength(2)
      rmSync(at)
      expect(read(reader)).rejects.toBeInstanceOf(RawOsmUnavailable)
    })
  })
})

const flipped = (bytes: Buffer, at: number) => {
  const out = Buffer.from(bytes)
  out[at] ^= 0xff
  return out
}

describe('readEither', () => {
  const rows: RoadRows = { ways: [], nodes: [] }
  const box = [0, 0, 0, 0] as const

  test('keeps to the first while it answers, and passes on its other errors', async () => {
    let second = 0
    expect(await readEither(async () => rows, async () => (second++, rows))(box, box)).toBe(rows)
    expect(readEither(async () => { throw new Error('locked') }, async () => (second++, rows))(box, box)).rejects.toThrow('locked')
    expect(second).toBe(0)
  })

  test('falls back when the first has nothing, and does not ask it every time', async () => {
    let asked = 0
    const either = readEither(async () => { asked++; throw new RawOsmUnavailable() }, async () => rows)
    await either(box, box)
    await either(box, box)
    expect(asked).toBe(1)
  })
})

describe('which ways are roads', () => {
  test('osmium leaves in the extract all that counts as a road', () => {
    const passes = (tags: Record<string, string>) => ROAD_FILTERS.some((filter) => {
      const [key, values] = filter.slice(2).split('=')
      return key in tags && (!values || values.split(',').includes(tags[key]))
    })
    const wanted: Record<string, string>[] = [
      ...[...MOTOR, ...PATHWAYS].map((highway) => ({ highway })), ...RAILWAYS.map((railway) => ({ railway })),
      { highway: 'construction', footway: 'sidewalk' }, { highway: 'construction', path: 'crossing' }, { highway: 'construction', cycleway: 'crossing' },
      { public_transport: 'platform' }, { man_made: 'pier' }, { barrier: 'kerb' }, { aeroway: 'runway' },
      { 'area:highway': 'prohibited' }, { amenity: 'parking' }, { amenity: 'parking_space' },
      { road_marking: 'restriction' }, { traffic_calming: 'painted_island' }, { landuse: 'grass', layer: '1' },
    ]
    for (const tags of wanted) {
      expect([tags, roadReach(tags, true) ?? roadReach(tags, false)]).not.toEqual([tags, null])
      expect([tags, passes(tags)]).toEqual([tags, true])
    }
    expect(passes({ road_marking: 'text' })).toBe(false)
  })

  test('roads, paths and parking', () => {
    expect(roadReach({ highway: 'motorway_link' }, false)).toBe('fast')
    expect(roadReach({ highway: 'service' }, false)).toBe('near')
    expect(roadReach({ highway: 'footway', footway: 'sidewalk' }, false)).toBe('near')
    for (const highway of ['footway', 'path', 'pedestrian', 'steps', 'bridleway', 'track', 'cycleway']) {
      expect(roadReach({ highway }, false)).toBe('near')
    }
    expect(roadReach({ highway: 'pedestrian', area: 'yes' }, true)).toBe('near')
    expect(roadReach({ highway: 'construction', footway: 'sidewalk' }, false)).toBe('near')
    expect(roadReach({ highway: 'proposed' }, false)).toBeNull()
    expect(roadReach({ amenity: 'parking_space' }, true)).toBe('near')
    expect(roadReach({ amenity: 'parking' }, true)).toBe('near')
    expect(roadReach({ amenity: 'parking' }, false)).toBeNull()
    expect(roadReach({ 'area:highway': 'primary' }, true)).toBe('near')
    expect(roadReach({ road_marking: 'restriction' }, true)).toBe('near')
    expect(roadReach({ traffic_calming: 'painted_island' }, true)).toBe('near')
    expect(roadReach({ road_marking: 'text' }, true)).toBeNull()
  })

  test('kerbs, rails, platforms, piers and runways, open or closed', () => {
    for (const closed of [false, true]) {
      for (const [key, value] of [
        ['barrier', 'kerb'], ['railway', 'tram'], ['railway', 'platform'], ['public_transport', 'platform'], ['man_made', 'pier'],
        ['aeroway', 'runway'],
      ]) expect(roadReach({ [key]: value }, closed)).toBe('near')
      expect(roadReach({ barrier: 'fence' }, closed)).toBeNull()
      expect(roadReach({ aeroway: 'taxiway' }, closed)).toBeNull()
      expect(roadReach({ railway: 'abandoned' }, closed)).toBeNull()
    }
  })

  test('planting only above the ground, where the terrain cannot show it', () => {
    for (const tags of [{ landuse: 'grass' }, { landuse: 'flowerbed' }, { leisure: 'garden' }, { natural: 'shrubbery' }] as Record<string, string>[]) {
      expect(roadReach({ ...tags, layer: '1' }, true)).toBe('near')
      expect(roadReach({ ...tags, layer: '1' }, false)).toBeNull()
      for (const layer of ['6', '10']) expect(roadReach({ ...tags, layer }, true)).toBe('near')
      for (const layer of ['0', '-1', 'x', '1x']) expect(roadReach({ ...tags, layer }, true)).toBeNull()
      expect(roadReach(tags, true)).toBeNull()
    }
    expect(roadReach({ leisure: 'pitch', layer: '1' }, true)).toBeNull()
  })

  test('an outline clipped by the edge of an extract is no smaller outline', () => {
    const [lawn, lot, loop] = [{ landuse: 'grass', layer: '1' }, { amenity: 'parking' }, { highway: 'service' }] as Record<string, string>[]
    const refs = [1, 2, 3, 4, 5, 1]
    for (const tags of [lawn, lot]) {
      expect(keptAs(tags, refs, refs)).toBe('area')
      // Three of its five corners would make a triangle, and the first node missing an open line.
      expect(keptAs(tags, refs, [1, 2, 3, 1])).toBeNull()
      expect(keptAs(tags, refs, [2, 3, 4, 5])).toBeNull()
    }
    // A road goes as far as it is known.
    expect(keptAs(loop, refs, [2, 3, 4, 5])).toBe('line')
    expect(keptAs({ highway: 'residential' }, [1, 2, 3], [1, 2])).toBe('line')
  })

  test('a closed road is a loop unless it says it is an area', () => {
    expect(isArea({ highway: 'primary', junction: 'roundabout' }, true)).toBe(false)
    expect(roadReach({ highway: 'primary', junction: 'roundabout' }, true)).toBe('near')
    expect(roadReach({ highway: 'service', area: 'yes' }, true)).toBeNull()
    expect(roadReach({ highway: 'service', amenity: 'parking' }, true)).toBe('near')
  })

  test('a line touches a box it only passes through, and an area one inside it', () => {
    const box = [0, 0, 1, 1] as const
    expect(touches([-1, 2], [0.5, 0.6], false, box)).toBe(true)
    expect(touches([-1, 0.4], [0.5, 2], false, box)).toBe(false)
    expect(touches([2, 3], [0.5, 0.5], false, box)).toBe(false)
    const around = [[-5, 5, 5, -5, -5], [-5, -5, 5, 5, -5]] as const
    expect(touches(...around, true, box)).toBe(true)
    expect(touches(...around, false, box)).toBe(false)
  })
})
