/**
 * The roads of a whole region in one file, for an instance whose database keeps
 * no raw ways and nodes.
 *
 * The map is cut into cells at zoom 13. Each holds, whole, every road that
 * touches it, as an `osm_roads` tile (format.ts) compressed with zstd. A tile is
 * made from the few cells around it, so the file stores a road about once and
 * not once for every tile that shows it.
 *
 * Layout, little endian:
 *
 *   magic     8 bytes  "OSMRFILE"
 *   cells     one zstd frame after another
 *   index     per cell, by ascending key: key u32, length u32, offset f64, crc32 u32
 *   metadata  JSON, see RoadFileInfo
 *   trailer   index offset f64, cell count u32, metadata length u32,
 *             crc32 of index and metadata u32, version u32, magic
 *
 * The trailer comes last, so a file cut short has none and is refused.
 */
import { open, type FileHandle } from 'node:fs/promises'
import { LRUCache } from 'lru-cache'
import { decodeRoadTile } from './decode'
import { roadReach, touches, isArea, type Box } from './select'

export const ROAD_FILE_ZOOM = 13
const VERSION = 1
const MAGIC = new TextEncoder().encode('OSMRFILE')
const ENTRY = 20
const TRAILER = 32
const E7 = 1e7

export interface RoadFileInfo {
  zoom: number
  /** When the OpenStreetMap data was current, ISO 8601. */
  osmDate: string | null
  builtAt: string
  ways: number
  attribution: string
  licence: string
}

export const cellKey = (x: number, y: number) => x * 2 ** ROAD_FILE_ZOOM + y

/** The cell column and row a position in degrees falls in, clamped to the map. */
export function cellAt(lng: number, lat: number): [x: number, y: number] {
  const n = 2 ** ROAD_FILE_ZOOM
  const sin = Math.sin((Math.max(-85.05, Math.min(85.05, lat)) * Math.PI) / 180)
  const clamp = (cell: number) => Math.max(0, Math.min(n - 1, Math.floor(cell)))
  return [clamp(((lng + 180) / 360) * n), clamp((0.5 - Math.log((1 + sin) / (1 - sin)) / (4 * Math.PI)) * n)]
}

const same = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((byte, i) => byte === b[i])

/** Writes cells, which must come in ascending order of key. */
export class RoadFileWriter {
  private entries: { key: number; length: number; offset: number; crc: number }[] = []
  private pending: Uint8Array[] = [MAGIC]
  private pendingBytes = MAGIC.length
  private at = MAGIC.length

  private constructor(private file: FileHandle) {}

  static async create(path: string) {
    return new RoadFileWriter(await open(path, 'w'))
  }

  get size() {
    return this.at
  }

  get cells() {
    return this.entries.length
  }

  async add(key: number, tile: Uint8Array) {
    const last = this.entries.at(-1)
    if (last && last.key >= key) throw new Error(`cell ${key} after ${last.key}`)
    const packed = Bun.zstdCompressSync(tile, { level: 12 })
    this.entries.push({ key, length: packed.length, offset: this.at, crc: Bun.hash.crc32(packed) })
    this.at += packed.length
    this.pending.push(packed)
    this.pendingBytes += packed.length
    if (this.pendingBytes > 8 * 1024 * 1024) await this.flush()
  }

  private async flush() {
    await this.file.writeFile(Buffer.concat(this.pending))
    this.pending = []
    this.pendingBytes = 0
  }

  async finish(info: RoadFileInfo) {
    const json = new TextEncoder().encode(JSON.stringify(info))
    const tail = new Uint8Array(this.entries.length * ENTRY + json.length)
    const index = new DataView(tail.buffer)
    this.entries.forEach(({ key, length, offset, crc }, i) => {
      index.setUint32(i * ENTRY, key, true)
      index.setUint32(i * ENTRY + 4, length, true)
      index.setFloat64(i * ENTRY + 8, offset, true)
      index.setUint32(i * ENTRY + 16, crc, true)
    })
    tail.set(json, this.entries.length * ENTRY)
    const trailer = new Uint8Array(TRAILER)
    const view = new DataView(trailer.buffer)
    view.setFloat64(0, this.at, true)
    view.setUint32(8, this.entries.length, true)
    view.setUint32(12, json.length, true)
    view.setUint32(16, Bun.hash.crc32(tail), true)
    view.setUint32(20, VERSION, true)
    trailer.set(MAGIC, 24)
    this.pending.push(tail, trailer)
    await this.flush()
    await this.file.sync()
    await this.file.close()
    this.at += tail.length + trailer.length
  }

  async abandon() {
    await this.file.close()
  }
}

interface CellWay {
  id: number
  nodes: number[]
  tags: Record<string, string>
  fast: boolean
  area: boolean
  lng: Float64Array
  lat: Float64Array
}

type CellNode = { id: number; lat: number; lng: number; tags: Record<string, string> }

interface Cell {
  disposal: CellNode[]
  ways: CellWay[]
  nodes: Map<number, CellNode>
}

/** Decoded cells kept, since the tiles of one view share them. A dense city cell takes some 10 MB. */
const CACHED_CELLS = 12

export class RoadFile {
  private decoded = new LRUCache<number, Promise<Cell | null>>({ max: CACHED_CELLS })

  private constructor(
    private file: FileHandle,
    readonly info: RoadFileInfo,
    private keys: Uint32Array,
    private lengths: Uint32Array,
    private offsets: Float64Array,
    private crcs: Uint32Array,
  ) {}

  get cells() {
    return this.keys.length
  }

  /** Opens and checks a file. Throws on one that is missing, cut short or altered. */
  static async open(path: string): Promise<RoadFile> {
    const file = await open(path, 'r')
    try {
      const { size } = await file.stat()
      if (size < MAGIC.length + TRAILER) throw new Error('too short')
      const read = async (at: number, length: number) => {
        const bytes = new Uint8Array(length)
        const { bytesRead } = await file.read(bytes, 0, length, at)
        if (bytesRead !== length) throw new Error('ends early')
        return bytes
      }
      const trailer = await read(size - TRAILER, TRAILER)
      if (!same(trailer.subarray(24), MAGIC) || !same(await read(0, MAGIC.length), MAGIC)) {
        throw new Error('not a complete road file')
      }
      const view = new DataView(trailer.buffer)
      const [start, count] = [view.getFloat64(0, true), view.getUint32(8, true)]
      const jsonLength = view.getUint32(12, true)
      if (view.getUint32(20, true) !== VERSION) throw new Error(`version ${view.getUint32(20, true)}, expected ${VERSION}`)
      if (start + count * ENTRY + jsonLength + TRAILER !== size) throw new Error('sizes do not add up')
      const tail = await read(start, count * ENTRY + jsonLength)
      if (Bun.hash.crc32(tail) !== view.getUint32(16, true)) throw new Error('index checksum differs')
      const info = JSON.parse(new TextDecoder().decode(tail.subarray(count * ENTRY))) as RoadFileInfo
      if (info.zoom !== ROAD_FILE_ZOOM) throw new Error(`cells at zoom ${info.zoom}, expected ${ROAD_FILE_ZOOM}`)
      const index = new DataView(tail.buffer)
      const [keys, lengths, crcs] = [new Uint32Array(count), new Uint32Array(count), new Uint32Array(count)]
      const offsets = new Float64Array(count)
      for (let i = 0; i < count; i++) {
        keys[i] = index.getUint32(i * ENTRY, true)
        lengths[i] = index.getUint32(i * ENTRY + 4, true)
        offsets[i] = index.getFloat64(i * ENTRY + 8, true)
        crcs[i] = index.getUint32(i * ENTRY + 16, true)
      }
      return new RoadFile(file, info, keys, lengths, offsets, crcs)
    } catch (error) {
      await file.close()
      throw error
    }
  }

  close() {
    return this.file.close()
  }

  private find(key: number): number {
    let [low, high] = [0, this.keys.length]
    while (low < high) {
      const middle = (low + high) >>> 1
      if (this.keys[middle] < key) low = middle + 1
      else high = middle
    }
    return this.keys[low] === key ? low : -1
  }

  private async load(key: number): Promise<Cell | null> {
    const i = this.find(key)
    if (i < 0) return null
    const packed = new Uint8Array(this.lengths[i])
    const { bytesRead } = await this.file.read(packed, 0, packed.length, this.offsets[i])
    if (bytesRead !== packed.length || Bun.hash.crc32(packed) !== this.crcs[i]) throw new Error(`cell ${key} is damaged`)
    const tile = decodeRoadTile(await Bun.zstdDecompress(packed))
    const nodes = new Map(tile.nodes.map((node) => [node.id, node]))
    const ways = tile.ways.map((way) => {
      const closed = way.nodes[0] === way.nodes.at(-1)
      const [lng, lat] = [new Float64Array(way.nodes.length), new Float64Array(way.nodes.length)]
      way.nodes.forEach((id, k) => {
        const node = nodes.get(id)!
        lng[k] = node.lng
        lat[k] = node.lat
      })
      return { ...way, lng, lat, area: isArea(way.tags, closed), fast: roadReach(way.tags, closed) === 'fast' }
    })
    const disposal = tile.nodes.filter((node) => node.tags.amenity === 'waste_disposal')
    return { ways, nodes, disposal }
  }

  private cell(key: number): Promise<Cell | null> {
    const hit = this.decoded.get(key)
    if (hit) return hit
    const work = this.load(key)
    this.decoded.set(key, work)
    work.catch(() => this.decoded.delete(key))
    return work
  }

  /** The roads that touch `near`, and the motorways and trunk roads that touch `far`, a larger box. Degrees. */
  async read(near: Box, far: Box) {
    const [x0, y0] = cellAt(far[0], far[3])
    const [x1, y1] = cellAt(far[2], far[1])
    const keys: number[] = []
    for (let x = x0; x <= x1; x++) for (let y = y0; y <= y1; y++) keys.push(cellKey(x, y))
    const cells = await Promise.all(keys.map((key) => this.cell(key)))

    const scaled = (box: Box): Box => [box[0] * E7, box[1] * E7, box[2] * E7, box[3] * E7]
    const [nearBox, farBox] = [scaled(near), scaled(far)]
    const ways = new Map<number, CellWay>()
    const nodes = new Map<number, CellNode>()
    for (const cell of cells) {
      if (!cell) continue
      for (const node of cell.disposal) {
        if (touches([node.lng], [node.lat], false, nearBox)) nodes.set(node.id, node)
      }
      for (const way of cell.ways) {
        if (ways.has(way.id) || !touches(way.lng, way.lat, way.area, way.fast ? farBox : nearBox)) continue
        ways.set(way.id, way)
        for (const id of way.nodes) nodes.set(id, cell.nodes.get(id)!)
      }
    }
    return {
      ways: [...ways.values()].map(({ id, nodes, tags }) => ({ id, nodes, tags })),
      nodes: [...nodes.values()],
    }
  }
}
