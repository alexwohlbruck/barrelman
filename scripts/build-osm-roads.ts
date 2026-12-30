/**
 * Build the file behind /tiles/osm_roads for an instance whose database keeps no
 * raw OSM ways and nodes (an import without --slim, or with it dropped).
 *
 *   bun run scripts/build-osm-roads.ts [--pbf /data/region.osm.pbf] [--out /data/osm-roads.osmr]
 *
 * Give --pbf several times to join extracts. They are read one after another, so
 * a country in parts needs only the memory of its largest: 16 bytes for every
 * node on a road. A road in two of them is kept once.
 *
 * Needs osmium-tool and no database, so it can run on another machine and the
 * file be copied over. It reads the extract as it is and stores roads untouched:
 * no lane, kerb or marking is worked out here.
 *
 * osmium picks out the roads and gives each its coordinates. They are sorted
 * into coarse buckets on disk, then each bucket is cut into cells and written.
 * The finished file is moved into place in one step, and the API picks it up.
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { parseArgs } from 'node:util'
import { cellAt, cellKey, ROAD_FILE_ZOOM, RoadFile, RoadFileWriter } from '../src/lib/osm-roads/file'
import { encodeRoadTile, Writer, type RoadNode, type RoadWay, type TagList } from '../src/lib/osm-roads/format'
import { RING_FILTERS, relationRings, ringOf, type AreaRelation } from '../src/lib/osm-roads/rings'
import { isArea, ROAD_FILTERS, roadReach, touches, type Box } from '../src/lib/osm-roads/select'
import { roadNodeTags, roadWayTags } from '../src/lib/osm-roads/tags'

const { values: args } = parseArgs({
  options: {
    pbf: { type: 'string', multiple: true, default: [process.env.OSM_PBF_FILE || '/data/region.osm.pbf'] },
    out: { type: 'string', default: process.env.OSM_ROADS_FILE || '/data/osm-roads.osmr' },
    /** osmium's store of node positions. `sparse_file_array,<path>` uses disk instead. */
    index: { type: 'string', default: process.env.OSM_ROADS_INDEX || 'sparse_mmap_array' },
    /** When the data was current, for an extract that no longer says, such as a merged one. */
    date: { type: 'string' },
  },
})

const BUCKET_ZOOM = 7
const PER_BUCKET = 2 ** (ROAD_FILE_ZOOM - BUCKET_ZOOM)
const FLUSH_BYTES = 256 * 1024

const started = performance.now()
const log = (message: string) =>
  console.log(`[osm-roads] ${((performance.now() - started) / 1000).toFixed(0)}s ${message}`)

/** OPL writes awkward characters as %hex%. */
const unescape = (text: string) =>
  text.includes('%') ? text.replace(/%([0-9a-f]+)%/g, (_, hex) => String.fromCodePoint(parseInt(hex, 16))) : text

function parseTags(field: string): Record<string, string> {
  const tags: Record<string, string> = {}
  if (!field) return tags
  for (const pair of field.split(',')) {
    const at = pair.indexOf('=')
    tags[unescape(pair.slice(0, at))] = unescape(pair.slice(at + 1))
  }
  return tags
}

/** Degrees with up to seven decimals, as whole 1e-7 degrees. */
const e7 = (text: string) => Math.round(Number(text) * 1e7)

/** Tag lists seen before, so that each is held once. */
class TagSets {
  readonly lists: TagList[] = []
  private known = new Map<string, number>()

  add(list: TagList): number {
    const key = JSON.stringify(list)
    let at = this.known.get(key)
    if (at === undefined) {
      at = this.lists.push(list) - 1
      this.known.set(key, at)
    }
    return at
  }
}

/** Tagged nodes by id. They arrive in ascending order. */
class TaggedNodes {
  private ids = new Float64Array(1 << 20)
  private sets = new Uint32Array(1 << 20)
  count = 0

  add(id: number, set: number) {
    if (this.count && this.ids[this.count - 1] >= id) throw new Error('the extract is not sorted by id')
    if (this.count === this.ids.length) {
      const [ids, sets] = [new Float64Array(this.count * 2), new Uint32Array(this.count * 2)]
      ids.set(this.ids)
      sets.set(this.sets)
      ;[this.ids, this.sets] = [ids, sets]
    }
    this.ids[this.count] = id
    this.sets[this.count++] = set
  }

  find(id: number): number {
    let [low, high] = [0, this.count]
    while (low < high) {
      const middle = (low + high) >>> 1
      if (this.ids[middle] < id) low = middle + 1
      else high = middle
    }
    return low < this.count && this.ids[low] === id ? this.sets[low] : -1
  }
}

/** Records grouped by coarse cell, compressed in chunks on disk. */
class Buckets {
  private open = new Map<number, Writer>()
  private scratch = new Writer()

  constructor(private dir: string) {
    rmSync(dir, { recursive: true, force: true })
    mkdirSync(dir, { recursive: true })
  }

  private path = (bucket: number) => join(this.dir, String(bucket))

  add(bucket: number, record: Uint8Array) {
    let writer = this.open.get(bucket)
    if (!writer) this.open.set(bucket, (writer = new Writer()))
    writer.uint(record.length)
    writer.raw(record)
    if (writer.length > FLUSH_BYTES) this.flush(bucket, writer)
  }

  private flush(bucket: number, writer: Writer) {
    const packed = Bun.zstdCompressSync(writer.done(), { level: 1 })
    this.scratch.clear()
    this.scratch.uint(packed.length)
    this.scratch.raw(packed)
    appendFileSync(this.path(bucket), this.scratch.done())
    writer.clear()
  }

  finish(): number[] {
    for (const [bucket, writer] of this.open) if (writer.length) this.flush(bucket, writer)
    return [...this.open.keys()].sort((a, b) => a - b)
  }

  *records(bucket: number): Generator<Uint8Array> {
    const packed = new Reader(readFileSync(this.path(bucket)))
    while (!packed.ended) {
      const chunk = new Reader(Bun.zstdDecompressSync(packed.take(packed.uint())))
      while (!chunk.ended) yield chunk.take(chunk.uint())
    }
  }

  drop(bucket: number) {
    rmSync(this.path(bucket), { force: true })
  }

  remove() {
    rmSync(this.dir, { recursive: true, force: true })
  }
}

class Reader {
  private at = 0
  constructor(private bytes: Uint8Array) {}

  get ended() {
    return this.at >= this.bytes.length
  }

  uint(): number {
    let [value, scale] = [0, 1]
    for (;;) {
      const byte = this.bytes[this.at++]
      value += (byte & 0x7f) * scale
      if (byte < 0x80) return value
      scale *= 0x80
    }
  }

  sint(): number {
    const raw = this.uint()
    return raw % 2 ? -(raw + 1) / 2 : raw / 2
  }

  rest(): Uint8Array {
    return this.bytes.subarray(this.at)
  }

  take(length: number): Uint8Array {
    this.at += length
    return this.bytes.subarray(this.at - length, this.at)
  }
}

interface Record_ {
  id: number
  area: boolean
  refs: number[]
  lng: number[]
  lat: number[]
  /** Tag list of each node, or -1. */
  marks: number[]
  tags: TagList
}

const [utf8, text] = [new TextEncoder(), new TextDecoder()]
const record = new Writer()

function pack(way: Record_): Uint8Array {
  record.clear()
  record.uint(way.id)
  record.uint(way.area ? 1 : 0)
  record.uint(way.refs.length)
  let [id, lng, lat] = [0, 0, 0]
  for (let i = 0; i < way.refs.length; i++) {
    record.sint(way.refs[i] - id)
    record.sint(way.lng[i] - lng)
    record.sint(way.lat[i] - lat)
    record.uint(way.marks[i] + 1)
    ;[id, lng, lat] = [way.refs[i], way.lng[i], way.lat[i]]
  }
  record.raw(utf8.encode(JSON.stringify(way.tags)))
  return record.done()
}

function unpack(bytes: Uint8Array): Omit<Record_, 'tags'> & { tags: () => TagList } {
  const from = new Reader(bytes)
  const [id, area] = [from.uint(), from.uint() === 1]
  const [refs, lng, lat, marks]: number[][] = [[], [], [], []]
  let [ref, x, y] = [0, 0, 0]
  for (let left = from.uint(); left > 0; left--) {
    refs.push((ref += from.sint()))
    lng.push((x += from.sint()))
    lat.push((y += from.sint()))
    marks.push(from.uint() - 1)
  }
  return { id, area, refs, lng, lat, marks, tags: () => JSON.parse(text.decode(from.rest())) }
}

/** The span of cells a road's bounding box covers. */
function span(lng: number[], lat: number[]) {
  let [west, east, south, north] = [Infinity, -Infinity, Infinity, -Infinity]
  for (const value of lng) [west, east] = [Math.min(west, value), Math.max(east, value)]
  for (const value of lat) [south, north] = [Math.min(south, value), Math.max(north, value)]
  const [x0, y0] = cellAt(west / 1e7, north / 1e7)
  const [x1, y1] = cellAt(east / 1e7, south / 1e7)
  return { x0, y0, x1, y1 }
}

const SIDE = 2 ** ROAD_FILE_ZOOM
const edgeLng = (x: number) => (x / SIDE) * 3.6e9 - 1.8e9
const edgeLat = (y: number) => ((Math.atan(Math.sinh(Math.PI * (1 - (2 * y) / SIDE))) * 180) / Math.PI) * 1e7
/** The cell, a hair larger so that rounding never leaves a road out. */
const cellBox = (x: number, y: number): Box => [edgeLng(x) - 100, edgeLat(y + 1) - 100, edgeLng(x + 1) + 100, edgeLat(y) + 100]

async function* lines(stream: ReadableStream<Uint8Array>): AsyncGenerator<string[]> {
  const decoder = new TextDecoder()
  let rest = ''
  for await (const chunk of stream) {
    const parts = (rest + decoder.decode(chunk, { stream: true })).split('\n')
    rest = parts.pop()!
    yield parts
  }
  if (rest) yield [rest]
}

async function osmDate(pbf: string): Promise<string | null> {
  for (const key of ['header.option.osmosis_replication_timestamp', 'header.option.timestamp']) {
    const run = Bun.spawnSync(['osmium', 'fileinfo', '-g', key, pbf])
    const value = run.stdout.toString().trim()
    if (run.exitCode === 0 && value) return value
  }
  return null
}

/** The lots and platforms of an extract that are mapped as relations. */
async function readRelations(pbf: string): Promise<AreaRelation[]> {
  const run = Bun.spawn(
    ['osmium', 'tags-filter', '--no-progress', '-R', '-f', 'opl,add_metadata=false', '-o', '-', pbf, ...RING_FILTERS],
    { stdout: 'pipe', stderr: 'inherit' },
  )
  const out: AreaRelation[] = []
  for await (const batch of lines(run.stdout)) {
    for (const line of batch) {
      if (line[0] !== 'r') continue
      const fields = line.split(' ')
      const field = (name: string) => fields.find((text) => text[0] === name)?.slice(1) ?? ''
      const tags = parseTags(field('T'))
      if (!ringOf(tags)) continue
      const members = field('M').split(',').filter((member) => member[0] === 'w').map((member) => {
        const at = member.indexOf('@')
        return { way: Number(member.slice(1, at)), inner: member.slice(at + 1) === 'inner' }
      })
      out.push({ id: Number(fields[0].slice(1)), tags, members })
    }
  }
  if ((await run.exited) !== 0) throw new Error(`osmium tags-filter failed (${run.signalCode ?? run.exitCode})`)
  return out
}

/** Sorts the roads of one extract into buckets. */
async function readRoads(pbf: string, index: string, buckets: Buckets, sets: TagSets): Promise<number> {
  // A store on disk belongs to one extract: what the one before left in it loses positions.
  const comma = index.indexOf(',')
  if (comma > 0) rmSync(index.slice(comma + 1), { force: true })
  const relations = await readRelations(pbf)
  // Their ways, most of which are no road by themselves, until all are read.
  const parts = new Map<number, Record_ | null>(relations.flatMap(({ members }) => members.map(({ way }) => [way, null])))
  const filter = Bun.spawn(
    [
      'osmium', 'tags-filter', '--no-progress', '-f', 'pbf,pbf_compression=none', '-o', '-', pbf,
      'n/amenity=waste_disposal', ...ROAD_FILTERS, ...RING_FILTERS,
    ],
    { stdout: 'pipe', stderr: 'inherit' },
  )
  const locate = Bun.spawn(
    [
      'osmium', 'add-locations-to-ways', '--no-progress', '--ignore-missing-nodes', '-i', index, '-F', 'pbf',
      '-f', 'opl,add_metadata=false,locations_on_ways=true', '-o', '-', '-',
    ],
    { stdin: filter.stdout, stdout: 'pipe', stderr: 'inherit' },
  )

  const tagged = new TaggedNodes()
  let [ways, missing] = [0, 0]
  const store = (way: Record_) => {
    const packed = pack(way)
    const { x0, y0, x1, y1 } = span(way.lng, way.lat)
    for (let x = Math.floor(x0 / PER_BUCKET); x <= Math.floor(x1 / PER_BUCKET); x++) {
      for (let y = Math.floor(y0 / PER_BUCKET); y <= Math.floor(y1 / PER_BUCKET); y++) {
        buckets.add(x * 2 ** BUCKET_ZOOM + y, packed)
      }
    }
  }
  for await (const batch of lines(locate.stdout)) {
    for (const line of batch) {
      const fields = line.split(' ')
      const id = Number(fields[0].slice(1))
      const tags = parseTags(fields.find((field) => field[0] === 'T')?.slice(1) ?? '')
      if (line[0] === 'n') {
        const kept = roadNodeTags(tags)
        if (!kept.length) continue
        const mark = sets.add(kept)
        tagged.add(id, mark)
        if (tags.amenity === 'waste_disposal') {
          const x = fields.find((field) => field.startsWith('x'))?.slice(1)
          const y = fields.find((field) => field.startsWith('y'))?.slice(1)
          // One reference identifies a standalone node in the temporary buckets.
          if (x && y) store({ id, area: false, refs: [id], lng: [e7(x)], lat: [e7(y)], marks: [mark], tags: [] })
        }
      } else if (line[0] === 'w') {
        const list = fields.find((field) => field[0] === 'N')?.slice(1)
        if (!list) continue
        const way: Record_ = { id, area: false, refs: [], lng: [], lat: [], marks: [], tags: [] }
        const points = list.split(',')
        for (const point of points) {
          const [x, y] = [point.indexOf('x'), point.indexOf('y')]
          // A node outside the extract has no position.
          if (x < 0 || y <= x + 1) {
            missing++
            continue
          }
          const ref = Number(point.slice(1, x))
          way.refs.push(ref)
          way.lng.push(e7(point.slice(x + 1, y)))
          way.lat.push(e7(point.slice(y + 1)))
          way.marks.push(tagged.find(ref))
        }
        if (parts.has(id) && way.refs.length === points.length) parts.set(id, way)
        const closed = points.length > 2 && way.refs.length > 2 && way.refs[0] === way.refs.at(-1)
        if (way.refs.length < 2 || !roadReach(tags, closed)) continue
        store({ ...way, area: isArea(tags, closed), tags: roadWayTags(tags) })
        if (++ways % 5_000_000 === 0) log(`${ways} roads read`)
      }
    }
  }
  // When the second fails the first does too, for want of a reader.
  for (const [name, run] of [['add-locations-to-ways', locate], ['tags-filter', filter]] as const) {
    if ((await run.exited) !== 0) throw new Error(`osmium ${name} failed (${run.signalCode ?? run.exitCode})`)
  }
  let [whole, rings] = [0, 0]
  for (const relation of relations) {
    const found = relationRings(relation, (way) => parts.get(way)?.refs)
    if (found.length) whole++
    const places = new Map<number, [lng: number, lat: number, mark: number]>()
    if (found.length) {
      for (const { way } of relation.members) {
        const { refs, lng, lat, marks } = parts.get(way)!
        refs.forEach((ref, i) => places.set(ref, [lng[i], lat[i], marks[i]]))
      }
    }
    for (const { id, nodes, tags } of found) {
      const at = nodes.map((node) => places.get(node)!)
      store({ id, area: true, refs: nodes, lng: at.map((p) => p[0]), lat: at.map((p) => p[1]), marks: at.map((p) => p[2]), tags })
      rings++
    }
  }
  log(`${pbf}: ${rings} outlines of ${whole} lots and platforms mapped as relations, ${relations.length - whole} left out as incomplete`)
  log(`${pbf}: ${ways} roads, ${tagged.count} marked nodes, ${missing} positions missing`)
  return ways + rings
}

async function main() {
  const { pbf: extracts, out, index } = args
  for (const pbf of extracts) if (!existsSync(pbf)) throw new Error(`${pbf} not found`)
  // Roads are only as current as the oldest extract.
  const dates = await Promise.all(extracts.map(osmDate))
  const date = args.date ?? (dates.includes(null) ? null : dates.sort()[0])
  log(`reading ${extracts.join(', ')}, OSM data of ${date ?? 'unknown date'}`)

  const buckets = new Buckets(`${out}.tmp`)
  const next = `${out}.next`
  try {
    const sets = new TagSets()
    let ways = 0
    for (const pbf of extracts) ways += await readRoads(pbf, index, buckets, sets)
    if (!ways) throw new Error('no roads in the extract')

    const file = await RoadFileWriter.create(next)
    let largest = 0
    // Cells are keyed by column first, so the buckets of one column go together.
    const columns = Map.groupBy(buckets.finish(), (bucket) => Math.floor(bucket / 2 ** BUCKET_ZOOM))
    for (const column of [...columns.values()]) {
      const cells: { key: number; tile: Uint8Array }[] = []
      for (const bucket of column) {
        cells.push(...cutBucket(bucket, buckets, sets))
        buckets.drop(bucket)
      }
      cells.sort((a, b) => a.key - b.key)
      for (const { key, tile } of cells) {
        largest = Math.max(largest, tile.length)
        await file.add(key, tile)
      }
    }
    await file.finish({
      zoom: ROAD_FILE_ZOOM,
      osmDate: date,
      builtAt: new Date().toISOString(),
      ways,
      attribution: '© OpenStreetMap contributors',
      licence: 'ODbL-1.0',
    })
    // Read it back before it replaces a good one.
    await (await RoadFile.open(next)).close()
    renameSync(next, out)
    log(`${file.cells} cells, ${(file.size / 1e6).toFixed(1)} MB, largest cell ${(largest / 1e6).toFixed(2)} MB before compression: ${out}`)
  } finally {
    buckets.remove()
    rmSync(next, { force: true })
  }
}

function* cutBucket(bucket: number, buckets: Buckets, sets: TagSets): Generator<{ key: number; tile: Uint8Array }> {
  const [column, row] = [Math.floor(bucket / 2 ** BUCKET_ZOOM), bucket % 2 ** BUCKET_ZOOM]
  const inside = (x: number, y: number) => Math.floor(x / PER_BUCKET) === column && Math.floor(y / PER_BUCKET) === row
  const cells = new Map<number, Uint8Array[]>()
  const seen = new Set<number>()
  for (const bytes of buckets.records(bucket)) {
    const way = unpack(bytes)
    // OSM nodes and ways have independent id spaces.
    const keyId = way.refs.length === 1 ? -way.id : way.id
    if (seen.has(keyId)) continue
    seen.add(keyId)
    const { x0, y0, x1, y1 } = span(way.lng, way.lat)
    const one = x0 === x1 && y0 === y1
    for (let x = x0; x <= x1; x++) {
      for (let y = y0; y <= y1; y++) {
        if (!inside(x, y) || !(one || touches(way.lng, way.lat, way.area, cellBox(x, y)))) continue
        const key = cellKey(x, y)
        const held = cells.get(key)
        if (held) held.push(bytes)
        else cells.set(key, [bytes])
      }
    }
  }
  for (const [key, records] of cells) {
    const nodes = new Map<number, RoadNode>()
    const ways: RoadWay[] = []
    for (const bytes of records) {
      const way = unpack(bytes)
      way.refs.forEach((id, i) => {
        if (!nodes.has(id)) nodes.set(id, { id, lat: way.lat[i], lng: way.lng[i], tags: sets.lists[way.marks[i]] ?? [] })
      })
      if (way.refs.length > 1) ways.push({ id: way.id, nodes: way.refs, tags: way.tags() })
    }
    const [x, y] = [Math.floor(key / SIDE), key % SIDE]
    yield { key, tile: encodeRoadTile({ z: ROAD_FILE_ZOOM, x, y, margin: 0, fastMargin: 0, nodes: [...nodes.values()], ways }) }
  }
}

await main()
