/**
 * The `osm_roads` tile format, version 1.
 *
 * Not a vector tile, because an MVT cannot carry what a street generator needs:
 * exact coordinates (an MVT snaps them to a grid that differs per tile), which
 * nodes ways share, and whole ways.
 *
 * Layout. Every number is an unsigned LEB128 varint; "signed" ones are zigzag
 * encoded first. Strings are UTF-8.
 *
 *   magic      4 bytes  "OSMR"
 *   version    1 byte   1
 *   header     length in bytes, then: z, x, y, margin, fast margin (metres)
 *   strings    count, then per string: byte length, bytes
 *   nodes      count, then per node, by ascending id:
 *                id minus the previous id, lat and lng minus the previous
 *                node's (signed, 1e-7 degrees)
 *   node tags  count, then per tagged node, ascending:
 *                node index minus the previous tagged index, tag count, (key, value)*
 *   ways       count, then per way, by ascending id:
 *                id minus the previous id,
 *                ref count, node index minus the previous ref's (signed, from 0 for each way)*,
 *                tag count, (key, value)*
 *
 * Keys and values are string indices. "Previous" starts at 0. A reader skips
 * header bytes past the fields it knows, and ignores bytes after the ways, so
 * both can grow without a new version. Bridge decks (decks.ts) follow the ways.
 */

export const OSM_ROADS_VERSION = 1
const MAGIC = [0x4f, 0x53, 0x4d, 0x52]

export type TagList = readonly (readonly [string, string])[]

export interface RoadNode {
  id: number
  /** 1e-7 degrees. */
  lat: number
  /** 1e-7 degrees. */
  lng: number
  tags: TagList
}

export interface RoadWay {
  id: number
  /** Node ids in order. */
  nodes: readonly number[]
  tags: TagList
}

export interface RoadTile {
  z: number
  x: number
  y: number
  /** Every road within this many metres of the tile is present. */
  margin: number
  /** The same for motorways, trunk roads and their links. */
  fastMargin: number
  nodes: readonly RoadNode[]
  ways: readonly RoadWay[]
}

export class Writer {
  private bytes = new Uint8Array(64 * 1024)
  private at = 0

  private reserve(extra: number) {
    if (this.at + extra <= this.bytes.length) return
    const grown = new Uint8Array(Math.max(this.bytes.length * 2, this.at + extra))
    grown.set(this.bytes.subarray(0, this.at))
    this.bytes = grown
  }

  raw(bytes: ArrayLike<number>) {
    this.reserve(bytes.length)
    this.bytes.set(bytes, this.at)
    this.at += bytes.length
  }

  /** Division rather than shifts: OSM ids do not fit in 32 bits. */
  uint(value: number) {
    this.reserve(10)
    let rest = value
    while (rest >= 0x80) {
      this.bytes[this.at++] = (rest % 0x80) | 0x80
      rest = Math.floor(rest / 0x80)
    }
    this.bytes[this.at++] = rest
  }

  sint(value: number) {
    this.uint(value < 0 ? -value * 2 - 1 : value * 2)
  }

  get length() {
    return this.at
  }

  /** Forget what was written, keeping the room. */
  clear() {
    this.at = 0
  }

  done(): Uint8Array {
    return this.bytes.slice(0, this.at)
  }
}

/** Every string used, most used first so the common indices take one byte. Ties sort by text, so equal data gives equal bytes. */
function stringTable(tagLists: Iterable<TagList>): string[] {
  const uses = new Map<string, number>()
  for (const tags of tagLists) {
    for (const pair of tags) for (const text of pair) uses.set(text, (uses.get(text) ?? 0) + 1)
  }
  return [...uses].sort(([a, m], [b, n]) => n - m || (a < b ? -1 : 1)).map(([text]) => text)
}

/**
 * Encode a tile. References to nodes that are not in `nodes` are dropped (an
 * extract can lack them at its edge), and so is a way left with fewer than two.
 */
export function encodeRoadTile(tile: RoadTile): Uint8Array {
  const nodes = [...tile.nodes].sort((a, b) => a.id - b.id)
  const indexOf = new Map(nodes.map((node, index) => [node.id, index]))
  const ways = tile.ways
    .map((way) => ({ ...way, refs: way.nodes.map((id) => indexOf.get(id)).filter((i): i is number => i !== undefined) }))
    .filter((way) => way.refs.length >= 2)
    .sort((a, b) => a.id - b.id)

  const strings = stringTable([...nodes.map((n) => n.tags), ...ways.map((w) => w.tags)])
  const stringIndex = new Map(strings.map((text, index) => [text, index]))

  const out = new Writer()
  const writeTags = (tags: TagList) => {
    out.uint(tags.length)
    for (const pair of tags) for (const text of pair) out.uint(stringIndex.get(text)!)
  }

  out.raw(MAGIC)
  out.raw([OSM_ROADS_VERSION])
  const header = new Writer()
  for (const value of [tile.z, tile.x, tile.y, tile.margin, tile.fastMargin]) header.uint(value)
  const headerBytes = header.done()
  out.uint(headerBytes.length)
  out.raw(headerBytes)

  out.uint(strings.length)
  const utf8 = new TextEncoder()
  for (const text of strings) {
    const bytes = utf8.encode(text)
    out.uint(bytes.length)
    out.raw(bytes)
  }

  out.uint(nodes.length)
  let previous = { id: 0, lat: 0, lng: 0 }
  for (const node of nodes) {
    out.uint(node.id - previous.id)
    out.sint(node.lat - previous.lat)
    out.sint(node.lng - previous.lng)
    previous = node
  }

  const tagged = nodes.flatMap((node, index) => (node.tags.length ? [{ index, tags: node.tags }] : []))
  out.uint(tagged.length)
  let lastTagged = 0
  for (const { index, tags } of tagged) {
    out.uint(index - lastTagged)
    writeTags(tags)
    lastTagged = index
  }

  out.uint(ways.length)
  let lastWay = 0
  for (const way of ways) {
    out.uint(way.id - lastWay)
    lastWay = way.id
    out.uint(way.refs.length)
    let lastRef = 0
    for (const ref of way.refs) {
      out.sint(ref - lastRef)
      lastRef = ref
    }
    writeTags(way.tags)
  }
  return out.done()
}
