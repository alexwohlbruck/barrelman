/**
 * Merges the same tile of several portolan pyramids into one tile, so a map
 * can draw every feed from a single source. Layers of the same name become
 * one layer whose features each carry `_feed`, the pyramid they came from.
 * Geometry is copied byte for byte unless the inputs disagree on extent.
 */
import { fields, packed, Writer } from '../line-elevation/mvt'

export const FEED_KEY = '_feed'

export type FeedTile = { feed: string; bytes: Uint8Array }

type Layer = {
  name: string
  extent: number
  keys: string[]
  values: Uint8Array[]
  features: Uint8Array[]
}

const text = new TextDecoder()
const utf8 = new TextEncoder()

function readLayers(tile: Uint8Array): Layer[] {
  const layers: Layer[] = []
  for (const f of fields(tile)) {
    if (f.field !== 3 || !f.body) continue
    const layer: Layer = { name: '', extent: 4096, keys: [], values: [], features: [] }
    for (const g of fields(f.body)) {
      if (g.field === 1 && g.body) layer.name = text.decode(g.body)
      else if (g.field === 2 && g.body) layer.features.push(g.body)
      else if (g.field === 3 && g.body) layer.keys.push(text.decode(g.body))
      else if (g.field === 4 && g.body) layer.values.push(g.body)
      else if (g.field === 5) layer.extent = g.value
    }
    layers.push(layer)
  }
  return layers
}

const zigzag = (n: number) => (n % 2 ? -(n + 1) / 2 : n / 2)
const unzigzag = (n: number) => (n < 0 ? -2 * n - 1 : 2 * n)

/** A geometry command stream with every coordinate multiplied by `scale`, commands kept as they are. */
export function scaleGeometry(geometry: number[], scale: number): number[] {
  const out: number[] = []
  let x = 0, y = 0, sx = 0, sy = 0
  for (let i = 0; i < geometry.length;) {
    const command = geometry[i] & 7, count = geometry[i] >> 3
    out.push(geometry[i++])
    if (command === 7) continue
    for (let k = 0; k < count; k++) {
      x += zigzag(geometry[i++])
      y += zigzag(geometry[i++])
      const nx = Math.round(x * scale), ny = Math.round(y * scale)
      out.push(unzigzag(nx - sx), unzigzag(ny - sy))
      sx = nx
      sy = ny
    }
  }
  return out
}

class Table<T> {
  readonly items: T[] = []
  private index = new Map<string, number>()
  constructor(private id: (item: T) => string) {}
  add(item: T): number {
    const key = this.id(item)
    let i = this.index.get(key)
    if (i === undefined) {
      i = this.items.push(item) - 1
      this.index.set(key, i)
    }
    return i
  }
}

const bytesKey = (b: Uint8Array) => {
  let s = ''
  for (let i = 0; i < b.length; i++) s += String.fromCharCode(b[i])
  return s
}

const stringValue = (s: string) => new Writer().bytes(1, utf8.encode(s)).done()

function mergeLayer(name: string, parts: Array<{ feed: string; layer: Layer }>): Uint8Array {
  const extent = Math.max(...parts.map(p => p.layer.extent))
  const keys = new Table<string>(k => k)
  const values = new Table<Uint8Array>(bytesKey)
  const feedKey = keys.add(FEED_KEY)
  const out = new Writer().varint(15 * 8).varint(2).bytes(1, utf8.encode(name))
  for (const { feed, layer } of parts) {
    const feedValue = values.add(stringValue(feed))
    const keyAt = layer.keys.map(k => keys.add(k))
    const valueAt = layer.values.map(v => values.add(v))
    const scale = extent / layer.extent
    for (const feature of layer.features) {
      const body = new Writer()
      for (const f of fields(feature)) {
        if (f.field === 2 && f.body) {
          const tags = packed(f.body)
          const merged = new Writer()
          for (let i = 0; i + 1 < tags.length; i += 2) {
            if (layer.keys[tags[i]] === FEED_KEY) continue
            merged.varint(keyAt[tags[i]]).varint(valueAt[tags[i + 1]])
          }
          merged.varint(feedKey).varint(feedValue)
          body.bytes(2, merged.done())
        } else if (f.field === 4 && f.body && scale !== 1) {
          const geometry = new Writer()
          for (const v of scaleGeometry(packed(f.body), scale)) geometry.varint(v)
          body.bytes(4, geometry.done())
        } else {
          body.raw(feature.subarray(f.start, f.end))
        }
      }
      out.bytes(2, body.done())
    }
  }
  for (const k of keys.items) out.bytes(3, utf8.encode(k))
  for (const v of values.items) out.bytes(4, v)
  out.varint(5 * 8).varint(extent)
  return out.done()
}

/**
 * One tile holding every input's features, inputs in the order given.
 * Layers keep the order they first appear in; a layer with no features in
 * any input is dropped.
 */
export function mergeTiles(inputs: FeedTile[]): Uint8Array {
  const byName = new Map<string, Array<{ feed: string; layer: Layer }>>()
  for (const { feed, bytes } of inputs) {
    for (const layer of readLayers(bytes)) {
      if (!layer.features.length) continue
      const list = byName.get(layer.name) ?? []
      list.push({ feed, layer })
      byName.set(layer.name, list)
    }
  }
  const tile = new Writer()
  for (const [name, parts] of byName) tile.bytes(3, mergeLayer(name, parts))
  return tile.done()
}
