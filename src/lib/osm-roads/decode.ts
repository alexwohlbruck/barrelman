import { decodeDecks } from './decks'

/** A reader for `osm_roads` tiles. See format.ts for the layout. */
export function decodeRoadTile(bytes: Uint8Array) {
  let at = 0
  const byte = () => {
    if (at >= bytes.length) throw new RangeError('road tile ends early')
    return bytes[at++]
  }
  const uint = () => {
    let value = 0
    let scale = 1
    for (;;) {
      const next = byte()
      value += (next & 0x7f) * scale
      if (next < 0x80) return value
      scale *= 0x80
    }
  }
  const sint = () => {
    const raw = uint()
    return raw % 2 ? -(raw + 1) / 2 : raw / 2
  }
  const list = <T>(read: () => T): T[] => {
    const out: T[] = []
    for (let left = uint(); left > 0; left--) out.push(read())
    return out
  }

  const text = new TextDecoder()
  const magic = text.decode(bytes.subarray(0, 4))
  if (magic !== 'OSMR') throw new RangeError('not a road tile')
  at = 4
  const version = byte()
  const headerEnd = uint() + at
  const [z, x, y, margin, fastMargin] = [uint(), uint(), uint(), uint(), uint()]
  at = headerEnd
  const strings = list(() => {
    const length = uint()
    at += length
    return text.decode(bytes.subarray(at - length, at))
  })
  const tags = () => {
    const out: Record<string, string> = {}
    for (let left = uint(); left > 0; left--) {
      const key = strings[uint()]
      out[key] = strings[uint()]
    }
    return out
  }

  let [id, lat, lng] = [0, 0, 0]
  const nodes = list(() => ({ id: (id += uint()), lat: (lat += sint()), lng: (lng += sint()), tags: {} as Record<string, string> }))
  let index = 0
  list(() => {
    index += uint()
    nodes[index].tags = tags()
  })
  let way = 0
  const ways = list(() => {
    way += uint()
    let ref = 0
    return { id: way, nodes: list(() => nodes[(ref += sint())].id), tags: tags() }
  })
  return { magic, version, z, x, y, margin, fastMargin, nodes, ways, decks: decodeDecks(bytes.subarray(at)), end: at }
}
