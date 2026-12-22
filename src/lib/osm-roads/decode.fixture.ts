/** A reader for `osm_roads` tiles, written from the format's documentation, for tests. */
export function decodeRoadTile(bytes: Uint8Array) {
  let at = 0
  const uint = () => {
    let value = 0
    let scale = 1
    for (;;) {
      const byte = bytes[at++]
      value += (byte & 0x7f) * scale
      if (byte < 0x80) return value
      scale *= 0x80
    }
  }
  const sint = () => {
    const raw = uint()
    return raw % 2 ? -(raw + 1) / 2 : raw / 2
  }
  const list = <T>(read: () => T): T[] => Array.from({ length: uint() }, read)

  const magic = new TextDecoder().decode(bytes.subarray(0, 4))
  at = 4
  const version = bytes[at++]
  const headerEnd = uint() + at
  const [z, x, y, margin, fastMargin] = [uint(), uint(), uint(), uint(), uint()]
  at = headerEnd
  const strings = list(() => {
    const length = uint()
    at += length
    return new TextDecoder().decode(bytes.subarray(at - length, at))
  })
  const tags = () => Object.fromEntries(list(() => [strings[uint()], strings[uint()]]))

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
  return { magic, version, z, x, y, margin, fastMargin, nodes, ways, end: at }
}
