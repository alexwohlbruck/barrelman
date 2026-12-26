/**
 * The bridge decks at the end of an `osm_roads` tile: how high each roadway,
 * path and track on a bridge lies, for a client that raises its own streets.
 *
 * Raw OpenStreetMap has no heights, and a way over a bridge may have its next
 * node a kilometre on, so heights come as a line of their own with one every
 * few metres, and the ways it is the deck of.
 *
 * Layout, after the ways, in the numbers of format.ts:
 *
 *   tag        4 bytes  "DECK"
 *   length     of the rest in bytes, so a reader can pass over it
 *   decks      count, then per deck: length in bytes, then:
 *                kind: 0 road, 1 path, 2 rail, 3 no bridge: a road on the
 *                  ground near one, whose height is not the terrain's.
 *                  Readers pass over kinds they do not know
 *                layer (signed)
 *                flags: 1 the start lands on the ground, 2 the end does,
 *                  4 the line begins at the deck's start, 8 it runs to its end,
 *                  16 each point has edges of its own
 *                what it is in OSM, its `highway` or `railway`: byte length, bytes
 *                ways: count, ids less the previous one's (signed), along the line
 *                points: count, then latitudes, longitudes (1e-7 degrees) and
 *                  heights (centimetres above sea level, in the datum of the
 *                  terrain tiles), one list after the other
 *                edges: decimetres from the line to the deck's left and right
 *                  edge, running along it: two numbers, or with flag 16 a list
 *                  of lefts and one of rights
 *
 * Lists are signed and hold second differences: each value less twice the one
 * before, plus the one before that (0 before the first). Along a bridge these
 * are almost all one byte.
 *
 * A tile holds the part of each deck that lies near it, whose line may so start
 * or end inside the bridge (flags 4 and 8 unset).
 */
import { Writer } from './format'

export const DECK_TAG = 'DECK'
export const DECK_KINDS = ['road', 'path', 'rail'] as const
/** The kind sent for a road on the ground. */
const ON_GROUND = DECK_KINDS.length
export type DeckKind = (typeof DECK_KINDS)[number]

export interface TileDeck {
  kind: DeckKind
  layer: number
  /** Whether each end lands on the ground, else it rests on another deck. */
  grounded: readonly [boolean, boolean]
  /** Whether the line has the deck's own start and end, not cut at the margin. */
  whole: readonly [boolean, boolean]
  /** Whether it is no deck but a road on the ground, which the terrain is to meet. */
  onGround?: boolean
  /** `highway` or `railway` of its ways. */
  what: string
  ways: readonly number[]
  /** Degrees. */
  points: readonly (readonly [lng: number, lat: number])[]
  /** Metres above sea level per point. */
  heights: readonly number[]
  /** Metres to the left and right edge, one pair or one per point. */
  edges: readonly (readonly [left: number, right: number])[]
}

const FLAGS = { startGrounded: 1, endGrounded: 2, start: 4, end: 8, edges: 16 }

/** The part of a deck inside `bounds`, from the first point there to the last, with one more at each side. Null outside. */
export function deckWithin(deck: TileDeck, [w, s, e, n]: readonly [number, number, number, number]): TileDeck | null {
  // By segment, as a long one can cross a corner without a point in it: by its box, which only ever keeps more.
  const meets = (i: number) => {
    const [[ax, ay], [bx, by]] = [deck.points[i], deck.points[i + 1]]
    return Math.max(ax, bx) >= w && Math.min(ax, bx) <= e && Math.max(ay, by) >= s && Math.min(ay, by) <= n
  }
  const last = deck.points.length - 2
  let from = 0
  while (from <= last && !meets(from)) from++
  if (from > last) return null
  let to = last
  while (!meets(to)) to--
  const cut = <T>(list: readonly T[]) => list.slice(from, to + 2)
  return {
    ...deck,
    whole: [deck.whole[0] && from === 0, deck.whole[1] && to === last],
    points: cut(deck.points),
    heights: cut(deck.heights),
    edges: deck.edges.length > 1 ? cut(deck.edges) : deck.edges,
  }
}

/** The bytes to put after a tile's ways. None for no decks. */
export function encodeDecks(decks: readonly TileDeck[]): Uint8Array {
  if (!decks.length) return new Uint8Array(0)
  const list = (out: Writer, values: number[]) => {
    let [before, last] = [0, 0]
    for (const value of values) {
      out.sint(value - 2 * last + before)
      ;[before, last] = [last, value]
    }
  }
  const body = new Writer()
  body.uint(decks.length)
  for (const deck of decks) {
    const out = new Writer()
    const own = deck.edges.length > 1
    out.uint(deck.onGround ? ON_GROUND : DECK_KINDS.indexOf(deck.kind))
    out.sint(deck.layer)
    out.uint(
      (deck.grounded[0] ? FLAGS.startGrounded : 0) | (deck.grounded[1] ? FLAGS.endGrounded : 0) |
        (deck.whole[0] ? FLAGS.start : 0) | (deck.whole[1] ? FLAGS.end : 0) | (own ? FLAGS.edges : 0),
    )
    const what = new TextEncoder().encode(deck.what)
    out.uint(what.length)
    out.raw(what)
    out.uint(deck.ways.length)
    let previous = 0
    for (const id of deck.ways) {
      out.sint(id - previous)
      previous = id
    }
    out.uint(deck.points.length)
    list(out, deck.points.map((p) => Math.round(p[1] * 1e7)))
    list(out, deck.points.map((p) => Math.round(p[0] * 1e7)))
    list(out, deck.heights.map((h) => Math.round(h * 100)))
    for (const side of [0, 1] as const) list(out, deck.edges.map((edge) => Math.round(edge[side] * 10)))
    const bytes = out.done()
    body.uint(bytes.length)
    body.raw(bytes)
  }
  const bytes = body.done()
  const out = new Writer()
  out.raw(new TextEncoder().encode(DECK_TAG))
  out.uint(bytes.length)
  out.raw(bytes)
  return out.done()
}

/** The decks in the bytes after a tile's ways, passing over anything else there. */
export function decodeDecks(bytes: Uint8Array): TileDeck[] {
  let at = 0
  const uint = () => {
    let value = 0
    for (let scale = 1; ; scale *= 0x80) {
      if (at >= bytes.length) throw new RangeError('decks end early')
      const next = bytes[at++]
      value += (next & 0x7f) * scale
      if (next < 0x80) return value
    }
  }
  const sint = () => {
    const raw = uint()
    return raw % 2 ? -(raw + 1) / 2 : raw / 2
  }
  const list = (count: number) => {
    let [before, last] = [0, 0]
    return Array.from({ length: count }, () => {
      const value = sint() + 2 * last - before
      ;[before, last] = [last, value]
      return value
    })
  }
  const text = new TextDecoder()
  const decks: TileDeck[] = []
  while (at < bytes.length) {
    const tag = text.decode(bytes.subarray(at, (at += 4)))
    const after = uint() + at
    if (tag === DECK_TAG) {
      for (let left = uint(); left > 0; left--) {
        const next = uint() + at
        const number = uint()
        const kind = number === ON_GROUND ? 'road' : DECK_KINDS[number]
        const layer = sint()
        const flags = uint()
        const name = uint()
        const what = text.decode(bytes.subarray(at, (at += name)))
        let id = 0
        const ways = Array.from({ length: uint() }, () => (id += sint()))
        const count = uint()
        const [lats, lngs, heights] = [list(count), list(count), list(count)]
        const own = flags & FLAGS.edges ? count : 1
        const [lefts, rights] = [list(own), list(own)]
        const has = (flag: number) => (flags & flag) > 0
        // A kind this reader does not know is passed over.
        if (kind)
          decks.push({
            kind, layer, what, ways,
            grounded: [has(FLAGS.startGrounded), has(FLAGS.endGrounded)],
            whole: [has(FLAGS.start), has(FLAGS.end)],
            ...(number === ON_GROUND && { onGround: true }),
            points: lngs.map((lng, i) => [lng / 1e7, lats[i] / 1e7] as const),
            heights: heights.map((h) => h / 100),
            edges: lefts.map((left, i) => [left / 10, rights[i] / 10] as const),
          })
        at = next
      }
    }
    at = after
  }
  return decks
}
