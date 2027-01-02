/**
 * Surveyed roadway heights of the bridges a landmark model draws.
 *
 * A landmark dataset may send, beside a bridge's model, the profile its deck
 * was surveyed to: the line of each roadway, path and track on it with its
 * height about every 20 m (see "Roadway profiles" in the landmarks repo's
 * docs/bridge-heights.md). The model is built round those heights, so a deck
 * held to them meets it. They come before anything OSM's tags or the rules in
 * elevation.ts say: every place of the profile is a pin of the way it is on.
 */
import type { Deck } from './build'
import { terrainHeight } from './datum'
import { beside, mercator, metresPerUnit, type Kind, type Point, type Way } from './profile'

export type Surveyed = {
  kind: Kind
  layer: number
  /** The OSM ways it was surveyed along. */
  ways: number[]
  /** Longitude, latitude, and metres in the terrain's datum. */
  line: Array<[number, number, number]>
}

/** What heights may be measured from, as a dataset names it. EGM96 is converted; NAVD88 is the terrain's own in the US. */
const DATUMS = new Set(['NAVD88', 'EGM96'])
/** Farthest a way it names, and one it doesn't, may lie from a profile and be on it, in metres. OSM renumbers ways, and redraws them a little. */
const NAMED = 6
const UNNAMED = 2.5
/** Share of an unnamed way that must lie along the profile. */
const ALONG = 0.8
/** Metres between the places a way is pinned at. */
const EVERY = 20
/** Metres from an end on the ground within which nothing is pinned: there the deck meets the terrain as the map draws it, whatever centimetres the survey is off it. */
const LANDING = 12
/** Lowest and highest a road runs, in metres: beyond, a file is broken. */
const RANGE = [-430, 6000]

const KINDS = new Set(['road', 'path', 'rail'])

/** The profiles in a dataset's file, or why it cannot be used. */
export function readSurveyed(file: any): Surveyed[] | { skip: string } {
  if (!DATUMS.has(file?.datum)) return { skip: `unknown datum ${JSON.stringify(file?.datum)}` }
  if (!Array.isArray(file.roadways)) return { skip: 'no roadways' }
  const out: Surveyed[] = []
  for (const r of file.roadways) {
    const sound = KINDS.has(r?.kind) && Number.isInteger(r.layer) && Math.abs(r.layer) <= 20 && Array.isArray(r.ways) && r.ways.every((w: unknown) => Number.isSafeInteger(w)) &&
      Array.isArray(r.line) && r.line.length >= 2 && r.line.every((p: unknown) => Array.isArray(p) && p.length === 3 && p.every(Number.isFinite) &&
        Math.abs(p[0]) <= 180 && Math.abs(p[1]) <= 85 && p[2] > RANGE[0] && p[2] < RANGE[1])
    if (!sound) return { skip: 'a roadway is malformed' }
    const line = r.line.map(([lng, lat, h]: number[]) => [lng, lat, file.datum === 'EGM96' ? terrainHeight(h, lng, lat) : h])
    out.push({ kind: r.kind, layer: r.layer, ways: r.ways, line })
  }
  return out
}

type Laid = Surveyed & { points: Point[]; box: [number, number, number, number] }

const heightOn = (s: Laid, p: Point, reach: number): number | null => {
  const m = metresPerUnit(p[1])
  const pad = reach / m
  if (p[0] < s.box[0] - pad || p[1] < s.box[1] - pad || p[0] > s.box[2] + pad || p[1] > s.box[3] + pad) return null
  const near = beside(s.points, p)
  // Past its ends a profile says nothing, but for a hair of rounding.
  const end = Math.min(...[s.points[0], s.points[s.points.length - 1]].map(q => Math.hypot(q[0] - p[0], q[1] - p[1]) * m))
  if (near.distance > reach || (!near.alongside && end > 1)) return null
  const [a, b] = [s.line[near.segment - 1][2], s.line[near.segment][2]]
  return a + (b - a) * near.t
}

/** A way's own vertices, and places between them so that none is more than EVERY apart. */
function places(points: Point[]): Array<{ point: Point; own: boolean; at: number }> {
  const out = [{ point: points[0], own: true, at: 0 }]
  let run = 0
  for (let i = 1; i < points.length; i++) {
    const [a, b] = [points[i - 1], points[i]]
    const length = Math.hypot(b[0] - a[0], b[1] - a[1]) * metresPerUnit(a[1])
    const n = Math.max(1, Math.ceil(length / EVERY))
    for (let k = 1; k <= n; k++)
      out.push({ point: k === n ? b : [a[0] + ((b[0] - a[0]) * k) / n, a[1] + ((b[1] - a[1]) * k) / n], own: k === n, at: run + (length * k) / n })
    run += length
  }
  return out
}

/**
 * The ways with those on a surveyed roadway pinned to it, in place of any
 * `ele` tagged where it was surveyed; one past the survey still holds.
 * Vertices are added between a way's own to pin. `landed`
 * holds the ends that meet the ground, as `DeckInput.onGround` does.
 */
export function surveyedWays(ways: Way[], surveyed: Surveyed[], landed: Set<string> = new Set()): Way[] {
  if (!surveyed.length) return ways
  const laid: Laid[] = surveyed.map(s => {
    const points = s.line.map(([lng, lat]) => mercator(lng, lat))
    const [xs, ys] = [points.map(p => p[0]), points.map(p => p[1])]
    return { ...s, points, box: [Math.min(...xs), Math.min(...ys), Math.max(...xs), Math.max(...ys)] }
  })
  return ways.map(way => {
    const spots = places(way.points)
    const total = spots[spots.length - 1].at
    const read = (s: Laid, reach: number) => spots.map(({ point }) => heightOn(s, point, reach))
    const count = (heights: Array<number | null>) => heights.filter(h => h !== null).length
    const named = laid.filter(s => s.kind === way.kind && s.ways.includes(way.id)).map(s => read(s, NAMED))
    const heights = named.length ? named : laid.filter(s => s.kind === way.kind && Math.max(1, s.layer) === way.layer)
      .map(s => read(s, UNNAMED)).filter(h => count(h) >= Math.max(2, ALONG * spots.length))
    // A long way may run over several models, each surveyed for itself: the one with most of it first, the others where it says nothing.
    const ranked = heights.sort((a, b) => count(b) - count(a))
    const known = spots.map((_, i) => ranked.find(h => h[i] !== null)?.[i] ?? null)
    if (!count(known)) return way
    const free = [landed.has(way.points[0].join(',')) ? LANDING : 0, landed.has(way.points[way.points.length - 1].join(',')) ? total - LANDING : total]
    const under = way.pins?.some(p => p.under)
    const points: Point[] = []
    const pins: NonNullable<Way['pins']> = []
    let vertex = -1
    spots.forEach(({ point, own, at }, i) => {
      const height = at >= free[0] && at <= free[1] ? known[i] : null
      if (own) vertex++
      if (height === null && !own) return
      const tagged = own && height === null ? way.pins?.find(p => p.vertex === vertex) : undefined
      if (tagged) pins.push({ ...tagged, vertex: points.length })
      if (height !== null) pins.push({ vertex: points.length, height, surveyed: true, ...(under ? { under } : {}) })
      points.push(point)
    })
    return pins.some(p => p.surveyed) ? { ...way, points, pins } : way
  })
}

/** The bounds of a profile in degrees: west, south, east, north. */
export function surveyedBounds(s: Surveyed): [number, number, number, number] {
  const [xs, ys] = [s.line.map(p => p[0]), s.line.map(p => p[1])]
  return [Math.min(...xs), Math.min(...ys), Math.max(...xs), Math.max(...ys)]
}

/** Farthest a built deck may lie from its survey, up or down and sideways, in metres. */
export const OFF = { height: 0.5, side: 1 }
/** Metres from a deck's end on the ground within which its height is not compared: it eases onto the terrain there. */
const EASED = 40

export type Off = { ways: number[]; lng: number; lat: number; height: number; side: number }

/**
 * The places, at each point of a surveyed roadway, where the deck built on it stands off the survey by more than OFF allows. A deck is matched
 * by its ways; `read` counts the places compared, so that nothing found and
 * nothing looked at can be told apart.
 */
export function offSurvey(decks: Array<Pick<Deck, 'ways' | 'kind' | 'points' | 'heights' | 'grounded' | 'length'>>, surveyed: Surveyed[]): { read: number; off: Off[] } {
  const found = { read: 0, off: [] as Off[] }
  for (const s of surveyed) {
    const on = decks.filter(d => d.kind === s.kind && d.ways.some(w => s.ways.includes(w)))
    if (!on.length) continue
    for (const [lng, lat, want] of s.line) {
      const point = mercator(lng, lat)
      const near = on.map(d => ({ d, ...beside(d.points, point) })).filter(b => b.alongside).sort((a, b) => a.distance - b.distance)[0]
      if (!near) continue
      const { d, segment, t } = near
      const run = ((segment - 1 + t) / (d.points.length - 1)) * d.length
      if ((d.grounded[0] && run < EASED) || (d.grounded[1] && d.length - run < EASED)) continue
      const height = d.heights[segment - 1] + (d.heights[segment] - d.heights[segment - 1]) * t - want
      found.read++
      if (Math.abs(height) > OFF.height || near.distance > OFF.side) found.off.push({ ways: s.ways, lng, lat, height, side: near.distance })
    }
  }
  return found
}
