/**
 * The room for ships that a public record gives under a bridge, where OSM has
 * no height for its deck: `config/bridge-clearances/`, one point on each
 * bridge (see the README there for the source and what it leaves out).
 *
 * The point says which bridge, not where along it the channel lies, so a deck
 * is given the clearance over the water nearest the point. It is a least
 * height, like a seamark's (`clearanceNeeds`).
 */
import { readFileSync } from 'node:fs'
import { beside, mercator, metresPerUnit, type Point, type Way } from './profile'

/** A record of the room under a bridge: a point on it, the clearance over the water and the bridge's length, in metres. */
export type Charted = { point: Point; clearance: number; length: number }

/** The inventory's code for a bridge that lifts. */
export const LIFT = '15'
/**
 * Clearances believed, in metres. Records without one hold 0, 99 or 999, and
 * some are in feet. The highest a US road bridge leaves over a ship channel is
 * the Verrazzano-Narrows' 69.5.
 */
const BELIEVED = { least: 1, most: 69.5 }
export const trusted = (clearance: number) => clearance >= BELIEVED.least && clearance <= BELIEVED.most

/** Farthest a record's point may lie from the bridge it is of, in metres: 97 of 100 are nearer. */
const REACH = 40
/** Farthest from that bridge's line another deck of it runs, over or beside it, whatever it carries; carriageways of one road may lie REACH apart. */
const SAME_DECK = 15
/** Least cosine between two ways that run along one bridge. */
const ALONG = 0.87
/** Steepest a bridge is believed to climb from the ground at its end to a recorded clearance, as a grade. */
export const BELIEVED_GRADE = 0.08

let all: Array<Charted & { lng: number; lat: number }> | null = null

/** The records in a box in degrees: west, south, east, north. */
export function chartedIn([w, s, e, n]: [number, number, number, number]): Charted[] {
  all ??= readFileSync(new URL('../../../config/bridge-clearances/us.csv', import.meta.url), 'utf8').trim().split('\n').slice(1).map(line => {
    const [lng, lat, clearance, length] = line.split(',').map(Number)
    return { lng, lat, clearance, length, point: mercator(lng, lat) }
  })
  return all.filter(r => r.lng >= w && r.lng <= e && r.lat >= s && r.lat <= n).map(({ point, clearance, length }) => ({ point, clearance, length }))
}

/** Which records are of the bridge each way is on: its `own`, where it is the way nearest the point, or that of a way it runs along on the same bridge. */
export function chartedWays(ways: Way[], charted: Charted[]): Map<number, Array<{ record: Charted; own: boolean }>> {
  const out = new Map<number, Array<{ record: Charted; own: boolean }>>()
  for (const record of charted) {
    const reach = REACH / metresPerUnit(record.point[1])
    const near = ways.flatMap(way => {
      if (!way.points.some((p, i) => i > 0 && nearBox(way.points[i - 1], p, record.point, reach))) return []
      const { distance, segment } = beside(way.points, record.point)
      const [a, b] = [way.points[segment - 1], way.points[segment]]
      const length = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
      return distance <= REACH ? [{ way, distance, heading: [(b[0] - a[0]) / length, (b[1] - a[1]) / length] }] : []
    })
    const roads = near.filter(n => n.way.kind === 'road')
    if (!roads.length) continue
    const own = roads.reduce((a, b) => (b.distance < a.distance ? b : a))
    for (const n of near) {
      const along = Math.abs(n.heading[0] * own.heading[0] + n.heading[1] * own.heading[1]) >= ALONG
      const twin = n.way.kind === 'road' && named(n.way) && n.way.road === own.way.road
      if (n !== own && !(along && (twin || n.distance <= SAME_DECK))) continue
      out.set(n.way.id, [...(out.get(n.way.id) ?? []), { record, own: n === own }])
    }
  }
  return out
}

const named = (way: Way) => !!way.road && !way.road.endsWith('/')

const nearBox = (a: Point, b: Point, p: Point, reach: number) =>
  p[0] >= Math.min(a[0], b[0]) - reach && p[0] <= Math.max(a[0], b[0]) + reach && p[1] >= Math.min(a[1], b[1]) - reach && p[1] <= Math.max(a[1], b[1]) + reach
