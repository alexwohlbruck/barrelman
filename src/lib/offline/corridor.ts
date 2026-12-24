import type { PackageBounds } from '../../types/offline-package.types'
import { clampInt } from '../params'
import { haversineM } from './bbox'

export type LngLat = [lng: number, lat: number]

export const CORRIDOR_MAX_POINTS = 5000
export const CORRIDOR_SPACING_M = 25
export const CORRIDOR_MAX_LENGTH_M = 80_000
export const CORRIDOR_CHUNK_M = 2000

const RADIUS = { min: 250, max: 2000, fallback: 1000 }
const MAJOR_RADIUS_MAX = 5000
const MAJOR_RADIUS_DEFAULT = 2000
const DESTINATION_RADIUS = { min: 250, max: 5000, fallback: 1500 }
const METRES_PER_DEGREE = (6_371_008.8 * Math.PI) / 180

export interface CorridorParams {
  line: LngLat[]
  radius: number
  majorRadius: number
  destinationRadius: number
}

/** The request as clamped params with a thinned, clipped line, or an error message for the caller. */
export function parseCorridorParams(body: {
  line?: unknown
  radius?: unknown
  majorRadius?: unknown
  destinationRadius?: unknown
}): CorridorParams | string {
  const { line } = body
  if (!Array.isArray(line) || line.length < 2) return 'line needs at least 2 [lng, lat] points'
  if (line.length > CORRIDOR_MAX_POINTS) return `line may have at most ${CORRIDOR_MAX_POINTS} points`
  const valid = line.every(p => Array.isArray(p) && p.length >= 2
    && Number.isFinite(p[0]) && Number.isFinite(p[1])
    && Math.abs(p[0]) <= 180 && Math.abs(p[1]) <= 90)
  if (!valid) return 'line points must be [lng, lat] in range'
  const radius = clampInt(body.radius, RADIUS)!
  const majorRadius = clampInt(body.majorRadius, { min: radius, max: MAJOR_RADIUS_MAX, fallback: Math.max(radius, MAJOR_RADIUS_DEFAULT) })!
  const destinationRadius = clampInt(body.destinationRadius, DESTINATION_RADIUS)!
  const points = (line as number[][]).map(([lng, lat]): LngLat => [lng, lat])
  return { line: clipLine(thinLine(points, CORRIDOR_SPACING_M), CORRIDOR_MAX_LENGTH_M), radius, majorRadius, destinationRadius }
}

const distance = (a: LngLat, b: LngLat) => haversineM(a[0], a[1], b[0], b[1])

/** The line with points closer than `spacing` metres to the last kept one dropped; the ends always stay. */
export function thinLine(line: LngLat[], spacing: number): LngLat[] {
  if (line.length <= 2) return line
  const kept: LngLat[] = [line[0]]
  for (let i = 1; i < line.length - 1; i++) {
    if (distance(kept[kept.length - 1], line[i]) >= spacing) kept.push(line[i])
  }
  const last = line[line.length - 1]
  if (kept.length > 1 && distance(kept[kept.length - 1], last) < spacing) kept.pop()
  kept.push(last)
  return kept
}

const lerp = (a: LngLat, b: LngLat, t: number): LngLat => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t]

/** The first `length` metres of the line. */
export function clipLine(line: LngLat[], length: number): LngLat[] {
  const out: LngLat[] = [line[0]]
  let travelled = 0
  for (let i = 1; i < line.length; i++) {
    const step = distance(line[i - 1], line[i])
    if (travelled + step >= length) {
      out.push(step > 0 ? lerp(line[i - 1], line[i], (length - travelled) / step) : line[i])
      return out
    }
    travelled += step
    out.push(line[i])
  }
  return out
}

/** Consecutive pieces of about `length` metres; each starts where the previous ended. */
export function chunkLine(line: LngLat[], length: number): LngLat[][] {
  const chunks: LngLat[][] = []
  let chunk: LngLat[] = [line[0]]
  let travelled = 0
  for (let i = 1; i < line.length; i++) {
    travelled += distance(line[i - 1], line[i])
    chunk.push(line[i])
    if (travelled >= length && i < line.length - 1) {
      chunks.push(chunk)
      chunk = [line[i]]
      travelled = 0
    }
  }
  if (chunk.length > 1 || chunks.length === 0) chunks.push(chunk)
  return chunks
}

/** The points' bounding box grown by `radius` metres on every side. */
export function expandedBounds(points: LngLat[], radius: number): PackageBounds {
  let [w, s, e, n] = [Infinity, Infinity, -Infinity, -Infinity]
  for (const [lng, lat] of points) {
    w = Math.min(w, lng)
    e = Math.max(e, lng)
    s = Math.min(s, lat)
    n = Math.max(n, lat)
  }
  const dLat = radius / METRES_PER_DEGREE
  const cosLat = Math.max(0.01, Math.cos((Math.max(Math.abs(s), Math.abs(n)) * Math.PI) / 180))
  const dLng = dLat / cosLat
  return [w - dLng, Math.max(-90, s - dLat), e + dLng, Math.min(90, n + dLat)]
}

/** OSM `restriction` value as a kind: 0 for `no_*`, 1 for `only_*`, null for anything else. */
export function restrictionKind(restriction: string): 0 | 1 | null {
  if (restriction.startsWith('no_')) return 0
  if (restriction.startsWith('only_')) return 1
  return null
}
