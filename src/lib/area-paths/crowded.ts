/**
 * Whether a point lies in or beside one of a set of open spaces. The routing
 * graph joins every corner of a plaza to every other in sight, so near a big
 * one hundreds of paths are candidates for each point of a trace.
 */
import type { Space } from './bends'

/** True where the point is in one of the spaces, or within `metres` of it. */
export type Crowded = (lon: number, lat: number, metres: number) => boolean

const CELL = 0.01
const METRES_PER_DEGREE = 111_320

type Boxed = { outer: number[][]; west: number; south: number; east: number; north: number }

export function crowdedSpaces(spaces: Space[]): Crowded {
  const cells = new Map<string, Boxed[]>()
  for (const { rings } of spaces) {
    const outer = rings[0] as number[][]
    if (!outer?.length) continue
    const box: Boxed = { outer, west: Infinity, south: Infinity, east: -Infinity, north: -Infinity }
    for (const [lon, lat] of outer) {
      box.west = Math.min(box.west, lon); box.east = Math.max(box.east, lon)
      box.south = Math.min(box.south, lat); box.north = Math.max(box.north, lat)
    }
    for (let x = Math.floor(box.west / CELL); x <= Math.floor(box.east / CELL); x++)
      for (let y = Math.floor(box.south / CELL); y <= Math.floor(box.north / CELL); y++) {
        const list = cells.get(`${x},${y}`)
        if (list) list.push(box)
        else cells.set(`${x},${y}`, [box])
      }
  }

  return (lon, lat, metres) => {
    const dy = metres / METRES_PER_DEGREE, dx = dy / Math.cos((lat * Math.PI) / 180)
    for (let x = Math.floor((lon - dx) / CELL); x <= Math.floor((lon + dx) / CELL); x++)
      for (let y = Math.floor((lat - dy) / CELL); y <= Math.floor((lat + dy) / CELL); y++)
        for (const box of cells.get(`${x},${y}`) ?? []) {
          if (lon < box.west - dx || lon > box.east + dx || lat < box.south - dy || lat > box.north + dy) continue
          if (reaches(box.outer, lon, lat, dx, dy)) return true
        }
    return false
  }
}

/** Whether the point is in the ring, or nearer to it than `dx` and `dy` degrees make it. */
function reaches(ring: number[][], lon: number, lat: number, dx: number, dy: number): boolean {
  let inside = false
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
    // Measured in units of the reach, from the point.
    const ax = (ring[j][0] - lon) / dx, ay = (ring[j][1] - lat) / dy
    const bx = (ring[i][0] - lon) / dx, by = (ring[i][1] - lat) / dy
    if ((ay > 0) !== (by > 0) && ax + ((bx - ax) * -ay) / (by - ay) > 0) inside = !inside
    const ex = bx - ax, ey = by - ay, length = ex * ex + ey * ey
    const t = length ? Math.max(0, Math.min(1, -(ax * ex + ay * ey) / length)) : 0
    if ((ax + t * ex) ** 2 + (ay + t * ey) ** 2 <= 1) return true
  }
  return inside
}
