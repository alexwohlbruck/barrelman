/**
 * The terrain round an interchange, fitted to its roads.
 *
 * Elevation tiles show bare ground smoothed over some metres, and a map draws
 * them on a grid far coarser than their pixels: ground stands over a road in a
 * cut, and runs from bank to bank under a bridge. Here the grid a map draws is
 * moved, as little as it takes, until it lies just under every road on the
 * ground and clear of every deck.
 *
 * Each zoom is fitted on the grid drawn from it, four pixels a cell, and the
 * change is spread over the pixels between.
 */
import type { LngLat, RoadHeights } from './index'

/** Pixels of an elevation tile, per side, and per cell of the drawn grid. */
export const TILE = 512
const CELL = 4
/** Metres the ground lies under a road on it, at least and at most. */
const UNDER = [0.05, 0.4]
/** Metres it stays under a road on a bridge. */
const CLEAR = 1.2
/** Metres beside a road that are cut with it, for its verge or sidewalk. */
const BESIDE = 2.5
/** Metres between the places a road is held at. */
const EVERY = 3
/** Rounds in all, and the last ones, in which ground only goes down: under every road comes before up to one. */
const ROUNDS = 80
const ONLY_DOWN = 25
/** Metres a node may go past what any road beside it asks: roads that ask against each other would else drive it off. */
const PAST = 1.5
/** A node moved by less is left as it is, in metres. */
const LEAST = 0.02

export type World = readonly [x: number, y: number]
export const toWorld = ([lng, lat]: LngLat): World => {
  const s = Math.sin((lat * Math.PI) / 180)
  return [lng / 360 + 0.5, 0.5 - Math.log((1 + s) / (1 - s)) / (4 * Math.PI)]
}

/** How far each node of the drawn grid moves, by `column/row` of the whole world's grid at `zoom`. */
export interface Grading {
  zoom: number
  moved: Map<string, number>
}

/**
 * The ground between the pixels of `zoom`'s elevation tiles, for `gradeTerrain`:
 * `pixel` reads one by its column and row of the whole world, each standing for
 * its middle.
 */
export function between(pixel: (column: number, row: number) => number, zoom: number): (at: World) => number {
  const width = 2 ** zoom * TILE
  return ([wx, wy]) => {
    const [x, y] = [wx * width - 0.5, wy * width - 0.5]
    const [c, r] = [Math.floor(x), Math.floor(y)]
    const [u, v] = [x - c, y - r]
    return (1 - v) * ((1 - u) * pixel(c, r) + u * pixel(c + 1, r)) + v * ((1 - u) * pixel(c, r + 1) + u * pixel(c + 1, r + 1))
  }
}

interface Held { nodes: number[]; shares: number[]; most: number; least: number }

export function gradeTerrain(roads: readonly RoadHeights[], ground: (at: World) => number, zoom: number): Grading {
  const cells = (2 ** zoom * TILE) / CELL
  const index = new Map<string, number>()
  const keys: string[] = []
  const height: number[] = []
  const node = (column: number, row: number) => {
    const key = `${column}/${row}`
    let i = index.get(key)
    if (i === undefined) {
      index.set(key, (i = keys.length))
      keys.push(key)
      height.push(ground([column / cells, row / cells]))
    }
    return i
  }
  const held: Held[] = []
  const hold = (at: World, most: number, least: number) => {
    const [x, y] = [at[0] * cells, at[1] * cells]
    const [c, r] = [Math.floor(x), Math.floor(y)]
    const [u, v] = [x - c, y - r]
    // Cells are cut along their northwest-southeast diagonal, as the map draws them.
    held.push(u >= v
      ? { nodes: [node(c, r), node(c + 1, r), node(c + 1, r + 1)], shares: [1 - u, u - v, v], most, least }
      : { nodes: [node(c, r), node(c, r + 1), node(c + 1, r + 1)], shares: [1 - v, v - u, u], most, least })
  }
  for (const { points, half, bridge } of [...roads].sort((a, b) => a.way - b.way)) {
    for (let i = 1; i < points.length; i++) {
      const [a, b] = [points[i - 1], points[i]]
      const [mx, my] = [Math.cos((a[1] * Math.PI) / 180) * 111_320, 111_132]
      const [dx, dy] = [(b[0] - a[0]) * mx, (b[1] - a[1]) * my]
      const run = Math.hypot(dx, dy)
      if (run < 0.01) continue
      const parts = Math.ceil(run / EVERY)
      for (let k = 0; k <= parts; k++) {
        const t = k / parts
        const h = a[2] + (b[2] - a[2]) * t
        for (const aside of [-half - BESIDE, -half, 0, half, half + BESIDE]) {
          const at = toWorld([a[0] + (b[0] - a[0]) * t - ((dy / run) * aside) / mx, a[1] + (b[1] - a[1]) * t + ((dx / run) * aside) / my])
          const on = Math.abs(aside) <= half
          if (bridge) on && hold(at, h - CLEAR, -Infinity)
          else hold(at, h - UNDER[0], on ? h - UNDER[1] : -Infinity)
        }
      }
    }
  }
  const before = height.slice()
  const [lowest, highest] = [before.slice(), before.slice()]
  for (const { nodes, most, least } of held)
    for (const i of nodes) {
      lowest[i] = Math.min(lowest[i], most - PAST)
      highest[i] = Math.max(highest[i], least + PAST)
    }
  for (let round = 0; round < ROUNDS; round++) {
    let most = 0
    for (const { nodes, shares, most: top, least } of held) {
      const h = height[nodes[0]] * shares[0] + height[nodes[1]] * shares[1] + height[nodes[2]] * shares[2]
      const by = h > top ? top - h : h < least && round < ROUNDS - ONLY_DOWN ? least - h : 0
      if (!by) continue
      most = Math.max(most, Math.abs(by))
      const all = shares[0] ** 2 + shares[1] ** 2 + shares[2] ** 2
      for (let i = 0; i < 3; i++) height[nodes[i]] = Math.min(highest[nodes[i]], Math.max(lowest[nodes[i]], height[nodes[i]] + (by * shares[i]) / all))
    }
    if (most < 0.01 && round >= ROUNDS - ONLY_DOWN) break
    if (most < 0.01) round = ROUNDS - ONLY_DOWN - 1
  }
  const moved = new Map<string, number>()
  keys.forEach((key, i) => { if (Math.abs(height[i] - before[i]) >= LEAST) moved.set(key, height[i] - before[i]) })
  return { zoom, moved }
}

/** The tiles a grading changes, as `x/y`. */
export function gradedTiles({ zoom, moved }: Grading): string[] {
  const out = new Set<string>()
  const per = TILE / CELL
  const last = 2 ** zoom - 1
  for (const key of moved.keys()) {
    const [c, r] = key.split('/').map(Number)
    // A node moves the pixels of the four cells round it.
    for (const x of [c - 1, c]) for (const y of [r - 1, r]) out.add(`${Math.min(last, Math.floor(x / per))}/${Math.min(last, Math.floor(y / per))}`)
  }
  return [...out].sort()
}

/** RGBA pixels of an elevation tile, to 1/256 m. */
export function encodeTerrarium(heights: Float32Array): Uint8ClampedArray {
  const out = new Uint8ClampedArray(heights.length * 4)
  heights.forEach((h, i) => {
    const v = Math.round((h + 32768) * 256)
    out.set([(v >> 16) & 255, (v >> 8) & 255, v & 255, 255], i * 4)
  })
  return out
}

/** The nodes that move the pixels of one tile, as lists to keep. */
export function nodesOf({ moved }: Grading, x: number, y: number): { columns: number[]; rows: number[]; metres: number[] } {
  const per = TILE / CELL
  const out = { columns: [] as number[], rows: [] as number[], metres: [] as number[] }
  for (const [key, by] of moved) {
    const [c, r] = key.split('/').map(Number)
    if (c < x * per || c > (x + 1) * per || r < y * per || r > (y + 1) * per) continue
    out.columns.push(c)
    out.rows.push(r)
    out.metres.push(by)
  }
  return out
}

/** The heights of one tile, moved. `heights` is row by row, `TILE` to a side. */
export function graded({ moved }: Grading, x: number, y: number, heights: Float32Array): Float32Array {
  const out = heights.slice()
  const per = TILE / CELL
  const by = (c: number, r: number) => moved.get(`${c}/${r}`) ?? 0
  for (let r = -1; r <= per; r++)
    for (let c = -1; c <= per; c++) {
      const [col, row] = [x * per + c, y * per + r]
      const [nw, ne, sw, se] = [by(col, row), by(col + 1, row), by(col, row + 1), by(col + 1, row + 1)]
      if (!nw && !ne && !sw && !se) continue
      // A pixel stands for its middle.
      for (let j = Math.max(0, r * CELL); j < Math.min(TILE, (r + 1) * CELL); j++)
        for (let i = Math.max(0, c * CELL); i < Math.min(TILE, (c + 1) * CELL); i++) {
          const [u, v] = [(i + 0.5) / CELL - c, (j + 0.5) / CELL - r]
          out[j * TILE + i] += u >= v ? (1 - u) * nw + (u - v) * ne + v * se : (1 - v) * nw + (v - u) * sw + u * se
        }
    }
  return out
}
