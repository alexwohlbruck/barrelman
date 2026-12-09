/**
 * The boxes a road-markings build works through: squares of grid cells, each
 * holding about as many roads as one build handles well.
 */

/** A square of `cells` × `cells` grid cells whose south-west cell is (x, y). */
export type Block = { x: number; y: number; cells: number; ways: number }

/** Inclusive cell ranges a plan must stay inside. */
export type CellRange = { x0: number; y0: number; x1: number; y1: number }

const key = (x: number, y: number) => `${x},${y}`

/**
 * Splits the grid into blocks of at most `maxWays` roads: each square of
 * 2^`top` cells is quartered until its parts are small enough, down to single
 * cells. Empty squares are left out.
 *
 * `within` keeps every block inside a range, dropping cells beyond it. `dense`
 * keeps a block only when every cell in it was given, so nothing that was not
 * asked for is rebuilt.
 */
export function planBlocks(
  counts: Iterable<readonly [x: number, y: number, ways: number]>,
  maxWays: number,
  { top = 6, within, dense = false }: { top?: number; within?: CellRange; dense?: boolean } = {},
): Block[] {
  const levels: Map<string, { ways: number; given: number }>[] = [new Map()]
  for (const [x, y, ways] of counts) {
    if (within && (x < within.x0 || x > within.x1 || y < within.y0 || y > within.y1)) continue
    levels[0].set(key(x, y), { ways, given: 1 })
  }
  for (let level = 1; level <= top; level++) {
    const up = new Map<string, { ways: number; given: number }>()
    for (const [k, v] of levels[level - 1]) {
      const [x, y] = k.split(',').map(Number)
      const parent = key(Math.floor(x / 2), Math.floor(y / 2))
      const sum = up.get(parent) ?? { ways: 0, given: 0 }
      up.set(parent, { ways: sum.ways + v.ways, given: sum.given + v.given })
    }
    levels.push(up)
  }
  const blocks: Block[] = []
  const emit = (level: number, bx: number, by: number) => {
    const found = levels[level].get(key(bx, by))
    if (!found) return
    const cells = 2 ** level
    const [x, y] = [bx * cells, by * cells]
    const inside = !within || (x >= within.x0 && y >= within.y0 && x + cells - 1 <= within.x1 && y + cells - 1 <= within.y1)
    const whole = found.ways <= maxWays && inside && (!dense || found.given === cells * cells)
    if (whole || level === 0) {
      blocks.push({ x, y, cells, ways: found.ways })
      return
    }
    for (const dx of [0, 1]) for (const dy of [0, 1]) emit(level - 1, bx * 2 + dx, by * 2 + dy)
  }
  for (const k of levels[top].keys()) {
    const [bx, by] = k.split(',').map(Number)
    emit(top, bx, by)
  }
  return blocks.sort((a, b) => a.x - b.x || a.y - b.y)
}

/** A block's four quarters, for finding the part of it that fails to build. */
export function quarters(block: Block): Block[] {
  const cells = block.cells / 2
  if (cells < 1) return []
  return [0, 1].flatMap(dx => [0, 1].map(dy => ({
    x: block.x + dx * cells, y: block.y + dy * cells, cells, ways: Math.ceil(block.ways / 4),
  })))
}

/**
 * Which of `workers` stripes each block falls in: runs of blocks, west to
 * east, of about equal work. A worker starting in its own stripe builds far
 * from the others, so blocks merging at once seldom share an edge.
 */
export function stripes(blocks: Block[], workers: number): number[] {
  const total = blocks.reduce((sum, b) => sum + b.ways + 1, 0)
  let done = 0
  return blocks.map(b => {
    const stripe = Math.min(workers - 1, Math.floor((done * workers) / total))
    done += b.ways + 1
    return stripe
  })
}

/** A block's box in degrees, west, south, east, north. */
export function blockBox(block: Pick<Block, 'x' | 'y' | 'cells'>, cell: number): [number, number, number, number] {
  return [block.x * cell, block.y * cell, (block.x + block.cells) * cell, (block.y + block.cells) * cell]
}

/** The cells a `w,s,e,n` box touches; an edge on a grid line, give or take float error, takes no cell beyond it. */
export function cellRange([w, s, e, n]: [number, number, number, number], cell: number): CellRange {
  const slack = 1e-9
  return {
    x0: Math.floor(w / cell + slack), y0: Math.floor(s / cell + slack),
    x1: Math.ceil(e / cell - slack) - 1, y1: Math.ceil(n / cell - slack) - 1,
  }
}
