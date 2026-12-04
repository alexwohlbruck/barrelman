/**
 * Which areas a bridge deck run covers, and the cells it works through.
 */
import type postgres from 'postgres'
import type { Bbox, ResolvedRegions } from '../../config/regions'
import { toUnits, unitBox, type UnitBox } from './grid'

/** A `w,s,e,n` box, refused unless it is four numbers the right way round. */
export function parseBbox(value: string): Bbox {
  const parts = value.split(',').map((v) => Number(v.trim()))
  const [w, s, e, n] = parts
  if (parts.length !== 4 || parts.some((v) => !Number.isFinite(v)) || w >= e || s >= n)
    throw new Error(`--bbox must be west,south,east,north in degrees, got "${value}"`)
  return [w, s, e, n]
}

/**
 * The areas of the selected regions: each region's own boxes, not their union,
 * so a run over a region with outlying parts does not take in the gap.
 *
 * A global selection is refused. Building the planet's decks is days of work
 * and a terrain fetch for every bridge on Earth, which is not something to
 * start by leaving the area blank; name the area with --bbox instead.
 */
export function regionAreas(regions: Pick<ResolvedRegions, 'isGlobal' | 'boxes'>): Bbox[] {
  if (regions.isGlobal)
    throw new Error(
      'REGIONS=global selects the whole planet, and Build Bridge Decks will not start a planet-wide run ' +
        'unasked: it would fetch terrain for every bridge on Earth over several days. Pass --bbox w,s,e,n ' +
        'for the area to build, once per area.',
    )
  return regions.boxes
}

/**
 * The `size`-degree cells, on a fixed grid, that the areas touch; each once,
 * however many areas share it. In whole units (see grid.ts), so the cells a
 * build records and the decks it stores agree with SQL to the last unit.
 */
export function cellsCovering(areas: Bbox[], size: number): UnitBox[] {
  const unit = toUnits(size)
  if (!(unit >= 1)) throw new Error(`--cell must be a positive number of degrees, got ${size}`)
  const cells = new Map<string, UnitBox>()
  for (const area of areas) {
    const [w, s, e, n] = unitBox(area)
    for (let x = Math.floor(w / unit); x * unit < e; x++)
      for (let y = Math.floor(s / unit); y * unit < n; y++)
        cells.set(`${x},${y}`, [x * unit, y * unit, (x + 1) * unit, (y + 1) * unit])
  }
  return [...cells.values()]
}

/** Cells of a grid of `size` degrees a side counted from `origin`: columns and rows `from` to `to`, both included. */
export type CellRange = { origin: [number, number]; size: number; from: [number, number]; to: [number, number] }

/**
 * The cells of `range` that the bounding box of a row of `rows` (a query
 * giving `geom`) meets, as [column, row], in order. One pass over the rows, so
 * a run over a wide area never asks an empty cell what it holds.
 */
export async function occupiedCells(sql: postgres.Sql, rows: postgres.PendingQuery<postgres.Row[]>, { origin: [x, y], size, from, to }: CellRange): Promise<Array<[number, number]>> {
  // A hair wider than a row's own cells, so one on an edge is in the cell beside it too, as `&&` has it.
  const found = await sql<Array<{ i: number; j: number }>>`
    SELECT DISTINCT i, j
    FROM (${rows}) r
    CROSS JOIN LATERAL generate_series(GREATEST(floor((ST_XMin(r.geom) - ${x}::float8) / ${size}::float8 - 1e-9)::int, ${from[0]}::int),
                                       LEAST(floor((ST_XMax(r.geom) - ${x}::float8) / ${size}::float8 + 1e-9)::int, ${to[0]}::int)) AS i
    CROSS JOIN LATERAL generate_series(GREATEST(floor((ST_YMin(r.geom) - ${y}::float8) / ${size}::float8 - 1e-9)::int, ${from[1]}::int),
                                       LEAST(floor((ST_YMax(r.geom) - ${y}::float8) / ${size}::float8 + 1e-9)::int, ${to[1]}::int)) AS j
    ORDER BY i, j`
  return found.map(r => [r.i, r.j])
}
