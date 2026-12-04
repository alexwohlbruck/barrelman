import { describe, expect, test } from 'bun:test'
import { blockBox, cellRange, planBlocks, quarters, stripes, type Block } from './blocks'

const cellsOf = (blocks: Block[]) =>
  blocks.flatMap(b => Array.from({ length: b.cells * b.cells }, (_, i) => `${b.x + (i % b.cells)},${b.y + Math.floor(i / b.cells)}`))

describe('planBlocks', () => {
  test('covers every cell given exactly once', () => {
    const counts: [number, number, number][] = []
    for (let x = -70; x < -40; x++) for (let y = 30; y < 50; y++) if ((x * 7 + y * 3) % 5) counts.push([x, y, 100 + ((x * 13 + y) % 9) * 400])
    const cells = cellsOf(planBlocks(counts, 4000))
    expect(new Set(cells).size).toBe(cells.length)
    for (const [x, y] of counts) expect(cells).toContain(`${x},${y}`)
  })

  test('keeps a quiet square whole and quarters a busy one down to its cells', () => {
    const quiet = planBlocks([[0, 0, 10], [63, 63, 10]], 4000)
    expect(quiet).toEqual([{ x: 0, y: 0, cells: 64, ways: 20 }])
    const busy = planBlocks([[0, 0, 5000], [1, 0, 3000], [1, 1, 900], [40, 40, 10]], 4000)
    expect(busy).toEqual([
      { x: 0, y: 0, cells: 1, ways: 5000 },
      { x: 1, y: 0, cells: 1, ways: 3000 },
      { x: 1, y: 1, cells: 1, ways: 900 },
      { x: 32, y: 32, cells: 32, ways: 10 },
    ])
  })

  test('lines its squares up on the grid west of Greenwich and south of the equator', () => {
    expect(planBlocks([[-1, -1, 10]], 4000)).toEqual([{ x: -64, y: -64, cells: 64, ways: 10 }])
  })

  test('stays inside a range, down to single cells at its edge', () => {
    const blocks = planBlocks([[0, 0, 10], [1, 0, 10], [2, 0, 10], [5, 0, 10]], 4000, { within: { x0: 0, y0: 0, x1: 2, y1: 1 } })
    expect(blocks).toEqual([{ x: 0, y: 0, cells: 2, ways: 20 }, { x: 2, y: 0, cells: 1, ways: 10 }])
  })

  test('joins cells only into squares that were all given', () => {
    const square: [number, number, number][] = [[4, 4, 1], [5, 4, 1], [4, 5, 1], [5, 5, 1]]
    expect(planBlocks(square, 4000, { dense: true })).toEqual([{ x: 4, y: 4, cells: 2, ways: 4 }])
    expect(planBlocks(square.slice(1), 4000, { dense: true }).map(b => b.cells)).toEqual([1, 1, 1])
  })
})

test('quarters a block into four, and a single cell into none', () => {
  expect(quarters({ x: -8, y: 4, cells: 4, ways: 10 })).toEqual([
    { x: -8, y: 4, cells: 2, ways: 3 }, { x: -8, y: 6, cells: 2, ways: 3 },
    { x: -6, y: 4, cells: 2, ways: 3 }, { x: -6, y: 6, cells: 2, ways: 3 },
  ])
  expect(quarters({ x: 0, y: 0, cells: 1, ways: 10 })).toEqual([])
})

test('deals blocks into stripes of about equal work', () => {
  const blocks = [100, 100, 100, 300, 300, 300].map((ways, x) => ({ x, y: 0, cells: 1, ways }))
  expect(stripes(blocks, 2)).toEqual([0, 0, 0, 0, 1, 1])
  expect(stripes(blocks, 1)).toEqual([0, 0, 0, 0, 0, 0])
})

test('turns blocks and boxes into each other', () => {
  expect(blockBox({ x: -4043, y: 1761, cells: 2 }, 0.02)).toEqual([-4043 * 0.02, 1761 * 0.02, -4041 * 0.02, 1763 * 0.02])
  expect(cellRange([-80.86, 35.22, -80.82, 35.25], 0.02)).toEqual({ x0: -4043, y0: 1761, x1: -4042, y1: 1762 })
})
