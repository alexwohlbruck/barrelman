import { describe, expect, it } from 'bun:test'
import { haversineM } from './bbox'
import { chunkLine, clipLine, expandedBounds, parseCorridorParams, restrictionKind, thinLine, type LngLat } from './corridor'

// About 11 m per step north, at Charlotte's latitude.
const north = (count: number, step = 0.0001): LngLat[] =>
  Array.from({ length: count }, (_, i) => [-80.84, 35.2 + i * step])
const lengthOf = (line: LngLat[]) =>
  line.slice(1).reduce((sum, p, i) => sum + haversineM(line[i][0], line[i][1], p[0], p[1]), 0)

describe('thinLine', () => {
  it('keeps the ends and a point at least every 25 m', () => {
    const line = north(101)
    const thinned = thinLine(line, 25)
    expect(thinned[0]).toEqual(line[0])
    expect(thinned[thinned.length - 1]).toEqual(line[100])
    expect(thinned.length).toBe(34)
    for (let i = 1; i < thinned.length; i++) {
      const [a, b] = [thinned[i - 1], thinned[i]]
      expect(haversineM(a[0], a[1], b[0], b[1])).toBeGreaterThanOrEqual(25)
    }
  })
})

describe('clipLine', () => {
  it('cuts the line at the given length', () => {
    const clipped = clipLine(north(1000, 0.001), 80_000)
    expect(lengthOf(clipped)).toBeCloseTo(80_000, 0)
  })

  it('leaves a shorter line whole', () => {
    expect(clipLine(north(5), 80_000)).toEqual(north(5))
  })
})

describe('chunkLine', () => {
  it('splits into pieces of about 2 km that share their ends', () => {
    const chunks = chunkLine(north(101, 0.001), 2000)
    expect(chunks.length).toBe(6)
    for (let i = 1; i < chunks.length; i++) expect(chunks[i][0]).toEqual(chunks[i - 1][chunks[i - 1].length - 1])
    for (const chunk of chunks.slice(0, -1)) expect(lengthOf(chunk)).toBeGreaterThanOrEqual(2000)
  })
})

describe('expandedBounds', () => {
  it('grows the box by the radius in metres at its latitude', () => {
    const [w, s, e, n] = expandedBounds([[-80.84, 35.2]], 1000)
    expect(haversineM(-80.84, s, -80.84, n)).toBeCloseTo(2000, 0)
    expect(haversineM(w, 35.2, e, 35.2)).toBeGreaterThan(1999.9)
    expect(haversineM(w, 35.2, e, 35.2)).toBeLessThan(2010)
  })
})

describe('parseCorridorParams', () => {
  const line = north(10, 0.001)

  it('applies the defaults', () => {
    const params = parseCorridorParams({ line })
    expect(params).toMatchObject({ radius: 1000, majorRadius: 2000, destinationRadius: 1500 })
  })

  it('clamps radii and keeps the major radius at least the radius', () => {
    expect(parseCorridorParams({ line, radius: 50, majorRadius: 100, destinationRadius: 99_999 }))
      .toMatchObject({ radius: 250, majorRadius: 250, destinationRadius: 5000 })
    expect(parseCorridorParams({ line, radius: 1800 })).toMatchObject({ radius: 1800, majorRadius: 2000 })
  })

  it('rejects a short, oversized or malformed line', () => {
    expect(parseCorridorParams({ line: [[0, 0]] })).toBeString()
    expect(parseCorridorParams({ line: north(5001) })).toBeString()
    expect(parseCorridorParams({ line: [[0, 0], [0, 91]] })).toBeString()
    expect(parseCorridorParams({ line: 'nope' })).toBeString()
  })
})

describe('restrictionKind', () => {
  it('reads no_ and only_ restrictions', () => {
    expect(restrictionKind('no_left_turn')).toBe(0)
    expect(restrictionKind('only_straight_on')).toBe(1)
    expect(restrictionKind('give_way')).toBeNull()
  })
})
