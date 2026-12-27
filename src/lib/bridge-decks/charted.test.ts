import { describe, expect, it } from 'bun:test'
import { chartedIn, chartedWays, trusted } from './charted'
import { mercator, type Point, type Way } from './profile'

const east = (m: number, north = 0): Point => mercator(-87.63 + m / (111320 * Math.cos((41.88 * Math.PI) / 180)), 41.88 + north / 110574)
const way = (id: number, north: number, over: Partial<Way> = {}): Way => ({ id, points: [east(0, north), east(200, north)], kind: 'road', layer: 1, width: 10, road: 'primary/US 1', ...over })
const record = { point: east(60, 2), clearance: 9, length: 200 }
const on = (ways: Way[]) => [...chartedWays(ways, [record]).keys()].sort()

describe('chartedWays', () => {
  it('takes the way nearest the point, its twin carriageway and what shares its deck', () => {
    expect(on([way(1, 0), way(2, 25), way(3, 8, { kind: 'rail', road: 'subway/Red' })])).toEqual([1, 2, 3])
  })
  it('leaves out another road or a railway bridge beside it, and what it crosses', () => {
    expect(on([way(1, 0), way(2, 25, { road: 'primary/US 2' }), way(3, -30, { kind: 'rail', road: 'rail/BNSF' }), { ...way(4, 0), points: [east(65, -100), east(65, 100)] }])).toEqual([1])
  })
  it('takes no bridge too far from the point, nor a footbridge alone', () => {
    expect(on([way(1, 60)])).toEqual([])
    expect(on([way(1, 0, { kind: 'path' })])).toEqual([])
  })
})

describe('the records', () => {
  it('hold only clearances to trust', () => {
    const all = chartedIn([-180, -90, 180, 90])
    expect(all.length).toBeGreaterThan(3500)
    expect(all.every(r => trusted(r.clearance) && Number.isFinite(r.length) && r.point.every(Number.isFinite))).toBe(true)
    expect([0, 0.3, 99.9, 304.4, 999.9, NaN].some(trusted)).toBe(false)
  })
  it('have a bridge that opens at its closed clearance', () => {
    // North Orleans Street, a bascule bridge over the Chicago River.
    expect(chartedIn([-87.6375, 41.886, -87.6355, 41.8895]).map(r => r.clearance)).toContain(5.8)
  })
})
