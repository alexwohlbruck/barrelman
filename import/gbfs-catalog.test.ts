import { describe, expect, test } from 'bun:test'
import { stationRows, systemsInCountries } from './gbfs-catalog'

describe('systemsInCountries', () => {
  const countries = { known: new Set(['US', 'CA', 'FR', 'DE']), touching: new Set(['US', 'CA']) }
  const system = (id: string, code: string) => ({ 'System ID': id, 'Country Code': code })

  test('drops systems in countries the regions do not reach', () => {
    const kept = systemsInCountries([system('citibike', 'US'), system('velib', 'FR'), system('bixi', 'CA'), system('nextbike_de', 'DE')], countries)
    expect(kept.map((r) => r['System ID'])).toEqual(['citibike', 'bixi'])
  })

  test('keeps a system whose country is missing or unknown to the boundary catalog', () => {
    const kept = systemsInCountries([system('no_country', ''), system('kosovo', 'XK'), system('lowercase', 'us')], countries)
    expect(kept.map((r) => r['System ID'])).toEqual(['no_country', 'kosovo', 'lowercase'])
  })
})

describe('stationRows', () => {
  const nyc: [number, number, number, number] = [-74.3, 40.45, -73.7, 40.95]

  test('keeps stations inside the boxes, reading v2 and v3 shapes alike', () => {
    const rows = stationRows([
      { station_id: 'a', name: 'W 21 St', lat: 40.74, lon: -73.99, capacity: 30 },
      { station_id: 7, name: [{ text: 'Broadway', language: 'en' }], lat: '40.75', lon: '-73.98' },
      { station_id: 'paris', name: 'Bastille', lat: 48.85, lon: 2.37 },
    ], [nyc])
    expect(rows).toEqual([
      { stationId: 'a', name: 'W 21 St', lat: 40.74, lon: -73.99, capacity: 30 },
      { stationId: '7', name: 'Broadway', lat: 40.75, lon: -73.98, capacity: null },
    ])
  })

  test('skips stations with no id or position, and keeps them all without boxes', () => {
    const rows = stationRows([
      { name: 'No id', lat: 1, lon: 1 },
      { station_id: 'no-position', name: 'Nowhere' },
      { station_id: 'paris', name: 'Bastille', lat: 48.85, lon: 2.37 },
    ], null)
    expect(rows.map((r) => r.stationId)).toEqual(['paris'])
  })

  test('a station listed twice becomes one row holding its last entry', () => {
    const rows = stationRows([
      { station_id: 'a', name: 'Old name', lat: 40.74, lon: -73.99 },
      { station_id: 'b', name: 'Other', lat: 40.75, lon: -73.98 },
      { station_id: 'a', name: 'New name', lat: 40.741, lon: -73.99 },
    ], [nyc])
    expect(rows.map((r) => [r.stationId, r.name])).toEqual([['a', 'New name'], ['b', 'Other']])
  })
})
