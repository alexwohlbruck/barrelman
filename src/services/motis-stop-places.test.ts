import { beforeEach, describe, expect, mock, spyOn, test } from 'bun:test'
import { findMovedStops, withoutMovedStops, type PlacedStop } from './motis-stop-places'
import type { TransitItinerary } from './transit.service'

const UNION = { lat: 34.0565, lng: -118.2375 }
const OVERLAND = { lat: 34.0171, lng: -118.4054 }
/** Ids of their own per test: what the module learns outlives one. */
let run = 0
let feed = ''
beforeEach(() => { feed = `t${run++}` })

const stop = (id: string, at = UNION): PlacedStop => ({ stopId: `${feed}_${id}`, ...at })
const ride = (from: PlacedStop, to: PlacedStop, agencyName = 'Big Blue Bus') =>
  ({ legs: [{ mode: 'BUS', transitLeg: true, agencyName, from: { name: '', ...from }, to: { name: '', ...to } }] }) as unknown as TransitItinerary
/** A MOTIS that has the given stops at the given places. */
const motis = (places: Record<string, { lat: number; lng: number }>) =>
  mock(async (url: string) => {
    const at = places[new URL(url).searchParams.get('stopId')!]
    return { ok: !!at, json: async () => ({ place: at && { lat: at.lat, lon: at.lng } }) }
  }) as any

describe('findMovedStops', () => {
  test('asks nothing when every trip starts and ends where it was sent', async () => {
    const fetchFn = motis({})
    const trip = ride(stop('a'), stop('b', OVERLAND))
    const result = await findMovedStops([trip], [stop('a'), stop('b', OVERLAND)], 'http://m', fetchFn)
    expect(result).toEqual({ found: false, sound: [trip] })
    expect(fetchFn).not.toHaveBeenCalled()
  })

  test('allows for a platform far from its station point', async () => {
    const platform = stop('a', { lat: UNION.lat + 0.004, lng: UNION.lng }) // 445 m
    const result = await findMovedStops([ride(platform, stop('b'))], [stop('a')], 'http://m', motis({}))
    expect(result.found).toBe(false)
  })

  test('finds the agency\'s other moved stops, keeps its good ones, and says so', async () => {
    const warn = spyOn(console, 'warn').mockImplementation(() => {})
    const sent = [stop('272'), stop('964'), stop('good'), stop('silent'), { stopId: `other${feed}_1`, ...UNION }]
    const fetchFn = motis({ [`${feed}_964`]: OVERLAND, [`${feed}_good`]: UNION })
    const real = ride(sent[4], stop('x', OVERLAND), 'Metro')
    const result = await findMovedStops([ride(stop('272', OVERLAND), stop('x')), real], sent, 'http://m', fetchFn)

    expect(result).toEqual({ found: true, sound: [real] })
    expect(withoutMovedStops(sent).map((s) => s.stopId)).toEqual([`${feed}_good`, `${feed}_silent`, `other${feed}_1`])
    // The other agency's stop is not looked up.
    expect(fetchFn).toHaveBeenCalledTimes(3)
    expect(warn).toHaveBeenCalledTimes(1)
    expect(warn.mock.calls[0][0]).toContain(`Big Blue Bus (feed ${feed}): MOTIS has 2 of 4 stops`)
    warn.mockRestore()
  })

  test('takes a stop back once the database has it where it now is', async () => {
    const warn = spyOn(console, 'warn').mockImplementation(() => {})
    await findMovedStops([ride(stop('1', OVERLAND), stop('x'))], [stop('1')], 'http://m', motis({}))
    warn.mockRestore()
    expect(withoutMovedStops([stop('1')])).toHaveLength(0)
    expect(withoutMovedStops([stop('1', OVERLAND)])).toHaveLength(1)
  })

  test('checks the stop a trip ends at too', async () => {
    const warn = spyOn(console, 'warn').mockImplementation(() => {})
    const result = await findMovedStops([ride(stop('x'), stop('9', OVERLAND))], [stop('9')], 'http://m', motis({}))
    warn.mockRestore()
    expect(result.found).toBe(true)
  })
})
