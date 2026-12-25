import { describe, expect, test } from 'bun:test'
import { checkBuild, datasetOrder, feedServices, type FeedService } from './motis-build-check'

const NOW = new Date('2026-12-25T06:20:00Z')
const feed = (feedId: string, lastDay: string, tripDays = 1000, firstDay = '2026-12-24'): FeedService => ({ feedId, firstDay, lastDay, tripDays })
/** As MOTIS reports a feed with no running day. */
const dead = (feedId: string): FeedService => ({ feedId, firstDay: '2206-05-25', lastDay: '2026-12-11', tripDays: 0 })
const many = (n: number, make: (id: string) => FeedService, from = 0) => Array.from({ length: n }, (_, i) => make(`f${from + i}`))
const alive = (id: string) => feed(id, '2027-03-01')

describe('checkBuild', () => {
  test('refuses a build whose feeds were replaced by old editions, and lists them', () => {
    const check = checkBuild(many(100, alive), [...many(20, dead), ...many(80, alive, 20)], NOW)
    expect(check).toMatchObject({ result: 'refused', serving: { feeds: 100 }, built: { feeds: 80 } })
    expect(check.lost).toHaveLength(20)
    expect(check.lost[0]).toEqual({ feedId: 'f0', servedUntil: '2027-03-01' })
    expect(check.reason).toContain('20 of 100 feeds')
  })

  test('refuses when one agency takes a large share of the trips with it', () => {
    const check = checkBuild([feed('big', '2027-03-01', 9000), ...many(9, alive)], [dead('big'), ...many(9, alive)], NOW)
    expect(check.result).toBe('refused')
    expect(check.reason).toContain('50% of the trips')
  })

  test('counts a feed missing from the new dataset as lost', () => {
    expect(checkBuild(many(12, alive), [], NOW).lost).toHaveLength(12)
  })

  test('accepts an ordinary night: a feed or two lost, and still names them', () => {
    const check = checkBuild(many(100, alive), [...many(2, dead), ...many(98, alive, 2)], NOW)
    expect(check.result).toBe('accepted')
    expect(check.lost.map((f) => f.feedId)).toEqual(['f0', 'f1'])
  })

  test('a new edition that ends sooner is no loss, though it has far fewer trip-days', () => {
    const served = [feed('a', '2027-12-24', 366_000)]
    const built = [feed('a', '2027-02-04', 43_000)]
    expect(checkBuild(served, built, NOW)).toMatchObject({ result: 'accepted', lost: [] })
  })

  test('feeds that were already over, or start later, are not lost', () => {
    const served = [...many(20, dead), ...many(20, (id) => feed(id, '2027-06-01', 1000, '2027-03-01'), 20), alive('x')]
    expect(checkBuild(served, [alive('x')], NOW)).toMatchObject({ result: 'accepted', lost: [], serving: { feeds: 1 } })
  })

  test('a first build has nothing to lose', () => {
    expect(checkBuild([], many(3, alive), NOW).result).toBe('accepted')
  })
})

describe('feedServices', () => {
  const config = [
    'timetable:', '  first_day: TODAY', '  datasets:', '    10:', '      path: gtfs/10.zip', '      clasz_bikes_allowed:', '        AIR: false',
    '    "10016":', '      path: gtfs/10016.zip', '    f-abc~rt:', '      path: x.zip', '  assistance: ~', 'street_routing: false', '    99:',
  ].join('\n')

  test('reads the feed order from the config MOTIS saves', () => {
    expect(datasetOrder(config)).toEqual(['10', '10016', 'f-abc~rt'])
  })

  test('names each feed in the metrics, and refuses a config that does not match them', () => {
    const row = (idx: number) => ({ idx, firstDay: '2026-12-24', lastDay: '2027-01-14', noTrips: 4, transportsXDays: 88 })
    expect(feedServices(config, JSON.stringify([row(1), row(0), row(2)])).map((f) => f.feedId)).toEqual(['10016', '10', 'f-abc~rt'])
    expect(() => feedServices(config, JSON.stringify([row(0)]))).toThrow('3 feeds')
  })
})
