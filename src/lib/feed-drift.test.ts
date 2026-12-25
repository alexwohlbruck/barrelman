import { describe, expect, test } from 'bun:test'
import { changedByRegion, changedFeedLines, feedDrift, staleReason, type WatchedFeed } from './feed-drift'

const feed = (feedId: string, sha: string | null, region: string | null = 'nyc'): WatchedFeed => ({
  feedId,
  onestopId: `f-${feedId}`,
  region,
  sha,
})

describe('feedDrift', () => {
  test('reports only the feeds whose upstream sha moved', () => {
    const drift = feedDrift(
      [feed('1', 'aaa'), feed('2', 'bbb'), feed('3', 'ccc')],
      new Map([['f-1', 'aaa'], ['f-2', 'new'], ['f-3', 'ccc']]),
    )
    expect(drift.changed.map(f => f.feedId)).toEqual(['2'])
    expect(drift).toMatchObject({ baseline: false, unchanged: 2, unresolved: 0 })
  })

  test('a feed imported since the last check has no sha and reads as changed', () => {
    const drift = feedDrift([feed('1', 'aaa'), feed('2', null)], new Map([['f-1', 'aaa'], ['f-2', 'bbb']]))
    expect(drift.changed.map(f => f.feedId)).toEqual(['2'])
  })

  test('a feed Transitland did not answer for is unresolved, never changed', () => {
    const drift = feedDrift([feed('1', 'aaa'), feed('2', 'bbb')], new Map([['f-1', 'aaa']]))
    expect(drift.changed).toEqual([])
    expect(drift).toMatchObject({ unchanged: 1, unresolved: 1 })
  })

  test('with no sha on record anywhere it is a baseline and nothing is changed', () => {
    const drift = feedDrift([feed('1', null), feed('2', null)], new Map([['f-1', 'aaa'], ['f-2', 'bbb']]))
    expect(drift).toMatchObject({ baseline: true, changed: [], unchanged: 0 })
  })
})

describe('changedByRegion', () => {
  test('groups feed ids under their region and leaves out feeds without one', () => {
    const us = '-125,24,-66,50;-161,18.5,-154,22.5'
    const byRegion = changedByRegion([feed('7', 'a', us), feed('3', 'a', 'nyc'), feed('9', 'a', us), feed('4', 'a', null)])
    expect([...byRegion]).toEqual([[us, ['7', '9']], ['nyc', ['3']]])
  })
})

describe('changedFeedLines', () => {
  test('keeps a multi-box region whole after the ids', () => {
    const us = '-125,24,-66,50;-161,18.5,-154,22.5'
    expect(changedFeedLines(new Map([[us, ['7', '9']]]))).toEqual([`CHANGED_FEEDS=7,9\t${us}`])
  })
})

describe('staleReason', () => {
  const TODAY = '2026-12-24'
  const now = Date.parse('2026-12-25T05:45:00Z')
  const daysAgo = (n: number) => new Date(now - n * 86_400_000)
  const held = (servicePrint: string | null, importedAt = daysAgo(1)): WatchedFeed => ({ ...feed('1', 'aaa'), servicePrint, importedAt })
  const reason = (f: WatchedFeed, last: string | null, print: string, upstreamLast?: string) =>
    staleReason(f, { last, print }, upstreamLast, TODAY, now)

  test('leaves a feed alone whose file is the one imported and still runs', () => {
    expect(reason(held('p'), '2027-02-22', 'p', '2027-04-03')).toBeNull()
  })

  test('fetches an old file put under a current version, on record or not', () => {
    expect(reason(held('p'), '2027-01-10', 'old', '2027-04-03')).toBe('altered')
    expect(reason(held(null), '2026-12-11', 'old', '2027-04-03')).toBe('ended')
    expect(reason(held(null), '2027-01-10', 'old', '2027-04-03')).toBe('behind')
  })

  test('fetches an ended feed again once a week, not every night', () => {
    expect(reason(held('p', daysAgo(1)), '2026-12-11', 'p')).toBeNull()
    expect(reason(held('p', daysAgo(8)), '2026-12-11', 'p')).toBe('ended')
  })

  test('waits for a new version when upstream has ended too', () => {
    expect(reason(held(null), '2026-12-11', 'p', '2026-12-11')).toBeNull()
  })

  test('a feed is not over on its last day, and small differences in counting are not behind', () => {
    expect(reason(held('p', daysAgo(30)), TODAY, 'p')).toBeNull()
    expect(reason(held(null), '2027-03-30', 'p', '2027-04-03')).toBeNull()
  })
})
