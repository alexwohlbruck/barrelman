import { afterAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import JSZip from 'jszip'
import { seasonStillRuns, serviceDaysOfFile, serviceDaysOfZip, tripsAhead } from './gtfs-service-days'

const dir = mkdtempSync(join(tmpdir(), 'service-days-'))
afterAll(() => rmSync(dir, { recursive: true }))

const HEADER = 'service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n'
const zip = async (files: Record<string, string>) => {
  const z = new JSZip()
  for (const [name, text] of Object.entries(files)) z.file(name, text)
  return z.generateAsync({ type: 'arraybuffer', compression: 'DEFLATE' })
}
const days = async (files: Record<string, string>) => serviceDaysOfZip(await zip(files))

describe('service days of a feed', () => {
  test('steps back from the end date to a day that runs and was not taken out', async () => {
    // 2026-12-13 is a Sunday; the Friday before it is cancelled.
    const calendar = HEADER + 'wk,1,1,1,1,1,0,0,20260901,20261213\n'
    expect((await days({ 'calendar.txt': calendar })).last).toBe('2026-12-11')
    expect((await days({ 'calendar.txt': calendar, 'calendar_dates.txt': 'service_id,date,exception_type\nwk,20261211,2\n' })).last).toBe('2026-12-10')
  })

  test('counts added days, with or without a calendar.txt', async () => {
    expect((await days({ 'calendar_dates.txt': 'service_id,date,exception_type\na,20270105,1\na,20270109,2\n' })).last).toBe('2027-01-05')
  })

  test('a feed that never runs has no last day', async () => {
    expect((await days({ 'calendar.txt': HEADER + 'x,0,0,0,0,0,0,0,20260101,20271231\n' })).last).toBeNull()
  })

  test('the print survives reordering, quoting and changes to other files, and nothing else', async () => {
    const rows = ['a,1,1,1,1,1,0,0,20260901,20261213', 'b,0,0,0,0,0,1,1,20260901,20261213']
    const one = await days({ 'calendar.txt': HEADER + rows.join('\n') })
    const same = await days({ 'calendar.txt': HEADER + `"b",0,0,0,0,0,1,1,20260901,20261213\r\n${rows[0]}\r\n`, 'trips.txt': 'x\n' })
    const newer = await days({ 'calendar.txt': HEADER + rows.join('\n').replace('20261213', '20270403') })
    expect(same.print).toBe(one.print)
    expect(newer.print).not.toBe(one.print)
  })

  test('reads the same from a file on disk', async () => {
    const buffer = await zip({ 'calendar.txt': HEADER + 'a,1,1,1,1,1,1,1,20260901,20261213\n' })
    writeFileSync(join(dir, 'a.zip'), Buffer.from(buffer))
    expect(await serviceDaysOfFile(join(dir, 'a.zip'))).toEqual(await serviceDaysOfZip(buffer))
  })
})

describe('the first day', () => {
  test('steps past weekdays that do not run and days taken out', async () => {
    // 2026-12-26 is a Saturday; the Monday after it is cancelled.
    const calendar = HEADER + 'wk,1,1,1,1,1,0,0,20261226,20270213\n'
    expect((await days({ 'calendar.txt': calendar })).first).toBe('2026-12-28')
    expect((await days({ 'calendar.txt': calendar, 'calendar_dates.txt': 'service_id,date,exception_type\nwk,20261228,2\n' })).first).toBe('2026-12-29')
  })
})

describe('seasonStillRuns', () => {
  const on = (day: string) => new Date(`${day}T05:45:00Z`)
  const season = (first: string | null, last: string | null) => ({ first, last, print: '' })
  const [autumn, spring] = [season('2026-11-13', '2027-01-09'), season('2027-01-10', '2027-05-01')]

  test('this season stays until the next begins', () => {
    expect(seasonStillRuns(autumn, spring, on('2026-12-25'))).toBe(true)
    expect(seasonStillRuns(autumn, spring, on('2027-01-09'))).toBe(true)
    expect(seasonStillRuns(autumn, spring, on('2027-01-10'))).toBe(false)
  })

  test('one that is over, or has not begun either, makes way', () => {
    expect(seasonStillRuns(season('2026-06-01', '2026-12-20'), spring, on('2026-12-25'))).toBe(false)
    expect(seasonStillRuns(season('2027-01-04', '2027-05-01'), spring, on('2026-12-25'))).toBe(false)
    expect(seasonStillRuns(season(null, null), spring, on('2026-12-25'))).toBe(false)
  })

  test('a new edition that runs already is taken', () => {
    expect(seasonStillRuns(autumn, season('2026-12-20', '2027-05-01'), on('2026-12-25'))).toBe(false)
  })
})

test('tripsAhead counts each trip on each day it runs', async () => {
  const path = join(dir, 'ahead.zip')
  await Bun.write(path, await zip({
    'calendar.txt': HEADER + 'wk,1,1,1,1,1,0,0,20261201,20261231\nnext,1,1,1,1,1,1,1,20270201,20270501\n',
    'calendar_dates.txt': 'service_id,date,exception_type\nwk,20261225,2\nxmas,20261225,1\nxmas,20270120,1\n',
    'trips.txt': 'route_id,service_id,trip_id\nr,wk,1\nr,wk,2\nr,xmas,3\nr,next,4\n',
  }))
  // Weekdays 28 to 31 December for two trips, and the one on Christmas Day.
  expect(await tripsAhead(path, 14, new Date('2026-12-25T05:45:00Z'))).toBe(9)
})
