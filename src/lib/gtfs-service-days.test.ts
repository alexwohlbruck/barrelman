import { afterAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import JSZip from 'jszip'
import { serviceDaysOfFile, serviceDaysOfZip } from './gtfs-service-days'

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
