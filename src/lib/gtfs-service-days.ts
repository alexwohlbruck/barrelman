/**
 * Which days a GTFS feed runs on, read from its calendar files alone.
 *
 * A feed's zip is rewritten after download (transfers, fares, trip ids, stop
 * names), so its bytes can't be compared with the version it came from. Its
 * calendar isn't, and every new edition of a timetable has a new one.
 */
import { createHash } from 'node:crypto'
import JSZip from 'jszip'
import { parseCsv } from './csv'
import { eachZipCsvRow, listZipEntries } from './offline/zip-stream'

export interface ServiceDays {
  /** The last day any service runs, `YYYY-MM-DD`; null when no service ever does. */
  last: string | null
  /** The same for the same calendar, however its rows are ordered or quoted. */
  print: string
}

type Row = Record<string, string>

const WEEKDAYS = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday']
const CALENDAR_COLUMNS = ['service_id', ...WEEKDAYS, 'start_date', 'end_date']
const DATE_COLUMNS = ['service_id', 'date', 'exception_type']
const DAY_MS = 86_400_000

const isDay = (ymd: string) => /^\d{8}$/.test(ymd)
const toMs = (ymd: string) => Date.UTC(+ymd.slice(0, 4), +ymd.slice(4, 6) - 1, +ymd.slice(6, 8))
const toYmd = (ms: number) => new Date(ms).toISOString().slice(0, 10).replaceAll('-', '')

/** The last day a calendar row runs: its end date, stepped back over weekdays it skips and days taken out. */
function lastDayOf(row: Row, removed: ReadonlySet<string>): string | null {
  if (!isDay(row.start_date) || !isDay(row.end_date) || !WEEKDAYS.some((d) => row[d] === '1')) return null
  for (let ms = toMs(row.end_date); ms >= toMs(row.start_date); ms -= DAY_MS) {
    const ymd = toYmd(ms)
    if (row[WEEKDAYS[new Date(ms).getUTCDay()]] === '1' && !removed.has(`${row.service_id} ${ymd}`)) return ymd
  }
  return null
}

export function serviceDays(calendar: Row[], dates: Row[]): ServiceDays {
  const pick = (rows: Row[], columns: string[]) => rows.map((r) => Object.fromEntries(columns.map((c) => [c, (r[c] ?? '').trim()])))
  const weekly = pick(calendar, CALENDAR_COLUMNS)
  const exceptions = pick(dates, DATE_COLUMNS)

  const removed = new Set(exceptions.filter((r) => r.exception_type === '2').map((r) => `${r.service_id} ${r.date}`))
  let last = ''
  for (const row of weekly) last = [last, lastDayOf(row, removed) ?? ''].sort()[1]
  for (const row of exceptions) if (row.exception_type === '1' && isDay(row.date) && row.date > last) last = row.date

  const lines = [
    ...weekly.map((r) => CALENDAR_COLUMNS.map((c) => r[c]).join('|')),
    ...exceptions.map((r) => DATE_COLUMNS.map((c) => r[c]).join('|')),
  ].sort()
  return {
    last: last ? `${last.slice(0, 4)}-${last.slice(4, 6)}-${last.slice(6)}` : null,
    print: createHash('sha1').update(lines.join('\n')).digest('hex'),
  }
}

/** The service days of a zip on disk. Reads only the two calendar files, so it is cheap over a whole country. */
export async function serviceDaysOfFile(path: string): Promise<ServiceDays> {
  const entries = await listZipEntries(path)
  const read = async (name: string) => {
    const rows: Row[] = []
    await eachZipCsvRow(path, entries, name, (cells, column) => {
      const at = (c: string) => cells[column(c)] ?? ''
      rows.push(Object.fromEntries((name === 'calendar.txt' ? CALENDAR_COLUMNS : DATE_COLUMNS).map((c) => [c, at(c)])))
    })
    return rows
  }
  return serviceDays(await read('calendar.txt'), await read('calendar_dates.txt'))
}

/** The same for a zip in memory. */
export async function serviceDaysOfZip(buffer: ArrayBuffer): Promise<ServiceDays> {
  const zip = await JSZip.loadAsync(buffer)
  const read = async (name: string) => {
    const file = zip.file(name) ?? zip.file(new RegExp(`/${name.replace('.', '\\.')}$`))[0]
    return file ? parseCsv(await file.async('string')) : []
  }
  return serviceDays(await read('calendar.txt'), await read('calendar_dates.txt'))
}

/** Today as `YYYY-MM-DD`, a day back so that a feed isn't over while its last evening runs west of Greenwich. */
export const lastDayNotOver = (now = new Date()) => new Date(now.getTime() - DAY_MS).toISOString().slice(0, 10)
