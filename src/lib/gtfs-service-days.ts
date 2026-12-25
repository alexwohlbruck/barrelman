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
  /** The first day any service runs, `YYYY-MM-DD`; null when no service ever does. */
  first: string | null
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

const runsOn = (row: Row, ms: number, removed: ReadonlySet<string>) =>
  row[WEEKDAYS[new Date(ms).getUTCDay()]] === '1' && !removed.has(`${row.service_id} ${toYmd(ms)}`)

/** The first or last day a calendar row runs: its start or end date, moved past weekdays it skips and days taken out. */
function edgeOf(row: Row, removed: ReadonlySet<string>, edge: 'first' | 'last'): string | null {
  if (!isDay(row.start_date) || !isDay(row.end_date) || !WEEKDAYS.some((d) => row[d] === '1')) return null
  const [start, end] = [toMs(row.start_date), toMs(row.end_date)]
  const step = edge === 'first' ? DAY_MS : -DAY_MS
  for (let ms = edge === 'first' ? start : end; ms >= start && ms <= end; ms += step) if (runsOn(row, ms, removed)) return toYmd(ms)
  return null
}

const removedDays = (exceptions: Row[]) =>
  new Set(exceptions.filter((r) => r.exception_type === '2').map((r) => `${r.service_id} ${r.date}`))

export function serviceDays(calendar: Row[], dates: Row[]): ServiceDays {
  const pick = (rows: Row[], columns: string[]) => rows.map((r) => Object.fromEntries(columns.map((c) => [c, (r[c] ?? '').trim()])))
  const weekly = pick(calendar, CALENDAR_COLUMNS)
  const exceptions = pick(dates, DATE_COLUMNS)

  const removed = removedDays(exceptions)
  const edges = [
    ...weekly.flatMap((row) => [edgeOf(row, removed, 'first'), edgeOf(row, removed, 'last')]),
    ...exceptions.filter((r) => r.exception_type === '1' && isDay(r.date)).map((r) => r.date),
  ].filter((d): d is string => d !== null).sort()
  const dashed = (ymd: string | undefined) => (ymd ? `${ymd.slice(0, 4)}-${ymd.slice(4, 6)}-${ymd.slice(6)}` : null)

  const lines = [
    ...weekly.map((r) => CALENDAR_COLUMNS.map((c) => r[c]).join('|')),
    ...exceptions.map((r) => DATE_COLUMNS.map((c) => r[c]).join('|')),
  ].sort()
  return {
    first: dashed(edges[0]),
    last: dashed(edges.at(-1)),
    print: createHash('sha1').update(lines.join('\n')).digest('hex'),
  }
}

/** The rows of the two calendar files of a zip on disk. */
async function calendarOfFile(path: string, entries: Awaited<ReturnType<typeof listZipEntries>>): Promise<[weekly: Row[], dates: Row[]]> {
  const read = async (name: string) => {
    const rows: Row[] = []
    await eachZipCsvRow(path, entries, name, (cells, column) => {
      const at = (c: string) => cells[column(c)] ?? ''
      rows.push(Object.fromEntries((name === 'calendar.txt' ? CALENDAR_COLUMNS : DATE_COLUMNS).map((c) => [c, at(c)])))
    })
    return rows
  }
  return [await read('calendar.txt'), await read('calendar_dates.txt')]
}

/** The service days of a zip on disk. Reads only the two calendar files, so it is cheap over a whole country. */
export async function serviceDaysOfFile(path: string): Promise<ServiceDays> {
  return serviceDays(...await calendarOfFile(path, await listZipEntries(path)))
}

/** Trips a zip on disk runs in the `days` from `now` on, each counted once a day. A trip repeated by frequencies.txt counts as one. */
export async function tripsAhead(path: string, days: number, now = new Date()): Promise<number> {
  const entries = await listZipEntries(path)
  const [weekly, dates] = await calendarOfFile(path, entries)
  const removed = removedDays(dates)
  const from = Math.floor(now.getTime() / DAY_MS) * DAY_MS
  const until = from + days * DAY_MS
  const running = new Map<string, Set<number>>()
  const add = (service: string, ms: number) => running.set(service, (running.get(service) ?? new Set()).add(ms))
  for (const row of weekly) {
    if (!isDay(row.start_date) || !isDay(row.end_date)) continue
    const last = Math.min(until - DAY_MS, toMs(row.end_date))
    for (let ms = Math.max(from, toMs(row.start_date)); ms <= last; ms += DAY_MS) if (runsOn(row, ms, removed)) add(row.service_id, ms)
  }
  for (const row of dates) {
    if (row.exception_type !== '1' || !isDay(row.date)) continue
    const ms = toMs(row.date)
    if (ms >= from && ms < until) add(row.service_id, ms)
  }
  let trips = 0
  await eachZipCsvRow(path, entries, 'trips.txt', (cells, column) => { trips += running.get(cells[column('service_id')] ?? '')?.size ?? 0 })
  return trips
}

/**
 * Whether a feed in place should stay although a newer file is there: it runs
 * now, and the newer one has yet to begin. Agencies publish the next season
 * days or weeks ahead, often without the days left of this one.
 */
export function seasonStillRuns(placed: ServiceDays, newer: ServiceDays, now = new Date()): boolean {
  const today = now.toISOString().slice(0, 10)
  return !!placed.first && !!placed.last && !!newer.first && placed.first <= today && placed.last >= today && newer.first > today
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
