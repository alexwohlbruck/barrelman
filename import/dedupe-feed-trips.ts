/**
 * Drop trips one feed repeats from another feed of the same agency.
 *
 * Some agencies publish a second feed that is a superset of their main one:
 * RTD's flex feed carries every fixed-route trip of its regular feed plus a
 * handful of flex services. MOTIS loads both, so every Denver departure shows
 * twice. A trip counts as repeated when both feeds have the same trip_id
 * calling at the same stops; the two feeds may be different versions, so times
 * can differ. It is removed from the feed that has more trips, which keeps the
 * main feed whole and leaves the other with only what it adds. Routes left without trips go too, so the realtime matcher can't
 * add the dropped trips back as new ones. Feeds that are exact copies of each
 * other are left alone.
 *
 * Usage: bun run import/dedupe-feed-trips.ts [--dir ./data/gtfs] [--dry-run]
 */
import { readdirSync, renameSync, writeFileSync } from 'fs'
import { basename, join } from 'path'
import { parseArgs } from 'util'
import JSZip from 'jszip'
import { csvCells, headerIndex, parseCsvRows, serializeCsvRows } from '../src/lib/csv'

/** One FNV-1a style lane over a stop id, closed with a separator so "AB","C" and "A","BC" differ. */
function fold(h: number, s: string, prime: number): number {
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), prime)
  return Math.imul(h ^ 0x1f, prime)
}

const LANES = [[0x811c9dc5, 0x01000193], [0x9747b28c, 0x5bd1e995]] as const

function digest(stops: Iterable<string>): string {
  let a: number = LANES[0][0], b: number = LANES[1][0], n = 0
  for (const s of stops) { a = fold(a, s, LANES[0][1]); b = fold(b, s, LANES[1][1]); n++ }
  return `${n}:${a >>> 0}:${b >>> 0}`
}

type Lines = () => Iterable<string> | AsyncIterable<string>

async function* stopTimeRows(lines: Lines): AsyncGenerator<[string, number, string]> {
  let col: number[] | undefined
  for await (const raw of lines()) {
    const line = raw.endsWith('\r') ? raw.slice(0, -1) : raw
    if (!line) continue
    const cells = csvCells(line)
    if (!col) {
      const header = headerIndex(cells)
      col = ['trip_id', 'stop_id', 'stop_sequence'].map(c => header.get(c) ?? -1)
      continue
    }
    const id = cells[col[0]!]?.trim()
    if (id) yield [id, Number(cells[col[2]!]), cells[col[1]!]?.trim() ?? '']
  }
}

function* textLines(text: string): Generator<string> {
  for (let start = 0; start < text.length;) {
    let end = text.indexOf('\n', start)
    if (end === -1) end = text.length
    yield text.slice(start, end)
    start = end + 1
  }
}

/**
 * A digest of each trip's stops in order, keyed by trip_id. Reads the rows twice at most;
 * only trips listed out of order are held row by row.
 */
export async function tripSignatures(stopTimes: string | Lines): Promise<Map<string, string>> {
  const lines = typeof stopTimes === 'string' ? () => textLines(stopTimes) : stopTimes
  const running = new Map<string, { seq: number; a: number; b: number; n: number }>()
  const unordered = new Set<string>()
  for await (const [id, seq, stop] of stopTimeRows(lines)) {
    const t = running.get(id)
    if (!t) running.set(id, { seq, a: fold(LANES[0][0], stop, LANES[0][1]), b: fold(LANES[1][0], stop, LANES[1][1]), n: 1 })
    else if (seq > t.seq) Object.assign(t, { seq, a: fold(t.a, stop, LANES[0][1]), b: fold(t.b, stop, LANES[1][1]), n: t.n + 1 })
    else unordered.add(id)
  }
  const out = new Map<string, string>()
  for (const [id, t] of running) if (!unordered.has(id)) out.set(id, `${t.n}:${t.a >>> 0}:${t.b >>> 0}`)
  if (!unordered.size) return out
  const calls = new Map<string, [number, string][]>()
  for await (const [id, seq, stop] of stopTimeRows(lines)) {
    if (!unordered.has(id)) continue
    let list = calls.get(id)
    if (!list) calls.set(id, (list = []))
    list.push([seq, stop])
  }
  for (const [id, list] of calls) out.set(id, digest(list.sort((a, b) => a[0] - b[0]).map(c => c[1])))
  return out
}

/** Trips of `a` that `b` runs identically. */
export function sharedTrips(a: Map<string, string>, b: Map<string, string>): Set<string> {
  const shared = new Set<string>()
  for (const [id, sig] of a) if (b.get(id) === sig) shared.add(id)
  return shared
}

/** Which of two feeds sharing trips loses them, or null for exact copies. */
export function strippedSide(aTrips: number, bTrips: number, shared: number): 'a' | 'b' | null {
  if (!shared || aTrips === bTrips) return null
  return aTrips > bTrips ? 'a' : 'b'
}

/** Rows of a CSV whose `column` passes `keep`; the header always stays. */
function filterRows(text: string, column: string, keep: (value: string) => boolean): { text: string; removed: number } {
  const rows = parseCsvRows(text)
  const col = headerIndex(rows[0] ?? []).get(column)
  if (col === undefined) return { text, removed: 0 }
  const kept = [rows[0]!, ...rows.slice(1).filter(r => !r.some(v => v !== '') || keep((r[col] ?? '').trim()))]
  return { text: serializeCsvRows(kept), removed: rows.length - kept.length }
}

/** stop_times.txt without the given trips, line by line: it is too large to parse into rows. */
function withoutTripsStopTimes(text: string, tripIds: Set<string>): string {
  const firstBreak = text.indexOf('\n')
  const col = headerIndex(parseCsvRows(text.slice(0, firstBreak))[0] ?? []).get('trip_id') ?? 0
  const out: string[] = [text.slice(0, firstBreak + 1)]
  let start = firstBreak + 1
  while (start < text.length) {
    let end = text.indexOf('\n', start)
    if (end === -1) end = text.length
    const line = text.slice(start, end + 1)
    start = end + 1
    const cells = line.includes('"') ? parseCsvRows(line)[0] ?? [] : line.split(',', col + 1)
    if (!tripIds.has((cells[col] ?? '').trim())) out.push(line)
  }
  return out.join('')
}

const findEntry = (zip: JSZip, name: string) => zip.file(name) ?? zip.file(new RegExp(`(^|/)${name}$`))[0]

async function entry(zip: JSZip, name: string) {
  const file = findEntry(zip, name)
  return file ? { name: file.name, text: await file.async('string') } : null
}

interface ChunkStream {
  on(event: 'data', fn: (chunk: Uint8Array) => void): ChunkStream
  on(event: 'error', fn: (err: unknown) => void): ChunkStream
  on(event: 'end', fn: () => void): ChunkStream
  pause(): void
  resume(): void
}

/** A zip entry's lines, inflated a chunk at a time rather than into one string. */
async function* entryLines(zip: JSZip, name: string): AsyncGenerator<string> {
  const file = findEntry(zip, name)
  if (!file) return
  // JSZip's documented ZipObject#internalStream; its typings omit it.
  const stream = (file as unknown as { internalStream(type: 'uint8array'): ChunkStream }).internalStream('uint8array')
  const chunks: Uint8Array[] = []
  let ended = false, failure: unknown, wake = () => {}
  stream
    .on('data', chunk => { chunks.push(chunk); if (chunks.length >= 64) stream.pause(); wake() })
    .on('error', err => { failure = err ?? new Error(`could not read ${name}`); wake() })
    .on('end', () => { ended = true; wake() })
  const decoder = new TextDecoder('utf-8', { ignoreBOM: true })
  let rest = ''
  for (;;) {
    if (failure) throw failure
    const chunk = chunks.shift()
    if (!chunk) {
      if (ended) break
      const woken = new Promise<void>(resolve => { wake = resolve })
      stream.resume()
      await woken
      continue
    }
    const lines = (rest + decoder.decode(chunk, { stream: true })).split('\n')
    rest = lines.pop()!
    yield* lines
  }
  rest += decoder.decode()
  if (rest) yield rest
}

const loadZip = async (path: string) => JSZip.loadAsync(await Bun.file(path).arrayBuffer())

async function zipSignatures(path: string) {
  const zip = await loadZip(path)
  return tripSignatures(() => entryLines(zip, 'stop_times.txt'))
}

/** Remove trips from a feed zip, with their stop times, frequencies and any route left empty. */
export async function stripTrips(zip: JSZip, tripIds: Set<string>) {
  const trips = await entry(zip, 'trips.txt')
  if (!trips) return
  const rows = parseCsvRows(trips.text)
  const col = headerIndex(rows[0] ?? [])
  const tripCol = col.get('trip_id')!, routeCol = col.get('route_id')!
  const routesLeft = new Set(rows.slice(1).filter(r => !tripIds.has((r[tripCol] ?? '').trim())).map(r => (r[routeCol] ?? '').trim()))
  zip.file(trips.name, filterRows(trips.text, 'trip_id', id => !tripIds.has(id)).text)

  const stopTimes = await entry(zip, 'stop_times.txt')
  if (stopTimes) zip.file(stopTimes.name, withoutTripsStopTimes(stopTimes.text, tripIds))
  const frequencies = await entry(zip, 'frequencies.txt')
  if (frequencies) zip.file(frequencies.name, filterRows(frequencies.text, 'trip_id', id => !tripIds.has(id)).text)
  const routes = await entry(zip, 'routes.txt')
  if (routes) zip.file(routes.name, filterRows(routes.text, 'route_id', id => routesLeft.has(id)).text)
}

async function agencyNames(zip: JSZip): Promise<string[]> {
  const agency = await entry(zip, 'agency.txt')
  if (!agency) return []
  const rows = parseCsvRows(agency.text)
  const col = headerIndex(rows[0] ?? []).get('agency_name')
  return col === undefined ? [] : rows.slice(1).map(r => (r[col] ?? '').trim().toLowerCase()).filter(Boolean)
}

/** Dedupe every pair of zips that name a common agency. */
export async function dedupeFeedTrips(zipPaths: string[], options: { dryRun?: boolean } = {}) {
  const byAgency = new Map<string, string[]>()
  for (const path of zipPaths) {
    try {
      const zip = await loadZip(path)
      for (const name of new Set(await agencyNames(zip))) byAgency.set(name, [...(byAgency.get(name) ?? []), path])
    } catch {}
  }

  const pairs = new Set<string>()
  for (const paths of byAgency.values()) {
    for (let i = 0; i < paths.length; i++) for (let j = i + 1; j < paths.length; j++) pairs.add([paths[i], paths[j]].sort().join('\n'))
  }

  // A feed's signatures are kept until its last pair, so a feed paired many times is inflated once.
  const pending = new Map<string, number>()
  for (const pair of pairs) for (const path of pair.split('\n')) pending.set(path, (pending.get(path) ?? 0) + 1)
  const kept = new Map<string, Map<string, string>>()
  const signatures = async (path: string) => {
    const sigs = kept.get(path) ?? await zipSignatures(path)
    const left = pending.get(path)! - 1
    pending.set(path, left)
    if (left > 0) kept.set(path, sigs)
    else kept.delete(path)
    return sigs
  }

  let removed = 0
  for (const pair of pairs) {
    const [a, b] = pair.split('\n') as [string, string]
    const sigA = await signatures(a)
    const sigB = await signatures(b)
    const shared = sharedTrips(sigA, sigB)
    const side = strippedSide(sigA.size, sigB.size, shared.size)
    if (!side) {
      if (shared.size) console.log(`  – ${basename(a)} and ${basename(b)} are copies of each other (${shared.size} trips); left alone`)
      continue
    }
    const [path, other] = side === 'a' ? [a, b] : [b, a]
    console.log(`  ✓ ${basename(path)}: dropped ${shared.size} trips ${basename(other)} already runs`)
    removed += shared.size
    if (options.dryRun) continue
    kept.delete(path)
    const zip = await loadZip(path)
    await stripTrips(zip, shared)
    const tmp = `${path}.tmp-${process.pid}`
    writeFileSync(tmp, await zip.generateAsync({ type: 'nodebuffer', compression: 'DEFLATE' }))
    renameSync(tmp, path)
  }
  console.log(`  repeated trips: ${removed} dropped`)
  return removed
}

if (import.meta.main) {
  const { values } = parseArgs({
    args: Bun.argv.slice(2),
    options: {
      dir: { type: 'string', default: './data/gtfs' },
      'dry-run': { type: 'boolean', default: false },
    },
  })
  const dir = values.dir!
  await dedupeFeedTrips(readdirSync(dir).filter(f => f.endsWith('.zip')).map(f => join(dir, f)), { dryRun: values['dry-run'] })
  process.exit(0)
}
