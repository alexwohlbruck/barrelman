/**
 * Portolan's OSM stop names and positions, carried onto every GTFS zip
 * barrelman imports.
 *
 * Portolan matches each feed's stops to OSM and writes the corrected names
 * ("McDowell St CityLYNX" → "McDowell Street") and bus-pole positions into the
 * zip it exports. Those exports were only ever landed by `portolan-sync`, and
 * the nightly `gtfs-watch` re-downloads each changed feed raw from Transitland
 * and overwrites it. So a feed that changed upstream lost its OSM names the
 * same night, and a deployment that never ran `portolan-sync` never had them.
 *
 * The export can't simply be copied instead: it is built from whatever zip
 * portolan last saw, often months older than the feed barrelman serves. What
 * does carry over is the per-stop correction. This diffs portolan's input
 * stops.txt against its export to get one fix per stop_id, then applies each
 * fix to the zip being imported, but only where that stop still has the name
 * (or position) portolan corrected. If the agency renamed or moved a stop
 * since, its new data wins.
 */

import { existsSync, readFileSync, statSync } from 'fs'
import { dirname, join, resolve } from 'path'

/** One stop's correction: what portolan read, and what it exported instead. */
export interface StopFix {
  fromName: string
  toName: string
  /** Set only when portolan moved the stop. */
  from?: [number, number]
  to?: [number, number]
}

export type StopFixes = Map<string, StopFix>

/** Coordinates within ~1 cm are the same point; padded GTFS repeats them with spaces. */
const SAME_POINT = 1e-7

// ── CSV ──────────────────────────────────────────────────────────────

/**
 * Split CSV text into records, keeping each record's exact source text so an
 * untouched row is written back byte for byte. Quoted cells may hold commas,
 * doubled quotes and newlines.
 */
function csvRecords(text: string): Array<{ raw: string; cells: string[] }> {
  const out: Array<{ raw: string; cells: string[] }> = []
  let i = 0
  const n = text.length
  while (i < n) {
    const start = i
    const cells: string[] = []
    let cell = ''
    let quoted = false
    for (; i < n; i++) {
      const c = text[i]
      if (quoted) {
        if (c === '"') {
          if (text[i + 1] === '"') { cell += '"'; i++ } else quoted = false
        } else cell += c
      } else if (c === '"') quoted = true
      else if (c === ',') { cells.push(cell); cell = '' }
      else if (c === '\n' || c === '\r') break
      else cell += c
    }
    cells.push(cell)
    // Line ending stays with the record it ends.
    if (text[i] === '\r') i++
    if (text[i] === '\n') i++
    out.push({ raw: text.slice(start, i), cells })
  }
  return out
}

function csvCell(value: string): string {
  return /[",\r\n]/.test(value) || value !== value.trim() ? `"${value.replace(/"/g, '""')}"` : value
}

interface StopRow {
  name: string
  lat: number
  lon: number
}

function stopRows(stopsTxt: string): Map<string, StopRow> {
  const records = csvRecords(stopsTxt.replace(/^﻿/, ''))
  const rows = new Map<string, StopRow>()
  if (!records.length) return rows
  const header = records[0].cells.map(h => h.trim())
  const id = header.indexOf('stop_id')
  const name = header.indexOf('stop_name')
  const lat = header.indexOf('stop_lat')
  const lon = header.indexOf('stop_lon')
  if (id < 0 || name < 0) return rows
  for (const r of records.slice(1)) {
    const stopId = r.cells[id]?.trim()
    if (!stopId || rows.has(stopId)) continue
    rows.set(stopId, {
      name: (r.cells[name] ?? '').trim(),
      lat: lat < 0 ? NaN : parseFloat(r.cells[lat] ?? ''),
      lon: lon < 0 ? NaN : parseFloat(r.cells[lon] ?? ''),
    })
  }
  return rows
}

const samePoint = (aLat: number, aLon: number, b: [number, number]) =>
  Math.abs(aLat - b[0]) < SAME_POINT && Math.abs(aLon - b[1]) < SAME_POINT

// ── Diff and apply ──────────────────────────────────────────────────

/**
 * The corrections portolan made: every stop whose name or position differs
 * between the stops.txt it read and the one it exported.
 */
export function diffStopFixes(inputStopsTxt: string, exportStopsTxt: string): StopFixes {
  const before = stopRows(inputStopsTxt)
  const after = stopRows(exportStopsTxt)
  const fixes: StopFixes = new Map()
  for (const [stopId, a] of after) {
    const b = before.get(stopId)
    if (!b) continue
    const renamed = a.name !== '' && a.name !== b.name
    const moved = [a.lat, a.lon, b.lat, b.lon].every(Number.isFinite) && !samePoint(a.lat, a.lon, [b.lat, b.lon])
    if (!renamed && !moved) continue
    fixes.set(stopId, {
      fromName: b.name,
      toName: renamed ? a.name : b.name,
      ...(moved ? { from: [b.lat, b.lon] as [number, number], to: [a.lat, a.lon] as [number, number] } : {}),
    })
  }
  return fixes
}

/**
 * Rewrite stops.txt with the fixes that still apply. A stop is renamed only if
 * it still carries the name portolan corrected, and moved only if it is still
 * where portolan found it. Every other row is copied unchanged.
 */
export interface AppliedStopFixes {
  text: string
  renamed: number
  moved: number
  /** Each changed stop, with the name and position it now has. */
  changes: Array<{ stopId: string; name: string; lat: number; lon: number }>
}

export function applyStopFixes(stopsTxt: string, fixes: StopFixes): AppliedStopFixes {
  let renamed = 0
  let moved = 0
  const changes: AppliedStopFixes['changes'] = []
  const unchanged = () => ({ text: stopsTxt, renamed: 0, moved: 0, changes: [] })
  if (!fixes.size) return unchanged()
  const bom = stopsTxt.startsWith('﻿') ? '﻿' : ''
  const records = csvRecords(bom ? stopsTxt.slice(1) : stopsTxt)
  if (!records.length) return unchanged()
  const header = records[0].cells.map(h => h.trim())
  const id = header.indexOf('stop_id')
  const name = header.indexOf('stop_name')
  const lat = header.indexOf('stop_lat')
  const lon = header.indexOf('stop_lon')
  if (id < 0 || name < 0) return unchanged()

  const parts = [bom + records[0].raw]
  for (const r of records.slice(1)) {
    const stopId = r.cells[id]?.trim() ?? ''
    const fix = fixes.get(stopId)
    if (!fix) { parts.push(r.raw); continue }
    const cells = [...r.cells]
    let changed = false
    if (fix.toName !== fix.fromName && (cells[name] ?? '').trim() === fix.fromName) {
      cells[name] = fix.toName
      renamed++
      changed = true
    }
    if (fix.from && fix.to && lat >= 0 && lon >= 0 &&
        samePoint(parseFloat(cells[lat] ?? ''), parseFloat(cells[lon] ?? ''), fix.from)) {
      cells[lat] = String(fix.to[0])
      cells[lon] = String(fix.to[1])
      moved++
      changed = true
    }
    if (!changed) { parts.push(r.raw); continue }
    changes.push({
      stopId,
      name: (cells[name] ?? '').trim(),
      lat: lat >= 0 ? parseFloat(cells[lat] ?? '') : NaN,
      lon: lon >= 0 ? parseFloat(cells[lon] ?? '') : NaN,
    })
    const eol = r.raw.match(/\r?\n$/)?.[0] ?? ''
    parts.push(cells.map(csvCell).join(',') + eol)
  }
  return { text: parts.join(''), renamed, moved, changes }
}

// ── Reading portolan's workspace ────────────────────────────────────

/**
 * Where portolan's workspace lives: PORTOLAN_WORKSPACE (set in barrelman-ops),
 * else two levels above PORTOLAN_TILES_DIR (set in the API, `<ws>/build/tiles`).
 */
export function resolvePortolanWorkspace(override?: string): string {
  if (override) return resolve(override)
  if (process.env.PORTOLAN_WORKSPACE) return resolve(process.env.PORTOLAN_WORKSPACE)
  if (process.env.PORTOLAN_TILES_DIR) return resolve(dirname(dirname(resolve(process.env.PORTOLAN_TILES_DIR))))
  return resolve('./data/portolan')
}

interface FeedEntry {
  gtfs?: string | string[]
  onestop?: string
  derived?: boolean
}

interface Registry {
  feeds: Record<string, FeedEntry>
  byOnestop: Map<string, string[]>
}

let configCache: { path: string; mtimeMs: number; registry: Registry } | null = null

/** portolan.json's feeds, and their keys per onestop id, standalone feeds first. Cached until the file changes. */
function registry(workspace: string): Registry {
  const path = join(workspace, 'portolan.json')
  if (!existsSync(path)) return { feeds: {}, byOnestop: new Map() }
  const mtimeMs = statSync(path).mtimeMs
  if (configCache?.path === path && configCache.mtimeMs === mtimeMs) return configCache.registry
  const feeds = (JSON.parse(readFileSync(path, 'utf8')) as { feeds?: Record<string, FeedEntry> }).feeds ?? {}
  const byOnestop = new Map<string, string[]>()
  const entries = Object.entries(feeds).sort(([, a], [, b]) => Number(!!a?.derived) - Number(!!b?.derived))
  for (const [key, entry] of entries) {
    if (!entry?.onestop) continue
    const keys = byOnestop.get(entry.onestop) ?? []
    keys.push(key)
    byOnestop.set(entry.onestop, keys)
  }
  configCache = { path, mtimeMs, registry: { feeds, byOnestop } }
  return configCache.registry
}

async function zipStopsTxt(path: string): Promise<string | null> {
  if (!existsSync(path)) return null
  const JSZip = (await import('jszip')).default
  const zip = await JSZip.loadAsync(await Bun.file(path).arrayBuffer())
  const file = zip.file('stops.txt') ?? Object.values(zip.files).find(f => !f.dir && f.name.endsWith('/stops.txt'))
  return file ? file.async('string') : null
}

/**
 * The stop corrections portolan exported for a feed, looked up by onestop id.
 * Null when portolan has no single-zip feed with that id, or hasn't exported it.
 */
export async function loadPortolanStopFixes(onestopId: string | null | undefined, workspace = resolvePortolanWorkspace()): Promise<StopFixes | null> {
  if (!onestopId) return null
  let reg: Registry
  try {
    reg = registry(workspace)
  } catch {
    return null
  }
  for (const key of reg.byOnestop.get(onestopId) ?? []) {
    const entry = reg.feeds[key]
    // A group's export merges several feeds; only a feed's own export diffs
    // cleanly against the one zip it was built from.
    const gtfs = Array.isArray(entry?.gtfs) ? (entry.gtfs.length === 1 ? entry.gtfs[0] : undefined) : entry?.gtfs
    if (!gtfs) continue
    const [input, exported] = await Promise.all([
      zipStopsTxt(resolve(workspace, gtfs)),
      zipStopsTxt(join(workspace, 'build/export', `${key}.zip`)),
    ])
    if (input == null || exported == null) continue
    return diffStopFixes(input, exported)
  }
  return null
}

/**
 * Apply portolan's stop corrections for `onestopId` to a GTFS zip buffer.
 * Returns the buffer unchanged when there is nothing to apply.
 */
export async function applyPortolanStopNames(
  buffer: ArrayBuffer,
  onestopId: string | null | undefined,
  workspace?: string,
): Promise<{ buffer: ArrayBuffer } & Omit<AppliedStopFixes, 'text'>> {
  const none = { buffer, renamed: 0, moved: 0, changes: [] }
  const fixes = await loadPortolanStopFixes(onestopId, workspace)
  if (!fixes?.size) return none
  const JSZip = (await import('jszip')).default
  const zip = await JSZip.loadAsync(buffer)
  const file = zip.file('stops.txt')
  if (!file) return none
  const { text, ...applied } = applyStopFixes(await file.async('string'), fixes)
  if (!applied.changes.length) return none
  zip.file('stops.txt', text)
  const out = await zip.generateAsync({ type: 'arraybuffer', compression: 'DEFLATE', compressionOptions: { level: 6 } })
  return { buffer: out, ...applied }
}
