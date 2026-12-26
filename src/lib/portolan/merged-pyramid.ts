/**
 * Builds the merged pyramids, each holding many feeds a map can draw from a
 * single source, next to the per-feed pyramids they are made from. Rebuilds
 * only the tiles whose inputs changed since the last run.
 */
import { existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, unlinkSync, utimesSync, writeFileSync } from 'fs'
import { basename, dirname, join } from 'path'
import { mergeTiles } from './merge-tiles'

/** One merged pyramid per kind of network: city systems, and rail that crosses countries. */
export const TIERS = { local: '_local', intercity: '_intercity' } as const
export type TierName = keyof typeof TIERS
export const TIER_DIRS: readonly string[] = Object.values(TIERS)

/** Portolan's pyramid top. It caps a feed below it only when the feed spans a continent. */
const FULL_ZOOM = 18

/** Per column of a merged pyramid: each tile's inputs, as of the run that wrote it. */
const INPUTS_FILE = '.inputs.json'

export type IndexEntry = { feed: string; bounds?: number[]; maxzoom: number }

export type TierPlan = { name: TierName; dir: string; maxzoom: number; feeds: string[]; modes: unknown }

export type MergePlan = {
  tiers: TierPlan[]
  /** Feeds left to their own pyramids, with why. */
  left: Array<{ feed: string; reason: string }>
}

/** JSON with object keys sorted, so two equal documents compare equal as text. */
export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  if (value && typeof value === 'object') {
    return `{${Object.keys(value).sort().map(k => `${JSON.stringify(k)}:${canonicalJson((value as Record<string, unknown>)[k])}`).join(',')}}`
  }
  return JSON.stringify(value)
}

function mostCommon<T>(values: T[], key: (v: T) => string): T | undefined {
  const counts = new Map<string, { value: T; n: number }>()
  for (const v of values) {
    const k = key(v)
    const c = counts.get(k) ?? { value: v, n: 0 }
    c.n++
    counts.set(k, c)
  }
  let best: { value: T; n: number } | undefined
  for (const c of counts.values()) if (!best || c.n > best.n) best = c
  return best?.value
}

export const tierOf = (e: IndexEntry): TierName => (e.maxzoom >= FULL_ZOOM ? 'local' : 'intercity')

/**
 * Which feeds go into which merged pyramid. A source has one max zoom and its
 * layers one width per mode, so a tier takes the feeds sharing its commonest
 * max zoom and commonest `modes`; the rest keep their own pyramids.
 */
export function planMerge(index: IndexEntry[], modesOf: (feed: string) => unknown | undefined): MergePlan {
  const left: MergePlan['left'] = []
  const tiers = (Object.keys(TIERS) as TierName[]).map(name => planTier(name, index.filter(e => tierOf(e) === name), modesOf, left))
  return { tiers, left }
}

function planTier(name: TierName, members: IndexEntry[], modesOf: (feed: string) => unknown | undefined, left: MergePlan['left']): TierPlan {
  const maxzoom = mostCommon(members.map(e => e.maxzoom), String) ?? 0
  const styled = members.filter(e => e.maxzoom === maxzoom).map(e => modesOf(e.feed)).filter(m => m !== undefined)
  const modes = mostCommon(styled, canonicalJson)
  const target = modes === undefined ? null : canonicalJson(modes)
  const feeds: string[] = []
  for (const e of members) {
    const own = modesOf(e.feed)
    if (e.maxzoom !== maxzoom) left.push({ feed: e.feed, reason: `max zoom ${e.maxzoom}, not ${name}'s ${maxzoom}` })
    else if (own === undefined) left.push({ feed: e.feed, reason: 'no style manifest' })
    else if (canonicalJson(own) !== target) left.push({ feed: e.feed, reason: 'its own mode widths' })
    else feeds.push(e.feed)
  }
  return { name, dir: TIERS[name], maxzoom, feeds: feeds.sort(), modes }
}

export function unionBounds(boxes: Array<number[] | undefined>): number[] | undefined {
  const real = boxes.filter((b): b is number[] => Array.isArray(b) && b.length === 4)
  if (!real.length) return undefined
  return [
    Math.min(...real.map(b => b[0])),
    Math.min(...real.map(b => b[1])),
    Math.max(...real.map(b => b[2])),
    Math.max(...real.map(b => b[3])),
  ]
}

const numbered = (dir: string) => {
  try {
    return readdirSync(dir).filter(n => /^\d+$/.test(n)).map(Number)
  } catch {
    return []
  }
}

const tileFiles = (dir: string) => {
  try {
    return readdirSync(dir).flatMap(n => {
      const m = /^(\d+)\.mvt$/.exec(n)
      return m ? [Number(m[1])] : []
    })
  } catch {
    return []
  }
}

function readJson<T>(path: string): T | undefined {
  try {
    return JSON.parse(readFileSync(path, 'utf8')) as T
  } catch {
    return undefined
  }
}

/** Replaces a file whole, never writing through it: the tile server may be reading the old one. */
function replace(path: string, bytes: Uint8Array | string) {
  const tmp = join(dirname(path), `.${basename(path)}.${process.pid}`)
  writeFileSync(tmp, bytes)
  renameSync(tmp, path)
}

const same = (a: Uint8Array, b: Uint8Array) => a.length === b.length && a.every((v, i) => v === b[i])

/** A tile file's identity: a pyramid rebuild hard-links unchanged tiles and renames new ones in. */
const signature = (path: string) => {
  const s = statSync(path)
  return `${s.ino}:${s.size}:${Math.floor(s.mtimeMs)}`
}

export type MergeTally = { tier: TierName; feeds: number; tiles: number; written: number; removed: number; failed: number; version: string }

const TIER_NAMES: Record<TierName, string> = { local: 'Local transit', intercity: 'Intercity rail' }

function planLive(tilesDir: string): { index: IndexEntry[]; plan: MergePlan } {
  const index = readJson<IndexEntry[]>(join(tilesDir, 'index.json')) ?? []
  return { index, plan: planMerge(index, feed => readJson<{ modes?: unknown }>(join(tilesDir, feed, 'style.json'))?.modes) }
}

// Whole milliseconds: a merge is stamped with a JS Date, which has no finer
// resolution, so a member written in the same millisecond the merge started
// would otherwise read as newer than the merge that already took it in.
const mtime = (path: string) => {
  try {
    return Math.floor(statSync(path).mtimeMs)
  } catch {
    return undefined
  }
}

/**
 * Whether any merged pyramid is older than the live pyramids it is made from.
 * A merged `tiles.json` carries the start of the run that wrote it as its
 * mtime, and a failed run leaves it at the epoch so the next check retries.
 */
export function mergeIsStale(tilesDir: string): boolean {
  const { plan } = planLive(tilesDir)
  const index = mtime(join(tilesDir, 'index.json')) ?? 0
  return plan.tiers.some(tier => {
    const merged = mtime(join(tilesDir, tier.dir, 'tiles.json'))
    if (!tier.feeds.length) return existsSync(join(tilesDir, tier.dir))
    if (merged === undefined || merged < index) return true
    return tier.feeds.some(feed =>
      ['tiles.json', 'style.json'].some(file => (mtime(join(tilesDir, feed, file)) ?? 0) > merged),
    )
  })
}

/** Looks up the time zone of each of these feeds; one it does not know is absent. */
export type TimezoneLookup = (feeds: readonly string[]) => Record<string, string>

/** Brings every merged pyramid under `tilesDir` up to date with the live pyramids that `index.json` lists. */
export function mergePyramids(tilesDir: string, log: (line: string) => void = () => {}, timezonesOf: TimezoneLookup = () => ({})): MergeTally[] {
  const { index, plan } = planLive(tilesDir)
  for (const { feed, reason } of plan.left) log(`${feed}: own pyramid (${reason})`)
  return plan.tiers.map(tier => mergeTier(tilesDir, index, tier, log, timezonesOf))
}

function mergeTier(tilesDir: string, index: IndexEntry[], plan: TierPlan, log: (line: string) => void, timezonesOf: TimezoneLookup): MergeTally {
  const started = new Date()
  const out = join(tilesDir, plan.dir)
  const tally: MergeTally = { tier: plan.name, feeds: plan.feeds.length, tiles: 0, written: 0, removed: 0, failed: 0, version: '' }
  if (!plan.feeds.length) {
    rmSync(out, { recursive: true, force: true })
    return tally
  }
  mkdirSync(out, { recursive: true })

  for (let z = 0; z <= plan.maxzoom; z++) {
    const columns = new Map<number, string[]>()
    for (const feed of plan.feeds) {
      for (const x of numbered(join(tilesDir, feed, String(z)))) {
        const list = columns.get(x) ?? []
        list.push(feed)
        columns.set(x, list)
      }
    }
    for (const x of numbered(join(out, String(z)))) if (!columns.has(x)) columns.set(x, [])
    for (const [x, feeds] of [...columns].sort((a, b) => a[0] - b[0])) {
      mergeColumn(join(out, String(z), String(x)), feeds.map(feed => ({ feed, dir: join(tilesDir, feed, String(z), String(x)) })), tally, log)
    }
  }

  const tilesPath = join(out, 'tiles.json')
  const previous = readJson<{ version?: string; feeds?: string[]; timezones?: Record<string, string> }>(tilesPath)
  const changed = tally.written > 0 || tally.removed > 0 || canonicalJson(previous?.feeds ?? []) !== canonicalJson(plan.feeds)
  tally.version = !changed && previous?.version ? previous.version : Date.now().toString(36)
  const first = readJson<{ vector_layers?: unknown }>(join(tilesDir, plan.feeds[0], 'tiles.json'))
  // A zone already known stays while its feed's GTFS cannot be read.
  const known = { ...previous?.timezones, ...timezonesOf(plan.feeds) }
  const timezones = Object.fromEntries(plan.feeds.flatMap(feed => (known[feed] ? [[feed, known[feed]]] : [])))
  const tileJson = {
    tilejson: '3.0.0',
    name: TIER_NAMES[plan.name],
    minzoom: 0,
    maxzoom: plan.maxzoom,
    bounds: unionBounds(index.filter(e => plan.feeds.includes(e.feed)).map(e => e.bounds)),
    tiles: ['{z}/{x}/{y}.mvt'],
    ...(first?.vector_layers ? { vector_layers: first.vector_layers } : {}),
    feeds: plan.feeds,
    ...(Object.keys(timezones).length ? { timezones } : {}),
    version: tally.version,
  }
  replace(join(out, 'style.json'), JSON.stringify({ modes: plan.modes ?? {} }))
  replace(tilesPath, JSON.stringify(tileJson))
  const asOf = tally.failed ? new Date(0) : started
  utimesSync(tilesPath, asOf, asOf)
  return tally
}

function mergeColumn(column: string, inputs: Array<{ feed: string; dir: string }>, tally: MergeTally, log: (line: string) => void) {
  const wanted = new Map<number, Array<{ feed: string; path: string }>>()
  for (const { feed, dir } of inputs) {
    for (const y of tileFiles(dir)) {
      const list = wanted.get(y) ?? []
      list.push({ feed, path: join(dir, `${y}.mvt`) })
      wanted.set(y, list)
    }
  }
  const recordPath = join(column, INPUTS_FILE)
  const before = readJson<Record<string, string>>(recordPath) ?? {}
  if (!wanted.size) {
    if (existsSync(column)) {
      tally.removed += tileFiles(column).length
      rmSync(column, { recursive: true, force: true })
    }
    return
  }
  mkdirSync(column, { recursive: true })
  const after: Record<string, string> = {}
  for (const [y, tiles] of wanted) {
    tally.tiles++
    const target = join(column, `${y}.mvt`)
    try {
      const sig = tiles.map(t => `${t.feed}@${signature(t.path)}`).join('|')
      if (before[y] === sig && existsSync(target)) {
        after[y] = sig
        continue
      }
      const merged = mergeTiles(tiles.map(t => ({ feed: t.feed, bytes: new Uint8Array(readFileSync(t.path)) })))
      const current = existsSync(target) ? new Uint8Array(readFileSync(target)) : null
      if (!current || !same(current, merged)) {
        replace(target, merged)
        tally.written++
      }
      after[y] = sig
    } catch (error) {
      tally.failed++
      log(`${target}: ${error}`)
    }
  }
  for (const y of tileFiles(column)) {
    if (wanted.has(y)) continue
    unlinkSync(join(column, `${y}.mvt`))
    tally.removed++
  }
  if (canonicalJson(after) !== canonicalJson(before)) replace(recordPath, JSON.stringify(after))
}
