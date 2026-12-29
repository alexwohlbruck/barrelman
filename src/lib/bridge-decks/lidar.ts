import { clashes, lurches } from '../structure-audit/decks'
import type { Deck } from './build'
import { deckDefects } from './continuity'
import { profileIssues, round } from '../structure-audit/profile'
import { along, beside, box, grow, lngLat, MAX_GRADE, meet, type Chain, type Point } from './profile'
import { OFF, readSurveyed, type Surveyed } from './surveyed'

type Lower = { ways: number[]; open: number; paired: number }
export type Reading = Surveyed & { id: string; year: number; survey: string; lower?: Lower }
export type Member = { id: string; covered: string | null; dates: (string | null)[] }
export type Lidar = { profiles: Map<string, Reading>; members: Map<number, Member> }

/** Fail the build before writing any cells if the survey file is broken. */
export function readLidar(text: string): Map<string, Reading> {
  const profiles = new Map<string, Reading>()
  for (const row of text.split('\n')) {
    if (!row.trim()) continue
    const r = JSON.parse(row)
    const parsed = readSurveyed({ datum: r?.datum, roadways: [r] })
    if ('skip' in parsed || r.datum !== 'NAVD88' || typeof r.id !== 'string' || !r.id || profiles.has(r.id) ||
        !r.ways.length || typeof r.survey !== 'string' || !r.survey || !Number.isInteger(r.year) ||
        r.year < 1999 || r.year > new Date().getUTCFullYear() || !Number.isInteger(r.seen) || r.seen < 5)
      throw new Error(`Invalid or duplicate lidar reading for ${r?.id}`)
    const lower = r.lower
    if (lower !== undefined && (!Array.isArray(lower?.ways) || !lower.ways.length ||
        !lower.ways.every((w: number) => r.ways.includes(w)) || !Number.isInteger(lower.open) || lower.open < 5 ||
        !Number.isInteger(lower.paired) || lower.paired < 5 || lower.paired + lower.open > r.seen))
      throw new Error(`Invalid lower-surface evidence for ${r.id}`)
    profiles.set(r.id, { ...parsed[0], id: r.id, survey: r.survey, year: r.year, lower })
  }
  if (!profiles.size) throw new Error('Empty lidar file')
  return profiles
}

type Surface = {
  chain: Pick<Chain, 'ways' | 'kind' | 'layer' | 'points' | 'edges' | 'sides'>
  grounded: [boolean, boolean]
  g: number[]
  pins: { surveyed?: boolean }[]
  z: number[]
  on: { deck: Surface; at: Point }[]
}

/** Check each assumption again on the current OSM snapshot. */
function mismatch(r: Reading, s: Surface, members: Lidar['members']): string | null {
  const c = s.chain
  if (s.pins.some(p => p.surveyed)) return 'landmark survey'
  if (r.kind !== c.kind || r.layer !== c.layer || r.ways.join() !== c.ways.join()) return 'changed kind, layer or ways'
  if (r.line.length !== c.points.length || !c.points.every((p, i) => {
    const [x, y] = lngLat(p)
    const [lng, lat] = r.line[i]
    return Math.abs(x - lng) <= 5.01e-8 && Math.abs(y - lat) <= 5.01e-8
  })) return 'changed centreline'
  for (const id of r.ways) {
    const m = members.get(id)
    if (!m) return 'missing way'
    const covered = !!m.covered && m.covered !== 'no'
    if (covered !== (r.lower?.ways.includes(id) ?? false)) return 'changed cover'
    for (const date of m.dates) {
      if (date === null) continue
      const years = date.match(/(?<!\d)\d{4}(?!\d)/g)
      if (!years) return 'unclear bridge date'
      if (years.some(y => Number(y) >= r.year)) return 'flight not later than bridge'
    }
  }
  return null
}

function height(s: Surface, at: Point, z = s.z): number {
  const { segment: i, t } = beside(s.chain.points, at)
  return z[i - 1] * (1 - t) + z[i] * t
}

/** Where a measured deck continues onto an unmeasured one, keep their
 * shared endpoint. A cubic eases the correction to zero with no abrupt
 * change of grade. Its peak slope is 1.5 times the average. */
function meetEnd(s: Surface, at: Point, z: number[]) {
  const points = s.chain.points
  const end = points.findIndex(p => p[0] === at[0] && p[1] === at[1])
  if (end !== 0 && end !== z.length - 1) return
  const d = along(points)
  const gap = s.z[end] - z[end]
  const reach = Math.max(24, 1.5 * Math.abs(gap) / MAX_GRADE)
  for (let i = 0; i < z.length; i++) {
    const t = Math.min(1, Math.abs(d[i] - d[end]) / reach)
    z[i] += gap * (1 - t) ** 2 * (1 + 2 * t)
  }
}

// The solver's support graph misses some side-by-side joins and crossings.
// Compare the same nearby decks with and without the proposed heights.
function neighbourhood(solved: Surface[], ids: string[], proposed: Map<Surface, number[]>) {
  const bounds = solved.map(s => grow(box(s.chain.points), Math.max(...s.chain.edges) + 2))
  const changed = bounds.filter((_, i) => proposed.has(solved[i]))
  const nearby = new Map<string, Surface>()
  const decks: Deck[] = []
  for (const [i, s] of solved.entries()) {
    if (!changed.some(b => meet(b, bounds[i]))) continue
    const { points, ways, kind, layer, edges, sides } = s.chain
    nearby.set(ids[i], s)
    decks.push({
      id: ids[i], points, ways, kind, layer, edges, sides: sides ?? null, grounded: s.grounded,
      heights: s.z.map(round), ground: s.g, length: along(points)[points.length - 1],
      bridge: '', piers: [], midpoint: points[points.length >> 1], caps: null,
    })
  }
  const problems = (ds: Deck[]) => [
    ...deckDefects(ds).filter(q => q.kind === 'step' || q.kind === 'overlap'),
    ...clashes(ds), ...lurches(ds),
  ]
  const before = problems(decks)
  return (drop: Set<Surface>) => {
    const trial = decks.map(d => {
      const z = proposed.get(nearby.get(d.id)!)
      return z ? { ...d, heights: z.map(round) } : d
    })
    for (const q of problems(trial)) {
      if (before.some(r => r.kind === q.kind && r.deck === q.deck && r.other === q.other &&
        (q.kind === 'clash' ? q.size >= r.size : q.size <= r.size))) continue
      drop.add(nearby.get(q.deck)!)
      if (q.other) drop.add(nearby.get(q.other)!)
    }
  }
}

/** Pin whole measured lines after the ordinary solve, before piers, approaches
 * and meshes. A rejected deck keeps the ordinary solve, even beside a pin. */
export function pinLidar(solved: Surface[], ids: string[], lidar: Lidar): void {
  const proposed = new Map<Surface, number[]>()
  const skip = (r: Reading, reason: string) => console.warn('Skipping lidar', r.id, reason)
  const readings = new Map<Surface, Reading>()
  solved.forEach((s, i) => {
    const r = lidar.profiles.get(ids[i])
    if (!r) return
    const reason = mismatch(r, s, lidar.members)
    if (reason) return skip(r, reason)
    readings.set(s, r)
    proposed.set(s, r.line.map(p => p[2]))
  })
  for (const s of solved) for (const { deck, at } of s.on) {
    if (proposed.has(s) === proposed.has(deck)) continue
    const measured = proposed.has(s) ? s : deck
    const z = proposed.get(measured)!
    if (Math.abs(height(measured, at, z) - height(measured, at)) > 0.3)
      meetEnd(measured, at, z)
  }
  // A short ramp may have no room left for a trustworthy reading.
  for (const [s, z] of proposed) {
    const r = readings.get(s)!
    if (z.filter((h, i) => Math.abs(h - r.line[i][2]) <= OFF.height).length < Math.max(2, z.length / 2)) {
      proposed.delete(s)
      skip(r, 'too short to meet neighbour')
      continue
    }
    // Individually plausible returns can still form a sharp crest or dip.
    // Audit the actual, rounded deck, including both transitions.
    const distances = along(s.chain.points)
    const step = round(distances[distances.length - 1]) / (z.length - 1)
    const [issue] = profileIssues(z.map(round), step, s.chain.kind)
    if (issue) {
      proposed.delete(s)
      skip(r, issue.kind)
    }
  }
  // Reject both sides of a new step. Removing one proposal may expose
  // another step farther along a chain of adjoining ramps.
  if (!proposed.size) return
  const check = neighbourhood(solved, ids, proposed)
  while (proposed.size) {
    const drop = new Set<Surface>()
    for (const s of solved) for (const { deck, at } of s.on) {
      if (!proposed.has(s) && !proposed.has(deck)) continue
      const before = Math.abs(height(s, at) - height(deck, at))
      const after = Math.abs(height(s, at, proposed.get(s)) - height(deck, at, proposed.get(deck)))
      if (after > Math.max(0.3, before + 0.01)) {
        drop.add(s)
        drop.add(deck)
      }
    }
    if (!drop.size) check(drop)
    if (![...drop].some(s => proposed.has(s))) break
    for (const s of drop) if (proposed.delete(s)) skip(readings.get(s)!, 'conflict with neighbouring deck')
  }
  for (const [s, z] of proposed) s.z = z
}
