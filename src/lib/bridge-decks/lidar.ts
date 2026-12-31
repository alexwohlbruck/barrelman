import { createHash } from 'node:crypto'
import { clashes, lurches } from '../structure-audit/decks'
import { gapOf, LEVEL, overs, ROOM, wronged } from '../structure-audit/order'
import type { Deck } from './build'
import { deckDefects } from './continuity'
import { CHORD, GRADE, profileIssues, round } from '../structure-audit/profile'
import { along, beside, box, covers, fair, grow, PINNED, lngLat, mercator, metresPerUnit, MAX_GRADE, meet, sideAt, type Chain, type Point } from './profile'
import { OFF, readSurveyed, type Surveyed } from './surveyed'

type Lower = { ways: number[]; open: number; paired: number; peer?: string }
export type Reading = Surveyed & { id: string; year: number; survey: string; lower?: Lower; alternate?: number[] }
export type Member = { id: string; covered: string | null; dates: (string | null)[] }
type Tunnel = { a: Point; b: Point; length: number }
export type Lidar = { tunnels?: Tunnel[]; profiles: Map<string, Reading>; members: Map<number, Member> }

/** Largest profile file read: about fifty thousand decks. */
export const LIDAR_BYTES = 64 * 1024 * 1024

const sha256 = (text: string) => createHash('sha256').update(text).digest('hex')

/** Profiles behind the line that says how many there are and what they hash to, as the reader writes them. */
export const sealLidar = (rows: string): string => {
  const body = rows.trimEnd() ? rows.trimEnd() + '\n' : ''
  return JSON.stringify({ decks: body.split('\n').length - 1, sha256: sha256(body) }) + '\n' + body
}

/** The profiles of a file, all or none: one cut off, edited or mixed up is refused before anything is built from it. */
export function readLidar(text: string): Map<string, Reading> {
  const profiles = new Map<string, Reading>()
  const end = text.indexOf('\n')
  const body = text.slice(end + 1)
  let seal: { decks?: unknown; sha256?: unknown } | null = null
  try { seal = JSON.parse(text.slice(0, end)) } catch { /* Refused below. */ }
  if (end < 0 || !Number.isInteger(seal?.decks) || typeof seal?.sha256 !== 'string') throw new Error('Lidar file has no line with its count and checksum')
  if (sha256(body) !== seal.sha256) throw new Error('Lidar file does not match its checksum: cut off or changed')
  for (const row of body.split('\n')) {
    if (!row.trim()) continue
    const r = JSON.parse(row)
    const parsed = readSurveyed({ datum: r?.datum, roadways: [r] })
    if ('skip' in parsed || r.datum !== 'NAVD88' || typeof r.id !== 'string' || !r.id || profiles.has(r.id) ||
        !r.ways.length || typeof r.survey !== 'string' || !r.survey || !Number.isInteger(r.year) ||
        r.year < 1999 || r.year > new Date().getUTCFullYear() || !Number.isInteger(r.seen) || r.seen < 5)
      throw new Error(`Invalid or duplicate lidar reading for ${r?.id}`)
    const lower = r.lower
    if (lower !== undefined && (!Array.isArray(lower?.ways) || !lower.ways.length ||
        !lower.ways.every((w: number) => r.ways.includes(w)) || !Number.isInteger(lower.open) || lower.open < 0 ||
        (lower.open < 5 && (typeof lower.peer !== 'string' || !lower.peer)) ||
        !Number.isInteger(lower.paired) || lower.paired < 5 || lower.paired + lower.open > r.seen))
      throw new Error(`Invalid lower-surface evidence for ${r.id}`)
    const alternate = r.alternate
    if (alternate !== undefined && (lower || !Array.isArray(alternate) || alternate.length !== r.line.length ||
        !alternate.every((z: number) => Number.isFinite(z) && z > -430 && z < 6000)))
      throw new Error(`Invalid alternate level for ${r.id}`)
    profiles.set(r.id, { ...parsed[0], id: r.id, survey: r.survey, year: r.year, lower, alternate })
  }
  if (!profiles.size) throw new Error('Empty lidar file')
  if (profiles.size !== seal.decks) throw new Error(`Lidar file says ${seal.decks} decks and holds ${profiles.size}`)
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

/** What the deck build knows of the ground around a deck, asked with the very decks it gave. */
export type Site = {
  /** Whether OSM gives the deck a height, on a node or way of it or on its bridge. */
  mapped?: (s: any) => boolean
  /** The ways on the ground a deck passes over: how far along it, in metres, and their level. */
  under?: (s: any) => { at: number; level: number; kind: keyof typeof ROOM }[]
  /** Metres that are left between an end of a deck on the ground and the road beyond, in each map drawn from it: 0 where the map takes it up. */
  steps?: (s: any, end: 0 | 1, heights: (s: any) => number[]) => number[]
}

/** Check each assumption again on the current OSM snapshot. */
function mismatch(r: Reading, s: Surface, members: Lidar['members'], mapped = false): string | null {
  const c = s.chain
  if (s.pins.length) return s.pins.some(p => p.surveyed) ? 'landmark survey' : 'height mapped in OSM'
  if (mapped) return 'height mapped in OSM'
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

type End = { s: Surface; index: number }
type Link = { next: string; length: number }

/** Follow only unique continuations. OSM can split a tunnel over several
 * ways. A branch, cycle or an unseen far portal supplies no evidence. */
function selectLevel(readings: Map<Surface, Reading>, tunnels: Tunnel[]) {
  const ends = new Map<string, End[]>()
  const links = new Map<string, Link[]>()
  for (const s of readings.keys()) {
    const points = s.chain.points
    for (const index of [0, points.length - 1]) {
      const key = points[index].join()
      ends.set(key, [...(ends.get(key) ?? []), { s, index }])
    }
  }
  for (const { a, b, length } of tunnels) {
    const x = a.join(), y = b.join()
    links.set(x, [...(links.get(x) ?? []), { next: y, length }])
    links.set(y, [...(links.get(y) ?? []), { next: x, length }])
  }
  function beyond(s: Surface, index: number) {
    let at = s.chain.points[index].join(), length = 0
    const visited = new Set<string>()
    while (!visited.has(at)) {
      visited.add(at)
      const peers = (ends.get(at) ?? []).filter(e => e.s !== s && e.s.chain.kind === s.chain.kind)
      if (peers.length) return peers.length === 1 ? { ...peers[0], length } : null
      if (s.chain.kind !== 'road') break
      const along = (links.get(at) ?? []).filter(e => !visited.has(e.next))
      if (along.length !== 1) break
      at = along[0].next
      length += along[0].length
    }
    return null
  }
  const selected = new Map<Surface, number[]>()
  for (const [s, r] of readings) {
    if (!r.alternate) continue
    const controls: { index: number; z: number; tolerance: number }[] = []
    for (const index of [0, r.line.length - 1]) {
      const peer = beyond(s, index)
      if (!peer) continue
      const other = readings.get(peer.s)!
      if (other.alternate) continue
      controls.push({ index, z: other.line[peer.index][2], tolerance: OFF.height + MAX_GRADE * peer.length })
    }
    // Never average stacked roads. Switch only when the other measured
    // surface is the sole one that can meet every known continuation.
    if (controls.some(c => Math.abs(r.line[c.index][2] - c.z) > c.tolerance) &&
        controls.every(c => Math.abs(r.alternate![c.index] - c.z) <= c.tolerance))
      selected.set(s, r.alternate)
  }
  return selected
}

/** Metres between two roadways that are one over the other, as the reader parts them. */
const LEVELS = 2.5
/** Samples, and their share of the deck, at the height of a roadway above from which a reading is of that. */
const SEEN_ABOVE = { least: 5, share: 0.25 }

/** Metres a point lies outside the edge of a deck on its own side of it, negative within; null past its ends. */
function outside(o: Surface, p: Point): number | null {
  const near = beside(o.chain.points, p)
  return near.alongside ? near.distance - sideAt(o.chain, near.left ? 0 : 1, near.segment - 1, near.t) : null
}
const liesOn = (o: Surface, p: Point) => (outside(o, p) ?? 1) <= 0

/** Returns come from the uppermost surface: under another roadway the reader
 * can follow that one from end to end. The ordinary solve keeps the two apart,
 * so a lower deck measured at the upper one's height, or over it, was not seen
 * itself. */
function seenAbove(s: Surface, z: number[], solved: Surface[], measured: Map<Surface, number[]>): boolean {
  const points = s.chain.points
  const area = box(points)
  const over = solved.filter(o => o !== s && o.chain.layer > s.chain.layer && meet(grow(box(o.chain.points), Math.max(...o.chain.edges)), area))
  const hidden = points.filter((p, i) => over.some(o => {
    if (!liesOn(o, p)) return false
    return height(o, p) - s.z[i] >= LEVELS && z[i] - height(o, p, measured.get(o)) > -LEVELS / 2
  }))
  // A deck of three or four samples is seen by as many as it has.
  return hidden.length >= Math.min(SEEN_ABOVE.least, Math.ceil(points.length / 2)) && hidden.length >= SEEN_ABOVE.share * points.length
}

/** Metres between the edges of roadways that run side by side, and most the ordinary solve has them apart in height. */
const TWINS = { apart: 8, level: 1 }

/** The roadways of one bridge lie level. Where one is read a storey away from
 * the other, the reading that left its own roadway further behind followed a
 * truss or an elevated track over it. */
function besideTwin(s: Surface, measured: Map<Surface, number[]>): boolean {
  const { points, kind, layer, edges } = s.chain
  const z = measured.get(s)!
  const off = (o: Surface, h: number[]) => h.reduce((sum, v, i) => sum + Math.abs(v - o.z[i]), 0) / h.length
  for (const [o, h] of measured) {
    if (o === s || o.chain.kind !== kind || o.chain.layer !== layer) continue
    const own = Math.max(...edges) + TWINS.apart
    const reach = own + Math.max(...o.chain.edges)
    if (!meet(grow(box(o.chain.points), reach), box(points))) continue
    const twins = points.flatMap((p, i) => {
      return (outside(o, p) ?? Infinity) <= own && Math.abs(height(o, p) - s.z[i]) <= TWINS.level ? [Math.abs(height(o, p, h) - z[i])] : []
    })
    if (twins.length >= SEEN_ABOVE.least && 2 * twins.length >= points.length &&
        2 * twins.filter(gap => gap >= LEVELS).length > twins.length && off(s, z) > off(o, h)) return true
  }
  return false
}

/** The roadway, walkway or track beside a deck that the deck would leave by a storey, though it stays about where the
 * ordinary solve has it: that one was not read, or its reading was refused there. One corrected alone looks worse than neither. */
function leavesTwin(s: Surface, solved: Surface[], proposed: Map<Surface, number[]>): Surface | undefined {
  const { points, kind, layer, edges } = s.chain
  const track = kind === 'rail'
  const z = proposed.get(s)!
  const own = Math.max(...edges) + TWINS.apart
  return solved.find(o => {
    if (o === s || (o.chain.kind === 'rail') !== track || o.chain.layer !== layer || !meet(grow(box(o.chain.points), own + Math.max(...o.chain.edges)), box(points))) return false
    const left = points.filter((p, i) => (outside(o, p) ?? Infinity) <= own && Math.abs(height(o, p) - s.z[i]) <= TWINS.level &&
      2 * Math.abs(height(o, p, proposed.get(o)) - height(o, p)) < Math.abs(z[i] - s.z[i]) && Math.abs(height(o, p, proposed.get(o)) - z[i]) >= LEVELS)
    return left.length >= SEEN_ABOVE.least && left.length >= SEEN_ABOVE.share * Math.min(points.length, o.chain.points.length)
  })
}

function height(s: Surface, at: Point, z = s.z): number {
  const { segment: i, t } = beside(s.chain.points, at)
  return z[i - 1] * (1 - t) + z[i] * t
}

/** Ease a small survey discrepancy or a transition into the old profile.
 * The cubic has zero slope at either end and a peak slope of 1.5 times
 * the mean. An unmeasured ramp can also land mid-span. */
function join(s: Surface, at: Point, z: number[], target: number) {
  const points = s.chain.points
  const { segment: j, t } = beside(points, at)
  const gap = target - height(s, at, z)
  if (Math.abs(gap) < 0.01) return
  const d = along(points)
  const centre = d[j - 1] * (1 - t) + d[j] * t
  const reach = Math.max(24, 1.5 * Math.abs(gap) / Math.min(MAX_GRADE, GRADE[s.chain.kind] * 0.8))
  for (let i = 0; i < z.length; i++) {
    const u = Math.min(1, Math.abs(d[i] - centre) / reach)
    z[i] += gap * (1 - u) ** 2 * (1 + 2 * u)
  }
}

/** Most two decks may differ in height and still meet, in metres. */
const MET = 0.3
/** Decks the ordinary solve brings together at an end of one: OSM has three
 * and more where a road forks, while `on` names one of them. Those that go
 * on past it are `through`. */
type Node = { at: Point; decks: Surface[]; through: Surface[] }
function nodesOf(solved: Surface[]): Node[] {
  const ends = new Map<string, Node[]>()
  for (const s of solved) for (const at of [s.chain.points[0], s.chain.points[s.chain.points.length - 1]]) {
    const key = s.chain.kind + at.join()
    const levels = ends.get(key) ?? []
    ends.set(key, levels)
    const level = levels.find(n => n.decks.every(o => Math.abs(height(o, at) - height(s, at)) <= MET))
    if (!level) levels.push({ at, decks: [s], through: [] })
    else if (!level.decks.includes(s)) level.decks.push(s)
  }
  const nodes = [...ends.values()].flat()
  const bounds = solved.map(s => grow(box(s.chain.points), Math.max(...s.chain.edges)))
  for (const { at, decks, through } of nodes) for (const [i, o] of solved.entries()) {
    if (o.chain.kind !== decks[0].chain.kind || !covers(bounds[i], at) || decks.includes(o)) continue
    if (liesOn(o, at) && Math.abs(height(o, at) - height(decks[0], at)) <= MET) through.push(o)
  }
  return nodes.filter(n => n.decks.length + n.through.length > 1)
}

/** From where it ends on another deck, a deck lies in that one for as long as
 * its line runs within it, and eases to its own height from there on. */
function follow(s: Surface, at: Point, z: number[], o: Surface, on: number[]) {
  const points = s.chain.points
  const order = points.map((_, i) => i)
  if (points[0] !== at && points[0].join() !== at.join()) order.reverse()
  let last = -1
  for (const i of order) {
    if (!liesOn(o, points[i]) || Math.abs(height(o, points[i], on) - z[i]) >= LEVELS) break
    last = i
  }
  if (last < 0) return
  const within = order.slice(0, order.indexOf(last) + 1)
  const heights = within.map(i => height(o, points[i], on))
  join(s, points[last], z, heights[heights.length - 1])
  for (const [k, i] of within.entries()) z[i] = heights[k]
}

function joinLines(solved: Surface[], nodes: Node[], proposed: Map<Surface, number[]>) {
  const joined = new Set<string>()
  for (const { at, decks, through } of nodes) {
    const read = decks.filter(s => proposed.has(s))
    for (const s of read) joined.add(s.chain.ways.join() + '@' + at.join())
    const still = [...through, ...decks].find(s => !proposed.has(s))
    const heights = read.map(s => height(s, at, proposed.get(s)))
    // An unmeasured deck stays where it is, and a road that goes on controls
    // what ends on it. Measured ends share what is between them.
    const z = still ? height(still, at) : through.length ? height(through[0], at, proposed.get(through[0])) : heights.reduce((sum, h) => sum + h, 0) / heights.length
    if (!still && heights.some(h => Math.abs(h - z) >= LEVELS / (through.length ? 1 : 2))) continue
    for (const s of [...read, ...through.filter(o => still && proposed.has(o))]) join(s, at, proposed.get(s)!, z)
    const [main, ...rest] = [...through, ...decks]
    for (const s of rest) if (proposed.has(s) && decks.includes(s)) follow(s, at, proposed.get(s)!, main, proposed.get(main) ?? main.z)
  }
  for (const s of solved) for (const { deck, at } of s.on) {
    if (joined.has(s.chain.ways.join() + '@' + at.join())) continue
    const a = proposed.get(s), b = proposed.get(deck)
    // At a merge the through road controls the ramp.
    if (a && b) {
      const y = height(deck, at, b)
      if (Math.abs(height(s, at, a) - y) < LEVELS) join(s, at, a, y)
    } else if (a) join(s, at, a, height(s, at))
    else if (b) join(deck, at, b, height(deck, at))
  }
}

/** Retain the ordinary profile locally at an unresolved crossing or merge.
 * Keep a whole audit chord there and taper back into observed heights.
 * Never adjust the other road unless it too has a survey. */
function hold(s: Surface, z: number[], at: Point) {
  const points = s.chain.points
  const d = along(points)
  const { segment: j, t } = beside(points, at)
  const centre = d[j - 1] * (1 - t) + d[j] * t
  const gap = Math.abs(height(s, at, z) - height(s, at))
  const reach = Math.max(48, 1.5 * gap / Math.min(MAX_GRADE, GRADE[s.chain.kind] * 0.8))
  for (let i = 0; i < z.length; i++) {
    const u = Math.max(0, Math.min(1, (Math.abs(d[i] - centre) - CHORD - 3) / reach))
    z[i] += (s.z[i] - z[i]) * (1 - u) ** 2 * (1 + 2 * u)
  }
}

function checked(s: Surface, z: number[], measured: number[]): string | number[] {
  const matches = (h: number[]) => h.filter((v, i) => Math.abs(v - measured[i]) <= OFF.height).length
  const required = Math.max(2, Math.min(5, z.length / 2))
  const distances = along(s.chain.points)
  const step = round(distances[distances.length - 1]) / (z.length - 1)
  if (matches(z) < required)
    return 'too short to meet neighbour'
  const issues = (h: number[]) => profileIssues(h.map(round), step, s.chain.kind)
  const problems = issues(z)
  if (!problems.length) return z
  // A steep, real railway can exceed the nominal limit even when the
  // existing solver is steeper. Require no additional or worse warnings.
  const baseline = issues(s.z)
  function improved() {
    if (problems.length > baseline.length) return false
    const remaining = baseline.slice()
    for (const issue of problems) {
      const match = remaining.findIndex(b => b.kind === issue.kind &&
        (b.kind === 'kink' ? b.size <= issue.size : Math.abs(b.size) >= Math.abs(issue.size)))
      if (match < 0) return false
      remaining.splice(match, 1)
    }
    return true
  }
  if (improved()) return z
  // Scattered returns can put a slight kink in a real grade. Try the
  // solver's vertical curve while holding both ends and limiting motion.
  const weight = z.map((_, i) => i === 0 || i === z.length - 1 ? PINNED : 1)
  for (const span of [24, 48, 72, 100, 150]) {
    const curve = fair(z, distances, { weight }, span)
    if (curve.every((v, i) => v >= Math.min(z[i], measured[i]) - OFF.height && v <= Math.max(z[i], measured[i]) + OFF.height) &&
        matches(curve) >= required &&
        !profileIssues(curve.map(round), step, s.chain.kind).length) return curve
  }
  return problems[0].kind
}

type Conflict = (s: Surface, at: Point, reason: string) => void

// The solver's support graph misses some side-by-side joins and crossings.
// Compare the same nearby decks with and without the proposed heights.
function neighbourhood(solved: Surface[], ids: string[], measured: Map<Surface, number[]>) {
  const bounds = solved.map(s => grow(box(s.chain.points), Math.max(...s.chain.edges) + 2))
  const changed = bounds.filter((_, i) => measured.has(solved[i]))
  const nearby = new Map<string, Surface>()
  const decks: Deck[] = []
  const near: Surface[] = []
  for (const [i, s] of solved.entries()) {
    if (!changed.some(b => meet(b, bounds[i]))) continue
    const { points, ways, kind, layer, edges, sides } = s.chain
    nearby.set(ids[i], s)
    near.push(s)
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
  // Match worst first, once per occurrence. A single old overlap must
  // not excuse several new ledges between the same pair of roads.
  const severity = (q: { kind: string; size: number }) => q.kind === 'clash' ? -q.size : q.size
  const worstFirst = (a: { kind: string; size: number }, b: typeof a) => severity(b) - severity(a)
  const before = problems(decks).sort(worstFirst)
  const places = overs(decks, i => measured.has(near[i]))
  return (conflict: Conflict, proposed: Map<Surface, number[]>) => {
    for (const o of places) {
      const [a, b] = [near[o.a], near[o.b]]
      const [p, q] = [proposed.get(a), proposed.get(b)]
      if (!p && !q) continue
      const wrong = wronged(gapOf(o, a.z, b.z), gapOf(o, p ?? a.z, q ?? b.z), [decks[o.a], decks[o.b]], o.crossing)
      if (!wrong) continue
      const what = wrong === 'order' ? 'changed places with ' : 'too near '
      conflict(a, o.at, what + decks[o.b].id)
      conflict(b, o.at, what + decks[o.a].id)
    }
    const trial = decks.map(d => {
      const z = proposed.get(nearby.get(d.id)!)
      return z ? { ...d, heights: z.map(round) } : d
    })
    const remaining = before.slice()
    for (const q of problems(trial).sort(worstFirst)) {
      const match = remaining.findIndex(r => r.kind === q.kind && r.deck === q.deck && r.other === q.other &&
        severity(q) <= severity(r))
      if (match >= 0) {
        remaining.splice(match, 1)
        continue
      }
      const at = mercator(...q.at)
      conflict(nearby.get(q.deck)!, at, q.kind + ' with ' + q.other)
      if (q.other) conflict(nearby.get(q.other)!, at, q.kind + ' with ' + q.deck)
    }
  }
}

/** Metres from which a step at a landing shows, and by which a way under a deck may come nearer. */
const STEP = { shows: 0.5, nearer: 0.1 }

/** Refuse what a reading would do to the ground around its deck: come down on a way it passes over, or end off the road it lands on. */
function atGround(s: Surface, z: number[], site: Site, heights: (s: Surface) => number[], conflict: Conflict) {
  const points = s.chain.points
  const d = along(points)
  const at = (h: number[], m: number) => {
    const i = Math.max(1, d.findIndex(v => v >= m))
    return h[i - 1] + ((h[i] - h[i - 1]) * (m - d[i - 1])) / (d[i] - d[i - 1] || 1)
  }
  for (const { at: m, level, kind } of site.under?.(s) ?? []) {
    const [was, now] = [at(s.z, m) - level, at(z, m) - level]
    if (was < LEVEL.two || now >= Math.min(was, ROOM[kind]) - STEP.nearer) continue
    const i = Math.max(1, d.findIndex(v => v >= m)), t = (m - d[i - 1]) / (d[i] - d[i - 1] || 1)
    conflict(s, [points[i - 1][0] + (points[i][0] - points[i - 1][0]) * t, points[i - 1][1] + (points[i][1] - points[i - 1][1]) * t], `too near the ${kind} under it`)
  }
  for (const end of [0, 1] as const) {
    if (!site.steps || !s.grounded[end]) continue
    const [was, now] = [site.steps(s, end, o => o.z), site.steps(s, end, heights)]
    if (now.some((v, i) => v > STEP.shows && was[i] <= STEP.shows)) conflict(s, points[end ? points.length - 1 : 0], 'a step at its landing')
  }
}

/** Pin whole measured lines after the ordinary solve, before piers, approaches
 * and meshes. A rejected deck keeps the ordinary solve, even beside a pin. */
export function pinLidar(solved: Surface[], ids: string[], lidar: Lidar, site: Site = {}): void {
  const proposed = new Map<Surface, number[]>()
  const skip = (r: Reading, reason: string) => console.warn('Skipping lidar', r.id, reason)
  const readings = new Map<Surface, Reading>()
  solved.forEach((s, i) => {
    const r = lidar.profiles.get(ids[i])
    if (!r) return
    const reason = mismatch(r, s, lidar.members, site.mapped?.(s))
    if (reason) return skip(r, reason)
    readings.set(s, r)
  })
  const nodes = nodesOf(solved)
  const witnesses = new Map<Surface, Surface>()
  for (const [s, r] of readings) {
    if (!r.lower?.peer) continue
    const peer = solved[ids.indexOf(r.lower.peer)]
    const open = readings.get(peer)
    const sharesEnd = open && !open.lower && !open.alternate && open.kind === 'road' &&
      [r.line[0], r.line[r.line.length - 1]].some(([x, y, z]) =>
        [open.line[0], open.line[open.line.length - 1]].some(([u, v, h]) => x === u && y === v && Math.abs(z - h) <= OFF.height))
    if (sharesEnd) witnesses.set(s, peer)
    else {
      readings.delete(s)
      skip(r, 'no matching open neighbour')
    }
  }
  if (!readings.size) return
  const selected = selectLevel(readings, lidar.tunnels ?? [])
  const measured = new Map<Surface, number[]>()
  for (const [s, r] of readings) measured.set(s, selected.get(s) ?? r.line.map(p => p[2]))
  const above = [...measured].filter(([s, z]) => seenAbove(s, z, solved, measured))
  for (const [s] of above) if (measured.delete(s)) skip(readings.get(s)!, 'roadway above seen instead')
  const strays = [...measured.keys()].filter(s => besideTwin(s, measured))
  for (const s of strays) if (measured.delete(s)) skip(readings.get(s)!, 'a storey from the roadway beside it')
  const check = neighbourhood(solved, ids, measured)
  // If a proposal fails, refit its neighbours to the ordinary profile.
  // Repair distinct conflicts locally. If a joint still fails, remove the
  // proposal completely and solve the remaining joins again.
  const retained = new Map<Surface, Point[]>()
  const causes = new Map<Surface, string>()
  while (measured.size) {
    proposed.clear()
    for (const [s, raw] of measured) proposed.set(s, raw.slice())
    joinLines(solved, nodes, proposed)
    // A path has no road approach. When one end confirms the old level,
    // keep elevated landings over hollows. If the entire walk is on a
    // different level, terrain under it is no evidence of a landing.
    for (const [s, z] of proposed) if (s.chain.kind === 'path') {
      if (![0, z.length - 1].some(i => Math.abs(z[i] - s.z[i]) <= OFF.height)) continue
      for (const end of [0, 1] as const) {
        const i = end ? z.length - 1 : 0
        if (s.grounded[end] && s.z[i] - s.g[i] > OFF.height && z[i] > s.z[i])
          join(s, s.chain.points[i], z, s.z[i])
      }
    }
    for (const [s, z] of proposed) for (const at of retained.get(s) ?? []) hold(s, z, at)
    const drop = new Map<Surface, string>()
    const repair = new Map<Surface, Point[]>()
    const conflict: Conflict = (s, at, reason) => {
      if (!measured.has(s)) return
      const previous = retained.get(s) ?? []
      if (previous.length >= 3 || previous.some(p => Math.hypot(p[0] - at[0], p[1] - at[1]) * metresPerUnit(at[1]) < CHORD))
        drop.set(s, reason)
      else {
        repair.set(s, [...(repair.get(s) ?? []), at])
        causes.set(s, reason)
      }
    }
    for (const [s, z] of proposed) {
      const result = checked(s, z, measured.get(s)!)
      if (typeof result === 'string') {
        const cause = causes.get(s)
        drop.set(s, cause ? result + ' after ' + cause : result)
      }
      else proposed.set(s, result)
    }
    for (const [s, peer] of witnesses) if (measured.has(s) && !measured.has(peer))
      drop.set(s, 'open neighbour rejected')
    if (!drop.size) for (const s of solved) for (const { deck, at } of s.on) {
      if (!proposed.has(s) && !proposed.has(deck)) continue
      const before = Math.abs(height(s, at) - height(deck, at))
      const after = Math.abs(height(s, at, proposed.get(s)) - height(deck, at, proposed.get(deck)))
      if (after > Math.max(0.3, before + 0.01)) {
        conflict(s, at, 'support step onto ' + ids[solved.indexOf(deck)])
        conflict(deck, at, 'support step from ' + ids[solved.indexOf(s)])
      }
    }
    if (!drop.size) for (const { at, decks, through } of nodes) for (const [i, s] of decks.entries()) for (const o of [...decks.slice(i + 1), ...through]) {
      if (!proposed.has(s) && !proposed.has(o)) continue
      if (Math.abs(height(s, at, proposed.get(s)) - height(o, at, proposed.get(o))) <= MET) continue
      conflict(s, at, 'step to ' + ids[solved.indexOf(o)])
      conflict(o, at, 'step to ' + ids[solved.indexOf(s)])
    }
    if (!drop.size && !repair.size) {
      check(conflict, proposed)
      for (const s of proposed.keys()) {
        const twin = leavesTwin(s, solved, proposed)
        if (twin) drop.set(s, 'a storey from what lies beside it and stays, ' + ids[solved.indexOf(twin)])
      }
      for (const [s, z] of proposed) atGround(s, z, site, o => proposed.get(o) ?? o.z, conflict)
    }
    for (const [s, points] of repair) retained.set(s, [...(retained.get(s) ?? []), ...points])
    if (!drop.size && !repair.size) {
      for (const [s, z] of proposed) s.z = z
      return
    }
    for (const [s, reason] of drop) if (measured.delete(s)) skip(readings.get(s)!, reason)
  }
}
