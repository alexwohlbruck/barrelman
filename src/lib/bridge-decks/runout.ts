/**
 * How a surveyed height runs out along the decks joined to it.
 *
 * A survey (surveyed.ts) holds a deck where it was measured, and nothing past
 * it. Solved together, one height pulled whatever joins it along: a viaduct of
 * kilometres became one straight grade down from the bridge, the ramps on to it
 * walls, and a deck whose survey ends at the abutment fell to a terrain without
 * the bank the road stands on.
 *
 * So every deck keeps the height it has without the survey, and what the survey
 * corrects is carried along the decks and fades: evenly between two surveys, to
 * nothing where a deck lands, over FADE elsewhere. Where that is steeper than a
 * road runs, the deck stays within RUN_OUT of the survey instead: one too short
 * to come down ends above the ground, where the missing bank would be.
 */
import { beside, type Pin, type Point } from './profile'

/** Steepest anything runs from a surveyed height, as a share: steeper than ramps are built, so only what cannot be right is moved. */
export const RUN_OUT = 0.1
/** Metres over which a correction fades to about a third along a deck that goes on. */
const FADE = 300
/** Rounds of easing the bends this leaves. */
const EASE = 3
/** Shortest way between two decks that meet, in metres, so that no link is infinitely stiff. */
const NEAR = 0.5

export type Ramp = {
  chain: { points: Point[] }
  d: number[]
  z: number[]
  pins: Pin[]
  grounded: [boolean, boolean]
  /** The decks its ends rest on, and where. */
  on: Array<{ deck: Ramp; at: Point }>
}

/** Samples from a deck's first pin to its last, which stand where they are; one beside a lone pin too. */
export function pinnedSamples(s: Pick<Ramp, 'd' | 'pins'>): boolean[] {
  if (!s.pins.length) return s.d.map(() => false)
  const at = s.pins.map(p => p.at)
  const [from, to] = [Math.min(...at), Math.max(...at)]
  const inside = s.d.map(d => d >= from - 1e-6 && d <= to + 1e-6)
  if (!inside.some(Boolean)) inside[s.d.reduce((b, d, i) => (Math.abs(d - from) < Math.abs(s.d[b] - from) ? i : b), 0)] = true
  return inside
}

type Link = { to: number; metres: number }

/** A binary heap of samples, highest first. */
class Heap {
  private items: Array<[number, number]> = []
  push(height: number, sample: number) {
    const a = this.items
    let i = a.push([height, sample]) - 1
    for (let up = (i - 1) >> 1; i > 0 && a[up][0] < a[i][0]; i = up, up = (i - 1) >> 1) [a[up], a[i]] = [a[i], a[up]]
  }
  pop(): [number, number] | undefined {
    const a = this.items
    const top = a[0]
    const last = a.pop()
    if (a.length && last) {
      a[0] = last
      for (let i = 0; ; ) {
        let best = i
        for (const child of [2 * i + 1, 2 * i + 2]) if (child < a.length && a[child][0] > a[best][0]) best = child
        if (best === i) break
        ;[a[best], a[i]] = [a[i], a[best]]
        i = best
      }
    }
    return top
  }
}

/** The samples of all decks as one net, joined along each deck and where one rests on another. */
function net<R extends Ramp>(decks: R[]) {
  const first = new Map<Ramp, number>()
  let count = 0
  for (const s of decks) {
    first.set(s, count)
    count += s.d.length
  }
  const links: Link[][] = Array.from({ length: count }, () => [])
  const join = (a: number, b: number, metres: number) => {
    links[a].push({ to: b, metres: Math.max(NEAR, metres) })
    links[b].push({ to: a, metres: Math.max(NEAR, metres) })
  }
  for (const s of decks) {
    const at = first.get(s)!
    for (let i = 1; i < s.d.length; i++) join(at + i - 1, at + i, s.d[i] - s.d[i - 1])
    for (const r of s.on) {
      const o = first.get(r.deck)
      if (o === undefined) continue
      const { segment, t } = beside(r.deck.chain.points, r.at)
      const end = at + (r.at === s.chain.points[0] ? 0 : s.d.length - 1)
      const metres = r.deck.d[segment] - r.deck.d[segment - 1]
      // To the nearer sample alone: a link to each would hold the two apart level.
      join(end, o + segment - (t < 0.5 ? 1 : 0), metres * Math.min(t, 1 - t))
    }
  }
  return { first, links, count }
}

/** The correction at each sample: as given where `known`, else as even as it can be along the links while it fades. */
function faded(links: Link[][], known: Float64Array): Float64Array {
  const n = known.length
  const free = (i: number) => Number.isNaN(known[i])
  const x = known.map(v => (Number.isNaN(v) ? 0 : v))
  const mass = links.map(l => l.reduce((sum, { metres }) => sum + metres / 2, 0) / (FADE * FADE))
  const diagonal = links.map((l, i) => l.reduce((sum, { metres }) => sum + 1 / metres, mass[i]) || 1)
  const apply = (v: Float64Array, out: Float64Array) => {
    for (let i = 0; i < n; i++) out[i] = free(i) ? links[i].reduce((sum, { to, metres }) => sum + (v[i] - v[to]) / metres, mass[i] * v[i]) : 0
  }
  // Conjugate gradients.
  const [r, z, p, q] = [0, 1, 2, 3].map(() => new Float64Array(n))
  apply(x, r)
  for (let i = 0; i < n; i++) {
    r[i] = -r[i]
    p[i] = z[i] = r[i] / diagonal[i]
  }
  let size = r.reduce((sum, v, i) => sum + v * z[i], 0)
  for (let round = 0; round < 4 * n && size > 1e-9; round++) {
    apply(p, q)
    const step = size / (p.reduce((sum, v, i) => sum + v * q[i], 0) || 1)
    for (let i = 0; i < n; i++) {
      x[i] += step * p[i]
      r[i] -= step * q[i]
      z[i] = r[i] / diagonal[i]
    }
    const next = r.reduce((sum, v, i) => sum + v * z[i], 0)
    for (let i = 0; i < n; i++) p[i] = z[i] + (next / size) * p[i]
    size = next
  }
  return x
}

/** The least each sample may stand at to be reached from `start` within RUN_OUT, through none that is `held`. */
function reach(links: Link[][], start: Float64Array, held: boolean[]): Float64Array {
  const out = start.slice()
  const heap = new Heap()
  start.forEach((z, i) => z > -Infinity && heap.push(z, i))
  for (let next = heap.pop(); next; next = heap.pop()) {
    const [z, i] = next
    if (z < out[i]) continue
    for (const { to, metres } of links[i]) {
      const there = z - RUN_OUT * metres
      if (held[to] || there <= out[to] + 1e-9) continue
      out[to] = there
      heap.push(there, to)
    }
  }
  return out
}

/**
 * Sets every sample no pin holds to its height `without` the surveys and what
 * they correct there. `short` gives what a deck must clear of those under it, once they
 * stand; `floor` the least it may be lowered to.
 */
export function runOut<R extends Ramp>(decks: R[], without: (s: R) => number[] | null, floor: (s: R) => number[], short: (s: R) => Array<{ at: number; height: number }>) {
  const { first, links, count } = net(decks)
  const known = new Float64Array(count).fill(NaN)
  const surveyed = new Float64Array(count).fill(-Infinity)
  const held: boolean[] = []
  const plain = new Float64Array(count)
  for (const s of decks) {
    const at = first.get(s)!
    const own = pinnedSamples(s)
    const by = s.pins.some(p => p.surveyed)
    const before = without(s) ?? s.z
    const last = s.d.length - 1
    s.d.forEach((_, i) => {
      held.push(own[i])
      plain[at + i] = before[i]
      if (own[i]) {
        known[at + i] = s.z[i] - before[i]
        if (by) surveyed[at + i] = s.z[i]
      } else if ((i === 0 && s.grounded[0]) || (i === last && s.grounded[1])) known[at + i] = 0
    })
  }
  const fade = faded(links, known)
  const most = reach(links, surveyed.map(z => (z === -Infinity ? z : -z)), held)
  const set = (least: Float64Array) => {
    for (const s of decks) {
      const at = first.get(s)!
      const low = floor(s)
      const z = s.z.map((v, i) => (held[at + i] ? v : Math.max(least[at + i], Math.min(plain[at + i] + fade[at + i], Math.max(-most[at + i], low[i])))))
      // Only where the correction bends it: heights without a survey near keep to the centimetre.
      s.z = eased(z, i => held[at + i] || [i - 1, i, i + 1].every(k => !(Math.abs(z[k] - plain[at + k]) > 0.05)))
    }
  }
  set(reach(links, surveyed, held))
  // What a deck now lacks over one the survey raised, it climbs to, no steeper than it may from a survey.
  const least = surveyed.slice()
  for (const s of decks)
    for (const n of short(s)) {
      const at = first.get(s)!
      s.d.forEach((d, i) => {
        if (Math.abs(d - n.at) <= s.d[1] - s.d[0] && !held[at + i]) least[at + i] = Math.max(least[at + i], Math.min(n.height, -most[at + i]))
      })
    }
  if (least.some((z, i) => z !== surveyed[i])) set(reach(links, least, held))
}

/** Heights with the bends at the samples not `kept` rounded; the ends stay. */
function eased(z: number[], kept: (i: number) => boolean): number[] {
  const keep = z.map((_, i) => i === 0 || i === z.length - 1 || kept(i))
  for (let round = 0; round < EASE; round++) z = z.map((v, i) => (keep[i] ? v : (z[i - 1] + 2 * v + z[i + 1]) / 4))
  return z
}
