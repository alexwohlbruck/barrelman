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
/** How much more steeply stairs run than anything else, and the longest way that is taken for stairs alone, in metres. */
const STAIRS = 6
const STAIRS_LENGTH = 60
/** How steeply it starts to, and over how many metres it gets that steep, so that a deck bends off its survey. */
const SETS_OFF = 0.035
const ROUNDED = 40
/** Metres over which a correction fades to about a third along a deck that goes on. */
const FADE = 300
/** Metres over which a correction bends where it meets a survey, a deck's end or another deck. */
const BEND = 40
/** Most that takes it from the even fade, in metres: a last survey askew to the deck is not carried on past it. */
const LEAN = 1
/** Rounds of easing the bends this leaves. */
const EASE = 3
/** Most a deck's slope changes from one sample to the next where a survey moved it, unless it did so before. */
const SHARP = 0.045
/** Rounds of taking sharper bends out: one spreads to its neighbours, a wide one over many. */
const STRAIGHTEN = 400
/** Metres of ground over the highest a survey lets a deck be, from which the ground is not heeded. */
const CLIFF = 1
/** Rounds of lifting decks over those a survey raised, as one lifted may be too close under the next. */
const LIFTS = 3
/** Shortest way between two decks that meet, in metres, so that no link is infinitely stiff. */
const NEAR = 0.5

export type Ramp = {
  chain: { points: Point[]; road?: string }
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

/** The most a deck falls or climbs in so many metres from a surveyed height. */
export function runsOut(metres: number): number {
  const round = Math.min(metres, ROUNDED)
  return RUN_OUT * (metres - round) + SETS_OFF * round + ((RUN_OUT - SETS_OFF) * round * round) / (2 * ROUNDED)
}

/** How many metres of any other way a metre of this one climbs like. */
export const climbs = (s: Pick<Ramp, 'chain' | 'd'>) => (s.chain.road?.startsWith('steps/') && s.d[s.d.length - 1] <= STAIRS_LENGTH ? STAIRS : 1)

/** `climbs` is `metres` as far as steepness goes. */
type Link = { to: number; metres: number; climbs: number }
/** Three samples in a row along a deck, evenly apart. */
type Run = { at: [number, number, number]; metres: number }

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
  const runs: Run[] = []
  const join = (a: number, b: number, metres: number, times = 1) => {
    links[a].push({ to: b, metres: Math.max(NEAR, metres), climbs: Math.max(NEAR, metres) * times })
    links[b].push({ to: a, metres: Math.max(NEAR, metres), climbs: Math.max(NEAR, metres) * times })
  }
  for (const s of decks) {
    const at = first.get(s)!
    for (let i = 1; i < s.d.length; i++) join(at + i - 1, at + i, s.d[i] - s.d[i - 1], climbs(s))
    for (let i = 1; i < s.d.length - 1; i++) runs.push({ at: [at + i - 1, at + i, at + i + 1], metres: (s.d[i + 1] - s.d[i - 1]) / 2 })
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
  return { first, links, runs, count }
}

/** The correction at each sample: as given where `known`, else as even as it can be along the links while it fades, without a sharp bend. */
function faded(links: Link[][], runs: Run[], known: Float64Array): Float64Array {
  const n = known.length
  const free = (i: number) => Number.isNaN(known[i])
  const x = known.map(v => (Number.isNaN(v) ? 0 : v))
  const mass = links.map(l => l.reduce((sum, { metres }) => sum + metres / 2, 0) / (FADE * FADE))
  const diagonal = links.map((l, i) => l.reduce((sum, { metres }) => sum + 1 / metres, mass[i]) || 1)
  const stiff = runs.map(({ metres }) => BEND ** 2 / Math.max(NEAR, metres) ** 3)
  runs.forEach(({ at: [a, b, c] }, k) => [a, b, b, b, b, c].forEach(i => (diagonal[i] += stiff[k])))
  const apply = (v: Float64Array, out: Float64Array) => {
    for (let i = 0; i < n; i++) out[i] = free(i) ? links[i].reduce((sum, { to, metres }) => sum + (v[i] - v[to]) / metres, mass[i] * v[i]) : 0
    runs.forEach(({ at: [a, b, c] }, k) => {
      const by = stiff[k] * (v[a] - 2 * v[b] + v[c])
      if (free(a)) out[a] += by
      if (free(b)) out[b] -= 2 * by
      if (free(c)) out[c] += by
    })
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

/** The least each sample may stand at to be reached from `start`, falling as `falls` says, through none that is `held`. */
function reach(links: Link[][], start: Float64Array, held: boolean[], falls = runsOut): Float64Array {
  const out = start.slice()
  // How far each is from where it is reached from, and how high that is.
  const metres = new Float64Array(start.length)
  const from = start.slice()
  const heap = new Heap()
  start.forEach((z, i) => z > -Infinity && heap.push(z, i))
  for (let next = heap.pop(); next; next = heap.pop()) {
    const [z, i] = next
    if (z < out[i]) continue
    for (const link of links[i]) {
      const far = metres[i] + link.climbs
      const there = from[i] - falls(far)
      if (held[link.to] || there <= out[link.to] + 1e-9) continue
      out[link.to] = there
      metres[link.to] = far
      from[link.to] = from[i]
      heap.push(there, link.to)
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
  const { first, links, runs, count } = net(decks)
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
  const fading = () => {
    const even = faded(links, [], known)
    return faded(links, runs, known).map((v, i) => Math.max(even[i] - LEAN, Math.min(even[i] + LEAN, v)))
  }
  let fade = fading()
  const most = reach(links, surveyed.map(z => (z === -Infinity ? z : -z)), held)
  const set = (least: Float64Array) => {
    for (const s of decks) {
      const at = first.get(s)!
      const low = floor(s)
      // Ground far over what the survey can reach is a cliff the way goes into, or a terrain that is wrong.
      const roof = (i: number) => (low[i] > -most[at + i] + CLIFF ? -most[at + i] : Math.max(-most[at + i], low[i]))
      const z = s.z.map((v, i) => (held[at + i] ? v : Math.max(least[at + i], Math.min(plain[at + i] + fade[at + i], roof(i)))))
      // Only where the correction bends it: heights without a survey near keep to the centimetre.
      s.z = eased(z, i => held[at + i] || [i - 1, i, i + 1].every(k => !(Math.abs(z[k] - plain[at + k]) > 0.05)))
    }
  }
  // Only to land does it leave the survey at once as steeply as it may.
  const steep = (metres: number) => RUN_OUT * metres
  const lands = plain.map((z, i) => (known[i] === 0 && !held[i] ? z : NaN))
  const down = reach(links, lands.map(z => (Number.isNaN(z) ? -Infinity : -z)), held, steep)
  const straight = reach(links, surveyed, held, steep)
  const near = reach(links, surveyed, held).map((z, i) => Math.max(straight[i], Math.min(z, -down[i])))
  set(near)
  // What a deck now lacks over one the survey raised is one more correction: it climbs to it as evenly as to a survey,
  // no steeper than it may from a survey or from where it lands.
  const landed = reach(links, lands.map(z => (Number.isNaN(z) ? -Infinity : -z)), held)
  for (let round = 0; round < LIFTS; round++) {
    let more = false
    for (const s of decks)
      for (const n of short(s)) {
        const at = first.get(s)!
        const i = s.d.reduce((b, d, k) => (Math.abs(d - n.at) < Math.abs(s.d[b] - n.at) ? k : b), 0)
        const height = Math.min(n.height, -most[at + i], -landed[at + i])
        if (held[at + i] || known[at + i] === 0 || !(height > s.z[i] + 0.05)) continue
        known[at + i] = height - plain[at + i]
        more = true
      }
    if (!more) break
    fade = fading()
    set(near)
  }
}

/** Heights with the bends at the samples not `kept` rounded; the ends stay. */
function eased(z: number[], kept: (i: number) => boolean): number[] {
  const keep = z.map((_, i) => i === 0 || i === z.length - 1 || kept(i))
  for (let round = 0; round < EASE; round++) z = z.map((v, i) => (keep[i] ? v : (z[i - 1] + 2 * v + z[i + 1]) / 4))
  return z
}

/** Heights `z` at `d` without the bends sharper than SHARP that they did not have `before`, moved as little as that takes; the ends stay. */
export function unbent(z: number[], d: number[], before: number[] | null): number[] {
  const out = z.slice()
  const bend = (h: number[], i: number) => h[i - 1] - 2 * h[i] + h[i + 1]
  const last = z.length - 1
  const most = z.map((_, i) => {
    if (i === 0 || i === last) return Infinity
    if (before && [i - 1, i, i + 1].every(k => Math.abs(z[k] - before[k]) <= 0.05)) return Infinity
    return Math.max((SHARP * (d[i + 1] - d[i - 1])) / 2, before ? Math.abs(bend(before, i)) : 0)
  })
  for (let round = 0; round < STRAIGHTEN; round++) {
    let sharp = false
    for (let i = 1; i < last; i++) {
      const by = bend(out, i)
      const over = Math.abs(by) - most[i]
      if (!(over > 0.005)) continue
      sharp = true
      // The nearest heights that bend no more than this here: each of the three gives its share, ends none.
      const free = [i > 1 ? 1 : 0, 4, i < last - 1 ? 1 : 0]
      const share = (Math.sign(by) * over) / (free[0] + free[1] + free[2])
      out[i - 1] -= free[0] * share
      out[i] += 2 * share
      out[i + 1] -= free[2] * share
    }
    if (!sharp) break
  }
  return out
}
