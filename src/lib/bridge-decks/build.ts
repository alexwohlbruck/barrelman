/**
 * Bridge ways to finished decks: joined, fitted to their outlines, set on the
 * ground at the ends that meet it, lifted over what they cross, and given a
 * height every STEP metres and piers where they stand high.
 *
 * Everything comes from OSM and the terrain by rule, so a run is idempotent
 * and can be repeated whenever the map changes. Where OSM gives a deck's
 * height outright, on its nodes' `ele`, the deck is pinned to it.
 */
import { APPROACH_REACH, approachHeights, betweenDecks, carriedOn, followed, ONWARD_COS, type Approach } from './approaches'
import {
  absorbPaths,
  absorbTracks,
  along,
  arch,
  cambered,
  beside,
  besideGround,
  box,
  chains,
  clearOfWalkways,
  covers,
  crossings,
  CURVE,
  EL,
  edgePoints,
  END_PIN,
  fair,
  VERTICAL_CURVE,
  fitEdges,
  grow,
  heightAt,
  inside,
  joinNeighbours,
  closeVerges,
  holdGores,
  paveGores,
  landing,
  WALL,
  SIDEWALK_REACH,
  LANDING,
  type Landing,
  LAYER_CLEARANCE,
  MAX_GRADE,
  MAX_REACH,
  TERRAIN_SLACK,
  metresPerUnit,
  lngLat,
  meet,
  nearSegments,
  PINNED,
  resample,
  sideAt,
  smooth,
  solve,
  steady,
  widen,
  type Chain,
  type Need,
  type Pin,
  type Point,
  type Way,
  LOST,
  lostEnd,
} from './profile'
import { alongSpan, clearanceNeeds, DECK_DEPTH, hungStretch, levelNeeds, MAX_DECK, PIN_BELOW, SEAMARK_REACH, trustedPins, type Seamark } from './elevation'
import { climbs, pinnedSamples, RUN_OUT, runOut, runsOut, unbent } from './runout'
import { heldTo, inOutline, outlineNames, rayHit, shapeDecks, within, type Outline } from './shape'
import { BELIEVED_GRADE, chartedWays, type Charted } from './charted'
import { settlePiers } from './piers'
import { bentPoints, blocked, nearestFree, obstacles, wayHalf, type Obstacles } from './supports'

/** Metres between height samples. */
export const STEP = 6
/** What a row holds: 2 adds each side's edge at every sample, and its end caps, where a deck follows its outline. */
export const FORMAT = 2
/** Room a deck's underside leaves over what it crosses, plus the slab, in metres. */
export const CLEARANCE = { road: 6, rail: 8, path: 4, water: 4, deck: 6.5, beside: 3 } as const
/** Metres a track's girders, ties and rail stand deeper than a road deck's slab, which CLEARANCE allows for. */
export const TRACK_DEPTH = 2
/** Metres past a lower roadway's edge within which a walkway on a higher layer is carried above it. */
const RIDE = 2
/** Metres from its ends within which a deck over a lower one may be merging with it rather than clearing it. */
const OVER_FROM_END = 60
/** Distance between piers, and the least height of deck over ground that has them, in metres. */
export const PIER_SPACING = 30
export const PIER_MIN = 4
/** Rounds of settling decks against the decks they rest on and run beside. */
const SETTLE = 2
/** How far a height known otherwise may be from a survey beside it, in metres. */
const PIN_SLACK = 0.5
/** Most that easing moves two joined decks apart, in metres. */
const EASED = 0.5
/**
 * Decks whose terrain is loaded at once. Few enough that their tiles fit the
 * terrain cache, so a dense cell never holds every tile it touches.
 */
const GROUND_BATCH = 16

export type Ground = { load(points: Point[]): Promise<void>; at(p: Point): number }

/** `covered`: under a roof, as a road under a lid is, which the terrain reads as the ground. */
export type Crossed = { id?: number; kind: 'road' | 'rail' | 'path' | 'water'; points: Point[]; half?: number; covered?: boolean }

export type DeckInput = {
  ways: Way[]
  /** Way ends (by `${x},${y}`) that meet a road or railway on the ground. */
  onGround: Set<string>
  /** Those of them where every way met is on an embankment: raised on fill, so not at the bare-earth terrain. */
  raised?: Set<string>
  /** man_made=bridge outlines. */
  outlines: Outline[]
  /** Carriageway outline points, for a road deck with no bridge outline. */
  kerbs: Point[]
  /** Ways on the ground a deck may pass over, or carry on along. */
  crossed: Crossed[]
  /** Water areas, as outer rings. */
  water: Point[][]
  /** Carriageways on the ground the decks pass over, outer ring then holes, which supports keep off. */
  surfaces?: Point[][][]
  /** A wikidata id per way, where the bridge is tagged with one. */
  wikidata: Map<number, string>
  /** Seamarks charting a bridge's clearance, other than on its outline. */
  seamarks?: Seamark[]
  /** Public records of the room for ships under a bridge, each a point on it. */
  charted?: Charted[]
  /** Where OSM has ships pass: lines they follow, and the waters laid out for them as closed rings. */
  shipping?: Point[][]
  /** Where a street on the ground goes on under a lid or into a tunnel. */
  mouths?: Set<string>
}

export type Deck = {
  /** This deck, by where it lies: survives ways being split, joined or renumbered. */
  id: string
  /** The bridge it belongs to: its outline, its wikidata item, or where it lies. */
  bridge: string
  ways: number[]
  kind: Way['kind']
  layer: number
  /** The widest each side reaches; `sides` gives each sample's where the deck follows an outline. */
  edges: [number, number]
  sides: [number[], number[]] | null
  /** Metres each side stops short of the start and end, [start left, start right, end left, end right]; negative runs on past. */
  caps: [number, number, number, number] | null
  grounded: [boolean, boolean]
  length: number
  /** Resampled every STEP metres; heights and ground per point, metres above sea level. */
  points: Point[]
  heights: number[]
  ground: number[]
  /** Distances along the deck in metres. */
  piers: number[]
  midpoint: Point
  /** The road on from each end to where the terrain is the road's again, where the end stands over it. */
  approaches?: Approach[]
  /** Its bridge's outline, outer ring first, where that is one deck from edge to edge and its roads' sides leave most of it out. */
  whole?: Point[][]
}

const key = (p: Point) => `${p[0]},${p[1]}`

/** Gaps filled from the nearest known sample; null if there are none. */
function filled(values: number[]): number[] | null {
  const known = values.flatMap((v, i) => (Number.isNaN(v) ? [] : [i]))
  if (!known.length) return null
  return values.map((v, i) => (Number.isNaN(v) ? values[known.reduce((b, k) => (Math.abs(k - i) < Math.abs(b - i) ? k : b))] : v))
}

type Fitted = Chain & { outline: string | null; caps?: [number, number, number, number]; lanes?: [number, number]; el?: boolean; lid?: [boolean, boolean]; single?: boolean; whole?: boolean; stands?: boolean }

/**
 * Each road deck named for the bridge outline it lies in, which shapes it
 * later, and fitted to that outline meanwhile (`fit`); a road deck in none
 * fitted to its kerbs instead. One in several takes the one that holds most of
 * it. Rail and path decks keep their own width.
 */
function fitted(decks: Chain[], outlines: Outline[], kerbs: Point[]): Fitted[] {
  let out: Fitted[] = decks.map(d => ({ ...d, outline: null, lanes: d.edges }))
  const names = outlineNames(outlines)
  const held = decks.map(d => {
    let best = { name: null as string | null, points: 0 }
    if (d.kind === 'road')
      for (const [j, { rings }] of outlines.entries()) {
        if (!meet(box(d.points), box(rings[0])) || !inOutline(d.points, rings)) continue
        const points = d.points.filter(p => within(p, rings)).length
        if (points > best.points) best = { name: names[j], points }
      }
    return best.name
  })
  for (const [j, { rings }] of outlines.entries()) {
    const mine = out.filter((d, k) => d.kind === 'road' && held[k] === names[j])
    if (!mine.length) continue
    const fit = fitEdges(mine, rings.flat(), decks)
    out = out.map(d => (mine.includes(d) ? { ...d, fit: fit[mine.indexOf(d)].edges, outline: names[j] } : d))
  }
  const loose = out.filter(d => d.kind === 'road' && !d.outline)
  const fit = fitEdges(loose, kerbs, decks)
  // A carriageway outline reaches into gores and merges; a deck it fits is held near its own lanes' width.
  const near = (d: Chain, k: number) => fit[k].edges.map((e, side) => Math.min(e, heldTo(d.edges[side]))) as [number, number]
  return out.map(d => (loose.includes(d) ? { ...fit[loose.indexOf(d)], edges: near(d, loose.indexOf(d)), outline: null, lanes: d.lanes } : d))
}

/** A track no outline holds, parted where its ways enter and leave one: carried on from a bridge for kilometres of elevated line, it takes the bridge's height on it. */
function parted(decks: Chain[], ways: Way[], outlines: Outline[]): Chain[] {
  const byId = new Map(ways.map(w => [w.id, w]))
  return decks.flatMap(c => {
    if (c.kind !== 'rail') return [c]
    const near = outlines.filter(o => meet(box(c.points), box(o.rings[0])))
    if (!near.length || near.some(o => inOutline(c.points, o.rings))) return [c]
    const runs: Array<{ outline: string | null; ways: Way[] }> = []
    for (const id of c.ways) {
      const w = byId.get(id)!
      const outline = near.find(o => inOutline(resample(w.points, STEP), o.rings))?.id ?? null
      if (runs[runs.length - 1]?.outline === outline) runs[runs.length - 1].ways.push(w)
      else runs.push({ outline, ways: [w] })
    }
    return runs.length > 1 ? runs.flatMap(r => chains(r.ways)) : [c]
  })
}

const bearing = (points: Point[]) => {
  const [a, b] = [points[0], points[points.length - 1]]
  const deg = (Math.atan2(b[0] - a[0], -(b[1] - a[1])) * 180) / Math.PI
  return (deg + 360) % 180
}

/** A key for a place and heading, coarse enough to survive a way being redrawn. */
const placeKey = (p: Point, heading: number, digits: number) => {
  const [lng, lat] = lngLat(p)
  return `${lng.toFixed(digits)},${lat.toFixed(digits)}@${Math.round(heading / 15) % 12}`
}

/**
 * Ids from place keys, with decks that share one numbered by exactly where
 * they lie, then by their ways, rather than by build order. Neighbouring cells are built from
 * different sets of ways, and an id that followed build order could name
 * different decks in each, so one cell's write would replace the other's deck.
 */
export function numbered(places: string[], midpoints: Point[], ways: number[][]): string[] {
  const groups = new Map<string, number[]>()
  places.forEach((p, k) => groups.set(p, [...(groups.get(p) ?? []), k]))
  const sorted = ways.map(w => [...w].sort((a, b) => a - b))
  const byWays = (a: number[], b: number[]) => {
    for (let i = 0; i < Math.min(a.length, b.length); i++) if (a[i] !== b[i]) return a[i] - b[i]
    return a.length - b.length
  }
  const ids = [...places]
  for (const [place, members] of groups) {
    if (members.length < 2) continue
    members.sort((a, b) => midpoints[a][0] - midpoints[b][0] || midpoints[a][1] - midpoints[b][1] || byWays(sorted[a], sorted[b]))
    members.forEach((k, n) => (ids[k] = n ? `${place}/${n}` : place))
  }
  return ids
}

type Solved = {
  chain: Fitted
  d: number[]
  g: number[]
  z: number[]
  grounded: [boolean, boolean]
  needs: Need[]
  /** Where it hangs from its bridge's towers, clear of piers, in metres along it. */
  hung: [number, number] | null
  /** Heights its ends are held at where they meet ways on an embankment, which stand above the bare-earth terrain. */
  held?: [number | null, number | null]
  /** Where it dips under a road climbing over it, and how low it goes there. */
  dips?: Need[]
  /** The decks its ends rest on, and where. */
  on: Array<{ deck: Solved; at: Point }>
  /** The road each grounded end lands on, where it lies beyond a hollow in the ground. */
  lands: [Landing | null, Landing | null]
  /** The ground beyond each grounded end, every LANDING.step metres out. */
  roads: [number[], number[]]
  /** The deck's own ends and OSM nodes, before resampling, so ends that share a node can be told apart from ends that merely lie close. */
  ends: [Point, Point]
  nodes: Set<string>
  /** Heights OSM gives it outright, on its nodes' `ele`, that it is held to: trusted, in metres along it. */
  pins: Pin[]
}

/** Farthest apart two surveyed places may lie for the deck to run straight between them, in metres: through an anchorage left out of the survey. */
const SURVEY_GAP = 150

/** What a deck must clear, but no higher between two surveyed places near each other than the line from one to the other: the survey knows better than the ground guessed under it. */
function asSurveyed(needs: Need[], pins: Pin[]): Need[] {
  const own = pins.filter(p => p.surveyed).sort((a, b) => a.at - b.at)
  if (own.length < 2) return needs
  return needs.map(n => {
    const i = own.findIndex(p => p.at >= n.at)
    if (i < 1 || own[i].at - own[i - 1].at > SURVEY_GAP) return n
    return { ...n, height: Math.min(n.height, heightAt(own.map(p => p.at), own.map(p => p.height), n.at)) }
  })
}

/** What a deck passes over, as heights its surface must reach. */
function needs(s: Pick<Solved, 'chain' | 'd' | 'g' | 'pins'>, input: DeckInput, below: Solved[], bases: Map<string, Base>): Need[] {
  return asSurveyed([...fixedNeeds(s, input, bases), ...overLower(s, below)], s.pins)
}

/** The heights that clear the decks under one. */
function overLower(s: Pick<Solved, 'chain' | 'd'>, below: Solved[]): Need[] {
  const own = box(s.chain.points)
  const out: Need[] = []
  for (const lower of below) {
    if (!meet(own, box(lower.chain.points))) continue
    // No railway is bent over a passage carried by walkways alone, whose height is a guess: its line says more.
    if (s.chain.kind === 'rail' && hanging(lower)) continue
    // A lower deck resting on this one forks off it at its own level: it is not cleared near where it rests.
    const total = lower.d[lower.d.length - 1]
    const rests = lower.on.filter(r => r.deck === s).map(r => (r.at === lower.chain.points[0] ? 0 : total))
    for (const { at, segment, t, clear } of over(s, lower)) {
      const there = lower.d[segment - 1] + (lower.d[segment] - lower.d[segment - 1]) * t
      if (rests.some(end => Math.abs(there - end) < OVER_FROM_END)) continue
      const z = heightAt(lower.d, lower.z, there)
      out.push({ at, height: z + clear })
    }
  }
  return out
}

/**
 * The needs that do not move as decks settle: the ways and water crossed, and
 * the heights OSM records of the bridge on its outline, its ways and its
 * seamarks. A deck pinned by its nodes' `ele` takes its height from them
 * rather than those, which say less. Worked out once per deck.
 */
const fixed = new WeakMap<Chain, Need[]>()
/** Those of them that the map gives as heights of the bridge. */
const mapped = new WeakMap<Chain, Need[]>()
function fixedNeeds(s: Pick<Solved, 'chain' | 'd' | 'g' | 'pins'>, input: DeckInput, bases: Map<string, Base>): Need[] {
  let out = fixed.get(s.chain)
  if (out) return out
  out = []
  const own = box(s.chain.points)
  const depth = s.chain.kind === 'rail' ? TRACK_DEPTH : 0
  for (const { kind, at, level, covered } of crossedBy.get(s.chain) ?? []) {
    const under = heightAt(s.d, s.g, at)
    if (level !== null && (s.chain.stands || isLid(s, at, under, level))) continue
    out.push({ at, height: (level !== null && covered ? Math.min(level, under) : under) + CLEARANCE[kind] + depth })
  }
  const water = input.water.filter(ring => meet(own, box(ring)))
  // Not under a low boardwalk or trestle, which stands in the shallows of it.
  const tall = s.chain.kind === 'road' || s.chain.layer > 1
  const level = tall ? still(s.d, s.g) : []
  if (water.length || level.some(Boolean))
    s.chain.points.forEach((p, i) => {
      if (level[i] || water.some(ring => inside(p, ring))) out!.push({ at: s.d[i], height: s.g[i] + CLEARANCE.water, span: true })
    })
  fixed.set(s.chain, out)
  if (s.pins.length) return out
  const crossing = out.length
  const outline = outlineOf(s.chain, input.outlines)
  const base = outline && bases.get(outline.id)
  // A deck height from towers is their top roadway's, which the cables reach; the levels under it hang a deck's clearance apart.
  const hung = outline?.source === 'towers' && base && base.top >= s.chain.layer ? (base.top - s.chain.layer) * CLEARANCE.deck : null
  if (base) out.push(...levelNeeds(s.chain.points, s.chain.points.map(p => within(p, outline!.rings)), outline!, base.ground).map(n => (hung !== null ? { ...n, height: n.height - hung } : { ...n, exact: n.exact && s.chain.layer === base.layer })))
  if (input.seamarks?.length) out.push(...clearanceNeeds(s.chain.points, s.d, s.g.map(surface), input.seamarks.filter(m => covers(grow(own, SEAMARK_REACH), m.point))))
  out.push(...wayEle(s, input))
  mapped.set(s.chain, out.slice(crossing))
  // OSM gives it no height: what a public record of the bridge gives, and where there is none, room for ships where they pass, but for a bridge that opens for them.
  const told = !!base || outline?.limited || out.some(n => !n.span && n.exact)
  const known = tall && !told ? recordedNeeds(s, input, out) : []
  const opens = input.ways.some(w => w.movable && s.chain.ways.includes(w.id))
  if (tall && !told && !opens) sailed(out, s.d, passing(s, input.shipping ?? []), known.map(n => n.at))
  out.push(...known)
  return out
}

/** Metres of ground, how level, and at most how high above the sea, that make it water. */
const STILL = { least: 100, by: 0.05, sea: 1 }

/** Where the ground lies as level as only water does: the terrain has the sea and tidal rivers, which are mapped by their coast alone. */
export function still(d: number[], g: number[]): boolean[] {
  const out = g.map(() => false)
  for (let i = 0; i < g.length; ) {
    let [j, low, high] = [i, g[i], g[i]]
    while (j + 1 < g.length && Math.max(high, g[j + 1]) - Math.min(low, g[j + 1]) <= STILL.by) {
      j++
      low = Math.min(low, g[j])
      high = Math.max(high, g[j])
    }
    if (g[i] <= STILL.sea && d[j] - d[i] >= STILL.least) out.fill(true, i, j + 1)
    i = j + 1
  }
  return out
}

/**
 * Room for ships where they pass and nothing records it: `per` metre of water
 * wider than `from`, up to `most`, reached from the banks at `bank`. Stretches
 * less than `gap` apart, as at a pier's island, are one. Width alone says
 * nothing: a lake or a dammed river is as wide, and its bridges stand low.
 */
const SAILED = { from: 100, per: 0.12, most: 20, bank: 0.08, gap: 5 * STEP }

/** Where ships pass beneath a deck, in metres along it. */
function passing(s: Pick<Solved, 'chain' | 'd'>, shipping: Point[][]): number[] {
  const { points } = s.chain
  const own = box(points)
  return shipping.filter(line => meet(own, box(line))).flatMap(line => {
    const closed = line.length > 3 && key(line[0]) === key(line[line.length - 1])
    return [...crossings(points, line, 0, s.d), ...(closed ? s.d.filter((_, i) => inside(points[i], line)) : [])]
  })
}

/** The needs over water, by stretch of it: those less than SAILED.gap apart are one. */
function wetStretches(needs: Need[]): Need[][] {
  const out: Need[][] = []
  for (const n of needs.filter(n => n.span).sort((a, b) => a.at - b.at)) {
    const last = out[out.length - 1]
    if (last && n.at - last[last.length - 1].at <= SAILED.gap) last.push(n)
    else out.push([n])
  }
  return out
}

const chartedOn = new WeakMap<DeckInput, ReturnType<typeof chartedWays>>()

/**
 * The clearance recorded under a deck's bridge, over the middle of the water
 * nearest the record's point. Of several there, the highest of its own, as a
 * ramp beside it has a lower one; with none of its own, the lowest, as it may be
 * the lower deck of the bridge they are of. Left out where the
 * deck could not climb so high from the ground it ends on, which is a mistake
 * in the record.
 */
function recordedNeeds(s: Pick<Solved, 'chain' | 'd' | 'g'>, input: DeckInput, needs: Need[]): Need[] {
  if (!input.charted?.length) return []
  let on = chartedOn.get(input)
  if (!on) chartedOn.set(input, (on = chartedWays(input.ways, input.charted)))
  const found = s.chain.ways.flatMap(id => on.get(id) ?? [])
  if (!found.length) return []
  const own = found.some(f => f.own)
  const records = new Set(found.filter(f => f.own === own).map(f => f.record))
  const { points } = s.chain
  // A river mapped by its line alone is a stretch of no length.
  const waters = [...wetStretches(needs).map(w => [w[0].at, w[w.length - 1].at]), ...(crossedBy.get(s.chain) ?? []).filter(c => c.kind === 'water').map(c => [c.at, c.at])]
  const total = s.d[s.d.length - 1]
  const out = new Map<number, Need>()
  for (const { point, clearance, length } of records) {
    const { segment, t } = beside(points, point)
    const from = s.d[segment - 1] + (s.d[segment] - s.d[segment - 1]) * t
    const off = ([a, b]: number[]) => Math.max(a - from, from - b, 0)
    const water = waters.filter(w => off(w) <= length).sort((a, b) => off(a) - off(b) || b[1] - b[0] - (a[1] - a[0]))[0]
    if (!water) continue
    const at = (water[0] + water[1]) / 2
    const height = surface(heightAt(s.d, s.g, at)) + clearance + DECK_DEPTH
    const reached = ([[0, 0], [points.length - 1, total]] as const).every(([i, end]) => !input.onGround.has(key(points[i])) || height - s.g[i] <= BELIEVED_GRADE * Math.abs(at - end))
    const other = out.get(at)?.height
    if (reached && (other === undefined || (own ? height > other : height < other))) out.set(at, { at, height })
  }
  return [...out.values()]
}

/** Raises the needs over each stretch of water ships pass on, at `ships` along the deck, by how wide it is, less toward its banks; not where its clearance is `known`. */
function sailed(needs: Need[], d: number[], ships: number[], known: number[]) {
  if (!ships.length) return
  for (const stretch of wetStretches(needs)) {
    const [a, b] = [stretch[0].at, stretch[stretch.length - 1].at]
    if (known.some(at => at >= a && at <= b)) continue
    const more = Math.min(SAILED.most, CLEARANCE.water + SAILED.per * (b - a - SAILED.from)) - CLEARANCE.water
    if (more > 0 && ships.some(at => at >= a - SAILED.gap && at <= b + SAILED.gap)) for (const n of stretch) n.height += Math.min(more, SAILED.bank * Math.min(n.at - a, b - n.at))
  }
}

/** Where each deck crosses a way below, and that way's own level there where it could be read. */
const crossedBy = new WeakMap<Chain, Array<{ kind: Crossed['kind']; at: number; level: number | null; covered?: boolean }>>()

/** Metres past where a way leaves the bridge above it that its level is read: clear of the slab, which terrain blurs out to about a pixel or two. */
const ROAD_OUT = 8
/** Farthest from where a way crosses a deck that a node they share makes it a junction rather than a way passed over, in metres. */
const MET = 3
/** Farthest along a way below that its level is read, in metres. */
const ROAD_REACH = 150

/** The point a distance along a line, clamped to its ends. */
function pointAlong(points: Point[], d: number[], at: number): Point {
  const s = Math.max(0, Math.min(at, d[d.length - 1]))
  const i = Math.max(1, d.findIndex(v => v >= s))
  const t = (s - d[i - 1]) / (d[i] - d[i - 1] || 1)
  return [points[i - 1][0] + (points[i][0] - points[i - 1][0]) * t, points[i - 1][1] + (points[i][1] - points[i - 1][1]) * t]
}

/** Least cosine at which one way carries straight on from another it meets end to end. */
const STRAIGHT_ON = 0.7

/**
 * The point `metres` along a way from a distance along it, forward or back,
 * carried on through the ways of its kind meeting it end to end, as a road
 * split at a bridge is; null where it ends sooner.
 */
function walked(c: Crossed, at: number, sign: 1 | -1, metres: number, byEnd: Map<string, Crossed[]>): Point | null {
  let [line, d, from, left] = [c.points, along(c.points), at, metres]
  for (let hop = 0; hop < 20; hop++) {
    const total = d[d.length - 1]
    const room = sign > 0 ? total - from : from
    if (left <= room) return pointAlong(line, d, from + sign * left)
    left -= room
    const [end, before] = sign > 0 ? [line[line.length - 1], line[line.length - 2]] : [line[0], line[1]]
    const heading: Point = [end[0] - before[0], end[1] - before[1]]
    let best: { line: Point[]; sign: 1 | -1; cos: number } | null = null
    for (const o of byEnd.get(key(end)) ?? []) {
      if (o.points === line || o.kind !== c.kind) continue
      const forward = key(o.points[0]) === key(end)
      const next = forward ? o.points[1] : o.points[o.points.length - 2]
      const step: Point = [next[0] - end[0], next[1] - end[1]]
      const cos = (step[0] * heading[0] + step[1] * heading[1]) / (Math.hypot(...step) * Math.hypot(...heading) || 1)
      if (cos >= STRAIGHT_ON && (!best || cos > best.cos)) best = { line: o.points, sign: forward ? 1 : -1, cos }
    }
    if (!best) return null
    ;[line, d] = [best.line, along(best.line)]
    sign = best.sign
    from = sign > 0 ? 0 : d[d.length - 1]
  }
  return null
}

/**
 * Each way a deck crosses, and its level: the terrain along it either side of
 * the bridge, ROAD_OUT past where it leaves the outline or the deck's edges.
 * Terrain keeps a bridge as wide as a lid over a sunken road as ground, so
 * under a way OSM has `covered` the terrain is the deck itself, not the road.
 */
async function crossedLevels(shaped: Fitted[], nodes: Array<Set<string>>, input: DeckInput, ground: Ground) {
  const byEnd = new Map<string, Crossed[]>()
  for (const c of input.crossed)
    for (const p of [c.points[0], c.points[c.points.length - 1]]) byEnd.set(key(p), [...(byEnd.get(key(p)) ?? []), c])
  const found = shaped.map((chain, k) => {
    const own = box(chain.points)
    const d = along(chain.points)
    const reach = Math.max(...chain.edges)
    const outline = outlineOf(chain, input.outlines)
    return input.crossed.filter(c => meet(own, box(c.points))).flatMap(c =>
      crossings(chain.points, c.points, reach, d).flatMap((at): Array<{ kind: Crossed['kind']; at: number; ends: Array<{ p: Point; metres: number }>; covered: boolean }> => {
        const q = pointAlong(chain.points, d, at)
        // A way sharing a node with the deck where they cross meets it there, on the bridge, as a footway across a lid does.
        if (c.points.some(p => nodes[k].has(key(p)) && Math.hypot(p[0] - q[0], p[1] - q[1]) * metresPerUnit(q[1]) < MET)) return []
        // A river's banks stand above it: water is cleared from the terrain under the deck.
        if (c.kind === 'water') return [{ kind: c.kind, at, ends: [], covered: false }]
        const near = beside(c.points, q)
        const dc = along(c.points)
        const there = dc[near.segment - 1] + (dc[near.segment] - dc[near.segment - 1]) * near.t
        const [a, b] = [c.points[near.segment - 1], c.points[near.segment]]
        const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
        const dir: Point = [(b[0] - a[0]) / len, (b[1] - a[1]) / len]
        const ends = ([1, -1] as const).flatMap(sign => {
          const leaves = outline && within(q, outline.rings) ? rayHit(q, [dir[0] * sign, dir[1] * sign], outline.rings) : Infinity
          const metres = Math.min(ROAD_REACH, (Number.isFinite(leaves) ? leaves : reach) + ROAD_OUT)
          const p = walked(c, there, sign, metres, byEnd)
          return p ? [{ p, metres }] : []
        })
        return [{ kind: c.kind, at, ends, covered: !!c.covered }]
      }))
  })
  for (let i = 0; i < found.length; i += GROUND_BATCH) {
    const batch = found.slice(i, i + GROUND_BATCH)
    await ground.load(batch.flat().flatMap(f => f.ends.map(e => e.p)))
    batch.forEach((list, j) => crossedBy.set(shaped[i + j], list.map(({ kind, at, ends, covered }) => {
      const read = ends.map(e => ({ z: ground.at(e.p), metres: e.metres })).filter(e => !Number.isNaN(e.z))
      // Between the two, by distance: a ramp climbing out from under a lid is low at the near side, at the street at the far one.
      const level = read.length === 2 ? (read[0].z * read[1].metres + read[1].z * read[0].metres) / (read[0].metres + read[1].metres) : read[0]?.z ?? null
      return { kind, at, covered, level }
    })))
  }
}

/**
 * A lid: how much lower the way it lies over must run beside it, how level the terrain must lie along the deck this far to
 * either side of that way, and on the whole for `wide` metres, and how near the line between the deck's ends, in metres.
 * `ease`: the length its surface is averaged over, which takes the terrain's noise out of it.
 */
const LID = { over: 2, reach: 20, level: 0.75, wide: 60, off: 1.5, ease: 24 }

/**
 * Whether the terrain where a deck crosses a way is the deck itself, kept as
 * ground as a plaza or a street on a structure often is: it runs level along
 * the deck across the way, which lies well under it on both its sides. A road
 * or path in a cutting has its cutting in the terrain, and a deck over it a dip.
 */
function isLid(s: Pick<Solved, 'chain' | 'd' | 'g'>, at: number, under: number, level: number): boolean {
  const total = s.d[s.d.length - 1]
  // An elevated line's street lies under it however the streets beside run.
  if (s.chain.kind === 'rail' || under - level < LID.over || at < LID.reach || total - at < LID.reach) return false
  const beside = [-1, -0.5, 0.5, 1].map(k => heightAt(s.d, s.g, at + k * LID.reach))
  if (Math.abs((beside[0] + beside[3]) / 2 - under) > LID.level || Math.abs((beside[1] + beside[2]) / 2 - under) > LID.level) return false
  // Under a viaduct the terrain lies well below its ends, and rises and falls as streets and yards do.
  if (Math.abs(s.g[0] + ((s.g[s.g.length - 1] - s.g[0]) * at) / total - under) > LID.off) return false
  const slope = (beside[3] - beside[0]) / (2 * LID.reach)
  const near = s.d.flatMap((d, i) => (Math.abs(d - at) <= LID.wide ? [Math.abs(s.g[i] - under - slope * (d - at))] : []))
  return near.reduce((sum, v) => sum + v, 0) / near.length <= LID.level
}

/**
 * Which ends of each deck stand on terrain that is the deck itself: decks of
 * one mapped structure and layer stand on one lid, so a crossing that shows it
 * at one of them does for the others where the terrain is about as high.
 */
function lidEnds(shaped: Fitted[], under: Array<number[] | null>, input: DeckInput): Array<[boolean, boolean]> {
  const names = outlineNames(input.outlines)
  const structure = (c: Fitted) => { const o = outlineOf(c, input.outlines); return o ? `${names[input.outlines.indexOf(o)]}/${c.layer}` : null }
  const levels = new Map<string | Fitted, number[]>()
  shaped.forEach((chain, k) => {
    const g = under[k]
    if (!g) return
    const s = { chain, d: along(chain.points), g }
    const found = (crossedBy.get(chain) ?? []).flatMap(({ at, level }) => {
      const z = heightAt(s.d, g, at)
      return level !== null && isLid(s, at, z, level) ? [z] : []
    })
    if (found.length) for (const id of [chain, structure(chain) ?? chain]) levels.set(id, [...(levels.get(id) ?? []), ...found])
  })
  // Where the outline is one deck from edge to edge, the terrain is that deck under every road on it, however short or bent:
  // what crosses one passes well below, or meets it on the lid.
  for (const chain of shaped) if (chain.whole && levels.has(structure(chain)!)) chain.stands = true
  const out = shaped.map((chain, k) => {
    const g = under[k]
    const lids = g ? levels.get(structure(chain) ?? chain) ?? [] : []
    return [0, 1].map(i => lids.some(z => Math.abs(z - g![i ? g!.length - 1 : 0]) <= LID.over)) as [boolean, boolean]
  })
  // A deck joining one there, as a ramp up to a plaza, meets it on the lid.
  shaped.forEach((chain, k) => {
    const g = under[k]
    if (g) out[k] = ([0, 1] as const).map(i => {
      if (out[k][i]) return true
      const [p, z] = i ? [chain.points[chain.points.length - 1], g[g.length - 1]] : [chain.points[0], g[0]]
      return shaped.some((o, j) => o !== chain && o.layer === chain.layer && out[j].every(Boolean) && covers(grow(box(o.points), MET + 1), p) && onDeck(o, p) &&
        Math.abs(z - under[j]![beside(o.points, p).segment]) <= LID.over)
    }) as [boolean, boolean]
  })
  return out
}

const waysById = new WeakMap<Way[], Map<number, Way>>()

/** A bridge way's own `ele`, a least height for the deck at the way's middle, where it stands above the ground there and no higher than a deck does. */
function wayEle(s: Pick<Solved, 'chain' | 'd' | 'g'>, input: DeckInput): Need[] {
  let byId = waysById.get(input.ways)
  if (!byId) waysById.set(input.ways, (byId = new Map(input.ways.map(w => [w.id, w]))))
  return s.chain.ways.flatMap(id => {
    const w = byId!.get(id)
    if (w?.ele === undefined) return []
    const d = along(w.points)
    const middle = resample(w.points, d[d.length - 1] / 2)[1] ?? w.points[0]
    const near = beside(s.chain.points, middle)
    const at = s.d[near.segment - 1] + (s.d[near.segment] - s.d[near.segment - 1]) * near.t
    const g = heightAt(s.d, s.g, at)
    return w.ele > g && w.ele <= g + MAX_DECK ? [{ at, height: w.ele }] : []
  })
}

/** Per point of a walkway, whether a roadway on its own layer or above runs alongside: there it is that deck's sidewalk, not a promenade raised over the decks below. */
const sidewalks = new WeakMap<Chain, boolean[]>()
/** Metres a sidewalk's roadway may break off for and the walkway stay its sidewalk. */
const SIDEWALK_GAP = 60
function markSidewalks(chains: Chain[]) {
  for (const s of chains) {
    if (s.kind !== 'path') continue
    const reach = Math.max(...s.edges) + RIDE
    const roads = chains.filter(o => o.kind === 'road' && o.layer >= s.layer && meet(grow(box(s.points), reach + MAX_REACH), box(o.points)))
    if (!roads.length) continue
    const flags = s.points.map(p => roads.some(o => {
      const near = beside(o.points, p)
      return near.alongside && near.distance < sideAt(o, near.left ? 0 : 1, near.segment - 1, near.t) + reach
    }))
    // Its roadway breaks off for a tower's portal, the sidewalk does not.
    for (let i = 0; i < flags.length; i++) {
      if (flags[i] || !flags[i - 1]) continue
      let j = i
      while (j < flags.length && !flags[j]) j++
      if (j < flags.length && (j - i) * STEP <= SIDEWALK_GAP) flags.fill(true, i, j)
    }
    sidewalks.set(s, flags)
  }
}

/**
 * Where a deck passes over a lower one, and where on the lower one: at each
 * crossing, and along any stretch it is carried over it, as a promenade over
 * a bridge's roadways (near its own ends it may be merging, so not there).
 * Worked out once per pair; only the heights change as decks settle.
 */
const overs = new WeakMap<Chain, Map<Chain, Array<{ at: number; segment: number; t: number; clear: number }>>>()
function over(s: Pick<Solved, 'chain' | 'd'>, lower: Solved) {
  let mine = overs.get(s.chain)
  if (!mine) overs.set(s.chain, (mine = new Map()))
  let out = mine.get(lower.chain)
  if (out) return out
  out = []
  const reach = Math.max(...s.chain.edges)
  for (const at of crossings(s.chain.points, lower.chain.points, reach, s.d)) {
    const near = beside(lower.chain.points, s.chain.points[Math.min(s.chain.points.length - 1, Math.round(at / STEP))])
    out.push({ at, segment: near.segment, t: near.t, clear: CLEARANCE.deck })
  }
  const total = s.d[s.d.length - 1]
  s.chain.points.forEach((p, i) => {
    if (s.d[i] < OVER_FROM_END || total - s.d[i] < OVER_FROM_END) return
    const near = beside(lower.chain.points, p)
    // A walkway OSM puts above roadways is carried over them wherever it runs within RIDE of their edge, as a promenade between them is.
    // Beside a roadway rather than over it, and with none on its own level, it clears only the roadway's railings, not its traffic.
    const side = sideAt(lower.chain, near.left ? 0 : 1, near.segment - 1, near.t)
    if (near.alongside && near.distance < side + (s.chain.kind === 'path' ? reach + RIDE : 0))
      out!.push({ at: s.d[i], segment: near.segment, t: near.t, clear: near.distance < side || sidewalks.get(s.chain)?.[i] ? CLEARANCE.deck : CLEARANCE.beside })
  })
  mine.set(lower.chain, out)
  return out
}

/**
 * What a height charted or tagged over the water is measured from: the
 * terrain's tidal water lies a metre or two below sea level, and the high
 * water charts measure from above it.
 */
const surface = (ground: number) => Math.max(ground, 0)

/** The lowest ground under an outline that records a deck height, and the lowest and highest layers of the decks in it, `top` of the roads on the span between its towers. */
type Base = { ground: number; layer: number; top: number }

/** The outline a deck lies in: the one it was named for, or for a deck not shaped to one, any that holds most of it. Worked out once per deck. */
const outlines = new WeakMap<Chain, Outline | null>()
const outlineNamed = (name: string | null | undefined, all: Outline[]): Outline | undefined => (!name ? undefined : all[outlineNames(all).indexOf(name)])
function outlineOf(chain: Fitted, all: Outline[]): Outline | undefined {
  if (!outlines.has(chain)) {
    const own = box(chain.points)
    const fits = (o: Outline) => meet(own, box(o.rings[0])) && inOutline(chain.points, o.rings)
    outlines.set(chain, outlineNamed(chain.outline, all) ?? all.find(fits) ?? null)
  }
  return outlines.get(chain) ?? undefined
}
/**
 * Piers every PIER_SPACING metres where a deck stands high. A deck running
 * beside one that already has piers takes the same row, so twin carriageways
 * and twin tracks stand on shared bents rather than two staggered sets. A
 * pier that would stand on a way or a deck below moves to the nearest clear
 * place, or is left out.
 */
function piers(solved: Solved[], input: DeckInput): number[][] {
  const out = solved.map(() => [] as number[])
  const order = solved.map((_, k) => k).sort((a, b) => solved[b].d[solved[b].d.length - 1] - solved[a].d[solved[a].d.length - 1])
  const high = (s: Solved, at: number) => heightAt(s.d, s.z, at) - heightAt(s.d, s.g, at) >= PIER_MIN
  const ground = obstacles(
    input.crossed.flatMap(c => (c.kind === 'water' ? [] : [{ kind: c.kind, points: c.points, half: c.half ?? wayHalf(c.kind, null) }])),
    input.surfaces ?? [],
    solved.map(o => ({ points: o.chain.points, half: Math.max(...o.chain.edges) })),
  )
  for (const [n, k] of order.entries()) {
    const s = solved[k]
    const total = s.d[s.d.length - 1]
    const below: Obstacles = { ...ground, decks: ground.decks.filter((_, j) => solved[j].chain.layer < s.chain.layer) }
    const hung = (at: number) => s.hung !== null && at > s.hung[0] && at < s.hung[1]
    const fits = (at: number) => high(s, at) && !hung(at) && !blocked(bentPoints(s.chain, s.d, at), below)
    const shared: number[] = []
    for (const j of order.slice(0, n)) {
      const o = solved[j]
      if ((o.chain.kind === 'rail') !== (s.chain.kind === 'rail') || !out[j].length) continue
      if (!meet(grow(box(o.chain.points), Math.max(...s.chain.edges) + Math.max(...o.chain.edges) + 3), box(s.chain.points))) continue
      for (const at of out[j]) {
        const p = o.chain.points[Math.min(o.chain.points.length - 1, Math.round(at / STEP))]
        const near = beside(s.chain.points, p)
        if (!near.alongside || near.distance > Math.max(...s.chain.edges) + Math.max(...o.chain.edges) + 3) continue
        const mine = nearestFree(s.d[near.segment - 1] + (s.d[near.segment] - s.d[near.segment - 1]) * near.t, total, PIER_SPACING / 4, fits)
        if (mine !== null) shared.push(mine)
      }
    }
    for (let at = PIER_SPACING / 2; at < total; at += PIER_SPACING) {
      if (shared.some(x => Math.abs(x - at) < PIER_SPACING * 0.75)) continue
      const free = nearestFree(at, total, PIER_SPACING / 2 - 1, fits)
      if (free !== null && !shared.some(x => Math.abs(x - free) < PIER_SPACING / 2)) shared.push(free)
    }
    // A long span left without piers where everything below was taken gets one wherever its middle allows.
    for (let gap = longestGap(shared, total, s.hung); gap && gap.length > 2 * PIER_SPACING; gap = longestGap(shared, total, s.hung)) {
      const free = nearestFree(gap.middle, total, gap.length / 2 - PIER_SPACING / 2, fits)
      if (free === null) break
      shared.push(free)
    }
    out[k] = shared.sort((a, b) => a - b).map(x => Math.round(x * 10) / 10)
  }
  return out
}

/** The longest stretch of a deck between its piers, its ends or its hung span, and its middle, in metres along it. */
function longestGap(piers: number[], total: number, hung: [number, number] | null): { length: number; middle: number } | null {
  const marks = [0, ...piers, ...(hung ?? []), total].sort((a, b) => a - b)
  let best: { length: number; middle: number } | null = null
  for (let i = 1; i < marks.length; i++) {
    if (hung && marks[i - 1] >= hung[0] && marks[i] <= hung[1]) continue
    const length = marks[i] - marks[i - 1]
    if (!best || length > best.length) best = { length, middle: (marks[i] + marks[i - 1]) / 2 }
  }
  return best
}

/**
 * Points on the road beyond an end, every LANDING.step metres out: along the
 * way on the ground that carries on from it, or straight on where none does.
 */

/**
 * Metres from a deck's end, along the way carrying on from it, to the first
 * point another of `others` comes within JUNCTION_NEAR of it, within
 * LANDING.reach; Infinity where none does. A single way carrying straight on
 * from the end of the one followed is the same road.
 */
export function junctionAhead(points: Point[], end: 0 | 1, roads: Point[][] = [], road = true, others: Point[][] = roads): number {
  const run = carriedOn(points, end, roads, road)
  if (!run) return Infinity
  const scale = metresPerUnit(run.path[0][1])
  const touch = 0.05 / scale
  let [path, way, travelled] = [run.path, run.way, 0]
  for (let k = 0; k < path.length && travelled < LANDING.reach; k++) {
    const q = path[k]
    if (k) travelled += Math.hypot(q[0] - path[k - 1][0], q[1] - path[k - 1][1]) * scale
    const met = others.filter(r => r !== way && covers(grow(box(r), JUNCTION_NEAR), q) && beside(r, q).distance < JUNCTION_NEAR)
    if (!met.length) continue
    const next = k && k === path.length - 1 && met.length === 1 && met[0].some(x => Math.hypot(x[0] - q[0], x[1] - q[1]) < touch)
      ? carriedOn([path[k - 1], q], 1, met, road) : null
    if (!next?.way) return travelled
    ;[path, way, k] = [next.path, next.way, 0]
  }
  return Infinity
}

export function beyond(points: Point[], end: 0 | 1, roads: Point[][] = [], road = true, reach: number = LANDING.reach, mouths?: Set<string>): Point[] {
  const run = carriedOn(points, end, roads, road)
  if (!run) return []
  const scale = metresPerUnit(run.path[0][1])
  let path = run.path
  const [p, q] = [path[path.length - 2], path[path.length - 1]]
  // A way that ends before the reach runs on straight, but not where it goes on under a lid or into a tunnel: the terrain past that is another's.
  if (!run.way || !mouths?.has(key(q))) path = [...path, [q[0] + (q[0] - p[0]) * 1e3, q[1] + (q[1] - p[1]) * 1e3]]
  const samples: Point[] = []
  let [k, travelled] = [1, 0]
  for (let s = LANDING.step; s <= reach; s += LANDING.step) {
    while (k < path.length) {
      const seg = Math.hypot(path[k][0] - path[k - 1][0], path[k][1] - path[k - 1][1]) * scale
      if (travelled + seg >= s) break
      travelled += seg
      k++
    }
    if (k >= path.length) break
    const seg = Math.hypot(path[k][0] - path[k - 1][0], path[k][1] - path[k - 1][1]) * scale || 1
    const t = (s - travelled) / seg
    samples.push([path[k - 1][0] + (path[k][0] - path[k - 1][0]) * t, path[k - 1][1] + (path[k][1] - path[k - 1][1]) * t])
  }
  return samples
}

/** Metres a deck's run-on must stop short of a junction on the road beyond, about half a crossing street. */
const JUNCTION_ROOM = 5
/** How near another road or path must come to the way beyond a deck's end to meet it there, in metres. */
const JUNCTION_NEAR = 3

/** Farthest, in metres, the road a deck runs on to may stray from the deck's own line before it is not where the deck runs. */
const OFF_LINE = 2

/** Metres the farthest of some points beyond an end lies off the deck's line run on straight. */
function offLine(points: Point[], end: 0 | 1, beyondPts: Point[]): number {
  const [a, b] = end ? [points[points.length - 2], points[points.length - 1]] : [points[1], points[0]]
  const len = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1
  const scale = metresPerUnit(b[1])
  return Math.max(0, ...beyondPts.map(p => Math.abs(((p[0] - b[0]) * (b[1] - a[1]) - (p[1] - b[1]) * (b[0] - a[0])) / len) * scale))
}

/**
 * A deck's sides and end caps as stored. A grounded end reaches at least to
 * its way's end, where the road on the ground takes over, and runs on over a
 * hollow to the road it lands on.
 */
function endsOf(s: Solved, round: (v: number) => number): Pick<Deck, 'sides' | 'caps'> {
  const run = s.lands.map(l => (l && !l.far ? l.run : 0))
  const caps = s.chain.caps ?? [0, 0, 0, 0]
  const ends = caps.map((c, k) => (s.grounded[k >> 1] ? Math.min(c, -run[k >> 1]) : c)) as Deck['caps'] & {}
  const sides = s.chain.sides ?? (ends.some(Boolean) ? (s.chain.edges.map(e => s.chain.points.map(() => e)) as [number[], number[]]) : null)
  return {
    sides: sides ? (sides.map(side => side.map(round)) as [number[], number[]]) : null,
    caps: sides ? (ends.map(c => round(c) || 0) as [number, number, number, number]) : null,
  }
}

/**
 * A deck's profile eased into vertical curves, and into the road beyond each
 * grounded end, so it meets the road at the road's own grade rather than
 * turning at the end. Over a hollow the road is taken at the level it lands on.
 */
function eased(s: Solved, onGround: Set<string>): number[] {
  const n = s.z.length
  const [head, tail] = [roadBeyond(s, 0, onGround).reverse(), roadBeyond(s, 1, onGround)]
  const total = s.d[n - 1]
  const d = [...head.map(p => -p.at), ...s.d, ...tail.map(p => total + p.at)]
  const z = [...head.map(p => p.z), ...s.z, ...tail.map(p => p.z)]
  const floor = [...head.map(() => -Infinity), ...steady(s.g, s.d).map(g => g - TERRAIN_SLACK), ...tail.map(() => -Infinity)]
  const out = smooth(z, d, floor).slice(head.length, head.length + n)
  // Back onto the road at each end, the difference faded out over a short run.
  const fade = (i: number, end: 0 | 1, by: number) => {
    const from = end ? total - s.d[i] : s.d[i]
    return from < SETTLE_RUN ? by * (1 - from / SETTLE_RUN) ** 2 : 0
  }
  const [by0, by1] = [s.z[0] - out[0], s.z[n - 1] - out[n - 1]]
  const under = steady(s.g, s.d)
  return out.map((v, i) => Math.max(v + fade(i, 0, by0) + fade(i, 1, by1), under[i] - TERRAIN_SLACK))
}

/** The road beyond a grounded end, metres out and its height with lone spikes taken out: at the level it lands on over a hollow. */
function roadBeyond(s: Solved, end: 0 | 1, onGround: Set<string>): Array<{ at: number; z: number }> {
  if (!s.grounded[end] || !s.roads[end].length || !onGround.has(key(s.ends[end]))) return []
  const land = s.lands[end]
  const road = s.roads[end].map((g, j) => ({ at: (j + 1) * LANDING.step, z: land && (j + 1) * LANDING.step <= land.run ? land.height : g }))
    .filter(p => !Number.isNaN(p.z))
  const z = steady(road.map(p => p.z), road.map(p => p.at))
  return road.map((p, j) => ({ at: p.at, z: z[j] }))
}

/** The deck an end rests on, run on beyond it where it carries on the way the end leaves: metres out and its height. */
function deckBeyond(s: Solved, end: 0 | 1): Array<{ at: number; z: number }> {
  const n = s.chain.points.length
  const p = s.chain.points[end ? n - 1 : 0]
  const host = s.on.find(r => r.at === p)?.deck
  if (!host) return []
  const q = s.chain.points[end ? n - 2 : 1]
  const out: Point = [p[0] - q[0], p[1] - q[1]]
  const near = beside(host.chain.points, p)
  const [a, b] = [host.chain.points[near.segment - 1], host.chain.points[near.segment]]
  const cos = ((b[0] - a[0]) * out[0] + (b[1] - a[1]) * out[1]) / (Math.hypot(b[0] - a[0], b[1] - a[1]) * Math.hypot(...out) || 1)
  if (Math.abs(cos) < ONWARD_COS) return []
  const from = host.d[near.segment - 1] + (host.d[near.segment] - host.d[near.segment - 1]) * near.t
  const total = host.d[host.d.length - 1]
  const runs: Array<{ at: number; z: number }> = []
  for (let at = STEP; at <= VERTICAL_CURVE; at += STEP) {
    const there = from + Math.sign(cos) * at
    if (there < 0 || there > total) break
    runs.push({ at, z: heightAt(host.d, host.z, there) })
  }
  return runs
}

/**
 * Every deck's profile faired into vertical curves (see `fair`), lower layers
 * first: run on into the road beyond a grounded end and the deck beyond a
 * resting one, its ends and a suspended span's camber held, never below what
 * it must clear and never up into the clearance of a deck crossing over it.
 */
function faired(solved: Solved[], input: DeckInput, bases: Map<string, Base>) {
  for (const s of fairingOrder(solved)) {
    const n = s.z.length
    s.needs = needs(s, input, solved.filter(o => o.chain.layer < s.chain.layer), bases)
    // The decks below are cleared as well as they are now, and so are the ground and what lies on it but where far out of reach: there the deck sinks UNMET at most.
    const own = new Set(fixedNeeds(s, input, bases))
    const below = floors(s, { needs: s.needs.filter(need => !own.has(need)), ground: false })
    const floor = floors(s, { needs: s.needs.filter(need => own.has(need)) })
      .map((f, i) => Math.max(below[i], f - s.z[i] > UNMET ? s.z[i] - UNMET : f))
    const ceiling = s.d.map(() => Infinity)
    for (const o of solved) {
      if (o.chain.layer <= s.chain.layer || !meet(box(s.chain.points), box(o.chain.points))) continue
      for (const { at, segment, t, clear } of over(o, s)) {
        const there = s.d[segment - 1] + (s.d[segment] - s.d[segment - 1]) * t
        const top = heightAt(o.d, o.z, at) - clear
        s.d.forEach((v, i) => {
          if (Math.abs(v - there) <= CURVE / 2) ceiling[i] = Math.min(ceiling[i], top)
        })
      }
    }
    const weight = s.d.map(() => 1)
    for (const need of s.needs) {
      if (!need.exact) continue
      const i = s.d.findIndex(v => Math.abs(v - need.at) < 0.5)
      if (i >= 0) weight[i] = CAMBER_HOLD
    }
    // The samples either side of each pin hold the profile through it.
    for (const pin of s.pins) for (const i of bracketing(s.d, pin.at)) weight[i] = PINNED
    const total = s.d[n - 1]
    const ends = ([0, 1] as const).map(end => {
      const held = s.grounded[end] || s.held?.[end] != null || s.on.some(r => r.at === s.chain.points[end ? n - 1 : 0])
      if (held) weight[end ? n - 1 : 0] = PINNED
      return s.grounded[end] ? roadBeyond(s, end, input.onGround) : deckBeyond(s, end)
    })
    const head = ends[0].slice().reverse()
    const tail = ends[1]
    const out = fair(
      [...head.map(p => p.z), ...s.z, ...tail.map(p => p.z)],
      [...head.map(p => -p.at), ...s.d, ...tail.map(p => total + p.at)],
      {
        floor: [...head.map(() => -Infinity), ...floor, ...tail.map(() => -Infinity)],
        ceiling: [...head.map(() => Infinity), ...ceiling, ...tail.map(() => Infinity)],
        weight: [...head.map(() => 1), ...weight, ...tail.map(() => 1)],
      },
      // A deck shorter than a vertical curve eases only within its own length.
      Math.min(VERTICAL_CURVE, total),
    )
    s.z = out.slice(head.length, head.length + n)
  }
}

/** Weight a suspended span's camber is held at against fairing, as `fair` weighs a sample. */
const CAMBER_HOLD = 1e3
/** Metres a deck may fall short of what it must clear and still be held to it in fairing; farther, it may sink this far below where it stands. */
const UNMET = 1

/** Decks in the order they are faired: lower layers first, and each after the decks its ends rest on, which it is brought onto. */
function fairingOrder(solved: Solved[]): Solved[] {
  const out: Solved[] = []
  const seen = new Set<Solved>()
  const visit = (s: Solved) => {
    if (seen.has(s)) return
    seen.add(s)
    for (const r of s.on) visit(r.deck)
    out.push(s)
  }
  for (const s of [...solved].sort((a, b) => a.chain.layer - b.chain.layer)) visit(s)
  return out
}

/** Each deck's heights lifted to the decks it runs beside, as joining them would, where it runs beside them for JOINED metres at least: a deck merely crossing another at its height is not lifted. */
function joined(solved: Solved[]): Map<Solved, number[]> {
  const copies = new Map(solved.map(s => [s, { ...s, z: s.z.slice() }]))
  for (const copy of copies.values()) copy.on = copy.on.map(r => ({ ...r, deck: copies.get(r.deck)! }))
  // A deck of each kind is lifted to its own kind only: a roadway runs beside a promenade, it is not joined to it.
  for (const kind of ['road', 'rail', 'path'] as const) joinNeighbours([...copies.values()].filter(c => c.chain.kind === kind), undefined, undefined, liftsTo)
  return new Map(solved.map(s => {
    const lifted = copies.get(s)!.z
    const out = s.z.slice()
    for (let a = 0; a < out.length; a++) {
      if (lifted[a] <= s.z[a] + 1e-3) continue
      let b = a
      while (b + 1 < out.length && lifted[b + 1] > s.z[b + 1] + 1e-3) b++
      if (s.d[b] - s.d[a] >= JOINED) for (let i = a; i <= b; i++) out[i] = lifted[i]
      a = b
    }
    return [s, out]
  }))
}

/** Metres a deck must run beside another, lifted to it, to be joined to it after fairing. */
const JOINED = 2 * STEP

/**
 * Faired one by one, decks side by side drift a little apart: each is lifted
 * back onto the higher, the lift itself faired along it so it adds no kink.
 */
function liftedBeside(solved: Solved[]) {
  const targets = joined(solved)
  for (const s of solved) {
    const lift = targets.get(s)!.map((v, i) => v - s.z[i])
    // A pinned deck is where OSM says it is; a deck beside it is lifted to it, not it to that one.
    if (s.pins.length || !lift.some(v => v > 0)) continue
    // An end on the ground stays there.
    const weight = s.d.map((_, i) => ((i === 0 && s.grounded[0]) || (i === s.d.length - 1 && s.grounded[1]) ? PINNED : 1))
    const eased = fair(lift, s.d, { weight }, Math.min(VERTICAL_CURVE, s.d[s.d.length - 1]))
    s.z = s.z.map((v, i) => v + eased[i])
  }
}

/** Where a survey has the ways' decks, by way. */
type Marks = Map<number, Array<{ point: Point; height: number }>>

const marksOf = (ways: Way[]): Marks =>
  new Map(ways.flatMap(w => {
    const own = (w.pins ?? []).filter(p => p.surveyed).map(p => ({ point: w.points[p.vertex], height: p.height }))
    return own.length ? [[w.id, own] as const] : []
  }))

/** Whether a survey close to a deck's end has it too far from `height` for the end to stand there. */
function overruled(chain: Chain, end: number, height: number, marks: Marks): boolean {
  const at = chain.points[end ? chain.points.length - 1 : 0]
  const scale = metresPerUnit(at[1])
  return chain.ways.some(w => (marks.get(w) ?? []).some(m => {
    const off = Math.hypot(m.point[0] - at[0], m.point[1] - at[1]) * scale
    return off <= LANDING.reach && Math.abs(m.height - height) > PIN_SLACK + MAX_GRADE * off
  }))
}

/** Steepest a short road bridge is taken to be, joining a deck to the ground. */
const LINK = 0.15

/** Whether another road bridge joins this deck to ground too near and too low for this end to stand at `height`. Ground the terrain has `lost` there tells nothing of it. */
function linkedDown(chain: Chain, end: number, height: number, links: Array<{ chain: Chain; ground: number[]; grounded: [boolean, boolean]; lands: [Landing | null, Landing | null]; lost?: [Landing | null, Landing | null] }>): boolean {
  if (chain.kind !== 'road') return false
  const at = chain.points[end ? chain.points.length - 1 : 0]
  const scale = metresPerUnit(at[1])
  return links.some(l => l.chain !== chain && l.chain.kind === 'road' && ([0, 1] as const).some(i => {
    const [here, there] = i ? [l.chain.points[l.chain.points.length - 1], l.chain.points[0]] : [l.chain.points[0], l.chain.points[l.chain.points.length - 1]]
    if (!l.grounded[1 - i] || !onDeck(chain, here) || onDeck(chain, there)) return false
    const low = Math.max(l.ground[i ? 0 : l.ground.length - 1], l.lands[1 - i]?.height ?? -Infinity, l.lost?.[1 - i]?.height ?? -Infinity)
    const d = along(l.chain.points)
    const off = Math.hypot(here[0] - at[0], here[1] - at[1]) * scale
    return height - MAX_GRADE * off - low > LINK * d[d.length - 1]
  }))
}

/** Whether a point lies on a deck, or no farther off its edge or end than a link's line may stop short. */
function onDeck(chain: Chain, p: Point): boolean {
  const near = beside(chain.points, p)
  return near.distance < (near.alongside ? sideAt(chain, near.left ? 0 : 1, near.segment - 1, near.t) + RIDE : MET + 1)
}

/** Metres over which an eased end is brought back onto the road it lands on. */
const SETTLE_RUN = 30

/** Least climb between a road deck's two ends that is a hill, in metres, the steepest a street climbs one, and how far the ground under it may lie from an even slope, on average, as a share of the climb. */
const HILL = { climb: 3, grade: 0.15, off: 0.2 }

/** Whether the ground climbs with a road's deck from one end to the other as a street up a hill does: its ends stand where the terrain has them. Ground lost at one end lies flat, or steps up to the other steeper than a street. */
function onHill(chain: Chain, ground: number[]): boolean {
  const d = along(chain.points)
  const [last, total] = [ground.length - 1, d[d.length - 1]]
  const climb = ground[last] - ground[0]
  return Math.abs(climb) > HILL.climb && Math.abs(climb) <= HILL.grade * total && ground.reduce((sum, g, i) => sum + Math.abs(g - ground[0] - (climb * d[i]) / total), 0) / ground.length < HILL.off * Math.abs(climb)
}

/** How far from an end's road the deck's other end, or that of a deck beside it, may stand and still bear it out, and at most, in metres. */
const BORNE = { by: 1, most: 3 }

/**
 * Lands the ends whose ground the terrain has `lost` on the road beyond them,
 * where the deck's other end or the end of a deck beside it stands about as
 * high, and no other deck lands beside it lower: a street may lie under a bank
 * or a wall and be meant to. Gives the decks it moved an end of.
 */
function foundEnds(shaped: Chain[], ground: Array<number[] | null>, grounded: Array<[boolean, boolean]>, lands: Array<[Landing | null, Landing | null]>, lost: Array<[Landing | null, Landing | null]>) {
  const ends = shaped.flatMap((chain, k) => {
    const g = ground[k]
    const length = along(chain.points)[chain.points.length - 1]
    return g ? ([0, 1] as const).filter(end => grounded[k][end]).map(end => {
      const i = end ? g.length - 1 : 0
      const stood = lands[k][end]?.height ?? g[i]
      return { k, end, kind: chain.kind, length, at: chain.points[end ? chain.points.length - 1 : 0], stood, height: lost[k][end]?.height ?? stood }
    }) : []
  })
  const found = ends.filter(e => {
    if (!lost[e.k][e.end] || (grounded[e.k][0] && grounded[e.k][1] && onHill(shaped[e.k], ground[e.k]!))) return false
    const near = FILL.twin / metresPerUnit(e.at[1])
    // A deck that lands here on ground the terrain has shows where the ground is.
    if (ends.some(o => o.k !== e.k && o.kind === e.kind && !lost[o.k][o.end] && e.height - o.height > BORNE.by * 1.5 && Math.hypot(o.at[0] - e.at[0], o.at[1] - e.at[1]) < near)) return false
    return ends.some(o => o !== e && (o.k === e.k
      ? Math.abs(o.height - e.height) <= Math.min(BORNE.most, BORNE.by + (MAX_GRADE / 2) * e.length)
      : o.kind === e.kind && Math.hypot(o.at[0] - e.at[0], o.at[1] - e.at[1]) < near && Math.abs(o.height - e.height) <= BORNE.by * 1.5))
  })
  const moved = new Set<number>()
  for (const e of found) {
    // No deck climbs so to its other end: the street beyond is another road's.
    const other = ends.find(o => o.k === e.k && o !== e)
    const to = other && (found.includes(other) ? other.height : other.stood)
    if (to === undefined || Math.abs(e.height - to) <= BORNE.by + MAX_GRADE * e.length) {
      lands[e.k][e.end] = lost[e.k][e.end]
      moved.add(e.k)
    }
  }
  return moved
}

/** Railways that climb no steeper than TRACK.grade, by a deck's `road`: not a tram, a funicular, a rack or cable railway or a people mover, nor a street with a former railway in it. */
const TRAIN = /^(rail|subway|light_rail)\//

/** How near a track's end lies to another track it meets, in metres. */
const LEVELS = 3

/** Steepest a railway climbs over a bridge, as a share, the metres its ends may differ by all the same, how near an end its own bank is found, and how near and alike in direction the next track of one bridge runs. */
const TRACK = { grade: 0.04, slack: 1, near: 5, beside: 8, along: 0.98 }

/**
 * Puts the ends of a track's bridge where a railway can run between them.
 * Where one stands so much lower than the other that no train would climb it,
 * the ground there is the street's, or lost under a building the track goes
 * into, and says nothing of the track: that end stands level with the other.
 * So corrected, a track still lower than the next one of its bridge is raised to it.
 */
function railEnds(shaped: Chain[], racks: Set<number>, ground: Array<number[] | null>, grounded: Array<[boolean, boolean]>, lands: Array<[Landing | null, Landing | null]>, held: (k: number) => boolean) {
  const stood = (k: number) => ([0, 1] as const).map(i => lands[k][i]?.height ?? ground[k]![i ? ground[k]!.length - 1 : 0])
  const put = (k: number, end: 0 | 1, height: number) => (lands[k][end] = { height, run: 0, bank: false })
  const tracks = shaped.flatMap((c, k) => (TRAIN.test(c.road ?? '') && c.kind === 'rail' && ground[k] && grounded[k][0] && grounded[k][1] && !held(k) && !c.ways.some(w => racks.has(w)) ? [k] : []))
  const steep = tracks.filter(k => {
    const [a, b] = stood(k)
    const total = along(shaped[k].points)[shaped[k].points.length - 1]
    if (Math.abs(a - b) <= TRACK.grade * total + TRACK.slack) return false
    // A high end on its own terrain or bank is known, and the low one's ground is not the track's; one put on a bank found farther on is a guess, and gives way.
    const low = a < b ? 0 : 1
    const high = (1 - low) as 0 | 1
    const far = (lands[k][high]?.run ?? 0) > TRACK.near
    // Two guesses say nothing of each other.
    if (far && lands[k][low]) return false
    if (far) put(k, high, Math.min(a, b))
    else put(k, low, Math.max(a, b))
    return true
  })
  const heading = (c: Chain) => {
    const [p, q] = [c.points[0], c.points[c.points.length - 1]]
    const long = Math.hypot(q[0] - p[0], q[1] - p[1]) || 1
    return [(q[0] - p[0]) / long, (q[1] - p[1]) / long]
  }
  const raised = steep.flatMap(k => {
    const [c, [x, y]] = [shaped[k], heading(shaped[k])]
    return ([0, 1] as const).flatMap(end => {
      const p = c.points[end ? c.points.length - 1 : 0]
      const near = TRACK.beside / metresPerUnit(p[1])
      const next = tracks.flatMap(j => {
        const [o, [u, v]] = [shaped[j], heading(shaped[j])]
        if (j === k || o.layer !== c.layer || Math.abs(x * u + y * v) < TRACK.along) return []
        return ([0, 1] as const).flatMap(i => {
          const q = o.points[i ? o.points.length - 1 : 0]
          // Beside it, with its end no more than a few steps on.
          return Math.hypot(q[0] - p[0], q[1] - p[1]) < 2 * near && beside(o.points, p).distance < TRACK.beside ? [stood(j)[i]] : []
        })
      })
      const height = Math.max(...next)
      return height > stood(k)[end] ? [{ k, end, height }] : []
    })
  })
  for (const { k, end, height } of raised) put(k, end, height)
}

/** Whether a deck between two grounded ends would climb as no deck does, landing at these heights: the far edge found is another road's. */
function tooSteep(chain: Chain, ground: number[], heights: Array<number | undefined>): boolean {
  const level = [ground[0], ground[ground.length - 1]]
  const [a, b] = heights.map((h, end) => h ?? level[end])
  return Math.abs(a - b) > Math.max(MAX_GRADE * along(chain.points)[chain.points.length - 1], Math.abs(level[0] - level[1]))
}

/** How far in from a deck's end the terrain may already be what stands at it, in metres. */
const STEPPED = 20

/** The sample before a step up in the terrain at a deck's end, steeper than any road: the nearest to it that is as low as the ground there. */
function beforeStep(g: number[], d: number[], end: 0 | 1): number | null {
  const last = end ? g.length - 1 : 0
  const near = d.flatMap((v, i) => (i !== last && Math.abs(v - d[last]) <= STEPPED ? [i] : []))
  if (!near.length) return null
  const low = Math.min(...near.map(i => g[i]))
  const foot = near.filter(i => g[i] <= low + WALL.rough).reduce((a, b) => (Math.abs(b - last) < Math.abs(a - last) ? b : a))
  const rise = g[last] - g[foot]
  return rise < WALL.rise || rise < WALL.steep * Math.abs(d[last] - d[foot]) ? null : foot
}

/**
 * Terrain at the ends of decks that is not the ground there, set to what lies
 * before it. Where one deck goes on as another, it is a wall or a pier if the
 * ground steps down from it along both, or along the one that is not under a
 * roof, which a height on its nodes below the terrain shows. At a tunnel's mouth it is the street
 * or the hill over the tunnel if no road climbs up to it from the deck's other
 * end, but one does reach the ground before the step; else the deck is a
 * viaduct that runs into the hill up there.
 */
function unstepped(shaped: Chain[], ground: Array<number[] | null>, grounded: Array<[boolean, boolean]>, mouths?: Set<string>) {
  const level = (k: number, end: 0 | 1, foot: number) => {
    const g = ground[k]!
    for (let i = end ? g.length - 1 : 0; i !== foot; i += end ? -1 : 1) g[i] = g[foot]
  }
  const roofs = (k: number, d: number[]) => pinsAlong(shaped[k], d, ground[k]!).some(p => p.height < heightAt(d, ground[k]!, p.at) - PIN_BELOW)
  const ends = shaped.flatMap((c, k) => (ground[k] ? ([0, 1] as const).map(end => ({ k, end, at: key(c.points[end ? c.points.length - 1 : 0]), d: along(c.points) })) : []))
  const joints = new Map<string, typeof ends>()
  for (const e of ends) if (!grounded[e.k][e.end]) joints.set(e.at, [...(joints.get(e.at) ?? []), e])
  for (const at of joints.values()) {
    const open = at.filter(e => !roofs(e.k, e.d)).map(e => ({ ...e, foot: beforeStep(ground[e.k]!, e.d, e.end) }))
    if (at.length > 1 && open.length && open.every(e => e.foot !== null)) for (const e of open) level(e.k, e.end, e.foot!)
  }
  for (const { k, end, at, d } of ends) {
    if (!mouths?.has(at)) continue
    const g = ground[k]!
    const foot = beforeStep(g, d, end)
    const [last, other] = end ? [g.length - 1, 0] : [0, g.length - 1]
    const reached = (i: number) => Math.abs(g[i] - g[other]) <= MAX_GRADE * Math.abs(d[i] - d[other])
    if (foot !== null && foot !== other && !reached(last) && reached(foot)) level(k, end, foot)
  }
}

/** Ground under each deck, and the road each grounded end lands on, loaded a few decks at a time and nearby decks together. */
async function groundUnder(shaped: Chain[], edges: Array<[Point[], Point[]]>, grounded: Array<[boolean, boolean]>, onward: Point[][], ground: Ground, roadsOnly: Point[][], marks: Marks, racks: Set<number>, mouths?: Set<string>) {
  const out: Array<number[] | null> = shaped.map(() => null)
  const lands: Array<[Landing | null, Landing | null]> = shaped.map(() => [null, null])
  const roads: Array<[number[], number[]]> = shaped.map(() => [[], []])
  // Z-order of the midpoints at about a tile's size, so consecutive batches mostly share tiles.
  const morton = ([x, y]: Point) => {
    const [xi, yi] = [Math.floor(x * 2 ** 15), Math.floor(y * 2 ** 15)]
    let m = 0
    for (let b = 14; b >= 0; b--) m = m * 4 + ((yi >> b) & 1) * 2 + ((xi >> b) & 1)
    return m
  }
  const lost: Array<[Landing | null, Landing | null]> = shaped.map(() => [null, null])
  const place = shaped.map(c => morton(c.points[Math.floor(c.points.length / 2)]))
  const order = shaped.map((_, k) => k).sort((a, b) => place[a] - place[b])
  const read = (points: Point[]) => points.map(p => ground.at(p))
  for (let i = 0; i < order.length; i += GROUND_BATCH) {
    const batch = order.slice(i, i + GROUND_BATCH)
    // Past a tunnel's mouth the terrain is what lies on the tunnel.
    const atMouth = (k: number) => [shaped[k].points[0], shaped[k].points[shaped[k].points.length - 1]].map(p => !!mouths?.has(key(p))) as [boolean, boolean]
    const out_ = (k: number) => ([0, 1] as const).map(end => (grounded[k][end] && !atMouth(k)[end] ? beyond(shaped[k].points, end, onward, shaped[k].kind === 'road', WALL.far, mouths) : []))
    await ground.load(batch.flatMap(k => [...shaped[k].points, ...edges[k][0], ...edges[k][1], ...out_(k).flat()]))
    for (const k of batch) {
      const g = filled(besideGround(read(shaped[k].points), read(edges[k][0]), read(edges[k][1]), along(shaped[k].points)))
      out[k] = g
      if (!g) continue
      const pts = out_(k)
      const far = pts.map(read)
      roads[k] = far.map(r => r.slice(0, LANDING.reach / LANDING.step)) as [number[], number[]]
      lands[k] = far.map((r, end) => {
        const land = r.length ? landing(r, g[end ? g.length - 1 : 0]) : null
        if (land?.far) return land
        if (!land || offLine(shaped[k].points, end as 0 | 1, pts[end].slice(0, Math.round(land.run / LANDING.step))) > OFF_LINE) return null
        // A hollow reaching past the road's next junction is the junction's ground: the deck comes down to it rather than run on over it.
        // A bank climbing from the end is not: a junction on it lies at the bank's top.
        const road = shaped[k].kind === 'road'
        const junction = junctionAhead(shaped[k].points, end as 0 | 1, onward, road, road ? roadsOnly : onward) - JUNCTION_ROOM
        return land.bank || land.run <= junction ? land : null
      }) as [Landing | null, Landing | null]
      const least = Math.min(...g)
      lost[k] = far.map((r, end) => {
        const at = g[end ? g.length - 1 : 0]
        const land = shaped[k].kind === 'path' || at - least > LOST.low ? null : lostEnd(r, at, lands[k][end]?.height)
        // A road already found as high is measured closer: this one is carried back down the street's own slope.
        if (!land || (lands[k][end]?.height ?? -Infinity) >= land.height) return null
        return overruled(shaped[k], end, land.height, marks) ? null : land
      }) as [Landing | null, Landing | null]
      const stood = lands[k].map(l => l?.height)
      if (grounded[k][0] && grounded[k][1] && tooSteep(shaped[k], g, stood) && tooSteep(shaped[k], g, stood.map((h, end) => lost[k][end]?.height ?? h)))
        lands[k] = lands[k].map(l => (l?.far ? null : l)) as [Landing | null, Landing | null]
      lands[k] = lands[k].map((l, end) => (l?.far && overruled(shaped[k], end, l.height, marks) ? null : l)) as [Landing | null, Landing | null]
    }
  }
  unstepped(shaped, out, grounded, mouths)
  const moved = foundEnds(shaped, out, grounded, lands, lost)
  for (const [k, g] of out.entries())
    if (g && !moved.has(k) && grounded[k][0] && grounded[k][1] && tooSteep(shaped[k], g, lands[k].map(l => l?.height)))
      lands[k] = lands[k].map(l => (l?.far ? null : l)) as [Landing | null, Landing | null]
  railEnds(shaped, racks, out, grounded, lands, k => !!shaped[k].pins?.length || shaped[k].ways.some(w => marks.has(w)))
  const links = shaped.flatMap((chain, k) => (out[k] ? [{ chain, ground: out[k], grounded: grounded[k], lands: lands[k], lost: lost[k] }] : []))
  for (const k of shaped.keys())
    lands[k] = lands[k].map((l, end) => (l?.far && linkedDown(shaped[k], end, l.height, links) ? null : l)) as [Landing | null, Landing | null]
  return { under: out, lands, roads }
}

/**
 * The deck an end rests on, of those within reach of it: one it shares an
 * OSM node with (one running on through it before one ending there too: at a
 * switch or a junction, two decks ending on each other each hold only the
 * other's guess; a road, of its own layer first), else one of its own layer,
 * and of those the nearest. Taking
 * whichever came first let a ramp settle on a lower deck it merely passes
 * over rather than the one it joins.
 */
function restingOn(s: Solved, end: 0 | 1, solved: Solved[]): { height: number; on: Solved } | null {
  const p = s.chain.points[end ? s.chain.points.length - 1 : 0]
  const node = key(s.ends[end])
  let best: { o: Solved; near: ReturnType<typeof beside>; rank: number } | null = null
  for (const o of solved) {
    if (o === s) continue
    const reach = Math.max(...o.chain.edges) + 1
    if (!covers(grow(box(o.chain.points), reach), p)) continue
    const near = beside(o.chain.points, p)
    if (near.distance > reach) continue
    const through = !o.ends.some(e => key(e) === node)
    const level = o.chain.layer === s.chain.layer ? 0 : 1
    // A track prefers one running through before one of its own layer; a road keeps to its layer first, as a ramp under a double deck's upper road does.
    const rank = !o.nodes.has(node) ? 4 + level : s.chain.kind === 'rail' ? (through ? 0 : 2) + level : level * 2 + (through ? 0 : 1)
    if (!best || rank < best.rank || (rank === best.rank && near.distance < best.near.distance)) best = { o, near, rank }
  }
  if (!best) return null
  const { o, near } = best
  return { height: heightAt(o.d, o.z, o.d[near.segment - 1] + (o.d[near.segment] - o.d[near.segment - 1]) * near.t), on: o }
}

/**
 * A walkway that goes on at both ends over the layer of a deck it crosses runs
 * over that deck, whatever its own `layer` says: a passage over a station's
 * tracks between two flights of steps tagged above them.
 */
function liftPassages(shaped: Fitted[], ends: string[][]) {
  for (const [k, c] of shaped.entries()) {
    if (c.kind !== 'path') continue
    const on = ends[k].map(e => Math.min(...shaped.flatMap((o, j) => (j !== k && o.kind === 'path' && ends[j].includes(e) ? [o.layer] : []))))
    const layer = Math.min(...on)
    if (!Number.isFinite(Math.max(...on)) || layer <= c.layer) continue
    if (shaped.some(o => o.kind !== 'path' && o.layer > c.layer && o.layer < layer && meet(box(c.points), box(o.points)) && crossings(c.points, o.points).length > 0)) c.layer = layer
  }
}

/**
 * Where a ramp changes `layer` partway, its two decks meet end to end with
 * neither end held, and each would rest on the other's guess forever: a
 * guess of LAYER_CLEARANCE per layer stood ramps 10 m too high. The joint
 * lies on the straight grade between their far ends instead.
 */
function joint(s: Solved, end: 0 | 1, on: Solved): number | null {
  const other = on.ends.findIndex(p => key(p) === key(s.ends[end]))
  if (other < 0 || on.grounded[other] || on.held?.[other] != null) return null
  // Only ramps: a mainline split by `layer` keeps its bridge's height. A deck OSM gives a height stands at it.
  if ([s, on].some(o => !o.chain.road?.split('/')[0].endsWith('_link') || o.pins.length || o.hung || o.needs.some(n => n.exact))) return null
  const far = (o: Solved, i: number) => o.z[i ? 0 : o.z.length - 1]
  const [ds, dOn] = [s.d[s.d.length - 1], on.d[on.d.length - 1]]
  const [zs, zOn] = [far(s, end), far(on, other)]
  return zs + ((zOn - zs) * ds) / (ds + dOn)
}

/** Whether a deck's height is told by more than its layers and the walkways it meets. A roadway's sidewalk stands as high as the roadway. */
const known = (s: Solved) => s.chain.kind !== 'path' || s.pins.length > 0 || !!sidewalks.get(s.chain)?.some(Boolean)
const free = (s: Solved, end: number) => !s.grounded[end] && s.held?.[end] == null && !s.chain.lid?.[end]
const restAt = (s: Solved, end: number) => s.on.find(r => r.at === s.chain.points[end ? s.chain.points.length - 1 : 0])?.deck

/** A walkway carried by other walkways alone, as a station's passages between its flights of steps are: neither end lands, is held or meets a roadway's deck. */
function hanging(s: Solved): boolean {
  if (known(s) || s.hung || s.needs.some(n => n.exact)) return false
  return [0, 1].every(end => {
    const on = restAt(s, end)
    return free(s, end) && (!on || !known(on))
  })
}

/**
 * One whose height nothing tells: each end meets nothing, or only the free end
 * of the next, as a passage between two flights of steps does. Each then rests
 * on the other's guess, a LAYER_CLEARANCE per layer of the steps.
 */
function floating(s: Solved): boolean {
  return hanging(s) && [0, 1].every(end => {
    const on = restAt(s, end)
    const other = on ? on.ends.findIndex(p => key(p) === key(s.ends[end])) : -1
    return !on || (other >= 0 && free(on, other))
  })
}

/** How high the far end of a walkway stands that is met at `p`, where that is known: on the ground, held, or on a road or railway's deck. */
function leadsTo(s: Solved, p: Point): number {
  const last = s.chain.points.length - 1
  const far = beside(s.chain.points, p).segment > last / 2 ? 0 : 1
  const at = far ? last : 0
  const on = s.on.find(r => r.at === s.chain.points[at])?.deck
  return s.grounded[far] || s.held?.[far] != null || (on && on.chain.kind !== 'path') ? s.z[at] : -Infinity
}

/** Steepest a way up to a walkway climbs, as a share: a ramp, and a flight of steps. */
const WALK = { ramp: 0.12, steps: 0.7 }

/** Whether the layers of a walkway and of what leads up to it put it higher than that can climb to from where it starts. */
function outOfReach(s: Solved): boolean {
  const guess = Math.min(s.g[0], s.g[s.g.length - 1]) + LAYER_CLEARANCE * Math.max(1, s.chain.layer, ...s.on.map(r => r.deck.chain.layer))
  return s.on.some(({ deck, at }) => {
    const from = leadsTo(deck, at)
    return Number.isFinite(from) && guess - from > (deck.chain.road?.startsWith('steps') ? WALK.steps : WALK.ramp) * deck.d[deck.d.length - 1] + 1
  })
}

/** A deck solved again against its needs and what its ends rest on now. */
function resolve(s: Solved, solved: Solved[]) {
  // An end held on an embankment meets the road on it, not a deck that happens to lie alongside.
  const rests = ([0, 1] as const).map(i => (s.grounded[i] || s.held?.[i] != null ? null : restingOn(s, i, solved)))
  s.on = rests.flatMap((r, i) => (r ? [{ deck: r.on, at: s.chain.points[i ? s.chain.points.length - 1 : 0] }] : []))
  const resting = rests.map((r, i) => (r ? Math.max(joint(s, i as 0 | 1, r.on) ?? r.height, continued(s, i as 0 | 1, r.on)) : s.held?.[i] ?? s.lands[i]?.height ?? null)) as [number | null, number | null]
  // Where nobody could walk up to where its layers put it, a passage stands as high as what it crosses asks.
  if (s.needs.length && floating(s) && outOfReach(s)) {
    const top = Math.max(...s.needs.map(n => n.height), ...s.on.map(r => leadsTo(r.deck, r.at)))
    for (const i of [0, 1] as const) resting[i] = Math.min(resting[i] ?? Infinity, top)
  }
  s.z = solve({ ...s.chain, grounded: s.grounded }, s.g, s.needs, resting, s.pins)
  dipped(s)
}

/** Least height over the ground a deck dips to under another, and the least dip worth making, in metres. */
const DIP_FLOOR = 1
const DIP_MIN = 1
/** Road classes by rank: a road never dips under one of lower rank. */
const RANK = ['motorway', 'trunk', 'primary', 'secondary', 'tertiary']
const rank = (s: Pick<Solved, 'chain'>) => {
  const road = s.chain.road?.split('/')[0] ?? ''
  const k = RANK.indexOf(road.replace(/_link$/, ''))
  return k < 0 ? 0 : (RANK.length - k) * 2 - (road.endsWith('_link') ? 1 : 0)
}
/** A road is lifted to one beside it, but a greater road not to a ramp merging into it: the ramp comes down to it. */
const liftsTo = (a: Pick<Solved, 'chain'>, b: Pick<Solved, 'chain'>) => !(b.chain.road?.split('/')[0].endsWith('_link') && rank(a) > rank(b))

/** Each sample's floor: its ground, unless left out, and what it must clear there. */
function floors(s: Solved, { needs = s.needs, ground = true }: { needs?: Need[]; ground?: boolean } = {}): number[] {
  return s.d.map((d, i) => Math.max(ground ? s.g[i] - TERRAIN_SLACK : -Infinity, ...needs.filter(n => !n.exact && Math.abs(n.at - d) <= CURVE / 2).map(n => n.height)))
}

/** A deck pressed down under the dips it has taken, never below its floors. */
function dipped(s: Solved) {
  if (!s.dips?.length) return
  const floor = floors(s)
  s.z = s.z.map((v, i) => Math.max(floor[i], Math.min(v, ...s.dips!.map(dip => dip.height + MAX_GRADE * Math.abs(s.d[i] - dip.at)))))
}

/** The lowest a deck may dip near an end that stands on fill: it comes down from there no steeper than it may. */
function offFill(s: Solved, at: number): number {
  const total = s.d[s.d.length - 1]
  return Math.max(...([0, 1] as const).map(i => (s.held?.[i] ?? -Infinity) - MAX_GRADE * (i ? total - at : at)))
}

/**
 * Decks lowered so a road climbing from the ground can clear them where OSM
 * puts it over them: each dips under it on sag curves, above its own floors.
 */
function dipUnder(solved: Solved[]): Solved[] {
  const lowered = new Set<Solved>()
  // A footway can climb or be mapped wrong; a railway or a greater road does not dip for it.
  for (const s of solved.filter(x => x.chain.kind === 'road')) {
    const n = s.d.length
    const total = s.d[n - 1]
    const anchored = ([0, 1] as const).map(i => s.grounded[i] || s.held?.[i] != null || s.on.some(r => r.at === s.chain.points[i ? n - 1 : 0]))
    const cap = (at: number) => Math.min(anchored[0] ? s.z[0] + MAX_GRADE * at : Infinity, anchored[1] ? s.z[n - 1] + MAX_GRADE * (total - at) : Infinity)
    for (const o of solved) {
      // A deck pinned where OSM gives its height stands there: the road over it is the one mapped wrong.
      if (o.pins.length || o.chain.layer >= s.chain.layer || o.chain.kind !== 'road' || rank(o) > rank(s) || !meet(box(s.chain.points), box(o.chain.points))) continue
      for (const { at, segment, t, clear } of over(s, o)) {
        const there = o.d[segment - 1] + (o.d[segment] - o.d[segment - 1]) * t
        const z = heightAt(o.d, o.z, there)
        const room = Math.min(heightAt(s.d, s.z, at), cap(at)) - clear
        const floor = Math.max(heightAt(o.d, o.g, there) + DIP_FLOOR, offFill(o, there), floors(o)[Math.min(o.d.length - 1, Math.round(there / STEP))])
        // Not worth it, or not enough to clear it.
        if (z - room < DIP_MIN || floor > room + 0.1) continue
        // A metre under, so the sag curves eased in later still leave the room.
        ;(o.dips ??= []).push({ at: there, height: Math.max(floor, room - 1) })
        dipped(o)
        lowered.add(o)
      }
    }
  }
  return [...lowered]
}

/** Metres over which an end is brought onto the deck it rests on, at most. */
const MEET_RUN = 60
/** Metres over which a deck running within the one it rests on eases onto its height, and its vertical curve; the least such stretch, in metres; and the least cosine between them along it. */
const MERGE_MIN = 12
const MERGING = 0.9
const MERGE_EASE = 60

/** Each end resting on another deck brought onto it, the difference faded out along this one: the last word, after easing and camber. */
function meetRests(s: Solved, pinned = false) {
  const n = s.z.length
  const total = s.d[n - 1]
  for (const end of [0, 1] as const) {
    // An end whose own height is known stays there.
    if (pinned && s.pins.some(p => (end ? total - p.at : p.at) <= END_PIN)) continue
    const p = s.chain.points[end ? n - 1 : 0]
    const rest = s.on.find(r => r.at === p)
    if (!rest) continue
    const o = rest.deck
    const near = beside(o.chain.points, p)
    const by = heightAt(o.d, o.z, o.d[near.segment - 1] + (o.d[near.segment] - o.d[near.segment - 1]) * near.t) - s.z[end ? n - 1 : 0]
    if (Math.abs(by) < 0.01) continue
    const run = Math.min(MEET_RUN, total / 2)
    s.z = s.z.map((v, i) => {
      const u = Math.max(0, 1 - (end ? total - s.d[i] : s.d[i]) / run)
      return v + by * u * u * (3 - 2 * u)
    })
  }
}

/**
 * Where a deck runs within the one an end rests on for a stretch, as a ramp
 * merging into a main line does, it takes that deck's height along the
 * stretch, so neither shows through the other: the difference, eased in over
 * MERGE_EASE before the stretch and smoothed into a vertical curve, added on.
 */
function merged(s: Solved) {
  const n = s.z.length
  const total = s.d[n - 1]
  const delta = new Array<number>(n).fill(0)
  for (const end of [0, 1] as const) {
    const rest = s.on.find(r => r.at === s.chain.points[end ? n - 1 : 0])
    if (!rest) continue
    const o = rest.deck
    const reach = Math.max(...o.chain.edges) + Math.max(...s.chain.edges)
    const under = (i: number, inside: boolean) => {
      const p = s.chain.points[i]
      const near = beside(o.chain.points, p, nearSegments(o.chain.points, p, reach))
      if (!near.alongside) return null
      if (inside) {
        // Within it and running with it, as a merge does, not meeting it square at a junction.
        const [a, b] = [s.chain.points[Math.max(0, i - 1)], s.chain.points[Math.min(n - 1, i + 1)]]
        const [q0, q1] = [o.chain.points[near.segment - 1], o.chain.points[near.segment]]
        const cos = ((b[0] - a[0]) * (q1[0] - q0[0]) + (b[1] - a[1]) * (q1[1] - q0[1])) / (Math.hypot(b[0] - a[0], b[1] - a[1]) * Math.hypot(q1[0] - q0[0], q1[1] - q0[1]) || 1)
        if (near.distance > sideAt(o.chain, near.left ? 0 : 1, near.segment - 1, near.t) || Math.abs(cos) < MERGING) return null
      }
      return heightAt(o.d, o.z, o.d[near.segment - 1] + (o.d[near.segment] - o.d[near.segment - 1]) * near.t)
    }
    const from = (i: number) => (end ? total - s.d[i] : s.d[i])
    const order = end ? [...Array(n).keys()].reverse() : [...Array(n).keys()]
    // Resting at one end only, it may merge along its whole length; resting at both, each end takes its half.
    const half = s.on.length > 1 ? total / 2 : total
    let stretch = -1
    for (const i of order) {
      if (from(i) > half || under(i, true) === null) break
      stretch = from(i)
    }
    if (stretch < MERGE_MIN) continue
    for (const i of order) {
      const past = from(i) - stretch
      const z = past < MERGE_EASE && from(i) <= half ? under(i, false) : null
      if (z === null) break
      const u = past <= 0 ? 1 : 1 - past / MERGE_EASE
      delta[i] = (z - s.z[i]) * u * u * (3 - 2 * u)
    }
  }
  if (delta.every(v => Math.abs(v) < 0.01)) return
  const eased = smooth(delta, s.d, delta.map(() => -Infinity), MERGE_EASE)
  s.z = s.z.map((v, i) => v + eased[i])
}

/**
 * Shortest deck whose end may stand on lost fill, how steep the deck may come
 * down to it, how far the terrain must lie below for it to count and how far
 * at most, an embankment being about as high as one crossing, how near another
 * deck's end shares the approach, all in metres. An end whose terrain
 * clears what it crosses within `least` of it, short of `bank` at most, has its bank still.
 */
const FILL = { least: 60, grade: 0.035, rise: 2, most: 12, twin: 30, bank: 1 }

/** Height of an end standing on fill the terrain has lost with the bridge: too low by far for the deck to clear what it crosses. */
function onFill(s: Solved, end: 0 | 1): number | null {
  const total = s.d[s.d.length - 1]
  if (s.chain.kind === 'path' || total < FILL.least || s.pins.length || Math.abs(s.g[s.g.length - 1] - s.g[0]) > MAX_GRADE * total) return null
  const g = s.g[end ? s.g.length - 1 : 0]
  const under = (crossedBy.get(s.chain) ?? []).filter(c => c.kind === 'road' || c.kind === 'rail')
    .map(c => ({ kind: c.kind as 'road' | 'rail', level: c.level ?? heightAt(s.d, s.g, c.at), off: end ? total - c.at : c.at }))
  const needs = under.map(c => c.level + CLEARANCE[c.kind] - FILL.grade * c.off)
  // It clears one close by as it stands: the terrain has the bank, and another way nearly as high as the end is not passed under.
  if (needs.some((need, k) => under[k].off <= FILL.least && g >= need - FILL.bank)) return null
  const from = Math.max(-Infinity, ...needs)
  const rise = from - Math.max(g, s.lands[end]?.height ?? -Infinity)
  // Farther below, it is no lost embankment but a hill the deck crosses to, or one a road on the map is still to be dug through.
  return rise > FILL.rise && rise < FILL.most ? from : null
}

/**
 * Heights of the ends that stand on lost fill; null for the rest. Where the
 * deck beside it lands on the terrain, so does this one: one approach carries
 * both. Ends meeting at a point stand at one height.
 */
function onFills(solved: Solved[], marks: Marks): Array<Array<number | null>> {
  const links = solved.map(s => ({ chain: s.chain, ground: s.g, grounded: s.grounded, lands: s.lands }))
  const own = solved.map(s => ([0, 1] as const).map(i => {
    const fill = s.grounded[i] ? onFill(s, i) : null
    return fill === null || overruled(s.chain, i, fill, marks) || linkedDown(s.chain, i, fill, links) ? null : fill
  }))
  const ends = solved.flatMap((s, k) => ([0, 1] as const).filter(i => s.grounded[i]).map(i => ({ s, i, at: s.ends[i], fill: own[k][i], long: s.d[s.d.length - 1] >= FILL.least })))
  return solved.map((s, k) => own[k].map((fill, i) => {
    if (fill === null) return null
    const [x, y] = s.ends[i]
    const near = FILL.twin / metresPerUnit(y)
    let height = fill
    for (const o of ends) {
      if (o.s === s && o.i === i) continue
      const apart = Math.hypot(o.at[0] - x, o.at[1] - y)
      if (o.fill === null && (apart === 0 || (o.long && o.s !== s && o.s.chain.kind === s.chain.kind && apart < near))) return null
      if (o.fill !== null && apart === 0) height = Math.max(height, o.fill)
    }
    return height
  }))
}

/**
 * Height of a sidewalk's end abreast of its roadway's, where the terrain has
 * lost the ground both land on. Only where it is mapped as the road's sidewalk:
 * another walkway beside a bridge may well run lower.
 */
function abreast(s: Solved, end: 0 | 1, solved: Solved[]): number | null {
  if (!s.chain.sidewalk || !s.grounded[end] || s.pins.length) return null
  const [x, y] = s.ends[end]
  let best: { apart: number; height: number } | null = null
  for (const o of solved) {
    if (o.chain.kind !== 'road' || o.chain.layer !== s.chain.layer) continue
    const reach = Math.max(...o.chain.edges) + Math.max(...s.chain.edges) + SIDEWALK_REACH + MET
    for (const i of [0, 1] as const) {
      const height = o.held?.[i] ?? (o.grounded[i] ? (o.lands[i]?.height ?? o.g[i ? o.g.length - 1 : 0]) : null)
      const apart = Math.hypot(o.ends[i][0] - x, o.ends[i][1] - y) * metresPerUnit(y)
      if (height !== null && apart < reach && apart < (best?.apart ?? Infinity)) best = { apart, height }
    }
  }
  const own = Math.max(s.g[end ? s.g.length - 1 : 0], s.lands[end]?.height ?? -Infinity)
  return best && best.height - own > FILL.rise ? best.height : null
}

/** Height of a road's grounded end that lies on another roadway raised onto lost fill: a short link between carriageways, which rises with them. */
function onRaised(s: Solved, end: 0 | 1, solved: Solved[]): number | null {
  if (s.chain.kind !== 'road' || !s.grounded[end] || s.pins.length || s.d[s.d.length - 1] >= FILL.least) return null
  const p = s.chain.points[end ? s.chain.points.length - 1 : 0]
  const own = Math.max(s.g[end ? s.g.length - 1 : 0], s.lands[end]?.height ?? -Infinity)
  let height = -Infinity
  for (const o of solved) {
    if (o === s || o.chain.kind !== 'road' || o.chain.layer !== s.chain.layer || !o.held?.some(h => h !== null) || !onDeck(o.chain, p)) continue
    const near = beside(o.chain.points, p)
    const at = o.d[near.segment - 1] + (o.d[near.segment] - o.d[near.segment - 1]) * near.t
    height = Math.max(height, heightAt(o.d, o.z, at), offFill(o, at))
  }
  return height - own > FILL.rise ? height : null
}

/** The least height an end must start from to reach every need along its deck within MAX_GRADE. */
function reaching(s: Solved, end: 0 | 1): number {
  const total = s.d[s.d.length - 1]
  return Math.max(-Infinity, ...s.needs.map(n => n.height - MAX_GRADE * (end ? total - n.at : n.at)))
}

/**
 * Where a deck carries straight on into another, end to end, the joint stands
 * high enough for both to reach what they must clear: a promenade passing
 * through a tower into its approach is not held down to the approach's
 * height. An end resting partway along another deck takes that deck's height.
 */
function continued(s: Solved, end: 0 | 1, on: Solved): number {
  const p = s.chain.points[end ? s.chain.points.length - 1 : 0]
  const scale = metresPerUnit(p[1])
  const ends = [on.chain.points[0], on.chain.points[on.chain.points.length - 1]]
  const other = ends.findIndex(q => Math.hypot(q[0] - p[0], q[1] - p[1]) * scale <= Math.max(...on.chain.edges) + 1)
  if (other < 0 || on.grounded[other]) return -Infinity
  return Math.max(reaching(s, end), reaching(on, other as 0 | 1))
}

/** Shortest a deck may be that meets nothing at either end, and the most a landed end may stand over the ground, in metres. */
const SCRAP = 30
const LANDED = 1.5
/** Most a survey leaves an end over the road on the ground it meets, in metres: less than LANDED, so that it lands. */
const AIR = 1
/** The same where that road is on a bank, which the terrain often lacks. */
const BANK = 3
/** How far past a deck's end the road on the ground may take to be at its height, in metres. */
const BEYOND = 60

/** Metres of a survey its slope at an end is read over, and the farthest from the end it may begin and still say where that stands. */
const SLOPE = { least: 4, over: 30, from: 35 }
/** How near the terrain a survey carried on past its end must come to have come down to it, in metres. */
const DOWN_TO = 0.5

/**
 * Height a survey gives the end of a road's deck, carried on at its own slope from the last places surveyed,
 * and that slope, falling away from the deck, read over so many metres; null where it says nothing of the end.
 */
function surveyedEnd(s: Solved, end: number): { height: number; falls: number; over: number } | null {
  const total = s.d[s.d.length - 1]
  const own = s.pins.filter(p => p.surveyed).map(p => ({ off: end ? total - p.at : p.at, height: p.height })).sort((a, b) => a.off - b.off)
  if (s.chain.kind !== 'road' || !own.length || own[0].off <= END_PIN || own[0].off > SLOPE.from) return null
  const last = own.filter(p => p.off - own[0].off <= SLOPE.over).pop()!
  if (last.off - own[0].off < SLOPE.least) return null
  const falls = (last.height - own[0].height) / (last.off - own[0].off)
  return Math.abs(falls) > RUN_OUT ? null : { height: own[0].height - falls * own[0].off, falls, over: last.off }
}

/** Places where a road going straight on from a deck's end would run, up to BEYOND past it. */
function goingOn(s: Solved, end: number): Point[] {
  const points = s.chain.points
  const [from, to] = end ? [points[points.length - 2], points[points.length - 1]] : [points[1], points[0]]
  const long = Math.hypot(to[0] - from[0], to[1] - from[1]) * metresPerUnit(to[1]) || 1
  return Array.from({ length: BEYOND / STEP }, (_, i) => {
    const t = ((i + 1) * STEP) / long
    return [to[0] + (to[0] - from[0]) * t, to[1] + (to[1] - from[1]) * t]
  })
}

/** Whether a footbridge is short and at neither end lands on the ground or carries on onto another deck's surface at its height. */
function scrap(s: Solved, solved: Solved[]): boolean {
  const n = s.z.length
  if (s.chain.kind !== 'path' || s.d[n - 1] >= SCRAP) return false
  return ([0, 1] as const).every(end => {
    const i = end ? n - 1 : 0
    const p = s.chain.points[i]
    if (s.grounded[end] && s.z[i] - Math.max(s.g[i], s.lands[end]?.height ?? -Infinity) <= LANDED) return false
    return !solved.some(o => {
      if (o === s || !covers(grow(box(o.chain.points), Math.max(...o.chain.edges) + 1), p)) return false
      const near = beside(o.chain.points, p)
      if (!near.alongside || near.distance > sideAt(o.chain, near.left ? 0 : 1, near.segment - 1, near.t) + 0.5) return false
      return Math.abs(heightAt(o.d, o.z, o.d[near.segment - 1] + (o.d[near.segment] - o.d[near.segment - 1]) * near.t) - s.z[i]) <= 0.3
    })
  })
}

/** A deck's nodes tagged `ele`, at their places along it, those it can believe (see `trustedPins`). */
function pinsAlong(chain: Chain, d: number[], g: number[]): Pin[] {
  const pins = (chain.pins ?? []).flatMap(({ point, height, under, surveyed }) => {
    const near = beside(chain.points, point)
    // A pin's node is on the way; off it, it is a way folded into another deck.
    if (near.distance > 1) return []
    return [{ at: d[near.segment - 1] + (d[near.segment] - d[near.segment - 1]) * near.t, height, ...(under ? { under } : {}), ...(surveyed ? { surveyed } : {}) }]
  })
  return trustedPins(pins, d, g)
}

/**
 * The ground under a deck, no higher than DECK_DEPTH under its pins `under`
 * a roof: there the terrain is the roof, as over a covered way, and the deck
 * runs beneath it. Past the first and last of them the nearest holds, but
 * toward an end that is `grounded` the roof ends: the road comes out on the
 * terrain there, or as high as that pin where no road climbs so far.
 */
function roofed(g: number[], d: number[], pins: Pin[], grounded: [boolean, boolean]): number[] {
  const roof = pins.filter(p => p.under).sort((a, b) => a.at - b.at)
  if (!roof.length) return g
  const road = (at: number) => {
    if (at <= roof[0].at) return roof[0].height
    const j = roof.findIndex(p => p.at >= at)
    if (j < 0) return roof[roof.length - 1].height
    const [a, b] = [roof[j - 1], roof[j]]
    return a.height + ((b.height - a.height) * (at - a.at)) / (b.at - a.at || 1)
  }
  const out = g.map((v, i) => Math.min(v, road(d[i]) - DECK_DEPTH))
  for (const end of [0, 1] as const) {
    const [pin, last] = end ? [roof[roof.length - 1], g.length - 1] : [roof[0], 0]
    const run = Math.abs(d[last] - pin.at)
    // A pin past the roof has the deck come out before it.
    if (!grounded[end] || run <= END_PIN || pins.some(p => (end ? p.at > pin.at : p.at < pin.at))) continue
    const lands = Math.abs(g[last] - pin.height) <= MAX_GRADE * run ? g[last] : Math.min(g[last], pin.height)
    for (const [i, at] of d.entries()) {
      const past = (end ? at - pin.at : pin.at - at) / run
      if (past > 0) out[i] = Math.min(g[i], pin.height - DECK_DEPTH + (lands - pin.height + DECK_DEPTH) * past)
    }
  }
  return out
}

/** The samples either side of a distance along a deck, or the one at it. */
function bracketing(d: number[], at: number): number[] {
  const i = d.findIndex(v => v >= at - 1e-6)
  if (i < 0) return [d.length - 1]
  return Math.abs(d[i] - at) < 1e-6 || i === 0 ? [i] : [i - 1, i]
}

/**
 * A pinned deck put back through its pins: the difference at each, taken
 * linearly between them and faded out from the outer pins to the ends, which
 * stay as they meet what they rest on.
 */
function repinned(s: Solved, pins: Array<{ at: number; height: number }> = s.pins) {
  if (!pins.length) return
  const total = s.d[s.d.length - 1]
  const off = [...pins].sort((a, b) => a.at - b.at).map(p => ({ at: p.at, by: p.height - heightAt(s.d, s.z, p.at) }))
  if (off.every(o => Math.abs(o.by) < 0.01)) return
  // A pin at an end is that end's height; other ends stay as they meet what they rest on.
  const marks = [
    ...(off[0].at <= END_PIN ? [] : [{ at: 0, by: 0 }]),
    ...off,
    ...(total - off[off.length - 1].at <= END_PIN ? [] : [{ at: total, by: 0 }]),
  ]
  if (marks.length === 1) {
    s.z = s.z.map(v => v + marks[0].by)
    return
  }
  let k = 1
  s.z = s.z.map((v, i) => {
    while (k < marks.length - 1 && marks[k].at < s.d[i]) k++
    const [a, b] = [marks[k - 1], marks[k]]
    const t = Math.max(0, Math.min(1, b.at - a.at < 1e-9 ? 1 : (s.d[i] - a.at) / (b.at - a.at)))
    return v + a.by + (b.by - a.by) * t
  })
}

/** Metres past a deck's half width that a node beneath it is still under it. */
const OVERHEAD_REACH = 1

/**
 * Ways whose pins lie under a higher deck have them marked so: the terrain
 * there is the deck's, as lidar takes it for ground, so a pin below it holds.
 */
function pinnedUnder(ways: Way[]): Way[] {
  return ways.map(w => {
    if (!w.pins?.length) return w
    const higher = ways.filter(o => o.layer > w.layer)
    const over = (p: Point) => higher.some(o => covers(grow(box(o.points), o.width / 2 + OVERHEAD_REACH), p) && beside(o.points, p).distance < o.width / 2 + OVERHEAD_REACH)
    return { ...w, pins: w.pins.map(pin => (pin.under || !over(w.points[pin.vertex]) ? pin : { ...pin, under: true })) }
  })
}

/**
 * Whether the roads in an outline run on one surface: some meet at a node, as
 * at a junction, none crosses another without one, as on a level above, and no
 * two are mapped on different layers or levels. A deck's own layer does not
 * tell, as 0 and none count as 1 there.
 */
function oneSurface(roads: Chain[], ways: Way[]): boolean {
  const ids = new Set(roads.flatMap(c => c.ways))
  const storeys = ways.filter(w => ids.has(w.id)).map(w => w.storey?.split('/') ?? [])
  if ([0, 1].some(part => new Set(storeys.flatMap(s => (s[part] ? [s[part]] : []))).size > 1)) return false
  const nodes = roads.map(c => new Set(c.points.map(key)))
  let joined = false
  for (const [i, a] of roads.entries())
    for (const [j, b] of roads.entries()) {
      if (j <= i || !meet(box(a.points), box(b.points))) continue
      if (b.points.some(p => nodes[i].has(key(p)))) joined = true
      if (passes(a.points, b.points)) return false
    }
  return joined
}

/** Whether a line crosses another between the nodes of both. */
const passes = (a: Point[], b: Point[]) => {
  const side = (p: Point, q: Point, r: Point) => Math.sign((q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0]))
  return a.slice(1).some((a1, i) => b.slice(1).some((b1, j) => {
    const [a0, b0] = [a[i], b[j]]
    return side(a0, a1, b0) * side(a0, a1, b1) < 0 && side(b0, b1, a0) * side(b0, b1, a1) < 0
  }))
}

/** The decks of `input`, each settled against its ground, what it crosses, its pins and the decks it meets. */
async function settled(input: DeckInput, ground: Ground, surveyedWays = input.ways): Promise<Solved[]> {
  const ways = pinnedUnder(input.ways)
  const decks = absorbTracks(absorbPaths(fitted(parted(chains(ways), ways, input.outlines), input.outlines, input.kerbs))) as Fitted[]
  // An end lands where a road on the ground meets it, rests where it meets
  // another deck, and lands at a dead end. A deck in an outline reaches as far
  // as the outline fitted it, not just its carriageway: shaping comes later
  // and needs to know which ends land.
  // Nor is an end a dead one on a walkway since taken into the roadway beside it.
  const taken = decks.flatMap(o => ways.filter(w => w.kind === 'path' && o.kind === 'road' && o.ways.includes(w.id)).map(w => ({ o, w, reach: Math.max(1, w.width / 2) })))
  const grounded = decks.map((c, k) => [c.points[0], c.points[c.points.length - 1]].map(p => {
    if (input.onGround.has(key(p))) return true
    if (taken.some(({ o, w, reach }) => o !== c && covers(grow(box(w.points), reach), p) && beside(w.points, p).distance < reach)) return false
    return !decks.some((o, j) => {
      const reach = Math.max(1, ...(o.fit ?? o.edges))
      return j !== k && covers(grow(box(o.points), reach), p) && beside(o.points, p).distance < reach
    })
  }) as [boolean, boolean])

  const resampled = decks.map(c => ({ ...c, points: resample(c.points, STEP) }))
  const shapes = shapeDecks(resampled, input.outlines, grounded)
  const surfaces = new Map(decks.flatMap(c => (c.outline ? [c.outline] : [])).map(name => [name, oneSurface(decks.filter(c => c.outline === name), ways)]))
  // A deck in an outline that could not be shaped to it keeps the edges fitted to it.
  const shaped: Fitted[] = clearOfWalkways(resampled.map(({ fit, ...c }, k) => {
    const shape = shapes[k]
    if (!shape) return widen(fit ? { ...c, edges: fit } : c, STEP)
    return widen({ ...c, whole: shape.whole && surfaces.get(c.outline!), sides: shape.sides, caps: shape.caps, edges: [Math.max(...shape.sides[0]), Math.max(...shape.sides[1])] }, STEP)
  }))
  liftPassages(shaped, decks.map(c => [c.points[0], c.points[c.points.length - 1]].map(key)))
  markSidewalks(shaped)
  // An elevated line follows its streets; on a bridge whose height is known it keeps the bridge's grade.
  const levelled = (o?: Outline) => o?.deck !== undefined || o?.top !== undefined
  for (const c of shaped) c.el = c.kind === 'rail' && EL.test(c.road ?? '') && !levelled(outlineOf(c, input.outlines))
  // Not a bridge with an end over water, which stands on piers there as high as its approaches.
  const overWater = (c: Fitted) => [c.points[0], c.points[c.points.length - 1]].some(p => input.water.some(ring => covers(box(ring), p) && inside(p, ring)))
  // A track's layer counts levels only where it meets or crosses one of a lower layer; else it is over a street's bridge farther on.
  const tracks = shaped.filter(c => c.kind === 'rail')
  const meets = (a: Fitted, b: Fitted) => [a.points[0], a.points[a.points.length - 1]].some(p => covers(grow(box(b.points), LEVELS), p) && beside(b.points, p).distance < LEVELS)
  for (const c of tracks)
    if (c.layer > 1 && !overWater(c)) c.single = !tracks.some(o => o.layer < c.layer && meet(grow(box(o.points), LEVELS), box(c.points)) && (meets(c, o) || meets(o, c) || crossings(c.points, o.points).length > 0))
  const edges = shaped.map(edgePoints)
  const onward = input.crossed.filter(c => c.kind === 'road' || c.kind === 'path').map(c => c.points)
  await crossedLevels(shaped, decks.map(c => new Set(c.points.map(key))), input, ground)
  const marks = marksOf(surveyedWays)
  const { under, lands, roads } = await groundUnder(shaped, edges, grounded, onward, ground, input.crossed.filter(c => c.kind === 'road').map(c => c.points), marks, new Set(input.ways.filter(w => w.rack).map(w => w.id)), input.mouths)

  for (const [k, lid] of lidEnds(shaped, under, input).entries()) if (lid.some(Boolean)) shaped[k].lid = lid
  // Nor is it single where the terrain has the sea or a tidal river at an end, which are mapped by their coast alone.
  for (const [k, g] of under.entries()) if (g && shaped[k].single && Math.min(g[0], g[g.length - 1]) <= STILL.sea) shaped[k].single = false

  // The lowest ground under each outline that records a deck height, which that height is measured from.
  // Its lowest layer is the deck that height is of; a deck over it is carried above.
  const bases = new Map<string, Base>()
  shaped.forEach((chain, k) => {
    const outline = outlineOf(chain, input.outlines)
    if ((outline?.deck === undefined && outline?.top === undefined) || !under[k]) return
    for (const [i, p] of chain.points.entries()) {
      if (!within(p, outline.rings)) continue
      const base = bases.get(outline.id) ?? { ground: Infinity, layer: chain.layer, top: -Infinity }
      const top = chain.kind === 'road' && alongSpan(outline, p) !== null ? Math.max(base.top, chain.layer) : base.top
      bases.set(outline.id, { ground: Math.min(base.ground, surface(under[k]![i])), layer: Math.min(base.layer, chain.layer), top })
    }
  })

  // Lower layers first, so a deck over another clears it.
  const solved: Solved[] = []
  for (const k of shaped.map((_, k) => k).sort((a, b) => shaped[a].layer - shaped[b].layer)) {
    const chain = shaped[k]
    const d = along(chain.points)
    if (!under[k]) continue
    const pins = pinsAlong(chain, d, under[k])
    const g = roofed(under[k], d, pins, grounded[k])
    const need = needs({ chain, d, g, pins }, input, solved.filter(o => o.chain.layer < chain.layer), bases)
    const own = decks[k].points
    const landed = lands[k].map(l => l?.height ?? null) as [number | null, number | null]
    const z = solve({ ...chain, grounded: grounded[k] }, g, need, landed, pins)
    const outline = outlineOf(chain, input.outlines)
    const hung = outline ? hungStretch(chain.points, chain.points.map(p => within(p, outline.rings)), outline) : null
    solved.push({
      chain, d, g, grounded: grounded[k], needs: need, hung, z, on: [], lands: lands[k], roads: roads[k],
      ends: [own[0], own[own.length - 1]], nodes: new Set(own.map(key)), pins,
    })
  }
  // An end meeting only ways on an embankment is on fill the bare-earth terrain
  // leaves out: it starts as high as it must to clear what it crosses just beyond,
  // and no lower than the road it lands on past a hollow the terrain blurs its end into.
  const fills = onFills(solved, marks)
  const hold = (s: Solved, held: [number | null, number | null]) => {
    if (held.every(h => h === null)) return
    s.held = ([0, 1] as const).map(i => held[i] ?? s.held?.[i] ?? null) as [number | null, number | null]
    s.grounded = s.grounded.map((g, i) => g && held[i] === null) as [boolean, boolean]
  }
  for (const [k, s] of solved.entries())
    hold(s, ([0, 1] as const).map(i => {
      if (!s.grounded[i]) return null
      const landed = s.lands[i]?.height ?? -Infinity
      if (input.raised?.has(key(s.ends[i]))) return Math.max(s.g[i ? s.g.length - 1 : 0], reaching(s, i), landed)
      const fill = fills[k][i]
      return fill === null ? null : Math.max(fill, landed)
    }) as [number | null, number | null])
  // Once the roadways' ends are known, those of their sidewalks and of the links that end on them follow.
  const follows = solved.map(s => ([0, 1] as const).map(i => {
    const height = abreast(s, i, solved) ?? onRaised(s, i, solved)
    return height === null || overruled(s.chain, i, height, marks) ? null : height
  }) as [number | null, number | null])
  for (const [k, s] of solved.entries()) hold(s, follows[k])
  // Settle the decks against each other: an end resting on another deck takes
  // that deck's height there, and decks side by side are joined at the higher
  // one. Some rounds, so a height carries through a ramp joining a ramp, and a
  // deck lifted to its neighbour can lift the next one along. A join is not
  // arched over again: that would carry a lift along the whole deck, and from
  // it to the next, ratcheting a whole interchange up.
  for (let round = 0; round < SETTLE; round++) {
    for (const s of solved) {
      // What it clears below may have settled higher since it was solved.
      s.needs = needs(s, input, solved.filter(o => o.chain.layer < s.chain.layer), bases)
      resolve(s, solved)
    }
    for (let pass = 0; pass < SETTLE; pass++) joinNeighbours(solved, undefined, undefined, liftsTo)
  }
  // Where a deck cannot climb clear of one it crosses over, the lower one dips under it instead.
  const lowered = new Set(dipUnder(solved))
  // The roads over a lowered deck clear it as it is now, and the decks resting on it follow it down.
  if (lowered.size)
    for (let pass = 0; pass < SETTLE; pass++)
      for (const s of solved) {
        const over = solved.some(o => lowered.has(o) && o.chain.layer < s.chain.layer && meet(box(s.chain.points), box(o.chain.points)))
        if (!over && !s.on.some(r => lowered.has(r.deck))) continue
        s.needs = needs(s, input, solved.filter(o => o.chain.layer < s.chain.layer), bases)
        resolve(s, solved)
        if (s.on.some(r => lowered.has(r.deck))) lowered.add(s)
      }
  // A pinned deck already runs on its vertical curves through its pins, which averaging would pull off them; fairing eases it into the road beyond.
  for (const s of solved) if (!s.pins.length) s.z = eased(s, input.onGround)
  // Easing moves twins a few centimetres apart; side by side, they meet exactly.
  joinNeighbours(solved, undefined, EASED, liftsTo)
  for (const s of solved) s.z = cambered(s.z, s.d, s.needs)
  for (let pass = 0; pass < SETTLE; pass++) for (const s of solved) meetRests(s)
  faired(solved, input, bases)
  liftedBeside(solved)
  for (let pass = 0; pass < SETTLE; pass++) for (const s of solved) meetRests(s)
  // Decks rested on first, so one resting on a merged deck meets it as it ends up.
  const depth = (s: Solved, seen = new Set<Solved>()): number => (seen.has(s) ? 0 : (seen.add(s), Math.max(0, ...s.on.map(r => 1 + depth(r.deck, seen)))))
  for (const s of [...solved].sort((a, b) => depth(a) - depth(b))) merged(s)
  for (let pass = 0; pass < SETTLE; pass++) for (const s of solved) meetRests(s)
  await layOnLids(solved, ground)
  // Bringing ends onto what they rest on and merges may have moved a pinned deck a little off its pins: put back.
  for (const s of solved) repinned(s)
  return solved
}

/** How far under a mapped height the terrain may lie and still be the deck there, in metres: its noise. */
const MAPPED_SLACK = 0.1

/**
 * Roads on a lid the terrain has as its ground lie on that, not on an arch from
 * one end to the other: a lid falls and rises with the streets it joins. A
 * mapped height wins over the terrain: a road that has one the terrain does not
 * reach keeps the profile solved for it, as does one that passes over a deck
 * whose own height is mapped.
 */
async function layOnLids(solved: Solved[], ground: Ground) {
  const lying = solved.filter(s => s.chain.stands && !s.pins.length)
  const told = new Map<Solved, Need[]>()
  for (let i = 0; i < lying.length; i += GROUND_BATCH) {
    const batch = lying.slice(i, i + GROUND_BATCH)
    await ground.load(batch.flatMap(s => s.chain.points))
    for (const s of batch) {
      const z = filled(s.chain.points.map(p => ground.at(p)))
      if (!z) continue
      const lid = smooth(z, s.d, z.map(() => -Infinity), LID.ease)
      const least = [...(mapped.get(s.chain) ?? []), ...overLower(s, solved.filter(o => o.chain.layer < s.chain.layer && o.pins.length))]
      if (least.every(n => (n.exact ? Math.abs(n.height - heightAt(s.d, lid, n.at)) : n.height - heightAt(s.d, lid, n.at)) <= MAPPED_SLACK)) s.z = lid
      else told.set(s, least)
    }
  }
  for (let pass = 0; pass < SETTLE; pass++) for (const s of lying) meetRests(s)
  // Meeting the lid at its ends may have let a short one down again.
  for (const [s, least] of told) {
    const pins = least.filter(n => n.height > heightAt(s.d, s.z, n.at)).sort((a, b) => a.at - b.at)
    if (pins.length) repinned(s, pins)
  }
}

/**
 * The decks a survey holds, and the rest as they stand without it but for what it corrects near them (see runout.ts).
 * Gives those it moved, with the heights they had without it.
 */
async function ranOut(input: DeckInput, solved: Solved[], ground: Ground) {
  // A height known otherwise that a survey beside it rules out is of another part of the deck, or wrong.
  for (const s of solved) {
    const own = s.pins.filter(p => p.surveyed)
    if (own.length) s.pins = s.pins.filter(p => p.surveyed || own.every(o => Math.abs(o.height - p.height) <= Math.max(PIN_SLACK, RUN_OUT * Math.abs(o.at - p.at))))
  }
  const whole = (s: Solved) => s.pins.some(p => p.surveyed) && pinnedSamples(s).every(Boolean)
  // Two surveyed ends and nothing between: straight, whatever it was bent to under them.
  for (const s of solved) if (whole(s) && s.pins.length === 2) s.z = s.d.map(d => heightAt(s.pins.map(p => p.at), s.pins.map(p => p.height), d))
  const same = (s: Solved) => `${s.chain.kind}/${s.chain.ways}/${s.z.length}`
  const bare = input.ways.map(w => (w.pins?.some(p => p.surveyed) ? { ...w, pins: w.pins.filter(p => !p.surveyed) } : w))
  const without = new Map((await settled({ ...input, ways: bare }, ground, input.ways)).map(s => [same(s), s.z]))
  // The road, the terrain or the deck without the survey at an end, the highest of them.
  const foot = (s: Solved, end: number) => {
    const k = end ? s.z.length - 1 : 0
    return Math.max(s.g[k], s.lands[end]?.height ?? -Infinity, without.get(same(s))?.[k] ?? -Infinity)
  }
  // Nothing is surveyed right at an end on the ground, which is to meet the terrain. Where the terrain has lost the
  // bank there, the survey carried on past the end still comes down to it a little farther on: it holds at the end too.
  const roads = input.crossed.filter(c => c.kind === 'road')
  const banks = solved.flatMap(s => ([0, 1] as const).flatMap(end => {
    const top = s.grounded[end] || input.onGround.has(key(s.ends[end])) ? surveyedEnd(s, end) : null
    if (!top || top.height - foot(s, end) <= AIR) return []
    const road = followed(s.chain.points, end, roads, BEYOND)?.points
    return [{ s, end, top, on: road && road.length > 1 ? road : goingOn(s, end) }]
  }))
  await ground.load(banks.flatMap(b => b.on))
  for (const { s, end, top, on } of banks) {
    const p = s.ends[end]
    const run = along([p, ...on]).slice(1)
    if (!on.some((q, i) => run[i] <= BEYOND && ground.at(q) >= top.height - top.falls * run[i] - DOWN_TO)) continue
    const total = s.d[s.d.length - 1]
    s.pins = [...s.pins, { at: end ? total : 0, height: top.height, surveyed: true }].sort((a, b) => a.at - b.at)
    // The deck climbed here from the terrain, between the places surveyed too: it runs straight from one to the next.
    const own = s.pins.filter(q => q.surveyed)
    s.z = s.z.map((v, i) => ((end ? total - s.d[i] : s.d[i]) <= top.over ? heightAt(own.map(q => q.at), own.map(q => q.height), s.d[i]) : v))
  }
  // Where a survey ends high over a road mapped on the ground, a bridge is missing from the map or a bank from the
  // terrain. The deck comes down to that road by itself, or the road would hang there with nothing under it. Not so a
  // track, which climbs far too little for that: its bridge would leave its model all along.
  const high = solved.filter(s => s.chain.kind !== 'rail').flatMap(s => [0, 1].flatMap(end => {
    const own = s.pins.filter(p => p.surveyed)
    const pin = end ? own[own.length - 1] : own[0]
    const at = key(s.ends[end])
    if (!pin || !(s.grounded[end] || input.onGround.has(at))) return []
    const total = s.d[s.d.length - 1]
    // The bank the terrain has lost carries this one.
    if (banks.some(b => b.s === s && b.end === end) && (end ? total - pin.at : pin.at) <= END_PIN) return []
    const off = (p: Pin) => (end ? total - p.at : p.at) * climbs(s)
    const most = foot(s, end) + (input.raised?.has(at) ? BANK : AIR)
    // Up to the steepest it may fall: a survey that itself comes down to the road stays whole.
    return pin.height > most + RUN_OUT * off(pin) ? [{ s, end, off, most, on: goingOn(s, end) }] : []
  }))
  await ground.load(high.flatMap(h => h.on))
  for (const { s, end, off, most, on } of high) {
    // On a hillside the road is soon at the deck's height, whatever the terrain has right at the end.
    const least = Math.max(most, ...on.map(p => ground.at(p)).filter(z => !Number.isNaN(z)))
    const under = (falls: (metres: number) => number) => s.pins.filter(p => !p.surveyed || p.height <= least + falls(off(p)))
    // One too short to bend down keeps what a straight fall leaves of its survey.
    const gentle = under(runsOut)
    const kept = gentle.some(p => p.surveyed) ? gentle : under(metres => RUN_OUT * metres)
    if (kept.length === s.pins.length) continue
    s.pins = kept
    if (least === most) s.grounded[end] = true
  }
  runOut(solved, s => without.get(same(s)) ?? null, s => floors(s), s => {
    if (s.chain.kind === 'path') return []
    const before = without.get(same(s))
    return solved.filter(o => o.chain.layer < s.chain.layer && meet(box(s.chain.points), box(o.chain.points))).flatMap(o => {
      const under = without.get(same(o))
      return over(s, o).flatMap(({ at, segment, t, clear }) => {
        const there = o.d[segment - 1] + (o.d[segment] - o.d[segment - 1]) * t
        const room = (z: number[], low: number[]) => heightAt(s.d, z, at) - heightAt(o.d, low, there)
        // Only what the survey took: decks that stood closer before are left so.
        const least = before && under ? Math.min(clear, room(before, under)) : clear
        return room(s.z, o.z) < least - 0.5 ? [{ at, height: heightAt(o.d, o.z, there) + least }] : []
      })
    })
  })
  // An end the survey leaves above the ground no longer lands on it.
  for (const s of solved)
    s.grounded = s.grounded.map((g, i) => {
      const k = i ? s.z.length - 1 : 0
      return g && s.z[k] - foot(s, i) <= LANDED
    }) as [boolean, boolean]
  // A deck surveyed from end to end meets its neighbours where the survey has it.
  for (let pass = 0; pass < SETTLE; pass++) for (const s of solved) if (!whole(s)) meetRests(s, true)
  for (const s of solved) repinned(s)
  // A survey has places its own points disagree at, and a deck may turn sharply off it: no road does.
  for (let pass = 0; pass < SETTLE; pass++)
    for (const s of solved) {
      if (!whole(s)) meetRests(s, true)
      s.z = unbent(s.z, s.d, without.get(same(s)) ?? null)
    }
  return new Map(solved.map(s => [s, without.get(same(s)) ?? null] as const).filter(([s, before]) => !before || s.z.some((v, i) => Math.abs(v - before[i]) > 0.05)))
}

/** Metres past APPROACH_REACH within which a road is still seen to end at another deck. */
const MEETS_ON = 30

/** The road on from each deck's ends that stand over the terrain; a road between two decks once, with the first. */
async function approachesOf(solved: Solved[], input: DeckInput, ground: Ground): Promise<Approach[][]> {
  const roads = input.crossed.filter(c => c.kind === 'road')
  const lines = roads.map(r => r.points)
  const tops = new Map<string, number>()
  const landing = new Map<string, { s: Solved; end: 0 | 1 }>()
  for (const s of solved) if (s.chain.kind === 'road') for (const end of [0, 1] as const) {
    tops.set(key(s.ends[end]), s.z[end ? s.z.length - 1 : 0])
    landing.set(key(s.ends[end]), { s, end })
  }
  const found = solved.flatMap((s, k) => (s.chain.kind !== 'road' ? [] : ([0, 1] as const).flatMap(end => {
    if (!input.onGround.has(key(s.ends[end]))) return []
    // A little past where a road's heights end, it may still end at a deck.
    const far = followed(s.chain.points, end, roads, APPROACH_REACH + MEETS_ON)
    const road = far?.whole && tops.has(key(far.points[far.points.length - 1])) ? far : followed(s.chain.points, end, roads)
    return road ? [{ s, k, end, road }] : []
  })))
  const out: Approach[][] = solved.map(() => [])
  const between = new Set<string>()
  for (let i = 0; i < found.length; i += GROUND_BATCH) {
    const batch = found.slice(i, i + GROUND_BATCH)
    await ground.load(batch.flatMap(f => f.road.points))
    for (const { s, k, end, road } of batch) {
      const under = filled(road.points.map(p => ground.at(p)))
      if (!under) continue
      const meets = road.whole ? tops.get(key(road.points[road.points.length - 1])) ?? null : null
      const known = (o: Solved, e: 0 | 1) => ({ land: o.lands[e], room: Math.max(0, junctionAhead(o.chain.points, e, lines) - JUNCTION_ROOM) || Infinity })
      const next = meets === null ? undefined : landing.get(key(road.points[road.points.length - 1]))
      const top = s.z[end ? s.z.length - 1 : 0]
      const heights = next ? betweenDecks(top, meets!, under, along(road.points), known(s, end), known(next.s, next.end)) : approachHeights(top, under, along(road.points), known(s, end))
      if (!heights) continue
      const ways = road.ways.flatMap(w => (w.id === undefined ? [] : [w.id]))
      const same = [...ways].sort((a, b) => a - b).join()
      if (meets !== null && heights.length === road.points.length) {
        if (ways.length && between.has(same)) continue
        between.add(same)
      }
      out[k].push({ ways, points: road.points.slice(0, heights.length), heights, half: road.ways[0].half ?? 0 })
    }
  }
  return out
}

export async function buildDecks(asked: DeckInput, ground: Ground): Promise<Deck[]> {
  const input = await settlePiers(asked, ground)
  const solved = await settled(input, ground)
  const moved = solved.some(s => s.pins.some(p => p.surveyed)) ? await ranOut(input, solved, ground) : null
  // A scrap of footbridge meeting nothing at either end would stand alone in mid air.
  const scraps = solved.filter(s => scrap(s, solved))
  for (const s of scraps.filter(s => !solved.some(o => !scraps.includes(o) && o.on.some(r => r.deck === s)))) solved.splice(solved.indexOf(s), 1)
  holdGores(solved)
  // Held beside the road it leaves, a ramp may bend sharply again to where a survey has it.
  for (const [s, before] of moved ?? []) s.z = unbent(s.z, s.d, before)
  const rows = piers(solved, input)
  // After the piers, which keep off what lies under a deck's carriageway, not under its gore.
  paveGores(solved)
  closeVerges(solved, (path, road) => {
    const outline = outlineNamed(road.outline, input.outlines)
    return !!outline && inOutline(path.points, outline.rings)
  })

  const approaches = await approachesOf(solved, input, ground)
  const wiki = (s: Solved) => s.chain.ways.map(w => input.wikidata.get(w)).find(Boolean)
  const placed = solved.map(s => {
    const midpoint = s.chain.points[Math.floor(s.chain.points.length / 2)]
    const heading = bearing(s.chain.points)
    return { midpoint, heading, place: `${placeKey(midpoint, heading, 4)}/${s.chain.layer}` }
  })
  const ids = numbered(placed.map(p => p.place), placed.map(p => p.midpoint), solved.map(s => s.chain.ways))
  return solved.map((s, k) => {
    const { midpoint, heading } = placed[k]
    const outline = outlineNamed(s.chain.outline, input.outlines)
    const whole = s.chain.whole ? outline?.rings : undefined
    const round = (v: number) => Math.round(v * 100) / 100
    return {
      id: ids[k],
      bridge: outline?.id ?? (wiki(s) ? `wikidata/${wiki(s)}` : `at/${placeKey(midpoint, heading, 3)}`),
      ways: s.chain.ways,
      kind: s.chain.kind,
      layer: s.chain.layer,
      edges: s.chain.edges.map(round) as [number, number],
      ...endsOf(s, round),
      grounded: s.grounded,
      length: round(s.d[s.d.length - 1]),
      points: s.chain.points,
      heights: s.z.map(round),
      ground: s.g.map(round),
      piers: rows[k],
      midpoint,
      ...(approaches[k].length ? { approaches: approaches[k].map(a => ({ ...a, heights: a.heights.map(round) })) } : {}),
      ...(whole ? { whole } : {}),
    }
  })
}
