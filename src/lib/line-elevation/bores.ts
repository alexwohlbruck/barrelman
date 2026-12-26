/**
 * Tunnels as the map draws them: from where the road leaves the ground, down
 * its cut, through the bore of tunnel_bores and up the cut at the other end,
 * as one line with the heights of both, so nothing on it steps at a portal.
 */
import { along, densify, metresPerUnit, type Point } from '../bridge-mesh/decks'
import type { HeightSource, SourceKind } from './sources'

/** A piece of a bore, as stored. */
export type BorePiece = { way: number; piece: number; kind: SourceKind; half: number; floor: number[]; starts: boolean; ends: boolean; points: Point[] }
/** A tunnel cut's line, running in: open at vertex `open`, its portal vertex `at`. */
export type CutLine = { kind: SourceKind; at: number; open: number; floor: number[]; points: Point[] }

/** Metres between the places the ground over a bore is read at. */
const GROUND_STEP = 25
/** Metres apart, along the ground and in height, within which a bore starts at a cut's portal. */
const SAME_PLACE = 0.5
const SAME_HEIGHT = 0.1
/** Metres a bore is taken to go down per metre from where the ground is known, until it is at its usual depth. */
const ASSUMED_GRADE = 0.06

type Line = { points: Point[]; heights: number[] }

/** The way down the cut whose portal a bore's line starts at, portal left out; empty where it has none. */
function wayDown(line: Line, kind: SourceKind, cuts: CutLine[]): Line {
  const [p] = line.points
  const metres = metresPerUnit(p[1])
  const cut = cuts.find(c => c.kind === kind && Math.hypot(c.points[c.at][0] - p[0], c.points[c.at][1] - p[1]) * metres < SAME_PLACE && Math.abs(c.floor[c.at] - line.heights[0]) < SAME_HEIGHT)
  return cut ? { points: cut.points.slice(cut.open, cut.at), heights: cut.floor.slice(cut.open, cut.at) } : { points: [], heights: [] }
}

const reversed = ({ points, heights }: Line): Line => ({ points: [...points].reverse(), heights: [...heights].reverse() })
const joined = (a: Line, b: Line): Line => ({ points: [...a.points, ...b.points], heights: [...a.heights, ...b.heights] })

/** The bores in some pieces, one to a way, each led out to the open ground through its cuts; `open` tells which ends are. */
export function boreLines(pieces: BorePiece[], cuts: CutLine[]): Array<Line & { way: number; kind: SourceKind; half: number; open: [boolean, boolean] }> {
  const byWay = new Map<number, BorePiece[]>()
  for (const p of pieces) byWay.set(p.way, [...(byWay.get(p.way) ?? []), p])
  return [...byWay].map(([way, list]) => {
    list.sort((a, b) => a.piece - b.piece)
    let line: Line = { points: [], heights: [] }
    // Each piece starts at the point the one before ended.
    for (const [i, p] of list.entries()) line = joined(line, { points: p.points.slice(i ? 1 : 0), heights: p.floor.slice(i ? 1 : 0) })
    const { kind, half } = list[0]
    const [down, up] = [list[0].starts ? wayDown(line, kind, cuts) : null, list.at(-1)!.ends ? wayDown(reversed(line), kind, cuts) : null]
    if (down) line = joined(down, line)
    if (up) line = joined(line, reversed(up))
    return { way, kind, half, open: [!!down?.points.length, !!up?.points.length], ...line }
  })
}

/** The points of a line and more between them, so the ground over it is known along a straight run too. */
export function withGroundPoints({ points, heights }: Line): Line {
  const dense = densify(points, GROUND_STEP)
  const [d, own] = [along(dense), along(points)]
  let i = 1
  return {
    points: dense,
    heights: d.map(at => {
      while (i < own.length - 1 && own[i] < at) i++
      const t = Math.min(1, Math.max(0, (at - own[i - 1]) / (own[i] - own[i - 1] || 1)))
      return heights[i - 1] + (heights[i] - heights[i - 1]) * t
    }),
  }
}

/**
 * A bore as a source; `lift` is how far under the ground it usually lies.
 * Where the terrain is not known the ground is taken to run straight between
 * the places it is, a cut's open end among them, and the bore to go down to
 * `lift` from there. So a line never leaves a cut below the ground.
 */
export function boreSource({ way, kind, half, points, heights, open }: ReturnType<typeof boreLines>[number], groundAt: (p: Point) => number, lift: number): HeightSource {
  const last = points.length - 1
  const ground = points.map((p, i) => {
    const read = groundAt(p)
    return !Number.isFinite(read) && ((i === 0 && open[0]) || (i === last && open[1])) ? heights[i] : read
  })
  const known = ground.flatMap((g, i) => (Number.isFinite(g) ? [i] : []))
  const d = along(points)
  let next = 0
  // A mouth on a slope can stand a little over the terrain, but nothing in a tunnel is above the ground.
  const lifts = points.map((_, i) => {
    if (Number.isFinite(ground[i])) return Math.min(0, heights[i] - ground[i])
    if (!known.length) return lift
    while (next < known.length && known[next] < i) next++
    const [a, b] = [known[next - 1] ?? known[next], known[next] ?? known[next - 1]]
    const t = d[b] > d[a] ? (d[i] - d[a]) / (d[b] - d[a]) : 0
    const away = Math.min(Math.abs(d[i] - d[a]), Math.abs(d[b] - d[i]))
    return Math.min(heights[i] - (ground[a] + (ground[b] - ground[a]) * t), Math.max(lift, -ASSUMED_GRADE * away))
  })
  return { points, heights, relative: false, lifts, half, kind, ways: [way] }
}
