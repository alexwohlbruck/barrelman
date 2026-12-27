/**
 * The few metres of road OSM leaves untagged between two pieces of one bridge.
 *
 * A bridge that opens is often mapped as its spans, the road over the piers
 * between them left without a `bridge`. Taken for ground, each span comes down
 * to it there: in the terrain, which has lost the pier with the bridge, that is
 * the river. But as many such pieces are ground, the bank or island between
 * two bridges. The terrain tells them apart: ground stands over what the
 * bridges beside it cross, by the room they leave; a lost pier does not.
 */
import type { Crossed, DeckInput, Ground } from './build'
import { metresPerUnit, resample, type Point, type Way } from './profile'
import { wayHalf } from './supports'

/** How far under either bridge the lowest ground is looked for, the least that ground stands over it, and the shortest bridge that has piers between its pieces, in metres. */
const PIER = { reach: 60, bank: 2.8, span: 40 }
const STEP = 6

const key = ([x, y]: Point) => `${x},${y}`
const length = (points: Point[]) => points.reduce((sum, p, i) => (i ? sum + Math.hypot(p[0] - points[i - 1][0], p[1] - points[i - 1][1]) * metresPerUnit(p[1]) : 0), 0)

/** The bridge going on from a piece's end, along its ways as far as asked. */
function bridgeOn(piece: Way, end: Point, ways: Way[]): Point[] {
  const out: Point[] = [end]
  const taken = new Set([piece.id])
  while (length(out) < PIER.reach) {
    const at = key(out[out.length - 1])
    const next = ways.filter(w => !w.pier && w.kind === piece.kind && !taken.has(w.id) && [w.points[0], w.points[w.points.length - 1]].some(p => key(p) === at))
      .sort((a, b) => Number(b.road === piece.road) - Number(a.road === piece.road))[0]
    if (!next) break
    taken.add(next.id)
    out.push(...(key(next.points[0]) === at ? next.points : [...next.points].reverse()).slice(1))
  }
  return out
}

/** The input with the pieces the terrain has a bank for put back on the ground, and the rest left to their bridges. */
export async function settlePiers(input: DeckInput, ground: Ground): Promise<DeckInput> {
  const pieces = input.ways.filter(w => w.pier)
  if (!pieces.length) return input
  const read = pieces.map(piece => {
    const sides = [piece.points[0], piece.points[piece.points.length - 1]].map(end => bridgeOn(piece, end, input.ways))
    return { piece, sides: sides.map(points => ({ long: length(points), samples: points.length > 1 ? resample(points, STEP).slice(0, PIER.reach / STEP + 1) : points })) }
  })
  await ground.load(read.flatMap(r => r.sides.flatMap(s => s.samples)))
  const landed = read.filter(({ sides }) => !sides.every(({ long, samples }) => {
    const z = samples.map(p => ground.at(p)).filter(v => !Number.isNaN(v))
    return long >= PIER.span && z.length > 0 && z[0] - Math.min(...z) < PIER.bank
  })).map(r => r.piece)
  if (!landed.length) return input
  const off = new Set(landed)
  const crossed: Crossed[] = landed.map(w => ({ id: w.id, kind: w.kind, points: w.points, half: wayHalf(w.kind, w.width) }))
  return {
    ...input,
    ways: input.ways.filter(w => !off.has(w)),
    onGround: new Set([...input.onGround, ...landed.flatMap(w => [key(w.points[0]), key(w.points[w.points.length - 1])])]),
    crossed: [...input.crossed, ...crossed],
  }
}
