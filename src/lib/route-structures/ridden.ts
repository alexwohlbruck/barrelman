/** The structures under a path that names no OSM ways, as a transit vehicle's: found by where the line runs. */
import { sampleLine, SourceIndex } from '../line-elevation/match'
import type { HeightSource, SourceKind } from '../line-elevation/sources'
import { finished, STEP, type PathLine, type PathStructure } from './profile'

/** Metres past the edge of its deck or tunnel a timetable's line may lie: feeds draw them less exactly than OSM. */
export const FEED_SLACK = 12
/** Metres of one ride that are too short to be more than a crossing of lines. */
const SHORTEST = 12

/**
 * What a line rides, of the kinds its vehicle can. The path's `distances` give
 * the metres of the answer.
 */
export function riddenStructures(path: PathLine, sources: HeightSource[], kinds: SourceKind[]): PathStructure[] {
  const length = path.distances[path.distances.length - 1]
  const samples = sampleLine(path.points, new SourceIndex(sources, FEED_SLACK, path.points), { kinds, slack: FEED_SLACK })
  const scale = length / (samples[samples.length - 1]?.d || 1)
  const found: PathStructure[] = []
  for (let from = 0; from < samples.length; ) {
    const { source } = samples[from]
    let to = from + 1
    while (to < samples.length && samples[to].source === source) to++
    const run = samples.slice(from, to)
    from = to
    if (!source || run[run.length - 1].d - run[0].d < SHORTEST) continue
    const profile = run.map(s => [s.d * scale, s.relative ? null : s.height, s.lift ?? null] as [number, number | null, number | null])
    const before = found[found.length - 1]
    // The next ride starts where the last one ended, not a sample later.
    if (before && profile[0][0] - before.endDistance <= STEP * 1.5) profile.unshift([before.endDistance, profile[0][1], profile[0][2]])
    found.push({
      startDistance: profile[0][0], endDistance: profile[profile.length - 1][0], kind: source.deck ? 'bridge' : 'tunnel',
      ways: source.ways, ...(source.deck ? { layer: source.deck.layer, deck: source.deck.id } : { source: 'estimated' as const }), profile,
    })
  }
  return finished(found, length, true)
}
