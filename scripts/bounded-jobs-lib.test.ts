import { describe, expect, it } from 'bun:test'
import { mkdtempSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/**
 * run_bounded as update-osm.sh uses it to refresh the map's views: a fake
 * refresh logs when it starts and ends, and fails for the views named in FAIL.
 */
const LIB = join(import.meta.dir, 'bounded-jobs-lib.sh')

function refresh(max: string, views: string[], fail: string[] = []) {
  // Logged to a file: jobs writing at once to the pipe Bun hands the script can lose a line.
  const log = join(mkdtempSync(join(tmpdir(), 'bounded-')), 'log')
  const script = `set -euo pipefail; . '${LIB}'
    refresh() { echo "start $1" >> "$LOG"; sleep 0.2; echo "end $1" >> "$LOG"; case " $FAIL " in *" $1 "*) return 1 ;; esac; }
    run_bounded '${max}' refresh ${views.join(' ')}
    echo "failed:\${BOUNDED_FAILED[*]-}" >> "$LOG"`
  const proc = Bun.spawnSync(['bash', '-c', script], { env: { ...process.env, FAIL: fail.join(' '), LOG: log } })
  if (proc.exitCode !== 0) throw new Error(`exited ${proc.exitCode}: ${proc.stderr.toString()}`)
  const lines = readFileSync(log, 'utf8').trim().split('\n')
  let running = 0
  let peak = 0
  for (const line of lines) {
    if (line.startsWith('start ')) peak = Math.max(peak, ++running)
    if (line.startsWith('end ')) running--
  }
  return {
    peak,
    ended: lines.filter((l) => l.startsWith('end ')).map((l) => l.slice(4)).sort(),
    failed: lines.at(-1)!.slice('failed:'.length).split(' ').filter(Boolean),
  }
}

const VIEWS = ['buildings_3d', 'street_furniture', 'sport_pitches', 'indoor_features', 'fixtures', 'aboriginal_lands', 'campus_labels']

describe('run_bounded', () => {
  it('runs every view, never more than the limit at once', () => {
    const r = refresh('3', VIEWS)
    expect(r.ended).toEqual([...VIEWS].sort())
    expect(r.peak).toBe(3)
    expect(r.failed).toEqual([])
  })

  it('reports each view that failed and still runs the rest', () => {
    const r = refresh('3', VIEWS, ['fixtures', 'buildings_3d'])
    expect(r.ended).toEqual([...VIEWS].sort())
    expect(r.failed).toEqual(['buildings_3d', 'fixtures'])
  })

  it('runs one at a time when the limit is 1, empty or not a number', () => {
    for (const max of ['1', '', '0', 'many']) expect(refresh(max, VIEWS.slice(0, 3)).peak).toBe(1)
  })
})
