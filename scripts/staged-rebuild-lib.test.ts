import { describe, expect, it } from 'bun:test'
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/**
 * The decisions rebuild-graphhopper.sh and rebuild-motis.sh make before they
 * touch a live dataset: whether there is room for a second copy, whether the
 * old rollback copy may be given up, whether the box can afford a trial
 * server, and whether a new dataset looks complete. Each is a bash function in
 * staged-rebuild-lib.sh, called here the way the scripts call it.
 */
const LIB = join(import.meta.dir, 'staged-rebuild-lib.sh')

function call(fn: string, ...args: (string | number)[]): string {
  const quoted = args.map((a) => `'${String(a).replace(/'/g, `'\\''`)}'`).join(' ')
  const proc = Bun.spawnSync(['bash', '-c', `set -euo pipefail; . '${LIB}'; ${fn} ${quoted}`])
  if (proc.exitCode !== 0) throw new Error(`${fn} exited ${proc.exitCode}: ${proc.stderr.toString()}`)
  return proc.stdout.toString().trim()
}

const GB = 1024 * 1024 // KiB

describe('staged_need_kb', () => {
  it('asks for 1.2x the current dataset', () => {
    expect(Number(call('staged_need_kb', 28 * GB, 0))).toBe(Math.ceil(28 * GB * 1.2))
  })

  it('falls back to the estimate on a first build', () => {
    expect(call('staged_need_kb', 0, 5 * GB)).toBe(String(5 * GB))
  })
})

describe('staged_disk_decision', () => {
  const need = Math.ceil(28 * GB * 1.2) // the 28 GB US graph

  it('builds when there is room, keeping the rollback copy', () => {
    expect(call('staged_disk_decision', 40 * GB, need, 28 * GB, 1)).toBe('ok')
  })

  it('gives up the rollback copy only when that makes enough room and the live dataset serves', () => {
    expect(call('staged_disk_decision', 10 * GB, need, 28 * GB, 1)).toBe('drop-prev')
  })

  it('keeps the rollback copy when the live dataset is not serving, since it may be the only good one', () => {
    expect(call('staged_disk_decision', 10 * GB, need, 28 * GB, 0)).toBe('refuse')
  })

  it('refuses when even deleting the rollback copy is not enough', () => {
    expect(call('staged_disk_decision', 2 * GB, need, 10 * GB, 1)).toBe('refuse')
    expect(call('staged_disk_decision', 2 * GB, need, 0, 1)).toBe('refuse')
  })

  it('treats exactly enough as enough', () => {
    expect(call('staged_disk_decision', need, need, 0, 0)).toBe('ok')
  })
})

describe('java_xmx_kb', () => {
  it('reads the heap from JAVA_OPTS in each unit', () => {
    expect(call('java_xmx_kb', '-Xmx6g -Xms1g')).toBe(String(6 * GB))
    expect(call('java_xmx_kb', '-Xms512m -Xmx1536m')).toBe(String(1536 * 1024))
    expect(call('java_xmx_kb', '-Xmx2097152k')).toBe(String(2 * GB))
  })

  it('takes the last -Xmx, as the JVM does', () => {
    expect(call('java_xmx_kb', '-Xmx2g -Xmx8g')).toBe(String(8 * GB))
  })

  it('is 0 without one', () => {
    expect(call('java_xmx_kb', '-Xms1g')).toBe('0')
    expect(call('java_xmx_kb', '')).toBe('0')
  })
})

describe('staged_trial_decision', () => {
  it('runs on a big box with room to spare', () => {
    expect(call('staged_trial_decision', 'auto', 64 * GB, 48, 30 * GB, 9 * GB)).toBe('run')
  })

  it('skips on a box under the RAM threshold, however much is free right now', () => {
    expect(call('staged_trial_decision', 'auto', 32 * GB, 48, 20 * GB, 9 * GB)).toMatch(/^skip: host has 32\.0 GB/)
  })

  it('skips when the trial would not fit in available memory', () => {
    expect(call('staged_trial_decision', 'auto', 64 * GB, 48, 4 * GB, 9 * GB)).toMatch(/^skip: 4\.0 GB available/)
  })

  it('obeys an explicit setting over the measurements', () => {
    expect(call('staged_trial_decision', '1', 8 * GB, 48, 1 * GB, 9 * GB)).toBe('run')
    expect(call('staged_trial_decision', '0', 64 * GB, 48, 60 * GB, 1 * GB)).toBe('skip: turned off')
  })
})

describe('staged_alongside_decision', () => {
  // Hetzner on 2026-11-04: 30 GB box, ~2 GB available, live MOTIS at ~4.9 GB.
  const hetznerAvail = 2 * GB

  it('stops the server by default, however much memory is free', () => {
    expect(call('staged_alongside_decision', '', 60 * GB, 8 * GB)).toBe('stop: building alongside is off by default')
    expect(call('staged_alongside_decision', 'false', 60 * GB, 8 * GB)).toMatch(/^stop:/)
  })

  it('builds alongside when asked to outright', () => {
    expect(call('staged_alongside_decision', 'true', hetznerAvail, 8 * GB)).toBe('alongside')
  })

  it('auto builds alongside only with the build plus a 4 GB margin available', () => {
    expect(call('staged_alongside_decision', 'auto', 12 * GB, 8 * GB)).toBe('alongside')
    expect(call('staged_alongside_decision', 'auto', 12 * GB - 1, 8 * GB)).toMatch(/^stop: /)
  })

  it('auto stops the server on the box that OOM-killed MOTIS, and says why', () => {
    expect(call('staged_alongside_decision', 'auto', hetznerAvail, 8 * GB)).toBe(
      'stop: 2.0 GB available, building alongside needs 8.0 GB plus a 4.0 GB margin',
    )
  })
})

describe('the rebuild scripts', () => {
  // Nightly schedules run both scripts with no flags, so their defaults are
  // what production gets. Two engines in memory at once must be opted into.
  for (const [script, env] of [
    ['rebuild-graphhopper.sh', 'GRAPHHOPPER_BUILD_ALONGSIDE'],
    ['rebuild-motis.sh', 'MOTIS_BUILD_ALONGSIDE'],
  ]) {
    it(`${script} stops the server for the build unless ${env} says otherwise`, () => {
      const text = readFileSync(join(import.meta.dir, script), 'utf8')
      expect(text).toContain(`ALONGSIDE="\${${env}:-false}"`)
      expect(text).toContain('staged_alongside_decision "$ALONGSIDE"')
    })
  }
})

describe('staged_build_heap_kb', () => {
  it('uses the serving heap when it fits', () => {
    expect(call('staged_build_heap_kb', 6 * GB, 20 * GB)).toBe(String(6 * GB))
  })

  it('cuts the heap to what is available less 1 GB, never above it', () => {
    // vega2: 15 GB box, serving heap 6g, ~5 GB available once the server stops
    expect(call('staged_build_heap_kb', 6 * GB, 5 * GB)).toBe(String(4 * GB))
  })

  it('is 0 when under 1 GB would be left, so the script refuses', () => {
    expect(call('staged_build_heap_kb', 6 * GB, 1.5 * GB)).toBe('0')
  })
})

describe('staged_with_xmx', () => {
  it('replaces the heap and keeps the other options', () => {
    expect(call('staged_with_xmx', '-Xmx6g -Xms1g -XX:+UseParallelGC', 4096)).toBe('-Xmx4096m -Xms1g -XX:+UseParallelGC')
  })

  it('drops an -Xms above the new heap, which the JVM would refuse', () => {
    expect(call('staged_with_xmx', '-Xmx10g -Xms8g', 4096)).toBe('-Xmx4096m')
  })
})

describe('staged_size_check', () => {
  it('flags a graph under half the size of the one it replaces', () => {
    expect(call('staged_size_check', 10 * GB, 28 * GB, 50)).toBe('small')
  })

  it('accepts normal drift and first builds', () => {
    expect(call('staged_size_check', 27 * GB, 28 * GB, 50)).toBe('ok')
    expect(call('staged_size_check', 1 * GB, 0, 50)).toBe('ok')
  })
})

describe('motis_metrics_trips', () => {
  const dir = mkdtempSync(join(tmpdir(), 'motis-metrics-'))

  it('sums noTrips over every dataset in the import report', () => {
    // The shape `motis import` writes to data/timetable_metrics.json (2.11.4).
    const f = join(dir, 'ok.json')
    writeFileSync(
      f,
      '[{"idx":0,"firstDay":"2026-08-18","lastDay":"2026-09-06","noLocations":1884,"noTrips":33107,"transportsXDays":170661},' +
        '{"idx":1,"firstDay":"2026-08-17","lastDay":"2027-08-19","noLocations":3919,"noTrips":3673,"transportsXDays":301801}]',
    )
    expect(call('motis_metrics_trips', f)).toBe(String(33107 + 3673))
  })

  it('is 0 for an empty or missing report, which the rebuild refuses to swap in', () => {
    const empty = join(dir, 'empty.json')
    writeFileSync(empty, '')
    expect(call('motis_metrics_trips', empty)).toBe('0')
    expect(call('motis_metrics_trips', join(dir, 'missing.json'))).toBe('0')
    const zero = join(dir, 'zero.json')
    writeFileSync(zero, '[{"idx":0,"noLocations":0,"noTrips":0}]')
    expect(call('motis_metrics_trips', zero)).toBe('0')
    const other = join(dir, 'other.json')
    writeFileSync(other, '[]')
    expect(call('motis_metrics_trips', other)).toBe('0')
  })
})

describe('gh_route_candidates', () => {
  it('spreads test points inside the bounding box GraphHopper reports', () => {
    // /info's bbox for a Monaco build: minLon, minLat, maxLon, maxLat
    const lines = call('gh_route_candidates', 7.406437, 43.723224, 7.444726, 43.754369).split('\n')
    expect(lines.length).toBe(9)
    expect(lines[0]).toBe('43.73880,7.42558 43.74880,7.43558') // the centre first
    for (const line of lines) {
      const [lat, lon] = line.split(' ')[0].split(',').map(Number)
      expect(lat).toBeGreaterThan(43.723224)
      expect(lat).toBeLessThan(43.754369)
      expect(lon).toBeGreaterThan(7.406437)
      expect(lon).toBeLessThan(7.444726)
    }
  })
})

describe('staged_prev_expiry', () => {
  const DAY = 86400
  const now = 1_800_000_000

  it('expires a rollback copy past its keep period while the live dataset is healthy', () => {
    expect(call('staged_prev_expiry', 2, now - 2 * DAY, now, 1)).toBe('expire')
    expect(call('staged_prev_expiry', 7, now - 30 * DAY, now, 1)).toBe('expire')
  })

  it('keeps one still inside the period, including the one a run has just set aside', () => {
    expect(call('staged_prev_expiry', 2, now - 2 * DAY + 1, now, 1)).toBe('keep')
    expect(call('staged_prev_expiry', 2, now, now, 1)).toBe('keep')
  })

  it('keeps an old one when the live dataset is not healthy, since it may be the only good copy', () => {
    expect(call('staged_prev_expiry', 2, now - 30 * DAY, now, 0)).toBe('keep')
  })

  it('is off at 0, unset or anything that is not a number', () => {
    for (const days of [0, '', '0.0', 'never', '-1', '1.2.3']) {
      expect(call('staged_prev_expiry', days, now - 30 * DAY, now, 1)).toBe('keep')
    }
  })

  it('takes a fraction of a day', () => {
    expect(call('staged_prev_expiry', 0.5, now - 13 * 3600, now, 1)).toBe('expire')
    expect(call('staged_prev_expiry', 0.5, now - 11 * 3600, now, 1)).toBe('keep')
  })

  it('keeps when there is no rollback copy', () => {
    expect(call('staged_prev_expiry', 2, 0, now, 1)).toBe('keep')
  })
})

describe('motis_known_bad_feeds', () => {
  const dir = mkdtempSync(join(tmpdir(), 'motis-bad-feeds-'))
  const saved = join(dir, 'saved')
  const zips = join(dir, 'zips')
  writeFileSync(saved, '# image sha256:abc\nf-broken 1200 1700000000\nf-fixed 800 1700000000\nf-gone 5 1700000000\n')

  it('leaves out a feed whose zip is the one that failed, and retries one whose zip changed or is gone', () => {
    writeFileSync(zips, 'f-ok 10 1700000000\nf-broken 1200 1700000000\nf-fixed 800 1700009999\n')
    expect(call('motis_known_bad_feeds', saved, zips)).toBe('f-broken 1200 1700000000')
  })

  it('retries a feed whose zip changed size at the same mtime', () => {
    writeFileSync(zips, 'f-broken 1201 1700000000\n')
    expect(call('motis_known_bad_feeds', saved, zips)).toBe('')
  })

  it('is empty with no saved list', () => {
    const none = join(dir, 'none')
    writeFileSync(none, '')
    writeFileSync(zips, 'f-broken 1200 1700000000\n')
    expect(call('motis_known_bad_feeds', none, zips)).toBe('')
  })
})
