import { afterEach, describe, expect, it } from 'bun:test'
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/**
 * rebuild-motis.sh, run for real against a stand-in `docker` whose volume is a
 * folder. Its "import" copies a made-up dataset into data.next; everything that
 * decides whether that dataset goes live is the script's own.
 */
const REPO = join(import.meta.dir, '..')
const dirs: string[] = []
afterEach(() => { for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true }) })

const day = (offset: number) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10)

/** A dataset folder of `total` feeds, the first `dead` of them without a running day. */
function dataset(dir: string, mark: string, total: number, dead: number) {
  mkdirSync(dir, { recursive: true })
  const ids = Array.from({ length: total }, (_, i) => String(100 + i))
  writeFileSync(join(dir, 'tt.bin'), mark)
  writeFileSync(join(dir, 'config.yml'), `timetable:\n  datasets:\n${ids.map((id) => `    ${id}:\n      path: gtfs/${id}.zip\n`).join('')}street_routing: false\n`)
  writeFileSync(join(dir, 'timetable_metrics.json'), JSON.stringify(ids.map((_, idx) => idx < dead
    ? { idx, firstDay: '2206-05-25', lastDay: day(-14), noTrips: 4, transportsXDays: 0 }
    : { idx, firstDay: day(-1), lastDay: day(60), noTrips: 4, transportsXDays: 240 })))
}

function sandbox(deadInNew: number) {
  const root = mkdtempSync(join(tmpdir(), 'rebuild-motis-'))
  dirs.push(root)
  const vol = join(root, 'vol')
  const bin = join(root, 'bin')
  mkdirSync(join(vol, 'gtfs'), { recursive: true })
  mkdirSync(bin)
  writeFileSync(join(vol, 'gtfs/100.zip'), 'zip')
  dataset(join(vol, 'data'), 'live', 40, 0)
  dataset(join(root, 'new'), 'new', 40, deadInNew)
  writeFileSync(join(bin, 'docker'), `#!/bin/bash
last="\${@: -1}"
here="\${last//\\/gtfs-data/${vol}}"
case "$1 $*" in
  "ps "*) echo barrelman-motis ;;
  "inspect "*State.Running*) [ "$last" = barrelman-motis ] && echo true ;;
  "inspect "*Image*) echo sha256:made-up ;;
  "inspect "*) ;;
  "run "*"/motis import"*) cp -r '${root}/new' '${vol}/data.next' ;;
  "run "*" alpine sh -c "*) cd '${vol}' && sh -c "\${last//\\/data\\//${vol}/}" ;;
  "exec "*psql*) echo 1 ;;
  "exec "*check-motis-build*) cd '${REPO}' && env -u DATABASE_URL sh -c "\${here#cd /app && } --status ${vol}/check.json" ;;
  "exec "*wget*) echo '  HTTP/1.1 404 Not Found' >&2; exit 1 ;;
  "exec "*) ;;
  *) ;;
esac
`)
  chmodSync(join(bin, 'docker'), 0o755)
  return {
    vol,
    run: (...args: string[]) => {
      const proc = Bun.spawnSync(['bash', join(REPO, 'scripts/rebuild-motis.sh'), ...args], {
        env: { PATH: `${bin}:${process.env.PATH}`, MOTIS_STREET_ROUTING: '0', MOTIS_VERIFY_SERVER: '0', HOME: root },
      })
      return { exitCode: proc.exitCode, output: proc.stdout.toString() + proc.stderr.toString() }
    },
    live: () => readFileSync(join(vol, 'data/tt.bin'), 'utf8'),
    verdict: () => JSON.parse(readFileSync(join(vol, 'check.json'), 'utf8')),
  }
}

// The script works in /gtfs-data itself where that exists, which is a real one.
describe.skipIf(existsSync('/gtfs-data'))('rebuild-motis.sh', () => {
  it('swaps in a dataset that keeps the service there is', () => {
    const s = sandbox(1)
    const { exitCode, output } = s.run()
    expect(output).toContain('Rebuild complete')
    expect(exitCode).toBe(0)
    expect(s.live()).toBe('new')
    expect(existsSync(join(s.vol, 'data.prev/tt.bin'))).toBe(true)
    expect(s.verdict()).toMatchObject({ result: 'accepted', lost: [{ feedId: '100' }] })
  })

  it('keeps the live dataset when many feeds have no service left, and says which', () => {
    const s = sandbox(25)
    const { exitCode, output } = s.run()
    expect(exitCode).toBe(1)
    expect(output).toContain('REFUSED: 25 of 40 feeds')
    expect(output).toContain('124, served until')
    expect(s.live()).toBe('live')
    expect(existsSync(join(s.vol, 'data.next'))).toBe(false)
    expect(existsSync(join(s.vol, 'data.prev'))).toBe(false)
    expect(s.verdict()).toMatchObject({ result: 'refused' })
  })

  it('takes it all the same with --accept-loss', () => {
    const s = sandbox(25)
    expect(s.run('--accept-loss').exitCode).toBe(0)
    expect(s.live()).toBe('new')
    expect(s.verdict()).toMatchObject({ result: 'accepted' })
  })

  it('keeps the live dataset when the two cannot be compared', () => {
    const s = sandbox(0)
    writeFileSync(join(s.vol, '../new/timetable_metrics.json'), '[{"idx":0,"noTrips":4}]')
    expect(s.run().exitCode).toBe(1)
    expect(s.live()).toBe('live')
  })
})
