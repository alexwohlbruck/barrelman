import { afterEach, beforeEach, describe, expect, it } from 'bun:test'
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/**
 * add-building-roofs.sh against a stand-in for `docker`: a geo_places of 100
 * pages, and a database that notes the next page with each piece it keeps, as
 * fill_buildings_3d_added does (import/stored-layers.integration.test.ts).
 */
const SCRIPT = join(import.meta.dir, 'add-building-roofs.sh')
const DOCKER = `#!/bin/bash
cd "$(dirname "$0")"
sql="\${@: -1}"
case "$*" in
  *" df "*) echo Avail; cat free 2>/dev/null || echo 500G ;;
  *"pg_relation_size('geo_places')"*) echo 100 ;;
  *"SELECT buildings_3d_added_next()"*) cat next 2>/dev/null || echo 0 ;;
  *"SELECT fill_buildings_3d_added("*)
    [[ $sql =~ added\\(([0-9]+),\\ ([0-9]+)\\) ]]; at=\${BASH_REMATCH[1]}; end=$((at + BASH_REMATCH[2]))
    if [[ $sql != *"lock_timeout = '1s'"* ]]; then exit 9; fi
    if [ "$at" = "$end" ]; then echo x >> joined; [ "$(wc -l < joined)" -gt "$(cat locked 2>/dev/null || echo 0)" ]; exit; fi
    if [ -e ms ]; then touch running; sleep 0.5; rm running; fi
    if [ "$at" = "$(cat fail 2>/dev/null)" ]; then exit 3; fi
    if [ "$at" = "$(cat hang 2>/dev/null)" ]; then touch hanging; sleep 2; exit 3; fi
    echo "$at" >> kept; echo $((end < 100 ? end : 100)) > next; echo 7 ;;
  *) echo 1 ;;
esac
`

// Answers in the time given for a piece running, or for none: `ms` holds both.
const CURL = `#!/bin/bash
cd "$(dirname "$0")"
cat > header
read -r busy idle < ms
if [ -e running ]; then echo "0.$busy"; else echo "0.$idle"; fi
`

let dir: string
const put = (file: string, text: string) => writeFileSync(join(dir, file), text)
const kept = () => (existsSync(join(dir, 'kept')) ? readFileSync(join(dir, 'kept'), 'utf8').trim().split('\n').map(Number) : [])
const env = () => ({ ...process.env, PATH: `${dir}:${process.env.PATH}`, PIECE: '30', MIN_FREE_GB: '20', UNTIL: '', LOCK_PAUSE: '0', ...extra })
let extra: Record<string, string> = {}
const run = (...args: string[]) => {
  const p = Bun.spawnSync(['bash', SCRIPT, ...args], { env: env() })
  return { code: p.exitCode, out: p.stdout.toString() }
}

describe('add-building-roofs.sh', () => {
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'roofs-'))
    put('docker', DOCKER)
    put('curl', CURL)
    for (const f of ['docker', 'curl']) chmodSync(join(dir, f), 0o755)
    extra = {}
  })
  afterEach(() => rmSync(dir, { recursive: true, force: true }))

  it('reads every page once, in pieces', () => {
    const { code, out } = run()
    expect(code).toBe(0)
    expect(kept()).toEqual([0, 30, 60, 90])
    expect(out).toContain('Done: 28 buildings')
  })

  it('goes on at the piece a failure stopped', () => {
    put('fail', '60')
    const first = run()
    expect(first.code).toBe(1)
    expect(first.out).toContain('Go on with:')
    put('fail', '')
    expect(run().code).toBe(0)
    expect(kept()).toEqual([0, 30, 60, 90])
  })

  it('goes on at the piece it was killed in', async () => {
    put('hang', '30')
    const script = Bun.spawn(['bash', SCRIPT], { env: env(), stdout: 'ignore' })
    while (!existsSync(join(dir, 'hanging'))) await Bun.sleep(20)
    script.kill('SIGKILL')
    await script.exited
    expect(kept()).toEqual([0])
    put('hang', '')
    expect(run().out).toContain('Going on at page 30 of 100')
    expect(kept()).toEqual([0, 30, 60, 90])
  })

  it('stops before a piece when the disk is short, and goes on later', () => {
    put('free', '19G')
    expect(run().code).toBe(1)
    expect(kept()).toEqual([])
    put('free', '21G')
    expect(run().code).toBe(0)
    expect(kept()).toEqual([0, 30, 60, 90])
  })

  describe('watching the API', () => {
    beforeEach(() => {
      extra = { WATCH_URL: 'http://api/search?q=a http://api/search?q=b', PAUSE: '0', WATCH_EVERY: '0.01', PIECE: '15', BARRELMAN_API_KEY: 'secret' }
    })

    it('runs through while the API is as quick as before', () => {
      put('ms', '045 040')
      const { code, out } = run()
      expect(code).toBe(0)
      expect(out).toContain('The API answers in 40 ms')
      expect(kept()).toHaveLength(7)
      expect(readFileSync(join(dir, 'header'), 'utf8')).toContain('Authorization: Bearer secret')
      expect(out).not.toContain('secret')
    }, 30_000)

    it('pauses, then stops, when it slows by more than a quarter, and can go on', () => {
      put('ms', '055 040')
      const { code, out } = run()
      expect(code).toBe(1)
      expect(out.match(/took 55 ms instead of 40/g)).toHaveLength(3)
      expect(out).toContain('stays slow, stopped')
      const before = kept().length
      expect(before).toBeLessThan(7)
      put('ms', '045 040')
      expect(run().code).toBe(0)
      expect(kept()).toEqual([0, 15, 30, 45, 60, 75, 90])
    }, 30_000)

    it('does not start against an API that does not answer', () => {
      put('curl', '#!/bin/bash\nexit 7\n')
      expect(run().code).toBe(1)
      expect(kept()).toEqual([])
    }, 30_000)
  })

  it('joins the small table before any work, and tries again while the layer is locked', () => {
    put('locked', '3')
    expect(run().code).toBe(0)
    expect(readFileSync(join(dir, 'joined'), 'utf8').trim().split('\n')).toHaveLength(4)
    expect(kept()).toEqual([0, 30, 60, 90])
  })

  it('gives up on a layer that stays locked', () => {
    put('locked', '99')
    expect(run().code).toBe(1)
    expect(kept()).toEqual([])
  })

  it('does nothing once complete, unless told where to start', () => {
    run()
    expect(run().out).toContain('All 100 pages are done')
    expect(kept()).toHaveLength(4)
    run('0')
    expect(kept()).toHaveLength(8)
  })
})
