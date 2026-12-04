import { afterEach, describe, expect, it } from 'bun:test'
import { chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/**
 * gtfs-watch.sh, run for real against stand-ins for everything it calls: the
 * watcher, the import and the MOTIS rebuild. Each stand-in logs its call and
 * keeps the one piece of state the script reads back, whether a feed has been
 * imported since the last rebuild.
 */
const US = '-125,24,-66,50;-161,18.5,-154,22.5'
const NO_CHANGES = 'BASELINE=0\n'

const dirs: string[] = []
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true })
})

function sandbox() {
  const root = mkdtempSync(join(tmpdir(), 'gtfs-watch-'))
  dirs.push(root)
  const scripts = join(root, 'scripts')
  const bin = join(root, 'bin')
  mkdirSync(scripts)
  mkdirSync(bin)
  copyFileSync(join(import.meta.dir, 'gtfs-watch.sh'), join(scripts, 'gtfs-watch.sh'))

  writeFileSync(join(bin, 'docker'), '#!/bin/bash\necho barrelman\n')
  chmodSync(join(bin, 'docker'), 0o755)
  writeFileSync(join(scripts, 'gtfs-watch.ts'), `
    import { existsSync, readFileSync } from 'node:fs'
    if (process.argv.includes('--pending')) console.log('MOTIS_PENDING=' + (existsSync('${root}/pending') ? 1 : 0))
    else process.stdout.write(readFileSync('${root}/check', 'utf8'))
  `)
  writeFileSync(join(scripts, 'download-gtfs.sh'), `
    echo "import $GTFS_FEED_IDS @ $GTFS_REGION" >> '${root}/calls'
    [ -e '${root}/import-fails' ] && exit 1
    touch '${root}/pending'
    [ -e '${root}/import-degraded' ] && exit 3
    exit 0
  `)
  writeFileSync(join(scripts, 'rebuild-motis.sh'), `
    [ "$1" = --expire-prev ] && exit 0
    echo rebuild >> '${root}/calls'
    [ -e '${root}/rebuild-fails' ] && exit 1
    rm -f '${root}/pending'
  `)

  return {
    root,
    run(check: string) {
      writeFileSync(join(root, 'check'), check)
      rmSync(join(root, 'calls'), { force: true })
      const proc = Bun.spawnSync(['bash', join(scripts, 'gtfs-watch.sh')], {
        env: { PATH: `${bin}:${process.env.PATH}`, TRANSITLAND_API_KEY: 'test-key' },
      })
      const calls = existsSync(join(root, 'calls')) ? readFileSync(join(root, 'calls'), 'utf8').trim().split('\n') : []
      return { exitCode: proc.exitCode, calls }
    },
  }
}

describe('gtfs-watch.sh', () => {
  it('imports the changed feeds of each region, then rebuilds MOTIS', () => {
    const { run } = sandbox()
    const result = run(`BASELINE=0\nCHANGED_FEEDS=12,40\t${US}\nCHANGED_FEEDS=7\tnyc\n`)
    expect(result).toEqual({ exitCode: 0, calls: [`import 12,40 @ ${US}`, 'import 7 @ nyc', 'rebuild'] })
  })

  it('does nothing on a night with no changes', () => {
    expect(sandbox().run(NO_CHANGES)).toEqual({ exitCode: 0, calls: [] })
  })

  it('retries a failed MOTIS rebuild the next night though no feed changed', () => {
    const { root, run } = sandbox()
    writeFileSync(join(root, 'rebuild-fails'), '')
    expect(run('BASELINE=0\nCHANGED_FEEDS=7\tnyc\n')).toEqual({ exitCode: 1, calls: ['import 7 @ nyc', 'rebuild'] })

    rmSync(join(root, 'rebuild-fails'))
    expect(run(NO_CHANGES)).toEqual({ exitCode: 0, calls: ['rebuild'] })
    expect(run(NO_CHANGES)).toEqual({ exitCode: 0, calls: [] })
  })

  it('publishes what imported when too many feeds failed, and still fails the job', () => {
    const { root, run } = sandbox()
    writeFileSync(join(root, 'import-degraded'), '')
    expect(run('BASELINE=0\nCHANGED_FEEDS=7,8\tnyc\n')).toEqual({ exitCode: 1, calls: ['import 7,8 @ nyc', 'rebuild'] })
  })

  it('does not publish a failed import, and still tries the other regions', () => {
    const { root, run } = sandbox()
    writeFileSync(join(root, 'import-fails'), '')
    const result = run(`BASELINE=0\nCHANGED_FEEDS=12\t${US}\nCHANGED_FEEDS=7\tnyc\n`)
    expect(result).toEqual({ exitCode: 1, calls: [`import 12 @ ${US}`, 'import 7 @ nyc'] })
  })
})
