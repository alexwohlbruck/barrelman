import { expect, test } from 'bun:test'
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/** Runs send_db_files against a folder in place of the container's /app. */
function send(container: { dead?: boolean } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'db-files-'))
  try {
    for (const part of ['bin', 'app/scripts', 'app/import', 'checkout/scripts', 'checkout/import']) mkdirSync(join(dir, part), { recursive: true })
    writeFileSync(join(dir, 'app/scripts/replicate-extract.sh'), 'old')
    writeFileSync(join(dir, 'checkout/scripts/replicate-extract.sh'), 'new')
    writeFileSync(join(dir, 'checkout/scripts/backfill-area-label-nodes.sh'), 'only in the new release')
    writeFileSync(join(dir, 'checkout/import/osm2pgsql-flex.lua'), 'new style')
    writeFileSync(join(dir, 'bin/docker'), container.dead
      ? '#!/bin/bash\nexit 1\n'
      : `#!/bin/bash\n[ "$1 $2 $3" = "exec -i barrelman-db" ] || exit 9\nshift 3\nexec "\${@/#\\/app/${dir}/app}"\n`)
    chmodSync(join(dir, 'bin/docker'), 0o755)
    const run = Bun.spawnSync(['bash', '-c', `set -euo pipefail; . "${import.meta.dir}/db-files-lib.sh"; send_db_files "${dir}/checkout"`], {
      env: { ...process.env, PATH: `${dir}/bin:${process.env.PATH}` }, stderr: 'pipe',
    })
    const read = (file: string) => (existsSync(join(dir, 'app', file)) ? readFileSync(join(dir, 'app', file), 'utf8') : null)
    return { code: run.exitCode, script: read('scripts/replicate-extract.sh'), added: read('scripts/backfill-area-label-nodes.sh'), style: read('import/osm2pgsql-flex.lua') }
  } finally {
    rmSync(dir, { recursive: true })
  }
}

test('an older database container gets the scripts of this version', () => {
  expect(send()).toEqual({ code: 0, script: 'new', added: 'only in the new release', style: 'new style' })
})

test('a script that is running keeps the file it opened', () => {
  const dir = mkdtempSync(join(tmpdir(), 'db-files-'))
  try {
    mkdirSync(join(dir, 'to/scripts'), { recursive: true })
    mkdirSync(join(dir, 'from/scripts'), { recursive: true })
    writeFileSync(join(dir, 'to/scripts/a.sh'), 'old')
    writeFileSync(join(dir, 'from/scripts/a.sh'), 'new')
    const out = Bun.spawnSync(['bash', '-c', `cd "${dir}"; exec 5< to/scripts/a.sh; tar -C from -cf - scripts | tar -C to --no-same-owner -xf -; cat <&5; cat to/scripts/a.sh`])
    expect(out.stdout.toString()).toBe('oldnew')
  } finally {
    rmSync(dir, { recursive: true })
  }
})

test('a container that cannot take them stops the run', () => {
  expect(send({ dead: true }).code).not.toBe(0)
})

test('the nightly update hands them over before anything runs in the container', () => {
  const script = readFileSync(join(import.meta.dir, 'update-osm.sh'), 'utf8')
  const sent = script.indexOf('\nsend_db_files ')
  expect(sent).toBeGreaterThan(0)
  expect(script.search(/barrelman-db (bash|psql) .*\/app\//)).toBeGreaterThan(sent)
})
