import { afterEach, beforeEach, describe, expect, it } from 'bun:test'
import { chmodSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/** Everybody on a machine can read the arguments of its processes, so no secret goes there. */
const ROOT = join(import.meta.dir, '..')
const PASSWORD = 'not-for-the-process-list'

// What `docker exec` and `docker run` are given to set, and an address with a password in it.
const SET = /(?:^|\s)(?:-e|--env)[ =]?["']?\w*(?:PASS(?:WORD)?|SECRET|TOKEN|API_KEY)\w*=/
const ADDRESS = /docker (?:exec|run)\b.*\$\{?\$?DATABASE_URL/

describe('secrets in command lines', () => {
  const files = [
    ...readdirSync(import.meta.dir).filter((name) => name.endsWith('.sh')).map((name) => join('scripts', name)),
    'docker-compose.yml',
  ]

  it.each(files)('%s hands docker none', (file) => {
    const code = readFileSync(join(ROOT, file), 'utf8').split('\n').filter((line) => !/^\s*#/.test(line))
    expect(code.filter((line) => SET.test(line) || ADDRESS.test(line))).toEqual([])
  })
})

describe('the scripts that reach the database through docker', () => {
  let dir: string
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'password-'))
    // Notes what it is called with and what it was given, and fails, which ends the script.
    writeFileSync(join(dir, 'docker'), `#!/bin/bash\nprintf '%s\\n' "$*" >> "${dir}/arguments"\nprintf '%s\\n' "$PGPASSWORD" >> "${dir}/given"\nexit 1\n`)
    chmodSync(join(dir, 'docker'), 0o755)
  })
  afterEach(() => rmSync(dir, { recursive: true, force: true }))

  it.each([
    ['refresh-view.sh', 'campus_labels'],
    ['init-replication.sh'],
  ])('%s still gives it the password', async (script, ...args) => {
    const run = Bun.spawn(['bash', join(import.meta.dir, script), ...args], {
      env: { ...process.env, PATH: `${dir}:${process.env.PATH}`, BARRELMAN_DB_PASSWORD: PASSWORD, REGIONS: 'north-carolina' },
      stdout: 'ignore',
      stderr: 'ignore',
    })
    await run.exited
    const read = (name: string) => readFileSync(join(dir, name), 'utf8')
    expect(read('given').split('\n')[0]).toBe(PASSWORD)
    expect(read('arguments')).toContain('-e PGPASSWORD ')
    expect(read('arguments')).not.toContain(PASSWORD)
  })
})
