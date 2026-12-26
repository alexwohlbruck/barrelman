/**
 * Unit tests for the portolan sync wrapper's pure pieces: RESULT-line
 * parsing, sync argv construction, and the exported-zip → barrelman feed id
 * mapping. No portolan binary and no database — the process/DB edges are
 * exercised by running the wrapper itself.
 */

import { afterAll, describe, test, expect } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import JSZip from 'jszip'
import {
  parseResultLine,
  buildSyncArgs,
  keyToOnestopFromConfig,
  mapExportedZips,
  freshExports,
  endsSooner,
  losesService,
} from './portolan-sync'

// ── RESULT parsing ───────────────────────────────────────────────────────────

describe('parseResultLine', () => {
  const RESULT =
    'RESULT {"changed":["a"],"affected":["a","b"],"rebuilt":["a"],' +
    '"groups_rewritten":false,"tiles":{"written":12,"unchanged":34,"removed":5},' +
    '"exported":["a.zip"],"errors":[]}'

  test('parses the final RESULT line under progress noise', () => {
    const out = ['building a…', 'tiling a…', RESULT, ''].join('\n')
    const r = parseResultLine(out)
    expect(r).not.toBeNull()
    expect(r!.changed).toEqual(['a'])
    expect(r!.affected).toEqual(['a', 'b'])
    expect(r!.rebuilt).toEqual(['a'])
    expect(r!.exported).toEqual(['a.zip'])
    expect(r!.errors).toEqual([])
    expect(r!.tiles).toEqual({ written: 12, unchanged: 34, removed: 5 })
    expect(r!.groups_rewritten).toBe(false)
  })

  test('takes the LAST result line when progress output mentions RESULT', () => {
    const out = [
      'RESULT {"changed":["stale"],"exported":["stale.zip"]}',
      'more progress…',
      RESULT,
    ].join('\n')
    expect(parseResultLine(out)!.exported).toEqual(['a.zip'])
  })

  test('tolerates a missing trailing newline and surrounding whitespace', () => {
    expect(parseResultLine(`progress\n  ${RESULT}`)).not.toBeNull()
  })

  test('defaults absent arrays to empty (a minimal check run)', () => {
    const r = parseResultLine('RESULT {"changed":[]}')
    expect(r).not.toBeNull()
    expect(r!.changed).toEqual([])
    expect(r!.exported).toEqual([])
    expect(r!.undrawn).toEqual([])
    expect(r!.errors).toEqual([])
  })

  test('carries the feeds the index leaves off the map', () => {
    const r = parseResultLine('RESULT {"undrawn":["metra","chicago-cta"],"errors":[]}')
    expect(r!.undrawn).toEqual(['metra', 'chicago-cta'])
  })

  test('returns null for malformed JSON', () => {
    expect(parseResultLine('RESULT {not json')).toBeNull()
  })

  test('returns null when no RESULT line exists (crashed run)', () => {
    expect(parseResultLine('building a…\npanic: boom\n')).toBeNull()
  })

  test('errors are surfaced whatever their shape', () => {
    const r = parseResultLine('RESULT {"errors":[{"feed":"a","stage":"match"},"plain string"]}')
    expect(r!.errors).toHaveLength(2)
  })
})

// ── argv construction ────────────────────────────────────────────────────────

describe('buildSyncArgs', () => {
  test('global: workspace-derived paths, --flag=value form, --json', () => {
    const args = buildSyncArgs('global', '/ws')
    expect(args.slice(0, 2)).toEqual(['sync', 'global'])
    expect(args).toContain('--config=/ws/portolan.json')
    expect(args).toContain('--data=/ws/data/gtfs')
    expect(args).toContain('--build=/ws/build')
    expect(args).toContain('--tiles=/ws/build/tiles')
    expect(args).toContain('--export-gtfs=/ws/build/export')
    expect(args).toContain('--state=/ws/build/sync-state.json')
    expect(args).toContain('--style-dir=/ws/style')
    expect(args).toContain('--json')
    expect(args.find(a => a.startsWith('--tile-hook='))).toContain('elevate-portolan.ts --dir "$PORTOLAN_TILES"')
    // every value-carrying flag uses = form (the parseArgs/leading-minus
    // footgun documented in scripts/download-gtfs.sh)
    for (const a of args) {
      if (a.startsWith('--') && a !== '--json' && a !== '--dry-run') {
        expect(a).toContain('=')
      }
    }
  })

  test('patch carries the feed list', () => {
    const args = buildSyncArgs('patch', '/ws', { feeds: 'mta-subway,marc' })
    expect(args.slice(0, 2)).toEqual(['sync', 'patch'])
    expect(args).toContain('--feeds=mta-subway,marc')
  })

  test('check passes no --feeds', () => {
    const args = buildSyncArgs('check', '/ws')
    expect(args.slice(0, 2)).toEqual(['sync', 'check'])
    expect(args.some(a => a.startsWith('--feeds'))).toBe(false)
  })

  test('jobs and dry-run propagate', () => {
    const args = buildSyncArgs('global', '/ws', { jobs: '4', dryRun: true })
    expect(args).toContain('--jobs=4')
    expect(args).toContain('--dry-run')
  })
})

// ── key → onestop (portolan.json) ────────────────────────────────────────────

describe('keyToOnestopFromConfig', () => {
  test('reads onestop per feed entry, skipping entries without one', () => {
    const map = keyToOnestopFromConfig({
      sketches: 'sketches',
      feeds: {
        'mta-subway': { name: 'MTA Subway', onestop: 'f-dr5r-nyct' },
        'no-onestop': { name: 'Local feed' },
        marc: { onestop: 'f-dqc-marc' },
      },
    })
    expect(map.get('mta-subway')).toBe('f-dr5r-nyct')
    expect(map.get('marc')).toBe('f-dqc-marc')
    expect(map.has('no-onestop')).toBe(false)
  })

  test('degenerate configs yield an empty map, not a crash', () => {
    expect(keyToOnestopFromConfig(null).size).toBe(0)
    expect(keyToOnestopFromConfig({}).size).toBe(0)
    expect(keyToOnestopFromConfig({ feeds: null }).size).toBe(0)
  })
})

// ── exported zip → barrelman feed id ─────────────────────────────────────────

describe('mapExportedZips', () => {
  const keyToOnestop = new Map([
    ['mta-subway', 'f-dr5r-nyct'],
    ['orphan', 'f-xxxx-nowhere'],
  ])
  const onestopToFeedId = new Map([
    ['f-dr5r-nyct', 'f-dr5r-nyct'],
    ['f-dqc-marc', 'marc_feed'],
  ])

  test('maps through key → onestop → feed id', () => {
    const { mapped, unmapped } = mapExportedZips(['mta-subway.zip'], keyToOnestop, onestopToFeedId)
    expect(unmapped).toEqual([])
    expect(mapped).toEqual([
      { zip: 'mta-subway.zip', key: 'mta-subway', onestop: 'f-dr5r-nyct', feedId: 'f-dr5r-nyct' },
    ])
  })

  test('a key portolan.json does not give an onestop for is unmapped, with the reason', () => {
    const { mapped, unmapped } = mapExportedZips(['mystery.zip'], keyToOnestop, onestopToFeedId)
    expect(mapped).toEqual([])
    expect(unmapped).toHaveLength(1)
    expect(unmapped[0].zip).toBe('mystery.zip')
    expect(unmapped[0].reason).toContain('portolan.json')
  })

  test('an onestop no barrelman feed carries is unmapped, with the reason', () => {
    const { mapped, unmapped } = mapExportedZips(['orphan.zip'], keyToOnestop, onestopToFeedId)
    expect(mapped).toEqual([])
    expect(unmapped[0].reason).toContain('f-xxxx-nowhere')
  })

  test('mixed batches split cleanly', () => {
    const { mapped, unmapped } = mapExportedZips(
      ['mta-subway.zip', 'orphan.zip', 'mystery.zip'],
      keyToOnestop,
      onestopToFeedId,
    )
    expect(mapped).toHaveLength(1)
    expect(unmapped).toHaveLength(2)
  })
})

// ── where portolan runs ──────────────────────────────────────────────────────
//
// The registry's paths are relative to the WORKSPACE ("data/gtfs/x.zip",
// "build/x-rail.geojson"), so portolan resolves them against its own working
// directory — not against --data/--build, which say where the trees live and
// not what a relative path in portolan.json means.
//
// Spawned without a cwd it ran in /app, every feed read as "no zip on disk"
// and landed in `skipped`, the plan came out empty, and the run exited 0: a
// global import that reported success and rebuilt nothing. This drives the
// real wrapper against a stub binary and asserts the directory it was given.

describe('freshExports', () => {
  test('lands every export when nothing changed', () => {
    expect(freshExports({ changed: [], rebuilt: [], exported: ['rtd.zip', 'via.zip'] })).toEqual({
      fresh: ['rtd.zip', 'via.zip'],
      stale: [],
    })
  })

  test('holds back a changed feed that did not rebuild', () => {
    expect(
      freshExports({ changed: ['rtd', 'via'], rebuilt: ['via', 'bustang'], exported: ['rtd.zip', 'via.zip', 'bustang.zip'] }),
    ).toEqual({ fresh: ['via.zip', 'bustang.zip'], stale: ['rtd.zip'] })
  })
})

describe('the wrapper runs portolan in the workspace', () => {
  test('a global run starts portolan with cwd = workspace', async () => {
    const { mkdtempSync, writeFileSync, chmodSync, readFileSync, existsSync } = await import('fs')
    const { join } = await import('path')
    const { tmpdir } = await import('os')

    const workspace = mkdtempSync(join(tmpdir(), 'portolan-ws-'))
    const witness = join(workspace, 'cwd.txt')
    const stub = join(workspace, 'fake-portolan')
    // records the directory it was started in, then satisfies the contract
    writeFileSync(
      stub,
      '#!/bin/sh\npwd > "' + witness + '"\n' +
        'echo \'RESULT {"changed":[],"affected":[],"rebuilt":[],"groups_rewritten":false,' +
        '"tiles":{"written":0,"unchanged":0,"removed":0},"exported":[],"skipped":[],"errors":[]}\'\n',
    )
    chmodSync(stub, 0o755)
    // the wrapper preflights the workspace before it spawns anything
    writeFileSync(join(workspace, 'portolan.json'), JSON.stringify({ feeds: {} }))

    const proc = Bun.spawn(
      ['bun', 'run', join(import.meta.dir, 'portolan-sync.ts'),
        '--global', '--dry-run', '--skip-motis',
        `--workspace=${workspace}`, `--portolan-bin=${stub}`],
      { stdout: 'pipe', stderr: 'pipe', cwd: join(import.meta.dir, '..') },
    )
    await proc.exited

    expect(existsSync(witness)).toBe(true)
    // realpath both sides: macOS hands out /var/folders symlinked to /private
    const seen = readFileSync(witness, 'utf8').trim()
    const { realpathSync } = await import('fs')
    expect(realpathSync(seen)).toBe(realpathSync(workspace))
  })
})

describe('endsSooner', () => {
  const dir = mkdtempSync(join(tmpdir(), 'ends-sooner-'))
  afterAll(() => rmSync(dir, { recursive: true }))
  const feed = async (name: string, end: string) => {
    const zip = new JSZip()
    zip.file('calendar_dates.txt', `service_id,date,exception_type\na,${end},1\n`)
    writeFileSync(join(dir, name), await zip.generateAsync({ type: 'uint8array' }))
    return join(dir, name)
  }

  test('an export of an older edition does not replace the feed in place', async () => {
    const [old, current] = [await feed('old.zip', '20261211'), await feed('current.zip', '20270403')]
    expect(await endsSooner(old, current)).toEqual({ src: '2026-12-11', dest: '2027-04-03' })
    expect(await endsSooner(current, old)).toBeNull()
    expect(await endsSooner(current, current)).toBeNull()
  })

  test('a feed that is not there yet, or unreadable, stands in no export\'s way', async () => {
    expect(await endsSooner(await feed('new.zip', '20261211'), join(dir, 'missing.zip'))).toBeNull()
  })
})

describe('losesService', () => {
  const dir = mkdtempSync(join(tmpdir(), 'loses-service-'))
  afterAll(() => rmSync(dir, { recursive: true }))
  const now = new Date('2026-12-25T05:45:00Z')
  const feed = async (name: string, start: string, end: string, trips: number) => {
    const zip = new JSZip()
    zip.file('calendar.txt', `service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\na,1,1,1,1,1,1,1,${start},${end}\n`)
    zip.file('trips.txt', 'route_id,service_id,trip_id\n' + Array.from({ length: trips }, (_, i) => `r,a,${i}\n`).join(''))
    writeFileSync(join(dir, name), await zip.generateAsync({ type: 'uint8array' }))
    return join(dir, name)
  }

  test('an export that ends sooner, runs far fewer trips or begins later is refused', async () => {
    const placed = await feed('placed.zip', '20261101', '20270403', 100)
    expect(await losesService(await feed('old.zip', '20260801', '20261211', 100), placed, now)).toContain('ends 2026-12-11')
    expect(await losesService(await feed('thin.zip', '20261101', '20270403', 60), placed, now)).toContain('840 trips')
    expect(await losesService(await feed('next.zip', '20270110', '20270501', 100), placed, now)).toContain('0 trips')
  })

  test('one with about the same service, or for a feed that is over or not there, is let through', async () => {
    const placed = await feed('placed.zip', '20261101', '20270403', 100)
    expect(await losesService(await feed('same.zip', '20261101', '20270403', 95), placed, now)).toBeNull()
    expect(await losesService(placed, await feed('over.zip', '20260801', '20261211', 100), now)).toBeNull()
    expect(await losesService(placed, join(dir, 'missing.zip'), now)).toBeNull()
  })
})
