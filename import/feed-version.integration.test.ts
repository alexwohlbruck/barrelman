/**
 * The sha gtfs_feeds holds for a feed is what the nightly drift check compares
 * against upstream, so it has to say what is actually imported.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=… bun test import/feed-version.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import JSZip from 'jszip'
import { sql } from 'drizzle-orm'
import { db, ensureGtfsSchema } from '../src/db'
import { recordFeedVersion, withholdFeed } from '../src/services/gtfs.service'
import { importFeedFile } from './feed-import'

const ENABLED = Boolean(process.env.BARRELMAN_INTEGRATION_TESTS && process.env.DATABASE_URL)
const FEED_ID = 'feed-version-test'
const feed = { feedId: FEED_ID, onestopId: 'f-version~test', name: 'Version test', url: 'https://example.com/gtfs.zip' }
const dir = mkdtempSync(join(tmpdir(), 'gtfs-version-'))

async function zipOf(stops: string): Promise<string> {
  const zip = new JSZip()
  zip.file('stops.txt', stops)
  zip.file('routes.txt', 'route_id,route_short_name,route_type\n4,4,1\n')
  zip.file('trips.txt', 'route_id,trip_id,service_id\n4,express,weekday\n')
  zip.file('stop_times.txt', 'trip_id,stop_id,arrival_time,departure_time,stop_sequence\nexpress,635N,18:00:00,18:00:00,1\n')
  const path = join(dir, `${Math.random().toString(36).slice(2)}.zip`)
  await Bun.write(path, await zip.generateAsync({ type: 'uint8array' }))
  return path
}

const GOOD = 'stop_id,stop_name,stop_lat,stop_lon\n635N,Union Square,40.734673,-73.989951\n'
// Parses, then fails in the transaction after the old rows are cleared: Postgres refuses a NUL in text.
const BREAKS_ON_WRITE = 'stop_id,stop_name,stop_lat,stop_lon\n635N,Union\u0000Square,40.734673,-73.989951\n'

async function row() {
  const [r] = (await db.execute(sql`
    SELECT feed_version_sha AS sha, motis_pending AS pending, stop_count AS stops FROM gtfs_feeds WHERE feed_id = ${FEED_ID}
  `)) as any[]
  return r
}

describe.if(ENABLED)('feed version bookkeeping', () => {
  beforeAll(async () => {
    await ensureGtfsSchema()
    await db.execute(sql`DELETE FROM gtfs_feeds WHERE feed_id = ${FEED_ID}`)
  })
  afterAll(async () => {
    await db.execute(sql`DELETE FROM gtfs_stops WHERE feed_id = ${FEED_ID}`)
    await db.execute(sql`DELETE FROM gtfs_feeds WHERE feed_id = ${FEED_ID}`)
    rmSync(dir, { recursive: true })
  })

  test('an import leaves the sha alone until the caller records the new one', async () => {
    await importFeedFile(await zipOf(GOOD), { ...feed, version: { sha1: 'v1', fetchedAt: null } }, { deferLabels: true })
    expect(await row()).toMatchObject({ sha: null, pending: true })

    await recordFeedVersion(FEED_ID, { sha1: 'v1', fetchedAt: new Date('2026-11-30T04:00:00Z') })
    await importFeedFile(await zipOf(GOOD), { ...feed, version: { sha1: 'v2', fetchedAt: null } }, { deferLabels: true })
    expect(await row()).toMatchObject({ sha: 'v1', stops: 1 })
  })

  test('a feed whose import fails keeps its old sha and its old rows', async () => {
    await db.execute(sql`UPDATE gtfs_feeds SET motis_pending = FALSE WHERE feed_id = ${FEED_ID}`)

    const failing = importFeedFile(await zipOf(BREAKS_ON_WRITE), { ...feed, version: { sha1: 'v3', fetchedAt: null } }, { deferLabels: true })
    await expect(failing).rejects.toThrow(/Failed query|0x00/)

    expect(await row()).toMatchObject({ sha: 'v1', pending: false, stops: 1 })
  })

  test('a withheld feed takes the version that was withheld, so it is not checked again', async () => {
    await withholdFeed({ ...feed, version: { sha1: 'v4', fetchedAt: null } })
    expect(await row()).toMatchObject({ sha: 'v4', stops: 0 })
  })
})
