import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import JSZip from 'jszip'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { agencyTimezone, readFeedTimezones, readZipFile } from './feed-timezones'

const agency = (...zones: string[]) => ['agency_id,agency_name,agency_timezone', ...zones.map((z, i) => `${i},"A, ${i}",${z}`)].join('\r\n')

test('agencyTimezone takes the first real zone', () => {
  expect(agencyTimezone(`\uFEFF${agency(' America/New_York ', 'America/Chicago')}`)).toBe('America/New_York')
  expect(agencyTimezone(agency('', 'Mars/Base', 'Asia/Tokyo'))).toBe('Asia/Tokyo')
  expect(agencyTimezone('agency_id,agency_name\n1,A')).toBeUndefined()
  expect(agencyTimezone('')).toBeUndefined()
})

/** A zip of one stored file with its sizes and place in ZIP64 fields, as some publishers write them. */
function zip64(name: string, text: string): Buffer {
  const [title, body] = [Buffer.from(name), Buffer.from(text)]
  const local = Buffer.alloc(30)
  local.writeUInt32LE(0x04034b50, 0)
  local.writeUInt32LE(0xffffffff, 18)
  local.writeUInt32LE(0xffffffff, 22)
  local.writeUInt16LE(title.length, 26)
  local.writeUInt16LE(20, 28)
  const sizes = Buffer.alloc(20)
  sizes.writeUInt16LE(1, 0)
  sizes.writeUInt16LE(16, 2)
  sizes.writeBigUInt64LE(BigInt(body.length), 4)
  sizes.writeBigUInt64LE(BigInt(body.length), 12)
  const entry = Buffer.alloc(46)
  entry.writeUInt32LE(0x02014b50, 0)
  for (const at of [20, 24, 42]) entry.writeUInt32LE(0xffffffff, at)
  entry.writeUInt16LE(title.length, 28)
  // Another field first, then sizes and place.
  const other = Buffer.from([0x55, 0x54, 1, 0, 0])
  const all = Buffer.concat([sizes, Buffer.alloc(8)])
  all.writeUInt16LE(24, 2)
  entry.writeUInt16LE(other.length + all.length, 30)
  const files = Buffer.concat([local, title, sizes, body])
  const directory = Buffer.concat([entry, title, other, all])
  const end = Buffer.alloc(22)
  end.writeUInt32LE(0x06054b50, 0)
  end.writeUInt32LE(directory.length, 12)
  end.writeUInt32LE(files.length, 16)
  return Buffer.concat([files, directory, end])
}

describe('from a workspace', () => {
  let dir: string
  const zip = async (name: string, files: Record<string, string>, compression: 'DEFLATE' | 'STORE' = 'DEFLATE') => {
    const z = new JSZip()
    for (const [file, text] of Object.entries(files)) z.file(file, text)
    writeFileSync(join(dir, 'data', name), await z.generateAsync({ type: 'uint8array', compression, comment: 'a comment' }))
  }

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'feed-timezones-'))
    mkdirSync(join(dir, 'data', 'tables'), { recursive: true })
    await zip('tokyo.zip', { 'stop_times.txt': 'x'.repeat(100_000), 'agency.txt': agency('Asia/Tokyo') })
    await zip('stored.zip', { 'feed/agency.txt': agency('America/Chicago') }, 'STORE')
    await zip('amtrak.zip', { 'agency.txt': agency('America/New_York') })
    await zip('bare.zip', { 'stops.txt': 'stop_id' })
    writeFileSync(join(dir, 'data', 'broken.zip'), 'not a zip')
    writeFileSync(join(dir, 'data', 'tables', 'agency.txt'), agency('Europe/Paris'))
    const feeds = {
      tokyo: { gtfs: 'data/tokyo.zip' },
      chicago: { gtfs: 'data/stored.zip,data/amtrak.zip' },
      patched: { gtfs: 'data/broken.zip, data/gone.zip,data/amtrak.zip' },
      tables: { gtfs: 'data/tables' },
      bare: { gtfs: 'data/bare.zip' },
      empty: {},
    }
    writeFileSync(join(dir, 'portolan.json'), JSON.stringify({ feeds }))
  })
  afterAll(() => rmSync(dir, { recursive: true, force: true }))

  test("reads each feed's zone, the first of a build of several", () => {
    expect(readFeedTimezones(dir, ['tokyo', 'chicago', 'patched', 'tables', 'bare', 'empty', 'unknown'])).toEqual({
      tokyo: 'Asia/Tokyo',
      chicago: 'America/Chicago',
      patched: 'America/New_York',
      tables: 'Europe/Paris',
    })
  })

  test('knows nothing without a registry', () => {
    expect(readFeedTimezones(join(dir, 'data'), ['tokyo'])).toEqual({})
  })

  test('reads a file whose sizes are in ZIP64 fields', () => {
    const path = join(dir, 'data', 'wide.zip')
    writeFileSync(path, zip64('agency.txt', agency('Europe/Vienna')))
    expect(agencyTimezone(readZipFile(path, 'agency.txt') ?? '')).toBe('Europe/Vienna')
  })

  test('finds no file in what is not a zip', () => {
    expect(readZipFile(join(dir, 'data', 'broken.zip'), 'agency.txt')).toBeUndefined()
    expect(readZipFile(join(dir, 'data', 'bare.zip'), 'agency.txt')).toBeUndefined()
  })
})
