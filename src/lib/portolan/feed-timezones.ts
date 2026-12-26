/**
 * The time zone each portolan feed's hours are in. A pyramid's `acts` count a
 * week of hours in the agency's own time, so a map needs the agency's zone to
 * tell which of its lines run at a given instant.
 */
import { closeSync, fstatSync, openSync, readdirSync, readFileSync, readSync, statSync } from 'fs'
import { join, resolve } from 'path'
import { inflateRawSync } from 'zlib'
import { isValidTimeZone } from '../cron'
import { parseCsv } from '../csv'

const END_OF_DIRECTORY = 0x06054b50
const DIRECTORY_ENTRY = 0x02014b50
const LOCAL_ENTRY = 0x04034b50
const ZIP64_FIELD = 0x0001
const IN_ZIP64 = 0xffffffff
/** A zip's end record: 22 bytes and a comment of up to 64 KB. */
const MAX_END = 22 + 0xffff
/** agency.txt lists operators; one larger than this is not one. */
const MAX_FILE = 16 * 1024 * 1024

/**
 * How long a directory entry's file is packed, and where it starts. Some zips
 * keep them in the entry's ZIP64 field however small they are; that field
 * holds only the numbers the entry itself marks as missing, in this order.
 */
function whereabouts(entry: Buffer, extra: Buffer): { packed: number; start: number } {
  const [unpacked, packed, start] = [24, 20, 42].map(at => entry.readUInt32LE(at))
  let wide: Buffer = Buffer.alloc(0)
  for (let at = 0; at + 4 <= extra.length; at += 4 + extra.readUInt16LE(at + 2)) {
    if (extra.readUInt16LE(at) === ZIP64_FIELD) wide = extra.subarray(at + 4, at + 4 + extra.readUInt16LE(at + 2))
  }
  let next = 0
  const real = (short: number) => {
    if (short !== IN_ZIP64) return short
    next += 8
    return Number(wide.readBigUInt64LE(next - 8))
  }
  real(unpacked)
  return { packed: real(packed), start: real(start) }
}

/**
 * One file out of a zip, wherever it lies in it, reading only the zip's
 * directory and that file: a feed's zip runs to hundreds of megabytes.
 */
export function readZipFile(path: string, name: string): string | undefined {
  const fd = openSync(path, 'r')
  try {
    const read = (at: number, length: number) => {
      const buffer = Buffer.alloc(length)
      return buffer.subarray(0, readSync(fd, buffer, 0, length, at))
    }
    const size = fstatSync(fd).size
    const tail = read(Math.max(0, size - MAX_END), Math.min(size, MAX_END))
    let end = tail.length - 22
    while (end >= 0 && tail.readUInt32LE(end) !== END_OF_DIRECTORY) end--
    if (end < 0) return undefined
    const directory = read(tail.readUInt32LE(end + 16), Math.min(size, tail.readUInt32LE(end + 12)))
    for (let at = 0; at + 46 <= directory.length && directory.readUInt32LE(at) === DIRECTORY_ENTRY; ) {
      const nameLength = directory.readUInt16LE(at + 28)
      const file = directory.toString('utf8', at + 46, at + 46 + nameLength)
      if (file.split('/').pop()?.toLowerCase() !== name) {
        at += 46 + nameLength + directory.readUInt16LE(at + 30) + directory.readUInt16LE(at + 32)
        continue
      }
      const extra = at + 46 + nameLength
      const { packed, start } = whereabouts(
        directory.subarray(at, extra),
        directory.subarray(extra, extra + directory.readUInt16LE(at + 30)),
      )
      if (packed > MAX_FILE) return undefined
      const local = read(start, 30)
      if (local.length < 30 || local.readUInt32LE(0) !== LOCAL_ENTRY) return undefined
      const bytes = read(start + 30 + local.readUInt16LE(26) + local.readUInt16LE(28), packed)
      const stored = directory.readUInt16LE(at + 10) === 0
      return (stored ? bytes : inflateRawSync(bytes, { maxOutputLength: MAX_FILE })).toString('utf8')
    }
    return undefined
  } finally {
    closeSync(fd)
  }
}

function agencyTxt(gtfs: string): string | undefined {
  if (!statSync(gtfs).isDirectory()) return readZipFile(gtfs, 'agency.txt')
  const file = readdirSync(gtfs).find(n => n.toLowerCase() === 'agency.txt')
  return file && readFileSync(join(gtfs, file), 'utf8')
}

/** The first zone an agency.txt names that is a real one. GTFS wants all its agencies in the same. */
export function agencyTimezone(csv: string): string | undefined {
  return parseCsv(csv.replace(/^\uFEFF/, ''))
    .map(row => row.agency_timezone?.trim())
    .find(zone => zone && isValidTimeZone(zone))
}

/**
 * Each feed's zone, from the GTFS its entry in the workspace's portolan.json
 * is drawn from. A build of several feeds has the zone of the first that says
 * one: portolan lists the city's own before the long-distance trains that pass
 * through. A feed whose GTFS cannot be read is absent.
 */
export function readFeedTimezones(workspace: string, feeds: readonly string[]): Record<string, string> {
  let registry: Record<string, { gtfs?: string } | undefined>
  try {
    registry = JSON.parse(readFileSync(join(workspace, 'portolan.json'), 'utf8')).feeds ?? {}
  } catch {
    return {}
  }
  const found: Record<string, string> = {}
  for (const feed of feeds) {
    for (const gtfs of (registry[feed]?.gtfs ?? '').split(',').map(p => p.trim()).filter(Boolean)) {
      let zone: string | undefined
      try {
        zone = agencyTimezone(agencyTxt(resolve(workspace, gtfs)) ?? '')
      } catch {
        // Missing or damaged: the feed's other files may still say.
      }
      if (!zone) continue
      found[feed] = zone
      break
    }
  }
  return found
}
