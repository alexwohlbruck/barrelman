import { describe, expect, test } from 'bun:test'
import { mkdtempSync, mkdirSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import JSZip from 'jszip'
import { applyPortolanStopNames, applyStopFixes, diffStopFixes } from './stop-names'

// CATS pads its coordinates and quotes its names, exactly like this.
const CATS_RAW = [
  'stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station',
  '51004,51004,"McDowell St CityLYNX",,  35.221125, -80.835988,,,0,',
  '51031,51031,"Tryon St CityLYNX",,  35.227361, -80.843197,,,0,',
  '9999,9999,"Bus Stop, Somewhere",,  35.1, -80.1,,,0,',
  '',
].join('\r\n')

const CATS_EXPORT = [
  'stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station',
  '51004,51004,McDowell Street,,"  35.221125"," -80.835988",,,0,',
  '51031,51031,Tryon Street,,"  35.227361"," -80.843197",,,0,',
  '9999,9999,"Bus Stop, Somewhere",,35.10002,-80.10003,,,0,',
  '',
].join('\n')

describe('diffStopFixes', () => {
  test('finds renamed and moved stops, ignoring padding and quoting', () => {
    const fixes = diffStopFixes(CATS_RAW, CATS_EXPORT)
    expect(fixes.get('51004')).toEqual({ fromName: 'McDowell St CityLYNX', toName: 'McDowell Street' })
    expect(fixes.get('51031')?.toName).toBe('Tryon Street')
    expect(fixes.get('9999')).toEqual({
      fromName: 'Bus Stop, Somewhere',
      toName: 'Bus Stop, Somewhere',
      from: [35.1, -80.1],
      to: [35.10002, -80.10003],
    })
  })

  test('a stop portolan left alone has no fix', () => {
    expect(diffStopFixes(CATS_RAW, CATS_RAW).size).toBe(0)
  })
})

describe('applyStopFixes', () => {
  const fixes = diffStopFixes(CATS_RAW, CATS_EXPORT)

  test('renames a newer feed version that still uses the old names, keeping other rows byte for byte', () => {
    const newer = CATS_RAW.replace('9999,9999', '9999,9998') + '12345,12345,"Untouched",,  35.0, -80.0,,,0,\r\n'
    const out = applyStopFixes(newer, fixes)
    expect(out.renamed).toBe(2)
    expect(out.moved).toBe(1)
    const lines = out.text.split('\r\n')
    expect(lines[0]).toBe(CATS_RAW.split('\r\n')[0])
    expect(lines[1]).toBe('51004,51004,McDowell Street,,"  35.221125"," -80.835988",,,0,')
    expect(lines[3]).toBe('9999,9998,"Bus Stop, Somewhere",,35.10002,-80.10003,,,0,')
    expect(lines[4]).toBe('12345,12345,"Untouched",,  35.0, -80.0,,,0,')
    expect(out.changes.map(c => c.stopId)).toEqual(['51004', '51031', '9999'])
  })

  test("an agency's own rename or move wins over portolan's", () => {
    const renamedByAgency = CATS_RAW
      .replace('McDowell St CityLYNX', 'McDowell St Station')
      .replace('  35.1, -80.1', '  35.2, -80.2')
    const out = applyStopFixes(renamedByAgency, fixes)
    expect(out.text).toContain('McDowell St Station')
    expect(out.text).toContain('  35.2, -80.2')
    expect(out.renamed).toBe(1) // only Tryon
    expect(out.moved).toBe(0)
  })

  test('keeps a byte-order mark and returns the text untouched with no fixes', () => {
    expect(applyStopFixes('﻿' + CATS_RAW, fixes).text.startsWith('﻿stop_id')).toBe(true)
    expect(applyStopFixes(CATS_RAW, new Map()).text).toBe(CATS_RAW)
  })
})

async function zipWith(stops: string): Promise<Uint8Array> {
  const zip = new JSZip()
  zip.file('stops.txt', stops)
  zip.file('routes.txt', 'route_id\n510\n')
  return zip.generateAsync({ type: 'uint8array' })
}

describe('applyPortolanStopNames', () => {
  function workspace(feeds: Record<string, unknown>) {
    const dir = mkdtempSync(join(tmpdir(), 'portolan-ws-'))
    mkdirSync(join(dir, 'data/gtfs'), { recursive: true })
    mkdirSync(join(dir, 'build/export'), { recursive: true })
    writeFileSync(join(dir, 'portolan.json'), JSON.stringify({ feeds }))
    return dir
  }

  test('finds the feed by onestop id and rewrites only stops.txt', async () => {
    const ws = workspace({
      'charlotte-region': { gtfs: ['data/gtfs/charlotte.zip', 'data/gtfs/other.zip'], onestop: 'f-dnq-charlotteareatransitsystem', derived: true },
      charlotte: { gtfs: 'data/gtfs/charlotte.zip', onestop: 'f-dnq-charlotteareatransitsystem' },
    })
    writeFileSync(join(ws, 'data/gtfs/charlotte.zip'), await zipWith(CATS_RAW))
    writeFileSync(join(ws, 'build/export/charlotte.zip'), await zipWith(CATS_EXPORT))

    const served = await zipWith(CATS_RAW)
    const out = await applyPortolanStopNames(served.buffer as ArrayBuffer, 'f-dnq-charlotteareatransitsystem', ws)
    expect(out.renamed).toBe(2)
    const zip = await JSZip.loadAsync(out.buffer)
    expect(await zip.file('stops.txt')!.async('string')).toContain('McDowell Street')
    expect(await zip.file('routes.txt')!.async('string')).toBe('route_id\n510\n')
  })

  test('leaves the zip alone for an unknown feed or a missing workspace', async () => {
    const ws = workspace({})
    const served = (await zipWith(CATS_RAW)).buffer as ArrayBuffer
    expect((await applyPortolanStopNames(served, 'f-nope', ws)).buffer).toBe(served)
    expect((await applyPortolanStopNames(served, 'f-nope', join(ws, 'missing'))).buffer).toBe(served)
    expect((await applyPortolanStopNames(served, undefined, ws)).buffer).toBe(served)
  })
})
