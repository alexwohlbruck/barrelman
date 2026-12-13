import { describe, expect, it } from 'bun:test'
import JSZip from 'jszip'
import { mkdtempSync, rmSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { dedupeFeedTrips, sharedTrips, strippedSide, stripTrips, tripSignatures } from './dedupe-feed-trips'

const stopTimes = (rows: string[]) => 'trip_id,arrival_time,departure_time,stop_id,stop_sequence\n' + rows.join('\n') + '\n'

describe('dedupe feed trips', () => {
  it('counts a trip as shared when it calls at the same stops, even at other times', async () => {
    const main = await tripSignatures(stopTimes(['T1,08:00:00,08:00:00,A,1', 'T1,08:05:00,08:05:00,B,2', 'T2,09:00:00,09:00:00,A,1', 'T3,09:00:00,09:00:00,A,1']))
    const flex = await tripSignatures(stopTimes(['T1,08:05:00,08:05:00,B,2', 'T1,08:00:00,08:00:00,A,1', 'T2,09:01:00,09:01:00,A,1', 'T3,09:00:00,09:00:00,C,1', 'F1,10:00:00,10:00:00,Z,1']))
    expect([...sharedTrips(main, flex)]).toEqual(['T1', 'T2'])
  })

  it('tells trips apart by the order and boundaries of their stops', async () => {
    const a = await tripSignatures(stopTimes(['T1,,,A,1', 'T1,,,B,2', 'T2,,,AB,1', 'T2,,,C,2']))
    const b = await tripSignatures(stopTimes(['T1,,,B,1', 'T1,,,A,2', 'T2,,,A,1', 'T2,,,BC,2']))
    expect(sharedTrips(a, b).size).toBe(0)
  })

  it('reads a trip listed out of order the same as one in order', async () => {
    const ordered = await tripSignatures(stopTimes(['T1,,,A,1', 'T1,,,B,2', 'T1,,,C,10']))
    const shuffled = await tripSignatures(stopTimes(['T1,,,C,10', 'T1,,,A,1', 'T1,,,B,2']))
    expect(shuffled.get('T1')).toBe(ordered.get('T1')!)
  })

  it('strips the feed with more trips, and leaves exact copies alone', () => {
    expect(strippedSide(21813, 22083, 21813)).toBe('b')
    expect(strippedSide(88, 88, 88)).toBeNull()
    expect(strippedSide(500, 300, 0)).toBeNull()
  })

  it('removes the trips, their stop times and the routes they leave empty', async () => {
    const zip = new JSZip()
    zip.file('routes.txt', 'route_id,route_type\nR1,3\nFLEX,3\n')
    zip.file('trips.txt', 'route_id,service_id,trip_id\nR1,WK,T1\nFLEX,WK,F1\n')
    zip.file('stop_times.txt', stopTimes(['T1,08:00:00,08:00:00,A,1', 'F1,10:00:00,10:00:00,Z,1']))
    await stripTrips(zip, new Set(['T1']))
    expect(await zip.file('trips.txt')!.async('string')).not.toContain('T1')
    expect(await zip.file('stop_times.txt')!.async('string')).toBe(stopTimes(['F1,10:00:00,10:00:00,Z,1']))
    expect((await zip.file('routes.txt')!.async('string')).trim().split('\n')).toEqual(['route_id,route_type', 'FLEX,3'])
  })

  it('strips a zipped feed of the trips its agency\'s other feed already runs', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dedupe-'))
    const feed = async (name: string, tripIds: string[]) => {
      const zip = new JSZip()
      zip.file('agency.txt', 'agency_id,agency_name\nRTD,Regional Transportation District\n')
      zip.file('routes.txt', 'route_id,route_type\nR1,3\n')
      zip.file('trips.txt', 'route_id,service_id,trip_id\n' + tripIds.map(t => `R1,WK,${t}`).join('\n') + '\n')
      zip.file('stop_times.txt', stopTimes(tripIds.flatMap(t => [`${t},,,A,1`, `${t},,,B,2`])))
      writeFileSync(join(dir, name), await zip.generateAsync({ type: 'nodebuffer' }))
      return join(dir, name)
    }
    try {
      const main = await feed('main.zip', ['T1', 'T2'])
      const flex = await feed('flex.zip', ['T1', 'T2', 'F1'])
      expect(await dedupeFeedTrips([main, flex])).toBe(2)
      const stripped = await JSZip.loadAsync(await Bun.file(flex).arrayBuffer())
      expect((await stripped.file('trips.txt')!.async('string')).trim().split('\n')).toEqual(['route_id,service_id,trip_id', 'R1,WK,F1'])
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
