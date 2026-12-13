import { afterEach, describe, expect, it } from 'bun:test'
import { mkdtempSync, renameSync, rmSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { datasetStamp, motisPollIntervalMs, resultTtlMs, updateIntervalOf } from './motis-dataset'

const dirs: string[] = []
const dataset = () => {
  const dir = mkdtempSync(join(tmpdir(), 'motis-'))
  dirs.push(dir)
  return dir
}
afterEach(() => { for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true }) })

const CONFIG = `osm: /data/region.osm.pbf

timetable:
  first_day: TODAY
  update_interval: 30
  http_timeout: 15
  datasets:
    "1":
      path: "gtfs/1.zip"

gbfs:
  update_interval: 300
`

describe('MOTIS dataset', () => {
  it('reads the realtime poll interval from the timetable block, not GBFS', () => {
    expect(updateIntervalOf(CONFIG)).toBe(30)
    expect(updateIntervalOf(CONFIG.replace('  update_interval: 30\n', ''))).toBeNull()
  })

  it('takes the poll interval from the loaded dataset, falling back to the env default', () => {
    const dir = dataset()
    writeFileSync(join(dir, 'config.yml'), CONFIG)
    expect(motisPollIntervalMs(dir)).toBe(30_000)
    expect(motisPollIntervalMs(join(dir, 'missing'))).toBe(60_000)
  })

  it('changes its stamp only when a new build is swapped in', () => {
    const dir = dataset()
    expect(datasetStamp(dir)).toBeNull()
    writeFileSync(join(dir, 'tt.bin'), 'build one')
    const first = datasetStamp(dir)
    expect(first).not.toBeNull()
    writeFileSync(join(dir, 'zip-written-by-gtfs-watch'), 'x')
    expect(datasetStamp(dir)).toBe(first)
    writeFileSync(join(dir, 'tt.next'), 'build two, longer')
    renameSync(join(dir, 'tt.next'), join(dir, 'tt.bin'))
    expect(datasetStamp(dir)).not.toBe(first)
  })

  it('serves a relayed message for just under one poll, so each poll refetches at most once', () => {
    expect(resultTtlMs(30_000)).toBe(28_000)
    expect(resultTtlMs(60_000)).toBe(58_000)
    expect(resultTtlMs(3_000)).toBe(5_000)
  })
})
