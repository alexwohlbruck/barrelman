/**
 * The dataset MOTIS is serving, as the relay sees it through the gtfs-data
 * volume: rebuild-motis.sh swaps a finished build into `data/`.
 */
import { readFileSync, statSync } from 'fs'
import { join } from 'path'
import { envNumber } from '../../config/env'

const DEFAULT_POLL_SECONDS = 60
/** Slack under the poll interval, so the next poll always finds the last result expired. */
const POLL_MARGIN_MS = 2_000
const MIN_RESULT_TTL_MS = 5_000

/** The live dataset in the gtfs-data volume, which the API mounts at /gtfs-data. */
const MOTIS_DATASET_DIR = '/gtfs-data/data'

/** Identifies one MOTIS build: its timetable file, which every rebuild replaces. Null outside Compose. */
export function datasetStamp(dir = MOTIS_DATASET_DIR): string | null {
  try {
    const { ino, mtimeMs, size } = statSync(join(dir, 'tt.bin'))
    return `${ino}:${mtimeMs}:${size}`
  } catch {
    return null
  }
}

/** `timetable.update_interval` from a MOTIS config, in seconds. */
export function updateIntervalOf(configYaml: string): number | null {
  const block = /^timetable:\n((?:[ \t]+.*\n|\n)*)/m.exec(configYaml)?.[1] ?? ''
  const seconds = Number(/^[ \t]+update_interval:[ \t]*(\d+)/m.exec(block)?.[1])
  return seconds > 0 ? seconds : null
}

/** How often MOTIS polls each realtime URL, from the config of the dataset it loaded. */
export function motisPollIntervalMs(dir = MOTIS_DATASET_DIR): number {
  let seconds: number | null = null
  try {
    seconds = updateIntervalOf(readFileSync(join(dir, 'config.yml'), 'utf8'))
  } catch {}
  return (seconds ?? envNumber('MOTIS_RT_UPDATE_INTERVAL', DEFAULT_POLL_SECONDS)) * 1000
}

/** How long one relayed message is served: one MOTIS poll, so each poll fetches the upstream at most once. */
export function resultTtlMs(pollMs: number): number {
  return Math.max(pollMs - POLL_MARGIN_MS, MIN_RESULT_TTL_MS)
}
