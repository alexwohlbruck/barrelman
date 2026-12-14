import { existsSync, readFileSync, statSync } from 'fs'
import { envNumber } from '../../config/env'
import type { StaticIndex } from './static-index'
import { decodeFeed, encodeFeed, indexFromZip } from './feed-codec'
import { normalizeFeed, type NormalizeStats } from './normalize'
import { indexCalls, type LiveFeed } from './exact-times'
import { repairAlertSelectors } from './alert-selectors'
import { createIndexCache } from './index-cache'
import { datasetStamp } from './motis-dataset'

export interface NormalizedFeed {
  body: Uint8Array
  /** Null when the feed was passed through unrewritten. */
  stats: NormalizeStats | null
}

/** A view that owns its whole buffer, so the buffer can be transferred without detaching anyone else's bytes. */
export function owned(bytes: Uint8Array): Uint8Array {
  return bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength ? bytes : bytes.slice()
}

export interface RewriteJob {
  /** The static feed MOTIS loaded, which the realtime is matched against. */
  zipPath: string
  /** The realtime message as the upstream sent it. */
  raw: Uint8Array
  normalize: boolean
}

/** The CPU half of the relay: decode, match to the timetable, encode, and index the calls in a message. */
export interface Rewriter {
  rewrite(job: RewriteJob): Promise<NormalizedFeed>
  calls(body: Uint8Array): Promise<LiveFeed>
}

export function createRewriter(): Rewriter {
  const indexes = createIndexCache({
    load: async path => indexFromZip(readFileSync(path)),
    // Outside Compose there is no MOTIS build to follow, so the zip itself stands in.
    generation: path => datasetStamp() ?? `zip:${statSync(path).mtimeMs}`,
    maxBytes: envNumber('RT_STATIC_INDEX_MAX_MB', 3072) * 1024 * 1024,
    concurrency: envNumber('RT_STATIC_INDEX_BUILDS', 2),
    rebuildConcurrency: envNumber('RT_STATIC_INDEX_REBUILDS', 1),
    onEvict: path => console.warn(`[rt-normalize] dropped the index of ${path}: RT_STATIC_INDEX_MAX_MB is full`),
  })

  function staticIndex(path: string): Promise<StaticIndex> {
    if (!existsSync(path)) return Promise.reject(new Error(`no static feed at ${path}`))
    return indexes.get(path)
  }

  return {
    async rewrite({ zipPath, raw, normalize }) {
      const { message } = repairAlertSelectors(decodeFeed(raw))
      if (!normalize) return { body: encodeFeed(message), stats: null }
      try {
        const { message: out, stats } = normalizeFeed(await staticIndex(zipPath), message)
        return { body: encodeFeed(out), stats }
      } catch (err) {
        // Unrewritten realtime still resolves what it always did.
        console.warn(`[rt-normalize] ${zipPath}: passing through unrewritten: ${err instanceof Error ? err.message : err}`)
        return { body: encodeFeed(message), stats: null }
      }
    },
    async calls(body) {
      return indexCalls(decodeFeed(body))
    },
  }
}
