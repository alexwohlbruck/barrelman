/**
 * The open spaces the routing graph's area paths cross, read from the files
 * rebuild-graphhopper.sh keeps beside the graph (area-spaces.ndjson and its
 * index), so they always describe the graph being served.
 */
import { stat } from 'node:fs/promises'
import { join } from 'node:path'
import type { Space } from '../lib/area-paths/bends'
import { crowdedSpaces, type Crowded } from '../lib/area-paths/crowded'

const RECHECK_MS = 60_000
const MAX_CACHED = 2_000
/**
 * Paths across one space above which the map matcher can run away in them.
 * Walks beside spaces of up to 25 match in about two seconds at most; beside
 * 26 to 100, one in seven ran past its ten seconds.
 */
const CROWDED_PATHS = 25

type Entry = [first: number, last: number, offset: number, length: number]

const GRAPH_DIR = '/data/graph-cache'

function entryFor(entries: Entry[], wayId: number): Entry | undefined {
  let lo = 0, hi = entries.length - 1
  while (lo <= hi) {
    const mid = (lo + hi) >> 1
    if (wayId < entries[mid][0]) hi = mid - 1
    else if (wayId > entries[mid][1]) lo = mid + 1
    else return entries[mid]
  }
  return undefined
}

/** Reads the spaces kept in `dir`, re-reading the index when the graph beside it is swapped. */
export function spaceStore(dir: string) {
  let loaded: { at: number; mtime: number; index: Entry[] } | null = null
  let loading: Promise<Entry[]> | null = null
  const cache = new Map<number, Space>()
  let crowded: { of: Entry[]; spaces: Promise<Crowded> } | null = null

  async function index(): Promise<Entry[]> {
    if (loaded && Date.now() - loaded.at < RECHECK_MS) return loaded.index
    loading ??= (async () => {
      try {
        const file = join(dir, 'area-spaces.index.json')
        const mtime = (await stat(file)).mtimeMs
        if (loaded?.mtime !== mtime) {
          cache.clear()
          loaded = { at: Date.now(), mtime, index: await Bun.file(file).json() as Entry[] }
        } else loaded.at = Date.now()
      } catch {
        cache.clear()
        loaded = { at: Date.now(), mtime: 0, index: [] }
      }
      return loaded.index
    })().finally(() => { loading = null })
    return loading
  }

  /** The space each of these area-path ways crosses; one object per space, so ways in one space share it. */
  async function spacesFor(wayIds: number[]): Promise<Map<number, Space>> {
    const found = new Map<number, Space>()
    if (!wayIds.length) return found
    const entries = await index()
    const data = Bun.file(join(dir, 'area-spaces.ndjson'))
    const wanted = new Set(wayIds.map(id => entryFor(entries, id)).filter((e): e is Entry => !!e))
    await Promise.all([...wanted].map(async entry => {
      let space = cache.get(entry[0])
      if (!space) {
        space = { rings: JSON.parse(await data.slice(entry[2], entry[2] + entry[3]).text()).rings }
        if (cache.size >= MAX_CACHED) cache.delete(cache.keys().next().value!)
        cache.set(entry[0], space)
      }
      for (const id of wayIds) if (id >= entry[0] && id <= entry[1]) found.set(id, space)
    }))
    return found
  }

  /** The spaces more than `CROWDED_PATHS` paths cross, read once for each graph. */
  async function crowdedNear(): Promise<Crowded> {
    const entries = await index()
    if (crowded?.of !== entries) {
      const data = Bun.file(join(dir, 'area-spaces.ndjson'))
      const spaces = (async () => {
        const read: Space[] = []
        for (const [first, last, offset, length] of entries) {
          if (last - first + 1 > CROWDED_PATHS) read.push({ rings: JSON.parse(await data.slice(offset, offset + length).text()).rings })
        }
        return crowdedSpaces(read)
      })()
      crowded = { of: entries, spaces }
      spaces.catch(() => { crowded = null })
    }
    return crowded.spaces
  }

  return { spacesFor, crowdedNear }
}

export const spaceReader = (dir: string) => spaceStore(dir).spacesFor

export const { spacesFor, crowdedNear } = spaceStore(GRAPH_DIR)
