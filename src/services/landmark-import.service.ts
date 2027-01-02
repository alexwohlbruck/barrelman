/**
 * Import 3D landmarks from datasets published in the Open Landmarks release
 * format (https://github.com/benjamintd/open-landmarks).
 *
 * Every source is read the same way, so adding one is a config entry:
 *
 *   openlandmarks  Open Landmarks itself.
 *   barrelman      Barrelman's own models, built in their own repo
 *                  (https://github.com/alexwohlbruck/landmarks) and published
 *                  to GitHub Pages in the same format.
 *
 * Each source publishes immutable releases: a small channel pointer names the
 * current release, whose catalogue links one JSON file holding every model's
 * metadata, and each model is a content-addressed GLB. That shape makes an
 * import cheap to repeat:
 *
 *   1. fetch the pointer (a few hundred bytes); if its release is the one
 *      already imported, stop: the common case costs one request;
 *   2. fetch the catalogue and its asset list (two requests, whatever the
 *      dataset's size);
 *   3. download only GLBs whose sha256 is not already in the cache, gzipped,
 *      verified against the published hash before use;
 *   4. replace this source's rows in one transaction, so tiles never see a
 *      half-imported release.
 *
 * Then, once for all sources, conflicts between them are resolved and the
 * served-file lookup and the cache are brought up to date.
 *
 * The model frame is ours (X east, Y up, Z south, metres, ground at Y=0,
 * WGS84 anchor) with the heading already baked in, so a placement is the
 * anchor with bearing 0 and scale 1, plus an elevation. Elevation is the one
 * part of a placement a release sends beside the model instead of baking it
 * (see `LandmarkAsset.elevation`).
 *
 * Licensing travels with each model: the artistic licence of the model, and
 * ODbL for the OSM-derived placement, credited through the per-model
 * attribution string the tiles already carry.
 */
import { join, resolve } from 'path'
import { mkdir, readdir, rename, unlink } from 'fs/promises'
import { connection as sql } from '../db'
import { envNumber, envRaw, envString } from '../config/env'
import { landmarkCacheAvailable } from '../lib/landmark-cache'
import { readSurveyed, type Surveyed } from '../lib/bridge-decks/surveyed'
import {
  ensureLandmarksSchema,
  glbBounds,
  LANDMARK_SOURCE_IDS,
  modelFileName,
  refreshModelFiles,
  resolveLandmarkConflicts,
  type LandmarkSourceId,
} from './landmarks.service'

export const LANDMARK_AXES = 'X east / Y up / Z south'

const SLUG_RE = /^[a-z0-9]+(-[a-z0-9]+)*$/
const SHA_RE = /^[0-9a-f]{64}$/
const WIKIDATA_RE = /^Q\d+$/
const OSM_TYPES = new Set(['node', 'way', 'relation'])
/**
 * The most a placement may be raised or sunk, in metres; the landmarks repo
 * refuses more. Larger means a broken record, which is skipped rather than
 * drawn hundreds of metres off the ground.
 */
export const MAX_LANDMARK_ELEVATION_M = 200

export type LandmarkSource = {
  /** Written to the `origin` column and sent as the tile feature's `source`. */
  id: LandmarkSourceId
  /** For logs. */
  name: string
  /** The variable that sets `base`, for log lines that tell an operator what to change. */
  urlEnv: string
  /**
   * Dataset origin: an http(s) URL, or a local directory holding a built
   * release. Null when the source is switched off.
   */
  base: string | null
  channel: 'latest' | 'preview'
  /** Prepended to the dataset's ids, so two sources' ids cannot collide. */
  idPrefix: string
  /** Used where an asset does not state its own. */
  license: string
  author: string
  attribution: string | null
}

/** A configured URL, with `off` meaning switched off and a trailing slash dropped. */
function sourceBase(name: string, fallback: string): string | null {
  const url = envString<string>(name, fallback)
  if (url === 'off') return null
  return /^https?:\/\//.test(url) ? url.replace(/\/+$/, '') : resolve(url)
}

/**
 * Every source, in a fixed order. A source switched off is still listed, so
 * the import can clear the rows it left behind.
 */
export function landmarkSources(): LandmarkSource[] {
  return [
    {
      id: 'openlandmarks',
      name: 'Open Landmarks',
      urlEnv: 'OPEN_LANDMARKS_URL',
      base: sourceBase('OPEN_LANDMARKS_URL', 'https://open-landmarks.benmaps.fr'),
      channel: envString('OPEN_LANDMARKS_CHANNEL', 'latest', ['latest', 'preview'] as const),
      idPrefix: 'ol-',
      license: 'CC-BY-4.0',
      author: 'Open Landmarks contributors',
      attribution: 'Open Landmarks; © OpenStreetMap contributors',
    },
    {
      id: 'barrelman',
      name: 'Barrelman landmarks',
      urlEnv: 'BARRELMAN_LANDMARKS_URL',
      base: sourceBase('BARRELMAN_LANDMARKS_URL', 'https://alexwohlbruck.github.io/landmarks'),
      channel: 'latest',
      // Unprefixed: these ids are the ones the bundled catalog used, so a
      // placement keeps its id, and its tile feature id, across the move.
      idPrefix: '',
      license: 'CC0-1.0',
      author: 'Barrelman',
      // CC0 models need no credit; the map credits OpenStreetMap already.
      attribution: null,
    },
  ]
}

export function landmarkImportConfig() {
  return {
    cacheDir: resolve(envString('LANDMARKS_CACHE_DIR', './data/landmarks')),
    concurrency: Math.max(1, envNumber('LANDMARKS_CONCURRENCY', 4)),
  }
}

type Lod = { url: string; bytes: number; sha256: string; gzip?: { url: string; bytes: number; sha256: string } }
type OsmRef = { type: string; id: number }

/** The parts of an Open Landmarks asset record the import reads. */
export type LandmarkAsset = {
  id: string
  name: string
  anchor: [number, number]
  heading: number
  axes: string
  minZoom?: number
  detailZoom?: number
  lods: { low: Lod; detail?: Lod }
  osm?: OsmRef | null
  additionalOsm?: OsmRef[]
  entranceLights?: number[][]
  /** Not in Open Landmarks' schema; the Barrelman dataset sends it. */
  wikidata?: string
  /**
   * Not in Open Landmarks' schema; the Barrelman dataset sends it where it
   * isn't 0. Metres the model is raised (positive) or sunk (negative) from
   * where a client grounds it on its terrain. Not baked into the geometry:
   * a client grounds a model by its lowest vertices, which would pull a
   * baked lift back down. Absent means 0.
   */
  elevation?: number
  /**
   * Not in Open Landmarks' schema; the Barrelman dataset sends it where the
   * terrain has a hole under the landmark that is not there, its survey
   * having caught the site still dug out. Absent means the ground is right.
   */
  fillHoles?: boolean
  attribution?: string
  authors?: string[]
  artisticLicense?: string
  metadata?: string
  /**
   * Not in Open Landmarks' schema; the Barrelman dataset sends it for a bridge
   * whose roadways were surveyed. The file is described in
   * src/lib/bridge-decks/surveyed.ts.
   */
  roadways?: { url: string; bytes: number; sha256: string }
  /**
   * Not in Open Landmarks' schema; the Barrelman dataset sends it for a
   * landmark that goes below the ground. `outline` is the ground to leave out:
   * rings of [x, z] metres in model axes, a ring inside another being a hole
   * in it. `below` is the model to draw while it is left out.
   */
  opening?: { outline: [number, number][][]; below?: Lod }
}

/** One landmark ready to write: the placement and its one or two models. */
export type LandmarkRow = {
  id: string
  sourceId: string
  name: string
  lng: number
  lat: number
  /** Metres; see `LandmarkAsset.elevation`. */
  elevation: number
  fillHoles: boolean
  minZoom: number
  detailZoom: number | null
  replaces: string[]
  wikidata: string | null
  entrances: number[][] | null
  license: string
  author: string
  attribution: string | null
  metadata: string | null
  roadways: LandmarkAsset['roadways'] | null
  low: { modelId: string; lod: Lod }
  detail: { modelId: string; lod: Lod } | null
  /** Where a client may open its ground, as the tile sends it. */
  opening: string | null
  below: { modelId: string; lod: Lod } | null
}

/** Most rings and points of an opening, and metres from the anchor. */
const MAX_OPENING = { rings: 64, points: 2048, reach: 2000 }

/**
 * An opening's outline as the tile sends it, `x z x z …;x z …` with rings
 * parted by `;`, to the centimetre. Null for one that is not sound: the
 * landmark is then drawn on closed ground, as by a client without openings.
 */
export function openingText(outline: unknown): string | null {
  if (!Array.isArray(outline) || !outline.length || outline.length > MAX_OPENING.rings) return null
  const sound = (p: unknown) => Array.isArray(p) && p.length === 2 && p.every((v) => Number.isFinite(v) && Math.abs(v) <= MAX_OPENING.reach)
  if (!outline.every((r) => Array.isArray(r) && r.length >= 3 && r.every(sound))) return null
  if (outline.flat().length > MAX_OPENING.points) return null
  return outline.map((r: number[][]) => r.flat().map((v) => String(Math.round(v * 100) / 100 || 0)).join(' ')).join(';')
}

/** Every model a row draws. */
const modelsOf = (r: LandmarkRow) => [r.low, r.detail, r.below].filter((m) => m !== null)

/**
 * Check one asset and turn it into a row for `source`, or say why it was
 * skipped. Pure, so the contract with the upstream schema is tested without a
 * network.
 */
export function landmarkRow(source: LandmarkSource, asset: LandmarkAsset): LandmarkRow | { skip: string } {
  const id = asset?.id
  if (typeof id !== 'string' || !SLUG_RE.test(id)) return { skip: `bad id ${JSON.stringify(id)}` }
  if (asset.axes !== LANDMARK_AXES) return { skip: `${id}: unsupported axes "${asset.axes}"` }
  // A non-zero heading would mean the geometry is no longer baked, which this
  // import does not handle; better to skip than to draw it turned.
  if (asset.heading !== 0) return { skip: `${id}: heading ${asset.heading} is not baked` }
  const [lng, lat] = asset.anchor ?? []
  if (!(Math.abs(lng) <= 180 && Math.abs(lat) <= 85)) return { skip: `${id}: anchor out of range` }
  const elevation = asset.elevation ?? 0
  if (!(typeof elevation === 'number' && Math.abs(elevation) <= MAX_LANDMARK_ELEVATION_M))
    return { skip: `${id}: elevation ${JSON.stringify(asset.elevation)} is not within ±${MAX_LANDMARK_ELEVATION_M} m` }
  const lodOk = (lod?: Lod) => !!lod && SHA_RE.test(lod.sha256) && lod.url?.startsWith('/') && lod.bytes > 0
  if (!lodOk(asset.lods?.low)) return { skip: `${id}: no usable low LOD` }
  const detail = lodOk(asset.lods.detail) ? asset.lods.detail! : null
  const opening = openingText(asset.opening?.outline)
  const below = opening && lodOk(asset.opening?.below) ? asset.opening!.below! : null

  const replaces = [asset.osm, ...(asset.additionalOsm ?? [])]
    .filter((r): r is OsmRef => !!r && OSM_TYPES.has(r.type) && Number.isInteger(r.id))
    .map((r) => `${r.type}/${r.id}`)
  const entrances = (asset.entranceLights ?? []).filter(
    (p) => Array.isArray(p) && p.length === 3 && p.every(Number.isFinite),
  )
  const ours = `${source.idPrefix}${id}`
  return {
    id: ours,
    sourceId: id,
    name: asset.name || id,
    lng,
    lat,
    elevation,
    fillHoles: asset.fillHoles === true,
    minZoom: asset.minZoom ?? 15,
    detailZoom: detail ? (asset.detailZoom ?? 17) : null,
    replaces,
    wikidata: typeof asset.wikidata === 'string' && WIKIDATA_RE.test(asset.wikidata) ? asset.wikidata : null,
    entrances: entrances.length ? entrances : null,
    license: asset.artisticLicense || source.license,
    author: (asset.authors ?? []).join(', ') || source.author,
    attribution: asset.attribution || source.attribution,
    metadata: asset.metadata ?? null,
    roadways: asset.roadways && SHA_RE.test(asset.roadways.sha256) && asset.roadways.url?.startsWith('/') ? asset.roadways : null,
    low: { modelId: `${ours}-low`, lod: asset.lods.low },
    detail: detail ? { modelId: `${ours}-detail`, lod: detail } : null,
    opening,
    below: below ? { modelId: `${ours}-below`, lod: below } : null,
  }
}

type Log = (line: string) => void

const isRemote = (base: string) => /^https?:\/\//.test(base)

/** Tries for one file before the import gives up on its source. */
export const FETCH_ATTEMPTS = 6
/** The longest pause a server may ask for. Past this the next scheduled import is the better retry. */
export const MAX_RETRY_AFTER_MS = 120_000

/** An answer worth asking for again: the server is overloaded or restarting, not refusing. */
const isTransient = (status: number) => status === 408 || status === 425 || status === 429 || status >= 500

/** Milliseconds a Retry-After header asks for, as seconds or as a date; null when absent or unreadable. */
function retryAfterMs(header: string | null): number | null {
  if (!header?.trim()) return null
  const ms = /^\s*\d+\s*$/.test(header) ? Number(header) * 1000 : Date.parse(header) - Date.now()
  return Number.isFinite(ms) ? Math.max(0, ms) : null
}

/**
 * A file from a source: fetched over HTTP, or read from a local release directory.
 *
 * A full import downloads thousands of files, so one 503 from the host must not
 * end it. A transient status, a dropped connection or a timeout is tried again
 * after 1, 2, 4, 8 and 16 seconds, each up to half as long again so parallel
 * downloads don't return together, or after the server's Retry-After when that
 * is longer.
 */
export async function readSource(
  base: string, path: string, timeoutMs: number, sleep: (ms: number) => Promise<unknown> = Bun.sleep,
): Promise<Uint8Array<ArrayBuffer>> {
  if (!isRemote(base)) {
    const file = Bun.file(join(base, path))
    if (!(await file.exists())) throw new Error(`${join(base, path)}: not found`)
    return new Uint8Array(await file.arrayBuffer())
  }
  const url = base + path
  for (let attempt = 1; ; attempt++) {
    let problem: string
    let asked = 0
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) })
      // The body is read in here too: a connection can drop halfway through it.
      if (res.ok) return new Uint8Array(await res.arrayBuffer())
      problem = `HTTP ${res.status}`
      await res.body?.cancel().catch(() => {})
      if (!isTransient(res.status)) throw new PermanentError(`${url}: ${problem}`)
      asked = retryAfterMs(res.headers.get('retry-after')) ?? 0
      if (asked > MAX_RETRY_AFTER_MS)
        throw new PermanentError(`${url}: ${problem}, asked to wait ${Math.round(asked / 1000)} s`)
    } catch (err) {
      if (err instanceof PermanentError) throw err
      problem = err instanceof Error ? err.message : String(err)
    }
    if (attempt >= FETCH_ATTEMPTS) throw new Error(`${url}: ${problem}, after ${attempt} tries`)
    await sleep(Math.max(asked, 1000 * 2 ** (attempt - 1) * (1 + Math.random() / 2)))
  }
}

/** A failed fetch that trying again would not mend. */
class PermanentError extends Error {}

async function getJson<T>(base: string, path: string): Promise<T> {
  return JSON.parse(new TextDecoder().decode(await readSource(base, path, 30_000))) as T
}

/**
 * The GLB for a LOD, from the content-addressed cache or downloaded into it.
 * The gzip file is fetched when offered (a third of the bytes) and the raw
 * GLB is checked against the published sha256 before it is kept, so a
 * truncated or tampered download never reaches a map. Concurrent requests for
 * one hash share a download, so two placements of identical bytes never race
 * on the same temp file.
 */
const inFlight = new Map<string, Promise<{ path: string; bytes: Uint8Array; fetched: boolean }>>()
function cachedGlb(base: string, cacheDir: string, lod: Lod, refetch: boolean) {
  const key = `${cacheDir}/${lod.sha256}`
  const pending = inFlight.get(key)
  // A second caller shares the bytes but did not download them.
  if (pending) return pending.then((r) => ({ ...r, fetched: false }))
  const own = fetchGlb(base, cacheDir, lod, refetch).finally(() => inFlight.delete(key))
  inFlight.set(key, own)
  return own
}

async function fetchGlb(base: string, cacheDir: string, lod: Lod, refetch: boolean) {
  const path = join(cacheDir, `${lod.sha256}.glb`)
  const file = Bun.file(path)
  if (!refetch && (await file.exists())) return { path, bytes: new Uint8Array(await file.arrayBuffer()), fetched: false }

  const gz = lod.gzip?.url
  const body = await readSource(base, gz ?? lod.url, 120_000)
  // `.glb.gz` is a gzip *file*, not a transfer encoding: decompress it here.
  const bytes = gz ? Bun.gunzipSync(body) : body
  const sha = new Bun.CryptoHasher('sha256').update(bytes).digest('hex')
  if (sha !== lod.sha256 || bytes.length !== lod.bytes) throw new Error(`${lod.url}: hash or size mismatch`)
  // Write then rename, so a crash mid-write never leaves a file the cache
  // would trust next time.
  const tmp = `${path}.${process.pid}.tmp`
  await Bun.write(tmp, bytes)
  await rename(tmp, path)
  return { path, bytes, fetched: true }
}

/** A bridge's surveyed roadways, checked against their published hash. */
async function fetchRoadways(base: string, file: NonNullable<LandmarkAsset['roadways']>): Promise<Surveyed[] | { skip: string }> {
  const bytes = await readSource(base, file.url, 30_000)
  if (new Bun.CryptoHasher('sha256').update(bytes).digest('hex') !== file.sha256) throw new Error(`${file.url}: hash mismatch`)
  return readSurveyed(JSON.parse(new TextDecoder().decode(bytes)))
}

/**
 * Replace a source's surveyed roadways, and queue the bridge decks near each
 * one added, changed or withdrawn, so Update Bridge Decks builds them anew.
 * Nothing is queued where no decks are built or no queue is kept.
 */
export async function storeRoadways(tx: typeof sql, origin: string, surveyed: Map<string, Surveyed[]>): Promise<number> {
  const rows = [...surveyed].flatMap(([id, roadways]) => roadways.map((r, position) => ({
    id, position, kind: r.kind, layer: r.layer, ways: `{${r.ways.join(',')}}`, heights: `{${r.line.map(p => p[2]).join(',')}}`,
    line: `SRID=4326;LINESTRING(${r.line.map(p => `${p[0]} ${p[1]}`).join(',')})`,
  })))
  await tx`CREATE TEMP TABLE new_roadways (LIKE landmark_roadways) ON COMMIT DROP`
  for (const r of rows)
    await tx`INSERT INTO new_roadways (landmark_id, position, kind, layer, ways, heights, geom)
      VALUES (${r.id}, ${r.position}, ${r.kind}, ${r.layer}, ${r.ways}::text::bigint[], ${r.heights}::text::real[], ${r.line}::text::geometry)`
  const moved = await tx<{ box: string }[]>`
    WITH old AS (SELECT r.* FROM landmark_roadways r JOIN landmarks l ON l.id = r.landmark_id WHERE l.origin = ${origin})
    SELECT DISTINCT ST_Envelope(ST_Expand(COALESCE(n.geom, o.geom), 0.0005))::text AS box
    FROM old o FULL JOIN new_roadways n USING (landmark_id, position)
    WHERE o.landmark_id IS NULL OR n.landmark_id IS NULL OR (o.kind, o.layer, o.ways, o.heights) IS DISTINCT FROM (n.kind, n.layer, n.ways, n.heights)
      OR NOT ST_OrderingEquals(o.geom, n.geom)`
  await tx`DELETE FROM landmark_roadways r USING landmarks l WHERE l.id = r.landmark_id AND l.origin = ${origin}`
  await tx`INSERT INTO landmark_roadways SELECT * FROM new_roadways`
  if (!moved.length) return 0
  return queueDecks(tx, moved.map(m => m.box))
}

/** Queue the bridge decks in these boxes, marked as a landmark import's, and count the boxes not already waiting. */
async function queueDecks(tx: typeof sql, boxes: string[]): Promise<number> {
  const [{ queue }] = await tx`SELECT to_regclass('detail_dirty') IS NOT NULL AND to_regclass('bridge_deck_cells') IS NOT NULL AS queue`
  if (!queue || !boxes.length) return 0
  // Looked up first: even where the column is there, ALTER TABLE waits for every reader of the queue.
  if (!(await marksLandmarks(tx))) await tx`ALTER TABLE detail_dirty ADD COLUMN IF NOT EXISTS landmark boolean NOT NULL DEFAULT false`
  // One already waiting counts as queued now: Update Bridge Decks takes the newest first.
  const queued = await tx`
    WITH again AS (
      UPDATE detail_dirty q SET queued_at = now(), landmark = true FROM unnest(${boxes}::text[]) AS t(box)
      WHERE q.layer = 'bridge_decks' AND q.box ~= t.box::geometry AND q.attempts = 0)
    INSERT INTO detail_dirty (layer, box, landmark)
    SELECT 'bridge_decks', b.box, true FROM unnest(${boxes}::text[]) AS t(box), LATERAL (SELECT t.box::geometry AS box) b
    WHERE EXISTS (SELECT 1 FROM bridge_deck_cells c WHERE c.box && b.box)
      AND NOT EXISTS (SELECT 1 FROM detail_dirty q WHERE q.layer = 'bridge_decks' AND q.box ~= b.box AND q.attempts = 0)`
  return queued.count
}

/** Whether the rebuild queue is there and says which of its entries a landmark import made. */
async function marksLandmarks(db: typeof sql): Promise<boolean> {
  const [{ marks }] = await db`
    SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('detail_dirty') AND attname = 'landmark' AND NOT attisdropped) AS marks`
  return marks
}

/** How many areas of bridge decks landmark imports have queued and no run has rebuilt yet. */
export async function landmarkDecksWaiting(db: typeof sql = sql): Promise<number> {
  if (!(await marksLandmarks(db))) return 0
  return (await db`SELECT count(*)::int AS n FROM detail_dirty WHERE layer = 'bridge_decks' AND landmark`)[0].n
}

/** Note what a source's models stand in for and how far they reach, for `queueModelled` to compare with after the import. */
export async function noteModelled(tx: typeof sql, origin: string): Promise<void> {
  await tx`CREATE TEMP TABLE old_modelled ON COMMIT DROP AS SELECT id, replaces, reach FROM landmarks WHERE origin = ${origin}`
}

/**
 * Queue the decks of each bridge a model was added to, changed on or removed
 * from, surveyed or not: the decks leave out their piers and parapets where a
 * model draws the structure (import/bridge-meshes.ts), and stand them again
 * where none does any more.
 */
export async function queueModelled(tx: typeof sql, origin: string): Promise<number> {
  const [{ decks }] = await tx`SELECT to_regclass('bridge_decks') IS NOT NULL AS decks`
  if (!decks) return 0
  const boxes = await tx<{ box: string }[]>`
    WITH now AS (SELECT id, replaces, reach FROM landmarks WHERE origin = ${origin}),
    moved AS (
      SELECT COALESCE(n.id, o.id) AS id, o.replaces AS old_replaces, o.reach AS old_reach, n.replaces, n.reach
      FROM old_modelled o FULL JOIN now n USING (id)
      WHERE o.id IS NULL OR n.id IS NULL OR o.replaces IS DISTINCT FROM n.replaces OR NOT ST_OrderingEquals(o.reach, n.reach))
    SELECT ST_Envelope(ST_Expand(ST_Collect(ST_Envelope(d.geom)), 0.0005))::text AS box
    FROM moved m
    CROSS JOIN LATERAL (VALUES (m.old_replaces, m.old_reach), (m.replaces, m.reach)) AS v(replaces, reach)
    JOIN bridge_decks d ON d.geom && ST_Transform(v.reach, 4326) AND d.bridge = ANY(v.replaces)
    GROUP BY m.id`
  return queueDecks(tx, [...new Set(boxes.map(b => b.box))])
}

/** Run `fn` over `items`, at most `limit` at a time. */
async function mapLimit<T, R>(items: T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = new Array(items.length)
  let next = 0
  await Promise.all(
    Array.from({ length: Math.min(limit, items.length) }, async () => {
      while (next < items.length) {
        const i = next++
        out[i] = await fn(items[i])
      }
    }),
  )
  return out
}

export type SourceResult = {
  source: LandmarkSourceId
  off: boolean
  release: string | null
  unchanged: boolean
  landmarks: number
  downloaded: number
  skipped: string[]
  error: string | null
}

export type ImportResult = { sources: SourceResult[]; superseded: number; retired: number }

type Mode = { force: boolean; full: boolean; log: Log }

/** Remove every row a source owns, for a source switched off or withdrawn. */
async function clearSource(id: string): Promise<number> {
  return sql.begin(async (rawTx) => {
    const tx = rawTx as unknown as typeof sql
    const gone = await tx`DELETE FROM landmarks WHERE origin = ${id} RETURNING id`
    await tx`
      DELETE FROM landmark_models m WHERE origin = ${id}
        AND NOT EXISTS (SELECT 1 FROM landmarks l WHERE m.id IN (l.model_id, l.detail_model_id, l.below_model_id))`
    await tx`DELETE FROM landmark_sources WHERE source = ${id}`
    return gone.length
  })
}

/** Raise by one when the import takes more from a release than before. */
const READS = 3

/**
 * What is noted of a release once it is in. A server that reads more of it
 * than the one before, or one an older server has written after, takes the
 * same release in once more.
 */
const readMark = (release: string | null) => `${READS}:${release ?? ''}`

/** Bring one source's rows in line with its current release. */
async function importSource(source: LandmarkSource, { force, full, log }: Mode): Promise<SourceResult> {
  const result: SourceResult = {
    source: source.id, off: false, release: null, unchanged: false, landmarks: 0, downloaded: 0, skipped: [], error: null,
  }
  const label = `${source.name} (${source.id})`
  if (!source.base) {
    result.off = true
    const cleared = await clearSource(source.id)
    log(`${label}: off (${source.urlEnv}=off)${cleared ? `, removed its ${cleared} landmarks` : ''}`)
    return result
  }
  const base = source.base
  const { cacheDir, concurrency } = landmarkImportConfig()

  const pointer = await getJson<{ release: string | null; catalogue: string | null }>(base, `/api/v1/${source.channel}.json`)
  result.release = pointer.release
  const [state] = await sql<{ release: string | null; read_mark: string | null }[]>`
    SELECT release, read_mark FROM landmark_sources WHERE source = ${source.id}`
  if (!force && state && state.release === pointer.release && state.read_mark === readMark(pointer.release)) {
    const models = await sql<{ path: string | null; sha256: string }[]>`
      SELECT path, sha256 FROM landmark_models WHERE origin = ${source.id}`
    if (await landmarkCacheAvailable(models, cacheDir)) {
      log(`${label} ${source.channel}: release ${pointer.release} already imported`)
      result.unchanged = true
      return result
    }
    log(`${label}: restoring model cache for release ${pointer.release}`)
  }

  // A channel with nothing published is a real answer, not an error: it
  // empties this source rather than keeping a release the dataset withdrew.
  let assets: LandmarkAsset[] = []
  if (pointer.catalogue) {
    const catalogue = await getJson<{ assets: string }>(base, pointer.catalogue)
    assets = (await getJson<{ assets: LandmarkAsset[] }>(base, catalogue.assets)).assets ?? []
  }
  let rows: LandmarkRow[] = []
  for (const asset of assets) {
    const row = landmarkRow(source, asset)
    if ('skip' in row) result.skipped.push(row.skip)
    else rows.push(row)
  }

  // An id another source already owns stays with it. Rows left by a retired
  // source (the bundled catalog's `catalog`) may be taken over, which is how a
  // placement keeps its id and tile feature id when its source moves.
  const rowOf = new Map<string, string>()
  for (const r of rows) for (const id of [r.id, ...modelsOf(r).map((m) => m.modelId)]) rowOf.set(id, r.id)
  const others = LANDMARK_SOURCE_IDS.filter((id) => id !== source.id)
  const owned = await sql<{ id: string; origin: string }[]>`
    SELECT id, origin FROM landmarks WHERE id = ANY(${rows.map((r) => r.id)}) AND origin = ANY(${others})
    UNION ALL
    SELECT id, origin FROM landmark_models WHERE id = ANY(${[...rowOf.keys()]}) AND origin = ANY(${others})`
  if (owned.length) {
    const taken = new Map(owned.map((o) => [rowOf.get(o.id)!, o.origin]))
    for (const [id, origin] of taken) result.skipped.push(`${id}: id already belongs to ${origin}`)
    rows = rows.filter((r) => !taken.has(r.id))
  }
  log(`${label} ${source.channel}: release ${pointer.release}, ${rows.length} landmarks` +
    (result.skipped.length ? `, ${result.skipped.length} skipped` : ''))

  await mkdir(cacheDir, { recursive: true })
  type Model = { modelId: string; sha256: string; path: string; bytes: number; height: number; radius: number }
  const lods = rows.flatMap(modelsOf)
  const models = new Map<string, Model>()
  await mapLimit(lods, concurrency, async ({ modelId, lod }) => {
    const { path, bytes, fetched } = await cachedGlb(base, cacheDir, lod, full)
    if (fetched) result.downloaded++
    models.set(modelId, { modelId, sha256: lod.sha256, path, bytes: bytes.length, ...glbBounds(bytes) })
  })
  const surveyed = new Map<string, Surveyed[]>()
  await mapLimit(rows.filter((r) => r.roadways), concurrency, async (r) => {
    const read = await fetchRoadways(base, r.roadways!)
    if ('skip' in read) result.skipped.push(`${r.id}: roadways: ${read.skip}`)
    else if (read.length) surveyed.set(r.id, read)
  })
  log(`  ${result.downloaded} model files downloaded, ${models.size - result.downloaded} from cache`)

  await sql.begin(async (rawTx) => {
    // postgres-js types a transaction as not callable as a tagged template,
    // though it is; see boundary-catalog.service.ts.
    const tx = rawTx as unknown as typeof sql
    await noteModelled(tx, source.id)
    for (const r of rows) {
      for (const { modelId } of modelsOf(r)) {
        const m = models.get(modelId)!
        await tx`
          INSERT INTO landmark_models (id, file, path, sha256, bytes, height_m, radius_m, license, author, source, attribution, origin)
          VALUES (${modelId}, ${modelFileName(modelId, m.sha256)}, ${m.path}, ${m.sha256}, ${m.bytes}, ${m.height}, ${m.radius},
                  ${r.license}, ${r.author}, ${r.metadata ? base + r.metadata : null}, ${r.attribution}, ${source.id})
          ON CONFLICT (id) DO UPDATE SET
            file = EXCLUDED.file, path = EXCLUDED.path, sha256 = EXCLUDED.sha256, bytes = EXCLUDED.bytes,
            height_m = EXCLUDED.height_m, radius_m = EXCLUDED.radius_m, license = EXCLUDED.license,
            author = EXCLUDED.author, source = EXCLUDED.source, attribution = EXCLUDED.attribution,
            origin = EXCLUDED.origin, updated_at = now()`
      }
      // The reach covers whichever model is largest, so a tile carries the
      // landmark wherever any of them could be drawn.
      const radius = Math.max(...modelsOf(r).map((m) => models.get(m.modelId)!.radius))
      // Bearing and scale are reset, not left alone: a row taken over from the
      // bundled catalog had its own, and here they are baked in. Elevation is
      // the release's own, 0 when it sends none.
      await tx`
        INSERT INTO landmarks (id, name, model_id, detail_model_id, detail_zoom, geom, reach, bearing, scale, elevation, fill_holes,
                               min_zoom, replaces, wikidata, entrances, opening, below_model_id, source_id, origin)
        SELECT ${r.id}, ${r.name}, ${r.low.modelId}, ${r.detail?.modelId ?? null}, ${r.detailZoom}, p.geom,
               ST_Expand(ST_Transform(p.geom, 3857), ${radius} / cos(radians(${r.lat}))),
               0, 1, ${r.elevation}, ${r.fillHoles}, ${r.minZoom}, ${r.replaces}, ${r.wikidata}, ${r.entrances ? JSON.stringify(r.entrances) : null}::jsonb,
               ${r.opening}, ${r.below?.modelId ?? null}, ${r.sourceId}, ${source.id}
        FROM (SELECT ST_SetSRID(ST_MakePoint(${r.lng}, ${r.lat}), 4326) AS geom) p
        ON CONFLICT (id) DO UPDATE SET
          name = EXCLUDED.name, model_id = EXCLUDED.model_id, detail_model_id = EXCLUDED.detail_model_id,
          detail_zoom = EXCLUDED.detail_zoom, geom = EXCLUDED.geom, reach = EXCLUDED.reach,
          bearing = 0, scale = 1, elevation = EXCLUDED.elevation, fill_holes = EXCLUDED.fill_holes, min_zoom = EXCLUDED.min_zoom, replaces = EXCLUDED.replaces,
          wikidata = EXCLUDED.wikidata, entrances = EXCLUDED.entrances, opening = EXCLUDED.opening,
          below_model_id = EXCLUDED.below_model_id, source_id = EXCLUDED.source_id,
          origin = EXCLUDED.origin, updated_at = now()`
    }
    const queued = await storeRoadways(tx, source.id, surveyed)
    if (surveyed.size || queued) log(`  roadways of ${surveyed.size} bridges, ${queued} areas of bridge decks queued for rebuilding`)
    const keep = rows.map((r) => r.id)
    await tx`DELETE FROM landmarks WHERE origin = ${source.id} AND NOT (id = ANY(${keep}))`
    const modelled = await queueModelled(tx, source.id)
    if (modelled) log(`  ${modelled} areas of bridge decks queued for models added, changed or removed`)
    await tx`
      DELETE FROM landmark_models m
      WHERE origin = ${source.id} AND NOT (id = ANY(${[...models.keys()]}))
        AND NOT EXISTS (SELECT 1 FROM landmarks l WHERE m.id IN (l.model_id, l.detail_model_id, l.below_model_id))`
    await tx`
      INSERT INTO landmark_sources (source, release, read_mark, landmarks, imported_at)
      VALUES (${source.id}, ${pointer.release}, ${readMark(pointer.release)}, ${rows.length}, now())
      ON CONFLICT (source) DO UPDATE SET
        release = EXCLUDED.release, read_mark = EXCLUDED.read_mark, landmarks = EXCLUDED.landmarks, imported_at = now()`
  })
  result.landmarks = rows.length
  return result
}

/**
 * Drop rows whose origin is no source this version knows: the bundled
 * catalog's `catalog` rows that no source took over. Models first lose their
 * placements, then go once nothing points at them.
 */
async function retireUnknownOrigins(): Promise<number> {
  return sql.begin(async (rawTx) => {
    const tx = rawTx as unknown as typeof sql
    const known = [...LANDMARK_SOURCE_IDS]
    const gone = await tx`DELETE FROM landmarks WHERE NOT (origin = ANY(${known})) RETURNING id`
    await tx`
      DELETE FROM landmark_models m WHERE NOT (origin = ANY(${known}))
        AND NOT EXISTS (SELECT 1 FROM landmarks l WHERE m.id IN (l.model_id, l.detail_model_id, l.below_model_id))`
    await tx`DELETE FROM landmark_sources WHERE NOT (source = ANY(${known}))`
    return gone.length
  })
}

let running: Promise<unknown> = Promise.resolve()

/**
 * Bring every source's rows in line with its current release, then resolve
 * conflicts between sources once.
 *
 * Two modes:
 *
 *   update (default) stops after one request per source when its release
 *          hasn't moved, and downloads only model files the cache doesn't
 *          already hold.
 *   full   re-reads every release even when its id hasn't moved, downloads
 *          every model again and re-verifies it against its published hash,
 *          and rewrites every row. For a cache that may be damaged or a
 *          database that may have drifted; it costs every dataset's bytes.
 *
 * `force` alone re-reads unchanged releases but still trusts the cache.
 *
 * One source failing does not stop the others; the import still throws at
 * the end, naming each failure, so a job or a schedule records it.
 * Imports run one at a time in a process, since startup, the schedule and
 * the console can all start one and they share the cache.
 */
export function importLandmarks(
  { force = false, full = false, log = () => {} }: { force?: boolean; full?: boolean; log?: Log } = {},
): Promise<ImportResult> {
  const next = running.then(() => runImport({ force: force || full, full, log }))
  running = next.catch(() => {})
  return next
}

async function runImport(mode: Mode): Promise<ImportResult> {
  await ensureLandmarksSchema()
  if (envRaw('LANDMARKS_DIR'))
    mode.log('LANDMARKS_DIR is no longer read: point BARRELMAN_LANDMARKS_URL at a built release directory instead')
  const sources: SourceResult[] = []
  for (const source of landmarkSources()) {
    try {
      sources.push(await importSource(source, mode))
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err)
      mode.log(`${source.name} (${source.id}): import failed: ${message}`)
      sources.push({
        source: source.id, off: false, release: null, unchanged: false, landmarks: 0, downloaded: 0, skipped: [], error: message,
      })
    }
  }
  const retired = await retireUnknownOrigins()
  if (retired) mode.log(`removed ${retired} landmarks left by a retired source`)
  const { superseded } = await resolveLandmarkConflicts()
  await refreshModelFiles()
  await pruneCache(landmarkImportConfig().cacheDir)
  mode.log(`done; ${superseded} placements superseded by a higher-priority source`)

  const failed = sources.filter((s) => s.error)
  if (failed.length) throw new Error(`landmark import failed for ${failed.map((s) => `${s.source} (${s.error})`).join('; ')}`)
  return { sources, superseded, retired }
}

/**
 * Drop cached GLBs no source's rows point at any more, and stray temp files.
 * Every source shares the cache, so what to keep comes from all of them.
 */
async function pruneCache(dir: string): Promise<void> {
  const rows = await sql<{ sha256: string }[]>`SELECT DISTINCT sha256 FROM landmark_models`
  const keep = new Set(rows.map((r) => `${r.sha256}.glb`))
  for (const name of await readdir(dir).catch(() => [] as string[])) {
    if ((name.endsWith('.glb') && !keep.has(name)) || name.endsWith('.tmp')) await unlink(join(dir, name)).catch(() => {})
  }
}
