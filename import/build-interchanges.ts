/**
 * Build Interchanges: the heights of all roads of an interchange worked out
 * together from a lidar survey, and the terrain round it fitted to them (see
 * src/lib/interchange-heights).
 *
 *   bun run import/build-interchanges.ts --survey file.json   stores a survey and builds it
 *   bun run import/build-interchanges.ts                      builds every stored one again
 *   bun run import/build-interchanges.ts --only id            that one
 *   bun run import/build-interchanges.ts --drop id            takes one out
 *
 * A survey is `{ id, datum, roadways: [{ kind, layer, ways, line }] }`, the
 * landmark datasets' format for roadways, with the roads on the ground too.
 *
 * Decks on an interchange's bridges are then queued for Update Bridge Decks,
 * which holds them to these heights.
 */
import postgres from 'postgres'
import encode from '@jsquash/webp/encode.js'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import { DEM_TILES, demConfigured, fetchTile, type Heights, type TileLoader } from '../src/lib/bridge-decks/dem'
import { readSurveyed, surveyedBounds, type Surveyed } from '../src/lib/bridge-decks/surveyed'
import { interchangeHeights, isPath, takesPart, type LngLat, type RoadWay } from '../src/lib/interchange-heights'
import { between, encodeTerrarium, graded, gradeTerrain, gradedTiles, nodesOf, TILE, toWorld, type World } from '../src/lib/interchange-heights/grade'

type Sql = postgres.Sql
type Json = postgres.JSONValue

/** Zooms of elevation tiles that are fitted: what a map reads close up. Further out a road is finer than the grid. */
export const ZOOMS = [12, 13, 14, 15]
/** The zoom the bare ground is read at. */
const GROUND_ZOOM = 15
/** Metres from a surveyed line within which a place is on it. */
const NAMED = 6
/** The same for a bridge deck built before. */
const DECK = 12
/** Degrees past the survey's box that roads are followed. */
const PAST = 0.003
/** Tiles fetched at once. */
const FETCHES = 8
const SAFE_ID = /^[a-z0-9][a-z0-9-]{0,60}$/

const envelope = (sql: Sql, [w, s, e, n]: readonly number[]) => sql`ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`

/** Keeps a survey, in place of the one of that id. */
export async function storeSurvey(sql: Sql, file: any): Promise<string> {
  if (typeof file?.id !== 'string' || !SAFE_ID.test(file.id)) throw new Error(`a survey needs an id of small letters, digits and dashes, got ${JSON.stringify(file?.id)}`)
  const survey = readSurveyed(file)
  if ('skip' in survey) throw new Error(`survey ${file.id}: ${survey.skip}`)
  if (!survey.length) throw new Error(`survey ${file.id} has no roadways`)
  const all = survey.map(surveyedBounds)
  const box = [0, 1, 2, 3].map((i) => (i < 2 ? Math.min : Math.max)(...all.map((b) => b[i])))
  await sql`
    INSERT INTO interchanges (id, survey, box) VALUES (${file.id}, ${sql.json(survey as unknown as Json)}, ${envelope(sql, box)})
    ON CONFLICT (id) DO UPDATE SET survey = EXCLUDED.survey, box = EXCLUDED.box`
  return file.id
}

/** The height of a line nearest to a place, by way. */
function heightOn(lines: { ways: readonly number[]; line: readonly (readonly number[])[] }[], reach: number) {
  const of = new Map<number, (readonly (readonly number[])[])[]>()
  for (const { ways, line } of lines) for (const way of ways) of.set(way, [...(of.get(way) ?? []), line])
  return (way: number, [lng, lat]: LngLat): number | null => {
    const mx = Math.cos((lat * Math.PI) / 180) * 111_320
    let [best, by]: [number | null, number] = [null, reach]
    for (const line of of.get(way) ?? [])
      for (let i = 1; i < line.length; i++) {
        const [a, b] = [line[i - 1], line[i]]
        const [ax, ay] = [(a[0] - lng) * mx, (a[1] - lat) * 111_132]
        const [dx, dy] = [(b[0] - a[0]) * mx, (b[1] - a[1]) * 111_132]
        const t = Math.min(1, Math.max(0, -(ax * dx + ay * dy) / (dx * dx + dy * dy || 1)))
        const d = Math.hypot(ax + dx * t, ay + dy * t)
        if (d < by) [best, by] = [a[2] + (b[2] - a[2]) * t, d]
      }
    return best
  }
}

/** Elevation tiles kept for one build, read by pixel of the whole world. */
class Ground {
  private tiles = new Map<string, Heights | null>()
  constructor(private load: TileLoader) {}

  async want(zoom: number, places: readonly World[], margin: number) {
    const width = 2 ** zoom * TILE
    const keys = new Set<string>()
    for (const [x, y] of places)
      for (const dx of [-margin, margin]) for (const dy of [-margin, margin]) keys.add(`${zoom}/${Math.floor((x * width + dx) / TILE)}/${Math.floor((y * width + dy) / TILE)}`)
    const missing = [...keys].filter((k) => !this.tiles.has(k))
    for (let i = 0; i < missing.length; i += FETCHES)
      await Promise.all(missing.slice(i, i + FETCHES).map(async (k) => {
        const [z, x, y] = k.split('/').map(Number)
        const tile = await this.load(z, x, y)
        if (tile && tile.size !== TILE) throw new Error(`terrain tile ${k} is ${tile.size} pixels wide, not ${TILE}`)
        this.tiles.set(k, tile)
      }))
  }

  /** One whole tile, fetched if it is not here yet. */
  async tile(zoom: number, x: number, y: number) {
    await this.want(zoom, [[(x + 0.5) / 2 ** zoom, (y + 0.5) / 2 ** zoom]], 0)
    return this.tiles.get(`${zoom}/${x}/${y}`) ?? null
  }

  at(zoom: number) {
    return between((column, row) => {
      const tile = this.tiles.get(`${zoom}/${Math.floor(column / TILE)}/${Math.floor(row / TILE)}`)
      return tile ? tile.data[(row % TILE) * TILE + (column % TILE)] : NaN
    }, zoom)
  }
}

interface Moves { z: number; x: number; y: number; columns: number[]; rows: number[]; metres: number[] }

/** An elevation tile with everything moved in it that any interchange moves, or null where the source has none. */
async function drawTile(terrain: Ground, { z, x, y }: Moves, all: Moves[]): Promise<Uint8Array | null> {
  const plain = await terrain.tile(z, x, y)
  if (!plain) return null
  const moved = new Map<string, number>()
  // Where two overlap the further from the terrain counts: added up they would move it twice.
  for (const { columns, rows, metres } of all)
    metres.forEach((by, i) => {
      const key = `${columns[i]}/${rows[i]}`
      if (Math.abs(by) > Math.abs(moved.get(key) ?? 0)) moved.set(key, by)
    })
  const data = encodeTerrarium(graded({ zoom: z, moved }, x, y, plain.data))
  return new Uint8Array(await encode({ data, width: TILE, height: TILE } as ImageData, { lossless: 1, exact: 1, method: 3 }))
}

/** The tiles an interchange moves, or moved until now, drawn with those `mine` moves in place of what is stored for it. */
async function redrawn(sql: Sql, terrain: Ground, id: string, mine: Moves[]) {
  const key = (m: { z: number; x: number; y: number }) => `${m.z}/${m.x}/${m.y}`
  const before = await sql<Moves[]>`SELECT z, x, y, columns, rows, metres FROM terrain_moves WHERE interchange = ${id}`
  const out: { z: number; x: number; y: number; webp: Uint8Array | null }[] = []
  for (const at of new Map([...before, ...mine].map((m) => [key(m), m])).values()) {
    const others = await sql<Moves[]>`SELECT z, x, y, columns, rows, metres FROM terrain_moves WHERE (z, x, y) = (${at.z}, ${at.x}, ${at.y}) AND interchange <> ${id} ORDER BY interchange`
    const all = [...others, ...mine.filter((m) => key(m) === key(at))]
    out.push({ z: at.z, x: at.x, y: at.y, webp: all.length ? await drawTile(terrain, at, all) : null })
  }
  return out
}

async function storeTiles(sql: Sql, tiles: Awaited<ReturnType<typeof redrawn>>) {
  for (const { z, x, y, webp } of tiles)
    if (webp)
      await sql`INSERT INTO terrain_tiles (z, x, y, webp) VALUES (${z}, ${x}, ${y}, ${Buffer.from(webp)})
        ON CONFLICT (z, x, y) DO UPDATE SET webp = EXCLUDED.webp, updated_at = now() WHERE terrain_tiles.webp IS DISTINCT FROM EXCLUDED.webp`
    else await sql`DELETE FROM terrain_tiles WHERE (z, x, y) = (${z}, ${x}, ${y})`
}

/** What a build did. */
export interface Built { roads: number; bridges: number; crossings: number; tiles: number; settled: boolean }

/** Works one stored interchange out and swaps it in. */
export async function buildInterchange(sql: Sql, id: string, load: TileLoader = fetchTile): Promise<Built> {
  const [kept] = await sql<{ survey: Surveyed[]; box: number[] }[]>`
    SELECT survey, ARRAY[ST_XMin(box), ST_YMin(box), ST_XMax(box), ST_YMax(box)]::float8[] AS box FROM interchanges WHERE id = ${id}`
  if (!kept) throw new Error(`no interchange ${id}`)
  const box = envelope(sql, kept.box)
  const rows = await sql<{ id: string; tags: Record<string, string>; line: [number, number][] }[]>`
    SELECT osm_id::text AS id, tags, ST_AsGeoJSON(geom, 7)::json->'coordinates' AS line FROM geo_places
    WHERE osm_type = 'W' AND geom_type = 'line' AND tags ? 'highway' AND GeometryType(geom) = 'LINESTRING' AND geom && ${box}
    ORDER BY osm_id`
  // Ways that share a node have a vertex at the same place, whichever way the import keeps its nodes.
  const nodes = new Map<string, number>()
  const node = (p: readonly number[]) => {
    const key = p.join(',')
    if (!nodes.has(key)) nodes.set(key, nodes.size)
    return nodes.get(key)!
  }
  // Of a way that runs far out of the box only the part near it, with a vertex more at each side.
  const [w, s, e, n] = kept.box
  const inside = ([lng, lat]: LngLat) => lng >= w - PAST && lng <= e + PAST && lat >= s - PAST && lat <= n + PAST
  const ways: RoadWay[] = rows.flatMap((r) => {
    const [first, last] = [r.line.findIndex(inside), r.line.length - 1 - [...r.line].reverse().findIndex(inside)]
    const points = r.line.slice(first < 0 ? 0 : Math.max(0, first - 1), first < 0 ? 2 : last + 2)
    return first < 0 || points.length < 2 ? [] : [{ id: Number(r.id), tags: r.tags, points, nodes: points.map(node) }]
  }).filter(takesPart)
  const [{ decked }] = await sql`SELECT to_regclass('bridge_decks') IS NOT NULL AS decked`
  const decks = decked
    ? await sql<{ ways: string[]; heights: number[]; line: number[][] }[]>`
      SELECT ways::text[] AS ways, heights, ST_AsGeoJSON(geom, 7)::json->'coordinates' AS line FROM bridge_decks WHERE geom && ${box} ORDER BY id`
    : []

  const terrain = new Ground(load)
  const places = ways.flatMap((w) => w.points.map(toWorld))
  await terrain.want(GROUND_ZOOM, places, 2)
  const bare = terrain.at(GROUND_ZOOM)
  // The sea has no tiles in some sources.
  const ground = (p: LngLat) => {
    const h = bare(toWorld(p))
    return Number.isFinite(h) ? h : 0
  }
  const { roads, crossings, settled } = interchangeHeights(ways, {
    ground,
    surveyed: heightOn(kept.survey, NAMED),
    deck: heightOn(decks.map((d) => ({ ways: d.ways.map(Number), line: d.line.map(([lng, lat], i) => [lng, lat, d.heights[i]]) })), DECK),
  })

  const moves: Moves[] = []
  for (const zoom of ZOOMS) {
    await terrain.want(zoom, places, 60)
    const at = terrain.at(zoom)
    const grading = gradeTerrain(roads, (p) => at(p), zoom)
    for (const key of gradedTiles(grading)) {
      const [x, y] = key.split('/').map(Number)
      if (await terrain.tile(zoom, x, y)) moves.push({ z: zoom, x, y, ...nodesOf(grading, x, y) })
    }
  }

  const tiles = await redrawn(sql, terrain, id, moves)
  const tags = new Map(ways.map((w) => [w.id, w.tags]))
  await sql.begin(async (rawTx) => {
    const tx = rawTx as unknown as Sql
    const changed = await tx<{ box: string }[]>`SELECT ST_Expand(geom, 0.0005)::box2d::geometry::text AS box FROM interchange_roads WHERE interchange = ${id} AND bridge`
    await tx`DELETE FROM interchange_roads WHERE interchange = ${id}`
    await tx`DELETE FROM terrain_moves WHERE interchange = ${id}`
    for (const r of roads) {
      const own = tags.get(r.way)!
      const line = `SRID=4326;LINESTRING(${r.points.map(([lng, lat]) => `${lng} ${lat}`).join(',')})`
      await tx`
        INSERT INTO interchange_roads (interchange, way, kind, highway, layer, bridge, lies, half, heights, geom)
        VALUES (${id}, ${r.way}, ${isPath(own) ? 'path' : 'road'}, ${own.highway}, ${r.layer}, ${r.bridge}, ${r.lies}, ${r.half}, ${r.points.map((p) => p[2])}::float8[]::real[], ${line}::text::geometry)`
    }
    for (const m of moves)
      await tx`INSERT INTO terrain_moves (interchange, z, x, y, columns, rows, metres) VALUES (${id}, ${m.z}, ${m.x}, ${m.y}, ${m.columns}, ${m.rows}, ${m.metres}::float8[]::real[])`
    await storeTiles(tx, tiles)
    await tx`UPDATE interchanges SET built_at = now() WHERE id = ${id}`
    await queueDecks(tx, id, changed.map((c) => c.box))
  })
  return { roads: roads.length, bridges: roads.filter((r) => r.bridge).length, crossings: crossings.length, tiles: tiles.length, settled }
}

/** Has the decks on an interchange's bridges, and on those it had, built again where decks have been built. */
async function queueDecks(sql: Sql, id: string, before: string[]) {
  const [{ queue }] = await sql`SELECT to_regclass('detail_dirty') IS NOT NULL AND to_regclass('bridge_deck_cells') IS NOT NULL AS queue`
  if (!queue) return
  await sql`
    INSERT INTO detail_dirty (layer, box)
    SELECT DISTINCT 'bridge_decks', b.box
    FROM (SELECT ST_Envelope(ST_Expand(geom, 0.0005)) AS box FROM interchange_roads WHERE interchange = ${id} AND bridge
          UNION SELECT ST_Envelope(t.box::geometry) FROM unnest(${before}::text[]) AS t(box)) b
    WHERE EXISTS (SELECT 1 FROM bridge_deck_cells c WHERE c.box && b.box)
      AND NOT EXISTS (SELECT 1 FROM detail_dirty q WHERE q.layer = 'bridge_decks' AND q.box ~= b.box AND q.attempts = 0)`
}

/** Takes an interchange out: its roads are on the terrain again and its decks as they would be without it. */
export async function dropInterchange(sql: Sql, id: string, load: TileLoader = fetchTile): Promise<boolean> {
  const tiles = await redrawn(sql, new Ground(load), id, [])
  return sql.begin(async (rawTx) => {
    const tx = rawTx as unknown as Sql
    const boxes = await tx<{ box: string }[]>`SELECT ST_Envelope(ST_Expand(geom, 0.0005))::text AS box FROM interchange_roads WHERE interchange = ${id} AND bridge`
    await storeTiles(tx, tiles)
    const gone = await tx`DELETE FROM interchanges WHERE id = ${id}`
    await queueDecks(tx, id, boxes.map((b) => b.box))
    return gone.count > 0
  })
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  if (!demConfigured(DEM_TILES)) throw new Error(`BRIDGE_DECKS_DEM_TILES is "${DEM_TILES}": interchanges need a terrain source`)
  const sql = postgres(dbUrl, { onnotice, max: 1, max_lifetime: null })
  try {
    const [file, only, drop] = ['survey', 'only', 'drop'].map((name) => argValue(args, name))
    if (drop) console.log((await dropInterchange(sql, drop)) ? `Took out ${drop}` : `No interchange ${drop}`)
    else {
      const ids = file ? [await storeSurvey(sql, await Bun.file(file).json())] : only ? [only] : (await sql<{ id: string }[]>`SELECT id FROM interchanges ORDER BY id`).map((r) => r.id)
      for (const id of ids) {
        const started = performance.now()
        const { roads, bridges, crossings, tiles, settled } = await buildInterchange(sql, id)
        console.log(`${id}: ${roads} roads, ${bridges} on bridges, ${crossings} crossings, ${tiles} terrain tiles${settled ? '' : ', LIMITS NOT ALL MET'} (${((performance.now() - started) / 1000).toFixed(1)} s)`)
      }
    }
  } finally {
    await sql.end()
  }
}
