/**
 * Build road_beds: the stretches of major roads on the ground whose
 * carriageway the terrain does not hold level (see src/lib/road-beds/beds.ts),
 * solved from OSM and Mapterhorn terrain.
 *
 *   bun run import/generate-road-beds.ts                  the REGIONS areas
 *   bun run import/generate-road-beds.ts --bbox w,s,e,n   one area
 *
 * Built cell by cell (--cell degrees), each replacing the beds of every road
 * crossing it, so a run can be stopped and started again. GENERATOR_WORKERS
 * cells are worked out at once and stored in the cells' order; cells holding
 * neither a road nor a bed are passed over.
 */
import postgres from 'postgres'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import { resolveRegions, type Bbox } from '../src/config/regions'
import { occupiedCells, parseBbox, regionAreas } from '../src/lib/bridge-decks/areas'
import { Dem, DEM_TILES, demConfigured } from '../src/lib/bridge-decks/dem'
import { mercator, unprojected, type Point } from '../src/lib/bridge-mesh/decks'
import { generatorWorkers, pooled } from '../src/lib/ordered-pool'
import { beds, type BedRoad } from '../src/lib/road-beds/beds'
import { overhead, type Above } from '../src/lib/road-beds/overhead'
import { nodeHeights } from './bridge-deck-cells'

/**
 * Roads wide enough that a lean across them shows, at their widths per lane in
 * metres. Not their ramps: narrow, and squeezed in beside paths and walls a
 * fill would lift.
 */
const LANE: Record<string, number> = { motorway: 3.65, trunk: 3.5, primary: 3.3 }

type Sql = postgres.Sql
type Row = { id: string; highway: string; road: string; width: string | null; lanes: string | null; layer: string | null; covered: boolean; coords: number[][] }

/** Metres of shoulder each side of a carriageway's lanes. */
const SHOULDER = 1

/** Metres from a road's centreline to its carriageway's edge: tagged, else its lanes at their class's width and a shoulder. */
export function halfWidth(r: Pick<Row, 'highway' | 'width' | 'lanes'>): number {
  const tagged = Number.parseFloat(r.width ?? '')
  if (tagged >= 3 && tagged <= 60) return tagged / 2
  const lanes = Number.parseInt(r.lanes ?? '') || 2
  return (lanes * (LANE[r.highway] ?? 3.3)) / 2 + SHOULDER
}

const layerOf = (r: Pick<Row, 'layer'>) => Number.parseInt(r.layer ?? '') || 0
const key = (c: number[]) => c.join(',')

/** Ways of one road joined end to end, each road's ways in order along it. */
export function roadsOf<T extends Pick<Row, 'road' | 'coords'>>(ways: T[]): T[][] {
  const starting = new Map<string, T[]>()
  for (const w of ways) starting.set(key(w.coords[0]), [...(starting.get(key(w.coords[0])) ?? []), w])
  const next = (w: T) => (starting.get(key(w.coords[w.coords.length - 1])) ?? []).find(o => o !== w && o.road === w.road)
  const followed = new Set(ways.map(next).filter(Boolean))
  const used = new Set<T>()
  const out: T[][] = []
  for (const w of [...ways.filter(w => !followed.has(w)), ...ways]) {
    if (used.has(w)) continue
    const road: T[] = []
    for (let c: T | undefined = w; c && !used.has(c); c = next(c)) {
      used.add(c)
      road.push(c)
    }
    out.push(road)
  }
  return out
}

/** Metres past a higher way's own half width that a road's terrain is still that way's: a map's terrain tiles blur a deck the lidar took for ground this far past its edge. */
const UNDER_REACH = 5

/** Beds per INSERT. */
const INSERT_BATCH = 500

/** The ways beds are built for. Names the highway tag so the index over highway lines serves it. */
const isRoad = (sql: Sql) => sql`
  osm_type = 'W' AND geom_type = 'line' AND tags ? 'highway' AND tags->>'highway' = ANY(${Object.keys(LANE)})
  AND COALESCE(tags->>'bridge', 'no') = 'no' AND COALESCE(tags->>'tunnel', 'no') = 'no'`

// In a fixed order: ways join into roads in the order read, so the planner's choice of scan would change the beds.
const roadRows = (sql: Sql, where: postgres.PendingQuery<postgres.Row[]>) => sql<Row[]>`
  SELECT osm_id::text AS id, tags->>'highway' AS highway,
         tags->>'highway' || '/' || COALESCE(tags->>'ref', tags->>'name', '') || '/' || COALESCE(tags->>'oneway', '') AS road,
         COALESCE(tags->>'width:carriageway', tags->>'width') AS width, tags->>'lanes' AS lanes, tags->>'layer' AS layer,
         COALESCE(tags->>'covered', 'no') NOT IN ('no') AS covered, ST_AsGeoJSON(geom)::json->'coordinates' AS coords
  FROM geo_places
  WHERE ${where} AND ${isRoad(sql)}
  ORDER BY osm_id`

type StoredBed = { id: string; way: number; half: number; floor: number[]; level: boolean; line: string }
/** What a cell's build stores: the beds of the roads crossing it, and those roads' ways, whose old beds they replace. */
type CellBeds = { ways: string[]; beds: StoredBed[] }

const envelope = (sql: Sql, [w, s, e, n]: Bbox) => sql`ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`

/** The beds of every road crossing one cell. */
export async function bedsIn(sql: Sql, dem: Dem, cell: Bbox): Promise<CellBeds> {
  const box = envelope(sql, cell)
  const rows = await roadRows(sql, sql`geom && ${box}`)
  if (!rows.length) return { ways: [], beds: [] }
  // The ways joining each end, so a road's beds run on the same whichever cell builds them.
  const ends = rows.flatMap(r => [r.coords[0], r.coords[r.coords.length - 1]])
  const beyond = await roadRows(sql, sql`geom && ST_Expand(${box}, 0.005) AND ST_Intersects(geom, ST_SetSRID(ST_Collect(ARRAY(
    SELECT ST_MakePoint(x, y) FROM unnest(${ends.map(c => c[0])}::float8[], ${ends.map(c => c[1])}::float8[]) AS t(x, y))), 4326))`)
  const ways = [...new Map([...rows, ...beyond].map(r => [r.id, r])).values()]
  // Every way above one of them: a road's terrain beneath one is the structure's, not its own.
  const above: Above[] = (await sql<Row[]>`
    SELECT osm_id::text AS id, tags->>'highway' AS highway, tags->>'width' AS width, tags->>'lanes' AS lanes, tags->>'layer' AS layer,
           ST_AsGeoJSON(geom)::json->'coordinates' AS coords
    FROM geo_places
    WHERE osm_type = 'W' AND geom_type = 'line' AND geom && ST_Expand(${box}, 0.005) AND tags ? 'highway'
      AND COALESCE(tags->>'tunnel', 'no') = 'no' AND (COALESCE(tags->>'layer', '0') <> '0' OR COALESCE(tags->>'bridge', 'no') <> 'no')
      AND GeometryType(geom) = 'LINESTRING'`).map(r => ({ layer: Math.max(1, layerOf(r)), half: halfWidth(r), points: r.coords.map(c => mercator(c)) }))
  const beneath = overhead(above, UNDER_REACH)
  const pins = await nodeHeights(sql, ways.map(r => r.id))
  const built = new Map(rows.map(r => [r.id, r]))
  const roads: BedRoad[] = roadsOf(ways).map(road => ({
    ways: road.map(r => {
      const own = layerOf(r)
      return {
        id: Number(r.id),
        points: r.coords.map(c => mercator(c)),
        half: halfWidth(r),
        pins: r.coords.map(c => pins.get(key(c)) ?? null),
        under: r.covered || ((p: Point) => beneath(p, own)),
      }
    }),
  }))
  await dem.load(roads.flatMap(r => r.ways.flatMap(w => w.points)))
  const at = (p: Point) => {
    const h = dem.at(p)
    return Number.isFinite(h) ? h : null
  }
  const counts = new Map<number, number>()
  const found: StoredBed[] = roads.flatMap(r => beds(r, at)).filter(b => built.has(String(b.way))).map(b => {
    const k = counts.get(b.way) ?? 0
    counts.set(b.way, k + 1)
    const half = halfWidth(built.get(String(b.way))!)
    return { id: `bed:${b.way}:${k}`, way: b.way, half, floor: b.floor, level: b.level, line: `LINESTRING(${b.points.map(p => unprojected(p).join(' ')).join(',')})` }
  })
  return { ways: rows.map(r => r.id), beds: found }
}

/** Swaps a cell's beds in for those its roads and its box held. */
export async function storeBeds(sql: Sql, cell: Bbox, { ways, beds }: CellBeds): Promise<void> {
  await sql.begin(async rawTx => {
    const tx = rawTx as unknown as Sql
    if (ways.length) await tx`DELETE FROM road_beds WHERE way = ANY(${ways}::bigint[])`
    // Beds in the cell of a way now a bridge, tunnel or gone go too.
    await tx`DELETE FROM road_beds WHERE geom && ${envelope(tx, cell)}`
    for (let i = 0; i < beds.length; i += INSERT_BATCH)
      await tx`
        INSERT INTO road_beds (id, way, half, floor, level, geom)
        SELECT r.id, r.way, r.half, r.floor, r.level, ST_GeomFromText(r.line, 4326)
        FROM jsonb_to_recordset(${tx.json(beds.slice(i, i + INSERT_BATCH))}::jsonb) AS r(id text, way bigint, half real, floor real[], level boolean, line text)`
  })
}

/**
 * Rebuilds every `size`-degree cell of `area` that holds a road or a bed,
 * `workers` worked out at once. Returns the beds stored.
 */
export async function buildArea(sql: Sql, dem: () => Dem, workers: number, area: Bbox, size: number, started = Date.now()): Promise<number> {
  const [w, s, e, n] = area
  const box = envelope(sql, area)
  const found = await occupiedCells(
    sql,
    sql`SELECT geom FROM geo_places WHERE geom && ${box} AND ${isRoad(sql)} UNION ALL SELECT geom FROM road_beds WHERE geom && ${box}`,
    { origin: [w, s], size, from: [0, 0], to: [Math.ceil((e - w) / size) - 1, Math.ceil((n - s) / size) - 1] },
  )
  const cells = found.map(([i, j]): Bbox => [w + i * size, s + j * size, Math.min(e, w + (i + 1) * size), Math.min(n, s + (j + 1) * size)])
  let [done, total] = [0, 0]
  // Terrain read afresh per cell: only the tiles under a cell's vertices are loaded, and a sample
  // on any other reads as unknown, which a tile kept from an earlier cell would give a height.
  await pooled(cells, workers, cell => bedsIn(sql, dem(), cell), async (built, cell) => {
    await storeBeds(sql, cell, built)
    done++
    total += built.beds.length
    if (built.beds.length) console.log(`[${done}/${cells.length}] cell ${cell[0].toFixed(2)},${cell[1].toFixed(2)}: ${built.beds.length} beds (${Math.round((Date.now() - started) / 1000)} s)`)
  })
  return total
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const bbox = argValue(args, 'bbox')
  const cell = Number(argValue(args, 'cell') ?? 0.25)
  if (!(cell > 0)) throw new Error(`--cell must be a positive number of degrees, got ${argValue(args, 'cell')}`)
  if (!demConfigured(DEM_TILES)) throw new Error(`BRIDGE_DECKS_DEM_TILES is "${DEM_TILES}": road beds need a terrain source`)
  const workers = generatorWorkers()
  const areas = bbox ? [parseBbox(bbox)] : regionAreas(await resolveRegions())
  const sql = postgres(dbUrl, { onnotice, max: workers + 1, max_lifetime: null })
  const started = Date.now()
  let total = 0
  for (const area of areas) total += await buildArea(sql, () => new Dem(), workers, area, cell, started)
  console.log(`Road beds: ${total} in ${((Date.now() - started) / 1000).toFixed(1)} s`)
  await sql.end()
}
