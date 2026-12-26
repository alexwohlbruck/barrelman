/**
 * Build road_beds: the stretches of major roads on the ground whose
 * carriageway the terrain does not hold level, and of every road, path and
 * railway passing under a bridge (see src/lib/road-beds/beds.ts), solved from
 * OSM and Mapterhorn terrain.
 *
 *   bun run import/generate-road-beds.ts                  the REGIONS areas
 *   bun run import/generate-road-beds.ts --bbox w,s,e,n   one area
 *
 * Built cell by cell (--cell degrees), each replacing the beds of every road
 * crossing it, so a run can be stopped and started again. GENERATOR_WORKERS
 * cells are worked out at once and stored in the cells' order; cells holding
 * no road, bridge or bed are passed over.
 */
import postgres from 'postgres'
import { dbUrl, onnotice } from '../src/db'
import { argValue } from '../src/lib/cli-args'
import { resolveRegions, type Bbox } from '../src/config/regions'
import { occupiedCells, parseBbox, regionAreas } from '../src/lib/bridge-decks/areas'
import { Dem, DEM_TILES, demConfigured } from '../src/lib/bridge-decks/dem'
import { mercator, metresPerUnit, unprojected, type Point } from '../src/lib/bridge-mesh/decks'
import { generatorWorkers, pooled } from '../src/lib/ordered-pool'
import { BED, beds, joined, thinned, type BedRoad } from '../src/lib/road-beds/beds'
import { overhead, type Above } from '../src/lib/road-beds/overhead'
import { nodeHeights } from './bridge-deck-cells'

/**
 * Roads wide enough that a lean across them shows, at their widths per lane in
 * metres. Not their ramps: narrow, and squeezed in beside paths and walls a
 * fill would lift.
 */
const LANE: Record<string, number> = { motorway: 3.65, trunk: 3.5, primary: 3.3 }

/** Half widths in metres of the ways bedded only where they pass under a structure, where OSM gives neither width nor lanes. */
const NARROW_HALF: Record<string, number> = {
  motorway_link: 3.5, trunk_link: 3.5, primary_link: 3.5, secondary: 4.5, secondary_link: 3.5, tertiary: 4.5, tertiary_link: 3.5,
  residential: 4, unclassified: 4, living_street: 3, busway: 4, service: 2.5, road: 3, track: 1.5,
  pedestrian: 2.5, footway: 1.5, cycleway: 1.5, path: 1, bridleway: 1.5,
}
/** Railways bedded under a structure. */
const RAIL = ['rail', 'light_rail', 'subway', 'tram', 'narrow_gauge']
/** Metres from a track's centreline to the edge of what it runs on. */
const TRACK_HALF = 2.2
/** Metres a path's bed runs on past the ground under a structure: it is narrow, and turns off sooner. */
const PATH_RUN = 24
const PATHS = new Set(['pedestrian', 'footway', 'cycleway', 'path', 'bridleway', 'track'])

type Sql = postgres.Sql
type Row = { id: string; highway: string | null; road: string; width: string | null; lanes: string | null; layer: string | null; covered: boolean; bridge: boolean; coords: number[][] }

/** Metres of shoulder each side of a carriageway's lanes. */
const SHOULDER = 1

/** Metres from a road's centreline to its carriageway's edge: tagged, else its lanes at their class's width and a shoulder. */
export function halfWidth(r: Pick<Row, 'highway' | 'width' | 'lanes'>): number {
  const tagged = Number.parseFloat(r.width ?? '')
  if (tagged >= 3 && tagged <= 60) return tagged / 2
  if (!r.highway) return TRACK_HALF
  const lanes = Number.parseInt(r.lanes ?? '')
  if (!lanes && NARROW_HALF[r.highway]) return NARROW_HALF[r.highway]
  return ((lanes || 2) * (LANE[r.highway] ?? 3.3)) / 2 + SHOULDER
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

/** Steepest turn, as a cosine, one way takes into the next of the same road. */
const STRAIGHT_ON = 0.5

/**
 * Ways joined end to end into the longest lines that run straight on, whatever
 * way round OSM draws each: its name and class change at a bridge as often as
 * not. A way joined backwards is given turned round.
 */
export function chainsOf<T extends Pick<Row, 'id' | 'road' | 'coords'>>(ways: T[]): T[][] {
  const at = new Map<string, T[]>()
  for (const w of ways) for (const c of new Set([key(w.coords[0]), key(w.coords[w.coords.length - 1])])) at.set(c, [...(at.get(c) ?? []), w])
  const used = new Set<string>()
  const turned = (w: T): T => ({ ...w, coords: [...w.coords].reverse() })
  const heading = (a: number[], b: number[]) => {
    const [x, y] = [(b[0] - a[0]) * Math.cos((a[1] * Math.PI) / 180), b[1] - a[1]]
    const length = Math.hypot(x, y) || 1
    return [x / length, y / length]
  }
  const next = (w: T): T | undefined => {
    const [before, end] = w.coords.slice(-2)
    const out = heading(before, end)
    let best: { way: T; score: number } | undefined
    for (const o of at.get(key(end)) ?? []) {
      if (used.has(o.id)) continue
      const way = key(o.coords[0]) === key(end) ? o : turned(o)
      const on = heading(way.coords[0], way.coords[1])
      const straight = out[0] * on[0] + out[1] * on[1]
      const score = straight + (o.road === w.road ? 1 : 0)
      if (straight > STRAIGHT_ON && (!best || score > best.score)) best = { way, score }
    }
    return best?.way
  }
  const onward = (from: T) => {
    const line: T[] = []
    for (let w = next(from); w; w = next(w)) {
      used.add(w.id)
      line.push(w)
    }
    return line
  }
  return ways.flatMap(w => {
    if (used.has(w.id)) return []
    used.add(w.id)
    const ahead = onward(w)
    const behind = onward(turned(w))
    return [[...behind.reverse().map(turned), w, ...ahead]]
  })
}

/** Metres past a higher way's own half width that a road's terrain is still that way's: a map's terrain tiles blur a deck the lidar took for ground this far past its edge. */
const UNDER_REACH = 5

/** Metres before a road goes onto a bridge in which it is as high as that bridge: the deck of its sidewalk beside it may start earlier. */
const ONTO = 15

/** Where two segments cross, but not where one only starts or ends on the other. */
function crossing(a: Point, b: Point, c: Point, d: Point): Point | null {
  const [ux, uy, vx, vy] = [b[0] - a[0], b[1] - a[1], d[0] - c[0], d[1] - c[1]]
  const by = ux * vy - uy * vx
  if (!by) return null
  const t = ((c[0] - a[0]) * vy - (c[1] - a[1]) * vx) / by
  const s = ((c[0] - a[0]) * uy - (c[1] - a[1]) * ux) / by
  return t > 1e-6 && t < 1 - 1e-6 && s > 1e-6 && s < 1 - 1e-6 ? [a[0] + ux * t, a[1] + uy * t] : null
}

/**
 * The layer a road is on at a point: its own, but near where it goes onto one
 * of `bridges` that one's, so that nothing beside the bridge counts as over
 * it. Not where a way of `above` crosses the road there: that one is over it.
 */
export function layerNear(lines: Point[][], bridges: Above[], above: Above[]): (p: Point, own: number) => number {
  const nodes = new Set(lines.flat().map(p => p.join()))
  const near = (p: Point, q: Point) => Math.hypot(p[0] - q[0], p[1] - q[1]) * metresPerUnit(p[1]) <= ONTO
  const crossed = (at: Point) => {
    const r = ONTO / metresPerUnit(at[1])
    const close = (a: Point, b: Point) =>
      Math.min(a[0], b[0]) <= at[0] + r && Math.max(a[0], b[0]) >= at[0] - r && Math.min(a[1], b[1]) <= at[1] + r && Math.max(a[1], b[1]) >= at[1] - r
    const segments = (line: Point[]) => line.slice(1).map((b, i) => [line[i], b] as const).filter(([a, b]) => close(a, b))
    const own = lines.flatMap(segments)
    return above.some(({ points }) => segments(points).some(([c, d]) => own.some(([a, b]) => {
      const p = crossing(a, b, c, d)
      return p !== null && near(at, p)
    })))
  }
  const onto = bridges.flatMap(b => [b.points[0], b.points[b.points.length - 1]].filter(p => nodes.has(p.join())).map(p => ({ p, layer: b.layer })))
    .filter(({ p }) => !crossed(p))
  return (at, own) => onto.reduce((layer, { p, layer: up }) => (near(p, at) ? Math.max(layer, up) : layer), own)
}

/** Beds per INSERT. */
const INSERT_BATCH = 500

/** The ways beds are built for. Names the highway tag so the index over highway lines serves it. */
const isRoad = (sql: Sql) => sql`
  osm_type = 'W' AND geom_type = 'line' AND tags ? 'highway' AND tags->>'highway' = ANY(${Object.keys(LANE)})
  AND COALESCE(tags->>'bridge', 'no') = 'no' AND COALESCE(tags->>'tunnel', 'no') = 'no'`

/** The other ways, bedded only where they pass under a structure. */
const isNarrow = (sql: Sql) => sql`
  osm_type = 'W' AND geom_type = 'line' AND GeometryType(geom) = 'LINESTRING'
  AND (tags ? 'highway' AND tags->>'highway' = ANY(${Object.keys(NARROW_HALF)}) OR tags ? 'railway' AND tags->>'railway' = ANY(${RAIL}))
  AND COALESCE(tags->>'bridge', 'no') = 'no' AND COALESCE(tags->>'tunnel', 'no') = 'no'
  AND COALESCE(tags->>'indoor', 'no') = 'no' AND COALESCE(tags->>'area', 'no') = 'no'`

/** Ways held up over what passes beneath: on a bridge, or on a layer above the ground. In the words of geo_places_route_overpass_idx, which serves it. */
const isAbove = (sql: Sql) => sql`
  osm_type = 'W' AND geom_type = 'line' AND GeometryType(geom) = 'LINESTRING'
  AND (tags ? 'highway' OR tags ? 'railway') AND (tags->>'bridge' <> 'no' OR tags->>'layer' = ANY(ARRAY['1','2','3','4','5']))
  AND COALESCE(tags->>'tunnel', 'no') = 'no' AND COALESCE(tags->>'railway', '') NOT IN ('razed', 'proposed', 'construction')`

// In a fixed order: ways join into roads in the order read, so the planner's choice of scan would change the beds.
const wayRows = (sql: Sql, where: postgres.PendingQuery<postgres.Row[]>) => sql<Row[]>`
  SELECT osm_id::text AS id, tags->>'highway' AS highway,
         COALESCE(tags->>'highway', tags->>'railway') || '/' || COALESCE(tags->>'ref', tags->>'name', '') || '/' || COALESCE(tags->>'oneway', '') AS road,
         COALESCE(tags->>'width:carriageway', tags->>'width') AS width, tags->>'lanes' AS lanes, tags->>'layer' AS layer,
         COALESCE(tags->>'covered', 'no') NOT IN ('no') AS covered,
         COALESCE(tags->>'bridge', 'no') <> 'no' AND COALESCE(tags->>'highway', '') <> 'steps' AS bridge, ST_AsGeoJSON(geom)::json->'coordinates' AS coords
  FROM geo_places
  WHERE ${where}
  ORDER BY osm_id`

type StoredBed = { id: string; way: number; half: number; floor: number[]; level: boolean; narrow: boolean; line: string }
/** What a cell's build stores: the beds of the roads crossing it, and those roads' ways, whose old beds they replace. */
type CellBeds = { ways: string[]; beds: StoredBed[] }

const envelope = (sql: Sql, [w, s, e, n]: Bbox) => sql`ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`

/** The beds of every road crossing one cell. */
export async function bedsIn(sql: Sql, dem: Dem, cell: Bbox): Promise<CellBeds> {
  const box = envelope(sql, cell)
  const rows = await wayRows(sql, sql`geom && ${box} AND ${isRoad(sql)}`)
  // The ways joining each end, so a road's beds run on the same whichever cell builds them.
  const joining = (of: Row[], kind: postgres.PendingQuery<postgres.Row[]>) => {
    const ends = of.flatMap(r => [r.coords[0], r.coords[r.coords.length - 1]])
    return wayRows(sql, sql`osm_id = ANY(ARRAY(
      SELECT DISTINCT o.osm_id FROM unnest(${ends.map(c => c[0])}::float8[], ${ends.map(c => c[1])}::float8[]) AS t(x, y)
      JOIN geo_places o ON o.geom && ST_SetSRID(ST_MakePoint(x, y), 4326) AND ST_Intersects(o.geom, ST_SetSRID(ST_MakePoint(x, y), 4326))
      WHERE o.osm_type = 'W' AND o.geom_type = 'line')) AND geom && ST_Expand(${box}, 0.01) AND ${kind}`)
  }
  const distinct = (...lists: Row[][]) => [...new Map(lists.flat().map(r => [r.id, r])).values()]
  const major = rows.length ? distinct(rows, await joining(rows, isRoad(sql))) : []
  // Every way above one of them: a road's terrain beneath one is the structure's, not its own.
  const overheads = await wayRows(sql, sql`geom && ST_Expand(${box}, 0.005) AND ${isAbove(sql)}`)
  // The others that pass under one of those, and what they run on into either side.
  let narrow: Row[] = overheads.length
    ? await wayRows(sql, sql`${isNarrow(sql)} AND osm_id = ANY(ARRAY(
        SELECT DISTINCT w.osm_id FROM (SELECT geom AS deck FROM geo_places WHERE geom && ST_Expand(${box}, 0.005) AND ${isAbove(sql)}) a
        JOIN geo_places w ON w.geom && a.deck AND ST_Crosses(w.geom, a.deck) WHERE w.osm_type = 'W' AND w.geom_type = 'line'))`)
    : []
  for (let hop = 0; hop < 2 && narrow.length; hop++) narrow = distinct(narrow, await joining(narrow, isNarrow(sql)))
  narrow.sort((a, b) => Number(a.id) - Number(b.id))
  if (!rows.length && !narrow.length) return { ways: [], beds: [] }
  const ways = [...major, ...narrow]
  const above: Above[] = overheads.map(r => ({ layer: Math.max(1, layerOf(r)), half: halfWidth(r), points: r.coords.map(c => mercator(c)) }))
  const beneath = overhead(above, UNDER_REACH)
  const pins = await nodeHeights(sql, ways.map(r => r.id))
  const [w, south, e, n] = cell
  // As `geom && cell` takes them: a way's box against the cell's.
  const inCell = (r: Row) => {
    const [xs, ys] = [r.coords.map(c => c[0]), r.coords.map(c => c[1])]
    return Math.min(...xs) <= e && Math.max(...xs) >= w && Math.min(...ys) <= n && Math.max(...ys) >= south
  }
  const built = new Map([...rows, ...narrow.filter(inCell)].map(r => [r.id, r]))
  const small = new Set(narrow.map(r => r.id))
  // The bridges a road can go onto end where it does. Not stairs: they start on the ground, often beneath the bridge they lead up to.
  const landing = new Map<string, Above[]>()
  for (const [i, a] of above.entries()) if (overheads[i].bridge) for (const p of [a.points[0], a.points[a.points.length - 1]]) landing.set(p.join(), [...(landing.get(p.join()) ?? []), a])
  const roads: BedRoad[] = [...roadsOf(major), ...chainsOf(narrow)].map(road => {
    const lines = road.map(r => r.coords.map(c => mercator(c)))
    const near = layerNear(lines, lines.flat().flatMap(p => landing.get(p.join()) ?? []), above)
    return { ways: road.map((r, i) => {
      const own = layerOf(r)
      return {
        id: Number(r.id),
        points: lines[i],
        half: halfWidth(r),
        pins: r.coords.map(c => pins.get(key(c)) ?? null),
        under: r.covered || ((p: Point) => beneath(p, near(p, own))),
        run: PATHS.has(r.highway ?? '') ? PATH_RUN : BED.run,
        narrow: small.has(r.id),
      }
    }) }
  })
  await dem.load(roads.flatMap(r => r.ways.flatMap(w => w.points)))
  const at = (p: Point) => {
    const h = dem.at(p)
    return Number.isFinite(h) ? h : null
  }
  const counts = new Map<number, number>()
  const found: StoredBed[] = joined(roads, at).flatMap(r => beds(r, at)).filter(b => built.has(String(b.way))).map(thinned).map(b => {
    const k = counts.get(b.way) ?? 0
    counts.set(b.way, k + 1)
    const half = halfWidth(built.get(String(b.way))!)
    return { id: `bed:${b.way}:${k}`, way: b.way, half, floor: b.floor, level: b.level, narrow: small.has(String(b.way)), line: `LINESTRING(${b.points.map(p => unprojected(p).join(' ')).join(',')})` }
  })
  return { ways: [...built.keys()], beds: found }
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
        INSERT INTO road_beds (id, way, half, floor, level, narrow, geom)
        SELECT r.id, r.way, r.half, r.floor, r.level, r.narrow, ST_GeomFromText(r.line, 4326)
        FROM jsonb_to_recordset(${tx.json(beds.slice(i, i + INSERT_BATCH))}::jsonb) AS r(id text, way bigint, half real, floor real[], level boolean, narrow boolean, line text)`
  })
}

/**
 * Rebuilds every `size`-degree cell of `area` that holds a road, a bridge or a bed,
 * `workers` worked out at once. Returns the beds stored.
 */
export async function buildArea(sql: Sql, dem: () => Dem, workers: number, area: Bbox, size: number, started = Date.now()): Promise<number> {
  const [w, s, e, n] = area
  const box = envelope(sql, area)
  const found = await occupiedCells(
    sql,
    sql`SELECT geom FROM geo_places WHERE geom && ${box} AND ${isRoad(sql)} UNION ALL SELECT geom FROM geo_places WHERE geom && ${box} AND ${isAbove(sql)}
      UNION ALL SELECT geom FROM road_beds WHERE geom && ${box}`,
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
