/**
 * Rebuilding bridge_decks one box at a time, shared by Build Bridge Decks
 * (import/generate-bridge-decks.ts) and Update Bridge Decks
 * (import/update-bridge-decks.ts).
 *
 * A box owns the decks whose anchor, their midpoint, lies in it. Rebuilding it
 * reads every bridge way near it, follows each deck beyond its edges for as
 * long as the deck carries on, builds them all, and swaps the box's own decks
 * in: those anchored there are deleted and those whose midpoint falls there
 * written, in one transaction. Any box works, on any grid, as often as wanted.
 */
import { readFileSync, statSync } from 'node:fs'
import { LIDAR_BYTES, readLidar, type Member } from '../src/lib/bridge-decks/lidar'
import type postgres from 'postgres'
import { bakeDeckFiles } from './bridge-meshes'
import type { Bbox } from '../src/config/regions'
import { buildDecks, FORMAT, STEP, type Crossed, type Deck, type DeckInput } from '../src/lib/bridge-decks/build'
import { wayHalf } from '../src/lib/bridge-decks/supports'
import type { Dem } from '../src/lib/bridge-decks/dem'
import { clip, contains, degreeBox, toDegrees, toUnits, UNITS_PER_DEGREE, type UnitBox, type UnitPoint } from '../src/lib/bridge-decks/grid'
import type { Built } from '../src/lib/bridge-decks/queue'
import { clearance, deckLevel, metres, TOWER, type Seamark, type Support } from '../src/lib/bridge-decks/elevation'
import { chartedIn } from '../src/lib/bridge-decks/charted'
import { geoidGap, terrainHeight } from '../src/lib/bridge-decks/datum'
import { turns } from '../src/lib/structure-audit/order'
import { surveyedWays, type Surveyed } from '../src/lib/bridge-decks/surveyed'
import { box, chains, inside, lngLat, meet, mercator, metresPerUnit, type Kind, type Point, type Way } from '../src/lib/bridge-decks/profile'

type Sql = postgres.Sql

/** Held by every run that writes bridge_decks, so two never rebuild the same box at once. */
export const LOCK = [5393739, 1] as const

/** Carriageway width when none is tagged, by lanes at a class's lane width. */
const LANE: Record<string, number> = { motorway: 3.6, trunk: 3.6, motorway_link: 3.4, trunk_link: 3.4, primary: 3.4, service: 2.8 }

/** Railways and waterways a deck clears, by tag; bridge_deck_class() in create-detail-views.sql names the railways too. */
const UNDER: Array<[string, string]> = [
  ...['rail', 'light_rail', 'subway', 'tram', 'narrow_gauge', 'monorail', 'preserved', 'funicular'].map(v => ['railway', v] as [string, string]),
  ...['river', 'stream', 'canal', 'drain', 'ditch'].map(v => ['waterway', v] as [string, string]),
]
/** Water areas, by tag. */
const WATER: Array<[string, string]> = [['natural', 'water'], ['waterway', 'riverbank'], ['landuse', 'reservoir']]

/** Seamarks laid out for ships to follow: channels and routes, not the buoys and marks that small harbours and rowing waters have too. */
const SHIP_ROUTES = ['fairway', 'recommended_track', 'navigation_line', 'dredged_area', 'two-way_route', 'deep_water_route', 'separation_lane']

/**
 * Any of the tags, tested by value so the planner reads the box's geometry
 * index: streams and ponds run to millions of rows across the US, and their
 * tag index alone costs more than everything in a cell (measured: 1.2 s vs
 * 0.05-0.6 s a cell).
 */
const anyTag = (sql: Sql, pairs: Array<[string, string]>) =>
  pairs.map(([k, v]) => sql`g.tags->>${k} = ${v}`).reduce((a, b) => sql`${a} OR ${b}`)

/** How far round a bridge way's ends the roads on the ground are read, in degrees: LANDING.reach and a little more. */
const END_REACH_DEG = 0.0005

/** How far from a deck's way a carriageway on the ground is read for its supports to keep off, in degrees (about 20 m). */
const SURFACE_REACH_DEG = 0.0002

/** Metres beyond its outline a bridge's tower or anchorage may stand, drawn as a building of its own: an anchorage often abuts the outline's end. */
const SUPPORT_NEAR = 60

/** Decks per INSERT: one statement per batch rather than a round trip per deck. */
const INSERT_BATCH = 500


type Row = Member & { kind: Kind; highway: string | null; road: string | null; layer: string | null; width: string | null;
  lanes: string | null; oneway: string | null; wikidata: string | null; ele: string | null; footway: string | null; movable: boolean; rack: boolean; pier?: boolean; coords: number[][] }

const bridgeWays = (sql: Sql) => sql`
  SELECT osm_id::text AS id, bridge_deck_class(tags) AS kind, bridge_deck_highway(tags) AS highway,
         COALESCE(tags->>'highway', tags->>'railway') || '/' || COALESCE(tags->>'ref', tags->>'name', '') AS road, tags->>'layer' AS layer,
         COALESCE(tags->>'width:carriageway', tags->>'width') AS width, tags->>'lanes' AS lanes, tags->>'oneway' AS oneway,
         COALESCE(tags->>'bridge:wikidata', tags->>'wikidata') AS wikidata, tags->>'ele' AS ele, tags->>'covered' AS covered,
         json_build_array(tags->>'start_date', tags->>'bridge:start_date', tags->>'opening_date', tags->>'reconstruction_date',
               tags->>'bridge:reconstruction_date', tags->>'year_built') AS dates,
         tags->>'footway' AS footway, tags->>'bridge' = 'movable' OR tags ? 'bridge:movable' AS movable, COALESCE(tags->>'rack', 'no') <> 'no' AS rack, ST_AsGeoJSON(geom)::json->'coordinates' AS coords
  FROM geo_places`
// Which ways make decks is bridge_deck_class() in create-detail-views.sql,
// which queue-bridge-decks.sql reads too.
const isBridge = (sql: Sql) => sql`
  osm_type = 'W' AND geom_type = 'line' AND COALESCE(tags->>'bridge', 'no') NOT IN ('no', 'abandoned')
  AND COALESCE(tags->>'tunnel', 'no') = 'no' AND bridge_deck_class(tags) IS NOT NULL
  AND GeometryType(geom) = 'LINESTRING'`

function toWay(r: Row, pins: Map<string, number>): Way {
  const kind = r.kind
  const lanes = Number.parseInt(r.lanes ?? '') || (r.oneway === 'yes' || r.highway?.startsWith('motorway') ? 1 : 2)
  const tagged = metres(r.width)
  const width = kind === 'rail' ? 5 : kind === 'path' ? (tagged && tagged < 12 ? tagged : 3)
    : tagged && tagged >= 2.5 && tagged <= 60 ? tagged : lanes * (LANE[r.highway!] ?? 3.3)
  const layer = Number.parseInt(r.layer ?? '')
  const vertices = r.coords.flatMap((c, vertex) => {
    const height = pins.get(c.join(','))
    return height === undefined ? [] : [{ vertex, height, ...(r.covered === 'yes' ? { under: true } : {}) }]
  })
  // OSM's `ele` is above EGM96 and the terrain is on its source's datum, so it is converted (datum.ts). A way's is
  // converted at its middle vertex, near where wayEle in build.ts takes it: the gap changes by millimetres along a bridge.
  const middle = r.coords[Math.floor(r.coords.length / 2)]
  const taggedEle = metres(r.ele)
  const ele = taggedEle === null ? null : terrainHeight(taggedEle, middle[0], middle[1])
  return {
    id: Number(r.id), points: r.coords.map(([lng, lat]) => mercator(lng, lat)), kind, layer: Math.max(1, layer || 1), untagged: Number.isNaN(layer), width, road: r.road ?? undefined,
    ...(vertices.length ? { pins: vertices } : {}), ...(ele !== null ? { ele } : {}), ...(r.footway === 'sidewalk' ? { sidewalk: true } : {}), ...(r.movable ? { movable: true } : {}), ...(r.rack ? { rack: true } : {}), ...(r.pier ? { pier: true } : {}),
  }
}

/**
 * The heights tagged `ele` on the nodes of ways, in the terrain's datum, by position as the
 * ways' coordinates give it. A node with any tag at all, `ele` alone among
 * them, is a point row of its own in geo_places, at exactly its way's vertex:
 * so nodes are found without osm2pgsql's middle tables, which a flat-nodes
 * import or replicate-extract.sh does without.
 */
export async function nodeHeights(sql: Sql, ids: string[]): Promise<Map<string, number>> {
  const rows: Array<{ ele: string; coords: number[] }> = await sql`
    WITH pieces AS MATERIALIZED (
      SELECT ST_Subdivide(geom, 8) AS piece FROM geo_places WHERE osm_type = 'W' AND osm_id = ANY(${ids}::bigint[]) AND geom_type = 'line')
    SELECT DISTINCT ON (g.osm_id) g.tags->>'ele' AS ele, ST_AsGeoJSON(g.geom)::json->'coordinates' AS coords
    FROM pieces JOIN geo_places g ON g.geom && piece AND ST_DWithin(g.geom, piece, 1e-7)
    WHERE g.osm_type = 'N' AND g.geom_type = 'point' AND g.tags ? 'ele'`
  return new Map(rows.flatMap(r => {
    const height = metres(r.ele)
    return height === null ? [] : [[r.coords.join(','), terrainHeight(height, r.coords[0], r.coords[1])] as [string, number]]
  }))
}

/** Longest untagged stretch between two bridges carried on as one deck: shorter than coming down and climbing back. */
const GAP_MAX = 200
const untagged = (sql: Sql) => sql`
  osm_type = 'W' AND geom_type = 'line' AND COALESCE(tags->>'bridge', 'no') = 'no' AND COALESCE(tags->>'tunnel', 'no') = 'no'
  AND GeometryType(geom) = 'LINESTRING' AND ST_Length(geom::geography) < ${GAP_MAX}`
const isGap = (sql: Sql) => sql`
  ${untagged(sql)} AND COALESCE(tags->>'layer', '0') = '0' AND bridge_deck_class(tags) = 'path'
  AND COALESCE(tags->>'footway', '') NOT IN ('sidewalk', 'crossing')`
/** Longest piece of a road or its sidewalk between two of its bridges, with no street meeting it, that is the bridge's: over the piers of one that opens, mostly. */
const PIER_MAX = 30
const isPier = (sql: Sql) => sql`
  ${untagged(sql)} AND ST_Length(geom::geography) < ${PIER_MAX} AND COALESCE(tags->>'layer', '0') !~ '^-' AND COALESCE(tags->>'embankment', 'no') = 'no'
  AND (bridge_deck_class(tags) = 'road' OR tags->>'footway' = 'sidewalk')`
/**
 * Longest piece without a `bridge` that is one by the map's other word: on the layer of the bridges at both its ends, and with a
 * `bridge:structure` or within a bridge's outline. Neither alone will do: a toll plaza keeps the structure of its bridge on the
 * ground, and a motorway on a bank keeps the layer of the bridges it links.
 */
const MARKED_MAX = 300
// The type is compared as an expression, so that no index on it is used: with a whole country in the table the
// planner else reads all of its ways from that index, for each end of each bridge.
const isMarked = (sql: Sql) => sql`
  osm_type || '' = 'W' AND geom_type = 'line' AND COALESCE(tags->>'bridge', 'no') = 'no' AND COALESCE(tags->>'tunnel', 'no') = 'no'
  AND GeometryType(geom) = 'LINESTRING' AND ST_Length(geom::geography) < ${MARKED_MAX}
  AND COALESCE(tags->>'layer', '0') ~ '^[1-9]' AND COALESCE(tags->>'embankment', 'no') = 'no' AND bridge_deck_class(tags) IS NOT NULL
  AND (tags ? 'bridge:structure' OR EXISTS (SELECT 1 FROM geo_places o WHERE o.geom_type = 'area' AND o.tags @> '{"man_made": "bridge"}'
    AND o.geom && geo_places.geom AND ST_Covers(ST_Buffer(o.geom, 2e-5), geo_places.geom)))`
/** One a landmark's survey names: it was measured as part of the bridge, whatever its tags leave out. */
const isSurveyedGap = (sql: Sql) => sql`
  ${untagged(sql)} AND bridge_deck_class(tags) IS NOT NULL
  AND EXISTS (SELECT 1 FROM landmark_roadways r WHERE r.geom && geo_places.geom AND geo_places.osm_id = ANY(r.ways))`

/**
 * The joints of the decks that reach into a box. Where a ramp meets a road
 * just outside what was read, the road's end there looks taken, though the
 * road itself goes on: every way at these must be known, or the box beside
 * this one, which knows them, makes another deck of the same road.
 */
function jointsIn(rows: Row[], [w, s, e, n]: Bbox): number[][] {
  const at = new Map(rows.flatMap(r => [r.coords[0], r.coords[r.coords.length - 1]].map(c => [mercator(c[0], c[1]).join(','), c] as const)))
  const [x0, y0] = mercator(w, n)
  const [x1, y1] = mercator(e, s)
  return chains(rows.map(r => toWay(r, new Map()))).filter(c => meet(box(c.points), [x0, y0, x1, y1])).flatMap(c => c.points.flatMap(p => { const c = at.get(p.join(',')); return c ? [c] : [] }))
}

/** Bridge ways around a box, followed beyond it for as long as a deck carries on. */
export async function waysAround(sql: Sql, [w, s, e, n]: Bbox): Promise<Row[]> {
  const margin = 0.01
  const rows: Row[] = await sql`${bridgeWays(sql)} WHERE geom && ST_MakeEnvelope(${w - margin}, ${s - margin}, ${e + margin}, ${n + margin}, 4326) AND ${isBridge(sql)}`
  const seen = new Set(rows.map(r => r.id))
  // Ends already looked beyond: each round asks only about the ends the last one opened.
  const asked = new Set<string>()
  const gapIds = new Set<string>()
  const [{ surveys }] = await sql`SELECT to_regclass('landmark_roadways') IS NOT NULL AS surveys`
  for (let round = 0; round < 100; round++) {
    const degree = new Map<string, number>()
    for (const r of rows) for (const c of [r.coords[0], r.coords[r.coords.length - 1]]) degree.set(c.join(','), (degree.get(c.join(',')) ?? 0) + 1)
    const open = [...degree].filter(([k, d]) => d === 1 && !asked.has(k)).map(([k]) => k.split(',').map(Number))
    const ends = [...new Map([...open, ...jointsIn(rows, [w, s, e, n]).filter(c => !asked.has(c.join(',')))].map(c => [c.join(','), c])).values()]
    if (!ends.length) break
    for (const c of ends) asked.add(c.join(','))
    const found: Row[] = await sql`
      SELECT DISTINCT ON (b.id) b.* FROM unnest(${ends.map(c => c[0])}::float8[], ${ends.map(c => c[1])}::float8[]) AS o(lng, lat)
      CROSS JOIN LATERAL (${bridgeWays(sql)}
        WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7) AND ${isBridge(sql)}) b`
    // A named walkway mapped as footbridges over each street with untagged stretches between is one deck across them.
    const pathEnds = open.flatMap(c => {
      const r = rows.find(r => r.kind === 'path' && !gapIds.has(r.id) && r.road && !r.road.endsWith('/') &&
        [r.coords[0], r.coords[r.coords.length - 1]].some(e => e[0] === c[0] && e[1] === c[1]))
      return r ? [{ c, road: r.road!, id: r.id }] : []
    })
    const gaps: Row[] = pathEnds.length ? await sql`
      SELECT DISTINCT ON (g.id) g.* FROM unnest(${pathEnds.map(e => e.c[0])}::float8[], ${pathEnds.map(e => e.c[1])}::float8[],
        ${pathEnds.map(e => e.road)}::text[], ${pathEnds.map(e => e.id)}::text[]) AS o(lng, lat, road, id)
      CROSS JOIN LATERAL (${bridgeWays(sql)}
        WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7) AND ${isGap(sql)}) g
      CROSS JOIN LATERAL (SELECT CASE WHEN abs((g.coords->0->>0)::float8 - o.lng) + abs((g.coords->0->>1)::float8 - o.lat) < 1e-9
        THEN ST_SetSRID(ST_MakePoint((g.coords->-1->>0)::float8, (g.coords->-1->>1)::float8), 4326)
        ELSE ST_SetSRID(ST_MakePoint((g.coords->0->>0)::float8, (g.coords->0->>1)::float8), 4326) END AS far) f
      WHERE g.road = o.road AND EXISTS (SELECT 1 FROM geo_places b WHERE b.geom && ST_Expand(f.far, 1e-7) AND ST_DWithin(b.geom, f.far, 1e-7)
        AND b.geom_type = 'line' AND ${isBridge(sql)} AND b.osm_id::text <> o.id
        AND COALESCE(b.tags->>'highway', b.tags->>'railway') || '/' || COALESCE(b.tags->>'ref', b.tags->>'name', '') = o.road)` : []
    // So is a road in pieces with a few metres between them left untagged: each piece would come down to the river there.
    // Where the terrain has a bank for it, buildDecks leaves it on the ground.
    const piers = await sql<Row[]>`
      SELECT DISTINCT ON (g.id) g.* FROM unnest(${open.map(c => c[0])}::float8[], ${open.map(c => c[1])}::float8[]) AS o(lng, lat)
      CROSS JOIN LATERAL (${bridgeWays(sql)}
        WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7) AND ${isPier(sql)}) g
      WHERE (SELECT count(*) FROM (VALUES (g.coords->0), (g.coords->-1)) AS e(c)
        CROSS JOIN LATERAL (SELECT ST_SetSRID(ST_MakePoint((e.c->>0)::float8, (e.c->>1)::float8), 4326) AS p) q
        WHERE EXISTS (SELECT 1 FROM geo_places b WHERE b.geom && ST_Expand(q.p, 1e-7) AND ST_DWithin(b.geom, q.p, 1e-7) AND b.geom_type = 'line' AND ${isBridge(sql)}
            AND COALESCE(b.tags->>'highway', b.tags->>'railway') || '/' || COALESCE(b.tags->>'ref', b.tags->>'name', '') = g.road)
          AND NOT EXISTS (SELECT 1 FROM geo_places x WHERE x.geom && ST_Expand(q.p, 1e-7) AND ST_DWithin(x.geom, q.p, 1e-7) AND x.geom_type = 'line' AND x.osm_type = 'W'
            AND x.osm_id::text <> g.id AND bridge_deck_class(x.tags) IS NOT NULL AND COALESCE(x.tags->>'bridge', 'no') = 'no')) = 2`
    gaps.push(...piers.map(r => ({ ...r, pier: true })))
    // So is a piece the map marks as the bridge's without the tag, whatever its length: through an anchorage, as at the Golden Gate.
    gaps.push(...await sql<Row[]>`
      SELECT DISTINCT ON (g.id) g.* FROM unnest(${open.map(c => c[0])}::float8[], ${open.map(c => c[1])}::float8[]) AS o(lng, lat)
      CROSS JOIN LATERAL (${bridgeWays(sql)}
        WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7) AND ${isMarked(sql)}) g
      WHERE (SELECT count(*) FROM (VALUES (g.coords->0), (g.coords->-1)) AS e(c)
        CROSS JOIN LATERAL (SELECT ST_SetSRID(ST_MakePoint((e.c->>0)::float8, (e.c->>1)::float8), 4326) AS p) q
        WHERE EXISTS (SELECT 1 FROM geo_places b WHERE b.geom && ST_Expand(q.p, 1e-7) AND ST_DWithin(b.geom, q.p, 1e-7) AND b.geom_type = 'line' AND ${isBridge(sql)}
            AND b.tags->>'layer' = g.layer AND COALESCE(b.tags->>'highway', b.tags->>'railway') || '/' || COALESCE(b.tags->>'ref', b.tags->>'name', '') = g.road)) = 2`)
    // So is a surveyed road or track with an untagged stretch between two bridges, which would else come down to the ground at each end of it.
    if (surveys) gaps.push(...await sql<Row[]>`
      SELECT DISTINCT ON (g.id) g.* FROM unnest(${open.map(c => c[0])}::float8[], ${open.map(c => c[1])}::float8[]) AS o(lng, lat)
      CROSS JOIN LATERAL (${bridgeWays(sql)}
        WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7) AND ${isSurveyedGap(sql)}) g
      WHERE (SELECT count(*) FROM (VALUES (g.coords->0), (g.coords->-1)) AS e(c)
        CROSS JOIN LATERAL (SELECT ST_SetSRID(ST_MakePoint((e.c->>0)::float8, (e.c->>1)::float8), 4326) AS p) q
        WHERE EXISTS (SELECT 1 FROM geo_places WHERE geom && ST_Expand(q.p, 1e-7) AND ST_DWithin(geom, q.p, 1e-7) AND ${isBridge(sql)})) = 2`)
    for (const g of gaps) gapIds.add(g.id)
    found.push(...gaps)
    // A surveyed walkway's gap is found both ways.
    const fresh = [...new Map(found.map(r => [r.id, r])).values()].filter(r => !seen.has(r.id))
    if (!fresh.length) break
    for (const r of fresh) seen.add(r.id)
    rows.push(...fresh)
  }
  return rows
}

/** The surveyed roadways of landmark models in a box: none before landmarks are first imported. */
export async function surveyedNear(sql: Sql, [w, s, e, n]: Bbox): Promise<Surveyed[]> {
  const [{ known }] = await sql`SELECT to_regclass('landmark_roadways') IS NOT NULL AS known`
  if (!known) return []
  const rows: Array<{ kind: Kind; layer: number; ways: string[]; heights: number[]; coords: number[][] }> = await sql`
    SELECT kind, layer, ways::text[] AS ways, heights, ST_AsGeoJSON(geom, 9)::json->'coordinates' AS coords
    FROM landmark_roadways WHERE geom && ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326) ORDER BY landmark_id, position`
  return rows.map(r => ({ kind: r.kind, layer: r.layer, ways: r.ways.map(Number), line: r.coords.map(([lng, lat], i) => [lng, lat, r.heights[i]] as [number, number, number]) }))
}

// One immutable snapshot per run, shared by all its cells.
let cache: { path: string; sha256: string; profiles: ReturnType<typeof readLidar> } | undefined
/**
 * The measured profiles BRIDGE_DECKS_LIDAR names, read whole and checked, or undefined where it names none. A run asks
 * for them before it touches the queue or a cell: a broken file is an error of the run, not of the first cell that needs it.
 */
export function lidarFile(path = process.env.BRIDGE_DECKS_LIDAR) {
  if (!path) return undefined
  if (cache?.path === path) return cache
  try {
    const { size } = statSync(path)
    if (size > LIDAR_BYTES) throw new Error(`${size} bytes, over the ${LIDAR_BYTES} that are read`)
    const text = readFileSync(path, 'utf8')
    return (cache = { path, sha256: JSON.parse(text.slice(0, text.indexOf('\n')) || 'null')?.sha256, profiles: readLidar(text) })
  } catch (err) {
    throw new Error(`bridge deck heights in ${path} cannot be used: ${(err as Error).message}`)
  }
}
function lidarFor(rows: Row[], without: ReadonlySet<string>) {
  const file = lidarFile()
  if (!file) return undefined
  const profiles = without.size ? new Map([...file.profiles].filter(([id]) => !without.has(id))) : file.profiles
  return { profiles, members: new Map(rows.map(r => [Number(r.id), r])) }
}

/**
 * Why a run may not write decks: a rollout (roll-out-bridge-decks.ts) stands with other heights than this run would build
 * with, so that it would undo it, or bring back what was rolled back, cell by cell.
 */
export async function lidarMismatch(sql: Sql): Promise<string | null> {
  const file = lidarFile()
  const [{ known }] = await sql`SELECT to_regclass('bridge_deck_rollouts') IS NOT NULL AS known`
  if (!known) return null
  const [last] = await sql`SELECT name, state, sha256 FROM bridge_deck_rollouts ORDER BY changed_at DESC, name LIMIT 1`
  if (!last) return null
  if (last.state !== 'rolled back' && file?.sha256 !== last.sha256) return `rollout ${last.name} was built with other heights than BRIDGE_DECKS_LIDAR ${file ? 'holds' : 'names, which is unset'}`
  if (last.state === 'rolled back' && file?.sha256 === last.sha256) return `rollout ${last.name} was rolled back, and BRIDGE_DECKS_LIDAR still names its heights`
  return null
}

export async function inputFor(sql: Sql, rows: Row[], without: ReadonlySet<string> = new Set()): Promise<DeckInput> {
  const pins = await nodeHeights(sql, rows.map(r => r.id))
  const tagged = rows.map(r => toWay(r, pins))
  const xs = rows.flatMap(r => r.coords.map(c => c[0]))
  const ys = rows.flatMap(r => r.coords.map(c => c[1]))
  const [w, s, e, n] = [Math.min(...xs) - 0.001, Math.min(...ys) - 0.001, Math.max(...xs) + 0.001, Math.max(...ys) + 0.001]
  const box = sql`ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`

  const ends = [...new Map(rows.flatMap(r => [r.coords[0], r.coords[r.coords.length - 1]]).map(c => [c.join(','), c])).values()]
  const landed: Array<{ i: number; raised: boolean }> = await sql`
    SELECT o.i, bool_and(COALESCE(g.tags->>'embankment', 'no') = 'yes') AS raised
    FROM unnest(${ends.map(c => c[0])}::float8[], ${ends.map(c => c[1])}::float8[]) WITH ORDINALITY AS o(lng, lat, i)
    JOIN geo_places g ON g.geom_type = 'line' AND g.geom && ST_Expand(ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7)
      AND (g.tags ? 'highway' OR g.tags ? 'railway') AND COALESCE(g.tags->>'bridge', 'no') = 'no'
      AND ST_DWithin(g.geom, ST_SetSRID(ST_MakePoint(o.lng, o.lat), 4326), 1e-7)
      AND g.osm_id <> ALL(${rows.map(r => r.id)}::bigint[])
    GROUP BY o.i`
  const at = ({ i }: { i: number }) => {
    const [lng, lat] = ends[Number(i) - 1]
    return mercator(lng, lat).join(',')
  }
  const onGround = new Set(landed.map(at))
  const raised = new Set(landed.filter(l => l.raised).map(at))
  const ways = surveyedWays(tagged, await surveyedNear(sql, [w, s, e, n]), new Set([...onGround].filter(k => !raised.has(k))))

  // Outlines are rare: found by their tag's index, then the box.
  const outlineRows: Array<{ id: string; tags: Record<string, string>; coords: number[][][][] }> = await sql`
    SELECT (CASE osm_type WHEN 'W' THEN 'way/' ELSE 'relation/' END) || osm_id AS id, tags,
           ST_AsGeoJSON(ST_Multi(geom))::json->'coordinates' AS coords
    FROM geo_places WHERE tags @> '{"man_made": "bridge"}' AND geom_type = 'area' AND geom && ${box}
    ORDER BY osm_type, osm_id`
  const supportRows: Array<{ kind: string; height: string | null; coords: number[][][][] }> = outlineRows.length ? await sql`
    SELECT tags->>'bridge:support' AS kind, tags->>'height' AS height, ST_AsGeoJSON(ST_Multi(geom))::json->'coordinates' AS coords
    FROM geo_places WHERE (tags->>'bridge:support' IN ('pylon', 'abutment') OR tags ? 'bridge:support' AND tags ? 'height') AND geom_type = 'area' AND geom && ${box}` : []
  // A support as tall as a tower is one, however it is tagged: the Golden Gate's stand as piers.
  const supports: Support[] = supportRows.flatMap(r => {
    const height = metres(r.height)
    const kind = r.kind === 'abutment' || r.kind === 'pylon' ? r.kind : height !== null && height > TOWER ? 'pylon' : null
    return kind ? r.coords.map(rings => ({ kind, height, ring: rings[0].map(([lng, lat]) => mercator(lng, lat)) })) : []
  })
  const outlines = outlineRows.flatMap(o => o.coords.map(rings => {
    const shape = rings.map(ring => ring.map(([lng, lat]) => mercator(lng, lat)))
    const near = SUPPORT_NEAR / metresPerUnit(shape[0][0][1])
    const mine = supports.filter(s => s.ring.some(p => inside(p, shape[0]) || shape[0].some(q => Math.hypot(q[0] - p[0], q[1] - p[1]) < near)))
    const [lng, lat] = rings[0][0]
    return { id: o.id, rings: shape, ...deckLevel(o.tags, mine, undefined, geoidGap(lng, lat) ?? 0) }
  }))

  const [{ surfaces }] = await sql`SELECT to_regclass('road_surfaces') IS NOT NULL AS surfaces`
  const kerbs: Point[] = surfaces
    ? (await sql`SELECT ST_X((dp).geom) AS lng, ST_Y((dp).geom) AS lat FROM (
        SELECT ST_DumpPoints(geom) AS dp FROM road_surfaces WHERE bridge AND geom && ${box}) d`).map(r => mercator(r.lng, r.lat))
    : []

  // Roads a deck passes over cross one of its ways, so only those are read, by
  // each way cut into short pieces on the road lines' own index: a deck
  // followed across a city spans a box holding tens of thousands of roads.
  // Railways, waterways and water are read by the box.
  const ids = rows.map(r => r.id)
  const crossable = sql`g.geom_type = 'line' AND COALESCE(g.tags->>'bridge', 'no') = 'no' AND COALESCE(g.tags->>'tunnel', 'no') = 'no'
      AND COALESCE(g.tags->>'location', '') NOT IN ('underground', 'underwater')`
  const crossedRows: Array<{ id: string; kind: Crossed['kind']; coords: number[][][]; width: string | null; lanes: string | null; covered: boolean }> = await sql`
    WITH pieces AS MATERIALIZED (
      SELECT ST_Subdivide(geom, 8) AS piece FROM geo_places WHERE osm_type = 'W' AND osm_id = ANY(${ids}::bigint[]) AND geom_type = 'line'
      -- and round each end as far as a deck reads the road beyond it, for the junctions there.
      UNION ALL
      SELECT ST_Buffer(e, ${END_REACH_DEG}) FROM geo_places,
        LATERAL (VALUES (ST_StartPoint(geom)), (ST_EndPoint(geom))) v(e)
      WHERE osm_type = 'W' AND osm_id = ANY(${ids}::bigint[]) AND geom_type = 'line')
    SELECT DISTINCT ON (g.osm_type, g.osm_id) g.osm_id::text AS id, bridge_deck_class(g.tags) AS kind, ST_AsGeoJSON(ST_Multi(g.geom))::json->'coordinates' AS coords,
           g.tags->>'width' AS width, g.tags->>'lanes' AS lanes, g.tags->>'covered' = 'yes' AS covered
    FROM pieces JOIN geo_places g ON g.geom && piece AND ST_Intersects(g.geom, piece)
    WHERE g.tags ? 'highway' AND ${crossable} AND bridge_deck_class(g.tags) IS NOT NULL
    UNION ALL
    SELECT g.osm_id::text, CASE WHEN g.tags ? 'waterway' THEN 'water' ELSE bridge_deck_class(g.tags) END, ST_AsGeoJSON(ST_Multi(g.geom))::json->'coordinates',
           g.tags->>'width', g.tags->>'lanes', g.tags->>'covered' = 'yes'
    FROM geo_places g
    WHERE (${anyTag(sql, UNDER)}) AND g.geom && ${box} AND NOT g.tags ? 'highway' AND ${crossable}`
  const crossed: Crossed[] = crossedRows.flatMap(r => r.coords.map(line => ({
    id: Number(r.id),
    kind: r.kind,
    points: line.map(([lng, lat]) => mercator(lng, lat)),
    ...(r.kind === 'water' ? {} : { half: wayHalf(r.kind, metres(r.width), r.lanes) }),
    ...(r.covered ? { covered: true } : {}),
  })))
  // Carriageways on the ground a deck's way passes over, which its supports keep off.
  // Within a wide deck's half width of its way, so a road under one edge is found too; holes kept, as medians.
  const surfaceRows: Array<{ coords: number[][][] }> = surfaces
    ? await sql`
      WITH pieces AS MATERIALIZED (
        SELECT ST_Subdivide(geom, 8) AS piece FROM geo_places WHERE osm_type = 'W' AND osm_id = ANY(${ids}::bigint[]) AND geom_type = 'line'),
      met AS (
        SELECT DISTINCT ON (s.fid) s.geom FROM pieces JOIN road_surfaces s ON ST_DWithin(s.geom, piece, ${SURFACE_REACH_DEG})
        WHERE NOT s.bridge AND COALESCE(s.kind, '') <> 'island')
      SELECT ST_AsGeoJSON((ST_Dump(geom)).geom)::json->'coordinates' AS coords FROM met`
    : []
  const groundSurfaces = surfaceRows.map(r => r.coords.map(ring => ring.map(([lng, lat]) => mercator(lng, lat))))

  // Clipped to the box rather than intersected with it: a river is one huge
  // polygon, and only whether a deck's samples lie in it is asked.
  const waterRows: Array<{ coords: number[][][][] }> = await sql`
    SELECT ST_AsGeoJSON(ST_Multi(ST_CollectionExtract(ST_ClipByBox2D(g.geom, ${box}), 3)))::json->'coordinates' AS coords
    FROM geo_places g WHERE (${anyTag(sql, WATER)}) AND g.geom_type = 'area' AND g.geom && ${box}`
  const water = waterRows.flatMap(r => (r.coords ?? []).map(polygon => polygon[0].map(([lng, lat]) => mercator(lng, lat))))

  // Seamarks charting a bridge's clearance, on a node or way of their own under it or on its bridge ways: an
  // outline's own are its level. By the box's index, the tags tested by value.
  const seamarkRows: Array<{ tags: Record<string, string>; lng: number; lat: number }> = await sql`
    SELECT g.tags, ST_X(ST_Centroid(g.geom)) AS lng, ST_Y(ST_Centroid(g.geom)) AS lat FROM geo_places g
    WHERE g.geom && ${box} AND (g.tags ? 'seamark:bridge:clearance_height' OR g.tags ? 'seamark:bridge:clearance_height_closed')
      AND NOT (g.geom_type = 'area' AND g.tags @> '{"man_made": "bridge"}')`
  const seamarks: Seamark[] = seamarkRows.flatMap(r => {
    const charted = clearance(r.tags)
    return charted === null ? [] : [{ point: mercator(r.lng, r.lat), clearance: charted }]
  })

  // Where ships pass: a waterway or a line tagged for them, and the routes seamarks lay out, an area as its rings.
  const shippingRows: Array<{ line: number[][] | null }> = await sql`
    SELECT ST_AsGeoJSON((d).geom)::json->'coordinates' AS line
    FROM geo_places g, LATERAL ST_Dump(CASE WHEN g.geom_type = 'area' THEN ST_Boundary(g.geom) ELSE g.geom END) d
    WHERE g.geom && ${box} AND g.geom_type IN ('line', 'area')
      AND (g.tags->>'waterway' = 'fairway' OR g.tags->>'ship' IN ('yes', 'designated') OR g.tags->>'seamark:type' = ANY(${SHIP_ROUTES}))
    ORDER BY g.osm_type, g.osm_id, (d).path`
  const shipping = shippingRows.flatMap(r => (r.line?.length ? [r.line.map(([lng, lat]) => mercator(lng, lat))] : []))

  // The ends of roads mapped as tunnels, near the decks: a street that goes on into one is not the terrain straight on.
  const lidar = lidarFor(rows, without)
  const mouthRows: Array<{ x: number; y: number; u: number; v: number; length: number }> = await sql`
    SELECT ST_X(ST_StartPoint(g.geom)) AS x, ST_Y(ST_StartPoint(g.geom)) AS y,
           ST_X(ST_EndPoint(g.geom)) AS u, ST_Y(ST_EndPoint(g.geom)) AS v,
           ${lidar ? sql`ST_Length(g.geom::geography)` : sql`0`} AS length
    FROM geo_places g
    WHERE g.geom_type = 'line' AND g.tags ? 'highway' AND g.geom && ${box} AND COALESCE(g.tags->>'tunnel', 'no') <> 'no' AND GeometryType(g.geom) = 'LINESTRING'`
  const tunnels = mouthRows.map(r => ({ a: mercator(r.x, r.y), b: mercator(r.u, r.v), length: r.length }))
  const mouths = new Set(tunnels.flatMap(t => [t.a.join(','), t.b.join(',')]))

  const wikidata = new Map(rows.flatMap(r => (r.wikidata ? [[Number(r.id), r.wikidata] as [number, string]] : [])))
  return { lidar: lidar && { ...lidar, tunnels }, ways, onGround, raised, outlines, kerbs, crossed, water, wikidata, surfaces: groundSurfaces, seamarks, charted: chartedIn([w, s, e, n]), shipping, mouths }
}

/**
 * A rebuilt deck whose id another box's deck holds. Nothing was written; the
 * boxes can be rebuilt together with the ones holding `anchors`.
 */
export class DeckConflict extends Error {
  constructor(readonly ids: string[], readonly anchors: UnitPoint[]) {
    super(`deck id(s) ${ids.join(', ')} already belong to a deck anchored elsewhere`)
  }
}

/** The tables a deck build writes, by name, that do not exist yet. */
export async function missingTables(sql: Sql): Promise<string[]> {
  const [row] = await sql`SELECT to_regclass('bridge_decks') IS NOT NULL AS decks, to_regclass('bridge_deck_cells') IS NOT NULL AS cells`
  return [...(row.decks ? [] : ['bridge_decks']), ...(row.cells ? [] : ['bridge_deck_cells'])]
}

/** A box's envelope, a hair wider so the index never trims an anchor on its edge. */
const envelope = (sql: Sql, [w, s, e, n]: UnitBox) =>
  sql`ST_MakeEnvelope(${toDegrees(w - 1)}, ${toDegrees(s - 1)}, ${toDegrees(e + 1)}, ${toDegrees(n + 1)}, 4326)`

/** How far a deck's line may lie from the stored one and still be the same, in metres: what rounding it to degrees moves it. */
const SAME_LINE = 0.05

/**
 * The stored rows marked `kept` that a rebuild of `boxes` leaves alone: those
 * it builds again under the same id, of the same ways and layer, along the
 * same line, in either direction. One given a height in OSM since, on its ways
 * or their nodes, or whose ways changed at all, is replaced as any other:
 * `replaced` says which and why, for the log.
 */
async function keptIds(sql: Sql, boxes: UnitBox[], built: Deck[], ways: Way[]): Promise<{ kept: Set<string>; replaced: string[] }> {
  const rows: Array<{ id: string; ways: string[]; layer: number; format: number; coords: Array<[number, number]> }> = (await Promise.all(boxes.map(box => sql`
    SELECT id, ways::text[] AS ways, layer, format, ST_AsGeoJSON(geom, 9)::json->'coordinates' AS coords FROM bridge_decks
    WHERE kept AND anchor && ${envelope(sql, box)}
      AND anchor_x >= ${box[0]} AND anchor_x < ${box[2]} AND anchor_y >= ${box[1]} AND anchor_y < ${box[3]}`))).flat() as any
  const [kept, replaced]: [Set<string>, string[]] = [new Set(), []]
  const byId = new Map(built.map(d => [d.id, d]))
  const given = new Set(ways.filter(w => w.ele !== undefined || w.pins?.length).map(w => w.id))
  const sorted = (ids: Array<string | number>) => ids.map(String).sort().join()
  const changed = (r: (typeof rows)[number]): string | null => {
    const d = byId.get(r.id)
    if (r.format !== FORMAT) return `stored in format ${r.format}, now ${FORMAT}`
    if (!d) return 'no longer built'
    if (sorted(d.ways) !== sorted(r.ways)) return 'other ways'
    if (d.layer !== r.layer) return 'another layer'
    if (d.ways.some(w => given.has(w))) return 'given a height'
    const line = r.coords.map(([lng, lat]) => mercator(lng, lat))
    const near = (a: Point[]) => a.length === d.points.length && a.every((p, i) => Math.hypot(p[0] - d.points[i][0], p[1] - d.points[i][1]) * metresPerUnit(p[1]) < SAME_LINE)
    return near(line) || near(line.reverse()) ? null : 'another line'
  }
  for (const r of rows) {
    const why = changed(r)
    if (why) replaced.push(`${r.id} (${why})`)
    else kept.add(r.id)
  }
  return { kept, replaced }
}

/**
 * Rebuilds the decks anchored in `boxes`, read in one go: neighbouring boxes
 * share most of what they read, so building them together is cheaper than one
 * at a time. `record` lists build cells to mark as covered in the same
 * transaction. Returns how many decks it stored, every deck the build
 * produced, its neighbours' included, and where the decks it deleted but did
 * not write back now lie, so a caller can tell which other boxes a changed
 * deck now belongs to.
 */
export async function rebuildBoxes(sql: Sql, dem: Dem, boxes: UnitBox[], record: UnitBox[] = []): Promise<{ stored: number; built: Built[]; moved: UnitPoint[] }> {
  let ready = await prepareBoxes(sql, dem, boxes)
  // The decks around were built with these, but in cells of their own, which may have settled a doubtful reading otherwise.
  const without = new Set<string>()
  for (let round = 0; lidarFile() && round < TURN_ROUNDS; round++) {
    const wrong = (await turnedOutside(sql, ready)).filter(id => !without.has(id))
    if (!wrong.length) break
    for (const id of wrong) without.add(id)
    console.warn(`  built without a measured height, which would turn over a crossing with a deck of another cell: ${wrong.join(', ')}`)
    ready = await prepareBoxes(sql, dem, boxes, without)
  }
  const deleted = await sql.begin(tx => writeBoxes(tx as unknown as Sql, [ready], record)) as Set<string>
  if (ready.replaced.length) console.log(`  marked as kept, but replaced: ${ready.replaced.join(', ')}`)
  const written = new Set(ready.mine.map(p => p.d.id))
  return {
    stored: ready.mine.length,
    built: ready.placed.map(p => ({ id: p.d.id, anchor: p.at, box: p.box })),
    moved: ready.placed.filter(p => deleted.has(p.d.id) && !written.has(p.d.id)).map(p => p.at),
  }
}

/** Times a build is done again without the readings that put its decks wrong to those stored around it. */
const TURN_ROUNDS = 4

/** The decks of a build that would change places with a stored deck of another box, or come too near it, though they stood right before. */
async function turnedOutside(sql: Sql, { boxes, mine }: Prepared): Promise<string[]> {
  if (!mine.length) return []
  const [w, s, e, n] = [0, 1, 2, 3].map(i => (i < 2 ? Math.min : Math.max)(...mine.map(p => p.box[i])))
  const rows: Array<{ id: string; kind: Kind; layer: number; edges: [number, number]; lefts: number[] | null; rights: number[] | null; heights: number[]; x: number; y: number; coords: number[][] }> = await sql`
    SELECT id, kind, layer, edges, left_edges AS lefts, right_edges AS rights, heights, anchor_x AS x, anchor_y AS y, ST_AsGeoJSON(geom, 9)::json->'coordinates' AS coords
    FROM bridge_decks WHERE geom && ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326)`
  const stored = rows.map(r => ({ ...r, points: r.coords.map(([lng, lat]) => mercator(lng, lat)), sides: r.lefts && r.rights ? [r.lefts, r.rights] as [number[], number[]] : null }))
  const now = new Map(mine.map(p => [p.d.id, p.d.heights]))
  const own = stored.filter(r => now.get(r.id)?.length === r.heights.length)
  const others = stored.filter(r => !now.has(r.id) && !boxes.some(b => contains(b, [r.x, r.y])))
  const decks = [...own, ...others]
  const before = decks.map(d => d.heights)
  const outside = new Set(others.map(d => d.id))
  return turns(decks, before, before.map((z, i) => (i < own.length ? now.get(decks[i].id)! : z)))
    .flatMap(t => (outside.has(t.deck) === outside.has(t.other) ? [] : [outside.has(t.deck) ? t.other : t.deck]))
    .filter(id => lidarFile()!.profiles.has(id))
}

/** The decks of `boxes` as a build makes them, their meshes written to files and nothing yet to the database; `without` the readings of these decks. */
export async function prepareBoxes(sql: Sql, dem: Dem, boxes: UnitBox[], without?: ReadonlySet<string>) {
  const around: Bbox = degreeBox([Math.min(...boxes.map(b => b[0])), Math.min(...boxes.map(b => b[1])),
    Math.max(...boxes.map(b => b[2])), Math.max(...boxes.map(b => b[3]))])
  const rows = await waysAround(sql, around)
  const input = rows.length ? await inputFor(sql, rows, without) : null
  const decks: Deck[] = input ? await buildDecks(input, dem) : []
  const placed = decks.map(d => {
    const lngLats = d.points.map(p => lngLat(p) as [number, number])
    const xs = lngLats.map(p => p[0])
    const ys = lngLats.map(p => p[1])
    const [lng, lat] = lngLat(d.midpoint)
    return { d, at: [toUnits(lng), toUnits(lat)] as UnitPoint, lngLats, box: [Math.min(...xs), Math.min(...ys), Math.max(...xs), Math.max(...ys)] as Bbox }
  })
  const own = placed.filter(p => boxes.some(b => contains(b, p.at)))
  const { kept, replaced } = await keptIds(sql, boxes, own.map(p => p.d), input?.ways ?? [])
  const mine = own.filter(p => !kept.has(p.d.id))
  const meshes = await bakeDeckFiles(sql, dem, mine.map(p => p.d), decks)
  return { boxes, placed, mine, kept, replaced, meshes }
}
export type Prepared = Awaited<ReturnType<typeof prepareBoxes>>

/**
 * Swaps prepared boxes in, all of them in the caller's transaction: their stored decks are deleted before any is
 * written, so none of them is in another's way. Returns the ids it deleted. A DeckConflict is with a deck of no box here.
 */
export async function writeBoxes(tx: Sql, ready: Prepared[], record: UnitBox[] = []): Promise<Set<string>> {
  const deleted = new Set<string>()
  for (const { boxes, kept } of ready) for (const box of boxes) {
    const [w, s, e, n] = box
    const gone: Array<{ id: string }> = await tx`DELETE FROM bridge_decks WHERE anchor && ${envelope(tx, box)}
      AND anchor_x >= ${w} AND anchor_x < ${e} AND anchor_y >= ${s} AND anchor_y < ${n} AND id <> ALL(${[...kept]}::text[])
      RETURNING id`
    for (const { id } of gone) deleted.add(id)
  }
  for (const { mine, meshes } of ready) {
    for (let i = 0; i < mine.length; i += INSERT_BATCH) {
      // One row per deck as JSON, unpacked by jsonb_to_recordset: a multi-row
      // VALUES list cannot carry the arrays, and unnest would flatten them.
      const batch = mine.slice(i, i + INSERT_BATCH).map(({ d, at, lngLats }) => ({
        id: d.id, bridge: d.bridge, ways: d.ways, kind: d.kind, layer: d.layer, edges: d.edges, grounded: d.grounded,
        length: d.length, heights: d.heights, ground: d.ground, piers: d.piers, x: at[0], y: at[1],
        left_edges: d.sides?.[0] ?? null, right_edges: d.sides?.[1] ?? null, caps: d.caps,
        // One with no way named is of no use to a map: nothing says which road it is.
        approaches: d.approaches?.filter(a => a.ways.length).map(a => ({ ways: a.ways, line: a.points.map(q => lngLat(q)), heights: a.heights, half: a.half })) ?? null,
        line: `LINESTRING(${lngLats.map(p => p.join(' ')).join(',')})`,
      }))
      // The boxes' own decks are gone by now, so a clash is with a deck
      // another box owns, under the same id: refuse rather than take it over.
      const stored: Array<{ id: string }> = await tx`
        INSERT INTO bridge_decks (id, bridge, ways, kind, layer, edges, grounded, step, length, heights, ground, piers, anchor, anchor_x, anchor_y, geom,
          format, left_edges, right_edges, caps, approaches)
        SELECT r.id, r.bridge, r.ways, r.kind, r.layer, r.edges, r.grounded, ${STEP}, r.length, r.heights, r.ground, r.piers,
               ST_SetSRID(ST_MakePoint(r.x / ${UNITS_PER_DEGREE}::float8, r.y / ${UNITS_PER_DEGREE}::float8), 4326), r.x, r.y,
               ST_GeomFromText(r.line, 4326), ${FORMAT}, r.left_edges, r.right_edges, r.caps, r.approaches
        FROM jsonb_to_recordset(${tx.json(batch)}::jsonb) AS r(id text, bridge text, ways bigint[], kind text, layer int,
          edges real[], grounded boolean[], length real, heights real[], ground real[], piers real[], x int, y int, line text,
          left_edges real[], right_edges real[], caps real[], approaches jsonb)
        ON CONFLICT (id) DO NOTHING
        RETURNING id`
      if (stored.length < batch.length) {
        const kept = new Set(stored.map(r => r.id))
        const ids = batch.map(r => r.id).filter(id => !kept.has(id))
        const held: Array<{ x: number; y: number }> = await tx`SELECT anchor_x AS x, anchor_y AS y FROM bridge_decks WHERE id = ANY(${ids})`
        throw new DeckConflict(ids, held.map(h => [h.x, h.y]))
      }
    }
    for (const [id, mesh] of meshes) await tx`UPDATE bridge_decks SET mesh = ${mesh} WHERE id = ${id}`
  }
  for (const [w, s, e, n] of record)
    await tx`INSERT INTO bridge_deck_cells (cell, w, s, e, n, box)
      VALUES (${[w, s, e, n].join(',')}, ${w}, ${s}, ${e}, ${n},
              ST_MakeEnvelope(${toDegrees(w)}, ${toDegrees(s)}, ${toDegrees(e)}, ${toDegrees(n)}, 4326))
      ON CONFLICT (cell) DO NOTHING`
  return deleted
}

/** The recorded build cells a box overlaps, clipped to it: where an update may write. */
export async function coveredParts(sql: Sql, box: UnitBox): Promise<UnitBox[]> {
  const rows: Array<{ w: number; s: number; e: number; n: number }> = await sql`
    SELECT w, s, e, n FROM bridge_deck_cells WHERE box && ${envelope(sql, box)}`
  return rows.map(r => clip(box, [r.w, r.s, r.e, r.n])).filter((b): b is UnitBox => b !== null)
}

/** Rounds of taking in the cells that hold a clashing id before giving up. */
const CLASH_ROUNDS = 4

/**
 * Rebuilds cells by key, and when a rebuilt deck's id is held by a deck in
 * another cell, rebuilds again with that cell taken in, in one transaction.
 * The holding cell's copy is deleted as this one is written, so two cells
 * holding each other's ids resolve at once instead of each waiting on the
 * other. `partsOf` says where in a cell may be written; `record` which cells
 * to mark as built. Returns the keys finally rebuilt, which include any taken
 * in.
 */
export async function rebuildCells(
  sql: Sql,
  dem: Dem,
  keys: string[],
  cell: {
    partsOf: (key: string) => UnitBox[] | Promise<UnitBox[]>
    keyOf: (anchor: UnitPoint) => string
    record?: (key: string) => boolean
  },
): Promise<{ stored: number; built: Built[]; moved: UnitPoint[]; keys: string[] }> {
  const taken = [...new Set(keys)]
  const parts = new Map<string, UnitBox[]>()
  for (let round = 0; ; round++) {
    for (const k of taken) if (!parts.has(k)) parts.set(k, await cell.partsOf(k))
    const boxes = taken.flatMap(k => parts.get(k)!)
    if (!boxes.length) return { stored: 0, built: [], moved: [], keys: taken }
    const record = cell.record ? taken.filter(cell.record).flatMap(k => parts.get(k)!) : []
    try {
      const result = await rebuildBoxes(sql, dem, boxes, record)
      return { ...result, keys: taken }
    } catch (err) {
      if (!(err instanceof DeckConflict) || round + 1 >= CLASH_ROUNDS) throw err
      const holders = [...new Set(err.anchors.map(cell.keyOf))].filter(k => !taken.includes(k))
      if (!holders.length) throw err
      taken.push(...holders)
    }
  }
}
