/**
 * The way through every tunnel, kept in tunnel_bores by Build Tunnel Cuts and
 * Update Tunnel Cuts once the cuts it starts from are stored.
 *
 * A tunnel's height hangs on all it joins and crosses, so it is always solved
 * with its whole network, wherever that runs to: any run gives a tunnel the
 * same heights, whatever box it was asked for.
 */
import type postgres from 'postgres'
import type { Dem } from '../src/lib/bridge-decks/dem'
import { mercator, unprojected, type Point } from '../src/lib/bridge-mesh/decks'
import { kindOf } from '../src/lib/tunnel-cuts/build'
import { layOut, pieces, solveBores, type BoreWay, type Mouth } from '../src/lib/tunnel-cuts/bores'
import type { BoreKind } from '../src/lib/tunnel-cuts/tunnels'
import { REACH, waterDepth } from '../src/lib/tunnel-cuts/water'
import { isWay, toWay, tunnelTag, tunnelsIn, wayColumns, type WayRow } from '../src/lib/tunnel-cuts/way-rows'
import { nodeHeights } from './bridge-deck-cells'

type Sql = postgres.Sql
export type Box = [number, number, number, number]

/** Tunnels started from at once. */
const BATCH = 100
/** Ways whose ground is read at once: a decoded terrain tile is about 1 MB. */
const GROUND_BATCH = 16
/** Metres around a tunnel's end its cut's portal lies within. */
const PORTAL = 200

const degrees = (metres: number) => metres / 111320
const keyOf = (p: Point) => `${p[0].toFixed(10)},${p[1].toFixed(10)}`
const metresOf = (v: string | null) => (v && /^\s*\d+(\.\d+)?\s*(m|metres|meters)?\s*$/.test(v) ? Number.parseFloat(v) : undefined)

type Tunnel = BoreWay & { id: number }

/** Every tunnel underground that `ids` join or cross, and those that these do, and so on. */
async function network(sql: Sql, ids: number[]): Promise<Tunnel[]> {
  const found = new Map<number, Tunnel>()
  for (let from = ids; from.length;) {
    const rows: Array<WayRow & { width: string | null; lanes: string | null }> = await sql`
      SELECT DISTINCT ON (g.osm_id) ${wayColumns(sql)}, g.tags->>'width' AS width, g.tags->>'lanes' AS lanes
      FROM geo_places a JOIN geo_places g ON g.geom && a.geom AND ST_Intersects(g.geom, a.geom)
      WHERE a.osm_type = 'W' AND a.osm_id = ANY(${from}::bigint[])
        AND g.osm_type = 'W' AND g.tags->>'layer' LIKE '-%' AND (${tunnelTag(sql)}) AND ${isWay(sql)}`
    from = []
    for (const r of rows) {
      const way = toWay(r)
      if (way?.id === undefined || found.has(way.id)) continue
      found.set(way.id, { ...way, id: way.id, width: metresOf(r.width) || undefined, lanes: Number.parseInt(r.lanes ?? '') || undefined })
      if (!ids.includes(way.id)) from.push(way.id)
    }
  }
  // In one order whatever was asked for, so sums come out the same to the last bit.
  return [...found.values()].sort((a, b) => a.id - b.id)
}

/** The cuts whose portal lies near an end of these tunnels. */
async function mouthsOf(sql: Sql, tunnels: Tunnel[]): Promise<Mouth[]> {
  const ends = tunnels.flatMap(t => [t.points[0], t.points.at(-1)!]).map(unprojected)
  const rows: Array<{ kind: BoreKind; at: number; floor: number[]; edges: [number, number]; coords: [number, number][] }> = await sql`
    SELECT DISTINCT ON (c.id) c.kind, c.at, c.floor, c.edges, ST_AsGeoJSON(c.geom, 15)::json->'coordinates' AS coords
    FROM unnest(${ends.map(p => p[0])}::float8[], ${ends.map(p => p[1])}::float8[]) AS e(lng, lat)
    JOIN tunnel_cuts c ON c.anchor && ST_Expand(ST_SetSRID(ST_MakePoint(e.lng, e.lat), 4326), ${degrees(PORTAL)} / GREATEST(0.1, cos(radians(e.lat))), ${degrees(PORTAL)})`
  return rows.map(r => ({ kind: r.kind, line: r.coords.slice(r.at).map(mercator), floor: r.floor.slice(r.at), edges: r.edges }))
}

/** Where these tunnels' ends run on into a way of their kind that is not underground. */
async function openEnds(sql: Sql, tunnels: Tunnel[]): Promise<Set<string>> {
  const ends = tunnels.flatMap(t => [t.points[0], t.points.at(-1)!])
  const at = ends.map(unprojected)
  const rows: Array<WayRow & { n: number }> = await sql`
    SELECT e.n::int AS n, ${wayColumns(sql)}
    FROM unnest(${at.map(p => p[0])}::float8[], ${at.map(p => p[1])}::float8[]) WITH ORDINALITY AS e(lng, lat, n)
    JOIN geo_places g ON g.geom && ST_Expand(ST_SetSRID(ST_MakePoint(e.lng, e.lat), 4326), 1e-7)
      AND ST_DWithin(g.geom, ST_SetSRID(ST_MakePoint(e.lng, e.lat), 4326), 1e-7)
    WHERE ${isWay(sql)} AND NOT ((${tunnelTag(sql)}) AND COALESCE(g.tags->>'layer', '') LIKE '-%')`
  return new Set(rows.flatMap(r => {
    const way = toWay(r)
    return way ? [`${kindOf(way.cls)}:${keyOf(ends[r.n - 1])}`] : []
  }))
}

/** The water these tunnels pass under: areas joined up where they meet, and coastlines. */
async function waterOver(sql: Sql, tunnels: Tunnel[]) {
  const ids = tunnels.map(t => t.id)
  const areas: Array<{ coords: [number, number][][] }> = await sql`
    WITH touched AS (
      SELECT DISTINCT ON (g.osm_type, g.osm_id) g.geom
      FROM geo_places t JOIN geo_places g ON g.geom && t.geom AND ST_Intersects(g.geom, t.geom)
      WHERE t.osm_type = 'W' AND t.osm_id = ANY(${ids}::bigint[]) AND g.geom_type = 'area'
        AND (g.tags->>'natural' = 'water' OR g.tags->>'waterway' = 'riverbank'))
    SELECT ST_AsGeoJSON(d.geom)::json->'coordinates' AS coords
    FROM (SELECT (ST_Dump(ST_Union(geom))).geom FROM touched) d WHERE GeometryType(d.geom) = 'POLYGON'`
  // An island is an area, the land inside: its outline, run round the other way from a hole's, has the sea on its right.
  // Any coast near enough to tell the sea from the land, however far out the tunnel runs.
  const coasts: Array<{ coords: [number, number][] }> = await sql`
    SELECT DISTINCT ON (g.osm_type, g.osm_id) 
      ST_AsGeoJSON(CASE WHEN g.geom_type = 'area' THEN ST_ExteriorRing(ST_ForcePolygonCCW(g.geom)) ELSE g.geom END)::json->'coordinates' AS coords
    FROM geo_places t JOIN geo_places g ON g.geom && ST_Expand(t.geom, ${degrees(4 * REACH)})
    WHERE t.osm_type = 'W' AND t.osm_id = ANY(${ids}::bigint[]) AND g.tags->>'natural' = 'coastline' AND GeometryType(g.geom) IN ('LINESTRING', 'POLYGON')`
  return waterDepth(areas.map(a => a.coords.map(ring => ring.map(mercator))), coasts.map(c => c.coords.map(mercator)))
}

/** Solves and stores the whole networks these tunnels belong to; the ways done. */
export async function buildNetworks(sql: Sql, dem: Dem, ids: number[]): Promise<Set<number>> {
  const tunnels = await network(sql, ids)
  if (tunnels.length) {
    const laid = layOut(tunnels, await mouthsOf(sql, tunnels))
    const heights = new Map<string, number>()
    for (let i = 0; i < laid.length; i += GROUND_BATCH) {
      const points = laid.slice(i, i + GROUND_BATCH).flatMap(l => l.points)
      await dem.load(points)
      for (const p of points) heights.set(keyOf(p), dem.at(p))
    }
    const open = await openEnds(sql, tunnels)
    const water = await waterOver(sql, tunnels)
    const tagged = new Map([...(await nodeHeights(sql, tunnels.map(t => String(t.id))))].map(([k, h]) => [keyOf(mercator(k.split(',').map(Number) as [number, number])), h]))
    const bores = solveBores(laid, {
      ground: p => heights.get(keyOf(p)) ?? NaN, water,
      open: (p, kind) => open.has(`${kind}:${keyOf(p)}`), known: p => tagged.get(keyOf(p)),
    })
    const rows = bores.flatMap(b => pieces(b).map((p, piece) => ({
      way: b.way, piece, kind: b.kind, half: b.half, headroom: b.headroom, floor: p.floor, starts: p.open[0], ends: p.open[1],
      line: `LINESTRING(${p.points.map(q => unprojected(q).join(' ')).join(',')})`,
    })))
    await sql.begin(async rawTx => {
      const tx = rawTx as unknown as Sql
      await tx`DELETE FROM tunnel_bores WHERE way = ANY(${tunnels.map(t => t.id)}::bigint[])`
      for (let i = 0; i < rows.length; i += 500)
        await tx`
          INSERT INTO tunnel_bores (way, piece, kind, half, headroom, floor, starts, ends, geom)
          SELECT r.way, r.piece, r.kind, r.half, r.headroom, r.floor, r.starts, r.ends, ST_GeomFromText(r.line, 4326)
          FROM jsonb_to_recordset(${tx.json(rows.slice(i, i + 500))}::jsonb)
            AS r(way bigint, piece int, kind text, half real, headroom real, floor real[], starts boolean, ends boolean, line text)`
    })
  }
  return new Set(tunnels.map(t => t.id))
}

/** Rebuilds the bores of every tunnel in these boxes, in degrees, and drops those no tunnel is left for; tunnels solved. */
export async function buildBores(sql: Sql, dem: Dem, boxes: Box[], skip = new Set<number>()): Promise<number> {
  let solved = 0
  for (const box of boxes) {
    const ids = [...new Set((await tunnelsIn(sql, box, { underground: true })).flatMap(t => (t.id === undefined ? [] : [t.id])))].sort((a, b) => a - b)
    // What such a tunnel stood by is solved again without it.
    const gone: Array<{ way: string; beside: string[] }> = await sql`
      WITH stale AS (
        DELETE FROM tunnel_bores b WHERE b.geom && ST_MakeEnvelope(${box[0]}, ${box[1]}, ${box[2]}, ${box[3]}, 4326) AND b.way <> ALL(${ids}::bigint[])
          AND NOT EXISTS (SELECT 1 FROM geo_places g WHERE g.osm_type = 'W' AND g.osm_id = b.way AND g.tags->>'layer' LIKE '-%' AND (${tunnelTag(sql)}))
        RETURNING b.way, b.geom)
      SELECT s.way::text AS way, array_remove(array_agg(DISTINCT n.way::text), NULL) AS beside
      FROM stale s LEFT JOIN tunnel_bores n ON n.geom && s.geom AND ST_Intersects(n.geom, s.geom) AND n.way <> s.way
      GROUP BY s.way`
    const orphaned = new Set(gone.map(g => Number(g.way)))
    const wanted = [...new Set([...ids, ...gone.flatMap(g => g.beside.map(Number)).filter(w => !orphaned.has(w))])]
    for (let i = 0; i < wanted.length; i += BATCH) {
      const next = wanted.slice(i, i + BATCH).filter(id => !skip.has(id))
      if (!next.length) continue
      const done = await buildNetworks(sql, dem, next)
      for (const id of [...done, ...next]) skip.add(id)
      solved += done.size
    }
  }
  return solved
}

/** Whether tunnel_bores exists yet; a database keeps its older tables until the views file runs again. */
export async function boresMissing(sql: Sql): Promise<boolean> {
  const [{ found }] = await sql`SELECT to_regclass('tunnel_bores') IS NOT NULL AS found`
  return !found
}
