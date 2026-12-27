import postgres from 'postgres'
import { drizzle } from 'drizzle-orm/postgres-js'
import { readFileSync } from 'fs'
import { join } from 'path'
import { envNumber } from './config/env'

export const dbUrl = process.env.DATABASE_URL || 'postgresql://barrelman:barrelman@localhost:5434/barrelman'

/**
 * Statement timeout for the API query pool.
 *
 * Autocomplete fires one request per keystroke and nothing cancels the
 * abandoned ones. postgres-js does support cancellation, but the search layers
 * issue their queries through drizzle's db.execute(), which doesn't hand back
 * the query object you'd need to call .cancel() on — so a keystroke the user
 * has already typed past keeps its connection until the query finishes. With a
 * pool of 10, typing one 8-character word measured 34s of wall time before the
 * fast path landed. This timeout is the blunt backstop: any query slower than
 * it is already too slow to render, so cut it loose rather than let it starve
 * the pool. Wiring real per-query cancellation (bypassing db.execute for the
 * search layers, and honouring the request's AbortSignal) would free the
 * connection immediately and is the better long-term fix.
 *
 * Set BARRELMAN_STATEMENT_TIMEOUT_MS=0 to disable.
 */
const STATEMENT_TIMEOUT_MS = envNumber('BARRELMAN_STATEMENT_TIMEOUT_MS', 10_000)

/**
 * Postgres NOTICEs go to stderr, not stdout.
 *
 * postgres-js logs them with console.log by default, and `CREATE TABLE IF NOT
 * EXISTS` emits one ("relation already exists, skipping") on every run after
 * the first — so any schema-ensuring code path prints nine lines of object dump
 * to stdout. That is merely noisy in the server, but `src/config/regions.ts` is
 * also a CLI whose stdout the bash importers parse:
 *
 *   OSM_EXTRACTS="$(bun run src/config/regions.ts osm-extracts)"
 *
 * With notices on stdout that variable holds the dump *and* the URLs, `read -ra`
 * splits it into ~20 tokens, and run-import.sh takes its multi-extract branch
 * and wgets "{" as a URL. The import then fails on a zero-byte PBF.
 *
 * Notices are diagnostics, never data. stderr is where they belong.
 */
export const onnotice = (notice: unknown) => {
  const message = (notice as { message?: string })?.message
  if (message) console.error(`[pg notice] ${message}`)
}

/**
 * Pool sizes, and why there are two.
 *
 * The main pool serves search, tiles, spatial and transit queries, any of which
 * can hold a connection for seconds under load. Sign-in, session validation,
 * API-key lookup, credit spending and usage metering run on every authenticated
 * request, and before this split they queued behind those slow queries: a burst
 * of autocomplete traffic could make a key lookup wait out the whole statement
 * timeout. `accountsDb` gives them their own small pool so they never wait on
 * the geo workload.
 *
 * Both pools are lazy (postgres-js opens a connection only when a query needs
 * one), so the defaults cost nothing on an idle instance. Postgres's
 * max_connections is the stock 100 (Dockerfile.db and docker-compose.yml do not
 * raise it). The API and barrelman-ops each load this module, and so does any
 * bun import script a job runs in ops (one job at a time); Martin keeps a pool
 * of 20. Each API process also holds one long-lived connection outside both
 * pools for LISTEN (services/cache-bus.service.ts); ops and scripts do not
 * listen. In practice the defaults peak around 70-80, and the worst case is
 * 3 × (20 + 5) + 20 + 1 = 96 plus a few short-lived maintenance connections.
 * Raising either pool means checking that sum against max_connections.
 *
 * No transaction spans the two pools. Each account service runs its
 * transactions on `accountsDb` alone, and nothing geo-side touches account
 * tables, so moving a service between pools needs only its import changed.
 */
// Floored at 1: a pool of 0 would leave every query waiting forever.
const POOL_MAX = Math.max(1, Math.floor(envNumber('DB_POOL_MAX', 20)))
const ACCOUNTS_POOL_MAX = Math.max(1, Math.floor(envNumber('DB_ACCOUNTS_POOL_MAX', 5)))

export const connection = postgres(dbUrl, {
  max: POOL_MAX,
  connection: { statement_timeout: STATEMENT_TIMEOUT_MS },
  onnotice,
})
export const db = drizzle(connection)

/** Account, auth, billing and metering queries. Same timeout as the main pool. */
export const accountsConnection = postgres(dbUrl, {
  max: ACCOUNTS_POOL_MAX,
  connection: { statement_timeout: STATEMENT_TIMEOUT_MS },
  onnotice,
})
export const accountsDb = drizzle(accountsConnection)

/**
 * A short-lived connection with no statement timeout, for schema DDL and
 * maintenance.
 *
 * These legitimately run for minutes — the GiST trigram index below takes
 * several on a fresh 21M-row import, and the enrichment backfill in
 * lib/search-enrichment.ts longer still — so they must not inherit the API
 * pool's timeout. Callers own the lifecycle and should `end()` when done.
 */
export function maintenanceConnection(max = 1) {
  return postgres(dbUrl, { max, connection: { statement_timeout: 0 }, onnotice })
}

/**
 * How long startup DDL waits for a table lock before giving up.
 *
 * An OSM update holds a write lock on geo_places for hours, and DDL that wants
 * a stronger lock queues behind it — the API then never starts listening, and
 * every other query on the table queues behind the DDL. On 2026-10-09 that kept
 * an API down for as long as the update's backfill ran. Waiting a few seconds
 * and moving on costs nothing: the objects already exist on any instance that
 * has had an import, and the next restart tries again.
 */
const STARTUP_LOCK_TIMEOUT = '5s'

/** Postgres's code for a lock_timeout expiring. */
const LOCK_NOT_AVAILABLE = '55P03'

/**
 * Run startup DDL on an untimed connection, then release it.
 *
 * A table locked by a running job defers the DDL to the next start rather
 * than failing it: every caller runs in a top-level await, so a throw here
 * would crash the API and restart it into the same lock. Any other error is
 * still thrown.
 */
async function runDdl(statements: string): Promise<void> {
  const client = maintenanceConnection()
  try {
    await client.unsafe(`SET lock_timeout = '${STARTUP_LOCK_TIMEOUT}';\n${statements}`)
  } catch (err) {
    if ((err as { code?: string })?.code !== LOCK_NOT_AVAILABLE) throw err
    const first = statements.trim().split('\n')[0].slice(0, 80)
    console.warn(`[schema] a table is locked by a running job; deferred to the next start: ${first}`)
  } finally {
    await client.end({ timeout: 5 })
  }
}

/** Guarded: the view only works where the server preloads the library, and an image without the extension must still start. */
export const STAT_STATEMENTS_DDL = `
  DO $stat$
  BEGIN
    IF position('pg_stat_statements' in current_setting('shared_preload_libraries')) > 0 THEN
      CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
    END IF;
  EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'pg_stat_statements not created: %', SQLERRM;
  END $stat$;`

export async function ensureStatStatements() {
  await runDdl(STAT_STATEMENTS_DDL)
}

/**
 * Ensure the script_runs history table exists. Records one row per completed
 * console job so we can estimate runtime (ETA / progress bar) for future runs.
 * Best-effort operator metadata — safe to truncate, never load-bearing.
 */
export async function ensureScriptRunsSchema() {
  await runDdl(`
    CREATE TABLE IF NOT EXISTS script_runs (
      id UUID PRIMARY KEY,
      script_id TEXT NOT NULL,
      status TEXT NOT NULL,
      started_at TIMESTAMPTZ NOT NULL,
      ended_at TIMESTAMPTZ,
      duration_ms INTEGER,
      exit_code INTEGER
    );
    CREATE INDEX IF NOT EXISTS script_runs_script_idx
      ON script_runs (script_id, started_at DESC);
  `)
}

/** Whether a relation exists, so DDL that targets it can be skipped safely. */
async function relationExists(name: string): Promise<boolean> {
  const client = maintenanceConnection()
  try {
    const [row] = await client`SELECT to_regclass(${name}) IS NOT NULL AS present`
    return Boolean(row?.present)
  } catch {
    return false
  } finally {
    await client.end({ timeout: 5 })
  }
}

/**
 * Ensure post-import columns exist on the geo_places table.
 *
 * osm2pgsql creates the base columns (id, osm_type, osm_id, name, names,
 * tags, categories, centroid, geom, geom_type, admin_level).  The remaining
 * columns are normally added by `import/post-import.sql`, but if that script
 * hasn't been run yet (e.g. fresh import, dev setup), SELECT queries that
 * reference the missing columns will fail.
 *
 * This function adds the columns idempotently (ADD COLUMN IF NOT EXISTS) so
 * the API can start cleanly even before the full post-import pipeline runs.
 *
 * On a brand-new instance geo_places does not exist at all — osm2pgsql creates
 * it during the first OSM import. `ADD COLUMN IF NOT EXISTS` still throws 42P01
 * against a missing table, and because this runs in a top-level await it took
 * the process down and crash-looped the container. That is the state every
 * fresh deployment boots into, and the import is started from the console the
 * API itself serves, so the crash made it unrecoverable without a shell. Skip
 * the DDL until the table is there; the next restart picks it up.
 */
export async function ensureSchema() {
  if (!(await relationExists('public.geo_places'))) {
    console.log('[schema] geo_places not present yet — skipping post-import DDL until the first OSM import')
    return
  }

  const missing = await missingPostImportSchema()
  if (missing.length) await runDdl(missing.join('\n'))

  await ensureDetailViews()
  await ensureBrandCatalogSchema()

  // Not awaited: each view is a spatial join over the whole region and takes
  // minutes on a large extract. Startup must not wait on them.
  void populateMaterializedViews()
  void buildStatePartsIfEmpty()
}

/** Cut the states /route lists into state_parts, once, where it is missing or empty. The OSM import and update keep it current. */
async function buildStatePartsIfEmpty() {
  const client = maintenanceConnection()
  try {
    const [{ present }] = await client`SELECT to_regclass('state_parts') IS NOT NULL AS present`
    if (present && (await client`SELECT 1 FROM state_parts LIMIT 1`).length) return
    await client.unsafe(readFileSync(join(import.meta.dir, '../import/build-state-parts.sql'), 'utf-8'))
  } catch (err) {
    console.error('[schema] could not build state_parts:', err)
  } finally {
    await client.end({ timeout: 5 })
  }
}

/** Columns the post-import pipeline adds to geo_places, and their types. */
const POST_IMPORT_COLUMNS: Record<string, string> = {
  name_abbrev: 'TEXT',
  codes: 'TEXT[]',
  address: 'JSONB',
  hours: 'TEXT',
  phones: 'TEXT[]',
  websites: 'TEXT[]',
  area_m2: 'REAL',
  parent_context: 'TEXT',
  updated_at: 'TIMESTAMPTZ DEFAULT NOW()',
}

/** Indexes on geo_places that startup ensures exist. */
const POST_IMPORT_INDEXES: Record<string, string> = {
  // Indexes for the codes and name_abbrev search layers. Without these, the
  // codes (@> array) and name_abbrev (= text) queries fall back to sequential
  // scans on the full table.
  geo_places_codes_idx:
    'CREATE INDEX IF NOT EXISTS geo_places_codes_idx ON geo_places USING GIN (codes) WHERE codes IS NOT NULL;',
  geo_places_name_abbrev_idx:
    'CREATE INDEX IF NOT EXISTS geo_places_name_abbrev_idx ON geo_places (name_abbrev) WHERE name_abbrev IS NOT NULL;',
  // GiST trigram index for the Layer-2 fuzzy search (search.service.ts). That
  // layer uses the KNN distance operator (name <-> query) with ORDER BY ... <->
  // ... LIMIT, which ONLY a GiST trigram index can serve. The GIN trigram index
  // supports % / ILIKE but NOT <->, so without this every fuzzy query degrades
  // to a parallel sequential scan (~45s on 21M rows), which silently blows past
  // the API search timeout and returns no place results.
  //
  // siglen=128: the default 12-byte signatures are too lossy at ~2M named rows
  // (335ms-1.3s per query); 128-byte signatures cut that to tens of ms at the
  // cost of a larger index. Replaces the old geo_places_name_gist_trgm_idx.
  geo_places_name_gist_trgm_sig128_idx:
    'CREATE INDEX IF NOT EXISTS geo_places_name_gist_trgm_sig128_idx ON geo_places USING gist (name gist_trgm_ops(siglen=128)) WHERE name IS NOT NULL;',
}

/**
 * The post-import DDL geo_places still needs, as statements.
 *
 * Read from the catalogs, which takes no lock on the table. ALTER TABLE and
 * CREATE INDEX both lock geo_places before they check IF NOT EXISTS, so on an
 * instance where everything is already there, running them anyway only means
 * queueing behind whatever job is writing to the table.
 */
async function missingPostImportSchema(): Promise<string[]> {
  const client = maintenanceConnection()
  try {
    const columns = new Set((await client<{ name: string }[]>`
      SELECT column_name AS name FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'geo_places'
    `).map((r) => r.name))
    const indexes = new Set((await client<{ name: string }[]>`
      SELECT indexname AS name FROM pg_indexes
      WHERE schemaname = 'public' AND tablename = 'geo_places'
    `).map((r) => r.name))

    const addColumns = Object.entries(POST_IMPORT_COLUMNS)
      .filter(([name]) => !columns.has(name))
      .map(([name, type]) => `ADD COLUMN IF NOT EXISTS ${name} ${type}`)
    return [
      ...(addColumns.length ? [`ALTER TABLE geo_places ${addColumns.join(', ')};`] : []),
      ...Object.entries(POST_IMPORT_INDEXES)
        .filter(([name]) => !indexes.has(name))
        .map(([, ddl]) => ddl),
    ]
  } finally {
    await client.end({ timeout: 5 })
  }
}

/**
 * Create the map detail tile views (parking surfaces, trees, tree rows, street
 * furniture) that Martin serves.
 *
 * These are also created by `scripts/import-osm.sh`, which covers a fresh
 * install — but only a re-import would create them on an instance that already
 * has its OSM data, and a re-import is a multi-hour job nobody runs to pick up
 * a view. Creating them at startup is what makes an upgrade self-healing, and a
 * view is cheap to define: no data is read or written.
 *
 * Doing it here also keeps `martin-config.yaml` and the database in step. A
 * source named in that file whose relation is missing is the one failure mode
 * worth avoiding: the operator note in the deployed config records Martin
 * treating an unresolved source as fatal and crash-looping, which takes every
 * other layer down with it, and the config's own pmtiles comment documents the
 * same behaviour for a missing .pmtiles file. Creating the views before Martin
 * is ever pointed at them sidesteps the question entirely.
 *
 * The SQL file stays the single source of truth — this reads the same one the
 * import script and the console task run, rather than restating it here.
 */
async function ensureDetailViews() {
  // Each file on its own, so a failure in one costs only its layers.
  for (const file of ['create-detail-views.sql', 'create-indoor-views.sql', 'create-bike-suitability.sql']) {
    try {
      const path = join(import.meta.dir, '../import', file)
      await runDdl(readFileSync(path, 'utf-8'))
    } catch (err) {
      // Never block startup on this. A failure here costs the detail layers;
      // throwing would cost the whole API.
      console.error(`[schema] could not create map views from ${file}:`, err)
    }
  }
}

/** Layers stored as tables by `refresh_stored_layer` (import/create-detail-views.sql). */
const STORED_LAYERS = [
  'buildings_3d', 'coaster_tracks', 'parking_areas', 'street_trees', 'tree_rows', 'woods',
  'object_lines', 'stairs', 'object_areas', 'golf_features', 'ski_features', 'sport_tracks',
  'play_seating', 'wind_turbines', 'street_objects', 'tall_structures',
  'substations', 'airfields', 'raceways', 'street_furniture',
]

/**
 * Fill the stored map layers that have nothing current to serve.
 *
 * `create-detail-views.sql` creates the materialized views WITH NO DATA and
 * the stored layers as empty tables so startup stays cheap, and the import and
 * update scripts refresh them. Neither covers an existing instance upgrading
 * without a re-import, so an empty view is filled here, once, in the
 * background, and so is a stored layer never built or built from an older
 * definition. A relation from before a layer was stored keeps serving and is
 * left to those scripts to replace.
 */
async function populateMaterializedViews() {
  const client = maintenanceConnection()
  try {
    for (const view of ['sport_pitches', 'indoor_features', 'fixtures', 'aboriginal_lands', 'campus_labels']) {
      try {
        const rows = await client<{ populated: boolean }[]>`
          SELECT relispopulated AS populated FROM pg_class WHERE relname = ${view} AND relkind = 'm'
        `
        if (rows.length === 0 || rows[0].populated) continue
        await client.unsafe(`REFRESH MATERIALIZED VIEW ${view}`)
      } catch (err) {
        // A failure costs that one layer; throwing from an un-awaited task
        // would take the process down.
        console.error(`[schema] could not populate ${view}:`, err)
      }
    }
    for (const layer of STORED_LAYERS) {
      try {
        const [row] = await client<{ stale: boolean }[]>`
          SELECT (c.relkind = 'r' AND obj_description(c.oid, 'pg_class')
                    IS DISTINCT FROM obj_description(to_regclass(${layer + '_live'}), 'pg_class'))
                 OR (c.relkind = 'm' AND NOT c.relispopulated) AS stale
          FROM pg_class c WHERE c.oid = to_regclass(${layer})
        `
        if (row?.stale) await client`SELECT refresh_stored_layer(${layer})`
      } catch (err) {
        console.error(`[schema] could not build ${layer}:`, err)
      }
    }
  } finally {
    await client.end({ timeout: 5 })
  }
}

/**
 * Create the brand catalog materialized view (geo_brands) and its indexes.
 *
 * One row per distinct brand — keyed by the brand:wikidata QID when present,
 * otherwise the normalized `brand` name ("name:<lower>"). It powers brand
 * autocomplete ("McDonald's" → a brand suggestion) and the "see all locations
 * of this brand" browse.
 *
 * Created empty here (WITH NO DATA) so startup stays cheap; population and
 * subsequent refreshes happen in the background via ensureSearchEnrichment().
 * The unique index on brand_key is required for REFRESH ... CONCURRENTLY.
 */
export async function ensureBrandCatalogSchema() {
  await runDdl(`
    CREATE MATERIALIZED VIEW IF NOT EXISTS geo_brands AS
    WITH branded AS (
      SELECT
        COALESCE(
          NULLIF(tags->>'brand:wikidata', ''),
          'name:' || lower(regexp_replace(trim(tags->>'brand'), '\\s+', ' ', 'g'))
        )                                        AS brand_key,
        NULLIF(tags->>'brand:wikidata', '')      AS wikidata,
        tags->>'brand'                           AS brand_name,
        categories[1]                            AS category,
        centroid
      FROM geo_places
      WHERE tags ? 'brand' AND name IS NOT NULL
    )
    SELECT
      brand_key,
      mode() WITHIN GROUP (ORDER BY brand_name)  AS name,
      max(wikidata)                              AS wikidata,
      count(*)::int                              AS location_count,
      mode() WITHIN GROUP (ORDER BY category)    AS category,
      ST_Y(ST_Centroid(ST_Collect(centroid)))    AS rep_lat,
      ST_X(ST_Centroid(ST_Collect(centroid)))    AS rep_lng
    FROM branded
    GROUP BY brand_key
    HAVING count(*) >= 2
    WITH NO DATA;

    -- Unique key REQUIRED for REFRESH MATERIALIZED VIEW CONCURRENTLY.
    CREATE UNIQUE INDEX IF NOT EXISTS geo_brands_key_idx
      ON geo_brands (brand_key);
    -- Trigram index over the display name for prefix + fuzzy autocomplete.
    CREATE INDEX IF NOT EXISTS geo_brands_name_trgm_idx
      ON geo_brands USING gin (name gin_trgm_ops);
    -- Popular-first ordering / tie-break.
    CREATE INDEX IF NOT EXISTS geo_brands_count_idx
      ON geo_brands (location_count DESC);

    -- Brand logos + descriptions resolved from Wikidata (P154 + descriptions),
    -- keyed by the brand:wikidata QID. A plain TABLE (not part of the matview)
    -- so it persists across REFRESH MATERIALIZED VIEW; populated in the
    -- background by lib/brand-logos.ts and LEFT JOINed by the /brands queries.
    CREATE TABLE IF NOT EXISTS brand_logos (
      wikidata TEXT PRIMARY KEY,
      logo_url TEXT,
      description TEXT,
      fetched_at TIMESTAMPTZ DEFAULT NOW()
    );

    -- The logo file's Commons licence (lib/commons-logo.ts), read when the
    -- logo is resolved and backfilled for rows from before these columns.
    -- logo_meta_at is NULL until Commons has been asked.
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_file TEXT;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_license TEXT;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_license_url TEXT;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_artist TEXT;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_attribution_required BOOLEAN;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_public_domain BOOLEAN;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_trademarked BOOLEAN;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_page_url TEXT;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_download_url TEXT;
    ALTER TABLE brand_logos ADD COLUMN IF NOT EXISTS logo_meta_at TIMESTAMPTZ;

    -- Logo images, fetched from Commons the first time /brand-logos asks for
    -- one and served from here after. Keyed by Commons file name, so brands
    -- sharing a logo share a row. Logos are a few KB each, so the database is
    -- a simpler home than a volume: it is already shared by every API
    -- replica and needs no mount.
    CREATE TABLE IF NOT EXISTS brand_logo_files (
      file TEXT PRIMARY KEY,
      content_type TEXT NOT NULL,
      bytes BYTEA NOT NULL,
      etag TEXT NOT NULL,
      fetched_at TIMESTAMPTZ DEFAULT NOW()
    );
  `)
}

/**
 * Ensure GTFS transit tables exist.
 *
 * Creates the tables for GTFS stop/route data used by the transit routing
 * endpoints. Idempotent — safe to call on every startup.
 */
export async function ensureGtfsSchema() {
  await runDdl(`
    CREATE TABLE IF NOT EXISTS gtfs_feeds (
      id SERIAL PRIMARY KEY,
      feed_id TEXT NOT NULL UNIQUE,
      onestop_id TEXT,
      name TEXT,
      url TEXT,
      region TEXT,
      stop_count INTEGER DEFAULT 0,
      route_count INTEGER DEFAULT 0,
      rt_urls JSONB,
      imported_at TIMESTAMPTZ DEFAULT NOW()
    );

    -- Add rt_urls column if it doesn't exist (for existing installs)
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS rt_urls JSONB;

    -- Licence terms as Transitland publishes them (yes/no/unknown answers),
    -- recorded at discovery and by the "Refresh Feed Licences" task. NULL means
    -- nothing is on record, which GTFS_LICENCE_POLICY treats as allowed.
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_spdx TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_url TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_use_without_attribution TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_create_derived_product TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_redistribution_allowed TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_commercial_use_allowed TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_share_alike_optional TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_attribution_text TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_attribution_instructions TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS license_fetched_at TIMESTAMPTZ;

    -- The upstream version last imported, which the nightly drift check compares
    -- against Transitland's, and whether MOTIS has yet to be rebuilt with it.
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS feed_version_sha TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS feed_version_fetched_at TIMESTAMPTZ;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS feed_service_print TEXT;
    ALTER TABLE gtfs_feeds ADD COLUMN IF NOT EXISTS motis_pending BOOLEAN NOT NULL DEFAULT FALSE;

    CREATE TABLE IF NOT EXISTS gtfs_stops (
      id SERIAL PRIMARY KEY,
      stop_id TEXT NOT NULL,
      feed_id TEXT NOT NULL,
      stop_name TEXT,
      stop_code TEXT,
      stop_lat DOUBLE PRECISION NOT NULL,
      stop_lon DOUBLE PRECISION NOT NULL,
      location_type INTEGER DEFAULT 0,
      parent_station TEXT,
      wheelchair_boarding INTEGER DEFAULT 0,
      platform_code TEXT,
      geom GEOMETRY(Point, 4326)
    );

    CREATE UNIQUE INDEX IF NOT EXISTS gtfs_stops_feed_stop_idx
      ON gtfs_stops (feed_id, stop_id);
    CREATE INDEX IF NOT EXISTS gtfs_stops_geom_idx
      ON gtfs_stops USING GIST (geom);
    -- The walking-transfer join uses ST_DWithin(geom::geography, …); without a
    -- GiST index on the geography cast the planner falls back to a full
    -- cartesian nested loop (77k² pairs → hangs for tens of minutes). This
    -- functional index makes that join an index nested loop (~seconds).
    CREATE INDEX IF NOT EXISTS gtfs_stops_geog_idx
      ON gtfs_stops USING GIST ((geom::geography))
      WHERE (location_type = 0 OR location_type IS NULL);
    CREATE INDEX IF NOT EXISTS gtfs_stops_feed_id_idx
      ON gtfs_stops (feed_id);
    CREATE INDEX IF NOT EXISTS gtfs_stops_parent_idx
      ON gtfs_stops (parent_station);
    CREATE INDEX IF NOT EXISTS gtfs_stops_name_idx
      ON gtfs_stops (stop_name);

    CREATE TABLE IF NOT EXISTS gtfs_routes (
      id SERIAL PRIMARY KEY,
      route_id TEXT NOT NULL,
      feed_id TEXT NOT NULL,
      agency_id TEXT,
      agency_name TEXT,
      route_short_name TEXT,
      route_long_name TEXT,
      route_type INTEGER NOT NULL,
      route_color TEXT,
      route_text_color TEXT,
      route_url TEXT
    );

    CREATE UNIQUE INDEX IF NOT EXISTS gtfs_routes_feed_route_idx
      ON gtfs_routes (feed_id, route_id);
    CREATE INDEX IF NOT EXISTS gtfs_routes_feed_id_idx
      ON gtfs_routes (feed_id);
    -- A bare route_id, no feed: what /transit/resolve-route starts from
    -- (a map tile knows the id and not the feed it belongs to), and the
    -- cross-feed fallback in route detail.
    CREATE INDEX IF NOT EXISTS gtfs_routes_route_id_idx
      ON gtfs_routes (route_id);

    CREATE TABLE IF NOT EXISTS gtfs_stop_routes (
      id SERIAL PRIMARY KEY,
      feed_id TEXT NOT NULL,
      stop_id TEXT NOT NULL,
      route_id TEXT NOT NULL
    );

    CREATE UNIQUE INDEX IF NOT EXISTS gtfs_stop_routes_uniq_idx
      ON gtfs_stop_routes (feed_id, stop_id, route_id);
    CREATE INDEX IF NOT EXISTS gtfs_stop_routes_stop_idx
      ON gtfs_stop_routes (feed_id, stop_id);
    CREATE INDEX IF NOT EXISTS gtfs_stop_routes_route_idx
      ON gtfs_stop_routes (feed_id, route_id);

    -- Distinct trip patterns: the ordered station sequence each route runs,
    -- one row per (route, direction, sequence). Stop ids are normalised to the
    -- parent station (COALESCE(parent_station, stop_id)) so platform-vs-station
    -- granularity doesn't matter, and stored as a comma-delimited, comma-bounded
    -- string so a leg's board→alight run is a plain substring (strpos) match —
    -- which is inherently direction-correct (the opposite direction is the
    -- reversed sequence). Powers "every line that runs this segment directly",
    -- independent of which ones MOTIS happened to surface.
    CREATE TABLE IF NOT EXISTS gtfs_trip_patterns (
      id SERIAL PRIMARY KEY,
      feed_id TEXT NOT NULL,
      route_id TEXT NOT NULL,
      direction_id INTEGER,
      stop_seq TEXT NOT NULL,
      trip_count INTEGER NOT NULL DEFAULT 0
    );

    ALTER TABLE gtfs_trip_patterns
      ADD COLUMN IF NOT EXISTS trip_count INTEGER NOT NULL DEFAULT 0;

    CREATE INDEX IF NOT EXISTS gtfs_trip_patterns_feed_idx
      ON gtfs_trip_patterns (feed_id);

    CREATE INDEX IF NOT EXISTS gtfs_trip_patterns_route_idx
      ON gtfs_trip_patterns (feed_id, route_id);

    -- Agency-declared transfers (transfers.txt): the authoritative
    -- definition of which stations form one complex (e.g. Times Sq
    -- 1/2/3 <-> N/Q/R/W) and the minimum connection times. Used to
    -- aggregate the lines serving a station across its whole complex.
    CREATE TABLE IF NOT EXISTS gtfs_transfers (
      id SERIAL PRIMARY KEY,
      feed_id TEXT NOT NULL,
      from_stop_id TEXT NOT NULL,
      to_stop_id TEXT NOT NULL,
      transfer_type INTEGER DEFAULT 0,
      min_transfer_time INTEGER
    );

    CREATE UNIQUE INDEX IF NOT EXISTS gtfs_transfers_uniq_idx
      ON gtfs_transfers (feed_id, from_stop_id, to_stop_id);
    CREATE INDEX IF NOT EXISTS gtfs_transfers_from_idx
      ON gtfs_transfers (feed_id, from_stop_id);
    CREATE INDEX IF NOT EXISTS gtfs_transfers_to_idx
      ON gtfs_transfers (feed_id, to_stop_id);

    -- Route shapes: stores GTFS shapes as ordered coordinate arrays.
    -- shape_id from shapes.txt; coordinates stored as JSONB [[lng,lat], ...].
    CREATE TABLE IF NOT EXISTS gtfs_shapes (
      id SERIAL PRIMARY KEY,
      feed_id TEXT NOT NULL,
      shape_id TEXT NOT NULL,
      coordinates JSONB NOT NULL
    );

    CREATE UNIQUE INDEX IF NOT EXISTS gtfs_shapes_feed_shape_idx
      ON gtfs_shapes (feed_id, shape_id);
    CREATE INDEX IF NOT EXISTS gtfs_shapes_feed_id_idx
      ON gtfs_shapes (feed_id);

    -- Add shape_id column to routes (most common shape for each route,
    -- derived from trips.txt during import).
    ALTER TABLE gtfs_routes ADD COLUMN IF NOT EXISTS shape_id TEXT;

    -- bikes_allowed: 0=unknown, 1=at least one bike-allowed trip,
    -- 2=all trips allow bikes. Derived from trips.txt bikes_allowed field.
    ALTER TABLE gtfs_routes ADD COLUMN IF NOT EXISTS bikes_allowed INTEGER DEFAULT 0;

    -- Representative point per route (the centroid of its stops), for
    -- proximity ranking in the transit search layer. Written by
    -- updateRouteCentroids() after each feed import; backfilled at startup.
    ALTER TABLE gtfs_routes ADD COLUMN IF NOT EXISTS centroid GEOMETRY(Point, 4326);

    -- The transit search layer filters stops with pg_trgm's % operator; the
    -- geo_places layers already rely on the extension, but a fresh database
    -- reaches this DDL first.
    CREATE EXTENSION IF NOT EXISTS pg_trgm;
    CREATE INDEX IF NOT EXISTS gtfs_stops_name_trgm_idx
      ON gtfs_stops USING GIN (stop_name gin_trgm_ops);
    -- Prefix matches for the autocomplete variant of the stop layer — the
    -- trigram scan above costs ~90ms on common tokens, an order of magnitude
    -- over typeahead's budget; this serves LIKE 'q%' in ~4ms.
    CREATE INDEX IF NOT EXISTS gtfs_stops_name_lower_idx
      ON gtfs_stops (LOWER(stop_name) text_pattern_ops);
    -- Exact short-name lookups ("7", "Q") run on every 1-character keystroke
    -- (the micro-query path in search.service.ts); indexed they cost <1ms.
    CREATE INDEX IF NOT EXISTS gtfs_routes_short_name_lower_idx
      ON gtfs_routes (LOWER(route_short_name));

    -- GTFS stop → OSM object links, loaded from the stops.json portolan
    -- writes next to each tile pyramid (portolan-links.service.ts). A row
    -- means "this stop IS that OSM place", so search skips the GTFS copy.
    CREATE TABLE IF NOT EXISTS portolan_stop_links (
      feed_onestop_id TEXT NOT NULL,
      stop_id TEXT NOT NULL,
      osm_ref TEXT NOT NULL,
      PRIMARY KEY (feed_onestop_id, stop_id)
    );
  `)
}

/**
 * Station labels: the direction each platform is signed for, and where each
 * entrance is. Filled by `import/refresh-station-labels.ts` after every GTFS
 * and OSM update, never by hand. See services/station-labels.service.ts.
 */
export async function ensureStationLabelSchema() {
  await runDdl(`
    CREATE TABLE IF NOT EXISTS stop_direction_labels (
      feed_id TEXT NOT NULL,
      stop_id TEXT NOT NULL,
      label TEXT NOT NULL,
      source TEXT NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      PRIMARY KEY (feed_id, stop_id, source)
    );

    CREATE TABLE IF NOT EXISTS agency_entrances (
      source TEXT NOT NULL,
      ref TEXT NOT NULL,
      stop_id TEXT,
      entrance_type TEXT,
      entry_allowed BOOLEAN,
      exit_allowed BOOLEAN,
      geom GEOMETRY(Point, 4326) NOT NULL,
      PRIMARY KEY (source, ref)
    );
    CREATE INDEX IF NOT EXISTS agency_entrances_geom_idx ON agency_entrances USING GIST (geom);

    -- Keyed on geo_places.id. NULL flags mean unknown, which callers treat as allowed.
    CREATE TABLE IF NOT EXISTS entrance_labels (
      id TEXT PRIMARY KEY,
      corner_label TEXT,
      entry_allowed BOOLEAN,
      exit_allowed BOOLEAN,
      access_source TEXT,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `)
}

/**
 * Create GBFS shared-mobility tables for bikeshare/scootershare.
 */
export async function ensureGbfsSchema() {
  await runDdl(`
    -- ── GBFS system catalog ───────────────────────────────────────────
    CREATE TABLE IF NOT EXISTS gbfs_systems (
      id SERIAL PRIMARY KEY,
      system_id TEXT NOT NULL UNIQUE,
      name TEXT,
      operator TEXT,
      url TEXT NOT NULL,
      country_code TEXT,
      lat DOUBLE PRECISION,
      lon DOUBLE PRECISION,
      vehicle_types JSONB DEFAULT '[]'::jsonb,
      has_stations BOOLEAN DEFAULT TRUE,
      has_free_floating BOOLEAN DEFAULT FALSE,
      feed_urls JSONB DEFAULT '{}'::jsonb,
      ttl INTEGER DEFAULT 300,
      last_polled_at TIMESTAMPTZ,
      imported_at TIMESTAMPTZ DEFAULT NOW(),
      enabled BOOLEAN DEFAULT TRUE
    );

    CREATE INDEX IF NOT EXISTS gbfs_systems_country_idx
      ON gbfs_systems (country_code);

    -- Licence and attribution from system_information (GBFS v2.3+), when the
    -- system publishes them. Most do not.
    ALTER TABLE gbfs_systems ADD COLUMN IF NOT EXISTS license_id TEXT;
    ALTER TABLE gbfs_systems ADD COLUMN IF NOT EXISTS license_url TEXT;
    ALTER TABLE gbfs_systems ADD COLUMN IF NOT EXISTS attribution_organization_name TEXT;
    ALTER TABLE gbfs_systems ADD COLUMN IF NOT EXISTS attribution_url TEXT;

    -- ── GBFS stations ─────────────────────────────────────────────────
    CREATE TABLE IF NOT EXISTS gbfs_stations (
      id SERIAL PRIMARY KEY,
      system_id TEXT NOT NULL,
      station_id TEXT NOT NULL,
      name TEXT,
      lat DOUBLE PRECISION NOT NULL,
      lon DOUBLE PRECISION NOT NULL,
      capacity INTEGER,
      num_bikes_available INTEGER DEFAULT 0,
      num_ebikes_available INTEGER DEFAULT 0,
      num_scooters_available INTEGER DEFAULT 0,
      num_docks_available INTEGER DEFAULT 0,
      is_renting BOOLEAN DEFAULT TRUE,
      is_returning BOOLEAN DEFAULT TRUE,
      last_reported TIMESTAMPTZ,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );

    CREATE UNIQUE INDEX IF NOT EXISTS gbfs_stations_system_station_idx
      ON gbfs_stations (system_id, station_id);
    CREATE INDEX IF NOT EXISTS gbfs_stations_system_idx
      ON gbfs_stations (system_id);
    CREATE INDEX IF NOT EXISTS gbfs_stations_lat_lon_idx
      ON gbfs_stations (lat, lon);
  `)
}
