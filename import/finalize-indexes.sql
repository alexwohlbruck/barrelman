-- Build the query-serving indexes over settled data.
--
-- Run as the LAST step of a full import (import-osm.sh), after every
-- enrichment UPDATE has finished, and by update-osm.sh after post-import.sql
-- (where each is an IF NOT EXISTS no-op on an already-indexed database).
--
-- These deliberately do NOT live in post-import.sql. The enrichment steps
-- rewrite most named rows several times; building these first meant every one
-- of those rewrites paid maintenance on every GIN/GiST here, and the ts index
-- was populated through tens of millions of incremental inserts instead of
-- one bulk build. On a fresh import the table is only queryable by the API
-- once the tsvector exists anyway, so nothing user-facing is lost by
-- indexing at the end.
--
-- Session-local resources for the builds; harmless when run by update-osm.sh
-- where everything already exists. maintenance workers deliberately NOT
-- forced higher here — the server-level setting governs (see
-- BARRELMAN_DB_MAINT_WORKERS in docker-compose.yml).

-- The spatial set first — import-osm.sh drops these for the enrichment passes
-- (nothing between buildings_3d and here reads them), and the API needs them
-- back before anything else.
CREATE INDEX IF NOT EXISTS geo_places_geom_idx ON geo_places USING GIST(geom);
CREATE INDEX IF NOT EXISTS geo_places_centroid_idx ON geo_places USING GIST(centroid);
CREATE INDEX IF NOT EXISTS geo_places_admin_geom_idx ON geo_places USING GIST(geom) WHERE geom_type = 'area' AND (admin_level IS NOT NULL OR categories && ARRAY['place/neighbourhood', 'place/suburb', 'place/quarter', 'place/city_block']::text[]);

CREATE INDEX IF NOT EXISTS geo_places_tags_idx ON geo_places USING GIN(tags jsonb_path_ops);

-- Two indexes no query needs. geom_type has three values, so nothing selective
-- reads its index, and osm_type alone is the leading column of the id index
-- osm2pgsql builds (ensured below for a table that came without it).
-- CONCURRENTLY, so a database that has them gives them up without blocking.
DROP INDEX CONCURRENTLY IF EXISTS geo_places_geom_type_idx;
DROP INDEX CONCURRENTLY IF EXISTS geo_places_osm_type_idx;
CREATE INDEX IF NOT EXISTS geo_places_osm_type_osm_id_idx ON geo_places(osm_type, osm_id);

-- The GiST trigram index that serves fuzzy search is created by db.ts
-- (ensureSchema) with siglen=128, because drizzle cannot express the opclass
-- parameter. This file used to build a second one at the DEFAULT signature
-- length, which is strictly worse for the same queries: the planner picked the
-- siglen=128 index every time and left this one completely unscanned. On a US
-- import that was 5 GB of index doing nothing but competing for page cache
-- against the index that *is* used — which is exactly the memory the fuzzy KNN
-- scan needs to stay fast. Dropped here so existing installs reclaim it too.
DROP INDEX IF EXISTS geo_places_name_trgm_gist_idx;
CREATE INDEX IF NOT EXISTS geo_places_categories_idx ON geo_places USING GIN(categories) WHERE categories != '{}';
CREATE INDEX IF NOT EXISTS geo_places_ts_idx ON geo_places USING GIN(ts) WHERE ts IS NOT NULL;
CREATE INDEX IF NOT EXISTS geo_places_admin_level_idx ON geo_places(admin_level) WHERE admin_level IS NOT NULL;

-- Locality search layer (src/services/locality-search.service.ts, which also
-- builds these on an existing install). The WHERE clauses must match its
-- LOCALITY_PREDICATE and POSTAL_PREDICATE exactly, or the planner ignores them.
CREATE INDEX IF NOT EXISTS geo_places_locality_ts_idx ON geo_places USING GIN (ts) WHERE ts IS NOT NULL AND name IS NOT NULL AND (admin_level IS NOT NULL OR tags->>'place' IS NOT NULL OR tags->>'boundary' = 'postal_code');
CREATE INDEX IF NOT EXISTS geo_places_postal_code_idx ON geo_places (upper(tags->>'postal_code') text_pattern_ops) WHERE tags->>'boundary' = 'postal_code';

-- Typeahead's large-area stage (src/services/large-area-search.service.ts,
-- which also builds it on an existing install). The WHERE must match its
-- LARGE_AREA_PREDICATE and LARGE_AREA_CELL exactly.
CREATE EXTENSION IF NOT EXISTS btree_gin;
CREATE INDEX IF NOT EXISTS geo_places_large_area_cell_idx ON geo_places USING GIN (ts, ((floor(ST_X(centroid))::int + 180) * 180 + (floor(ST_Y(centroid))::int + 90))) WHERE ts IS NOT NULL AND name IS NOT NULL AND geom_type = 'area' AND area_m2 >= 100000;

-- Search layer (codes and abbreviation lookups)
CREATE INDEX IF NOT EXISTS geo_places_codes_idx ON geo_places USING GIN(codes) WHERE codes IS NOT NULL;
CREATE INDEX IF NOT EXISTS geo_places_name_abbrev_idx ON geo_places(name_abbrev) WHERE name_abbrev IS NOT NULL;

-- Semantic search (HNSW, approximate nearest-neighbor). Partial on a column
-- the optional embed-places step fills later, so it is empty and instant here.
CREATE INDEX IF NOT EXISTS geo_places_embedding_hnsw_idx ON geo_places USING hnsw (embedding vector_cosine_ops) WHERE embedding IS NOT NULL;

-- ── Bicycle infrastructure ──────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS bicycle_ways_geom_idx ON bicycle_ways USING GIST(geom);
CREATE INDEX IF NOT EXISTS bicycle_ways_infra_type_idx ON bicycle_ways(infra_type);
CREATE INDEX IF NOT EXISTS bicycle_routes_geom_idx ON bicycle_routes USING GIST(geom);
CREATE INDEX IF NOT EXISTS bicycle_routes_network_idx ON bicycle_routes(network);

-- ── Turn restrictions (read by /route/corridor) ─────────────────────────
DO $$ BEGIN
  IF to_regclass('turn_restrictions') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS turn_restrictions_from_way_idx ON turn_restrictions(from_way);
  END IF;
END $$;
