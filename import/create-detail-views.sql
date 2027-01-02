-- Map detail views for Martin tile serving
-- Trees, parking surfaces, street furniture and coaster tracks, filtered out of
-- geo_places
-- Run after OSM import (post-import.sql), alongside create-transit-views.sql
--
-- These exist because our basemap is a stock OpenMapTiles build, and that
-- schema carries no parking polygons (parking survives only as a poi point and
-- as service=parking_aisle centrelines) and no individual trees at all. The OSM
-- import already keeps every tagged node and way with its full tag set, so the
-- features are sitting in geo_places — they only need to be served as their own
-- sources rather than waiting on a custom Planetiler profile and a full pmtiles
-- rebuild, which is a manual job measured in hours.
--
-- IMPORTANT: same rule as create-transit-views.sql — no window functions. A
-- window function is an optimization fence: Martin's per-tile envelope filter
-- can't be pushed down into the geo_places scan, so every tile request degrades
-- to a full-table scan. The fid is derived deterministically from
-- (osm_type, osm_id), which is unique per row and pushdown-safe.
--
-- Columns are deliberately limited to what the client actually reads. These are
-- the densest sources we serve — a quarter of a million trees, drawn at z16-17
-- — so an unused column is paid for on every tile. Tag values stay text rather
-- than being cast: OSM heights are written "12", "12 m" and "~10" alike, and a
-- cast turns one bad value into a failed tile. The client parses leniently.

-- ─── Stored layers ───────────────────────────────────────────────────────────
--
-- A layer worked out ahead of the tile request. `<layer>_live` is the view that
-- defines it and `<layer>` the table Martin reads. The table is built beside
-- the one being served and renamed over it, so a layer is never unreadable:
-- a relation from before this scheme, or a table built from an older
-- definition, serves until its replacement is ready.

-- The view over `<layer>_before`, see below. The columns it lacks come from
-- `<layer>_added`, a small table by `fid`, where there is one that has them (see
-- fill_buildings_3d_added), and are empty otherwise.
CREATE OR REPLACE FUNCTION wrap_stored_layer(layer text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  live regclass := to_regclass(layer || '_live');
  nsp text := (SELECT quote_ident(n.nspname) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = live);
  before regclass := to_regclass(nsp || '.' || quote_ident(layer || '_before'));
  extra regclass := to_regclass(nsp || '.' || quote_ident(layer || '_added'));
  more text;
BEGIN
  SELECT string_agg(
    CASE WHEN EXISTS (SELECT 1 FROM pg_attribute x WHERE x.attrelid = extra AND x.attname = a.attname AND NOT x.attisdropped)
         THEN format(', x.%I', a.attname)
         ELSE format(', NULL::%s AS %I', format_type(a.atttypid, a.atttypmod), a.attname) END, '' ORDER BY a.attnum)
  INTO more FROM pg_attribute a
  WHERE a.attrelid = live AND a.attnum > 0
    AND NOT EXISTS (SELECT 1 FROM pg_attribute t WHERE t.attrelid = before AND t.attname = a.attname AND NOT t.attisdropped);
  EXECUTE format('DROP VIEW IF EXISTS %s.%I', nsp, layer);
  EXECUTE format('CREATE VIEW %s.%I AS SELECT b.*%s FROM %s b%s', nsp, layer, more, before,
                 CASE WHEN extra IS NOT NULL THEN format(' LEFT JOIN %s x ON x.fid = b.fid', extra) ELSE '' END);
END
$$;

-- Records the definition's version and, on a database with no such layer yet,
-- gives Martin an empty table to read until the first build.
--
-- Columns a new definition adds are added, empty, to what is already served:
-- Martin leaves out a source whose table lacks a property its configuration
-- names. A table takes them at once. A view or materialized view from before
-- the layer was stored cannot, so it steps aside as `<layer>_before` and a view
-- over it, with the empty columns, serves until the first refresh replaces both.
CREATE OR REPLACE FUNCTION ensure_stored_layer(layer text, version text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  live regclass := to_regclass(layer || '_live');
  nsp text := (SELECT quote_ident(n.nspname) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = live);
  name text := nsp || '.' || quote_ident(layer);
  before text := nsp || '.' || quote_ident(layer || '_before');
  served pg_class;
  added text;
BEGIN
  EXECUTE format('COMMENT ON VIEW %s IS %L', live, version);
  SELECT * INTO served FROM pg_class WHERE oid = to_regclass(name);
  -- One never filled raises when read, so there is nothing to keep.
  IF served.relkind = 'm' AND NOT served.relispopulated THEN
    EXECUTE format('DROP MATERIALIZED VIEW %s', name);
    served := NULL;
  END IF;
  IF served.oid IS NULL THEN
    -- The rows are still there where only the view over them was dropped.
    IF to_regclass(before) IS NOT NULL THEN
      PERFORM wrap_stored_layer(layer);
    ELSE
      EXECUTE format('CREATE TABLE %s AS SELECT * FROM %s WITH NO DATA', name, live);
    END IF;
    RETURN;
  END IF;

  SELECT string_agg(format('ADD COLUMN %I %s', a.attname, format_type(a.atttypid, a.atttypmod)), ', ' ORDER BY a.attnum)
  INTO added FROM pg_attribute a
  WHERE a.attrelid = live AND a.attnum > 0
    AND NOT EXISTS (SELECT 1 FROM pg_attribute t WHERE t.attrelid = served.oid AND t.attname = a.attname AND NOT t.attisdropped);
  IF added IS NULL THEN RETURN; END IF;
  IF served.relkind = 'r' THEN
    EXECUTE format('ALTER TABLE %s %s', name, added);
    RETURN;
  END IF;

  IF to_regclass(before) IS NULL THEN
    EXECUTE format('ALTER TABLE %s RENAME TO %I', name, layer || '_before');
  END IF;
  PERFORM wrap_stored_layer(layer);
END
$$;

-- ─── Materialized views with a version ───────────────────────────────────────
--
-- A new definition is built as `<view>_next` beside the one being served, which
-- `finish_view` replaces once it is filled. Around the definition stand
-- `begin_view` and `settle_view`: a served view of another version steps aside for
-- as long as the statements between them take.
CREATE OR REPLACE FUNCTION rename_view(view text, name text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  owned record;
BEGIN
  FOR owned IN SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = to_regclass(view) LOOP
    EXECUTE format('ALTER INDEX %I RENAME TO %I', owned.relname, name || substr(owned.relname, length(view) + 1));
  END LOOP;
  EXECUTE format('ALTER MATERIALIZED VIEW %I RENAME TO %I', view, name);
END
$$;

CREATE OR REPLACE FUNCTION begin_view(view text, version text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  served regclass;
BEGIN
  -- One that broke off between the two.
  IF to_regclass(view || '_before') IS NOT NULL THEN
    EXECUTE format('DROP MATERIALIZED VIEW IF EXISTS %I', view);
    PERFORM rename_view(view || '_before', view);
  END IF;
  served := to_regclass(view);
  IF served IS NULL OR obj_description(served, 'pg_class') = version THEN RETURN; END IF;
  IF NOT (SELECT relispopulated FROM pg_class WHERE oid = served) THEN
    EXECUTE format('DROP MATERIALIZED VIEW %I', view);
  ELSIF obj_description(to_regclass(view || '_next'), 'pg_class') IS DISTINCT FROM version THEN
    EXECUTE format('DROP MATERIALIZED VIEW IF EXISTS %I', view || '_next');
    PERFORM rename_view(view, view || '_before');
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION settle_view(view text, version text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  IF to_regclass(view || '_before') IS NOT NULL THEN
    EXECUTE format('COMMENT ON MATERIALIZED VIEW %I IS %L', view, version);
    PERFORM rename_view(view, view || '_next');
    PERFORM rename_view(view || '_before', view);
  ELSIF obj_description(to_regclass(view), 'pg_class') IS NULL THEN
    EXECUTE format('COMMENT ON MATERIALIZED VIEW %I IS %L', view, version);
  END IF;
END
$$;

-- Fills the next version of a view and serves it; false where there is none.
CREATE OR REPLACE FUNCTION finish_view(view text) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('finish_view'), hashtext(view));
  IF to_regclass(view || '_next') IS NULL THEN RETURN false; END IF;
  EXECUTE format('REFRESH MATERIALIZED VIEW %I', view || '_next');
  EXECUTE format('DROP MATERIALIZED VIEW %I', view);
  PERFORM rename_view(view || '_next', view);
  RETURN true;
END
$$;

-- Rows are stored along a Hilbert curve (PostGIS orders geometry that way), so
-- a tile reads neighbouring pages. The sort spills about one more copy of the
-- layer to disk; `sorted => false` builds in scan order where that will not fit.
CREATE OR REPLACE FUNCTION refresh_stored_layer(layer text, sorted boolean DEFAULT true) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
  live regclass := to_regclass(layer || '_live');
  nsp text;
  key text;
  next text;
  served regclass;
  before regclass;
  n bigint;
BEGIN
  IF live IS NULL THEN RAISE EXCEPTION '% is not a stored layer', layer; END IF;
  PERFORM pg_advisory_xact_lock(hashtext('refresh_stored_layer'), hashtext(layer));
  SELECT quote_ident(ns.nspname) INTO nsp FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace WHERE c.oid = live;
  SELECT attname INTO STRICT key FROM pg_attribute
  WHERE attrelid = live AND atttypid = 'geometry'::regtype AND attnum > 0 ORDER BY attnum LIMIT 1;
  next := nsp || '.' || quote_ident(layer || '_next');

  IF to_regclass(next) IS NOT NULL THEN EXECUTE format('DROP TABLE %s', next); END IF;
  EXECUTE format('CREATE TABLE %s AS SELECT * FROM %s %s', next, live,
                 CASE WHEN sorted THEN format('ORDER BY %I', key) ELSE '' END);
  GET DIAGNOSTICS n = ROW_COUNT;
  EXECUTE format('CREATE INDEX %I ON %s USING GIST (%I)', layer || '_next_' || key || '_idx', next, key);
  EXECUTE format('ANALYZE %s', next);

  served := to_regclass(nsp || '.' || quote_ident(layer));
  IF served IS NOT NULL THEN
    EXECUTE format('DROP %s %s',
                   (SELECT CASE relkind WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END
                    FROM pg_class WHERE oid = served),
                   served);
  END IF;
  before := to_regclass(nsp || '.' || quote_ident(layer || '_before'));
  IF before IS NOT NULL THEN
    EXECUTE format('DROP %s %s',
                   (SELECT CASE relkind WHEN 'v' THEN 'VIEW' ELSE 'MATERIALIZED VIEW' END FROM pg_class WHERE oid = before),
                   before);
  END IF;
  EXECUTE format('DROP TABLE IF EXISTS %s.%I', nsp, layer || '_added');
  EXECUTE format('ALTER TABLE %s RENAME TO %I', next, layer);
  EXECUTE format('ALTER INDEX %s.%I RENAME TO %I', nsp, layer || '_next_' || key || '_idx', layer || '_' || key || '_idx');
  EXECUTE format('COMMENT ON TABLE %s.%I IS %L', nsp, layer, obj_description(live, 'pg_class'));
  RETURN n;
END
$$;

-- ─── Boundaries, parking and trees ───────────────────────────────────────────
--
-- Administrative boundaries, the one geo_places layer that genuinely belongs at
-- LOW zoom.
--
-- `parchment_boundaries` used to read geo_places unfiltered from z4, which meant
-- a tile serialised every feature inside it rather than the boundaries: at z8
-- that measured 83.6 MB in 10.1 s, and z4/z6 died with a db error after a 10 s
-- statement timeout. The other unfiltered sources (roads, water, landuse, pois)
-- were given a z14 floor instead, because low-zoom roads need GENERALISATION —
-- dropping minor features and simplifying geometry — which a live table query
-- cannot do and which the basemap already does.
--
-- Boundaries are different: there are few of them, and `geo_places_admin_geom_idx`
-- already indexes exactly this predicate, so a filter is both correct and fast
-- where a zoom floor would simply remove the feature. The same query the tile
-- makes, over the whole US Southwest, plans to that index and runs in 52 ms.
DROP VIEW IF EXISTS admin_boundaries CASCADE;
CREATE VIEW admin_boundaries AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, name, geom,
       -- Carried because martin-config lists it as a tile property; the filter
       -- already pins it to 'area', so it is constant, but dropping it here
       -- would stop the source configuring at startup.
       geom_type,
       admin_level
FROM geo_places
WHERE geom_type = 'area'
  AND admin_level IS NOT NULL;

-- The nodes an area relation names for its label, filled by osm2pgsql-flex.lua.
-- Created here for a database imported before the style had it, where
-- scripts/backfill-area-label-nodes.sh fills it.
--
-- An area's name stands where OSM puts it: at its `label` member, then its
-- `admin_centre`, then a quarter or neighbourhood node of the same name, each
-- only if it lies inside the area. Without any of them it stands at the middle
-- of the widest part.
CREATE TABLE IF NOT EXISTS area_label_nodes (relation_id int8 NOT NULL, role text NOT NULL, node_id int8 NOT NULL);
CREATE INDEX IF NOT EXISTS area_label_nodes_relation_id_idx ON area_label_nodes (relation_id);

-- Indigenous lands: reserves, Inuit Owned Lands, settlement lands, tribal
-- lands. One row per parcel, because a land claim is often hundreds of them
-- under one relation and each is labelled on its own, with `label` at the
-- place OSM gives it, else at its pole of inaccessibility. `name_local` is the
-- name in an Indigenous language where one is tagged, shown over `name`.
-- MATERIALIZED so a tile does not dump and label every parcel in view on each
-- request.
SELECT begin_view('aboriginal_lands', 'v2');

CREATE MATERIALIZED VIEW IF NOT EXISTS aboriginal_lands AS
WITH lands AS MATERIALIZED (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) AS land_fid,
         CASE osm_type WHEN 'R' THEN osm_id END AS relation_id,
         id, geom,
         COALESCE(NULLIF(tags->>'name:en', ''), NULLIF(tags->>'name', '')) AS name,
         COALESCE(NULLIF(tags->>'name:iu', ''), NULLIF(tags->>'name:ike', ''), NULLIF(tags->>'name:ikt', ''),
                  NULLIF(tags->>'name:cr', ''), NULLIF(tags->>'name:oj', ''), NULLIF(tags->>'name:moh', ''),
                  NULLIF(tags->>'name:nv', ''), NULLIF(tags->>'name:chr', ''), NULLIF(tags->>'name:haw', ''),
                  NULLIF(tags->>'name:mi', '')) AS name_local
  FROM geo_places
  WHERE geom_type = 'area'
    AND (tags @> '{"boundary": "aboriginal_lands"}'
         OR tags @> '{"boundary": "protected_area", "protect_class": "24"}')
),
parcels AS MATERIALIZED (
  SELECT l.land_fid * 65536 + COALESCE(d.path[1], 1) AS fid,
         l.relation_id, l.id, l.name, l.name_local, d.geom
  FROM lands l CROSS JOIN LATERAL ST_Dump(l.geom) d
  WHERE ST_GeometryType(d.geom) = 'ST_Polygon'
),
placed AS (
  SELECT DISTINCT ON (fid) fid, point
  FROM (
    SELECT a.fid, CASE m.role WHEN 'label' THEN 0 ELSE 1 END AS choice, n.osm_id, n.centroid AS point
    FROM parcels a
    JOIN area_label_nodes m ON m.relation_id = a.relation_id
    JOIN geo_places n ON n.osm_type = 'N' AND n.osm_id = m.node_id
    WHERE ST_Intersects(a.geom, n.centroid)
    UNION ALL
    SELECT a.fid, 2, n.osm_id, n.centroid
    FROM parcels a
    JOIN geo_places n ON lower(n.name) = lower(a.name) AND ST_Intersects(a.geom, n.centroid)
    WHERE n.geom_type = 'point' AND n.tags->>'place' IN ('quarter', 'neighbourhood') AND n.name IS NOT NULL
  ) candidates
  ORDER BY fid, choice, osm_id
)
SELECT fid, id, name,
       NULLIF(name_local, name) AS name_local,
       ST_Area(geom::geography)::real AS area,
       geom,
       COALESCE(placed.point, (ST_MaximumInscribedCircle(geom)).center) AS label
FROM parcels LEFT JOIN placed USING (fid)
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS aboriginal_lands_fid_idx ON aboriginal_lands (fid);
CREATE INDEX IF NOT EXISTS aboriginal_lands_geom_idx ON aboriginal_lands USING GIST (geom);
CREATE INDEX IF NOT EXISTS aboriginal_lands_label_idx ON aboriginal_lands USING GIST (label);
SELECT settle_view('aboriginal_lands', 'v2');

-- Parking: the paved surface, as a polygon. Non-surface lots (multi-storey,
-- underground, rooftop, sheds, carports, garage boxes) are dropped here rather
-- than shipped to every client to filter out, and absent `parking` tags stay
-- NULL so MVT omits the key on ordinary surface lots.
DROP VIEW IF EXISTS parking_areas_live;
CREATE VIEW parking_areas_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       NULLIF(tags->>'parking', '') as parking
FROM geo_places
WHERE geom_type = 'area'
  AND tags->>'amenity' = 'parking'
  AND COALESCE(tags->>'parking', '') NOT IN ('multi-storey', 'underground', 'rooftop', 'sheds', 'carports', 'garage_boxes');
SELECT ensure_stored_layer('parking_areas', 'v2');

-- Neighbourhood labels below z14, where the OpenMapTiles basemap has none.
-- Label nodes only, as the basemap uses: area neighbourhoods are mostly
-- historic districts and subdivisions. `tier` orders them by prominence:
-- 0 a quarter, 1 a neighbourhood with a Wikidata item, 2 any other.
DROP VIEW IF EXISTS neighbourhood_labels CASCADE;
CREATE VIEW neighbourhood_labels AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, centroid, name,
       tags->>'place' as class,
       CASE
         WHEN tags->>'place' = 'quarter' THEN 0
         WHEN tags ? 'wikidata' THEN 1
         ELSE 2
       END as tier
FROM geo_places
WHERE geom_type = 'point'
  AND tags->>'place' IN ('quarter', 'neighbourhood')
  AND name IS NOT NULL;

-- Street trees: one node per tree, with whatever the surveyor recorded.
-- Sparse tags stay NULL rather than '' so MVT omits absent keys instead of
-- writing two tag varints per missing attribute on every tree.
DROP VIEW IF EXISTS street_trees_live;
CREATE VIEW street_trees_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, centroid,
       -- Which of the three families the model comes from. leaf_type is the one
       -- tag with real coverage; genus and species carry the palms, which
       -- leaf_type has no value for.
       NULLIF(tags->>'leaf_type', '') as leaf_type,
       NULLIF(tags->>'genus', '') as genus,
       NULLIF(tags->>'species', '') as species,
       NULLIF(tags->>'taxon', '') as taxon,
       -- Size. A measured height is rare (well under 1% of trees), so the
       -- estimate and the trunk girth both matter: girth correlates strongly
       -- enough with height to narrow a guess.
       NULLIF(tags->>'height', '') as height,
       NULLIF(tags->>'est_height', '') as est_height,
       NULLIF(tags->>'diameter_crown', '') as diameter_crown,
       NULLIF(tags->>'circumference', '') as circumference,
       -- A street tree stands differently from one in a wood.
       NULLIF(tags->>'denotation', '') as denotation
FROM geo_places
WHERE geom_type = 'point'
  AND tags->>'natural' = 'tree';
SELECT ensure_stored_layer('street_trees', 'v2');

-- Tree rows: an avenue is one line in OSM, not a tree per node. The client
-- plants along it, so it takes the same attributes a single tree does.
DROP VIEW IF EXISTS tree_rows_live;
CREATE VIEW tree_rows_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       NULLIF(tags->>'leaf_type', '') as leaf_type,
       NULLIF(tags->>'genus', '') as genus,
       NULLIF(tags->>'species', '') as species,
       NULLIF(tags->>'taxon', '') as taxon,
       NULLIF(tags->>'height', '') as height,
       NULLIF(tags->>'est_height', '') as est_height,
       NULLIF(tags->>'diameter_crown', '') as diameter_crown,
       NULLIF(tags->>'circumference', '') as circumference,
       NULLIF(tags->>'denotation', '') as denotation
FROM geo_places
WHERE geom_type = 'line'
  AND tags->>'natural' = 'tree_row';
SELECT ensure_stored_layer('tree_rows', 'v2');

-- Woods that say what grows in them. The basemap's landcover carries only
-- class/subclass, so a client planting a wood joins on the feature id instead:
-- `fid` is Planetiler's own OSM id encoding (id * 10 + 1/2/3 for node/way/
-- relation), the id the basemap's landcover feature already has.
--
-- Clients never draw this geometry — they only read `leaf_type`/`genus` keyed
-- by `fid` — so storing the bounding box (`ST_Envelope`) keeps every tile the
-- wood touches covered while replacing multi-thousand-vertex forest polygons
-- with 4-vertex boxes. Because `woods` is a stored table with its own GIST
-- index on `geom`, tile queries still plan straight to that index.
--
-- Only tagged woods are served — about one in five in the US. An untagged one
-- has nothing to add to the basemap's polygon. `leaf_type` falls back to the
-- legacy `wood=*`; `genus` to the first word of `species` or `taxon`.
DROP VIEW IF EXISTS woods_live;
CREATE VIEW woods_live AS
SELECT (osm_id * 10 + CASE osm_type WHEN 'N' THEN 1 WHEN 'W' THEN 2 ELSE 3 END) as fid,
       ST_Envelope(geom) as geom,
       CASE
         WHEN tags->>'leaf_type' IN ('broadleaved', 'needleleaved', 'mixed', 'leafless') THEN tags->>'leaf_type'
         WHEN tags->>'wood' = 'coniferous' THEN 'needleleaved'
         WHEN tags->>'wood' = 'deciduous' THEN 'broadleaved'
         WHEN tags->>'wood' = 'mixed' THEN 'mixed'
       END as leaf_type,
       COALESCE(NULLIF(tags->>'genus', ''),
                NULLIF(split_part(tags->>'species', ' ', 1), ''),
                NULLIF(split_part(tags->>'taxon', ' ', 1), '')) as genus
FROM geo_places
WHERE geom_type = 'area'
  AND (tags->>'natural' = 'wood' OR tags->>'landuse' = 'forest')
  AND tags ?| array['leaf_type', 'wood', 'genus', 'species', 'taxon'];
SELECT ensure_stored_layer('woods', 'v2');

-- ─── Tag values ────────────────────────────────────────────────────────────────
--
-- What several layers read tags with.

-- The first of `a;b`, in small letters with underscores.
CREATE OR REPLACE FUNCTION osm_word(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT NULLIF(regexp_replace(lower(trim(split_part(value, ';', 1))), '[ _-]+', '_', 'g'), '')
$$;

-- The first of several values, however they are parted: `a;b`, `a,b`, `a/b`, `a & b`.
CREATE OR REPLACE FUNCTION osm_first(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT trim(split_part(translate(value, ',/&', ';;;'), ';', 1))
$$;

-- What street furniture is made of. A fixed list, so free text does not fill a
-- tile's dictionary; the first of several counts.
CREATE OR REPLACE FUNCTION furniture_material(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE
    WHEN m IN ('wood', 'metal', 'stone', 'concrete', 'plastic', 'brick') THEN m
    WHEN m IN ('timber', 'wooden', 'bamboo') THEN 'wood'
    WHEN m IN ('steel', 'stainless_steel', 'aluminium', 'aluminum', 'iron', 'cast_iron', 'wrought_iron',
               'galvanized_steel', 'galvanised_steel', 'corten_steel', 'metal_mesh', 'metal_grid') THEN 'metal'
    WHEN m IN ('granite', 'marble', 'limestone', 'sandstone', 'natural_stone', 'rock') THEN 'stone'
    WHEN m IN ('cement', 'reinforced_concrete') THEN 'concrete'
    WHEN m IN ('recycled_plastic', 'composite', 'wood_plastic', 'fibreglass', 'fiberglass', 'rubber') THEN 'plastic'
    WHEN m = 'bricks' THEN 'brick'
  END FROM (SELECT osm_word(osm_first(value)) AS m) w
$$;

-- A mapped colour as #rrggbb: hex as it is, and the names people use. The first
-- of several counts; anything else is NULL.
CREATE OR REPLACE FUNCTION osm_colour(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE
    WHEN c ~ '^#[0-9a-f]{6}$' THEN c
    WHEN c ~ '^#[0-9a-f]{3}$' THEN regexp_replace(c, '([0-9a-f])', '\1\1', 'g')
    -- `dark green`, `dark_green` and `darkgreen` are one name.
    ELSE (SELECT '#' || hex FROM (VALUES
      ('black', '000000'), ('white', 'ffffff'), ('grey', '808080'), ('gray', '808080'), ('silver', 'c0c0c0'),
      ('lightgrey', 'd3d3d3'), ('lightgray', 'd3d3d3'), ('darkgrey', '555555'), ('darkgray', '555555'),
      ('anthracite', '383e42'), ('red', 'cc2222'), ('darkred', '8b0000'), ('maroon', '800000'), ('burgundy', '800020'),
      ('green', '228b22'), ('darkgreen', '0b5d1e'), ('lightgreen', '90ee90'), ('lime', '8bc34a'), ('olive', '808000'),
      ('blue', '2255cc'), ('darkblue', '1b2a6b'), ('navy', '1b2a6b'), ('lightblue', 'add8e6'), ('turquoise', '40c0b8'),
      ('teal', '008080'), ('yellow', 'f2c500'), ('gold', 'c9a227'), ('orange', 'ff8c00'), ('brown', '8b5a2b'),
      ('darkbrown', '5a3a1e'), ('lightbrown', 'b5835a'), ('beige', 'e8dcc0'), ('cream', 'f5efd5'), ('tan', 'd2b48c'),
      ('purple', '7b3fa0'), ('violet', '7b3fa0'), ('pink', 'f08cb0'), ('bronze', '8c6a3f'), ('copper', 'b87333'),
      ('saddlebrown', '8b4513'), ('sienna', 'a0522d'), ('salmon', 'fa8072'), ('cyan', '40c0b8'), ('skyblue', '87ceeb'),
      ('steelblue', '4682b4'), ('navyblue', '1b2a6b'), ('olivegreen', '6b7a2f'))
      AS named(name, hex) WHERE name = replace(osm_word(c), '_', ''))
  END FROM (SELECT lower(osm_first(value)) AS c) v
$$;

-- A `direction` in whole degrees clockwise from north, from a number or a point
-- of the compass.
CREATE OR REPLACE FUNCTION osm_bearing(value text) RETURNS smallint
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE
    WHEN value ~ '^\s*-?[0-9]{1,4}(\.[0-9]{1,6})?\s*°?\s*$' THEN
      (((round(substring(value from '-?[0-9]+(?:\.[0-9]+)?')::numeric) % 360) + 360) % 360)::smallint
    ELSE round((array_position(ARRAY['n','nne','ne','ene','e','ese','se','sse','s','ssw','sw','wsw','w','wnw','nw','nnw'],
                               lower(trim(value))) - 1) * 22.5)::smallint
  END
$$;

-- What a client needs to tell one bench, lamp or rack from the next. A field
-- with nothing to add to the usual object is NULL, so absent from a tile.
CREATE OR REPLACE FUNCTION furniture_fields(kind text, tags jsonb)
RETURNS TABLE (material text, colour text, form text, backrest boolean, armrest boolean, covered boolean, seats int, lights int, height real)
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT furniture_material(tags->>'material'),
         COALESCE(osm_colour(tags->>'colour'), osm_colour(tags->>'color')),
         CASE kind
           WHEN 'bollard' THEN (SELECT w FROM (SELECT osm_word(tags->>'bollard') AS w) x
             WHERE w IN ('removable', 'rising', 'foldable', 'flexible', 'block'))
           WHEN 'bicycle_parking' THEN (SELECT CASE
               WHEN w IN ('stands', 'wide_stands', 'wave', 'rack', 'wall_loops', 'ground_slots', 'bollard', 'anchors',
                          'two_tier', 'handlebar_holder') THEN w
               -- Other names of the same hoop.
               WHEN w IN ('staple', 'inverted_u', 'hoop') THEN 'stands' END
             FROM (SELECT osm_word(tags->>'bicycle_parking') AS w) x)
           WHEN 'street_lamp' THEN (SELECT CASE
               WHEN 'high_mast' IN (m, s) THEN 'high'
               WHEN m IN ('bent_mast', 'double_bent_mast', 'curved_mast', 'angled_mast', 'cantilever_mast', 'bent_arm',
                          'straight_arm', 'straight_truss_arm', 'curved_truss_arm') THEN 'bent'
               WHEN m IN ('wall', 'wall_mounted', 'wall_mount', 'building') OR s IN ('wall', 'wall_mounted', 'building') THEN 'wall'
               WHEN m IN ('suspended', 'catenary', 'wire', 'cable') OR s IN ('suspended', 'catenary', 'wire', 'cable') THEN 'suspended'
               WHEN 'ceiling' IN (m, s) THEN 'ceiling'
               WHEN 'ground' IN (m, s) THEN 'ground'
               WHEN m IN ('straight_mast', 'mast', 'pole', 'lamppost') THEN 'straight' END
             FROM (SELECT osm_word(tags->>'lamp_mount') AS m, osm_word(tags->>'support') AS s) x)
         END,
         CASE WHEN kind = 'bench' THEN CASE tags->>'backrest' WHEN 'yes' THEN true WHEN 'no' THEN false END END,
         CASE WHEN kind = 'bench' AND tags->>'armrest' = 'yes' THEN true END,
         CASE WHEN kind IN ('bench', 'picnic_table', 'bicycle_parking', 'bicycle_lockers') AND tags->>'covered' = 'yes' THEN true END,
         CASE WHEN kind = 'bench' AND tags->>'seats' ~ '^[1-9][0-9]?$' THEN (tags->>'seats')::int END,
         CASE WHEN kind = 'street_lamp' AND tags->>'light:count' ~ '^[2-9]$' THEN (tags->>'light:count')::int END,
         CASE WHEN kind IN ('street_lamp', 'bollard')
              THEN substring(tags->>'height' from '^[0-9]{1,2}(?:\.[0-9]{1,2})?(?=\s*(?:m|$))')::real END
$$;

-- Metres from a tag: `30'` is feet, and `3,5` has a decimal comma.
CREATE OR REPLACE FUNCTION osm_metres(value text) RETURNS real
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE
    WHEN value IS NULL THEN NULL
    WHEN value ~ '^\s*~?\s*[0-9]{1,5}([.,][0-9]{1,6})?\s*(''|′|’|ft|feet|foot)' THEN
      0.3048 * (replace(substring(value from '([0-9]+(?:[.,][0-9]+)?)'), ',', '.')::numeric
        + COALESCE(substring(value from '(?:''|′|’)\s*([0-9]{1,2}(?:\.[0-9]{1,4})?)')::numeric, 0) / 12)
    ELSE replace(substring(value from '^\s*~?\s*([0-9]{1,5}(?:[.,][0-9]{1,6})?)'), ',', '.')::numeric
  END::real
$$;

-- ─── Street furniture ────────────────────────────────────────────────────────
--
-- One point per object, with the model to draw (`kind`) and the compass bearing
-- it faces (`direction`, degrees as text, same meaning as the OSM tag).
--
-- OSM's own `direction` wins. Under one bench in thirty carries it, so anything
-- with a front is otherwise turned to face its nearest way: benches, tables,
-- racks and fountains face a road or path within 14 m; lamps and billboards
-- face a carriageway (25 m and 60 m), lamps falling back to a path, and so do
-- dumpsters (`waste_disposal`, 25 m), for the truck that empties them. An object
-- standing on its way turns side-on to it, those on one way all to the same
-- side. Litter bins, recycling and bollards have no front and no bearing.
--
-- What is right beside a bench says more than its path does. It has its back to
-- a building, wall, fence or lawn directly behind it, and looks at water or a
-- playground directly in front. `beside` below lists these with the distance up
-- to which they agree with benches that have a mapped direction. A dumpster has
-- its back to a building, wall or fence as near as that.
--
-- A bench mapped as a line or an area stands at its middle and faces across its
-- length, to the side the rules above say. So does a dumpster mapped as an area,
-- unless that is a building of its own.
--
-- Stored for the same reason as buildings_3d below: these lookups are joins,
-- which Martin cannot push its tile envelope into.
--
-- A fountain standing in any body of water, or tagged fountain=nozzle, is a
-- `fountain_jet`, a plume rather than a basin; few carry the tag. A fountain's
-- own basin mapped as an area doesn't count. A drinking fountain mapped as
-- amenity=fountain is `drinking_water`.
--
-- A fountain mapped as an area is a `fountain_basin`, a point at its middle that
-- carries its `outline`: corners as decimetres east and north of that point, as
-- "x,y x,y ...", without the first one again. Tiles would cut the area itself.
-- A point within such an area has `part` = `yes`, for a client that draws the
-- area. An area has `part` = `holds` if others lie in it, as the tiers and small
-- basins of large fountains do: the jets are theirs.
-- `tier` is the `level` of one that lies in another, over which it is raised;
-- elsewhere a level is the floor of a building.
-- `fountain`, `lit`, `height` and `material` are its tags, for all fountains.
--
-- `material`, `colour` and the rest are as mapped, cleaned: see furniture_fields.
-- Bike lockers and sheds are `bicycle_lockers` and `bicycle_shed`, so that a
-- client that draws a rack for every `bicycle_parking` draws none for them. All
-- three have their `capacity` in bikes, and `room`: metres from their middle to
-- the nearest wall, fence or building on either side of them, where one is within
-- 7 m, so that a row of them is not drawn into it. Loops on a wall have their back
-- to it.
DROP VIEW IF EXISTS street_furniture_live;
CREATE VIEW street_furniture_live AS
WITH furniture AS MATERIALIZED (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
         osm_id, id,
         CASE WHEN geom_type = 'line' THEN ST_LineInterpolatePoint(geom, 0.5) ELSE centroid END as centroid,
         CASE WHEN geom_type <> 'point' THEN geom END as shape,
         CASE
           WHEN tags->>'leisure' = 'picnic_table' THEN 'picnic_table'
           WHEN tags->>'highway' = 'street_lamp' THEN 'street_lamp'
           WHEN tags->>'barrier' = 'bollard' THEN 'bollard'
           WHEN tags->>'advertising' = 'billboard' THEN 'billboard'
           WHEN tags->>'fountain' IN ('drinking', 'bubbler', 'bottle_refill') THEN 'drinking_water'
           WHEN tags->>'amenity' = 'bicycle_parking' AND tags->>'bicycle_parking' IN ('lockers', 'shed')
             THEN 'bicycle_' || (tags->>'bicycle_parking')
           ELSE tags->>'amenity'
         END as kind,
         NULLIF(tags->>'direction', '') as direction,
         COALESCE(tags->>'fountain' = 'nozzle', false) as nozzle, tags,
         CASE WHEN tags->>'amenity' = 'fountain' THEN tags END as fountain
  FROM geo_places
  WHERE (geom_type = 'point'
         OR (tags->>'amenity' = 'bench' AND (geom_type = 'area' OR GeometryType(geom) = 'LINESTRING'))
         OR (tags->>'amenity' = 'waste_disposal' AND geom_type = 'area' AND ST_Area(geom::geography) <= 100
             AND COALESCE(tags->>'building', 'no') = 'no'))
    AND (tags->>'amenity' IN ('bench', 'waste_basket', 'recycling', 'waste_disposal',
                              'drinking_water', 'bicycle_parking', 'fountain')
         OR tags->>'leisure' = 'picnic_table'
         OR tags->>'highway' = 'street_lamp'
         OR tags->>'barrier' = 'bollard'
         OR tags->>'advertising' = 'billboard')
    -- A recycling *centre* is a depot you drive to, not a container on the
    -- pavement; only recycling_type tells the two apart.
    AND COALESCE(tags->>'recycling_type', 'container') <> 'centre'
    -- Bike parking is drawn as a rack, so garages and painted floors are left
    -- out, and lockers and sheds are kinds of their own.
    AND COALESCE(tags->>'bicycle_parking', 'stands') NOT IN ('building', 'floor')
    AND COALESCE(tags->>'indoor', 'no') = 'no'
    AND COALESCE(tags->>'location', '') NOT IN ('indoor', 'underground')
),
facing AS (
  SELECT f.*,
         CASE
           WHEN f.direction IS NOT NULL THEN NULL
           WHEN f.kind IN ('bench', 'picnic_table', 'bicycle_parking', 'bicycle_lockers', 'bicycle_shed', 'drinking_water') THEN 'path'
           WHEN f.kind IN ('street_lamp', 'billboard', 'waste_disposal') THEN 'road'
         END as faces,
         -- The bearing a bench's length runs in, where it is longer than wide.
         CASE WHEN f.direction IS NULL AND f.shape IS NOT NULL THEN (
           SELECT CASE WHEN ST_GeometryType(b.box) = 'ST_LineString'
                         THEN degrees(ST_Azimuth(ST_StartPoint(b.box), ST_EndPoint(b.box)))
                       WHEN ST_GeometryType(b.box) <> 'ST_Polygon' THEN NULL
                       WHEN s.a > 1.5 * s.b THEN degrees(ST_Azimuth(s.p1, s.p2))
                       WHEN s.b > 1.5 * s.a THEN degrees(ST_Azimuth(s.p2, s.p3)) END
           FROM (SELECT ST_OrientedEnvelope(ST_Transform(f.shape, 3857)) as box) b
           LEFT JOIN LATERAL (
             SELECT p1, p2, p3, ST_Distance(p1, p2) as a, ST_Distance(p2, p3) as b
             FROM (SELECT ST_PointN(ST_ExteriorRing(b.box), 1) as p1,
                          ST_PointN(ST_ExteriorRing(b.box), 2) as p2,
                          ST_PointN(ST_ExteriorRing(b.box), 3) as p3
                   WHERE ST_GeometryType(b.box) = 'ST_Polygon') p
           ) s ON true
         ) END as along,
         CASE f.kind WHEN 'billboard' THEN 60 WHEN 'street_lamp' THEN 25 WHEN 'waste_disposal' THEN 25 ELSE 14 END as reach
  FROM furniture f
)
SELECT f.fid, f.id, f.centroid,
       CASE WHEN f.kind = 'fountain' AND (f.nozzle OR EXISTS (
              SELECT 1 FROM geo_places w
              WHERE w.geom_type = 'area' AND w.geom && f.centroid
                AND (w.tags->>'natural' = 'water' OR w.tags ? 'water'
                     OR w.tags->>'waterway' = 'riverbank'
                     OR w.tags->>'landuse' = 'reservoir')
                AND w.tags->>'amenity' IS DISTINCT FROM 'fountain'
                AND w.tags->>'water' IS DISTINCT FROM 'fountain'
                AND ST_Contains(w.geom, f.centroid)))
            THEN 'fountain_jet' ELSE f.kind END as kind,
       COALESCE(f.direction, ((round(CASE
         WHEN f.along IS NULL THEN COALESCE(beside.bearing, nearest.bearing)
         WHEN cos(radians(COALESCE(beside.bearing, nearest.bearing, 0) - f.along - 90)) >= 0 THEN f.along + 90
         ELSE f.along + 270
       END)::int + 360) % 360)::text, '') as direction,
       NULL::text as outline,
       CASE WHEN f.fountain IS NOT NULL AND EXISTS (
              SELECT 1 FROM geo_places w
              WHERE w.geom_type = 'area' AND w.tags->>'amenity' = 'fountain'
                AND w.geom && f.centroid AND ST_Contains(w.geom, f.centroid))
            THEN 'yes' END as part,
       NULL::int as tier,
       f.fountain->>'fountain' as fountain,
       f.fountain->>'lit' as lit,
       CASE WHEN f.fountain IS NULL THEN d.height ELSE osm_metres(f.fountain->>'height') END as height,
       CASE WHEN f.fountain IS NULL THEN d.material ELSE f.fountain->>'material' END as material,
       d.colour, d.form, d.backrest, d.armrest, d.covered, d.seats, d.lights,
       CASE WHEN f.tags->>'amenity' = 'bicycle_parking' AND f.tags->>'capacity' ~ '^[1-9][0-9]{0,2}$'
            THEN (f.tags->>'capacity')::int END as capacity,
       side.room
FROM facing f
CROSS JOIN LATERAL furniture_fields(f.kind, f.tags) d
LEFT JOIN LATERAL (
  SELECT degrees(ST_Azimuth(m.p, m.closest)) + CASE WHEN c.front THEN 0 ELSE 180 END as bearing
  FROM geo_places s
  CROSS JOIN LATERAL (
    SELECT CASE
             WHEN COALESCE(s.tags->>'building', 'no') NOT IN ('no', 'roof') THEN 1
             WHEN s.tags->>'barrier' IN ('wall', 'retaining_wall', 'city_wall') THEN 2
             WHEN s.tags->>'barrier' = 'fence' THEN 3
             WHEN s.tags->>'natural' IN ('water', 'coastline') OR s.tags->>'waterway' = 'riverbank' THEN 4
             WHEN s.tags->>'landuse' IN ('grass', 'flowerbed') OR s.tags->>'leisure' = 'garden'
               OR s.tags->>'natural' IN ('shrubbery', 'scrub') THEN 5
             WHEN s.tags->>'leisure' = 'playground' THEN 6
           END as rank
  ) k
  CROSS JOIN LATERAL (
    SELECT k.rank IN (4, 6) as front, (ARRAY[3, 2, 2, 5, 1.5, 3])[k.rank] as reach
  ) c
  CROSS JOIN LATERAL (
    SELECT p, ST_ClosestPoint(ST_Transform(s.geom, 3857), p) as closest
    FROM (SELECT ST_Transform(f.centroid, 3857) as p) q
  ) m
  -- Keep the outer-only test separate so other objects never probe the index.
  WHERE f.direction IS NULL AND (f.kind IN ('bench', 'waste_disposal') OR d.form IN ('wall_loops', 'anchors'))
    AND (f.kind = 'bench' OR k.rank <= 2 OR (f.kind = 'waste_disposal' AND k.rank <= 3))
    AND s.geom_type IN ('line', 'area') AND k.rank IS NOT NULL
    AND ST_DWithin(s.geom, f.centroid, 5 / 111320.0 / cos(radians(ST_Y(f.centroid))))
    -- Touching or around the bench it says nothing about a side.
    AND ST_Distance(m.p, m.closest) * cos(radians(ST_Y(f.centroid))) BETWEEN 0.1 AND c.reach
  ORDER BY k.rank, ST_Distance(m.p, m.closest), s.osm_id
  LIMIT 1
) beside ON true
LEFT JOIN LATERAL (
  SELECT (round(CASE
            WHEN m.dist < 0.5
              THEN degrees(ST_Azimuth(m.behind, m.ahead)) + CASE WHEN r.osm_id % 2 = 0 THEN 90 ELSE 270 END
            ELSE degrees(ST_Azimuth(g.p, m.closest))
          END)::int + 360) % 360 as bearing
  FROM (
    SELECT r.geom, r.osm_id,
           r.tags->>'highway' IN ('motorway', 'motorway_link', 'trunk', 'trunk_link',
             'primary', 'primary_link', 'secondary', 'secondary_link', 'tertiary',
             'tertiary_link', 'unclassified', 'residential', 'living_street', 'service',
             'road', 'busway') as carriageway
    FROM geo_places r
    WHERE f.faces IS NOT NULL
      AND r.geom_type = 'line' AND r.tags ? 'highway'
      AND r.tags->>'highway' NOT IN ('construction', 'proposed', 'abandoned', 'razed',
                                     'platform', 'corridor', 'elevator', 'raceway')
      AND ST_DWithin(r.geom, f.centroid, f.reach / 111320.0 / cos(radians(ST_Y(f.centroid))))
    ORDER BY r.geom <-> f.centroid
    LIMIT 8
  ) r
  -- Web Mercator is conformal, so bearings measured in it are true bearings.
  CROSS JOIN LATERAL (
    SELECT ST_Transform(r.geom, 3857) as line, ST_Transform(f.centroid, 3857) as p
  ) g
  CROSS JOIN LATERAL (
    SELECT ST_ClosestPoint(g.line, g.p) as closest,
           ST_Distance(g.line, g.p) * cos(radians(ST_Y(f.centroid))) as dist,
           ST_LineInterpolatePoint(g.line, greatest(ST_LineLocatePoint(g.line, g.p) - 1 / ST_Length(g.line), 0)) as behind,
           ST_LineInterpolatePoint(g.line, least(ST_LineLocatePoint(g.line, g.p) + 1 / ST_Length(g.line), 1)) as ahead
  ) m
  WHERE m.dist <= CASE WHEN f.faces = 'road' AND r.carriageway THEN f.reach ELSE 14 END
  ORDER BY (f.faces = 'road' AND NOT r.carriageway), m.dist
  LIMIT 1
) nearest ON true
LEFT JOIN LATERAL (
  SELECT round((min(ST_Distance(c.p, h.hit)) * max(c.k))::numeric, 1)::real as room
  FROM (
    SELECT ST_Transform(f.centroid, 3857) as p, cos(radians(ST_Y(f.centroid))) as k,
           -- Side-on to the way it faces.
           radians(COALESCE(osm_bearing(f.direction), beside.bearing, nearest.bearing) + 90) as a
  ) c
  CROSS JOIN LATERAL (
    SELECT ST_Buffer(ST_MakeLine(ST_Translate(c.p, -7 * sin(c.a) / c.k, -7 * cos(c.a) / c.k),
                                 ST_Translate(c.p, 7 * sin(c.a) / c.k, 7 * cos(c.a) / c.k)), 0.2 / c.k, 'endcap=flat') as strip
  ) l
  JOIN geo_places s ON s.geom_type IN ('line', 'area')
    AND (COALESCE(s.tags->>'building', 'no') NOT IN ('no', 'roof')
         OR s.tags->>'barrier' IN ('wall', 'retaining_wall', 'city_wall', 'fence', 'hedge'))
    AND ST_DWithin(s.geom, f.centroid, 7.5 / 111320.0 / c.k)
  CROSS JOIN LATERAL (
    SELECT ST_Intersection(ST_Transform(CASE WHEN s.geom_type = 'area' THEN ST_Boundary(s.geom) ELSE s.geom END, 3857), l.strip) as hit
  ) h
  WHERE f.kind IN ('bicycle_parking', 'bicycle_lockers', 'bicycle_shed') AND NOT ST_IsEmpty(h.hit)
) side ON true
UNION ALL
SELECT (a.osm_id * 4 + CASE a.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END), a.id, a.centroid,
       'fountain_basin', '', o.outline,
       CASE WHEN EXISTS (
              SELECT 1 FROM geo_places i
              WHERE i.geom_type = 'area' AND i.tags->>'amenity' = 'fountain'
                AND (i.osm_type, i.osm_id) <> (a.osm_type, a.osm_id) AND i.geom && a.geom
                AND i.area_m2 BETWEEN 1 AND 0.9 * a.area_m2
                AND ST_Contains(a.geom, ST_PointOnSurface(i.geom)))
            THEN 'holds' END,
       CASE WHEN a.tags->>'level' ~ '^[1-6]$' AND EXISTS (
              SELECT 1 FROM geo_places w
              WHERE w.geom_type = 'area' AND w.tags->>'amenity' = 'fountain'
                AND w.geom && a.geom AND w.area_m2 > a.area_m2 / 0.9
                AND ST_Contains(w.geom, ST_PointOnSurface(a.geom)))
            THEN (a.tags->>'level')::int END,
       a.tags->>'fountain', a.tags->>'lit', osm_metres(a.tags->>'height'), a.tags->>'material',
       osm_colour(COALESCE(a.tags->>'colour', a.tags->>'color')), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM geo_places a
CROSS JOIN LATERAL (SELECT cos(radians(ST_Y(a.centroid))) as k, ST_Transform(a.centroid, 3857) as c) m
CROSS JOIN LATERAL (
  SELECT string_agg(round((ST_X(d.geom) - ST_X(m.c)) * m.k * 10)::int || ',' || round((ST_Y(d.geom) - ST_Y(m.c)) * m.k * 10)::int,
                    ' ' ORDER BY d.path[1]) as outline
  FROM (
    SELECT ST_ExteriorRing(ST_SimplifyPreserveTopology(p.geom, 0.15 / m.k)) as ring
    FROM ST_Dump(ST_Transform(a.geom, 3857)) p
    ORDER BY ST_Area(p.geom) DESC
    LIMIT 1
  ) r
  CROSS JOIN LATERAL ST_DumpPoints(r.ring) d
  -- A ring ends where it starts.
  WHERE d.path[1] < ST_NPoints(r.ring)
) o
WHERE a.geom_type = 'area' AND a.tags->>'amenity' = 'fountain'
  AND COALESCE(a.tags->>'fountain', '') NOT IN ('drinking', 'bubbler', 'bottle_refill')
  AND COALESCE(a.tags->>'building', 'no') = 'no'
  AND COALESCE(a.tags->>'indoor', 'no') = 'no'
  AND COALESCE(a.tags->>'location', '') NOT IN ('indoor', 'underground')
  AND a.area_m2 BETWEEN 1 AND 10000;
SELECT ensure_stored_layer('street_furniture', 'v9');

-- Fixtures: what a person finds their way by at street level, drawn as small
-- square signs. A building's entrances and exits, a station's stairs down, a
-- lift up to the street. Indoor ones belong to floor plans (indoor_features).
-- A house's own front door (`entrance=home`) is not a way into a public place.
SELECT begin_view('fixtures', 'v2');

CREATE MATERIALIZED VIEW IF NOT EXISTS fixtures AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) AS fid,
       id, centroid,
       CASE
         WHEN tags->>'railway' IN ('subway_entrance', 'train_station_entrance') THEN 'station_entrance'
         WHEN tags->>'highway' = 'elevator' THEN 'elevator'
         ELSE 'entrance'
       END AS kind,
       NULLIF(tags->>'ref', '') AS ref
FROM geo_places
WHERE geom_type = 'point'
  AND (tags->>'railway' IN ('subway_entrance', 'train_station_entrance')
       OR tags->>'highway' = 'elevator'
       OR tags->>'entrance' IN ('main', 'yes', 'shop', 'secondary', 'service', 'staircase', 'exit'))
  AND COALESCE(tags->>'indoor', 'no') = 'no'
  AND COALESCE(tags->>'location', '') NOT IN ('indoor', 'underground')
  AND COALESCE(tags->>'access', '') NOT IN ('private', 'no')
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS fixtures_fid_idx ON fixtures (fid);
CREATE INDEX IF NOT EXISTS fixtures_centroid_idx ON fixtures USING GIST (centroid);
SELECT settle_view('fixtures', 'v2');

-- Campus labels: the name of a place whose grounds are big enough to read as an
-- area, where OSM puts it or else centred on them. `fid`, served again as
-- `poi_id` for clients that promote a property to the feature id, is the id the basemap gives the same
-- place's POI (osm_id * 10 + 1 node, 2 way, 3 relation), so a client can hide
-- that POI and open the same place on a click. `label_zoom` is the first zoom at which the
-- grounds are about 250 px across on a 512 px tile.
--
-- Named landuse areas have no POI but are places all the same: a gated
-- community, a shopping centre, a cemetery. Residential, commercial and
-- industrial ones over 1 km² are whole districts, which neighbourhood labels
-- already name. `class` takes the POI class whose colour the area should wear.
-- The grounds themselves are served too, as `campus_areas`, for a client to tint.
-- PARALLEL UNSAFE: the EXCEPTION block opens a subtransaction, which a parallel query refuses.
CREATE OR REPLACE FUNCTION campus_label_point(g geometry) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL UNSAFE SET search_path = public AS $$
BEGIN
  RETURN (ST_MaximumInscribedCircle(ST_SimplifyPreserveTopology(g, sqrt(ST_Area(g)) / 100))).center;
EXCEPTION WHEN OTHERS THEN
  RETURN ST_PointOnSurface(g);
END $$;

SELECT begin_view('campus_labels', 'v5');

CREATE MATERIALIZED VIEW IF NOT EXISTS campus_labels AS
WITH areas AS (
  SELECT (osm_id * 10 + CASE osm_type WHEN 'W' THEN 2 ELSE 3 END) AS fid,
         CASE osm_type WHEN 'R' THEN osm_id END AS relation_id,
         id, name, geom,
         CASE
           WHEN tags->>'aeroway' = 'aerodrome' THEN 'airport'
           WHEN tags ? 'shop' THEN 'shop'
           WHEN tags ? 'amenity' OR tags ? 'leisure' OR tags ? 'tourism' THEN COALESCE(tags->>'amenity', tags->>'leisure', tags->>'tourism')
           ELSE CASE tags->>'landuse'
             WHEN 'retail' THEN 'shop'
             WHEN 'education' THEN 'school'
             WHEN 'religious' THEN 'place_of_worship'
             WHEN 'recreation_ground' THEN 'sport'
             WHEN 'village_green' THEN 'park'
             ELSE tags->>'landuse'
           END
         END AS class,
         GREATEST(13, ceil(ln(250 * 78271.517 * cos(radians(ST_Y(centroid))) / sqrt(area_m2)) / ln(2)))::int AS label_zoom
  FROM geo_places
  WHERE geom_type = 'area'
    AND name IS NOT NULL
    AND admin_level IS NULL
    AND area_m2 > 0
    AND NOT tags ? 'building'
    AND (tags ? 'amenity' OR tags ? 'leisure' OR tags ? 'tourism' OR tags ? 'shop' OR tags->>'aeroway' = 'aerodrome'
         OR tags->>'landuse' IN ('retail', 'cemetery', 'religious', 'education', 'recreation_ground', 'military', 'village_green')
         OR (tags->>'landuse' IN ('residential', 'commercial', 'industrial') AND area_m2 < 1000000))
    AND COALESCE(tags->>'amenity', '') NOT IN ('parking', 'parking_space', 'bicycle_parking', 'motorcycle_parking')
    AND COALESCE(tags->>'leisure', '') NOT IN ('pitch', 'track', 'swimming_pool')
),
grounds AS MATERIALIZED (SELECT * FROM areas WHERE label_zoom <= 18),
placed AS (
  SELECT DISTINCT ON (fid) fid, point
  FROM (
    SELECT a.fid, CASE m.role WHEN 'label' THEN 0 ELSE 1 END AS choice, n.osm_id, n.centroid AS point
    FROM grounds a
    JOIN area_label_nodes m ON m.relation_id = a.relation_id
    JOIN geo_places n ON n.osm_type = 'N' AND n.osm_id = m.node_id
    WHERE ST_Intersects(a.geom, n.centroid)
    UNION ALL
    SELECT a.fid, 2, n.osm_id, n.centroid
    FROM grounds a
    JOIN geo_places n ON lower(n.name) = lower(a.name) AND ST_Intersects(a.geom, n.centroid)
    WHERE n.geom_type = 'point' AND n.tags->>'place' IN ('quarter', 'neighbourhood') AND n.name IS NOT NULL
  ) candidates
  ORDER BY fid, choice, osm_id
)
SELECT fid, fid AS poi_id, id, name, class, label_zoom,
       COALESCE(placed.point, campus_label_point(geom)) AS label_point, geom
FROM grounds LEFT JOIN placed USING (fid)
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS campus_labels_fid_idx ON campus_labels (fid);
CREATE INDEX IF NOT EXISTS campus_labels_point_idx ON campus_labels USING GIST (label_point);
CREATE INDEX IF NOT EXISTS campus_labels_geom_idx ON campus_labels USING GIST (geom);
SELECT settle_view('campus_labels', 'v5');

-- Lines a client draws as standing objects: fences, walls, hedges and guard
-- rails, power lines on their towers and poles, and the overhead wire over
-- electrified track. A closed barrier is stored as an area and comes through
-- as its polygon, so the client walks its ring; serving ST_Boundary instead
-- would hide the geometry from the tile envelope's index. `height` is the
-- tagged height in metres where there is one. `line` is a power line's own
-- `line` tag, where `busbar` and `bay` mark wiring inside a substation, which
-- stands on low gantries rather than towers.
--
-- Barriers also carry their tags as mapped, for a client that builds them along
-- the line: `fence_type`, `wall`, `material`, `colour`, `kerb`, and numeric
-- `width`, `layer` and `min_height`. `metres` is the height with feet
-- converted, which `height` reads as metres. `area` marks a polygon that is
-- solid rather than a ring. Gates come as points on the barrier they open, and
-- `handrail` also as the line of a flight of steps, with the `sides` it is on.
DROP VIEW IF EXISTS object_lines_live;
CREATE VIEW object_lines_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       CASE
         WHEN tags->>'power' = 'line' THEN 'power_line'
         WHEN tags->>'power' = 'minor_line' THEN 'power_minor_line'
         WHEN tags->>'highway' = 'steps' AND NOT tags ? 'barrier' THEN 'handrail'
         WHEN tags ? 'railway' AND geom_type <> 'point'
           AND (tags->>'electrified' = 'contact_line'
                OR tags->>'barrier' IN ('fence', 'wall', 'retaining_wall', 'hedge', 'guard_rail', 'city_wall'))
           THEN 'catenary'
         ELSE tags->>'barrier'
       END as kind,
       substring(tags->>'height' from '^[0-9]+(?:\.[0-9]+)?')::real as height,
       CASE WHEN tags ? 'power' THEN tags->>'line' END as line,
       b.fence_type, b.wall, b.material, b.colour, b.kerb, b.width, b.metres,
       b.area, b.sides, b.layer, b.min_height
FROM geo_places
LEFT JOIN LATERAL (
  SELECT tags->>'fence_type' as fence_type,
         tags->>'wall' as wall,
         tags->>'material' as material,
         COALESCE(tags->>'colour', tags->>'color') as colour,
         tags->>'kerb' as kerb,
         substring(tags->>'width' from '^[0-9]{1,3}(?:\.[0-9]+)?(?=\s*(?:m|$))')::real as width,
         (CASE
            WHEN tags->>'height' ~ '^[0-9]{1,3}\s*(''|ft|feet)' THEN
              0.3048 * (substring(tags->>'height' from '^[0-9]+')::real
                + COALESCE(substring(tags->>'height' from '''\s*([0-9]{1,2})')::real / 12, 0))
            ELSE substring(tags->>'height' from '^[0-9]{1,3}(?:\.[0-9]+)?(?=\s*(?:m|$))')::real
          END)::real as metres,
         NULLIF(tags->>'area', 'no') as area,
         CASE
           WHEN NOT tags ? 'highway' THEN NULL
           WHEN tags->>'handrail' IN ('left', 'right', 'both', 'center') THEN tags->>'handrail'
           WHEN tags->>'handrail:left' = 'yes' AND tags->>'handrail:right' = 'yes' THEN 'both'
           WHEN tags->>'handrail:left' = 'yes' THEN 'left'
           WHEN tags->>'handrail:right' = 'yes' THEN 'right'
           WHEN tags->>'handrail:center' = 'yes' THEN 'center'
           ELSE 'both'
         END as sides,
         substring(tags->>'layer' from '^-?[0-9]{1,2}$')::int as layer,
         substring(tags->>'min_height' from '^[0-9]{1,3}(?:\.[0-9]+)?')::real as min_height
  WHERE tags ? 'barrier' OR tags->>'highway' = 'steps'
) b ON true
WHERE (geom_type = 'point'
       AND tags->>'barrier' IN ('gate', 'lift_gate', 'swing_gate', 'sliding_gate', 'kissing_gate',
                                'wicket_gate', 'entrance', 'stile'))
   OR geom_type IN ('line', 'area')
  AND (tags->>'barrier' IN ('fence', 'wall', 'retaining_wall', 'hedge', 'guard_rail', 'city_wall',
                            'jersey_barrier', 'noise_barrier', 'sound_barrier', 'cable_barrier',
                            'handrail', 'chain', 'rope', 'ditch', 'kerb', 'gate', 'lift_gate',
                            'swing_gate', 'sliding_gate')
       OR (geom_type = 'line' AND tags->>'highway' = 'steps'
           AND (tags->>'handrail' IN ('yes', 'left', 'right', 'both', 'center')
                OR tags->>'handrail:left' = 'yes' OR tags->>'handrail:right' = 'yes'
                OR tags->>'handrail:center' = 'yes'))
       OR (geom_type = 'line' AND tags->>'power' IN ('line', 'minor_line'))
       OR (geom_type = 'line' AND tags->>'electrified' = 'contact_line'
           AND tags->>'railway' IN ('rail', 'light_rail', 'tram', 'narrow_gauge', 'subway')
           AND COALESCE(tags->>'tunnel', 'no') = 'no'));
SELECT ensure_stored_layer('object_lines', 'v2');

-- Outdoor flights of steps with what a client needs to build them: the way or
-- the area they are mapped as, and the tags that size them. The basemap draws
-- the same ways but carries none of these. `width` is in metres where it was
-- written so; the rest is text as mapped, except that `ramp` folds the kinds
-- of ramp beside the steps into one value.
DROP VIEW IF EXISTS stairs_live;
CREATE VIEW stairs_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       geom,
       CASE WHEN length(tags->>'step_count') < 5 THEN substring(tags->>'step_count' from '^[0-9]+$')::int END as step_count,
       substring(tags->>'width' from '^([0-9]+(?:\.[0-9]+)?) *m?$')::real as width,
       NULLIF(tags->>'incline', '') as incline,
       NULLIF(tags->>'surface', '') as surface,
       NULLIF(tags->>'handrail', '') as handrail,
       NULLIF(tags->>'handrail:left', '') as handrail_left,
       NULLIF(tags->>'handrail:right', '') as handrail_right,
       CASE
         WHEN tags->>'ramp:wheelchair' = 'yes' THEN 'wheelchair'
         WHEN tags->>'ramp:stroller' = 'yes' THEN 'stroller'
         WHEN tags->>'ramp:bicycle' = 'yes' THEN 'bicycle'
         ELSE NULLIF(NULLIF(tags->>'ramp', ''), 'no')
       END as ramp,
       NULLIF(NULLIF(tags->>'conveying', ''), 'no') as conveying,
       NULLIF(NULLIF(tags->>'bridge', ''), 'no') as bridge,
       NULLIF(tags->>'layer', '') as layer,
       NULLIF(tags->>'level', '') as level
FROM geo_places
WHERE geom_type IN ('line', 'area')
  -- Containment, so the index on `tags` finds the few steps in a large table.
  AND (tags @> '{"highway": "steps"}' OR (geom_type = 'area' AND tags @> '{"area:highway": "steps"}'))
  AND COALESCE(tags->>'tunnel', 'no') = 'no'
  AND COALESCE(tags->>'indoor', 'no') = 'no';
SELECT ensure_stored_layer('stairs', 'v1');

-- Areas and points a client plants with objects: solar arrays on the ground
-- (rooftop ones have no roof height to stand on), flower beds, scrub, planted
-- shrubbery, and single mapped shrubs. `kind` names it; `shape` carries a
-- shrubbery's `shrubbery:shape`, since a clipped box reads nothing like a bush.
DROP VIEW IF EXISTS object_areas_live;
CREATE VIEW object_areas_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       CASE
         WHEN tags->>'power' IN ('generator', 'plant') THEN 'solar'
         WHEN tags->>'landuse' = 'flowerbed' THEN 'flowerbed'
         WHEN tags->>'natural' = 'scrub' THEN 'scrub'
         WHEN tags->>'natural' = 'shrubbery' THEN 'shrubbery'
         ELSE 'shrub'
       END as kind,
       tags->>'shrubbery:shape' as shape
FROM geo_places
WHERE ((geom_type = 'area'
        AND ((tags->>'power' = 'generator' AND tags->>'generator:source' = 'solar')
             OR (tags->>'power' = 'plant' AND tags->>'plant:source' = 'solar')
             OR tags->>'landuse' = 'flowerbed'
             OR tags->>'natural' IN ('scrub', 'shrubbery')))
       OR (geom_type = 'point' AND tags->>'natural' = 'shrub'))
  AND COALESCE(tags->>'location', '') NOT IN ('roof', 'rooftop')
  AND COALESCE(tags->>'generator:place', '') <> 'roof';
SELECT ensure_stored_layer('object_areas', 'v1');

-- Golf course features (`golf=*`, and `disc_golf=*` holes and baskets):
-- playing surfaces as areas, each hole's line from tee to green, and the pins.
-- `kind` is the golf value (`heavy_rough` folds into `rough`). A hole also
-- comes as a point at its tee, carrying `ref` and `par`, so a client labels it
-- once rather than once per tile the line crosses. Disc golf tee pads are left
-- out: the hole's start is its tee.
-- Cart paths and water hazards are left out: nearly all carry `highway=*` or
-- `natural=water`, which the basemap already draws.
DROP VIEW IF EXISTS golf_features_live;
CREATE VIEW golf_features_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       CASE WHEN tags->>'golf' = 'heavy_rough' THEN 'rough' ELSE tags->>'golf' END as kind,
       NULL::text as ref,
       NULL::text as par
FROM geo_places
WHERE (geom_type = 'area'
       AND tags->>'golf' IN ('tee', 'fairway', 'green', 'rough', 'heavy_rough', 'bunker',
                             'driving_range'))
   OR (geom_type = 'line' AND tags->>'golf' = 'hole')
   OR (geom_type = 'point' AND tags->>'golf' = 'pin')
UNION ALL
SELECT osm_id * 4 + 3 as fid,
       id, ST_StartPoint(geom) as geom,
       'hole' as kind,
       NULLIF(tags->>'ref', '') as ref,
       NULLIF(tags->>'par', '') as par
FROM geo_places
WHERE geom_type = 'line' AND tags->>'golf' = 'hole' AND tags->>'ref' <> ''
UNION ALL
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       tags->>'disc_golf' as kind,
       NULL::text as ref,
       NULL::text as par
FROM geo_places
WHERE (geom_type = 'line' AND tags->>'disc_golf' = 'hole')
   OR (geom_type = 'point' AND tags->>'disc_golf' = 'basket')
UNION ALL
SELECT osm_id * 4 + 3 as fid,
       id, ST_StartPoint(geom) as geom,
       'hole' as kind,
       NULLIF(tags->>'ref', '') as ref,
       NULLIF(tags->>'par', '') as par
FROM geo_places
WHERE geom_type = 'line' AND tags->>'disc_golf' = 'hole' AND tags->>'ref' <> '';
SELECT ensure_stored_layer('golf_features', 'v1');

-- Ski areas: `landuse=winter_sports` outlines, pistes and lift pylons. The
-- lifts themselves are in the basemap's `transportation` layer already.
--
-- `piste` is the first `piste:type` (`nordic;hike;snowshoe` is a nordic trail).
-- A piste is `piste_area` only when it says so (`area=yes`, or a multipolygon).
-- The import makes a closed way a polygon unless it says `area=no`, and a closed
-- nordic loop is a line, so it comes as `piste` with its polygon for the client
-- to stroke. A `route=piste` relation is `route` when none of its ways carry
-- piste tags of their own, so it is the only thing drawing that trail, and
-- `route_name` when they do, for its name alone.
--
-- `scheme` is the signage convention where the piste lies, since one
-- `piste:difficulty` is a different colour on each continent: `na` (green
-- circle, blue square, black diamond) across North America, Oceania and China,
-- Korea and Mongolia, `jp` in Japan, `eu` everywhere else, South America
-- included.
DROP VIEW IF EXISTS ski_features_live;
CREATE VIEW ski_features_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       CASE WHEN tags->>'type' = 'route' THEN
                 CASE WHEN EXISTS (SELECT 1 FROM geo_places w
                                   WHERE w.tags ? 'piste:type' AND w.geom_type = 'line'
                                     AND w.osm_type = 'W' AND w.geom && p.geom
                                     AND ST_Covers(p.geom, w.geom))
                      THEN 'route_name' ELSE 'route' END
            WHEN geom_type = 'area' AND (osm_type = 'R' OR tags->>'area' = 'yes') THEN 'piste_area'
            ELSE 'piste' END as kind,
       NULLIF(NULLIF(lower(trim(split_part(tags->>'piste:type', ';', 1))), ''), 'yes') as piste,
       CASE WHEN lower(tags->>'piste:difficulty') IN
                 ('novice', 'easy', 'intermediate', 'advanced', 'expert', 'freeride', 'extreme')
            THEN lower(tags->>'piste:difficulty') END as difficulty,
       CASE WHEN tags->>'piste:grooming' ILIKE '%classic%' AND tags->>'piste:grooming' ILIKE '%skating%'
            THEN 'classic+skating'
            ELSE NULLIF(lower(trim(tags->>'piste:grooming')), '') END as grooming,
       CASE WHEN ST_X(centroid) BETWEEN 129.5 AND 146 AND ST_Y(centroid) BETWEEN 30 AND 41.5
              OR ST_X(centroid) BETWEEN 139 AND 146 AND ST_Y(centroid) BETWEEN 41.5 AND 46 THEN 'jp'
            WHEN (ST_X(centroid) BETWEEN -170 AND -50 AND ST_Y(centroid) > 15)
              OR (ST_X(centroid) > 110 AND ST_Y(centroid) < -10)
              OR (ST_X(centroid) BETWEEN 100 AND 129.5 AND ST_Y(centroid) BETWEEN 18 AND 49.5)
              OR (ST_X(centroid) BETWEEN 80 AND 100 AND ST_Y(centroid) BETWEEN 35 AND 49.5) THEN 'na'
            ELSE 'eu' END as scheme,
       COALESCE(NULLIF(tags->>'piste:name', ''), NULLIF(tags->>'name', '')) as name
FROM geo_places p
WHERE tags ? 'piste:type' AND geom_type IN ('line', 'area')
  AND (tags->>'type' IS DISTINCT FROM 'route' OR tags->>'route' = 'piste')
UNION ALL
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       CASE WHEN geom_type = 'area' THEN 'ski_area' ELSE 'pylon' END as kind,
       NULL, NULL, NULL, NULL, NULL
FROM geo_places
WHERE ((geom_type = 'area' AND tags->>'landuse' = 'winter_sports')
       OR (geom_type = 'point' AND tags->>'aerialway' = 'pylon'))
  AND NOT tags ? 'piste:type';
SELECT ensure_stored_layer('ski_features', 'v1');

-- Running tracks: `leisure=track` for running or athletics, or with no sport,
-- which is nearly always one. `kind` says how to draw it:
--
--  - `oval`: a closed track mapped with its infield inside. It comes as its
--    outline, wound clockwise on screen, so the lanes lie at a positive line
--    offset; a polygon would be stroked along its tile clip edges too.
--  - `surface`: a ring with its infield cut out, or too small to hold one.
--  - `line`: a lane, a straight or a runway.
--
-- `lanes` is the tag where it is a plain count. `scale` is how many times
-- longer a metre is on screen here than at 36°N, where clients size in metres.
DROP VIEW IF EXISTS sport_tracks_live;
CREATE VIEW sport_tracks_live AS
-- Preserve the three running kinds and keep other sports out of them. A
-- closed way is generally imported as an area even when it traces a lap.
-- A ring with a cutout, or explicit area=yes, maps the surface itself.
WITH candidates AS (
  SELECT *, lower(trim(split_part(tags->>'sport', ';', 1))) AS sport_tag,
         lower(coalesce(tags->>'skatepark:feature', tags->>'skateboard:feature',
             CASE WHEN tags->>'sport' = 'skateboard' THEN tags->>'man_made' END)) AS obstacle_tag
  FROM geo_places
  WHERE geom_type IN ('area', 'line')
    AND (tags @> '{"leisure":"track"}' OR tags ? 'mtb:scale' OR tags ? 'mtb:scale:imba'
         OR tags @> '{"sport":"mtb"}' OR tags @> '{"sport":"mountain_biking"}'
         OR tags ? 'skatepark:feature' OR tags ? 'skateboard:feature' OR tags @> '{"sport":"skateboard"}')
), classified AS (
  SELECT *, CASE
    WHEN obstacle_tag IN ('bowl','ramp','halfpipe','quarterpipe','funbox','ledge','rail','bank','stairs')
      THEN 'skate_feature'
    WHEN tags->>'leisure' = 'track' AND coalesce(sport_tag, 'running') IN ('running','athletics') THEN
      CASE WHEN geom_type = 'line' THEN 'line'
           WHEN area_m2 > 2000 AND ST_NRings(geom) = ST_NumGeometries(geom) THEN 'oval'
           ELSE 'surface' END
    WHEN tags->>'highway' = 'raceway' OR tags->>'indoor' = 'yes' OR coalesce(tags->>'tunnel', 'no') <> 'no' THEN NULL
    WHEN tags->>'leisure' = 'track'
      AND sport_tag IN ('horse_racing','equestrian','cycling','bmx','motocross','motor','motorcycle_trial','karting') THEN
      CASE WHEN geom_type = 'area' AND (tags->>'area' = 'yes' OR ST_NRings(geom) > ST_NumGeometries(geom))
           THEN 'course_area' ELSE 'course' END
    WHEN (tags->>'highway' IN ('path','cycleway','track','bridleway') OR tags->>'leisure' = 'track')
      AND (tags ? 'mtb:scale' OR tags ? 'mtb:scale:imba' OR sport_tag IN ('mtb','mountain_biking'))
      AND coalesce(tags->>'area','no') <> 'yes' AND coalesce(tags->>'bicycle','') NOT IN ('no','private','dismount')
      AND coalesce(tags->>'access','') NOT IN ('no','private') THEN 'mtb'
    END AS kind,
    substring(tags->>'width' from '^\s*([0-9]{1,2}(?:\.[0-9]+)?)\s*m?\s*$')::real AS metres
  FROM candidates
)
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) AS fid, id,
       CASE WHEN kind = 'oval' THEN ST_Boundary(ST_ForcePolygonCCW(geom))
            WHEN kind IN ('course','mtb') AND geom_type = 'area' THEN ST_Boundary(geom)
            ELSE geom END AS geom, kind,
       CASE WHEN tags->>'lanes' ~ '^[1-9][0-9]?$' THEN (tags->>'lanes')::int END AS lanes,
       round((cos(radians(36)) / cos(radians(ST_Y(centroid))))::numeric, 2)::real AS scale,
       name, sport_tag AS sport, tags->>'surface' AS surface,
       CASE WHEN metres BETWEEN 0.2 AND 60 THEN metres END AS width,
       CASE WHEN kind = 'skate_feature' THEN obstacle_tag END AS obstacle,
       CASE WHEN kind = 'mtb' THEN nullif(tags->>'mtb:scale','') END AS mtb_scale,
       CASE WHEN kind = 'mtb' THEN nullif(tags->>'mtb:scale:imba','') END AS imba,
       -- Polygon winding is not a direction of travel.
       CASE WHEN geom_type = 'line' THEN
         CASE coalesce(tags->>'oneway:bicycle',tags->>'oneway')
           WHEN 'yes' THEN 1 WHEN '1' THEN 1 WHEN 'true' THEN 1 WHEN '-1' THEN -1 END
       END AS oneway
FROM classified WHERE kind IS NOT NULL;
SELECT ensure_stored_layer('sport_tracks', 'v2');

-- Racing circuits: `highway=raceway`, from kart tracks to speedways. The basemap
-- has their lines, but neither what is raced on them nor how wide they are.
--
--  - `kind` is `line` for a course, along its middle and the way it is driven,
--    and `area` for tarmac mapped as a surface (`area=yes`, multipolygons).
--    The import makes an area of every closed way, so a lap comes as its ring.
--    `tyres` is a mapped wall of tyres (`barrier=tyres`), which has nothing else.
--  - `sport` is the first value of the tag, or `karting` where that is another one
--    and the name says kart.
--  - `pit` marks the lane past the pits, by its tag or a name that is just that.
--  - `width` in metres is the tag, else what is usual for the sport. A kart
--    track is wide or narrow by its length, all of its ways together, and no
--    wider than its bends leave room for: two stretches side by side stay two.
--  - `bridge` and `layer` say which stretch passes over which.
--
-- Window functions are fine here: the layer is stored, no tile reads the view.
DROP VIEW IF EXISTS raceways_live;
CREATE VIEW raceways_live AS
WITH course AS MATERIALIZED (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid, id,
         g.geom, ST_Transform(g.geom, 3857) as merc, cos(radians(ST_Y(centroid))) as k,
         CASE WHEN g.surface THEN 'area' ELSE 'line' END as kind,
         CASE WHEN lower(tags->>'sport') ~ '(^|;)\s*karting\s*(;|$)' AND tags->>'name' ~* 'kart' THEN 'karting'
              ELSE NULLIF(lower(trim(split_part(tags->>'sport', ';', 1))), '') END as sport,
         NULLIF(tags->>'surface', '') as surface,
         substring(tags->>'width' from '^\s*([0-9]{1,2}(?:\.[0-9]+)?)\s*m?\s*$')::float8 as tagged,
         -- A pit lane can double as a short circuit. Do not classify an
         -- alternating or multi-use stretch from a name fragment.
         CASE WHEN COALESCE(tags->>'oneway','') <> 'alternating' AND COALESCE(name, tags->>'name', '') NOT LIKE '%;%' AND
             (tags->>'raceway' IN ('pit_lane','pit_entry','pit_exit','pitlane','pit') OR tags->>'service' IN ('pit_lane','pitlane','pit')
              OR lower(btrim(COALESCE(name, tags->>'name'))) ~ '(^| )pit (lane|entry|exit)$'
              OR lower(btrim(COALESCE(name, tags->>'name'))) ~ '^pit ?(lane|road)$')
           THEN true END AS pit,
         COALESCE(tags->>'bridge', 'no') <> 'no' as bridge,
         COALESCE(substring(tags->>'layer' from '^\s*([+-]?[0-9]{1,2})\s*$')::smallint,
                  CASE WHEN COALESCE(tags->>'bridge', 'no') <> 'no' THEN 1 ELSE 0 END)::smallint as layer
  FROM geo_places
  CROSS JOIN LATERAL (
    SELECT geom_type = 'area' AND (osm_type = 'R' OR tags->>'area' = 'yes') as surface
  ) a
  CROSS JOIN LATERAL (
    SELECT a.surface, CASE
      WHEN a.surface THEN geo_places.geom
      WHEN tags->>'oneway' = '-1' THEN ST_Reverse(ring.geom)
      ELSE ring.geom END as geom
    FROM (SELECT CASE WHEN geom_type = 'area' THEN ST_Boundary(geo_places.geom) ELSE geo_places.geom END as geom) ring
  ) g
  WHERE geom_type IN ('line', 'area') AND tags @> '{"highway": "raceway"}'
    AND COALESCE(tags->>'tunnel', 'no') = 'no'
),
-- The ways of one track, which meet or nearly do.
track AS (
  SELECT c.*, ST_ClusterDBSCAN(merc, 20, 1) OVER (PARTITION BY sport) as track
  FROM course c WHERE kind = 'line'
),
size AS MATERIALIZED (
  SELECT sport, track, sum(ST_Length(merc) * k) as len FROM track GROUP BY sport, track
),
-- A kart track every four metres, each time with its direction.
piece AS MATERIALIZED (
  SELECT t.track, t.k, ST_X(a) as x, ST_Y(a) as y, (ST_X(b) - ST_X(a)) / l as dx, (ST_Y(b) - ST_Y(a)) / l as dy
  FROM track t
  CROSS JOIN LATERAL ST_DumpSegments(ST_Segmentize(t.merc, 4 / t.k)) s
  CROSS JOIN LATERAL (SELECT ST_StartPoint(s.geom) as a, ST_EndPoint(s.geom) as b, NULLIF(ST_Length(s.geom), 0) as l) e
  WHERE t.sport = 'karting' AND t.tagged IS NULL
),
-- What lies beside it within twelve metres and runs alongside.
beside AS (
  SELECT p.track, min(sqrt((q.x - p.x) ^ 2 + (q.y - p.y) ^ 2) * p.k) as apart
  FROM piece p JOIN piece q ON q.track = p.track
    AND q.x BETWEEN p.x - 12 / p.k AND p.x + 12 / p.k AND q.y BETWEEN p.y - 12 / p.k AND p.y + 12 / p.k
    AND abs(p.dx * q.dx + p.dy * q.dy) > 0.9
    AND abs((q.x - p.x) * p.dy - (q.y - p.y) * p.dx) > 2 * abs((q.x - p.x) * p.dx + (q.y - p.y) * p.dy) + 2
  GROUP BY p.track, p.x, p.y
),
room AS MATERIALIZED (
  -- Not the least: a crossing or a slip of the mapper is no reason.
  SELECT track, percentile_cont(0.1) WITHIN GROUP (ORDER BY apart) as apart
  FROM beside GROUP BY track HAVING count(*) >= 4
)
SELECT t.fid, t.id, t.geom, t.kind, t.sport, t.surface,
       round(CASE
         WHEN t.tagged BETWEEN 1.5 AND 40 THEN t.tagged
         WHEN t.pit AND t.sport IS DISTINCT FROM 'karting' THEN 8
         WHEN t.sport = 'karting' THEN
           greatest(3, least(CASE WHEN s.len < 400 THEN 5 WHEN s.len < 800 THEN 6.5 ELSE 8 END, 0.8 * r.apart))
         WHEN t.sport IN ('rc_car', 'model_racing') THEN 3
         WHEN t.sport IN ('bmx', 'cycling') THEN 5
         WHEN t.sport IN ('motocross', 'motorcycle_trial') THEN 6
         WHEN t.sport IS NULL AND s.len < 500 THEN 6
         ELSE 11
       END::numeric, 1)::real as width,
       t.bridge, t.layer, t.pit
FROM track t
JOIN size s ON s.sport IS NOT DISTINCT FROM t.sport AND s.track = t.track
LEFT JOIN room r ON r.track = t.track AND t.sport = 'karting'
UNION ALL
SELECT fid, id, geom, kind, sport, surface, NULL, bridge, layer, pit
FROM course WHERE kind = 'area'
UNION ALL
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END), id,
       CASE WHEN geom_type = 'area' THEN ST_Boundary(geom) ELSE geom END, 'tyres',
       NULL, NULL, NULL, false, 0::smallint, NULL
FROM geo_places
WHERE geom_type IN ('line', 'area') AND tags @> '{"barrier": "tyres"}'
UNION ALL
SELECT osm_id * 4, id, geom, 'start_finish', NULL, NULL, NULL, NULL, NULL, NULL
FROM geo_places WHERE osm_type = 'N' AND geom_type = 'point'
  AND (tags @> '{"raceway":"start-finish"}' OR tags @> '{"raceway":"start_finish"}');
SELECT ensure_stored_layer('raceways', 'v3');

-- Roller coaster tracks: `roller_coaster=track`, and the older
-- `railway=roller_coaster` that some parks still carry.
--
-- A closed track is stored as an area, since the import turns every closed way
-- into a polygon unless it says area=no, and nobody tags a coaster that way. It
-- is served as its ring, so the layer is lines all the way through and a
-- client draws the rails rather than a filled loop.
--
-- `id` is served because a 3D landmark lists the track ways it stands in for
-- among its `replaces`, and a client hides exactly those, matched on `id`, the
-- way it hides buildings.
--
-- Stored: the geometry is an expression no index on `geom` answers, and the
-- few hundred tracks in a continent were otherwise fetched through the tags
-- GIN index on every detail tile, coaster in view or not. `@>` is what lets
-- the build use that index.
DROP VIEW IF EXISTS coaster_tracks_live;
CREATE VIEW coaster_tracks_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, name,
       CASE WHEN geom_type = 'area' THEN ST_Boundary(geom) ELSE geom END as geom,
       -- Both spellings, NULL where there is none, as in buildings_3d below.
       NULLIF(COALESCE(tags->>'colour', tags->>'color', ''), '') as colour,
       -- Which stretch passes over which, for draw order. A small integer or
       -- nothing: a pattern match rather than a cast, so a stray "1;2" drops
       -- the key instead of failing the tile.
       substring(tags->>'layer' from '^\s*([+-]?[0-9]{1,2})\s*$')::smallint as layer
FROM geo_places
WHERE geom_type IN ('line', 'area')
  AND (tags @> '{"roller_coaster": "track"}' OR tags @> '{"railway": "roller_coaster"}');
SELECT ensure_stored_layer('coaster_tracks', 'v1');

-- ─── 3D buildings ────────────────────────────────────────────────────────────
--
-- Building outlines and building:parts, with the flag that tells them apart.
--
-- OpenStreetMap's Simple 3D Buildings scheme maps a detailed building twice: an
-- outline tagged `building=*` covering the whole footprint, and one or more
-- `building:part=*` polygons inside it carrying the real heights and colours.
-- A 3D renderer must draw the parts and NOT the outline, or it draws both — two
-- solids in the same place, z-fighting, one at the outline's default height and
-- default colour and one at the part's own.
--
-- OpenMapTiles has a field for exactly this, `hide_3d`, set on the outline. Our
-- basemap is a stock OpenMapTiles build whose building layer carries only
-- `colour`, `render_height` and `render_min_height` — no `hide_3d` — so the
-- client's `["!has", "hide_3d"]` filter has nothing to bite on and every
-- part-mapped building renders doubled. Same reasoning as the views above: the
-- features are already in geo_places with their full tag set, so serving them
-- ourselves beats waiting on a custom Planetiler profile and a pmtiles rebuild.
--
-- Stored (see Stored layers above), because `hide_3d` is a spatial self-join —
-- which outlines contain a part — and a join cannot be pushed down into
-- Martin's per-tile envelope filter. Computed once, indexed, and read like a
-- table. Each refresh builds a second copy and swaps it in, which needs no
-- unique index and no diff against the copy being served.
--
-- A database upgraded from the materialized view this used to be keeps serving
-- it until the first refresh replaces it; the API does not start that one. Bump the version below with any
-- change to the SELECT and startup rebuilds the table in the background.

-- Heights arrive as free text — "12", "12 m", "~10", "3,5" are all in use — and
-- a plain cast turns one bad value into a failed tile for the whole area. The
-- leading number is taken where there is one and the row falls through to the
-- level count otherwise, which is what OpenMapTiles does, as are 3.66m a storey
-- and 5m for a building that records neither: a building served from here and
-- one served from the basemap stand the same height.
CREATE OR REPLACE FUNCTION building_render_height(tags jsonb) RETURNS real
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT COALESCE(NULLIF(substring(tags->>'height' from '^\s*([0-9]+(?:\.[0-9]+)?)'), '')::real,
                  NULLIF(substring(tags->>'building:levels' from '^\s*([0-9]+(?:\.[0-9]+)?)'), '')::real * 3.66,
                  5)::real
$$;

CREATE OR REPLACE FUNCTION building_render_min_height(tags jsonb) RETURNS real
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT COALESCE(NULLIF(substring(tags->>'min_height' from '^\s*([0-9]+(?:\.[0-9]+)?)'), '')::real,
                  NULLIF(substring(tags->>'building:min_level' from '^\s*([0-9]+(?:\.[0-9]+)?)'), '')::real * 3.66,
                  0)::real
$$;

-- What the two functions above cannot say without moving buildings under the
-- clients that already read them, `osm_metres` (defined further up) can.
-- `top_height` and `base_height` below carry the difference where there is one.
-- It and the functions below are STRICT so a tag that is not there costs
-- nothing, as on most buildings: half the time they add to a rebuild.

-- Airfields: what the ground of an airport is paved and painted with. The
-- basemap's `aeroway` layer has only a class and a ref, so a client can neither
-- size a strip nor tell asphalt from grass. `kind` says how to draw a feature:
--
--  - areas: `runway`, `taxiway`, `apron`, `helipad` and `stopway` (blast pads
--    and overruns too), the true shape where it is mapped;
--  - lines: `runway`, `taxiway`, `taxilane`, `stopway`, `displaced` (the part of
--    a runway before its displaced threshold, running toward it), `stand` (the
--    lead-in line of a parking position) and `hold`.
--
-- `surface` is the tag, `width` metres. A `runway` line is the whole strip
-- between its thresholds, joined where it is mapped in pieces, and
-- `a_lon`/`a_lat`/`b_lon`/`b_lat` are its two ends: markings are laid out from
-- the threshold, which is in another tile for most of them. `a_ref` and `b_ref`
-- are the numbers painted there and `length` its metres. All of these are left
-- out for a strip that is not straight, and the numbers where the ref names no
-- two directions.
--
-- `crossings` lists the paved runways that cross or touch a runway, as numbers
-- apart by spaces and runways apart by `;`: both ends of the middle line of the
-- other, each as metres from `a` toward `b` and metres to the right of that
-- way, then its width, and 1 where this runway gives way. Where two cross, the
-- marks of one run through and those of the other are interrupted. The order is
-- that of the approaches, which OSM does not tell: the longer one goes through,
-- then the wider.
--
-- A `hold` is the line painted across a taxiway, with the runway on its left:
-- the way as mapped, or for a node a line as wide as its taxiway. `hold` says
-- which: `runway`, `ils` or `intermediate`.

-- Widths are tagged in metres, but imports left feet without a unit: no runway
-- is over 65 m wide except by that mistake.
CREATE OR REPLACE FUNCTION airfield_width(value text) RETURNS real
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE WHEN w BETWEEN 3 AND 65 THEN w WHEN w > 65 AND w <= 330 THEN round((w * 0.3048)::numeric, 1) END::real
  FROM (SELECT osm_metres(value) AS w) v
$$;

-- One of a runway's two names, as it is painted: American runways drop the zero
-- of `04L`, which their tags often keep. The box leaves out all of Canada, which
-- does not, and with it the northern edge of the United States.
CREATE OR REPLACE FUNCTION airfield_number(value text, at geometry) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE
    WHEN n !~ '^(0?[1-9]|[12][0-9]|3[0-6])[LCRWGSTU]?$' THEN NULL
    WHEN at && ST_MakeEnvelope(-125, 24.5, -66.9, 41.6, 4326) OR at && ST_MakeEnvelope(-124.8, 41.6, -95.2, 48.9, 4326)
      THEN ltrim(n, '0')
    ELSE n END
  FROM (SELECT upper(trim(value)) AS n) v
$$;

DROP VIEW IF EXISTS airfields_live;
CREATE VIEW airfields_live AS
WITH strips AS MATERIALIZED (
  SELECT osm_id, geom, NULLIF(trim(tags->>'ref'), '') AS ref,
         osm_word(tags->>'surface') AS surface, airfield_width(tags->>'width') AS width,
         CASE WHEN tags->>'aeroway' = 'stopway' OR tags->>'runway' IN ('stopway', 'blast_pad', 'overrun') THEN 'stopway'
              -- The tag is also put on whole runways that have such a threshold.
              WHEN tags->>'runway' = 'displaced_threshold' AND ST_Length(geom::geography) < 1000 THEN 'displaced'
              ELSE 'runway' END AS kind
  FROM geo_places
  WHERE geom_type = 'line' AND tags->>'aeroway' IN ('runway', 'stopway')
),
joined AS (
  SELECT min(osm_id) AS osm_id, ref, mode() WITHIN GROUP (ORDER BY surface) AS surface, max(width) AS width,
         (ST_Dump(ST_LineMerge(ST_Collect(geom)))).geom AS geom
  FROM (SELECT *, CASE WHEN ref IS NULL THEN osm_id
                       ELSE -ST_ClusterDBSCAN(geom, 0, 1) OVER (PARTITION BY ref) END AS part
        FROM strips WHERE kind = 'runway') s
  GROUP BY ref, part
),
runways AS MATERIALIZED (
  SELECT j.osm_id, j.ref, j.surface, j.geom, e.a, e.b, e.length,
         -- A rectangle's width from its area and outline.
         COALESCE(j.width, (
           SELECT round(((o.half - sqrt(greatest(o.half * o.half - 4 * o.area, 0))) / 2)::numeric, 1)::real
           FROM (SELECT p.area_m2 AS area, ST_Perimeter(p.geom::geography) / 2 AS half
                 FROM geo_places p
                 WHERE p.geom_type = 'area' AND p.tags->>'aeroway' = 'runway'
                   AND ST_Contains(p.geom, ST_LineInterpolatePoint(j.geom, 0.5))
                 ORDER BY p.area_m2 LIMIT 1) o
           WHERE o.half * o.half > 8 * o.area)) AS width,
         ST_DistanceSphere(e.a, e.b) > 0.995 * e.length AS straight
  FROM joined j,
       LATERAL (SELECT ST_StartPoint(j.geom) AS a, ST_EndPoint(j.geom) AS b,
                       ST_LengthSpheroid(j.geom, 'SPHEROID["WGS 84",6378137,298.257223563]') AS length) e
),
named AS (
  SELECT r.*, airfield_number(split_part(ref, '/', 1), a) AS one, airfield_number(split_part(ref, '/', 2), a) AS two,
         -- Whether the first number is the one read on the way from a to b.
         cos(radians(NULLIF(substring(ref from '^\s*([0-9]{1,2})'), '')::int * 10) - ST_Azimuth(a::geography, b::geography)) > 0 AS onward
  FROM runways r
),
-- Paved ones, in metres of the map: it keeps angles, so what is measured along a
-- runway is a share of its length. What does not say is paved if it is one of a
-- pair.
paved AS MATERIALIZED (
  SELECT osm_id, ST_Transform(a, 3857) AS a, ST_Transform(b, 3857) AS b, round(length::numeric, 1) AS length,
         COALESCE(width, CASE WHEN ref ~ '[LRC]$' THEN 45 ELSE 30 END) AS width, ST_Envelope(geom) AS box
  FROM runways
  WHERE straight AND length BETWEEN 100 AND 10000
    AND CASE WHEN surface IN ('asphalt', 'concrete', 'paved', 'concrete:plates', 'bitumen', 'tarmac', 'metal') THEN true
             WHEN surface IN ('grass', 'turf', 'grass_paver', 'gravel', 'fine_gravel', 'dirt', 'earth', 'ground', 'sand',
                              'unpaved', 'compacted', 'clay', 'mud', 'pebblestone', 'rock', 'snow', 'ice', 'water') THEN false
             ELSE COALESCE(ref ~ '[LRC]$', false) END
),
-- Candidates share a cell of a tenth of a degree, so that no runway is held
-- against every other in the world.
cells AS (
  SELECT osm_id, x, y
  FROM paved, generate_series(floor(ST_XMin(box) * 10 - 0.01)::int, floor(ST_XMax(box) * 10 + 0.01)::int) x,
       generate_series(floor(ST_YMin(box) * 10 - 0.01)::int, floor(ST_YMax(box) * 10 + 0.01)::int) y
),
crossed AS (
  SELECT m.osm_id, string_agg(concat_ws(' ', round(f.s1::numeric, 1), round(f.t1::numeric, 1), round(f.s2::numeric, 1),
                                        round(f.t2::numeric, 1), round(o.width::numeric, 1),
                                        CASE WHEN (o.length, o.width, o.osm_id) > (m.length, m.width, m.osm_id) THEN 1 ELSE 0 END),
                              ';' ORDER BY o.osm_id) AS crossings
  FROM (SELECT DISTINCT c.osm_id AS one, d.osm_id AS other FROM cells c JOIN cells d USING (x, y) WHERE c.osm_id <> d.osm_id) p
  JOIN paved m ON m.osm_id = p.one
  JOIN paved o ON o.osm_id = p.other,
  LATERAL (SELECT (ST_X(m.b) - ST_X(m.a)) / m.length::float8 AS ux, (ST_Y(m.b) - ST_Y(m.a)) / m.length::float8 AS uy) u,
  LATERAL (SELECT u.ux * u.ux + u.uy * u.uy AS size, ST_X(o.a) - ST_X(m.a) AS x1, ST_Y(o.a) - ST_Y(m.a) AS y1,
                  ST_X(o.b) - ST_X(m.a) AS x2, ST_Y(o.b) - ST_Y(m.a) AS y2) d,
  LATERAL (SELECT (d.x1 * u.ux + d.y1 * u.uy) / d.size AS s1, (d.x1 * u.uy - d.y1 * u.ux) / d.size AS t1,
                  (d.x2 * u.ux + d.y2 * u.uy) / d.size AS s2, (d.x2 * u.uy - d.y2 * u.ux) / d.size AS t2) f
  WHERE ST_DWithin(ST_MakeLine(m.a, m.b), ST_MakeLine(o.a, o.b), (m.width + o.width) / 2 * sqrt(d.size))
  GROUP BY m.osm_id
),
-- What a mark or a pad lies next to is looked up in geo_places, by its index.
marks AS MATERIALIZED (
  SELECT osm_type, osm_id, geom, COALESCE(lower(tags->>'holding_position:type'), 'runway') AS hold
  FROM geo_places
  WHERE tags->>'aeroway' = 'holding_position' AND geom_type IN ('line', 'point')
),
holds AS (
  SELECT osm_type, osm_id, hold, geom FROM marks WHERE GeometryType(geom) = 'LINESTRING'
  UNION ALL
  SELECT m.osm_type, m.osm_id, m.hold,
         ST_MakeLine(ST_Project(m.geom::geography, t.half, t.along + pi() / 2)::geometry,
                     ST_Project(m.geom::geography, t.half, t.along - pi() / 2)::geometry)
  FROM marks m, LATERAL (
    SELECT COALESCE(airfield_width(n.tags->>'width'), CASE n.tags->>'aeroway' WHEN 'taxiway' THEN 18 ELSE 15 END) / 2.0 AS half,
           ST_Azimuth(ST_LineInterpolatePoint(n.geom, greatest(n.at - n.step, 0))::geography,
                      ST_LineInterpolatePoint(n.geom, least(n.at + n.step, 1))::geography) AS along
    FROM (SELECT w.tags, w.geom, ST_LineLocatePoint(w.geom, m.geom) AS at,
                 least(2 / greatest(ST_Length(w.geom::geography), 1), 1) AS step
          FROM geo_places w
          WHERE w.geom_type = 'line' AND w.tags->>'aeroway' IN ('taxiway', 'taxilane') AND ST_DWithin(w.geom, m.geom, 0.00001)
          ORDER BY w.geom <-> m.geom, w.osm_id LIMIT 1) n) t
  WHERE GeometryType(m.geom) = 'POINT' AND t.along IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM geo_places l
                    WHERE l.geom_type = 'line' AND l.tags->>'aeroway' = 'holding_position'
                      AND ST_DWithin(l.geom, m.geom, 0.00005))
)
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) AS fid, geom,
       CASE WHEN tags->>'runway' IN ('stopway', 'blast_pad', 'overrun') THEN 'stopway'
            WHEN tags->>'aeroway' = 'taxilane' THEN 'taxiway' ELSE tags->>'aeroway' END AS kind,
       NULLIF(trim(tags->>'ref'), '') AS ref, osm_word(tags->>'surface') AS surface, NULL::real AS width,
       NULL::text AS hold, NULL::real AS length, NULL::text AS a_ref, NULL::text AS b_ref,
       NULL::float8 AS a_lon, NULL::float8 AS a_lat, NULL::float8 AS b_lon, NULL::float8 AS b_lat, NULL::text AS crossings
FROM geo_places
WHERE geom_type = 'area' AND tags->>'aeroway' IN ('runway', 'taxiway', 'taxilane', 'apron', 'helipad', 'stopway')
UNION ALL
SELECT osm_id * 4 + 1, geom, 'runway', ref, surface, width, NULL,
       CASE WHEN straight THEN round(length::numeric, 1) END::real,
       CASE WHEN straight AND one IS NOT NULL AND two IS NOT NULL THEN CASE WHEN onward THEN one ELSE two END END,
       CASE WHEN straight AND one IS NOT NULL AND two IS NOT NULL THEN CASE WHEN onward THEN two ELSE one END END,
       CASE WHEN straight THEN ST_X(a) END, CASE WHEN straight THEN ST_Y(a) END,
       CASE WHEN straight THEN ST_X(b) END, CASE WHEN straight THEN ST_Y(b) END, c.crossings
FROM named LEFT JOIN crossed c USING (osm_id)
UNION ALL
-- Before a displaced threshold and past the end: as wide as the runway there,
-- and running toward it.
SELECT s.osm_id * 4 + 1, CASE WHEN ST_DWithin(ST_StartPoint(s.geom), r.geom, 0.000001) THEN ST_Reverse(s.geom) ELSE s.geom END,
       s.kind, s.ref, COALESCE(s.surface, r.surface), COALESCE(s.width, r.width),
       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM strips s LEFT JOIN LATERAL (
  SELECT n.geom, osm_word(n.tags->>'surface') AS surface, airfield_width(n.tags->>'width') AS width
  FROM geo_places n
  WHERE n.geom_type = 'line' AND n.tags->>'aeroway' = 'runway' AND n.osm_id <> s.osm_id
    AND ST_DWithin(n.geom, s.geom, 0.000001)
  -- A pad past a displaced threshold touches both; the runway is the longer.
  ORDER BY ST_Length(n.geom) DESC, n.osm_id LIMIT 1) r ON true
WHERE s.kind <> 'runway'
UNION ALL
SELECT osm_id * 4 + 1, geom, tags->>'aeroway', NULLIF(trim(tags->>'ref'), ''), osm_word(tags->>'surface'),
       airfield_width(tags->>'width'), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM geo_places WHERE geom_type = 'line' AND tags->>'aeroway' IN ('taxiway', 'taxilane')
UNION ALL
SELECT osm_id * 4 + 1, geom, 'stand', NULLIF(trim(tags->>'ref'), ''), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM geo_places WHERE geom_type = 'line' AND tags->>'aeroway' = 'parking_position'
UNION ALL
SELECT h.osm_id * 4 + CASE h.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END,
       CASE WHEN r.left_of THEN h.geom ELSE ST_Reverse(h.geom) END,
       'hold', NULL, NULL, NULL, h.hold, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM holds h, LATERAL (
  SELECT (ST_X(e) - ST_X(s)) * (ST_Y(p) - ST_Y(s)) - (ST_Y(e) - ST_Y(s)) * (ST_X(p) - ST_X(s)) > 0 AS left_of
  FROM (SELECT ST_StartPoint(h.geom) AS s, ST_EndPoint(h.geom) AS e, ST_ClosestPoint(n.geom, h.geom) AS p
        FROM geo_places n
        WHERE n.geom_type = 'line' AND n.tags->>'aeroway' = 'runway' AND ST_DWithin(n.geom, h.geom, 0.03)
        ORDER BY n.geom <-> h.geom, n.osm_id LIMIT 1) c) r
WHERE h.hold IN ('runway', 'ils', 'intermediate');
SELECT ensure_stored_layer('airfields', 'v1');

-- `roof:shape` as one of the values the Simple 3D Buildings scheme documents,
-- misspellings and other names in use included. NULL for flat roofs and for
-- what names no shape (`many`).
CREATE OR REPLACE FUNCTION building_roof_shape(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE osm_word(value)
    WHEN 'gabled' THEN 'gabled' WHEN 'gable' THEN 'gabled' WHEN 'gabbled' THEN 'gabled'
    WHEN 'pitched' THEN 'gabled' WHEN 'gabled_row' THEN 'gabled'
    WHEN 'gabled_height_moved' THEN 'gabled_height_moved'
    WHEN 'hipped' THEN 'hipped' WHEN 'hip' THEN 'hipped' WHEN 'equal_hipped' THEN 'hipped'
    WHEN 'half_hipped' THEN 'half-hipped'
    WHEN 'side_hipped' THEN 'side_hipped'
    WHEN 'side_half_hipped' THEN 'side_half-hipped'
    WHEN 'hipped_and_gabled' THEN 'hipped-and-gabled' WHEN 'gablet' THEN 'hipped-and-gabled'
    WHEN 'dutch_gable' THEN 'hipped-and-gabled'
    WHEN 'skillion' THEN 'skillion' WHEN 'lean_to' THEN 'skillion' WHEN 'shed' THEN 'skillion'
    WHEN 'slanted' THEN 'skillion' WHEN 'sloped' THEN 'skillion' WHEN 'mono_pitched' THEN 'skillion'
    WHEN 'pyramidal' THEN 'pyramidal' WHEN 'pyramid' THEN 'pyramidal'
    WHEN 'cone' THEN 'cone' WHEN 'conical' THEN 'cone'
    WHEN 'dome' THEN 'dome' WHEN 'domed' THEN 'dome'
    WHEN 'onion' THEN 'onion'
    WHEN 'round' THEN 'round' WHEN 'rounded' THEN 'round' WHEN 'barrel' THEN 'round' WHEN 'arched' THEN 'round'
    WHEN 'gambrel' THEN 'gambrel'
    WHEN 'mansard' THEN 'mansard'
    WHEN 'saltbox' THEN 'saltbox' WHEN 'double_saltbox' THEN 'double_saltbox'
    WHEN 'quadruple_saltbox' THEN 'quadruple_saltbox'
    WHEN 'crosspitched' THEN 'crosspitched' WHEN 'cross_pitched' THEN 'crosspitched'
    WHEN 'cross_gabled' THEN 'crosspitched'
    WHEN 'sawtooth' THEN 'sawtooth'
    WHEN 'butterfly' THEN 'butterfly'
  END
$$;

-- Playgrounds and outdoor seating: what a client needs to stand equipment and
-- tables on. `kind` is `playground` or `seating` for a mapped place, `venue` for
-- a café or the like that says it has outdoor seating without a place of its
-- own mapped, and `equipment` for one piece, whose `playground=*` value is
-- `item`. `place` is where a venue's tables stand (`sidewalk`, `patio`, ...),
-- `covered` whether there is a roof over them, and `direction` the bearing in
-- degrees that a piece faces, where mapped.
--
-- What is indoors or on a roof is left out: a client has no height to stand it
-- at. So are paint and water (`hopscotch`, `map`, `splash_pad`) of the
-- equipment, which are nothing to stand.
DROP VIEW IF EXISTS play_seating_live;
CREATE VIEW play_seating_live AS
SELECT * FROM (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
         id, geom,
         CASE
           WHEN tags->>'leisure' = 'playground' THEN 'playground'
           WHEN tags->>'leisure' = 'outdoor_seating' THEN 'seating'
           WHEN tags ? 'playground' AND osm_word(tags->>'playground') NOT IN
             ('yes', 'no', 'hopscotch', 'map', 'splash_pad', 'water') THEN 'equipment'
           WHEN osm_word(tags->>'outdoor_seating') NOT IN
             ('no', 'none', 'separate', 'roof', 'rooftop', 'balcony') THEN 'venue'
         END as kind,
         CASE WHEN COALESCE(tags->>'leisure', '') NOT IN ('playground', 'outdoor_seating')
              THEN left(osm_word(tags->>'playground'), 40) END as item,
         CASE WHEN osm_word(tags->>'outdoor_seating') IN
                ('sidewalk', 'street', 'parklet', 'pedestrian_zone', 'garden', 'patio', 'terrace',
                 'veranda', 'backyard', 'courtyard', 'deck')
              THEN osm_word(tags->>'outdoor_seating') END as place,
         CASE WHEN COALESCE(tags->>'covered', 'no') NOT IN ('no', 'partial')
                OR tags->>'building' IN ('roof', 'canopy') OR tags->>'shelter' = 'yes'
              THEN true END as covered,
         osm_bearing(tags->>'direction') as direction,
         CASE WHEN tags->>'leisure' = 'playground' THEN left(osm_word(tags->>'surface'), 40) END as surface
  FROM geo_places
  WHERE geom_type IN ('point', 'line', 'area')
    AND (tags->>'leisure' IN ('playground', 'outdoor_seating') OR tags ? 'playground' OR tags ? 'outdoor_seating')
    AND COALESCE(tags->>'indoor', 'no') = 'no'
    AND COALESCE(tags->>'location', '') NOT IN ('indoor', 'underground', 'roof', 'rooftop')
) places
WHERE kind IS NOT NULL;
SELECT ensure_stored_layer('play_seating', 'v1');

-- Kilowatts of `generator:output:electricity`: "2 MW", "2,3 MW", "225 kW".
CREATE OR REPLACE FUNCTION osm_kilowatts(value text) RETURNS real
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT (replace(substring(value from '^\s*([0-9]{1,7}(?:[.,][0-9]{1,6})?)\s*(?:[kKMGgm]?[Ww])'), ',', '.')::numeric
    * CASE substring(value from '^\s*[0-9.,]+\s*([kKMGgm]?)[Ww]')
        WHEN 'M' THEN 1000 WHEN 'm' THEN 1000 WHEN 'G' THEN 1000000 WHEN 'g' THEN 1000000
        WHEN '' THEN 0.001 ELSE 1 END)::real
$$;

-- Wind turbines and old windmills, one point each, for a client that stands
-- models of them. They are seen from far off, so they start at low zooms and
-- carry nothing but what their size follows from. Few say it all: a client
-- takes the rotor from the output where neither height nor rotor is mapped.
DROP VIEW IF EXISTS wind_turbines_live;
CREATE VIEW wind_turbines_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id,
       CASE WHEN geom_type = 'point' THEN geom ELSE ST_PointOnSurface(geom) END as geom,
       CASE WHEN tags->>'power' = 'generator' THEN 'turbine' ELSE tags->>'man_made' END as kind,
       CASE WHEN osm_word(tags->>'generator:type') = 'vertical_axis' THEN 'vertical' END as axis,
       osm_metres(tags->>'height') as height,
       osm_metres(COALESCE(tags->>'height:hub', tags->>'hub:height', tags->>'turbine:height:hub')) as hub,
       osm_metres(COALESCE(tags->>'rotor:diameter', tags->>'turbine:rotor:diameter')) as rotor,
       osm_kilowatts(tags->>'generator:output:electricity') as output
FROM geo_places
WHERE geom_type IN ('point', 'area')
  AND ((tags->>'power' = 'generator' AND tags->>'generator:source' = 'wind')
       OR tags->>'man_made' IN ('windmill', 'windpump'))
  AND COALESCE(tags->>'location', '') NOT IN ('roof', 'rooftop')
  AND COALESCE(tags->>'generator:place', '') <> 'roof';
SELECT ensure_stored_layer('wind_turbines', 'v1');

-- The name of a flag without the words that only say it is one: `Flag of the
-- Netherlands` and `Netherlands` are the same. As `plain` in tools/flags/build.py.
CREATE OR REPLACE FUNCTION flag_word(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT trim(regexp_replace(regexp_replace(regexp_replace(
    trim(replace(lower(value), '_', ' ')), '^(the )?flag of ', ''), '^the ', ''), '( state| national)? flag$', ''))
$$;

-- What may be said of a flag and the key of its picture: `what` is `flag` or
-- `subject` for a Wikidata id, `code` for an ISO code or `name` for a name as
-- `flag_word` makes it. With it comes the kind of flag that is meant (`flag:type`),
-- the countries it belongs to, whether one of them has to be named (`scoped`), and
-- whether it is only another name (`alias`). An empty key is a flag that is known
-- but may not be found this way: it keeps another from being taken for it.
CREATE TABLE IF NOT EXISTS flag_names (
  what text, name text, key text, kind text, places text, scoped boolean, alias boolean,
  PRIMARY KEY (what, name, key, kind, places, scoped, alias));
WITH listed AS (
  SELECT r->>0 AS what, r->>1 AS name, r->>2 AS key, r->>3 AS kind, r->>4 AS places, (r->>5)::boolean AS scoped, (r->>6)::boolean AS alias
  FROM jsonb_array_elements(
-- <flags: written by tools/flags/build.py>
'[
["code","AD","AD","national","AD",false,false],["code","AE","AE","national","AE",false,false],["code","AF","","national","AF",false,false],
["code","AG","AG","national","AG",false,false],["code","AI","AI","national","AI",false,false],["code","AL","AL","national","AL",false,false],
["code","AM","AM","national","AM",false,false],["code","AN","","national","AN",false,false],["code","AO","AO","national","AO",false,false],
["code","AQ","","regional","AQ",false,false],["code","AR","AR","national","AR",false,false],["code","AS","AS","national","AS",false,false],
["code","AT","AT","national","AT",false,false],["code","AU","AU","national","AU",false,false],["code","AU-ACT","AU-ACT","regional","AU",true,false],
["code","AU-NSW","AU-NSW","regional","AU",true,false],["code","AU-NT","AU-NT","regional","AU",true,false],
["code","AU-QLD","AU-QLD","regional","AU",true,false],["code","AU-SA","AU-SA","regional","AU",true,false],
["code","AU-TAS","AU-TAS","regional","AU",true,false],["code","AU-VIC","AU-VIC","regional","AU",true,false],
["code","AU-WA","AU-WA","regional","AU",true,false],["code","AW","AW","national","AW",false,false],["code","AX","AX","national","AX",false,false],
["code","AZ","AZ","national","AZ",false,false],["code","BA","BA","national","BA",false,false],["code","BB","BB","national","BB",false,false],
["code","BD","BD","national","BD",false,false],["code","BE","BE","national","BE",false,false],["code","BE-BRU","BE-BRU","regional","BE",true,false],
["code","BE-VAN","BE-VAN","regional","BE",true,false],["code","BE-VBR","BE-VBR","regional","BE",true,false],
["code","BE-VLG","BE-VLG","regional","BE",true,false],["code","BE-VLI","BE-VLI","regional","BE",true,false],
["code","BE-VOV","BE-VOV","regional","BE",true,false],["code","BE-VWV","BE-VWV","regional","BE",true,false],
["code","BE-WAL","BE-WAL","regional","BE",true,false],["code","BE-WBR","BE-WBR","regional","BE",true,false],
["code","BE-WHT","BE-WHT","regional","BE",true,false],["code","BE-WLG","BE-WLG","regional","BE",true,false],
["code","BE-WLX","BE-WLX","regional","BE",true,false],["code","BE-WNA","BE-WNA","regional","BE",true,false],
["code","BF","BF","national","BF",false,false],["code","BG","BG","national","BG",false,false],["code","BH","BH","national","BH",false,false],
["code","BI","BI","national","BI",false,false],["code","BJ","BJ","national","BJ",false,false],["code","BM","BM","national","BM",false,false],
["code","BN","BN","national","BN",false,false],["code","BO","BO","national","BO",false,false],["code","BR","BR","national","BR",false,false],
["code","BS","BS","national","BS",false,false],["code","BT","BT","national","BT",false,false],["code","BW","BW","national","BW",false,false],
["code","BY","BY","national","BY",false,false],["code","BZ","BZ","national","BZ",false,false],["code","CA","CA","national","CA",false,false],
["code","CA-AB","CA-AB","regional","CA",true,false],["code","CA-BC","CA-BC","regional","CA",true,false],
["code","CA-MB","CA-MB","regional","CA",true,false],["code","CA-NB","CA-NB","regional","CA",true,false],
["code","CA-NL","CA-NL","regional","CA",true,false],["code","CA-NS","CA-NS","regional","CA",true,false],
["code","CA-NT","CA-NT","regional","CA",true,false],["code","CA-NU","CA-NU","regional","CA",true,false],
["code","CA-ON","CA-ON","regional","CA",true,false],["code","CA-PE","CA-PE","regional","CA",true,false],
["code","CA-QC","CA-QC","regional","CA",true,false],["code","CA-SK","CA-SK","regional","CA",true,false],
["code","CA-YT","CA-YT","regional","CA",true,false],["code","CD","CD","national","CD",false,false],["code","CF","CF","national","CF",false,false],
["code","CG","CG","national","CG",false,false],["code","CH","CH","national","CH",false,false],["code","CI","CI","national","CI",false,false],
["code","CK","CK","national","CK",false,false],["code","CL","CL","national","CL",false,false],["code","CM","CM","national","CM",false,false],
["code","CN","CN","national","CN",false,false],["code","CO","CO","national","CO",false,false],["code","CR","CR","national","CR",false,false],
["code","CU","CU","national","CU",false,false],["code","CV","CV","national","CV",false,false],["code","CX","CX","national","CX",false,false],
["code","CY","CY","national","CY",false,false],["code","CZ","CZ","national","CZ",false,false],["code","DE","DE","national","DE",false,false],
["code","DE-BB","DE-BB","regional","DE",true,false],["code","DE-BE","DE-BE","regional","DE",true,false],
["code","DE-BW","DE-BW","regional","DE",true,false],["code","DE-BY","DE-BY","regional","DE",true,false],
["code","DE-HB","DE-HB","regional","DE",true,false],["code","DE-MV","DE-MV","regional","DE",true,false],
["code","DE-NI","DE-NI","regional","DE",true,false],["code","DE-NW","DE-NW","regional","DE",true,false],
["code","DE-RP","DE-RP","regional","DE",true,false],["code","DE-SH","DE-SH","regional","DE",true,false],
["code","DE-SL","DE-SL","regional","DE",true,false],["code","DE-SN","DE-SN","regional","DE",true,false],
["code","DE-ST","DE-ST","regional","DE",true,false],["code","DE-TH","DE-TH","regional","DE",true,false],["code","DJ","DJ","national","DJ",false,false],
["code","DK","DK","national","DK",false,false],["code","DM","DM","national","DM",false,false],["code","DO","DO","national","DO",false,false],
["code","DZ","DZ","national","DZ",false,false],["code","EC","EC","national","EC",false,false],["code","EE","EE","national","EE",false,false],
["code","EG","EG","national","EG",false,false],["code","ER","ER","national","ER",false,false],["code","ES","ES","national","ES",false,false],
["code","ES-AN","ES-AN","regional","ES",true,false],["code","ES-AR","ES-AR","regional","ES",true,false],
["code","ES-AS","ES-AS","regional","ES",true,false],["code","ES-CB","ES-CB","regional","ES",true,false],
["code","ES-CE","ES-CE","regional","ES",true,false],["code","ES-CL","ES-CL","regional","ES",true,false],
["code","ES-CM","ES-CM","regional","ES",true,false],["code","ES-CN","ES-CN","regional","ES",true,false],
["code","ES-CT","ES-CT","regional","ES",true,false],["code","ES-EX","ES-EX","regional","ES",true,false],
["code","ES-GA","ES-GA","regional","ES",true,false],["code","ES-IB","ES-IB","regional","ES",true,false],
["code","ES-MC","ES-MC","regional","ES",true,false],["code","ES-MD","ES-MD","regional","ES",true,false],
["code","ES-ML","ES-ML","regional","ES",true,false],["code","ES-NC","ES-NC","regional","ES",true,false],
["code","ES-PV","ES-PV","regional","ES",true,false],["code","ES-RI","ES-RI","regional","ES",true,false],
["code","ES-VC","ES-VC","regional","ES",true,false],["code","ET","ET","national","ET",false,false],["code","EU","EU","cultural","",true,false],
["code","EU","EU","governmental","EU",false,false],["code","FI","FI","national","FI",false,false],["code","FJ","FJ","national","FJ",false,false],
["code","FK","FK","national","FK",false,false],["code","FM","FM","national","FM",false,false],["code","FO","FO","national","FO",false,false],
["code","FR","FR","national","FR",false,false],["code","FR-ARA","FR-ARA","regional","FR",true,false],
["code","FR-BFC","FR-BFC","regional","FR",true,false],["code","FR-BRE","FR-BRE","regional","FR",true,false],
["code","FR-COR","FR-COR","regional","FR",true,false],["code","FR-CVL","FR-CVL","regional","FR",true,false],
["code","FR-HDF","FR-HDF","regional","FR",true,false],["code","FR-IDF","FR-IDF","regional","FR",true,false],
["code","FR-MQ","FR-MQ","regional","FR",true,false],["code","FR-NAQ","FR-NAQ","regional","FR",true,false],
["code","FR-NOR","FR-NOR","regional","FR",true,false],["code","FR-OCC","FR-OCC","regional","FR",true,false],
["code","FR-PAC","FR-PAC","regional","FR",true,false],["code","FR-PDL","FR-PDL","regional","FR",true,false],
["code","FR-YT","","regional","FR",true,false],["code","GA","GA","national","GA",false,false],["code","GB","GB","national","GB",false,false],
["code","GB-ENG","GB-ENG","national","GB",false,false],["code","GB-NIR","","national","GB",false,false],
["code","GB-SCT","GB-SCT","national","GB",false,false],["code","GB-WLS","GB-WLS","national","GB",false,false],
["code","GD","GD","national","GD",false,false],["code","GE","GE","national","GE",false,false],["code","GG","GG","national","GG",false,false],
["code","GH","GH","national","GH",false,false],["code","GI","GI","national","GI",false,false],["code","GL","GL","national","GL",false,false],
["code","GM","GM","national","GM",false,false],["code","GN","GN","national","GN",false,false],["code","GQ","GQ","national","GQ",false,false],
["code","GR","GR","national","GR",false,false],["code","GS","GS","national","GS",false,false],["code","GT","GT","national","GT",false,false],
["code","GU","GU","national","GU",false,false],["code","GW","GW","national","GW",false,false],["code","GY","GY","national","GY",false,false],
["code","HK","HK","national","HK",false,false],["code","HN","HN","national","HN",false,false],["code","HR","HR","national","HR",false,false],
["code","HT","HT","national","HT",false,false],["code","HU","HU","national","HU",false,false],["code","ID","ID","national","ID",false,false],
["code","IE","IE","national","IE",false,false],["code","IL","IL","national","IL",false,false],["code","IM","IM","national","IM",false,false],
["code","IN","IN","national","IN",false,false],["code","IO","IO","national","IO",false,false],["code","IQ","IQ","national","IQ",false,false],
["code","IR","IR","national","IR",false,false],["code","IS","IS","national","IS",false,false],["code","IT","IT","national","IT",false,false],
["code","JE","JE","national","JE",false,false],["code","JM","JM","national","JM",false,false],["code","JO","JO","national","JO",false,false],
["code","JP","JP","national","JP",false,false],["code","JP-01","JP-01","regional","JP",true,false],["code","JP-02","JP-02","regional","JP",true,false],
["code","JP-03","JP-03","regional","JP",true,false],["code","JP-04","JP-04","regional","JP",true,false],
["code","JP-05","JP-05","regional","JP",true,false],["code","JP-06","JP-06","regional","JP",true,false],
["code","JP-07","JP-07","regional","JP",true,false],["code","JP-08","JP-08","regional","JP",true,false],
["code","JP-09","JP-09","regional","JP",true,false],["code","JP-10","JP-10","regional","JP",true,false],
["code","JP-11","JP-11","regional","JP",true,false],["code","JP-12","JP-12","regional","JP",true,false],
["code","JP-13","JP-13","regional","JP",true,false],["code","JP-14","JP-14","regional","JP",true,false],
["code","JP-15","JP-15","regional","JP",true,false],["code","JP-16","JP-16","regional","JP",true,false],
["code","JP-17","JP-17","regional","JP",true,false],["code","JP-18","JP-18","regional","JP",true,false],
["code","JP-19","JP-19","regional","JP",true,false],["code","JP-20","JP-20","regional","JP",true,false],
["code","JP-21","JP-21","regional","JP",true,false],["code","JP-22","JP-22","regional","JP",true,false],
["code","JP-23","JP-23","regional","JP",true,false],["code","JP-24","JP-24","regional","JP",true,false],
["code","JP-25","JP-25","regional","JP",true,false],["code","JP-26","JP-26","regional","JP",true,false],
["code","JP-27","JP-27","regional","JP",true,false],["code","JP-28","JP-28","regional","JP",true,false],
["code","JP-29","JP-29","regional","JP",true,false],["code","JP-30","JP-30","regional","JP",true,false],
["code","JP-31","JP-31","regional","JP",true,false],["code","JP-32","JP-32","regional","JP",true,false],
["code","JP-33","JP-33","regional","JP",true,false],["code","JP-35","JP-35","regional","JP",true,false],
["code","JP-36","JP-36","regional","JP",true,false],["code","JP-37","JP-37","regional","JP",true,false],
["code","JP-38","JP-38","regional","JP",true,false],["code","JP-39","JP-39","regional","JP",true,false],
["code","JP-40","JP-40","regional","JP",true,false],["code","JP-41","JP-41","regional","JP",true,false],
["code","JP-42","JP-42","regional","JP",true,false],["code","JP-43","JP-43","regional","JP",true,false],
["code","JP-44","JP-44","regional","JP",true,false],["code","JP-45","JP-45","regional","JP",true,false],
["code","JP-46","JP-46","regional","JP",true,false],["code","JP-47","JP-47","regional","JP",true,false],["code","KE","KE","national","KE",false,false],
["code","KG","KG","national","KG",false,false],["code","KH","KH","national","KH",false,false],["code","KI","KI","national","KI",false,false],
["code","KM","KM","national","KM",false,false],["code","KN","KN","national","KN",false,false],["code","KP","KP","national","KP",false,false],
["code","KR","KR","national","KR",false,false],["code","KW","KW","national","KW",false,false],["code","KY","KY","national","KY",false,false],
["code","KZ","KZ","national","KZ",false,false],["code","LA","LA","national","LA",false,false],["code","LB","LB","national","LB",false,false],
["code","LC","LC","national","LC",false,false],["code","LI","LI","national","LI",false,false],["code","LK","LK","national","LK",false,false],
["code","LR","LR","national","LR",false,false],["code","LS","LS","national","LS",false,false],["code","LT","LT","national","LT",false,false],
["code","LU","LU","national","LU",false,false],["code","LV","LV","national","LV",false,false],["code","LY","LY","national","LY",false,false],
["code","MA","MA","national","MA",false,false],["code","MC","MC","national","MC",false,false],["code","MD","MD","national","MD",false,false],
["code","ME","ME","national","ME",false,false],["code","MG","MG","national","MG",false,false],["code","MH","MH","national","MH",false,false],
["code","MK","MK","national","MK",false,false],["code","ML","ML","national","ML",false,false],["code","MM","MM","national","MM",false,false],
["code","MN","MN","national","MN",false,false],["code","MO","MO","national","MO",false,false],["code","MP","MP","national","MP",false,false],
["code","MR","MR","national","MR",false,false],["code","MS","MS","national","MS",false,false],["code","MT","MT","national","MT",false,false],
["code","MU","MU","national","MU",false,false],["code","MV","MV","national","MV",false,false],["code","MW","MW","national","MW",false,false],
["code","MX","MX","national","MX",false,false],["code","MY","MY","national","MY",false,false],["code","MZ","MZ","national","MZ",false,false],
["code","NA","NA","national","NA",false,false],["code","NE","NE","national","NE",false,false],["code","NF","NF","national","NF",false,false],
["code","NG","NG","national","NG",false,false],["code","NI","NI","national","NI",false,false],["code","NL","NL","national","NL",false,false],
["code","NL-DR","NL-DR","regional","NL",true,false],["code","NL-FL","NL-FL","regional","NL",true,false],
["code","NL-FR","NL-FR","regional","NL",true,false],["code","NL-GE","NL-GE","regional","NL",true,false],
["code","NL-GR","NL-GR","regional","NL",true,false],["code","NL-LI","NL-LI","regional","NL",true,false],
["code","NL-NB","NL-NB","regional","NL",true,false],["code","NL-NH","NL-NH","regional","NL",true,false],
["code","NL-OV","NL-OV","regional","NL",true,false],["code","NL-UT","NL-UT","regional","NL",true,false],
["code","NL-ZE","NL-ZE","regional","NL",true,false],["code","NL-ZH","NL-ZH","regional","NL",true,false],["code","NO","NO","national","NO",false,false],
["code","NP","NP","national","NP",false,false],["code","NR","NR","national","NR",false,false],["code","NU","NU","national","NU",false,false],
["code","NZ","NZ","national","NZ",false,false],["code","OM","OM","national","OM",false,false],["code","PA","PA","national","PA",false,false],
["code","PE","PE","national","PE",false,false],["code","PG","PG","national","PG",false,false],["code","PH","PH","national","PH",false,false],
["code","PK","PK","national","PK",false,false],["code","PL","PL","national","PL",false,false],["code","PN","PN","national","PN",false,false],
["code","PR","PR","national","PR",false,false],["code","PS","PS","national","PS",false,false],["code","PT","PT","national","PT",false,false],
["code","PW","PW","national","PW",false,false],["code","PY","PY","national","PY",false,false],["code","RO","RO","national","RO",false,false],
["code","RS","RS","national","RS",false,false],["code","RU","RU","national","RU",false,false],["code","RW","RW","national","RW",false,false],
["code","SA","SA","national","SA",false,false],["code","SB","SB","national","SB",false,false],["code","SC","SC","national","SC",false,false],
["code","SD","SD","national","SD",false,false],["code","SE","SE","national","SE",false,false],["code","SG","SG","national","SG",false,false],
["code","SH","","national","SH",false,false],["code","SI","SI","national","SI",false,false],["code","SK","SK","national","SK",false,false],
["code","SL","SL","national","SL",false,false],["code","SM","SM","national","SM",false,false],["code","SN","SN","national","SN",false,false],
["code","SO","SO","national","SO",false,false],["code","SR","SR","national","SR",false,false],["code","SS","SS","national","SS",false,false],
["code","ST","ST","national","ST",false,false],["code","SU","","national","SU",false,false],["code","SV","SV","national","SV",false,false],
["code","SX","SX","national","SX",false,false],["code","SY","SY","national","SY",false,false],["code","SZ","SZ","national","SZ",false,false],
["code","TA","","national","TA",false,false],["code","TC","TC","national","TC",false,false],["code","TD","TD","national","TD",false,false],
["code","TG","TG","national","TG",false,false],["code","TH","TH","national","TH",false,false],["code","TJ","TJ","national","TJ",false,false],
["code","TK","TK","national","TK",false,false],["code","TL","TL","national","TL",false,false],["code","TM","TM","national","TM",false,false],
["code","TN","TN","national","TN",false,false],["code","TO","TO","national","TO",false,false],["code","TR","TR","national","TR",false,false],
["code","TT","TT","national","TT",false,false],["code","TV","TV","national","TV",false,false],["code","TW","TW","national","TW",false,false],
["code","TZ","TZ","national","TZ",false,false],["code","UA","UA","national","UA",false,false],["code","UG","UG","national","UG",false,false],
["code","US","US","national","US",false,false],["code","US-AK","US-AK","regional","US",true,false],["code","US-AL","US-AL","regional","US",true,false],
["code","US-AR","US-AR","regional","US",true,false],["code","US-AZ","US-AZ","regional","US",true,false],
["code","US-CA","US-CA","regional","US",true,false],["code","US-CO","US-CO","regional","US",true,false],
["code","US-CT","US-CT","regional","US",true,false],["code","US-DC","US-DC","regional","US",true,false],
["code","US-DE","US-DE","regional","US",true,false],["code","US-FL","US-FL","regional","US",true,false],
["code","US-GA","US-GA","regional","US",true,false],["code","US-HI","US-HI","regional","US",true,false],
["code","US-IA","US-IA","regional","US",true,false],["code","US-ID","US-ID","regional","US",true,false],
["code","US-IL","US-IL","regional","US",true,false],["code","US-IN","US-IN","regional","US",true,false],
["code","US-KS","US-KS","regional","US",true,false],["code","US-KY","US-KY","regional","US",true,false],
["code","US-LA","US-LA","regional","US",true,false],["code","US-MA","US-MA","regional","US",true,false],
["code","US-MD","US-MD","regional","US",true,false],["code","US-ME","US-ME","regional","US",true,false],
["code","US-MI","US-MI","regional","US",true,false],["code","US-MN","US-MN","regional","US",true,false],
["code","US-MO","US-MO","regional","US",true,false],["code","US-MS","US-MS","regional","US",true,false],
["code","US-MT","US-MT","regional","US",true,false],["code","US-NC","US-NC","regional","US",true,false],
["code","US-ND","US-ND","regional","US",true,false],["code","US-NE","US-NE","regional","US",true,false],
["code","US-NH","US-NH","regional","US",true,false],["code","US-NJ","US-NJ","regional","US",true,false],
["code","US-NM","US-NM","regional","US",true,false],["code","US-NV","US-NV","regional","US",true,false],
["code","US-NY","US-NY","regional","US",true,false],["code","US-OH","US-OH","regional","US",true,false],
["code","US-OK","US-OK","regional","US",true,false],["code","US-OR","US-OR","regional","US",true,false],
["code","US-PA","US-PA","regional","US",true,false],["code","US-RI","US-RI","regional","US",true,false],
["code","US-SC","US-SC","regional","US",true,false],["code","US-SD","US-SD","regional","US",true,false],
["code","US-TN","US-TN","regional","US",true,false],["code","US-TX","US-TX","regional","US",true,false],
["code","US-UT","US-UT","regional","US",true,false],["code","US-VA","US-VA","regional","US",true,false],
["code","US-VT","US-VT","regional","US",true,false],["code","US-WA","US-WA","regional","US",true,false],
["code","US-WI","US-WI","regional","US",true,false],["code","US-WV","US-WV","regional","US",true,false],
["code","US-WY","US-WY","regional","US",true,false],["code","UY","UY","national","UY",false,false],["code","UZ","UZ","national","UZ",false,false],
["code","VA","","religious","",false,false],["code","VA","VA","national","VA",false,false],["code","VC","VC","national","VC",false,false],
["code","VE","VE","national","VE",false,false],["code","VG","VG","national","VG",false,false],["code","VI","VI","national","VI",false,false],
["code","VN","VN","national","VN",false,false],["code","VU","VU","national","VU",false,false],["code","WS","WS","national","WS",false,false],
["code","XK","XK","national","XK",false,false],["code","YE","YE","national","YE",false,false],["code","ZA","ZA","national","ZA",false,false],
["code","ZM","ZM","national","ZM",false,false],["code","ZW","ZW","national","ZW",false,false],["flag","Q1004161","NL-FR","","",false,false],
["flag","Q101472","ID","","",false,false],["flag","Q101769","GA","","",false,false],["flag","Q102184","DJ","","",false,false],
["flag","Q102198","SD","","",false,false],["flag","Q102392","GB-SCT","","",false,false],["flag","Q10255463","JP-32","","",false,false],
["flag","Q10259860","JP-31","","",false,false],["flag","Q10259917","JP-30","","",false,false],["flag","Q10260857","JP-28","","",false,false],
["flag","Q102939","HN","","",false,false],["flag","Q102944","CV","","",false,false],["flag","Q102953","GW","","",false,false],
["flag","Q102960","NG","","",false,false],["flag","Q102967","CI","","",false,false],["flag","Q102977","MR","","",false,false],
["flag","Q102987","HT","","",false,false],["flag","Q102993","SZ","","",false,false],["flag","Q103001","MW","","",false,false],
["flag","Q103019","MG","","",false,false],["flag","Q103037","UG","","",false,false],["flag","Q103046","NE","","",false,false],
["flag","Q103055","LI","","",false,false],["flag","Q103064","KP","","",false,false],["flag","Q103070","TG","","",false,false],
["flag","Q103084","BI","","",false,false],["flag","Q10323532","JP-25","","",false,false],["flag","Q10327845","JP-23","","",false,false],
["flag","Q10330482","JP-22","","",false,false],["flag","Q10331599","JP-16","","",false,false],["flag","Q10333600","JP-18","","",false,false],
["flag","Q10337049","JP-19","","",false,false],["flag","Q10338599","JP-20","","",false,false],["flag","Q10339074","JP-15","","",false,false],
["flag","Q10340050","JP-14","","",false,false],["flag","Q103414","GD","","",false,false],["flag","Q10341503","JP-12","","",false,false],
["flag","Q103447","BS","","",false,false],["flag","Q10362198","JP-11","","",false,false],["flag","Q10364601","JP-10","","",false,false],
["flag","Q10367791","JP-09","","",false,false],["flag","Q10371999","JP-08","","",false,false],["flag","Q10373575","JP-07","","",false,false],
["flag","Q10374554","JP-06","","",false,false],["flag","Q10375300","JP-05","","",false,false],["flag","Q10375927","JP-04","","",false,false],
["flag","Q104351","BB","","",false,false],["flag","Q104864896","FR-BFC","","",false,false],["flag","Q104969","LS","","",false,false],
["flag","Q105643","TV","","",false,false],["flag","Q1064042","AU-NSW","","",false,false],["flag","Q1073663","ES-CL","","",false,false],
["flag","Q1073859","Q1073859","","",false,false],["flag","Q1074327","AU-TAS","","",false,false],["flag","Q108111555","Q108111555","","",false,false],
["flag","Q1084035","Q1084035","","",false,false],["flag","Q10867036","JP-24","","",false,false],["flag","Q1087030","ES-CB","","",false,false],
["flag","Q10883252","JP-26","","",false,false],["flag","Q10885976","JP-41","","",false,false],["flag","Q10903291","JP-01","","",false,false],
["flag","Q1091279","AU-WA","","",false,false],["flag","Q1091411","ES-NC","","",false,false],["flag","Q10933740","JP-44","","",false,false],
["flag","Q10938356","JP-27","","",false,false],["flag","Q10942266","JP-29","","",false,false],["flag","Q10950393","JP-45","","",false,false],
["flag","Q11044739","JP-35","","",false,false],["flag","Q110622521","BE-VAN","","",false,false],["flag","Q11071629","JP-36","","",false,false],
["flag","Q111718036","Q111718036","","",false,false],["flag","Q1122078","CA-AB","","",false,false],["flag","Q1130142","Q1130142","","",false,false],
["flag","Q114243922","Q114243922","","",false,false],["flag","Q114642869","Q114642869","","",false,false],
["flag","Q114643306","Q114643306","","",false,false],["flag","Q11472270","JP-33","","",false,false],["flag","Q11493576","JP-38","","",false,false],
["flag","Q11568240","JP-43","","",false,false],["flag","Q11592479","JP-40","","",false,false],["flag","Q11652663","JP-42","","",false,false],
["flag","Q1165949","CA-ON","","",false,false],["flag","Q11667349","JP-37","","",false,false],["flag","Q11672428","JP-39","","",false,false],
["flag","Q117758","KI","","",false,false],["flag","Q1193967","Q1193967","","",false,false],["flag","Q119605","US-NJ","","",false,false],
["flag","Q12143656","FR-PAC","","",false,false],["flag","Q12143738","FR-CVL","","",false,false],["flag","Q121688","ES","","",false,false],
["flag","Q12188","FR-BRE","","",false,false],["flag","Q122462","MX","","",false,false],["flag","Q122482","EU","","",false,false],
["flag","Q122872146","Q122872146","","",false,false],["flag","Q122916192","FR-HDF","","",false,false],["flag","Q123102467","FR-OCC","","",false,false],
["flag","Q124020","CH","","",false,false],["flag","Q124329","AO","","",false,false],["flag","Q126622","IR","","",false,false],
["flag","Q127155","CZ","","",false,false],["flag","Q127179","BD","","",false,false],["flag","Q127296","KR","","",false,false],
["flag","Q127974","UA","","",false,false],["flag","Q128347","PK","","",false,false],["flag","Q128480","IL","","",false,false],
["flag","Q1285625","Q1285625","","",false,false],["flag","Q128812","PT","","",false,false],["flag","Q129132","GR","","",false,false],
["flag","Q12989","BE-VLG","","",false,false],["flag","Q12990","BE","","",false,false],["flag","Q130442","BJ","","",false,false],
["flag","Q130449","LV","","",false,false],["flag","Q130458","EG","","",false,false],["flag","Q130481","BH","","",false,false],
["flag","Q130774","AR","","",false,false],["flag","Q130807","SI","","",false,false],["flag","Q130811","RO","","",false,false],
["flag","Q131147","CN","","",false,false],["flag","Q131204","VN","","",false,false],["flag","Q131469","MT","","",false,false],
["flag","Q131650","KZ","","",false,false],["flag","Q132633","BY","","",false,false],["flag","Q133015","HR","","",false,false],
["flag","Q133022","LU","","",false,false],["flag","Q134247","AE","","",false,false],["flag","Q134252","BF","","",false,false],
["flag","Q134521","BT","","",false,false],["flag","Q134627","PH","","",false,false],["flag","Q134874","BO","","",false,false],
["flag","Q134885","TH","","",false,false],["flag","Q134933","SN","","",false,false],["flag","Q135014","GM","","",false,false],
["flag","Q135034","AG","","",false,false],["flag","Q1402799","Q1402799","","",false,false],["flag","Q141137230","Q141137230","","",false,false],
["flag","Q1414813","Q1414813","","",false,false],["flag","Q1418784","CA-NB","","",false,false],["flag","Q1426379","Q1426379","","",false,false],
["flag","Q1426515","ES-MD","","",false,false],["flag","Q1426561","CA-NT","","",false,false],["flag","Q1426612","ES-RI","","",false,false],
["flag","Q1426630","CA-NU","","",false,false],["flag","Q14515862","BE-VOV","","",false,false],["flag","Q1463762","Q1463762","","",false,false],
["flag","Q148199","DE-TH","","",false,false],["flag","Q148807","ES-CT","","",false,false],["flag","Q154823","LK","","",false,false],
["flag","Q156564","US-AK","","",false,false],["flag","Q158591","GG","","",false,false],["flag","Q159538","SO","","",false,false],
["flag","Q159741","NP","","",false,false],["flag","Q159746","MC","","",false,false],["flag","Q159865","MA","","",false,false],
["flag","Q159872","CM","","",false,false],["flag","Q15994084","PR","","",false,false],["flag","Q159986","ZW","","",false,false],
["flag","Q160124","TJ","","",false,false],["flag","Q160242","BW","","",false,false],["flag","Q160250","ZA","","",false,false],
["flag","Q160255","PE","","",false,false],["flag","Q160260","NZ","","",false,false],["flag","Q160425","CO","","",false,false],
["flag","Q160676","GH","","",false,false],["flag","Q160861","SK","","",false,false],["flag","Q160872","CL","","",false,false],
["flag","Q160877","SA","","",false,false],["flag","Q162033","BA","","",false,false],["flag","Q162068","ET","","",false,false],
["flag","Q162699","YE","","",false,false],["flag","Q162781","IQ","","",false,false],["flag","Q162789","TN","","",false,false],
["flag","Q162980","ME","","",false,false],["flag","Q162999","KH","","",false,false],["flag","Q163008","CU","","",false,false],
["flag","Q163333","CG","","",false,false],["flag","Q163753","MM","","",false,false],["flag","Q163832","RS","","",false,false],
["flag","Q164584","CD","","",false,false],["flag","Q165230","SU","","",false,false],["flag","Q165500","GN","","",false,false],
["flag","Q165538","VE","","",false,false],["flag","Q165542","EC","","",false,false],["flag","Q165545","KW","","",false,false],
["flag","Q165550","OM","","",false,false],["flag","Q165552","MN","","",false,false],["flag","Q165641","KG","","",false,false],
["flag","Q165775","CF","","",false,false],["flag","Q165811","TD","","",false,false],["flag","Q165822","NA","","",false,false],
["flag","Q165872","BN","","",false,false],["flag","Q165905","KE","","",false,false],["flag","Q16611","RU","","",false,false],
["flag","Q167119","MK","","",false,false],["flag","Q167584","MD","","",false,false],["flag","Q168711","XK","","",false,false],
["flag","Q168912","SL","","",false,false],["flag","Q168917","KM","","",false,false],["flag","Q168925","SM","","",false,false],
["flag","Q168935","MY","","",false,false],["flag","Q168941","PA","","",false,false],["flag","Q169192","BZ","","",false,false],
["flag","Q169441","MV","","",false,false],["flag","Q169903","ML","","",false,false],["flag","Q169907","ST","","",false,false],
["flag","Q170064","JO","","",false,false],["flag","Q170289","CR","","",false,false],["flag","Q170465","PY","","",false,false],
["flag","Q170543","RW","","",false,false],["flag","Q170554","GQ","","",false,false],["flag","Q170555","ER","","",false,false],
["flag","Q170795","LR","","",false,false],["flag","Q170809","TZ","","",false,false],["flag","Q170814","ZM","","",false,false],
["flag","Q171103","UY","","",false,false],["flag","Q171117","GB-ENG","","",false,false],["flag","Q171124","GY","","",false,false],
["flag","Q172446","Q172446","","",false,false],["flag","Q172517","JM","","",false,false],["flag","Q172530","QA","","",false,false],
["flag","Q172533","NI","","",false,false],["flag","Q173201","SC","","",false,false],["flag","Q173535","TW","","",false,false],
["flag","Q173548","MU","","",false,false],["flag","Q173554","SV","","",false,false],["flag","Q1740429","Q1740429","","",false,false],
["flag","Q174487","KY","","",false,false],["flag","Q17493086","Q17493086","","",false,false],["flag","Q178179","GT","","",false,false],
["flag","Q1788743","Q1788743","","",false,false],["flag","Q179383","DM","","",false,false],["flag","Q180725","SR","","",false,false],
["flag","Q18088291","BE-WNA","","",false,false],["flag","Q181120","KN","","",false,false],["flag","Q182514","FJ","","",false,false],
["flag","Q182782","SS","","",false,false],["flag","Q184265","DO","","",false,false],["flag","Q184268","GL","","",false,false],
["flag","Q184283","TT","","",false,false],["flag","Q184584","VC","","",false,false],["flag","Q184596","LC","","",false,false],
["flag","Q185271","PG","","",false,false],["flag","Q185273","FK","","",false,false],["flag","Q185277","NR","","",false,false],
["flag","Q185285","VU","","",false,false],["flag","Q1856088","Q1856088","","",false,false],["flag","Q185692","GB-WLS","","",false,false],
["flag","Q186226","IM","","",false,false],["flag","Q186456","HK","","",false,false],["flag","Q188072","TO","","",false,false],
["flag","Q1882040","Q1882040","","",false,false],["flag","Q1882506","NL-FL","","",false,false],["flag","Q188477","WS","","",false,false],
["flag","Q188609","PW","","",false,false],["flag","Q188839","AW","","",false,false],["flag","Q189604","AI","","",false,false],
["flag","Q189612","JE","","",false,false],["flag","Q18983","US-PA","","",false,false],["flag","Q18993","US-VA","","",false,false],
["flag","Q19000","US-TX","","",false,false],["flag","Q190064","BM","","",false,false],["flag","Q19016","US-NY","","",false,false],
["flag","Q190648","FM","","",false,false],["flag","Q191731","PS","","",false,false],["flag","Q193693","CK","","",false,false],
["flag","Q19373","US-SC","","",false,false],["flag","Q19374","US-LA","","",false,false],["flag","Q19379","US-NC","","",false,false],
["flag","Q19427","US-OR","","",false,false],["flag","Q1976984","BE-WLX","","",false,false],["flag","Q1987259","AQ","","",false,false],
["flag","Q1988665","BE-WLG","","",false,false],["flag","Q20020313","Q20020313","","",false,false],["flag","Q200260","MH","","",false,false],
["flag","Q202189","NU","","",false,false],["flag","Q202610","AX","","",false,false],["flag","Q2029729","Q2029729","","",false,false],
["flag","Q204120","VG","","",false,false],["flag","Q204143","TC","","",false,false],["flag","Q204666","VI","","",false,false],
["flag","Q2062018","CA-YT","","",false,false],["flag","Q207518","Q207518","","",false,false],["flag","Q20900820","JP-13","","",false,false],
["flag","Q209219","FR-MQ","","",false,false],["flag","Q209963","AN","","",false,false],["flag","Q211579","SH","","",false,false],
["flag","Q2132438","NL-UT","","",false,false],["flag","Q2133401","NL-LI","","",false,false],["flag","Q2195846","BE-VBR","","",false,false],
["flag","Q219726","US-HI","","",false,false],["flag","Q221881","US-MA","","",false,false],["flag","Q224972","ES-CN","","",false,false],
["flag","Q2250163","NL-NB","","",false,false],["flag","Q225360","BG","","",false,false],["flag","Q2263781","BE-WHT","","",false,false],
["flag","Q2264438","FR-COR","","",false,false],["flag","Q2265085","NL-DR","","",false,false],["flag","Q2330297","NL-OV","","",false,false],
["flag","Q235445","NF","","",false,false],["flag","Q235475","ES-PV","","",false,false],["flag","Q235829","GU","","",false,false],
["flag","Q235846","PN","","",false,false],["flag","Q2366349","Q2366349","","",false,false],["flag","Q238759","MO","","",false,false],
["flag","Q241083","US-WI","","",false,false],["flag","Q241781","Q241781","","",false,false],["flag","Q242502","AS","","",false,false],
["flag","Q245213","GS","","",false,false],["flag","Q245269","MS","","",false,false],["flag","Q2465763","BE-WBR","","",false,false],
["flag","Q2474848","BE-BRU","","",false,false],["flag","Q248102","US-NH","","",false,false],["flag","Q252995","AU-ACT","","",false,false],
["flag","Q258262","US-OK","","",false,false],["flag","Q2584616","NL-ZE","","",false,false],["flag","Q2586101","NL-GR","","",false,false],
["flag","Q2586114","NL-GE","","",false,false],["flag","Q2616924","NL-NH","","",false,false],["flag","Q2616930","NL-ZH","","",false,false],
["flag","Q26491","GE","","",false,false],["flag","Q266618","CA-PE","","",false,false],["flag","Q270377","TK","","",false,false],
["flag","Q2728883","Q2728883","","",false,false],["flag","Q2742210","Q2742210","","",false,false],["flag","Q284396","US-KS","","",false,false],
["flag","Q285418","US-MI","","",false,false],["flag","Q2914899","Q2914899","","",false,false],["flag","Q2963124","BE-VWV","","",false,false],
["flag","Q301628","US-MS","","",false,false],["flag","Q3039088","Q3039088","","",false,false],["flag","Q3039109","FR-NOR","","",false,false],
["flag","Q30768","TL","","",false,false],["flag","Q328889","MP","","",false,false],["flag","Q329280","IO","","",false,false],
["flag","Q33037","GI","","",false,false],["flag","Q330517","US-CA","","",false,false],["flag","Q33213","AM","","",false,false],
["flag","Q336328","CX","","",false,false],["flag","Q34494","AU-VIC","","",false,false],["flag","Q34599","LY","","",false,false],
["flag","Q36005","LB","","",false,false],["flag","Q369618","Q369618","","",false,false],["flag","Q369833","US-AR","","",false,false],
["flag","Q383109","AU-QLD","","",false,false],["flag","Q392167","CA-QC","","",false,false],["flag","Q41327","TM","","",false,false],
["flag","Q41673","IN","","",false,false],["flag","Q42436","PL","","",false,false],["flag","Q42537","US","","",false,false],
["flag","Q42876","IT","","",false,false],["flag","Q43175","JP","","",false,false],["flag","Q43192","FR","","",false,false],
["flag","Q435103","ES-IB","","",false,false],["flag","Q45136","SY","","",false,false],["flag","Q4575","FO","","",false,false],
["flag","Q459788","Q459788","","",false,false],["flag","Q46008","LA","","",false,false],["flag","Q4633","CY","","",false,false],
["flag","Q463964","GB-NIR","","",false,false],["flag","Q46585","NL","","",false,false],["flag","Q46835","AT","","",false,false],
["flag","Q47013273","Q47013273","","",false,false],["flag","Q47891","FI","","",false,false],["flag","Q48160","DE","","",false,false],
["flag","Q483659","SG","","",false,false],["flag","Q483774","UZ","","",false,false],["flag","Q48409","AL","","",false,false],
["flag","Q484249","MZ","","",false,false],["flag","Q492524","US-WY","","",false,false],["flag","Q492541","US-IA","","",false,false],
["flag","Q492546","US-CO","","",false,false],["flag","Q495469","DE-NI","","",false,false],["flag","Q497997","US-AL","","",false,false],
["flag","Q499127","US-ME","","",false,false],["flag","Q512175","CA-MB","","",false,false],["flag","Q51401","Q51401","","",false,false],
["flag","Q520966","US-RI","","",false,false],["flag","Q524824","US-VT","","",false,false],["flag","Q527953","BE-VLI","","",false,false],
["flag","Q543471","ES-MC","","",false,false],["flag","Q5456649","FR-IDF","","",false,false],["flag","Q5456760","JP-03","","",false,false],
["flag","Q5456858","Q5456858","","",false,false],["flag","Q5456894","Q5456894","","",false,false],["flag","Q5456895","Q5456895","","",false,false],
["flag","Q5456897","Q5456897","","",false,false],["flag","Q5456898","Q5456898","","",false,false],["flag","Q5456899","Q5456899","","",false,false],
["flag","Q558375","DE-BB","","",false,false],["flag","Q562077","DE-HB","","",false,false],["flag","Q567838","US-SD","","",false,false],
["flag","Q583037","ES-AS","","",false,false],["flag","Q590821","US-KY","","",false,false],["flag","Q599323","AU-NT","","",false,false],
["flag","Q601391","ES-CM","","",false,false],["flag","Q60149","DK","","",false,false],["flag","Q601976","CA-NS","","",false,false],
["flag","Q604735","SX","","",false,false],["flag","Q605149","FR-YT","","",false,false],["flag","Q605195","US-TN","","",false,false],
["flag","Q60845891","FR-ARA","","",false,false],["flag","Q617649","BE-WAL","","",false,false],["flag","Q632491","US-AZ","","",false,false],
["flag","Q633087","US-MT","","",false,false],["flag","Q636719","CA-NL","","",false,false],["flag","Q637134","CA-BC","","",false,false],
["flag","Q63991554","Q63991554","","",false,false],["flag","Q642998","US-NM","","",false,false],["flag","Q663111","DE-MV","","",false,false],
["flag","Q66424359","FR-NAQ","","",false,false],["flag","Q673117","US-IN","","",false,false],["flag","Q676623","US-GA","","",false,false],
["flag","Q687062","DE-ST","","",false,false],["flag","Q687222","DE-NW","","",false,false],["flag","Q693558","CA-SK","","",false,false],
["flag","Q693701","DE-SN","","",false,false],["flag","Q693717","DE-SL","","",false,false],["flag","Q693758","DE-RP","","",false,false],
["flag","Q698379","DE-SH","","",false,false],["flag","Q698762","DE-BW","","",false,false],["flag","Q707471","DE-BY","","",false,false],
["flag","Q7218569","JP-17","","",false,false],["flag","Q730106","US-FL","","",false,false],["flag","Q731163","US-WA","","",false,false],
["flag","Q734071","US-NE","","",false,false],["flag","Q736625","US-UT","","",false,false],["flag","Q736760","US-ID","","",false,false],
["flag","Q74484535","Q74484535","","",false,false],["flag","Q752195","ES-ML","","",false,false],["flag","Q752557","US-MO","","",false,false],
["flag","Q752559","US-OH","","",false,false],["flag","Q752562","US-NV","","",false,false],["flag","Q752566","US-DE","","",false,false],
["flag","Q752569","US-MD","","",false,false],["flag","Q752573","US-CT","","",false,false],["flag","Q752837","US-IL","","",false,false],
["flag","Q75374","SB","","",false,false],["flag","Q760401","ES-AN","","",false,false],["flag","Q763140","ES-EX","","",false,false],
["flag","Q774799","ES-AR","","",false,false],["flag","Q7751423","JP-02","","",false,false],["flag","Q783490","Q783490","","",false,false],
["flag","Q79198","VA","","",false,false],["flag","Q79874","AF","","",false,false],["flag","Q80110","CA","","",false,false],
["flag","Q81286","SE","","",false,false],["flag","Q81471","EE","","",false,false],["flag","Q81477","LT","","",false,false],
["flag","Q81526","AD","","",false,false],["flag","Q81676","AU","","",false,false],["flag","Q818665","TA","","",false,false],
["flag","Q81952","TR","","",false,false],["flag","Q819691","DE-BE","","",false,false],["flag","Q81970","HU","","",false,false],
["flag","Q82194","BR","","",false,false],["flag","Q82205","IE","","",false,false],["flag","Q82236","AZ","","",false,false],
["flag","Q828147","US-MN","","",false,false],["flag","Q83149","NO","","",false,false],["flag","Q83278","GB","","",false,false],
["flag","Q83392","DZ","","",false,false],["flag","Q837312","US-ND","","",false,false],["flag","Q843879","US-WV","","",false,false],
["flag","Q876607","ES-CE","","",false,false],["flag","Q8944860","JP-21","","",false,false],["flag","Q8980059","JP-47","","",false,false],
["flag","Q8980339","JP-46","","",false,false],["flag","Q906340","US-DC","","",false,false],["flag","Q912854","AU-SA","","",false,false],
["flag","Q933011","ES-VC","","",false,false],["flag","Q93335","IS","","",false,false],["flag","Q938601","ES-GA","","",false,false],
["flag","Q94652289","Q94652289","","",false,false],["flag","Q96633914","Q96633914","","",false,false],["flag","Q98055852","EU","","",false,false],
["flag","Q98609686","Q98609686","","",false,false],["name","''s-gravenhage","Q17493086","municipal","NL",true,true],
["name","aboriginal australians","Q1285625","indigenous","AU",true,false],["name","afghanistan","","national","AF",false,false],
["name","afghanistan","","national","AF",false,true],["name","afro-american","","cultural","",false,true],
["name","aichi prefecture","JP-23","regional","JP",true,false],["name","air force","Q2914899","military","GB",true,true],
["name","air force","Q5456894","military","US",true,true],["name","akita prefecture","JP-05","regional","JP",true,false],
["name","alabama","US-AL","regional","US",true,false],["name","alaska","US-AK","regional","US",true,false],
["name","alba nuadh","CA-NS","regional","CA",true,true],["name","albania","AL","national","AL",false,false],
["name","alberta","CA-AB","regional","CA",true,false],["name","algeria","DZ","national","DZ",false,false],
["name","american samoa","AS","national","AS",false,false],["name","amsterdam","Q1426379","municipal","NL",true,false],
["name","andalucía","ES-AN","regional","ES",true,false],["name","andalusia","ES-AN","regional","ES",true,true],
["name","andorra","AD","national","AD",false,false],["name","angola","AO","national","AO",false,false],
["name","anguilla","AI","national","AI",false,false],["name","antarctica","","regional","AQ",false,false],
["name","antigua and barbuda","AG","national","AG",false,false],["name","antwerpen","BE-VAN","regional","BE",true,false],
["name","aomori prefecture","JP-02","regional","JP",true,false],["name","arago","ES-AR","regional","ES",true,true],
["name","aragón","ES-AR","regional","ES",true,false],["name","arbor day foundation","","organisation","US",true,true],
["name","argentina","AR","national","AR",false,false],["name","arizona","US-AZ","regional","US",true,false],
["name","arkansas","US-AR","regional","US",true,false],["name","armenia","AM","national","AM",false,false],
["name","army","Q5456898","military","US",true,true],["name","aruba","AW","national","AW",false,false],
["name","asean","Q783490","governmental","",false,false],["name","assyrian","","indigenous","",false,false],
["name","assyrian nation","","indigenous","",false,false],["name","asturias","ES-AS","regional","ES",true,true],
["name","asturies","ES-AS","regional","ES",true,true],["name","australia","AU","national","AU",false,false],
["name","australian aboriginal","Q1285625","indigenous","AU",true,false],["name","australian capital territory","AU-ACT","regional","AU",true,false],
["name","austria","AT","national","AT",false,false],["name","auvergne-rhône-alpes","FR-ARA","regional","FR",true,false],
["name","azerbaijan","AZ","national","AZ",false,false],["name","baden","","regional","DE",true,false],
["name","baden-württemberg","DE-BW","regional","DE",true,false],["name","bahamas","BS","national","BS",false,false],
["name","bahrain","BH","national","BH",false,false],["name","bailiwick of guernsey","GG","national","GG",false,false],
["name","bailiwick of jersey","JE","national","JE",false,false],["name","baleares","ES-IB","regional","ES",true,true],
["name","balearic islands","ES-IB","regional","ES",true,true],["name","balears","ES-IB","regional","ES",true,true],
["name","bangladesh","BD","national","BD",false,false],["name","bangsamoro","Q74484535","regional","PH",true,false],
["name","barbados","BB","national","BB",false,false],["name","basque country","ES-PV","regional","ES",true,true],
["name","bayern","DE-BY","regional","DE",true,false],["name","belarus","BY","national","BY",false,false],
["name","belgium","BE","national","BE",false,false],["name","belize","BZ","national","BZ",false,false],
["name","bendera ya taifa","","cultural","",false,true],["name","benin","BJ","national","BJ",false,false],
["name","berlin","DE-BE","regional","DE",true,false],["name","bermuda","BM","national","BM",false,false],
["name","bhutan","BT","national","BT",false,false],["name","black liberation","","cultural","",false,true],
["name","bolivia","BO","national","BO",false,false],["name","bosnia and herzegovina","BA","national","BA",false,false],
["name","botswana","BW","national","BW",false,false],["name","bourgogne-franche-comté","FR-BFC","regional","FR",true,false],
["name","brabant wallon","BE-WBR","regional","BE",true,false],["name","brandenburg","DE-BB","regional","DE",true,false],
["name","brazil","BR","national","BR",false,false],["name","bremen","DE-HB","regional","DE",true,false],
["name","bretagne","FR-BRE","regional","FR",true,false],["name","british columbia","CA-BC","regional","CA",true,false],
["name","british indian ocean territory","IO","national","IO",false,false],["name","british virgin islands","VG","national","VG",false,false],
["name","brunei","BN","national","BN",false,false],["name","brussels-capital region","BE-BRU","regional","BE",true,false],
["name","buddhism","Q1130142","religious","",false,false],["name","buddhist","Q1130142","religious","",false,false],
["name","bulgaria","BG","national","BG",false,false],["name","burkina faso","BF","national","BF",false,false],
["name","burundi","BI","national","BI",false,false],["name","california","US-CA","regional","US",true,false],
["name","cambodia","KH","national","KH",false,false],["name","cameroon","CM","national","CM",false,false],
["name","canada","CA","national","CA",false,false],["name","canarias","ES-CN","regional","ES",true,true],
["name","canary islands","ES-CN","regional","ES",true,true],["name","cantabria","ES-CB","regional","ES",true,false],
["name","cape verde","CV","national","CV",false,false],["name","castile and leon","ES-CL","regional","ES",true,true],
["name","castile-la mancha","ES-CM","regional","ES",true,true],["name","castilla y león","ES-CL","regional","ES",true,false],
["name","castilla-la mancha","ES-CM","regional","ES",true,false],["name","catalonha","ES-CT","regional","ES",true,true],
["name","catalonia","ES-CT","regional","ES",true,true],["name","catalunya","ES-CT","regional","ES",true,false],
["name","cataluña","ES-CT","regional","ES",true,true],["name","cayman islands","KY","national","KY",false,false],
["name","cccp","","national","SU",false,true],["name","central african republic","CF","national","CF",false,false],
["name","centre-val de loire","FR-CVL","regional","FR",true,false],["name","ceuta","ES-CE","regional","ES",true,false],
["name","chad","TD","national","TD",false,false],["name","chartered community of navarre","ES-NC","regional","ES",true,true],
["name","cherokee nation","Q5456858","indigenous","US",true,false],["name","chiba prefecture","JP-12","regional","JP",true,false],
["name","chicago","Q1402799","municipal","US",true,false],["name","chicasaw","Q114643306","indigenous","US",true,true],
["name","chickasaw nation","Q114643306","indigenous","US",true,false],["name","chile","CL","national","CL",false,false],
["name","china","CN","national","CN",false,false],["name","choctaw","Q114642869","indigenous","US",true,true],
["name","choctaw nation","Q114642869","indigenous","US",true,true],["name","choctaw nation of oklahoma","Q114642869","indigenous","US",true,false],
["name","christian","","religious","",false,true],["name","christianity","","religious","",false,false],
["name","christmas island","CX","national","CX",false,false],["name","city of new york","Q1414813","municipal","US",true,true],
["name","coast guard","Q5456895","military","US",true,true],["name","cocos (keeling) islands","","national","CC",false,false],
["name","colombia","CO","national","CO",false,false],["name","colombie-britannique","CA-BC","regional","CA",true,true],
["name","colorado","US-CO","regional","US",true,false],["name","community of madrid","ES-MD","regional","ES",true,true],
["name","comoros","KM","national","KM",false,false],["name","comunidad de madrid","ES-MD","regional","ES",true,false],
["name","comunidad foral de navarra","ES-NC","regional","ES",true,true],["name","comunidad valenciana","ES-VC","regional","ES",true,true],
["name","comunitat valenciana","ES-VC","regional","ES",true,false],["name","confederate","","military","US",true,true],
["name","confederate states of america","","military","US",true,false],["name","connecticut","US-CT","regional","US",true,false],
["name","cook islands","CK","national","CK",false,false],["name","coq wallon","BE-WAL","regional","BE",true,false],
["name","corse","FR-COR","regional","FR",true,false],["name","costa rica","CR","national","CR",false,false],
["name","creek","","indigenous","US",true,true],["name","creek nation","","indigenous","US",true,true],
["name","croatia","HR","national","HR",false,false],["name","cuba","CU","national","CU",false,false],
["name","cyprus","CY","national","CY",false,false],["name","czech republic","CZ","national","CZ",false,false],
["name","czechia","CZ","national","CZ",false,false],["name","côte d''ivoire","CI","national","CI",false,false],
["name","delaware","US-DE","regional","US",true,false],["name","democratic republic of the congo","CD","national","CD",false,false],
["name","denmark","DK","national","DK",false,false],["name","djibouti","DJ","national","DJ",false,false],
["name","dominica","DM","national","DM",false,false],["name","dominican republic","DO","national","DO",false,false],
["name","drenthe","NL-DR","regional","NL",true,false],["name","east timor","TL","national","TL",false,false],
["name","ecuador","EC","national","EC",false,false],["name","egypt","EG","national","EG",false,false],
["name","ehime prefecture","JP-38","regional","JP",true,false],["name","eindhoven","Q2728883","municipal","NL",true,false],
["name","el salvador","SV","national","SV",false,false],["name","england","GB-ENG","national","GB",false,false],
["name","equatorial guinea","GQ","national","GQ",false,false],["name","eritrea","ER","national","ER",false,false],
["name","esperanto","Q2742210","cultural","",false,false],["name","estonia","EE","national","EE",false,false],
["name","estremadura","ES-EX","regional","ES",true,true],["name","eswatini","SZ","national","SZ",false,false],
["name","ethiopia","ET","national","ET",false,false],["name","europe","EU","cultural","",true,false],
["name","european union","EU","governmental","EU",false,false],["name","euskadi","ES-PV","regional","ES",true,false],
["name","euskalherria","ES-PV","regional","ES",true,true],["name","extremadura","ES-EX","regional","ES",true,false],
["name","falkland islands","FK","national","FK",false,false],["name","faroe islands","FO","national","FO",false,false],
["name","federated states of micronesia","FM","national","FM",false,false],["name","fiji","FJ","national","FJ",false,false],
["name","finland","FI","national","FI",false,false],["name","flemish region","BE-VLG","regional","BE",true,false],
["name","fleurdelisé","CA-QC","regional","CA",true,true],["name","flevoland","NL-FL","regional","NL",true,false],
["name","florida","US-FL","regional","US",true,false],["name","france","FR","national","FR",false,false],
["name","friesland","NL-FR","regional","NL",true,false],["name","fukui prefecture","JP-18","regional","JP",true,false],
["name","fukuoka prefecture","JP-40","regional","JP",true,false],["name","fukushima prefecture","JP-07","regional","JP",true,false],
["name","gabon","GA","national","GA",false,false],["name","galicia","ES-GA","regional","ES",true,false],
["name","galiza","ES-GA","regional","ES",true,true],["name","gambia","GM","national","GM",false,false],["name","gay","","cultural","",false,true],
["name","gay pride","","cultural","",false,true],["name","gelderland","NL-GE","regional","NL",true,false],
["name","georgia","GE","national","GE",false,false],["name","georgia","US-GA","regional","US",true,false],
["name","germany","DE","national","DE",false,false],["name","ghana","GH","national","GH",false,false],
["name","gibraltar","GI","national","GI",false,false],["name","gifu prefecture","JP-21","regional","JP",true,false],
["name","grand est","","regional","FR",true,false],["name","great britain","GB","national","GB",false,true],
["name","greece","GR","national","GR",false,false],["name","green flag award","","organisation","",false,false],
["name","greenland","GL","national","GL",false,false],["name","grenada","GD","national","GD",false,false],
["name","groningen","NL-GR","regional","NL",true,false],["name","guadeloupe","","regional","FR",true,false],
["name","guam","GU","national","GU",false,false],["name","guatemala","GT","national","GT",false,false],
["name","guernsey","GG","national","GG",false,false],["name","guinea","GN","national","GN",false,false],
["name","guinea-bissau","GW","national","GW",false,false],["name","gunma prefecture","JP-10","regional","JP",true,false],
["name","guyana","GY","national","GY",false,false],["name","guyane","","regional","FR",true,false],
["name","hague","Q17493086","municipal","NL",true,false],["name","hainaut","BE-WHT","regional","BE",true,false],
["name","haiti","HT","national","HT",false,false],["name","hampton by hilton","","advertising","",false,false],
["name","hauts-de-france","FR-HDF","regional","FR",true,false],["name","hawaii","US-HI","regional","US",true,false],
["name","hilton","","advertising","",false,false],["name","hilton garden inn","","advertising","",false,false],
["name","hiroshima prefecture","","regional","JP",true,false],["name","hokkaido","JP-01","regional","JP",true,false],
["name","holy see","","religious","",false,false],["name","holy see","VA","national","VA",false,true],
["name","homewood suites","","advertising","",false,false],["name","honduras","HN","national","HN",false,false],
["name","hong kong","HK","national","HK",false,false],["name","hungary","HU","national","HU",false,false],
["name","hyogo prefecture","JP-28","regional","JP",true,false],["name","iaff","","organisation","CA US",true,true],
["name","ibaraki prefecture","JP-08","regional","JP",true,false],["name","iceland","IS","national","IS",false,false],
["name","idaho","US-ID","regional","US",true,false],["name","ikurrin","ES-PV","regional","ES",true,true],
["name","ikurrina","ES-PV","regional","ES",true,false],["name","illes balears","ES-IB","regional","ES",true,false],
["name","illinois","US-IL","regional","US",true,false],["name","india","IN","national","IN",false,false],
["name","indiana","US-IN","regional","US",true,false],["name","indonesia","ID","national","ID",false,false],
["name","international african","","cultural","",false,true],
["name","international association of fire fighters","","organisation","CA US",true,false],
["name","international red cross","","organisation","",false,true],
["name","international red cross and red crescent movement","","organisation","",false,false],["name","iowa","US-IA","regional","US",true,false],
["name","iran","IR","national","IR",false,false],["name","iraq","IQ","national","IQ",false,false],["name","ireland","IE","national","IE",false,false],
["name","ishikawa prefecture","JP-17","regional","JP",true,false],["name","islamic republic of afghanistan","","national","AF",false,false],
["name","islas baleares","ES-IB","regional","ES",true,true],["name","islas canarias","ES-CN","regional","ES",true,false],
["name","isle of man","IM","national","IM",false,false],["name","israel","IL","national","IL",false,false],
["name","italy","IT","national","IT",false,false],["name","ivory coast","CI","national","CI",false,false],
["name","iwate prefecture","JP-03","regional","JP",true,false],["name","jamaica","JM","national","JM",false,false],
["name","japan","JP","national","JP",false,false],["name","jersey","JE","national","JE",false,false],
["name","jordan","JO","national","JO",false,false],["name","kagawa prefecture","JP-37","regional","JP",true,false],
["name","kagoshima prefecture","JP-46","regional","JP",true,false],["name","kanagawa prefecture","JP-14","regional","JP",true,false],
["name","kansas","US-KS","regional","US",true,false],["name","kazakhstan","KZ","national","KZ",false,false],
["name","kentucky","US-KY","regional","US",true,false],["name","kenya","KE","national","KE",false,false],
["name","kiribati","KI","national","KI",false,false],["name","kochi prefecture","JP-39","regional","JP",true,false],
["name","kosovo","XK","national","XK",false,false],["name","kumamoto prefecture","JP-43","regional","JP",true,false],
["name","kuwait","KW","national","KW",false,false],["name","kyoto prefecture","JP-26","regional","JP",true,false],
["name","kyrgyzstan","KG","national","KG",false,false],["name","la rioja","ES-RI","regional","ES",true,false],
["name","la réunion","","regional","FR",true,false],["name","labrador","CA-NL","regional","CA",true,true],
["name","laos","LA","national","LA",false,false],["name","latvia","LV","national","LV",false,false],
["name","lebanon","LB","national","LB",false,false],["name","lesotho","LS","national","LS",false,false],["name","lgbt","","cultural","",false,true],
["name","lgbt","Q47013273","cultural","",false,true],["name","lgbt pride","","cultural","",false,false],
["name","lgbt+ rights","","cultural","",false,false],["name","lgbtq","","cultural","",false,true],
["name","lgbtq","Q47013273","cultural","",false,true],["name","liberia","LR","national","LR",false,false],
["name","libya","LY","national","LY",false,false],["name","liechtenstein","LI","national","LI",false,false],
["name","liege","BE-WLG","regional","BE",true,false],["name","lifeboat","","organisation","GB",true,true],
["name","limburg","BE-VLI","regional","BE",true,false],["name","limburg","NL-LI","regional","NL",true,false],
["name","lithuania","LT","national","LT",false,false],["name","lone star","US-TX","regional","US",true,true],
["name","louisiana","US-LA","regional","US",true,false],["name","luxembourg","BE-WLX","regional","BE",true,false],
["name","luxembourg","LU","national","LU",false,false],["name","macau","MO","national","MO",false,false],
["name","madagascar","MG","national","MG",false,false],["name","madeira","Q241781","national","",false,false],
["name","madrid","ES-MD","regional","ES",true,true],["name","maine","US-ME","regional","US",true,false],
["name","malawi","MW","national","MW",false,false],["name","malaysia","MY","national","MY",false,false],
["name","maldives","MV","national","MV",false,false],["name","mali","ML","national","ML",false,false],
["name","malta","MT","national","MT",false,false],["name","manitoba","CA-MB","regional","CA",true,false],
["name","marcus garvey","","cultural","",false,true],["name","marine corps","Q5456897","military","US",true,true],
["name","marines","Q5456897","military","US",true,true],["name","marshall islands","MH","national","MH",false,false],
["name","martinique","FR-MQ","regional","FR",true,false],["name","mary","","religious","",false,false],
["name","maryland","US-MD","regional","US",true,false],["name","massachusetts","US-MA","regional","US",true,false],
["name","mauritania","MR","national","MR",false,false],["name","mauritius","MU","national","MU",false,false],
["name","mayotte","","regional","FR",true,false],["name","mcdonald''s","","advertising","",false,false],
["name","mecklenburg-vorpommern","DE-MV","regional","DE",true,false],["name","melilla","ES-ML","regional","ES",true,false],
["name","merchant marine","","military","US",true,true],["name","merchant marines","","military","US",true,true],
["name","mexico","MX","national","MX",false,false],["name","mia","Q1463762","organisation","",false,true],
["name","michigan","US-MI","regional","US",true,false],["name","mie prefecture","JP-24","regional","JP",true,false],
["name","minnesota","US-MN","regional","US",true,false],["name","missing in action","Q1463762","organisation","",false,true],
["name","mississippi","US-MS","regional","US",true,false],["name","missouri","US-MO","regional","US",true,false],
["name","miyagi prefecture","JP-04","regional","JP",true,false],["name","miyazaki prefecture","JP-45","regional","JP",true,false],
["name","mlilt","ES-ML","regional","ES",true,true],["name","moldova","MD","national","MD",false,false],
["name","monaco","MC","national","MC",false,false],["name","mongolia","MN","national","MN",false,false],
["name","montana","US-MT","regional","US",true,false],["name","montenegro","ME","national","ME",false,false],
["name","montserrat","MS","national","MS",false,false],["name","morocco","MA","national","MA",false,false],
["name","mozambique","MZ","national","MZ",false,false],["name","murcia","ES-MC","regional","ES",true,true],
["name","murcia region","ES-MC","regional","ES",true,true],["name","muscogee","","indigenous","US",true,true],
["name","muscogee nation","","indigenous","US",true,false],["name","myanmar","MM","national","MM",false,false],
["name","nafarroa","ES-NC","regional","ES",true,true],["name","nafarroako foru komunitatea","ES-NC","regional","ES",true,true],
["name","nagano prefecture","JP-20","regional","JP",true,false],["name","nagasaki prefecture","JP-42","regional","JP",true,false],
["name","namibia","NA","national","NA",false,false],["name","namur","BE-WNA","regional","BE",true,false],
["name","nara prefecture","JP-29","regional","JP",true,false],["name","national league of pow/mia families","Q1463762","organisation","",false,false],
["name","nato","Q459788","military","",false,true],["name","nauru","NR","national","NR",false,false],
["name","navajo","Q20020313","national","",false,true],["name","navajo nation","Q20020313","national","",false,false],
["name","navarra","ES-NC","regional","ES",true,true],["name","navarra - nafarroa","ES-NC","regional","ES",true,false],
["name","navarre","ES-NC","regional","ES",true,true],["name","navy","","military","US",true,true],
["name","nebraska","US-NE","regional","US",true,false],["name","nepal","NP","national","NP",false,false],
["name","netherlands","NL","national","NL",false,false],["name","netherlands antilles","","national","AN",false,false],
["name","nevada","US-NV","regional","US",true,false],["name","new brunswick","CA-NB","regional","CA",true,false],
["name","new hampshire","US-NH","regional","US",true,false],["name","new jersey","US-NJ","regional","US",true,false],
["name","new mexico","US-NM","regional","US",true,false],["name","new south wales","AU-NSW","regional","AU",true,false],
["name","new york","US-NY","regional","US",true,false],["name","new york city","Q1414813","municipal","US",true,false],
["name","new zealand","NZ","national","NZ",false,false],["name","newfoundland","CA-NL","regional","CA",true,true],
["name","newfoundland and labrador","CA-NL","regional","CA",true,false],["name","nicaragua","NI","national","NI",false,false],
["name","niedersachsen","DE-NI","regional","DE",true,false],["name","niger","NE","national","NE",false,false],
["name","nigeria","NG","national","NG",false,false],["name","niigata prefecture","JP-15","regional","JP",true,false],
["name","niue","NU","national","NU",false,false],["name","noord-brabant","NL-NB","regional","NL",true,false],
["name","noord-holland","NL-NH","regional","NL",true,false],["name","nord-ouest","CA-NT","regional","CA",true,true],
["name","nordrhein-westfalen","DE-NW","regional","DE",true,false],["name","norfolk island","NF","national","NF",false,false],
["name","normandie","FR-NOR","regional","FR",true,false],["name","north atlantic treaty organization","Q459788","military","",false,false],
["name","north brabant","NL-NB","regional","NL",true,true],["name","north carolina","US-NC","regional","US",true,false],
["name","north dakota","US-ND","regional","US",true,false],["name","north holland","NL-NH","regional","NL",true,true],
["name","north korea","KP","national","KP",false,false],["name","north macedonia","MK","national","MK",false,false],
["name","northern cyprus","Q207518","national","",false,false],["name","northern ireland","","national","GB",false,false],
["name","northern mariana islands","MP","national","MP",false,false],["name","northern territory","AU-NT","regional","AU",true,false],
["name","northwest territories","CA-NT","regional","CA",true,false],["name","norway","NO","national","NO",false,false],
["name","nouveau-brunswick","CA-NB","regional","CA",true,true],["name","nouvelle-aquitaine","FR-NAQ","regional","FR",true,false],
["name","nouvelle-écosse","CA-NS","regional","CA",true,true],["name","nova scotia","CA-NS","regional","CA",true,false],
["name","nunavut","CA-NU","regional","CA",true,false],["name","occitanie","FR-OCC","regional","FR",true,false],
["name","ohio","US-OH","regional","US",true,false],["name","oita prefecture","JP-44","regional","JP",true,false],
["name","okayama prefecture","JP-33","regional","JP",true,false],["name","okinawa prefecture","JP-47","regional","JP",true,false],
["name","oklahoma","US-OK","regional","US",true,false],["name","oman","OM","national","OM",false,false],
["name","ontario","CA-ON","regional","CA",true,false],["name","oost-vlaanderen","BE-VOV","regional","BE",true,false],
["name","oregon","US-OR","regional","US",true,false],["name","osaka prefecture","JP-27","regional","JP",true,false],
["name","overijssel","NL-OV","regional","NL",true,false],["name","pakistan","PK","national","PK",false,false],
["name","palau","PW","national","PW",false,false],["name","palestine","PS","national","PS",false,false],
["name","pan-african","","cultural","",false,false],["name","pan-africanism","","cultural","",false,false],
["name","panama","PA","national","PA",false,false],["name","papua new guinea","PG","national","PG",false,false],
["name","paraguay","PY","national","PY",false,false],["name","pawnee","","indigenous","US",true,true],
["name","pawnee nation","","indigenous","US",true,true],["name","pawnee nation of oklahoma","","indigenous","US",true,false],
["name","pays de la loire","FR-PDL","regional","FR",true,false],["name","país vasco","ES-PV","regional","ES",true,true],
["name","pennsylvania","US-PA","regional","US",true,false],["name","people''s republic of china","CN","national","CN",false,false],
["name","peru","PE","national","PE",false,false],["name","philippines","PH","national","PH",false,false],
["name","pitcairn islands","PN","national","PN",false,false],["name","poland","PL","national","PL",false,false],
["name","portugal","PT","national","PT",false,false],["name","pow","Q1463762","organisation","",false,true],
["name","pow/mia","Q1463762","organisation","",false,false],["name","pride","","cultural","",false,true],
["name","pride","Q47013273","cultural","",false,true],["name","prince edward island","CA-PE","regional","CA",true,false],
["name","principado de asturias","ES-AS","regional","ES",true,false],["name","principáu d''asturies","ES-AS","regional","ES",true,true],
["name","prisoner of war","Q1463762","organisation","",false,true],["name","prisoners of war","Q1463762","organisation","",false,true],
["name","progress pride","","cultural","",false,false],["name","provence-alpes-côte d''azur","FR-PAC","regional","FR",true,false],
["name","puerto rico","PR","national","PR",false,false],["name","qatar","QA","national","QA",false,false],
["name","queensland","AU-QLD","regional","AU",true,false],["name","québec","CA-QC","regional","CA",true,false],
["name","raf","Q2914899","military","GB",true,true],["name","rainbow","","cultural","",false,true],["name","rbg","","cultural","",false,true],
["name","red black green","","cultural","",false,true],["name","red cross","","organisation","",false,false],
["name","región de murcia","ES-MC","regional","ES",true,false],["name","republic of cyprus","CY","national","CY",false,false],
["name","republic of ireland","IE","national","IE",false,false],["name","republic of the congo","CG","national","CG",false,false],
["name","rheinland-pfalz","DE-RP","regional","DE",true,false],["name","rhode island","US-RI","regional","US",true,false],
["name","rnli","","organisation","GB",true,true],["name","roblanvera","ES-RI","regional","ES",true,true],
["name","romania","RO","national","RO",false,false],["name","rotterdam","Q1856088","municipal","NL",true,false],
["name","royal air force","Q2914899","military","GB",true,false],["name","royal air force ensign","Q2914899","military","GB",true,false],
["name","royal national lifeboat institution","","organisation","GB",true,false],["name","russia","RU","national","RU",false,false],
["name","rwanda","RW","national","RW",false,false],["name","saarland","DE-SL","regional","DE",true,false],
["name","sachsen","DE-SN","regional","DE",true,false],["name","sachsen-anhalt","DE-ST","regional","DE",true,false],
["name","saga prefecture","JP-41","regional","JP",true,false],["name","saguenay–lac-saint-jean","Q3039088","regional","CA",true,false],
["name","saint helena, ascension and tristan da cunha","","national","SH",false,false],
["name","saint kitts and nevis","KN","national","KN",false,false],["name","saint lucia","LC","national","LC",false,false],
["name","saint vincent and the grenadines","VC","national","VC",false,false],["name","saitama prefecture","JP-11","regional","JP",true,false],
["name","samoa","WS","national","WS",false,false],["name","san marino","SM","national","SM",false,false],
["name","san vicente","ES-CE","regional","ES",true,true],["name","saskatchewan","CA-SK","regional","CA",true,false],
["name","saudi arabia","SA","national","SA",false,false],["name","schleswig-holstein","DE-SH","regional","DE",true,false],
["name","scotland","GB-SCT","national","GB",false,false],["name","sebta","ES-CE","regional","ES",true,true],
["name","seminole nation of oklahoma","","indigenous","US",true,false],["name","seminole tribe of florida","","indigenous","US",true,false],
["name","senegal","SN","national","SN",false,false],["name","senhera","ES-CT","regional","ES",true,true],
["name","senyera","ES-AR","regional","ES",true,true],["name","senyera","ES-CT","regional","ES",true,true],
["name","senyera","ES-IB","regional","ES",true,true],["name","senyera","ES-VC","regional","ES",true,true],
["name","senyera coronada","ES-VC","regional","ES",true,true],["name","serbia","RS","national","RS",false,false],
["name","seychelles","SC","national","SC",false,false],["name","señera","ES-AR","regional","ES",true,true],
["name","señera","ES-CT","regional","ES",true,true],["name","señera","ES-IB","regional","ES",true,true],
["name","señera","ES-VC","regional","ES",true,true],["name","señera coronada","ES-VC","regional","ES",true,true],
["name","shetland islands","Q369618","national","",false,false],["name","shiga prefecture","JP-25","regional","JP",true,false],
["name","shimane prefecture","JP-32","regional","JP",true,false],["name","shizuoka prefecture","JP-22","regional","JP",true,false],
["name","siam","TH","national","TH",false,true],["name","sierra leone","SL","national","SL",false,false],
["name","singapore","SG","national","SG",false,false],["name","sint maarten","SX","national","SX",false,false],
["name","slovakia","SK","national","SK",false,false],["name","slovenia","SI","national","SI",false,false],
["name","solomon islands","SB","national","SB",false,false],["name","somalia","SO","national","SO",false,false],
["name","south africa","ZA","national","ZA",false,false],["name","south australia","AU-SA","regional","AU",true,false],
["name","south carolina","US-SC","regional","US",true,false],["name","south dakota","US-SD","regional","US",true,false],
["name","south georgia and south sandwich islands","GS","national","GS",false,false],
["name","south georgia and the south sandwich islands","GS","national","GS",false,false],["name","south holland","NL-ZH","regional","NL",true,true],
["name","south korea","KR","national","KR",false,false],["name","south sea islanders","Q111718036","cultural","",false,false],
["name","south sudan","SS","national","SS",false,false],["name","south vietnam","","national","VN",false,false],
["name","soviet union","","national","SU",false,false],["name","soviets","","national","SU",false,true],
["name","space force","Q94652289","military","US",true,true],["name","spain","ES","national","ES",false,false],
["name","sri lanka","LK","national","LK",false,false],["name","st. kitts and nevis","KN","national","KN",false,false],
["name","st. lucia","LC","national","LC",false,false],["name","st. vincent and the grenadines","VC","national","VC",false,false],
["name","stars and stripes","US","national","US",false,true],["name","state of palestine","PS","national","PS",false,false],
["name","sudan","SD","national","SD",false,false],["name","suriname","SR","national","SR",false,false],
["name","sweden","SE","national","SE",false,false],["name","switzerland","CH","national","CH",false,false],
["name","syria","SY","national","SY",false,false],["name","são tomé and principe","ST","national","ST",false,false],
["name","são tomé and príncipe","ST","national","ST",false,false],["name","taiwan","TW","national","TW",false,false],
["name","tajikistan","TJ","national","TJ",false,false],["name","tanzania","TZ","national","TZ",false,false],
["name","tasmania","AU-TAS","regional","AU",true,false],["name","tennessee","US-TN","regional","US",true,false],
["name","terre-neuve-et-labrador","CA-NL","regional","CA",true,true],["name","territoires du nord-ouest","CA-NT","regional","CA",true,true],
["name","texas","US-TX","regional","US",true,false],["name","thailand","TH","national","TH",false,false],
["name","thüringen","DE-TH","regional","DE",true,false],["name","tino rangatiratanga","","indigenous","NZ",true,false],
["name","tochigi prefecture","JP-09","regional","JP",true,false],["name","togo","TG","national","TG",false,false],
["name","tokelau","TK","national","TK",false,false],["name","tokushima prefecture","JP-36","regional","JP",true,false],
["name","tokyo metropolis","JP-13","regional","JP",true,false],["name","tonga","TO","national","TO",false,false],
["name","torres strait islander","","indigenous","AU",true,false],["name","torres strait islanders","","indigenous","AU",true,false],
["name","tottori prefecture","JP-31","regional","JP",true,false],["name","toyama prefecture","JP-16","regional","JP",true,false],
["name","trans","","cultural","",false,true],["name","trans","Q47013273","cultural","",false,true],
["name","trans pride","Q47013273","cultural","",false,true],["name","transgender","","cultural","",false,true],
["name","transgender","Q47013273","cultural","",false,false],["name","transgender pride","Q47013273","cultural","",false,false],
["name","tree city usa","","organisation","US",true,false],["name","trinidad and tobago","TT","national","TT",false,false],
["name","tristan da cunha","","national","TA",false,false],["name","trnc","Q207518","national","",false,true],
["name","tunisia","TN","national","TN",false,false],["name","turkey","TR","national","TR",false,false],
["name","turkish republic of northern cyprus","Q207518","national","",false,false],["name","turkmenistan","TM","national","TM",false,false],
["name","turks and caicos islands","TC","national","TC",false,false],["name","tuvalu","TV","national","TV",false,false],
["name","uganda","UG","national","UG",false,false],["name","uk","GB","national","GB",false,true],["name","ukraine","UA","national","UA",false,false],
["name","unia","","cultural","",false,true],["name","union","GB","national","GB",false,true],["name","union jack","GB","national","GB",false,false],
["name","union of soviet socialist republics","","national","SU",false,true],["name","united arab emirates","AE","national","AE",false,false],
["name","united kingdom","GB","national","GB",false,false],["name","united nations","Q172446","governmental","",false,false],
["name","united states","US","national","US",false,false],["name","united states air force","Q5456894","military","US",true,false],
["name","united states army","Q5456898","military","US",true,false],["name","united states coast guard","Q5456895","military","US",true,false],
["name","united states marine corps","Q5456897","military","US",true,false],["name","united states merchant marine","","military","US",true,false],
["name","united states merchant marines","","military","US",true,true],["name","united states navy","","military","US",true,false],
["name","united states of america","US","national","US",false,true],["name","united states space force","Q94652289","military","US",true,false],
["name","united states virgin islands","VI","national","VI",false,false],["name","united tribes of new zealand","","indigenous","NZ",true,false],
["name","universal african","","cultural","",false,true],["name","uruguay","UY","national","UY",false,false],
["name","us air force","Q5456894","military","US",true,true],["name","us army","Q5456898","military","US",true,true],
["name","us coast guard","Q5456895","military","US",true,true],["name","us marine corps","Q5456897","military","US",true,true],
["name","us merchant marine","","military","US",true,true],["name","us merchant marines","","military","US",true,true],
["name","us navy","","military","US",true,true],["name","us space force","Q94652289","military","US",true,true],
["name","usa","US","national","US",false,true],["name","usaf","Q5456894","military","US",true,true],
["name","usar","Q5456898","military","US",true,true],["name","uscg","Q5456895","military","US",true,true],
["name","usmc","Q5456897","military","US",true,true],["name","usn","","military","US",true,true],["name","ussf","Q94652289","military","US",true,true],
["name","ussr","","national","SU",false,true],["name","utah","US-UT","regional","US",true,false],["name","utrecht","NL-UT","regional","NL",true,false],
["name","uzbekistan","UZ","national","UZ",false,false],["name","valencia","ES-VC","regional","ES",true,true],
["name","valencian community","ES-VC","regional","ES",true,true],["name","vanuatu","VU","national","VU",false,false],
["name","vatican","","religious","",false,true],["name","vatican city","VA","national","VA",false,false],
["name","venezuela","VE","national","VE",false,false],["name","vermont","US-VT","regional","US",true,false],
["name","victoria","AU-VIC","regional","AU",true,false],["name","vietnam","VN","national","VN",false,false],
["name","virgin islands","VI","national","VI",false,true],["name","virgin mary","","religious","",false,false],
["name","virginia","US-VA","regional","US",true,false],["name","vlaams-brabant","BE-VBR","regional","BE",true,false],
["name","wakayama prefecture","JP-30","regional","JP",true,false],["name","wales","GB-WLS","national","GB",false,false],
["name","walloon region","BE-WAL","regional","BE",true,false],["name","washington","US-WA","regional","US",true,false],
["name","washington, d.c.","US-DC","regional","US",true,false],["name","west virginia","US-WV","regional","US",true,false],
["name","west-vlaanderen","BE-VWV","regional","BE",true,false],["name","western australia","AU-WA","regional","AU",true,false],
["name","western new guinea","","national","",false,false],["name","wiphala","","indigenous","",false,false],
["name","wisconsin","US-WI","regional","US",true,false],["name","wyoming","US-WY","regional","US",true,false],
["name","yamagata prefecture","JP-06","regional","JP",true,false],["name","yamaguchi prefecture","JP-35","regional","JP",true,false],
["name","yamanashi prefecture","JP-19","regional","JP",true,false],["name","yemen","YE","national","YE",false,false],
["name","yukon","CA-YT","regional","CA",true,false],["name","zambia","ZM","national","ZM",false,false],
["name","zeeland","NL-ZE","regional","NL",true,false],["name","zimbabwe","ZW","national","ZW",false,false],
["name","zuid-holland","NL-ZH","regional","NL",true,false],["name","åland islands","AX","national","AX",false,false],
["name","île-de-france","FR-IDF","regional","FR",true,false],["name","île-du-prince-édouard","CA-PE","regional","CA",true,true],
["name","саюз савецкіх сацыялістычных рэспублік","","national","SU",false,true],
["name","союз радянських соціалістичних республік","","national","SU",false,true],
["name","союз советских социалистических республик","","national","SU",false,true],["name","ссср","","national","SU",false,true],
["name","سبتة","ES-CE","regional","ES",true,true],["name","مليلة","ES-ML","regional","ES",true,true],
["name","ᓄᓇᑦᓯᐊᖅ","CA-NT","regional","CA",true,true],["name","ᓄᓇᕗᑦ","CA-NU","regional","CA",true,true],
["name","三重県","JP-24","regional","JP",true,false],["name","三重県旗","JP-24","regional","JP",true,false],["name","京都府","JP-26","regional","JP",true,false],
["name","京都府旗","JP-26","regional","JP",true,false],["name","佐賀県","JP-41","regional","JP",true,false],
["name","佐賀県旗","JP-41","regional","JP",true,false],["name","兵庫県","JP-28","regional","JP",true,false],
["name","兵庫県旗","JP-28","regional","JP",true,false],["name","北海道","JP-01","regional","JP",true,false],
["name","北海道旗","JP-01","regional","JP",true,false],["name","千葉県","JP-12","regional","JP",true,false],
["name","千葉県旗","JP-12","regional","JP",true,false],["name","和歌山県","JP-30","regional","JP",true,false],
["name","和歌山県旗","JP-30","regional","JP",true,false],["name","埼玉県","JP-11","regional","JP",true,false],
["name","埼玉県旗","JP-11","regional","JP",true,false],["name","大分県","JP-44","regional","JP",true,false],
["name","大分県旗","JP-44","regional","JP",true,false],["name","大阪府","JP-27","regional","JP",true,false],
["name","大阪府旗","JP-27","regional","JP",true,false],["name","奈良県","JP-29","regional","JP",true,false],
["name","奈良県旗","JP-29","regional","JP",true,false],["name","宮城県","JP-04","regional","JP",true,false],
["name","宮城県旗","JP-04","regional","JP",true,false],["name","宮崎県","JP-45","regional","JP",true,false],
["name","宮崎県旗","JP-45","regional","JP",true,false],["name","富山県","JP-16","regional","JP",true,false],
["name","富山県旗","JP-16","regional","JP",true,false],["name","山口県","JP-35","regional","JP",true,false],
["name","山口県旗","JP-35","regional","JP",true,false],["name","山形県","JP-06","regional","JP",true,false],
["name","山形県旗","JP-06","regional","JP",true,false],["name","山梨県","JP-19","regional","JP",true,false],
["name","山梨県旗","JP-19","regional","JP",true,false],["name","岐阜県","JP-21","regional","JP",true,false],
["name","岐阜県旗","JP-21","regional","JP",true,false],["name","岡山県","JP-33","regional","JP",true,false],
["name","岡山県旗","JP-33","regional","JP",true,false],["name","岩手県","JP-03","regional","JP",true,false],
["name","岩手県旗","JP-03","regional","JP",true,false],["name","島根県","JP-32","regional","JP",true,false],
["name","島根県旗","JP-32","regional","JP",true,false],["name","広島県","","regional","JP",true,false],["name","広島県旗","","regional","JP",true,false],
["name","徳島県","JP-36","regional","JP",true,false],["name","徳島県旗","JP-36","regional","JP",true,false],["name","愛媛県","JP-38","regional","JP",true,false],
["name","愛媛県旗","JP-38","regional","JP",true,false],["name","愛知県","JP-23","regional","JP",true,false],
["name","愛知県旗","JP-23","regional","JP",true,false],["name","新潟県","JP-15","regional","JP",true,false],
["name","新潟県旗","JP-15","regional","JP",true,false],["name","東京都","JP-13","regional","JP",true,false],
["name","東京都旗","JP-13","regional","JP",true,false],["name","栃木県","JP-09","regional","JP",true,false],
["name","栃木県旗","JP-09","regional","JP",true,false],["name","沖縄県","JP-47","regional","JP",true,false],
["name","沖縄県旗","JP-47","regional","JP",true,false],["name","滋賀県","JP-25","regional","JP",true,false],
["name","滋賀県旗","JP-25","regional","JP",true,false],["name","熊本県","JP-43","regional","JP",true,false],
["name","熊本県旗","JP-43","regional","JP",true,false],["name","石川県","JP-17","regional","JP",true,false],
["name","石川県旗","JP-17","regional","JP",true,false],["name","神奈川県","JP-14","regional","JP",true,false],
["name","神奈川県旗","JP-14","regional","JP",true,false],["name","福井県","JP-18","regional","JP",true,false],
["name","福井県旗","JP-18","regional","JP",true,false],["name","福岡県","JP-40","regional","JP",true,false],
["name","福岡県旗","JP-40","regional","JP",true,false],["name","福島県","JP-07","regional","JP",true,false],
["name","福島県旗","JP-07","regional","JP",true,false],["name","秋田県","JP-05","regional","JP",true,false],
["name","秋田県旗","JP-05","regional","JP",true,false],["name","群馬県","JP-10","regional","JP",true,false],
["name","群馬県旗","JP-10","regional","JP",true,false],["name","茨城県","JP-08","regional","JP",true,false],
["name","茨城県旗","JP-08","regional","JP",true,false],["name","長崎県","JP-42","regional","JP",true,false],
["name","長崎県旗","JP-42","regional","JP",true,false],["name","長野県","JP-20","regional","JP",true,false],
["name","長野県旗","JP-20","regional","JP",true,false],["name","青森県","JP-02","regional","JP",true,false],
["name","青森県旗","JP-02","regional","JP",true,false],["name","静岡県","JP-22","regional","JP",true,false],
["name","静岡県旗","JP-22","regional","JP",true,false],["name","香川県","JP-37","regional","JP",true,false],
["name","香川県旗","JP-37","regional","JP",true,false],["name","高知県","JP-39","regional","JP",true,false],
["name","高知県旗","JP-39","regional","JP",true,false],["name","鳥取県","JP-31","regional","JP",true,false],
["name","鳥取県旗","JP-31","regional","JP",true,false],["name","鹿児島県","JP-46","regional","JP",true,false],
["name","鹿児島県旗","JP-46","regional","JP",true,false],["subject","Q1000","GA","national","GA",false,false],
["subject","Q1005","GM","national","GM",false,false],["subject","Q1006","GN","national","GN",false,false],
["subject","Q1007","GW","national","GW",false,false],["subject","Q1008","CI","national","CI",false,false],
["subject","Q1009","CM","national","CM",false,false],["subject","Q1011","CV","national","CV",false,false],
["subject","Q1013","LS","national","LS",false,false],["subject","Q1014","LR","national","LR",false,false],
["subject","Q1016","LY","national","LY",false,false],["subject","Q1019","MG","national","MG",false,false],
["subject","Q1020","MW","national","MW",false,false],["subject","Q1025","MR","national","MR",false,false],
["subject","Q1027","MU","national","MU",false,false],["subject","Q1028","MA","national","MA",false,false],
["subject","Q1029","MZ","national","MZ",false,false],["subject","Q1030","NA","national","NA",false,false],
["subject","Q1032","NE","national","NE",false,false],["subject","Q1033","NG","national","NG",false,false],
["subject","Q1036","UG","national","UG",false,false],["subject","Q1037","RW","national","RW",false,false],
["subject","Q1037393","JP-01","regional","JP",true,false],["subject","Q1039","ST","national","ST",false,false],
["subject","Q1041","SN","national","SN",false,false],["subject","Q1042","SC","national","SC",false,false],
["subject","Q1044","SL","national","SL",false,false],["subject","Q1045","SO","national","SO",false,false],
["subject","Q1049","SD","national","SD",false,false],["subject","Q1050","SZ","national","SZ",false,false],
["subject","Q1065","Q172446","governmental","",false,false],["subject","Q1093","NL-LI","regional","NL",true,false],
["subject","Q1095","BE-VLI","regional","BE",true,false],["subject","Q1101","NL-NB","regional","NL",true,false],
["subject","Q1113","BE-VWV","regional","BE",true,false],["subject","Q1114","BE-VOV","regional","BE",true,false],
["subject","Q1116","BE-VAN","regional","BE",true,false],["subject","Q1118","BE-VBR","regional","BE",true,false],
["subject","Q11218","Q5456897","military","US",true,false],["subject","Q1122","BE-WBR","regional","BE",true,false],
["subject","Q11220","","military","US",true,false],["subject","Q11223","Q5456894","military","US",true,false],
["subject","Q11224","Q5456895","military","US",true,false],["subject","Q1125","BE-WNA","regional","BE",true,false],
["subject","Q1126","BE-WLX","regional","BE",true,false],["subject","Q1127","BE-WLG","regional","BE",true,false],
["subject","Q1129","BE-WHT","regional","BE",true,false],["subject","Q114","KE","national","KE",false,false],
["subject","Q115","ET","national","ET",false,false],["subject","Q1162859","","advertising","",false,false],
["subject","Q1166","US-MI","regional","US",true,false],["subject","Q117","GH","national","GH",false,false],
["subject","Q11703","VI","national","VI",false,false],["subject","Q1183","PR","national","PR",false,false],
["subject","Q1194","DE-SH","regional","DE",true,false],["subject","Q1196","DE-MV","regional","DE",true,false],
["subject","Q1197","DE-NI","regional","DE",true,false],["subject","Q1198","DE-NW","regional","DE",true,false],
["subject","Q1200","DE-RP","regional","DE",true,false],["subject","Q1201","DE-SL","regional","DE",true,false],
["subject","Q1202","DE-SN","regional","DE",true,false],["subject","Q1204","US-IL","regional","US",true,false],
["subject","Q1205","DE-TH","regional","DE",true,false],["subject","Q1206","DE-ST","regional","DE",true,false],
["subject","Q12060728","Q1285625","indigenous","AU",true,false],["subject","Q1207","US-ND","regional","US",true,false],
["subject","Q120730","JP-26","regional","JP",true,false],["subject","Q1208","DE-BB","regional","DE",true,false],
["subject","Q1211","US-SD","regional","US",true,false],["subject","Q1212","US-MT","regional","US",true,false],
["subject","Q12130","FR-BRE","regional","FR",true,false],["subject","Q1214","US-WY","regional","US",true,false],
["subject","Q1221","US-ID","regional","US",true,false],["subject","Q1223","US-WA","regional","US",true,false],
["subject","Q1227","US-NV","regional","US",true,false],["subject","Q122723","JP-27","regional","JP",true,false],
["subject","Q123258","JP-40","regional","JP",true,false],["subject","Q123376","JP-38","regional","JP",true,false],
["subject","Q1246","XK","national","XK",false,false],["subject","Q125863","JP-06","regional","JP",true,false],
["subject","Q1261","US-CO","regional","US",true,false],["subject","Q127264","JP-35","regional","JP",true,false],
["subject","Q127513","JP-14","regional","JP",true,false],["subject","Q127877","JP-20","regional","JP",true,false],
["subject","Q128186","JP-11","regional","JP",true,false],["subject","Q128196","JP-24","regional","JP",true,false],
["subject","Q129499","JP-10","regional","JP",true,false],["subject","Q1297","Q1402799","municipal","US",true,false],
["subject","Q130290","JP-28","regional","JP",true,false],["subject","Q130300","JP-45","regional","JP",true,false],
["subject","Q130308","JP-43","regional","JP",true,false],["subject","Q131277","JP-21","regional","JP",true,false],
["subject","Q131281","JP-17","regional","JP",true,false],["subject","Q131287","JP-29","regional","JP",true,false],
["subject","Q131314","JP-30","regional","JP",true,false],["subject","Q131320","JP-22","regional","JP",true,false],
["subject","Q131358","JP-25","regional","JP",true,false],["subject","Q132705","JP-15","regional","JP",true,false],
["subject","Q132720","JP-19","regional","JP",true,false],["subject","Q132751","JP-32","regional","JP",true,false],
["subject","Q132929","JP-16","regional","JP",true,false],["subject","Q132936","JP-33","regional","JP",true,false],
["subject","Q13353","MS","national","MS",false,false],["subject","Q133879","JP-18","regional","JP",true,false],
["subject","Q133924","JP-44","regional","JP",true,false],["subject","Q133935","JP-31","regional","JP",true,false],
["subject","Q134093","JP-39","regional","JP",true,false],["subject","Q1370","US-VA","regional","US",true,false],
["subject","Q1371","US-WV","regional","US",true,false],["subject","Q1384","US-NY","regional","US",true,false],
["subject","Q1387","US-RI","regional","US",true,false],["subject","Q1391","US-MD","regional","US",true,false],
["subject","Q13917","FR-IDF","regional","FR",true,false],["subject","Q1393","US-DE","regional","US",true,false],
["subject","Q13947","FR-CVL","regional","FR",true,false],["subject","Q1397","US-OH","regional","US",true,false],
["subject","Q1400","US-PA","regional","US",true,false],["subject","Q1408","US-NJ","regional","US",true,false],
["subject","Q1410","GI","national","GI",false,false],["subject","Q14112","FR-COR","regional","FR",true,false],
["subject","Q1415","US-IN","regional","US",true,false],["subject","Q142","FR","national","FR",false,false],
["subject","Q1428","US-GA","regional","US",true,false],["subject","Q143","Q2742210","cultural","",false,false],
["subject","Q1439","US-TX","regional","US",true,false],["subject","Q145","GB","national","GB",false,false],
["subject","Q1454","US-NC","regional","US",true,false],["subject","Q1456","US-SC","regional","US",true,false],
["subject","Q14708404","Q5456858","indigenous","US",true,false],["subject","Q14773","MO","national","MO",false,false],
["subject","Q148","CN","national","CN",false,false],["subject","Q1490","JP-13","regional","JP",true,false],
["subject","Q1494","US-MS","regional","US",true,false],["subject","Q1509","US-TN","regional","US",true,false],
["subject","Q15104","FR-PAC","regional","FR",true,false],["subject","Q15180","","national","SU",false,false],
["subject","Q1522","US-NM","regional","US",true,false],["subject","Q15220388","","organisation","CA US",true,false],
["subject","Q1527","US-MN","regional","US",true,false],["subject","Q1537","US-WI","regional","US",true,false],
["subject","Q1546","US-IA","regional","US",true,false],["subject","Q155","BR","national","BR",false,false],
["subject","Q1553","US-NE","regional","US",true,false],["subject","Q1558","US-KS","regional","US",true,false],
["subject","Q15701","JP-46","regional","JP",true,false],["subject","Q1581","US-MO","regional","US",true,false],
["subject","Q1588","US-LA","regional","US",true,false],["subject","Q159","RU","national","RU",false,false],
["subject","Q159583","","religious","",false,false],["subject","Q16","CA","national","CA",false,false],
["subject","Q1603","US-KY","regional","US",true,false],["subject","Q160420","JP-41","regional","JP",true,false],
["subject","Q160734","JP-36","regional","JP",true,false],["subject","Q1612","US-AR","regional","US",true,false],
["subject","Q161454","JP-37","regional","JP",true,false],["subject","Q1649","US-OK","regional","US",true,false],
["subject","Q16551","US-VT","regional","US",true,false],["subject","Q165862","Q2914899","military","GB",true,false],
["subject","Q16635","GU","national","GU",false,false],["subject","Q16641","AS","national","AS",false,false],
["subject","Q16644","MP","national","MP",false,false],["subject","Q169376","JP-42","regional","JP",true,false],
["subject","Q16994","FR-PDL","regional","FR",true,false],["subject","Q17","JP","national","JP",false,false],
["subject","Q17012","","regional","FR",true,false],["subject","Q17054","FR-MQ","regional","FR",true,false],
["subject","Q17063","","regional","FR",true,false],["subject","Q17070","","regional","FR",true,false],
["subject","Q173","US-AL","regional","US",true,false],["subject","Q176","CA-QC","regional","CA",true,false],
["subject","Q17625913","","cultural","",false,false],["subject","Q1772052","","military","US",true,false],
["subject","Q1783171","Q20020313","national","",false,false],["subject","Q180573","","national","VN",false,false],
["subject","Q18221","TC","national","TC",false,false],["subject","Q183","DE","national","DE",false,false],
["subject","Q18338206","FR-ARA","regional","FR",true,false],["subject","Q184","BY","national","BY",false,false],
["subject","Q18578267","FR-BFC","regional","FR",true,false],["subject","Q18677767","FR-HDF","regional","FR",true,false],
["subject","Q18677875","FR-NOR","regional","FR",true,false],["subject","Q18677983","","regional","FR",true,false],
["subject","Q18678082","FR-NAQ","regional","FR",true,false],["subject","Q18678265","FR-OCC","regional","FR",true,false],
["subject","Q189","IS","national","IS",false,false],["subject","Q189125","Q47013273","cultural","",false,false],
["subject","Q1904","CA-ON","regional","CA",true,false],["subject","Q191","EE","national","EE",false,false],
["subject","Q192184","","national","SH",false,false],["subject","Q1948","CA-MB","regional","CA",true,false],
["subject","Q1951","CA-AB","regional","CA",true,false],["subject","Q1952","CA-NS","regional","CA",true,false],
["subject","Q1965","CA-NB","regional","CA",true,false],["subject","Q1973","CA-BC","regional","CA",true,false],
["subject","Q1978","CA-PE","regional","CA",true,false],["subject","Q1989","CA-SK","regional","CA",true,false],
["subject","Q20","NO","national","NO",false,false],["subject","Q2003","CA-NL","regional","CA",true,false],
["subject","Q2007","CA-NT","regional","CA",true,false],["subject","Q2009","CA-YT","regional","CA",true,false],
["subject","Q2023","CA-NU","regional","CA",true,false],["subject","Q21","GB-ENG","national","GB",false,false],
["subject","Q211","LV","national","LV",false,false],["subject","Q212","UA","national","UA",false,false],
["subject","Q21203","AW","national","AW",false,false],["subject","Q213","CZ","national","CZ",false,false],
["subject","Q214","SK","national","SK",false,false],["subject","Q215","SI","national","SI",false,false],
["subject","Q2166873","","organisation","GB",true,false],["subject","Q217","MD","national","MD",false,false],
["subject","Q218","RO","national","RO",false,false],["subject","Q219","BG","national","BG",false,false],
["subject","Q219060","PS","national","PS",false,false],["subject","Q22","GB-SCT","national","GB",false,false],
["subject","Q220982","","national","TA",false,false],["subject","Q221","MK","national","MK",false,false],
["subject","Q222","AL","national","AL",false,false],["subject","Q223","GL","national","GL",false,false],
["subject","Q224","HR","national","HR",false,false],["subject","Q225","BA","national","BA",false,false],
["subject","Q227","AZ","national","AZ",false,false],["subject","Q228","AD","national","AD",false,false],
["subject","Q229","CY","national","CY",false,false],["subject","Q230","GE","national","GE",false,false],
["subject","Q231","BE-WAL","regional","BE",true,false],["subject","Q232","KZ","national","KZ",false,false],
["subject","Q233","MT","national","MT",false,false],["subject","Q235","MC","national","MC",false,false],
["subject","Q236","ME","national","ME",false,false],["subject","Q23635","BM","national","BM",false,false],
["subject","Q23681","Q207518","national","",false,false],["subject","Q237","VA","national","VA",false,false],
["subject","Q238","SM","national","SM",false,false],["subject","Q240","BE-BRU","regional","BE",true,false],
["subject","Q241","CU","national","CU",false,false],["subject","Q242","BZ","national","BZ",false,false],
["subject","Q244","BB","national","BB",false,false],["subject","Q24879","DE-HB","regional","DE",true,false],
["subject","Q25","GB-WLS","national","GB",false,false],["subject","Q252","ID","national","ID",false,false],
["subject","Q25227","","national","AN",false,false],["subject","Q25228","AI","national","AI",false,false],
["subject","Q25230","GG","national","GG",false,false],["subject","Q25305","VG","national","VG",false,false],
["subject","Q258","ZA","national","ZA",false,false],["subject","Q26","","national","GB",false,false],
["subject","Q262","DZ","national","DZ",false,false],["subject","Q26253","Q241781","national","",false,false],
["subject","Q26273","SX","national","SX",false,false],["subject","Q265","UZ","national","UZ",false,false],
["subject","Q2680952","Q1856088","municipal","NL",true,false],["subject","Q26988","CK","national","CK",false,false],
["subject","Q27","IE","national","IE",false,false],["subject","Q28","HU","national","HU",false,false],
["subject","Q282739","","cultural","",false,false],["subject","Q29","ES","national","ES",false,false],
["subject","Q298","CL","national","CL",false,false],["subject","Q30","US","national","US",false,false],
["subject","Q30747910","","national","AF",false,false],["subject","Q31","BE","national","BE",false,false],
["subject","Q31057","NF","national","NF",false,false],["subject","Q31063","CX","national","CX",false,false],
["subject","Q32","LU","national","LU",false,false],["subject","Q3206","AU-WA","regional","AU",true,false],
["subject","Q3224","AU-NSW","regional","AU",true,false],["subject","Q3235","AU-NT","regional","AU",true,false],
["subject","Q3258","AU-ACT","regional","AU",true,false],["subject","Q33","FI","national","FI",false,false],
["subject","Q3336808","Q114643306","indigenous","US",true,false],["subject","Q334","SG","national","SG",false,false],
["subject","Q34","SE","national","SE",false,false],["subject","Q34020","NU","national","NU",false,false],
["subject","Q34366","AU-TAS","regional","AU",true,false],["subject","Q345","","religious","",false,false],
["subject","Q347","LI","national","LI",false,false],["subject","Q35","DK","national","DK",false,false],
["subject","Q35086","GS","national","GS",false,false],["subject","Q35672","PN","national","PN",false,false],
["subject","Q35715","AU-SA","regional","AU",true,false],["subject","Q36","PL","national","PL",false,false],
["subject","Q36004","","national","CC",false,false],["subject","Q36074","AU-QLD","regional","AU",true,false],
["subject","Q36600","Q17493086","municipal","NL",true,false],["subject","Q36687","AU-VIC","regional","AU",true,false],
["subject","Q36823","TK","national","TK",false,false],["subject","Q37","LT","national","LT",false,false],
["subject","Q3769","","regional","FR",true,false],["subject","Q379636","","indigenous","AU",true,false],
["subject","Q38","IT","national","IT",false,false],["subject","Q38076","","advertising","",false,false],
["subject","Q3845","","national","",false,false],["subject","Q39","CH","national","CH",false,false],
["subject","Q3908","ES-GA","regional","ES",true,false],["subject","Q3934","ES-AS","regional","ES",true,false],
["subject","Q3946","ES-CB","regional","ES",true,false],["subject","Q398","BH","national","BH",false,false],
["subject","Q399","AM","national","AM",false,false],["subject","Q3995","ES-PV","regional","ES",true,false],
["subject","Q40","AT","national","AT",false,false],["subject","Q4018","ES-NC","regional","ES",true,false],
["subject","Q403","RS","national","RS",false,false],["subject","Q4040","ES-AR","regional","ES",true,false],
["subject","Q408","AU","national","AU",false,false],["subject","Q41","GR","national","GR",false,false],
["subject","Q414","AR","national","AR",false,false],["subject","Q419","PE","national","PE",false,false],
["subject","Q423","KP","national","KP",false,false],["subject","Q424","KH","national","KH",false,false],
["subject","Q43","TR","national","TR",false,false],["subject","Q43448","IO","national","IO",false,false],
["subject","Q44843","JP-09","regional","JP",true,false],["subject","Q45","PT","national","PT",false,false],
["subject","Q458","EU","governmental","EU",false,false],["subject","Q46","EU","cultural","",true,false],
["subject","Q4628","FO","national","FO",false,false],["subject","Q47134","Q369618","national","",false,false],
["subject","Q47896","JP-04","regional","JP",true,false],["subject","Q48326","JP-03","regional","JP",true,false],
["subject","Q5043","","religious","",false,false],["subject","Q51","","regional","AQ",false,false],
["subject","Q5103726","Q114642869","indigenous","US",true,false],["subject","Q51406","","cultural","",false,false],
["subject","Q55","NL","national","NL",false,false],["subject","Q55088961","Q94652289","military","US",true,false],
["subject","Q5602556","","organisation","",false,false],["subject","Q5646230","","advertising","",false,false],
["subject","Q5689","AX","national","AX",false,false],["subject","Q5705","ES-CT","regional","ES",true,false],
["subject","Q5720","ES-VC","regional","ES",true,false],["subject","Q5727","ES-RI","regional","ES",true,false],
["subject","Q5739","ES-CL","regional","ES",true,false],["subject","Q574","TL","national","TL",false,false],
["subject","Q5748","ES-CM","regional","ES",true,false],["subject","Q5756","ES-MD","regional","ES",true,false],
["subject","Q5765","ES-IB","regional","ES",true,false],["subject","Q5772","ES-MC","regional","ES",true,false],
["subject","Q5777","ES-EX","regional","ES",true,false],["subject","Q5783","ES-AN","regional","ES",true,false],
["subject","Q5785","KY","national","KY",false,false],["subject","Q5813","ES-CN","regional","ES",true,false],
["subject","Q5823","ES-CE","regional","ES",true,false],["subject","Q5831","ES-ML","regional","ES",true,false],
["subject","Q5890701","","advertising","",false,false],["subject","Q598884","","advertising","",false,false],
["subject","Q60","Q1414813","municipal","US",true,false],["subject","Q61","US-DC","regional","US",true,false],
["subject","Q615914","Q3039088","regional","CA",true,false],["subject","Q617375","","regional","JP",true,false],
["subject","Q64","DE-BE","regional","DE",true,false],["subject","Q657","TD","national","TD",false,false],
["subject","Q664","NZ","national","NZ",false,false],["subject","Q668","IN","national","IN",false,false],
["subject","Q672","TV","national","TV",false,false],["subject","Q678","TO","national","TO",false,false],
["subject","Q683","WS","national","WS",false,false],["subject","Q685","SB","national","SB",false,false],
["subject","Q686","VU","national","VU",false,false],["subject","Q6877935","","regional","DE",true,false],
["subject","Q691","PG","national","PG",false,false],["subject","Q694","NL-ZH","regional","NL",true,false],
["subject","Q6940348","","indigenous","US",true,false],["subject","Q695","PW","national","PW",false,false],
["subject","Q697","NR","national","NR",false,false],["subject","Q6974069","Q1463762","organisation","",false,false],
["subject","Q701","NL-NH","regional","NL",true,false],["subject","Q702","FM","national","FM",false,false],
["subject","Q705","NL-ZE","regional","NL",true,false],["subject","Q707","NL-FL","regional","NL",true,false],
["subject","Q709","MH","national","MH",false,false],["subject","Q710","KI","national","KI",false,false],
["subject","Q711","MN","national","MN",false,false],["subject","Q712","FJ","national","FJ",false,false],
["subject","Q71699","JP-02","regional","JP",true,false],["subject","Q717","VE","national","VE",false,false],
["subject","Q71707","JP-07","regional","JP",true,false],["subject","Q7178","","organisation","",false,false],
["subject","Q7184","Q459788","military","",false,false],["subject","Q724","US-ME","regional","US",true,false],
["subject","Q730","SR","national","SR",false,false],["subject","Q733","PY","national","PY",false,false],
["subject","Q734","GY","national","GY",false,false],["subject","Q736","EC","national","EC",false,false],
["subject","Q739","CO","national","CO",false,false],["subject","Q7449528","","indigenous","US",true,false],
["subject","Q7449545","","indigenous","US",true,false],["subject","Q746054","","indigenous","",false,false],
["subject","Q748","Q1130142","religious","",false,false],["subject","Q750","BO","national","BO",false,false],
["subject","Q750947","","indigenous","US",true,false],["subject","Q752","NL-GR","regional","NL",true,false],
["subject","Q754","TT","national","TT",false,false],["subject","Q7568395","Q111718036","cultural","",false,false],
["subject","Q757","VC","national","VC",false,false],["subject","Q759","US-NH","regional","US",true,false],
["subject","Q760","LC","national","LC",false,false],["subject","Q763","KN","national","KN",false,false],
["subject","Q766","JM","national","JM",false,false],["subject","Q766445","JP-47","regional","JP",true,false],
["subject","Q769","GD","national","GD",false,false],["subject","Q77","UY","national","UY",false,false],
["subject","Q770","NL-FR","regional","NL",true,false],["subject","Q771","US-MA","regional","US",true,false],
["subject","Q772","NL-DR","regional","NL",true,false],["subject","Q773","NL-OV","regional","NL",true,false],
["subject","Q774","GT","national","GT",false,false],["subject","Q775","NL-GE","regional","NL",true,false],
["subject","Q776","NL-UT","regional","NL",true,false],["subject","Q7768","Q783490","governmental","",false,false],
["subject","Q778","BS","national","BS",false,false],["subject","Q779","US-CT","regional","US",true,false],
["subject","Q7808426","","indigenous","NZ",true,false],["subject","Q781","AG","national","AG",false,false],
["subject","Q782","US-HI","regional","US",true,false],["subject","Q783","HN","national","HN",false,false],
["subject","Q7837537","","organisation","US",true,false],["subject","Q784","DM","national","DM",false,false],
["subject","Q785","JE","national","JE",false,false],["subject","Q786","DO","national","DO",false,false],
["subject","Q7893618","","indigenous","NZ",true,false],["subject","Q79","EG","national","EG",false,false],
["subject","Q790","HT","national","HT",false,false],["subject","Q792","SV","national","SV",false,false],
["subject","Q794","IR","national","IR",false,false],["subject","Q796","IQ","national","IQ",false,false],
["subject","Q797","US-AK","regional","US",true,false],["subject","Q800","CR","national","CR",false,false],
["subject","Q80011","JP-12","regional","JP",true,false],["subject","Q801","IL","national","IL",false,false],
["subject","Q804","PA","national","PA",false,false],["subject","Q80434","JP-23","regional","JP",true,false],
["subject","Q805","YE","national","YE",false,false],["subject","Q806550","Q74484535","regional","PH",true,false],
["subject","Q810","JO","national","JO",false,false],["subject","Q811","NI","national","NI",false,false],
["subject","Q812","US-FL","regional","US",true,false],["subject","Q813","KG","national","KG",false,false],
["subject","Q816","US-AZ","regional","US",true,false],["subject","Q817","KW","national","KW",false,false],
["subject","Q81863","JP-05","regional","JP",true,false],["subject","Q819","LA","national","LA",false,false],
["subject","Q81931","","military","US",true,false],["subject","Q822","LB","national","LB",false,false],
["subject","Q824","US-OR","regional","US",true,false],["subject","Q826","MV","national","MV",false,false],
["subject","Q829","US-UT","regional","US",true,false],["subject","Q83273","JP-08","regional","JP",true,false],
["subject","Q833","MY","national","MY",false,false],["subject","Q836","MM","national","MM",false,false],
["subject","Q837","NP","national","NP",false,false],["subject","Q842","OM","national","OM",false,false],
["subject","Q843","PK","national","PK",false,false],["subject","Q846","QA","national","QA",false,false],
["subject","Q851","SA","national","SA",false,false],["subject","Q854","LK","national","LK",false,false],
["subject","Q858","SY","national","SY",false,false],["subject","Q863","TJ","national","TJ",false,false],
["subject","Q8646","HK","national","HK",false,false],["subject","Q865","TW","national","TW",false,false],
["subject","Q869","TH","national","TH",false,false],["subject","Q874","TM","national","TM",false,false],
["subject","Q878","AE","national","AE",false,false],["subject","Q881","VN","national","VN",false,false],
["subject","Q884","KR","national","KR",false,false],["subject","Q889","","national","AF",false,false],
["subject","Q902","BD","national","BD",false,false],["subject","Q912","ML","national","ML",false,false],
["subject","Q916","AO","national","AO",false,false],["subject","Q917","BT","national","BT",false,false],
["subject","Q921","BN","national","BN",false,false],["subject","Q9212","Q5456898","military","US",true,false],
["subject","Q924","TZ","national","TZ",false,false],["subject","Q928","PH","national","PH",false,false],
["subject","Q929","CF","national","CF",false,false],["subject","Q9337","BE-VLG","regional","BE",true,false],
["subject","Q945","TG","national","TG",false,false],["subject","Q948","TN","national","TN",false,false],
["subject","Q953","ZM","national","ZM",false,false],["subject","Q954","ZW","national","ZW",false,false],
["subject","Q958","SS","national","SS",false,false],["subject","Q96","MX","national","MX",false,false],
["subject","Q962","BJ","national","BJ",false,false],["subject","Q963","BW","national","BW",false,false],
["subject","Q9648","FK","national","FK",false,false],["subject","Q965","BF","national","BF",false,false],
["subject","Q967","BI","national","BI",false,false],["subject","Q9676","IM","national","IM",false,false],
["subject","Q970","KM","national","KM",false,false],["subject","Q971","CG","national","CG",false,false],
["subject","Q974","CD","national","CD",false,false],["subject","Q977","DJ","national","DJ",false,false],
["subject","Q980","DE-BY","regional","DE",true,false],["subject","Q983","GQ","national","GQ",false,false],
["subject","Q9832","Q2728883","municipal","NL",true,false],["subject","Q985","DE-BW","regional","DE",true,false],
["subject","Q986","ER","national","ER",false,false],["subject","Q9899","Q1426379","municipal","NL",true,false],
["subject","Q99","US-CA","regional","US",true,false]]'
-- </flags>
  ) AS r
), gone AS (
  DELETE FROM flag_names f WHERE NOT EXISTS (
    SELECT 1 FROM listed l WHERE (l.what, l.name, l.key, l.kind, l.places, l.scoped, l.alias)
                               = (f.what, f.name, f.key, f.kind, f.places, f.scoped, f.alias))
)
INSERT INTO flag_names SELECT * FROM listed ON CONFLICT DO NOTHING;

-- The parts of a tag with several values, without the spaces around them. An empty
-- one between two others stays, so that lists of a pole's flags line up.
CREATE OR REPLACE FUNCTION osm_list(value text) RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT array_agg(trim(word) ORDER BY n)
  FROM regexp_split_to_table(NULLIF(regexp_replace(value, '[;\s]+$', ''), ''), ';') WITH ORDINALITY AS w(word, n)
$$;

-- The flags a pole flies, as keys of the pictures under /tiles/objects/flags: up
-- to three, the topmost first, parted by semicolons, or NULL. A wrong flag is worse
-- than none: only the first of the flag's id, its name, whose it is and `country`
-- that is there is read. All but the id must fit the kind of flag in `flag:type`
-- and leave one flag alone. A name that belongs to one country counts only with that
-- `country`, and another name for a flag only with a type. Lists as long as that of
-- the flags are read by place; of others a country counts only if it is the only one. `country` alone is the
-- national flag. Where a pole stands is never asked.
CREATE OR REPLACE FUNCTION pole_flags(tags jsonb) RETURNS text
LANGUAGE plpgsql STABLE STRICT PARALLEL SAFE SET plan_cache_mode = force_generic_plan AS $$
DECLARE
  is_id CONSTANT text := '^Q[1-9][0-9]*$';
  denied text[] := '{}';
  -- Words for the same kind.
  kinds CONSTANT text[] := ARRAY(SELECT CASE
      WHEN k IN ('state', 'province', 'provincial') THEN 'regional'
      WHEN k IN ('city', 'municipality') THEN 'municipal' ELSE k END
    FROM unnest(osm_list(lower(tags->>'flag:type'))) WITH ORDINALITY AS u(k, n) ORDER BY n);
  codes CONSTANT text[] := ARRAY(SELECT upper(c) FROM unnest(osm_list(tags->>'country')) WITH ORDINALITY AS u(c, n) ORDER BY n);
  said text;
  words text[];
  flown text;
BEGIN
  IF NOT tags ?| ARRAY['flag:wikidata', 'flag:name', 'subject:wikidata', 'subject', 'country'] THEN RETURN NULL; END IF;
  IF tags ? 'not:flag:wikidata' THEN
    denied := ARRAY(SELECT key FROM flag_names WHERE what = 'flag' AND name = ANY (osm_list(tags->>'not:flag:wikidata')));
  END IF;
  words := ARRAY(SELECT w FROM unnest(osm_list(tags->>'flag:wikidata')) WITH ORDINALITY AS u(w, n) WHERE w ~ is_id ORDER BY n);
  IF words <> '{}' THEN
    said := 'flag';
  ELSIF osm_list(tags->>'flag:name') IS NOT NULL THEN
    said := 'name';
    words := osm_list(tags->>'flag:name');
  ELSIF osm_list(tags->>'subject:wikidata') IS NOT NULL THEN
    said := 'subject';
    words := osm_list(tags->>'subject:wikidata');
  ELSIF osm_list(tags->>'subject') IS NOT NULL THEN
    said := 'name';
    words := osm_list(tags->>'subject');
  ELSE
    said := 'code';
    words := codes;
  END IF;
  -- One lookup a word, by the key: a join would hash the whole table for every pole.
  SELECT string_agg(key, ';' ORDER BY nth) INTO flown FROM (
    SELECT key, min(n) AS nth FROM (
      SELECT n, (
        -- One that may be meant, but lacks its country or type, stands in the way of the others.
        SELECT CASE WHEN count(DISTINCT m.key) = 1 THEN min(m.key) END FROM (
          SELECT CASE WHEN said = 'name' AND (f.scoped AND (cardinality(own) <> 1 OR f.places = '') OR f.alias AND kinds = '{}')
                      THEN '' ELSE f.key END AS key
          FROM flag_names f
          WHERE f.what = said AND f.name = CASE said WHEN 'name' THEN flag_word(word) ELSE word END
            AND (said = 'flag' OR CASE
              WHEN kinds = '{}' THEN said <> 'code' OR f.kind = 'national'
              WHEN cardinality(kinds) = cardinality(words) THEN f.kind = kinds[n]
              ELSE f.kind = ANY (kinds) END)
            AND (said <> 'name' OR own = '{}' OR f.places = '' OR own && string_to_array(f.places, ' '))
        ) m
      ) AS key
      FROM unnest(words) WITH ORDINALITY AS one(word, n)
      -- The countries that may be this one's.
      CROSS JOIN LATERAL (SELECT ARRAY(
        SELECT DISTINCT split_part(c, '-', 1) FROM unnest(codes) WITH ORDINALITY AS u(c, i)
        WHERE cardinality(codes) <> cardinality(words) OR i = n)) AS o(own)
    ) k
    WHERE key <> '' AND key <> ALL (denied)
    GROUP BY key ORDER BY nth LIMIT 3
  ) f;
  RETURN flown;
END
$$;

-- Small things along streets that street_furniture leaves out. Hydrants and
-- flagpoles look the same from every side; a post box and a bike dock face the
-- nearest road unless OSM gives a direction. Hydrants in a wall or under a lid
-- and shops that rent out bikes are left out.
--
-- Most bus shelters are only a tag of their stop. Those stand at the stop with
-- their front to the nearest road, unless the shelter itself is mapped within
-- 15 m or another stop within 8 m has it already. `direction` of a stop is where
-- its buses go, so it is not read. A stop on the road itself, or with no road
-- near, says too little about where its shelter is. One mapped as a building is
-- left to `buildings_3d`.
--
-- A sign gantry is mapped as a line from one post to the other. It is served as
-- its middle, with its `width` in metres and facing the traffic of the road it
-- spans, the fastest if there are more. One over no road is left out.
--
-- Bleachers are the box around them, `width` metres along the rows and `depth`
-- across, facing the nearest pitch or track within 30 m. Those of another shape
-- than a box, or beside nothing to look at, are left out.
DROP VIEW IF EXISTS street_objects_live;
CREATE VIEW street_objects_live AS
SELECT o.fid, o.id, o.geom, o.kind,
       COALESCE(o.direction, near.bearing) as direction, o.height, o.capacity, NULL::real as width, NULL::real as depth,
       o.colour, o.cap, o.flag
FROM (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
         id, geom,
         k.kind,
         osm_bearing(tags->>'direction') as direction,
         osm_metres(tags->>'height') as height,
         CASE WHEN tags->>'capacity' ~ '^[0-9]{1,3}$' THEN (tags->>'capacity')::int END as capacity,
         COALESCE(osm_colour(tags->>'colour'), osm_colour(tags->>'color')) as colour,
         -- The top of a hydrant tells its flow in many cities.
         CASE WHEN k.kind = 'hydrant'
              THEN COALESCE(osm_colour(tags->>'bonnet:colour'), osm_colour(tags->>'cap:colour')) END as cap,
         CASE WHEN k.kind = 'flagpole' THEN pole_flags(tags) END as flag
  FROM geo_places
  CROSS JOIN LATERAL (SELECT CASE
    WHEN tags->>'emergency' = 'fire_hydrant' THEN 'hydrant'
    WHEN tags->>'amenity' = 'post_box' THEN 'post_box'
    WHEN tags->>'amenity' = 'bicycle_rental' THEN 'bike_share'
    ELSE 'flagpole'
  END) k(kind)
  WHERE geom_type = 'point'
    AND (tags->>'emergency' = 'fire_hydrant' OR tags->>'amenity' IN ('post_box', 'bicycle_rental')
         OR tags->>'man_made' = 'flagpole')
    AND COALESCE(tags->>'fire_hydrant:type', 'pillar') = 'pillar'
    AND COALESCE(tags->>'post_box:type', 'pillar') <> 'wall'
    AND NOT (tags->>'amenity' = 'bicycle_rental'
             AND (tags ? 'shop' OR COALESCE(tags->>'bicycle_rental', 'docking_station') <> 'docking_station'))
    AND COALESCE(tags->>'indoor', 'no') = 'no'
    AND COALESCE(tags->>'location', '') NOT IN ('indoor', 'underground', 'roof', 'rooftop')
  UNION ALL
  SELECT (s.osm_id * 4 + CASE s.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid, s.id,
         CASE WHEN s.geom_type = 'point' THEN s.geom ELSE ST_PointOnSurface(s.geom) END as geom,
         'bus_shelter' as kind, NULL::real as direction, NULL::real as height, NULL::int as capacity, NULL::text as colour, NULL::text as cap, NULL::text as flag
  FROM geo_places s
  WHERE s.geom_type IN ('point', 'area')
    AND ((s.tags->>'highway' = 'bus_stop' AND s.tags->>'shelter' = 'yes')
         OR (s.tags->>'amenity' = 'shelter' AND s.tags->>'shelter_type' = 'public_transport'))
    AND COALESCE(s.tags->>'building', 'no') = 'no'
    AND COALESCE(s.tags->>'indoor', 'no') = 'no' AND COALESCE(s.tags->>'tunnel', 'no') = 'no'
    AND COALESCE(s.tags->>'layer', '0') !~ '^-'
    AND COALESCE(s.tags->>'location', '') NOT IN ('indoor', 'underground', 'roof', 'rooftop')
    AND (s.tags->>'amenity' = 'shelter' AND s.tags->>'shelter_type' = 'public_transport' OR NOT EXISTS (
      SELECT 1 FROM geo_places t
      WHERE t.geom_type IN ('point', 'area')
        AND ((t.tags->>'highway' = 'bus_stop' AND t.tags->>'shelter' = 'yes')
             OR (t.tags->>'amenity' = 'shelter' AND t.tags->>'shelter_type' = 'public_transport'))
        AND ST_DWithin(t.geom, s.geom, 15 / 111320.0 / cos(radians(ST_Y(s.centroid))))
        AND CASE WHEN t.tags->>'amenity' = 'shelter' THEN ST_DWithin(t.geom::geography, s.geom::geography, 15)
                 ELSE t.osm_id < s.osm_id AND ST_DWithin(t.geom::geography, s.geom::geography, 8) END))
) o
LEFT JOIN LATERAL (
  SELECT degrees(ST_Azimuth(m.p, m.closest))::real as bearing,
         ST_Distance(m.p, m.closest) * cos(radians(ST_Y(o.geom))) as away
  FROM geo_places r
  CROSS JOIN LATERAL (
    SELECT q.p, ST_ClosestPoint(ST_Transform(r.geom, 3857), q.p) as closest
    FROM (SELECT ST_Transform(o.geom, 3857) as p) q
  ) m
  WHERE o.kind IN ('post_box', 'bike_share', 'bus_shelter') AND o.direction IS NULL
    AND r.geom_type = 'line' AND r.tags ? 'highway'
    AND r.tags->>'highway' IN ('trunk', 'primary', 'secondary', 'tertiary', 'unclassified',
                               'residential', 'living_street', 'service', 'pedestrian', 'busway')
    AND ST_DWithin(r.geom, o.geom, 25 / 111320.0 / cos(radians(ST_Y(o.geom))))
  ORDER BY ST_Distance(m.p, m.closest), r.osm_id
  LIMIT 1
) near ON true
WHERE o.kind <> 'bus_shelter' OR near.away >= 2
UNION ALL
SELECT (g.osm_id * 4 + 1), g.id, ST_Transform(ST_SetSRID(ST_MakePoint((ST_X(e.a) + ST_X(e.b)) / 2, (ST_Y(e.a) + ST_Y(e.b)) / 2), 3857), 4326),
       'gantry',
       ((e.along + CASE WHEN sin(radians(road.ahead + 180 - e.along)) >= 0 THEN 90 ELSE 270 END)::numeric % 360)::real,
       osm_metres(g.tags->>'height'), NULL, e.width::real, NULL, NULL, NULL, NULL
FROM geo_places g
CROSS JOIN LATERAL (
  SELECT p.a, p.b, degrees(ST_Azimuth(p.a, p.b)) as along, ST_Distance(p.a, p.b) * cos(radians(ST_Y(g.centroid))) as width
  FROM (SELECT ST_StartPoint(l.line) as a, ST_EndPoint(l.line) as b FROM (SELECT ST_Transform(g.geom, 3857) as line) l) p
) e
CROSS JOIN LATERAL (
  SELECT degrees(ST_Azimuth(ST_LineInterpolatePoint(c.line, greatest(c.at - c.step, 0)),
                            ST_LineInterpolatePoint(c.line, least(c.at + c.step, 1))))
           + CASE WHEN r.tags->>'oneway' = '-1' THEN 180 ELSE 0 END as ahead
  FROM geo_places r
  CROSS JOIN LATERAL (SELECT ST_Transform(r.geom, 3857) as line) t
  CROSS JOIN LATERAL (
    SELECT t.line, 1 / greatest(ST_Length(t.line), 1) as step,
           ST_LineLocatePoint(t.line, ST_ClosestPoint(t.line, ST_Transform(g.centroid, 3857))) as at
  ) c
  WHERE r.geom_type = 'line' AND GeometryType(r.geom) = 'LINESTRING' AND ST_Intersects(r.geom, g.geom)
    AND r.tags->>'highway' IN ('motorway', 'motorway_link', 'trunk', 'trunk_link', 'primary', 'primary_link',
                               'secondary', 'secondary_link', 'tertiary', 'unclassified', 'busway')
  ORDER BY array_position(ARRAY['motorway', 'trunk', 'motorway_link', 'trunk_link', 'primary'], r.tags->>'highway'), r.osm_id
  LIMIT 1
) road
WHERE g.geom_type = 'line' AND GeometryType(g.geom) = 'LINESTRING' AND g.tags->>'man_made' = 'gantry'
  AND COALESCE(g.tags->>'layer', '0') !~ '^-' AND COALESCE(g.tags->>'indoor', 'no') = 'no'
  AND e.width BETWEEN 4 AND 70
UNION ALL
SELECT (b.osm_id * 4 + CASE b.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END), b.id, ST_Transform(ST_Centroid(s.box), 4326),
       'bleachers',
       ((s.along + CASE WHEN sin(radians(pitch.bearing - s.along)) >= 0 THEN 90 ELSE 270 END)::numeric % 360)::real,
       osm_metres(b.tags->>'height'), NULL, s.width::real, s.depth::real, NULL, NULL, NULL
FROM geo_places b
CROSS JOIN LATERAL (
  SELECT o.box, greatest(o.a, o.b) * o.k as width, least(o.a, o.b) * o.k as depth,
         CASE WHEN o.a >= o.b THEN degrees(ST_Azimuth(o.p1, o.p2)) ELSE degrees(ST_Azimuth(o.p2, o.p3)) END as along
  FROM (
    SELECT e.box, cos(radians(ST_Y(b.centroid))) as k, c.p1, c.p2, c.p3,
           ST_Distance(c.p1, c.p2) as a, ST_Distance(c.p2, c.p3) as b
    FROM (SELECT ST_OrientedEnvelope(ST_Transform(b.geom, 3857)) as box) e
    CROSS JOIN LATERAL (
      SELECT ST_PointN(ST_ExteriorRing(e.box), 1) as p1, ST_PointN(ST_ExteriorRing(e.box), 2) as p2,
             ST_PointN(ST_ExteriorRing(e.box), 3) as p3
      WHERE GeometryType(e.box) = 'POLYGON'
    ) c
  ) o
) s
CROSS JOIN LATERAL (
  SELECT degrees(ST_Azimuth(ST_Centroid(s.box), ST_ClosestPoint(ST_Transform(p.geom, 3857), ST_Centroid(s.box)))) as bearing
  FROM geo_places p
  WHERE p.geom_type = 'area' AND p.tags->>'leisure' IN ('pitch', 'track')
    AND ST_DWithin(p.geom, b.geom, 30 / 111320.0 / cos(radians(ST_Y(b.centroid))))
    AND NOT ST_Contains(p.geom, b.centroid)
  ORDER BY ST_Distance(p.geom, b.centroid), p.osm_id
  LIMIT 1
) pitch
WHERE b.geom_type = 'area' AND b.tags->>'leisure' = 'bleachers'
  AND COALESCE(b.tags->>'building', 'no') = 'no' AND COALESCE(b.tags->>'indoor', 'no') = 'no'
  AND s.width BETWEEN 1.5 AND 120 AND s.depth BETWEEN 1 AND 25
  AND ST_Area(ST_Transform(b.geom, 3857)) > 0.8 * ST_Area(s.box);
SELECT ensure_stored_layer('street_objects', 'v4');

-- What rises above its surroundings without being mapped as a building, which
-- buildings_3d draws. Lamp posts mapped as lighting masts are no higher than
-- a house and are left out.
DROP VIEW IF EXISTS tall_structures_live;
CREATE VIEW tall_structures_live AS
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id,
       CASE WHEN geom_type = 'point' THEN geom ELSE ST_PointOnSurface(geom) END as geom,
       CASE WHEN tags->>'man_made' IN ('chimney', 'water_tower') THEN tags->>'man_made' ELSE 'mast' END as kind,
       osm_metres(tags->>'height') as height,
       CASE WHEN geom_type = 'area' THEN (2 * sqrt(ST_Area(geom::geography) / pi()))::real END as width,
       CASE
         WHEN tags->>'tower:construction' LIKE 'guyed%' THEN 'guyed'
         WHEN tags->>'tower:construction' IN ('lattice', 'monopole') THEN tags->>'tower:construction'
       END as construction
FROM geo_places
WHERE geom_type IN ('point', 'area')
  AND (tags->>'man_made' IN ('mast', 'chimney', 'water_tower', 'communications_tower')
       OR (tags->>'man_made' = 'tower' AND tags->>'tower:type' = 'communication'))
  AND COALESCE(tags->>'building', 'no') = 'no' AND NOT tags ? 'building:part'
  AND COALESCE(tags->>'tower:type', 'communication') = 'communication'
  AND COALESCE(tags->>'location', '') NOT IN ('roof', 'rooftop', 'indoor');
SELECT ensure_stored_layer('tall_structures', 'v1');

-- Substations that stand in the open, as whole outlines, and what is mapped
-- inside them. A client lays a yard out from its outline, voltage and type, so
-- the tiles do not clip it. Transformers and switches out on the poles of a
-- line are left out. `entry` is the point of the outline nearest to a service
-- road that comes within 6 m of it, where its gate is, for yards mapped as a
-- way.
DROP VIEW IF EXISTS substations_live;
CREATE VIEW substations_live AS
WITH yards AS (
  SELECT osm_id, osm_type, id, geom, geom_type, tags
  FROM geo_places
  WHERE geom_type IN ('point', 'area')
    AND tags->>'power' = 'substation'
    AND COALESCE(tags->>'building', 'no') = 'no'
    AND COALESCE(tags->>'indoor', 'no') = 'no'
    AND COALESCE(tags->>'location', '') NOT IN ('indoor', 'underground', 'roof', 'rooftop', 'kiosk')
)
SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       id, geom,
       CASE WHEN geom_type = 'area' THEN 'yard' ELSE 'cabinet' END as kind,
       CASE WHEN tags->>'substation' IN ('transmission', 'distribution', 'minor_distribution', 'switching',
                                         'industrial', 'generation', 'traction', 'converter', 'transition',
                                         'compensation')
            THEN tags->>'substation' END as type,
       CASE WHEN tags->>'voltage' ~ '^[0-9]{2,7}( *; *[0-9]{2,7})*$' THEN replace(tags->>'voltage', ' ', '') END as voltage,
       CASE WHEN tags->>'barrier' IN ('fence', 'wall') THEN tags->>'barrier' END as barrier
FROM yards
WHERE geom_type = 'area' OR tags->>'substation' = 'minor_distribution'
UNION ALL
SELECT DISTINCT ON (e.osm_type, e.osm_id)
       (e.osm_id * 4 + CASE e.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
       e.id, e.geom, e.tags->>'power' as kind, NULL::text as type,
       CASE WHEN e.tags->>'voltage' ~ '^[0-9]{2,7}( *; *[0-9]{2,7})*$' THEN replace(e.tags->>'voltage', ' ', '') END as voltage,
       NULL::text as barrier
FROM yards y
JOIN geo_places e ON e.geom && y.geom AND ST_Intersects(e.geom, y.geom)
WHERE y.geom_type = 'area'
  AND e.geom_type IN ('point', 'line')
  AND e.tags->>'power' IN ('transformer', 'portal', 'switch', 'compensator')
UNION ALL
SELECT y.osm_id * 4 + 3 as fid,
       y.id, entry.geom, 'entry' as kind, NULL::text as type, NULL::text as voltage, NULL::text as barrier
FROM yards y
CROSS JOIN LATERAL (
  SELECT ST_ClosestPoint(ST_Boundary(y.geom), r.geom) as geom
  FROM geo_places r
  WHERE r.geom_type = 'line' AND r.tags ? 'highway'
    AND r.tags->>'highway' IN ('service', 'track')
    AND ST_DWithin(r.geom, y.geom, 6 / 111320.0)
    AND ST_DWithin(r.geom, ST_Boundary(y.geom), 6 / 111320.0)
  ORDER BY ST_Distance(ST_Boundary(y.geom), r.geom), r.osm_id
  LIMIT 1
) entry
WHERE y.geom_type = 'area' AND y.osm_type = 'W';
SELECT ensure_stored_layer('substations', 'v1');

-- Materials worth a colour of their own. A fixed list, so free text does not
-- fill a tile's dictionary.
CREATE OR REPLACE FUNCTION building_material(value text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT m FROM (SELECT osm_word(value) AS m) w WHERE m IN (
    'adobe','aluminium','asphalt','asphalt_shingle','brick','bricks','brownstone','cement_block','clay','concrete',
    'copper','eternit','glass','gold','granite','grass','gravel','limestone','marble','metal','metal_sheet','mirror',
    'plaster','plastic','roof_tiles','sandstone','shingle','slate','solar_panels','steel','stone','stucco','tar_paper',
    'terracotta','thatch','tile','tiles','timber_framing','tin','vinyl','wood','zinc')
$$;

-- The whole outline of a building that the edge of a zoom 16 tile cuts, as an
-- encoded polyline with seven decimals, holes after a space each. Tiles hold
-- only their own piece of it and 64 units more, from which no client can tell
-- where its ridge runs. Edges of zoom 14 and 15 tiles are edges at 16 too.
CREATE OR REPLACE FUNCTION building_cut_outline(geom geometry) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  WITH box AS (
    SELECT (ST_XMin(geom) / 360 + 0.5) * 65536 AS x0, (ST_XMax(geom) / 360 + 0.5) * 65536 AS x1,
           (0.5 - ln(tan(pi() / 4 + radians(ST_YMax(geom)) / 2)) / (2 * pi())) * 65536 AS y0,
           (0.5 - ln(tan(pi() / 4 + radians(ST_YMin(geom)) / 2)) / (2 * pi())) * 65536 AS y1
  )
  SELECT CASE
    WHEN ST_NumGeometries(geom) = 1 AND ST_NPoints(geom) <= 200
      AND ((floor(x0) <> floor(x1) AND (x1 > floor(x0) + 1 + 1/64.0 OR x0 < floor(x1) - 1/64.0))
        OR (floor(y0) <> floor(y1) AND (y1 > floor(y0) + 1 + 1/64.0 OR y0 < floor(y1) - 1/64.0)))
    THEN (SELECT string_agg(ST_AsEncodedPolyline(ST_ExteriorRing(d.geom), 7), ' ' ORDER BY d.path[1])
          FROM ST_DumpRings(ST_GeometryN(geom, 1)) d)
  END FROM box
$$;

-- What the Simple 3D Buildings scheme says of one building or part beyond the
-- fields above. All of it is NULL, so absent, on a plain building. `footprint`
-- is what is drawn of it, `outline_tags` those of the building a part belongs to.
CREATE OR REPLACE FUNCTION building_roof_fields(tags jsonb, footprint geometry, outline_tags jsonb)
RETURNS TABLE (top_height real, base_height real, roof_shape text, eaves_height real, roof_height real, roof_angle real, roof_direction smallint, roof_across boolean, roof_ring text, material text, roof_material text, part text, underground boolean)
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
SELECT
    -- The true top and foot, where they are not `render_height` and
    -- `render_min_height`: feet, decimal commas, storeys under the roof,
    -- and parts whose height only their outline says.
    CASE WHEN abs(h.top - building_render_height(tags)) > 0.05 THEN h.top END::real as top_height,
    CASE WHEN abs(h.base - building_render_min_height(tags)) > 0.05 THEN h.base END::real as base_height,
    r.shape as roof_shape,
    -- A height includes the roof; storeys (`building:levels`) do not, so
    -- where only those are mapped the walls end here and the roof is on top.
    CASE WHEN r.shape IS NOT NULL AND h.stated IS NULL THEN h.storeys END::real as eaves_height,
    CASE WHEN r.shape IS NOT NULL THEN r.height END::real as roof_height,
    CASE WHEN r.shape IS NOT NULL AND r.height IS NULL
         THEN substring(tags->>'roof:angle' from '^\s*([0-9]{1,2}(?:\.[0-9]{1,3})?)')::real END as roof_angle,
    -- Down the slope; across the ridge where there is one.
    CASE WHEN r.shape IS NOT NULL THEN osm_bearing(tags->>'roof:direction') END as roof_direction,
    CASE WHEN r.shape IS NOT NULL
          AND 'across' IN (osm_word(tags->>'roof:orientation'), osm_word(tags->>'roof:direction'))
         THEN true END as roof_across,
    CASE WHEN r.shape IS NOT NULL THEN building_cut_outline(footprint) END as roof_ring,
    building_material(COALESCE(tags->>'building:material', tags->>'building:facade:material',
                               outline_tags->>'building:material')) as material,
    building_material(tags->>'roof:material') as roof_material,
    -- Parts that are not a piece of building with walls and windows.
    (SELECT p FROM (SELECT osm_word(tags->>'building:part') AS p) x
     WHERE p IN ('roof','canopy','carport','column','pillar','steps','stairs','porch','deck','balcony','chimney')) as part,
    -- By the scheme a part on a layer below zero is underground.
    CASE WHEN COALESCE(tags->>'building:part', 'no') <> 'no' AND tags->>'layer' ~ '^\s*-[1-9]'
         THEN true END as underground
FROM (
  SELECT building_roof_shape(tags->>'roof:shape') as shape,
         COALESCE(osm_metres(tags->>'roof:height'), osm_metres(tags->>'roof:levels') * 3) as height
  OFFSET 0 -- worked out once a row, not once for each use
) r
CROSS JOIN LATERAL (
  SELECT osm_metres(tags->>'height') as stated,
         osm_metres(tags->>'building:levels') * 3.66 as storeys,
         COALESCE(
           osm_metres(tags->>'height'),
           osm_metres(tags->>'building:levels') * 3.66
             + CASE WHEN osm_word(tags->>'roof:shape') = 'flat' THEN 0 ELSE COALESCE(r.height, 0) END,
           CASE osm_word(tags->>'building:part')
             WHEN 'steps' THEN 1 WHEN 'stairs' THEN 1 WHEN 'deck' THEN 1 WHEN 'porch' THEN 3.2 WHEN 'balcony' THEN 1.1
           END + COALESCE(osm_metres(tags->>'min_height'), osm_metres(tags->>'building:min_level') * 3.66, 0),
           osm_metres(outline_tags->>'height'),
           osm_metres(outline_tags->>'building:levels') * 3.66,
           5) as top,
         COALESCE(osm_metres(tags->>'min_height'), osm_metres(tags->>'building:min_level') * 3.66, 0) as base
  OFFSET 0
) h
$$;

DROP VIEW IF EXISTS buildings_3d_live;
CREATE VIEW buildings_3d_live AS
WITH shapes AS (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
         id, geom, tags
  FROM geo_places
  WHERE geom_type = 'area'
    -- A basement or a subway concourse is not something you can see from above.
    -- OpenMapTiles drops these too.
    AND COALESCE(tags->>'location', '') <> 'underground'
    AND (COALESCE(tags->>'building', 'no') <> 'no'
      OR COALESCE(tags->>'building:part', 'no') <> 'no')
),
-- How much of each outline its own parts cover.
--
-- *Which parts belong to this outline.* S3DB says a part belongs to the
-- outline it is inside, so this is containment — but not a bare
-- `ST_Contains`, because a part clipped by an import boundary or drawn a
-- fraction outside its own outline would then belong to nothing. 99% of the
-- part's area is OSM2World's threshold: generous enough for hand-drawn
-- geometry, tight enough that a row house does not adopt its neighbour's
-- parts through a shared wall.
--
-- *Whether they cover enough of it to stand in for it.* The wiki says the
-- parts should fill the outline and that a filled outline is not rendered,
-- but plenty of real buildings carry one small part — a rooftop plant room,
-- a lift overrun — on an otherwise unmodelled footprint. Dropping the outline
-- there deletes the building and leaves a box floating where its roof was.
-- So the outline goes only when the parts cover 90% of it, again OSM2World's
-- number, and otherwise it draws in full with the parts on top of it.
--
-- Not F4Map's approach, which subtracts the parts from the outline and draws
-- the remainder: an entrance node added to the part but not to the outline
-- leaves a sliver of building behind, and OSM2World dropped subtraction for
-- exactly that reason. Whole or nothing has no slivers.
--
-- The union is clipped to the outline before measuring, since parts may
-- overlap each other and a plain sum would read as covered when it is not.
--
-- Both sides read `geo_places` directly rather than sharing the `shapes` CTE
-- below, and that is load-bearing rather than repetition. A CTE referenced
-- more than once is materialised, a materialised CTE carries no indexes, and
-- without an index the planner cannot turn `&&` into an index probe — it falls
-- back to a nested loop that evaluates the spatial predicate over every pair.
-- Sharing `shapes` here planned at cost 9e14 over ~36 trillion pairs and ran
-- 40 minutes on production without writing a row before it was killed. Driven
-- off `parts` against the GIST index on `geo_places.geom` it is one scan and
-- a few hundred thousand index probes.
parts AS MATERIALIZED (
  SELECT id, geom, building_render_height(tags) as top, building_render_min_height(tags) as base
  FROM geo_places
  WHERE geom_type = 'area'
    AND COALESCE(tags->>'location', '') <> 'underground'
    AND COALESCE(tags->>'building:part', 'no') <> 'no'
),
covered AS (
  SELECT o.id as id,
         ST_Area(ST_Intersection(ST_Union(p.geom), o.geom)) as covered_area,
         ST_Area(o.geom) as outline_area
  FROM parts p
  JOIN geo_places o
    ON o.geom && p.geom
   AND o.geom_type = 'area'
   AND COALESCE(o.tags->>'location', '') <> 'underground'
   AND COALESCE(o.tags->>'building', 'no') <> 'no'
   AND COALESCE(o.tags->>'building:part', 'no') = 'no'
   -- ST_Intersection is the expensive half, so it only runs for the parts a
   -- plain containment misses.
   AND (ST_Contains(o.geom, p.geom)
        OR ST_Area(ST_Intersection(o.geom, p.geom)) >= 0.99 * ST_Area(p.geom))
  GROUP BY o.id, o.geom
),
-- The outline each part belongs to, by the same containment rule, so the
-- client can treat a part-mapped building as one building — one colour, not a
-- patchwork. The smallest containing outline wins where outlines nest.
owner AS (
  SELECT DISTINCT ON (p.id) p.id as part_id,
         (o.osm_id * 4 + CASE o.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as outline_fid,
         COALESCE(NULLIF(o.tags->>'building:use', ''), NULLIF(NULLIF(o.tags->>'building', ''), 'yes')) as outline_kind,
         o.tags as outline_tags
  FROM parts p
  JOIN geo_places o
    ON o.geom && p.geom
   AND o.geom_type = 'area'
   AND COALESCE(o.tags->>'location', '') <> 'underground'
   AND COALESCE(o.tags->>'building', 'no') <> 'no'
   AND COALESCE(o.tags->>'building:part', 'no') = 'no'
   AND (ST_Contains(o.geom, p.geom)
        OR ST_Area(ST_Intersection(o.geom, p.geom)) >= 0.99 * ST_Area(p.geom))
  ORDER BY p.id, ST_Area(o.geom)
),
-- A part standing inside a taller one that spans its whole height, a podium
-- around its tower, is hidden there anyway, but its walls lie in the taller
-- part's walls and z-fight with them. Cut the taller parts out of it. Only
-- parts that reach down at least as far, so the cut never opens a gap, and
-- only real overlaps: a shared wall drawn a little off is not one. Shrinking
-- and regrowing the remainder by ~10cm drops the slivers left along walls that
-- nearly but not quite coincide.
cut AS (
  SELECT p.id,
         ST_CollectionExtract(ST_MakeValid(ST_Buffer(ST_Buffer(
           ST_Difference(ST_MakeValid(p.geom), ST_Union(ST_MakeValid(q.geom))),
           -1e-6, 'join=mitre'), 1e-6, 'join=mitre')), 3) as geom,
         ST_Area(p.geom) as area
  FROM parts p
  JOIN geo_places q
    ON q.geom && p.geom
   AND q.id <> p.id
   AND q.geom_type = 'area'
   AND COALESCE(q.tags->>'location', '') <> 'underground'
   AND COALESCE(q.tags->>'building:part', 'no') <> 'no'
  WHERE building_render_min_height(q.tags) <= p.base
    AND building_render_height(q.tags) >= p.top
    -- Two parts spanning the same range: the later id gives way.
    AND (building_render_min_height(q.tags) < p.base OR building_render_height(q.tags) > p.top OR q.id < p.id)
    AND ST_Intersects(q.geom, p.geom)
    AND ST_Area(ST_Intersection(q.geom, p.geom)) >= 0.05 * LEAST(ST_Area(q.geom), ST_Area(p.geom))
  GROUP BY p.id, p.geom
)
SELECT s.fid, s.id, COALESCE(k.geom, s.geom) as geom,
       building_render_height(s.tags)     as render_height,
       -- NULL rather than 0 on ground-level buildings (~98% of shapes) so MVT
       -- omits the key; clients coalesce absent `render_min_height` to 0.
       NULLIF(building_render_min_height(s.tags), 0) as render_min_height,
       -- Both spellings: OSM accepts either and both are in the data. NULL
       -- rather than '' where there is none, for the same reason as `hide_3d`
       -- below — a vector tile has no null, so the key is simply absent and a
       -- client can ask `["has", "colour"]` rather than testing for an empty
       -- string it would otherwise have to know about.
       NULLIF(COALESCE(s.tags->>'building:colour', s.tags->>'building:color', ''), '') as colour,
       -- The roof, separately. OpenMapTiles has no field for this at all, which
       -- is half the reason for serving buildings ourselves.
       NULLIF(COALESCE(s.tags->>'roof:colour', s.tags->>'roof:color', ''), '')         as roof_colour,
       -- An outline its parts have replaced is the one thing that must not draw;
       -- see `covered` above for when that is and is not the case.
       --
       -- TRUE or NULL, never FALSE, which is deliberate on both counts. A vector
       -- tile has no null, so Martin drops the key entirely for the ordinary
       -- building and only the hidden outlines carry it — which is how
       -- OpenMapTiles emits `hide_3d`, so a client's `["!has", "hide_3d"]`
       -- filter works unchanged, and the flag costs nothing on the 99% of
       -- buildings that are not part-mapped.
       CASE WHEN c.covered_area >= 0.9 * c.outline_area THEN true END as hide_3d,
       -- Bounded deterministic group seed shared by every part of one building:
       -- clients only hash it (facade seed % 65536 and floor(id / 10) % 6 for
       -- unpainted pastels). Bounding to 0..599 collapses thousands of unique
       -- 64-bit ints per tile in MVT's value dictionary down to at most 600
       -- small ints while keeping uniform buckets for both expressions.
       abs((COALESCE(w.outline_fid, s.fid) / 4) % 600)::int as group_id,
       -- What the building is used for, which decides the facade a client
       -- draws on it: `building:use` where mapped, else `building` unless it
       -- says only `yes`, else a part's outline's. NULL, so absent, when unknown.
       lower(COALESCE(
         NULLIF(s.tags->>'building:use', ''),
         NULLIF(NULLIF(s.tags->>'building', ''), 'yes'),
         w.outline_kind,
         CASE WHEN s.tags->>'amenity' = 'parking' THEN 'parking' END)) as kind,
       -- What a client needs to draw Simple 3D Buildings roofs.
       f.*
FROM shapes s
LEFT JOIN covered c ON c.id = s.id
LEFT JOIN owner w ON w.part_id = s.id
LEFT JOIN cut k ON k.id = s.id
CROSS JOIN LATERAL building_roof_fields(s.tags, COALESCE(k.geom, s.geom), w.outline_tags) f
-- A bridge's abutments and piers under its deck are the deck's to draw (bridge_decks):
-- extruded from the ground their flat tops stand through it where the ground slopes.
-- Anchorages and towers, standing well above any deck, stay.
WHERE NOT (COALESCE(s.tags->>'bridge:support', '') IN ('abutment', 'pier') AND building_render_height(s.tags) < 20)
  -- A part its taller neighbours cover entirely has nothing left to draw.
  AND (k.id IS NULL OR ST_Area(k.geom) >= 0.01 * k.area);
SELECT ensure_stored_layer('buildings_3d', 'v5');

-- The page to go on from: 0 where nothing is filled, and where geo_places or the
-- small table was emptied or rewritten since.
CREATE OR REPLACE FUNCTION buildings_3d_added_next() RETURNS bigint
LANGUAGE sql STABLE AS $$
  SELECT COALESCE((SELECT (d->>'next')::bigint
    FROM (SELECT obj_description(to_regclass('buildings_3d_added'), 'pg_class')::jsonb AS d) c
    WHERE d->>'geo_places' = pg_relation_filenode(to_regclass('geo_places'))::text
      AND d->>'this' = pg_relation_filenode(to_regclass('buildings_3d_added'))::text), 0)
$$;

-- Whether an area is the outline a part belongs to, as in `owner` above.
CREATE OR REPLACE FUNCTION building_part_outline(geom_type text, tags jsonb, outline geometry, part geometry) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT geom_type = 'area'
     AND COALESCE(tags->>'location', '') <> 'underground'
     AND COALESCE(tags->>'building', 'no') <> 'no'
     AND COALESCE(tags->>'building:part', 'no') = 'no'
     AND (ST_Contains(outline, part) OR ST_Area(ST_Intersection(outline, part)) >= 0.99 * ST_Area(part))
$$;

-- The roof fields beside a layer too large to rebuild. Where the materialized
-- view from before still serves (as `buildings_3d_before`), this fills
-- `buildings_3d_added` with the buildings that have any of them, about one in
-- a hundred, and `buildings_3d` joins it by `fid`. The rows already served are
-- not touched. It reads `geo_places` in the order it lies on disk, `pages` pages
-- from page `start`, so a large import is done in short pieces with rests
-- between them (scripts/add-building-roofs.sh). A piece is kept whole or not at
-- all, running one again is harmless, and the table's comment says how far they
-- have come. A refresh of the layer builds the fields in and drops this table.
CREATE OR REPLACE FUNCTION fill_buildings_3d_added(start bigint, pages bigint) RETURNS bigint
LANGUAGE plpgsql
-- Few rows of a piece qualify, which the planner cannot tell from the tags: it
-- would read the whole layer for each piece rather than probe its index.
SET enable_hashjoin = off SET enable_mergejoin = off SET enable_seqscan = off SET jit = off
AS $$
DECLARE
  first tid := format('(%s,0)', start)::tid;
  last tid := format('(%s,0)', start + pages)::tid;
  n bigint;
BEGIN
  -- Not beside a rebuild, which drops this table, nor beside another piece.
  PERFORM pg_advisory_xact_lock(hashtext('refresh_stored_layer'), hashtext('buildings_3d'));
  IF to_regclass('buildings_3d_before') IS NULL THEN
    RAISE EXCEPTION 'buildings_3d is a table already: refresh_stored_layer builds the roof fields in';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                 WHERE i.indrelid = to_regclass('buildings_3d_before') AND i.indisvalid AND a.attname = 'fid') THEN
    RAISE EXCEPTION 'buildings_3d_before needs an index on fid';
  END IF;
  IF to_regclass('buildings_3d_added') IS NULL THEN
    CREATE TABLE buildings_3d_added AS
      SELECT l.fid, f.* FROM buildings_3d_live l, building_roof_fields(NULL, NULL, NULL) f WITH NO DATA;
    ALTER TABLE buildings_3d_added ADD PRIMARY KEY (fid);
  END IF;

  INSERT INTO buildings_3d_added
  SELECT b.fid, f.*
  FROM geo_places s
  JOIN buildings_3d_before b ON b.fid = s.osm_id * 4 + CASE s.osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END
  -- The outline a part belongs to, as in `owner` above. Looked for among the
  -- buildings served first: in geo_places hundreds of routes and boundaries
  -- cross every part of a city. There only for a part that found none, whose
  -- outline is newer than the layer.
  LEFT JOIN LATERAL (
    (SELECT o.tags
     FROM (SELECT l.fid FROM buildings_3d_before l WHERE l.geom && s.geom OFFSET 0) l
     JOIN geo_places o ON o.osm_id = l.fid / 4
                      AND o.osm_type = (CASE l.fid % 4 WHEN 0 THEN 'N' WHEN 1 THEN 'W' ELSE 'R' END)::char(1)
     WHERE COALESCE(s.tags->>'building:part', 'no') <> 'no' AND building_part_outline(o.geom_type, o.tags, o.geom, s.geom)
     ORDER BY ST_Area(o.geom) LIMIT 1)
    UNION ALL
    (SELECT o.tags FROM geo_places o
     WHERE COALESCE(s.tags->>'building:part', 'no') <> 'no' AND o.geom && s.geom AND building_part_outline(o.geom_type, o.tags, o.geom, s.geom)
     ORDER BY ST_Area(o.geom) LIMIT 1)
    LIMIT 1
  ) w ON true
  CROSS JOIN LATERAL building_roof_fields(s.tags, b.geom, w.tags) f
  WHERE s.ctid >= first AND s.ctid < last
    AND s.geom_type = 'area'
    -- Only what can have a field: roofs, materials, parts, and heights that are
    -- not a plain number of metres or storeys.
    AND (s.tags ?| ARRAY['roof:shape', 'roof:height', 'roof:levels', 'building:part',
                         'building:material', 'building:facade:material', 'roof:material']
      OR s.tags->>'height' !~ '^[0-9]+(\.[0-9]+)?( ?m)?$' OR s.tags->>'min_height' !~ '^[0-9]+(\.[0-9]+)?( ?m)?$'
      OR s.tags->>'building:levels' !~ '^[0-9]+(\.[0-9]+)?$' OR s.tags->>'building:min_level' !~ '^[0-9]+(\.[0-9]+)?$')
    AND num_nonnulls(f.top_height, f.base_height, f.roof_shape, f.eaves_height, f.roof_height, f.roof_angle, f.roof_direction,
                     f.roof_across, f.roof_ring, f.material, f.roof_material, f.part, f.underground) > 0
  ON CONFLICT (fid) DO UPDATE SET (top_height, base_height, roof_shape, eaves_height, roof_height, roof_angle, roof_direction,
                                   roof_across, roof_ring, material, roof_material, part, underground)
    = (EXCLUDED.top_height, EXCLUDED.base_height, EXCLUDED.roof_shape, EXCLUDED.eaves_height, EXCLUDED.roof_height,
       EXCLUDED.roof_angle, EXCLUDED.roof_direction, EXCLUDED.roof_across, EXCLUDED.roof_ring, EXCLUDED.material,
       EXCLUDED.roof_material, EXCLUDED.part, EXCLUDED.underground);
  GET DIAGNOSTICS n = ROW_COUNT;
  IF start <= buildings_3d_added_next() THEN
    EXECUTE format('COMMENT ON TABLE buildings_3d_added IS %L', jsonb_build_object(
      'next', GREATEST(buildings_3d_added_next(),
                       LEAST(start + pages, pg_relation_size('geo_places') / current_setting('block_size')::int)),
      'geo_places', pg_relation_filenode('geo_places'), 'this', pg_relation_filenode('buildings_3d_added')));
  END IF;
  -- Last, because tiles wait from here until the piece is committed.
  IF NOT EXISTS (SELECT 1 FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
                 WHERE d.classid = 'pg_rewrite'::regclass AND r.ev_class = to_regclass('buildings_3d')
                   AND d.refobjid = to_regclass('buildings_3d_added')) THEN
    PERFORM wrap_stored_layer('buildings_3d');
  END IF;
  RETURN n;
END
$$;

-- Parts are 334k rows out of 27M, but the planner cannot estimate a jsonb
-- expression and guesses 12M — which is why, left alone, it refuses to drive
-- the join from this side and scans every outline instead. A partial index
-- over exactly the predicate both makes the scan cheap and gives ANALYZE
-- something honest to read, and it is small because it only covers the parts.
CREATE INDEX IF NOT EXISTS geo_places_building_part_geom_idx
  ON geo_places USING GIST (geom)
  WHERE COALESCE(tags->>'building:part', 'no') <> 'no';

-- ─── Sport pitches ───────────────────────────────────────────────────────────
--
-- Every leisure=pitch as its surface, plus regulation markings and the nets,
-- hoops and goals that stand on them, fitted to the pitch's oriented bounding
-- box. One row per surface, one MultiLineString of markings, and a point per
-- prop; `kind` tells them apart. Props carry `direction` (compass degrees, as
-- street_furniture) and `width` in metres.
--
-- Layouts are drawn in local metres, x along the pitch's long axis and y across
-- it, centred on the origin, then rotated and placed by pitch_place.

CREATE OR REPLACE FUNCTION pitch_seg(x0 float8, y0 float8, x1 float8, y1 float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_MakeLine(ST_MakePoint(x0, y0), ST_MakePoint(x1, y1))
$$;

CREATE OR REPLACE FUNCTION pitch_rect(x0 float8, y0 float8, x1 float8, y1 float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_ExteriorRing(ST_MakeEnvelope(least(x0, x1), least(y0, y1), greatest(x0, x1), greatest(y0, y1)))
$$;

-- A circle's outline, optionally kept only inside a box.
CREATE OR REPLACE FUNCTION pitch_arc(x float8, y float8, r float8,
  x0 float8 DEFAULT NULL, y0 float8 DEFAULT NULL, x1 float8 DEFAULT NULL, y1 float8 DEFAULT NULL)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN x0 IS NULL THEN ring
              ELSE ST_Intersection(ring, ST_MakeEnvelope(least(x0, x1), least(y0, y1), greatest(x0, x1), greatest(y0, y1))) END
  FROM (SELECT ST_ExteriorRing(ST_Buffer(ST_MakePoint(x, y), r, 12)) AS ring) c
$$;

-- One court or field at regulation size in local metres. `prop` is NULL on
-- marking rows; on prop rows `facing` is degrees clockwise from local +x.
CREATE OR REPLACE FUNCTION pitch_template(sport text, len float8, wid float8, half boolean DEFAULT false)
RETURNS TABLE(prop text, geom geometry, facing float8, size float8)
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  s float8;
  hl float8;
  hw float8;
  side int;
BEGIN
  IF sport = 'tennis' THEN
    RETURN QUERY VALUES
      (NULL::text, pitch_rect(-11.885, -5.485, 11.885, 5.485), NULL::float8, NULL::float8),
      (NULL, pitch_seg(-11.885, -4.115, 11.885, -4.115), NULL, NULL),
      (NULL, pitch_seg(-11.885, 4.115, 11.885, 4.115), NULL, NULL),
      (NULL, pitch_seg(-6.4, -4.115, -6.4, 4.115), NULL, NULL),
      (NULL, pitch_seg(6.4, -4.115, 6.4, 4.115), NULL, NULL),
      (NULL, pitch_seg(-6.4, 0, 6.4, 0), NULL, NULL),
      (NULL, pitch_seg(-11.885, 0, -11.785, 0), NULL, NULL),
      (NULL, pitch_seg(11.885, 0, 11.785, 0), NULL, NULL),
      ('tennis-net', ST_MakePoint(0, 0), 0::float8, 12.8::float8);
  ELSIF sport = 'pickleball' THEN
    RETURN QUERY VALUES
      (NULL::text, pitch_rect(-6.705, -3.05, 6.705, 3.05), NULL::float8, NULL::float8),
      (NULL, pitch_seg(-2.13, -3.05, -2.13, 3.05), NULL, NULL),
      (NULL, pitch_seg(2.13, -3.05, 2.13, 3.05), NULL, NULL),
      (NULL, pitch_seg(-6.705, 0, -2.13, 0), NULL, NULL),
      (NULL, pitch_seg(2.13, 0, 6.705, 0), NULL, NULL),
      ('pickleball-net', ST_MakePoint(0, 0), 0::float8, 6.7::float8);
  ELSIF sport = 'volleyball' THEN
    RETURN QUERY VALUES
      (NULL::text, pitch_rect(-9, -4.5, 9, 4.5), NULL::float8, NULL::float8),
      (NULL, pitch_seg(0, -4.5, 0, 4.5), NULL, NULL),
      (NULL, pitch_seg(-3, -4.5, -3, 4.5), NULL, NULL),
      (NULL, pitch_seg(3, -4.5, 3, 4.5), NULL, NULL),
      ('volleyball-net', ST_MakePoint(0, 0), 0::float8, 10::float8);
  ELSIF sport = 'beachvolleyball' OR sport = 'beach_volleyball' THEN
    RETURN QUERY VALUES
      (NULL::text, pitch_rect(-8, -4, 8, 4), NULL::float8, NULL::float8),
      ('volleyball-net', ST_MakePoint(0, 0), 0::float8, 9.5::float8);
  ELSIF sport = 'basketball' THEN
    -- A half court is 14 m long, its basket at +x and the centre circle cut
    -- by the half-court line at -x.
    hl := CASE WHEN half THEN 7 ELSE 14 END;
    RETURN QUERY VALUES
      (NULL::text, pitch_rect(-hl, -7.5, hl, 7.5), NULL::float8, NULL::float8),
      (NULL, CASE WHEN half THEN pitch_arc(-7, 0, 1.8, -7, -2, -5, 2) ELSE pitch_seg(0, -7.5, 0, 7.5) END, NULL, NULL);
    IF NOT half THEN
      RETURN QUERY VALUES (NULL::text, pitch_arc(0, 0, 1.8), NULL::float8, NULL::float8);
    END IF;
    FOREACH side IN ARRAY CASE WHEN half THEN ARRAY[1] ELSE ARRAY[-1, 1] END LOOP
      RETURN QUERY VALUES
        (NULL::text, pitch_rect(side * hl, -2.45, side * (hl - 5.8), 2.45), NULL::float8, NULL::float8),
        (NULL, pitch_arc(side * (hl - 5.8), 0, 1.8), NULL, NULL),
        (NULL, pitch_arc(side * (hl - 1.575), 0, 6.75, side * (hl - 1.575 - 6.75), -6.6, side * (hl - 1.575 - 1.416), 6.6), NULL, NULL),
        (NULL, pitch_seg(side * hl, -6.6, side * (hl - 2.991), -6.6), NULL, NULL),
        (NULL, pitch_seg(side * hl, 6.6, side * (hl - 2.991), 6.6), NULL, NULL),
        ('basketball-hoop', ST_MakePoint(side * (hl - 1.2), 0), CASE WHEN side = 1 THEN 180 ELSE 0 END::float8, NULL::float8);
    END LOOP;
  ELSIF sport = 'soccer' THEN
    -- Fields vary, so the boundary is the pitch itself and the boxes and
    -- circles scale with it, capped at regulation size.
    hl := len / 2;
    hw := wid / 2;
    s := least(len / 105, wid / 68, 1);
    RETURN QUERY VALUES
      (NULL::text, pitch_rect(-hl, -hw, hl, hw), NULL::float8, NULL::float8),
      (NULL, pitch_seg(0, -hw, 0, hw), NULL, NULL),
      (NULL, pitch_arc(0, 0, 9.15 * s), NULL, NULL);
    FOREACH side IN ARRAY ARRAY[-1, 1] LOOP
      RETURN QUERY VALUES
        (NULL::text, pitch_rect(side * hl, -20.16 * s, side * (hl - 16.5 * s), 20.16 * s), NULL::float8, NULL::float8),
        (NULL, pitch_rect(side * hl, -9.16 * s, side * (hl - 5.5 * s), 9.16 * s), NULL, NULL),
        (NULL, pitch_arc(side * (hl - 11 * s), 0, 9.15 * s, side * (hl - 16.5 * s), -hw, -side * hl, hw), NULL, NULL),
        ('soccer-goal', ST_MakePoint(side * hl, 0), CASE WHEN side = 1 THEN 180 ELSE 0 END::float8, 7.32 * s);
    END LOOP;
  ELSIF sport = 'american_football' THEN
    hl := len / 2;
    hw := wid / 2;
    s := len / 109.73;
    RETURN QUERY
      SELECT NULL::text, pitch_rect(-hl, -hw, hl, hw), NULL::float8, NULL::float8
      UNION ALL
      SELECT NULL, pitch_seg(i * 4.572 * s, -hw, i * 4.572 * s, hw), NULL, NULL FROM generate_series(-10, 10) i
      UNION ALL
      SELECT 'football-goalpost', ST_MakePoint(side_ * hl, 0), CASE WHEN side_ = 1 THEN 180 ELSE 0 END::float8, 5.64::float8
      FROM unnest(ARRAY[-1, 1]) side_;
  -- What follows has its nets, goals and tables placed, but no markings.
  ELSIF sport IN ('padel', 'badminton') THEN
    RETURN QUERY VALUES
      (sport || '-net', ST_MakePoint(0, 0), 0::float8, CASE sport WHEN 'padel' THEN 10 ELSE 6.1 END::float8);
  ELSIF sport = 'table_tennis' THEN
    RETURN QUERY VALUES ('table-tennis', ST_MakePoint(0, 0), 0::float8, NULL::float8);
  ELSIF sport IN ('handball', 'team_handball', 'futsal', 'field_hockey', 'ice_hockey') THEN
    -- On the goal lines: at the pitch's ends, or where the rules put them if
    -- the outline takes in the ground around. On ice they are 4 m from the end.
    hl := CASE sport
      WHEN 'field_hockey' THEN least(len / 2, 45.7)
      WHEN 'ice_hockey' THEN len / 2 - 4
      ELSE least(len / 2, 20)
    END;
    RETURN QUERY
      SELECT CASE sport WHEN 'field_hockey' THEN 'hockey-goal' WHEN 'ice_hockey' THEN 'ice-hockey-goal' ELSE 'handball-goal' END,
             ST_MakePoint(side_ * hl, 0),
             CASE WHEN side_ = 1 THEN 180 ELSE 0 END::float8,
             CASE sport WHEN 'field_hockey' THEN 3.66 WHEN 'ice_hockey' THEN 1.83 ELSE 3 END::float8
      FROM unnest(ARRAY[-1, 1]) side_;
  END IF;
END
$$;

-- Courts repeat across a pitch mapped as a block of them; fields fill it.
-- Each court is regulation size, shrunk only if its share of the pitch is
-- smaller, and nothing is drawn below 60% of regulation.
CREATE OR REPLACE FUNCTION pitch_layout(sport text, len float8, wid float8)
RETURNS TABLE(prop text, geom geometry, facing float8, size float8)
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  court_len float8;
  court_wid float8;
  cell_len float8;
  cell_wid float8;
  nx int;
  ny int;
  s float8;
  half boolean := false;
  -- Whether courts lie across the pitch's long axis.
  turned boolean := false;
  along float8 := len;
  across float8 := wid;
BEGIN
  IF sport IN ('soccer', 'american_football') THEN
    IF (sport = 'soccer' AND len BETWEEN 40 AND 130 AND wid BETWEEN 25 AND 100)
       OR (sport = 'american_football' AND len BETWEEN 80 AND 125 AND wid BETWEEN 40 AND 60) THEN
      RETURN QUERY SELECT * FROM pitch_template(sport, len, wid);
    END IF;
    RETURN;
  END IF;

  -- One court alone, by its size: a block of them does not say which way its
  -- courts lie, and a wall for American handball has no goals.
  IF EXISTS (
    SELECT 1
    FROM (VALUES
      ('padel', 18.0, 26.0, 9.0, 14.0),
      ('badminton', 12.0, 19.0, 5.5, 10.5),
      ('handball', 36.0, 52.0, 17.0, 32.0),
      ('team_handball', 36.0, 52.0, 17.0, 32.0),
      ('futsal', 25.0, 46.0, 14.0, 28.0),
      ('field_hockey', 80.0, 110.0, 45.0, 70.0),
      ('ice_hockey', 50.0, 65.0, 24.0, 34.0),
      ('table_tennis', 2.2, 14.0, 1.2, 8.0)
    ) c(sport, l0, l1, w0, w1)
    WHERE c.sport = pitch_layout.sport AND len BETWEEN l0 AND l1 AND wid BETWEEN w0 AND w1
  ) THEN
    RETURN QUERY SELECT * FROM pitch_template(sport, len, wid);
    RETURN;
  END IF;

  SELECT c.l, c.w, c.cl, c.cw INTO court_len, court_wid, cell_len, cell_wid
  FROM (VALUES
    ('tennis', 23.77, 10.97, 35.0, 16.5),
    ('pickleball', 13.41, 6.1, 18.0, 9.0),
    ('basketball', 28.0, 15.0, 30.0, 17.0),
    ('volleyball', 18.0, 9.0, 20.0, 11.0),
    ('beachvolleyball', 16.0, 8.0, 22.0, 13.0),
    ('beach_volleyball', 16.0, 8.0, 22.0, 13.0)
  ) c(sport, l, w, cl, cw)
  WHERE c.sport = pitch_layout.sport;
  IF court_len IS NULL THEN
    RETURN;
  END IF;

  IF sport = 'tennis' THEN
    -- Courts lie side by side in most blocks, which so are longer across them
    -- than along. Take the rows and the way round that come nearest to the
    -- usual 36 by 16.5 m for each court; several need room between them.
    SELECT f.turned, f.a, f.b, f.i, f.j INTO turned, along, across, nx, ny
    FROM (
      SELECT o.turned, o.a, o.b, i, j,
             abs(ln(o.a / i / 36)) + abs(ln(o.b / j / 16.5)) AS off
      FROM (VALUES (false, len, wid), (true, wid, len)) o(turned, a, b)
      CROSS JOIN generate_series(1, 6) i
      CROSS JOIN generate_series(1, 12) j
      WHERE i * j = 1 OR (o.a / i >= 1.2 * court_len AND o.b / j >= 1.25 * court_wid)
    ) f
    ORDER BY f.off, f.turned
    LIMIT 1;
  ELSE
    nx := least(6, greatest(1, floor(len / cell_len)::int));
    ny := least(6, greatest(1, floor(wid / cell_wid)::int));
  END IF;
  IF sport = 'basketball' AND nx * ny = 1 AND len < 20 THEN
    half := true;
    court_len := 14;
  END IF;
  s := least(1, (along / nx) / court_len, (across / ny) / court_wid);
  IF s < 0.6 THEN
    RETURN;
  END IF;

  RETURN QUERY
    SELECT t.prop,
           CASE WHEN turned
             THEN ST_Affine(t.geom, 0, -s, s, 0, (j - (ny - 1) / 2.0) * across / ny, (i - (nx - 1) / 2.0) * along / nx)
             ELSE ST_Affine(t.geom, s, 0, 0, s, (i - (nx - 1) / 2.0) * along / nx, (j - (ny - 1) / 2.0) * across / ny)
           END,
           t.facing - CASE WHEN turned THEN 90 ELSE 0 END,
           t.size * s
    FROM generate_series(0, nx - 1) i
    CROSS JOIN generate_series(0, ny - 1) j
    CROSS JOIN pitch_template(sport, len, wid, half) t;
END
$$;

-- Local metres onto a pitch: x along `azimuth` (radians clockwise from north),
-- scaled into Web Mercator, which is conformal, so angles come through true.
CREATE OR REPLACE FUNCTION pitch_place(local geometry, center geometry, azimuth float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_Transform(ST_SetSRID(ST_Affine(local,
           s * sin(azimuth), -s * cos(azimuth),
           s * cos(azimuth), s * sin(azimuth),
           ST_X(center), ST_Y(center)), 3857), 4326)
  FROM (SELECT 1 / cos(radians(ST_Y(ST_Transform(center, 4326)))) AS s) k
$$;

-- MATERIALIZED like buildings_3d: the layout is computed per pitch, and its
-- output geometry is not one Martin's tile envelope can find in geo_places.
CREATE MATERIALIZED VIEW IF NOT EXISTS sport_pitches AS
WITH pitch AS MATERIALIZED (
  SELECT (osm_id * 4 + CASE osm_type WHEN 'N' THEN 0 WHEN 'W' THEN 1 ELSE 2 END) as fid,
         id, geom,
         NULLIF(lower(trim(split_part(tags->>'sport', ';', 1))), '') as sport,
         NULLIF(tags->>'surface', '') as surface
  FROM geo_places
  WHERE geom_type = 'area' AND tags->>'leisure' = 'pitch'
),
fitted AS (
  SELECT p.*, f.*
  FROM pitch p
  CROSS JOIN LATERAL (
    SELECT ST_Transform(p.geom, 3857) as merc,
           ST_OrientedEnvelope(ST_Transform(p.geom, 3857)) as box,
           cos(radians(ST_Y(ST_Centroid(p.geom)))) as k
  ) b
  CROSS JOIN LATERAL (
    SELECT ST_Centroid(b.box) as center,
           greatest(e1, e2) as len,
           least(e1, e2) as wid,
           CASE WHEN e1 >= e2 THEN ST_Azimuth(c1, c2) ELSE ST_Azimuth(c2, c3) END as azimuth,
           ST_Area(b.merc) / nullif(ST_Area(b.box), 0) as fill
    FROM (
      SELECT ST_PointN(ST_ExteriorRing(b.box), 1) as c1,
             ST_PointN(ST_ExteriorRing(b.box), 2) as c2,
             ST_PointN(ST_ExteriorRing(b.box), 3) as c3
    ) c
    CROSS JOIN LATERAL (
      SELECT ST_Distance(c.c1, c.c2) * b.k as e1, ST_Distance(c.c2, c.c3) * b.k as e2
    ) e
  ) f
  WHERE GeometryType(b.box) = 'POLYGON'
),
-- Only near-rectangular pitches get markings; a baseball diamond or a park
-- lawn tagged as a pitch keeps just its surface. So does a pitch drawn around
-- other pitches, a block of courts mapped both as one and one by one.
layout AS (
  SELECT f.fid, f.id, f.sport, f.center, f.azimuth, l.prop, l.geom, l.facing, l.size,
         -- Lines are not counted with the props: those of eight courts alone
         -- would use up the 62 numbers a pitch has.
         row_number() OVER (PARTITION BY f.fid, l.prop IS NULL ORDER BY l.prop) as n
  FROM fitted f
  CROSS JOIN LATERAL pitch_layout(f.sport, f.len, f.wid) l
  WHERE f.fill >= 0.8
    AND NOT EXISTS (
      SELECT 1 FROM geo_places q
      WHERE q.geom_type = 'area' AND q.tags->>'leisure' = 'pitch'
        AND q.geom && f.geom AND q.id <> f.id
        AND ST_Contains(f.geom, ST_PointOnSurface(q.geom))
    )
)
SELECT fid * 64 as fid, id, 'surface' as kind, sport, surface,
       NULL::text as direction, NULL::real as width, geom
FROM pitch
UNION ALL
SELECT fid * 64 + 1, id, 'lines', sport, NULL, NULL, NULL,
       pitch_place(ST_CollectionExtract(ST_Collect(geom), 2), min(center), min(azimuth))
FROM layout
WHERE prop IS NULL
GROUP BY fid, id, sport
UNION ALL
SELECT fid * 64 + 1 + n, id, prop, sport, NULL,
       ((round(degrees(azimuth) + facing)::int % 360 + 360) % 360)::text,
       size::real,
       pitch_place(geom, center, azimuth)
FROM layout
WHERE prop IS NOT NULL AND n < 63
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS sport_pitches_fid_idx ON sport_pitches (fid);
CREATE INDEX IF NOT EXISTS sport_pitches_geom_idx ON sport_pitches USING GIST (geom);

-- ─── Road surfaces and markings ──────────────────────────────────────────────
--
-- Built by import/generate-road-markings.sql, which swaps fresh tables in.
-- Created empty here so Martin always finds them: a source missing from the
-- `detail` bundle would fail the whole bundle, not just the roads.
CREATE TABLE IF NOT EXISTS road_surfaces (fid bigserial PRIMARY KEY, bridge boolean, kind text, geom geometry(MultiPolygon, 4326));
-- Checked first: even a no-op ALTER queues behind a running road build, and
-- every tile read of the table queues behind it.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'road_surfaces'::regclass AND attname = 'kind' AND NOT attisdropped) THEN
    ALTER TABLE road_surfaces ADD COLUMN kind text;
  END IF;
END
$$;
CREATE TABLE IF NOT EXISTS road_markings (
  fid bigserial PRIMARY KEY, kind text, pattern text, color text, style text, bridge boolean,
  geom geometry(Geometry, 4326));
CREATE TABLE IF NOT EXISTS road_glyphs (fid bigserial PRIMARY KEY, glyph text, direction int, bridge boolean, geom geometry(Point, 4326));
CREATE INDEX IF NOT EXISTS road_surfaces_geom_idx ON road_surfaces USING gist (geom);
CREATE INDEX IF NOT EXISTS road_markings_geom_idx ON road_markings USING gist (geom);
CREATE INDEX IF NOT EXISTS road_glyphs_geom_idx ON road_glyphs USING gist (geom);

-- ─── Bridge decks ────────────────────────────────────────────────────────────
--
-- One row per deck: bridge ways joined end to end into one line per roadway,
-- with its height every `step` metres above sea level, as Mapterhorn's terrain
-- gives it. Filled by import/generate-bridge-decks.ts; created empty here for
-- the same reason as the road tables.
--
-- Ways are split, joined and renumbered all the time, so nothing here is keyed
-- on them: `id` is the deck by where it lies and which way it runs, and
-- `bridge` the bridge it belongs to (its man_made=bridge outline, its wikidata
-- item, or where it lies). A run rebuilds the decks whose `anchor`, the deck's
-- midpoint, lies in the cell it is working on.
-- What kind of deck a way would make, by its tags alone ('road', 'path' or
-- 'rail'), or null for a way no deck is built from. The one list of classes:
-- import/bridge-deck-cells.ts and import/queue-bridge-decks.sql both read it.
-- A way under construction makes the deck of what it will be: the tiles draw it.
CREATE OR REPLACE FUNCTION bridge_deck_highway(tags jsonb) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN tags->>'highway' = 'construction' THEN tags->>'construction' ELSE tags->>'highway' END
$$;

CREATE OR REPLACE FUNCTION bridge_deck_class(tags jsonb) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN NOT COALESCE(bridge_deck_highway(tags) IN ('motorway', 'motorway_link', 'trunk', 'trunk_link', 'primary', 'primary_link',
                                   'secondary', 'secondary_link', 'tertiary', 'tertiary_link', 'unclassified',
                                   'residential', 'living_street', 'service', 'busway', 'track', 'road',
                                   'footway', 'cycleway', 'path', 'pedestrian', 'steps', 'bridleway')
              OR tags->>'railway' IN ('rail', 'light_rail', 'subway', 'tram', 'narrow_gauge', 'monorail',
                                      'preserved', 'funicular'), false)
      THEN NULL
    WHEN tags ? 'railway' THEN 'rail'
    WHEN bridge_deck_highway(tags) IN ('footway', 'cycleway', 'path', 'pedestrian', 'steps', 'bridleway') THEN 'path'
    ELSE 'road'
  END
$$;

CREATE TABLE IF NOT EXISTS bridge_decks (
  id text PRIMARY KEY,
  bridge text NOT NULL,
  ways bigint[] NOT NULL,
  kind text NOT NULL,
  layer int NOT NULL,
  -- Metres from the centreline to the left and right edges, in the line's direction.
  edges real[] NOT NULL,
  -- Whether each end lands on the ground (else it rests on another deck).
  grounded boolean[] NOT NULL,
  -- Metres between height samples; the last sample is the line's end.
  step real NOT NULL,
  length real NOT NULL,
  heights real[] NOT NULL,
  ground real[] NOT NULL,
  -- Distances along the deck, in metres.
  piers real[] NOT NULL,
  anchor geometry(Point, 4326) NOT NULL,
  -- The anchor in whole units of 1e-7°, which decides the cell that owns the
  -- deck (src/lib/bridge-decks/grid.ts): integers compare alike in TS and SQL.
  anchor_x int NOT NULL,
  anchor_y int NOT NULL,
  geom geometry(LineString, 4326) NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
-- Where a deck follows its man_made=bridge outline (format 2): each side's
-- edge at every sample, and how far each side stops short of the start and
-- end ([start left, start right, end left, end right], negative runs on past).
-- Null for a deck in no outline, which keeps `edges` throughout.
ALTER TABLE bridge_decks
  ADD COLUMN IF NOT EXISTS format smallint NOT NULL DEFAULT 1,
  ADD COLUMN IF NOT EXISTS left_edges real[],
  ADD COLUMN IF NOT EXISTS right_edges real[],
  -- The road on from the deck where its end stands over the terrain:
  -- [{ ways, line: [[lng, lat], ...], heights: [metres, one per point], half: metres from its middle to its edge }, ...].
  ADD COLUMN IF NOT EXISTS approaches jsonb,
  ADD COLUMN IF NOT EXISTS caps real[],
  ADD COLUMN IF NOT EXISTS mesh text,
  -- The bridge's outline where it is one deck from edge to edge with a junction
  -- on it, as a lid over a freeway is: its roads' own edges leave the rest out.
  ADD COLUMN IF NOT EXISTS whole geometry(Polygon, 4326),
  -- Set by hand where the stored heights are known to be better than what the
  -- rules make: a rebuild leaves the row as it is while its bridge is the same
  -- in OSM, and else replaces it, unmarked (keptIds in import/bridge-deck-cells.ts).
  ADD COLUMN IF NOT EXISTS kept boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS bridge_decks_geom_idx ON bridge_decks USING gist (geom);
CREATE INDEX IF NOT EXISTS bridge_decks_anchor_idx ON bridge_decks USING gist (anchor);

-- The cells Build Bridge Decks has covered, in whole units like the anchors
-- and keyed by them. An OSM update writes decks only inside these, so an
-- instance that built one city does not grow decks wherever a diff happens to
-- add a bridge.
CREATE TABLE IF NOT EXISTS bridge_deck_cells (
  cell text PRIMARY KEY,
  w int NOT NULL,
  s int NOT NULL,
  e int NOT NULL,
  n int NOT NULL,
  box geometry(Polygon, 4326) NOT NULL
);
CREATE INDEX IF NOT EXISTS bridge_deck_cells_box_idx ON bridge_deck_cells USING gist (box);

-- One-shot schema changes, by name, for what IF NOT EXISTS cannot express.
CREATE TABLE IF NOT EXISTS schema_migrations (
  name text PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);

-- Decks stored before anchors were kept in whole units, and before decks at
-- one place were numbered by position, can share an id with another cell's
-- deck. They are dropped, once; Build Bridge Decks has to run again after.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM schema_migrations WHERE name = 'bridge_decks_unit_anchors') THEN
    TRUNCATE bridge_decks;
    ALTER TABLE bridge_decks ADD COLUMN IF NOT EXISTS anchor_x int NOT NULL, ADD COLUMN IF NOT EXISTS anchor_y int NOT NULL;
    INSERT INTO schema_migrations (name) VALUES ('bridge_decks_unit_anchors');
  END IF;
END
$$;

CREATE OR REPLACE VIEW bridge_deck_tiles AS
SELECT id, bridge, kind, layer, edges[1] AS left_edge, edges[2] AS right_edge,
       (SELECT string_agg(CASE WHEN n = 1 THEN x || ',' || y ELSE (x - px) || ',' || (y - py) END, ';' ORDER BY n)
        FROM (SELECT n, x, y, lag(x) OVER (ORDER BY n) AS px, lag(y) OVER (ORDER BY n) AS py
              FROM (SELECT (dp).path[1] AS n, round(ST_X((dp).geom) * 1e7)::bigint AS x, round(ST_Y((dp).geom) * 1e7)::bigint AS y
                    FROM ST_DumpPoints(geom) AS dp) points) steps) AS line,
       grounded[1] AS start_grounded, grounded[2] AS end_grounded, step, length,
       array_to_string(ARRAY(SELECT round(h * 10)::int FROM unnest(heights) h), ',') AS heights,
       array_to_string(ARRAY(SELECT round(g * 10)::int FROM unnest(ground) g), ',') AS ground,
       array_to_string(ARRAY(SELECT round(p * 10)::int FROM unnest(piers) p), ',') AS piers,
       geom,
       format::int AS format,
       -- Null, not '', for a deck that follows no outline, so Martin leaves the
       -- property out and a client tells such a deck by its absence.
       CASE WHEN left_edges IS NOT NULL THEN array_to_string(ARRAY(SELECT round(e * 10)::int FROM unnest(left_edges) e), ',') END AS left_edges,
       CASE WHEN right_edges IS NOT NULL THEN array_to_string(ARRAY(SELECT round(e * 10)::int FROM unnest(right_edges) e), ',') END AS right_edges,
       CASE WHEN caps IS NOT NULL THEN array_to_string(ARRAY(SELECT round(c * 10)::int FROM unnest(caps) c), ',') END AS caps,
       mesh,
       -- Rings written as `line` is, joined by bars, the outer one first. Every
       -- deck of a bridge has the same text, which a tile holds once.
       CASE WHEN whole IS NOT NULL THEN
         (SELECT string_agg(ring, '|' ORDER BY r)
          FROM (SELECT r, string_agg(CASE WHEN n = 1 THEN x || ',' || y ELSE (x - px) || ',' || (y - py) END, ';' ORDER BY n) AS ring
                FROM (SELECT r, n, x, y, lag(x) OVER (PARTITION BY r ORDER BY n) AS px, lag(y) OVER (PARTITION BY r ORDER BY n) AS py
                      FROM (SELECT (dp).path[1] AS r, (dp).path[2] AS n, round(ST_X((dp).geom) * 1e7)::bigint AS x, round(ST_Y((dp).geom) * 1e7)::bigint AS y
                            FROM ST_DumpPoints(whole) AS dp) points) steps
                GROUP BY r) rings)
       END AS outline
FROM bridge_decks;

-- Tunnel cuts: the cut dug down to each portal where a tunnel comes out of the
-- ground, solved by Build Tunnel Cuts (import/generate-tunnel-cuts.ts) from the
-- tunnels, the roads and surfaces they open onto and the terrain. A client
-- stands the walls and carves the floor into its terrain from these alone.
-- `geom` runs from just before the cut opens, through the portal (vertex `at`),
-- into the bore, sampled every few metres; the arrays hold a value per vertex.
CREATE TABLE IF NOT EXISTS tunnel_cuts (
  id text PRIMARY KEY,
  kind text NOT NULL,
  at int NOT NULL,
  -- The vertex the cut opens at: out from it the road is at grade.
  open int NOT NULL,
  -- Metres from the centreline to the carriageway's left and right edges, running in.
  edges real[] NOT NULL,
  -- Metres in the terrain's datum, before exaggeration.
  floor real[] NOT NULL,
  wall_left real[] NOT NULL,
  wall_right real[] NOT NULL,
  crown real NOT NULL,
  headroom real NOT NULL,
  base real NOT NULL,
  -- A headwall's direction where a wall is mapped across the bore, in mercator units.
  face real[],
  -- Walls between carriageways' bores: [from, to] metres left of the centreline, flattened.
  piers real[],
  -- The portal, in whole units of 1e-7° too, which decides the box that owns the cut.
  anchor geometry(Point, 4326) NOT NULL,
  anchor_x int NOT NULL,
  anchor_y int NOT NULL,
  geom geometry(LineString, 4326) NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
-- An underpass (a road under a street or building), the ground over each bore
-- from its portal in (metres, raised to the roof where the terrain dips), and
-- the cut leading the portals side by side that share one headwall.
ALTER TABLE tunnel_cuts
  ADD COLUMN IF NOT EXISTS under boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS cover real[],
  ADD COLUMN IF NOT EXISTS shared text;
CREATE INDEX IF NOT EXISTS tunnel_cuts_geom_idx ON tunnel_cuts USING gist (geom);
CREATE INDEX IF NOT EXISTS tunnel_cuts_anchor_idx ON tunnel_cuts USING gist (anchor);

-- Road beds: stretches of a road on the ground whose carriageway the terrain
-- does not hold level, its walls blurred into slopes; a map levels the ground
-- under `half` metres each side to `floor` along the line (metres, the terrain's datum).
-- Built by Build Road Beds (import/generate-road-beds.ts).
CREATE TABLE IF NOT EXISTS road_beds (
  id text PRIMARY KEY,
  way bigint NOT NULL,
  half real NOT NULL,
  floor real[] NOT NULL,
  geom geometry(LineString, 4326) NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS road_beds_geom_idx ON road_beds USING gist (geom);
-- A cell's build drops its ways' beds by way.
CREATE INDEX IF NOT EXISTS road_beds_way_idx ON road_beds (way);
-- A bed whose terrain is not the road's is levelled both ways, lowered as well as filled.
ALTER TABLE road_beds ADD COLUMN IF NOT EXISTS level boolean NOT NULL DEFAULT false;

-- Served in the `detail` bundle: the line as steps in 1e-7°, as bridge_deck_tiles
-- gives it, and heights and piers in decimetres. Road beds ride along as kind `bed`,
-- `under` marking those levelled both ways.
CREATE OR REPLACE VIEW tunnel_cut_tiles AS
SELECT id, kind,
       (SELECT string_agg(CASE WHEN n = 1 THEN x || ',' || y ELSE (x - px) || ',' || (y - py) END, ';' ORDER BY n)
        FROM (SELECT n, x, y, lag(x) OVER (ORDER BY n) AS px, lag(y) OVER (ORDER BY n) AS py
              FROM (SELECT (dp).path[1] AS n, round(ST_X((dp).geom) * 1e7)::bigint AS x, round(ST_Y((dp).geom) * 1e7)::bigint AS y
                    FROM ST_DumpPoints(geom) AS dp) points) steps) AS line,
       at, open, edges[1] AS left_edge, edges[2] AS right_edge,
       array_to_string(ARRAY(SELECT round(h * 10)::int FROM unnest(floor) h), ',') AS floor,
       array_to_string(ARRAY(SELECT round(h * 10)::int FROM unnest(wall_left) h), ',') AS wall_left,
       array_to_string(ARRAY(SELECT round(h * 10)::int FROM unnest(wall_right) h), ',') AS wall_right,
       crown, headroom, base,
       CASE WHEN face IS NOT NULL THEN array_to_string(face, ',') END AS face,
       CASE WHEN piers IS NOT NULL THEN array_to_string(ARRAY(SELECT round(p * 10)::int FROM unnest(piers) p), ',') END AS piers,
       geom,
       -- Appended after geom: CREATE OR REPLACE VIEW can only add columns at the end.
       under,
       CASE WHEN cover IS NOT NULL THEN array_to_string(ARRAY(SELECT round(c * 10)::int FROM unnest(cover) c), ',') END AS cover,
       shared
FROM tunnel_cuts
UNION ALL
SELECT id, 'bed',
       (SELECT string_agg(CASE WHEN n = 1 THEN x || ',' || y ELSE (x - px) || ',' || (y - py) END, ';' ORDER BY n)
        FROM (SELECT n, x, y, lag(x) OVER (ORDER BY n) AS px, lag(y) OVER (ORDER BY n) AS py
              FROM (SELECT (dp).path[1] AS n, round(ST_X((dp).geom) * 1e7)::bigint AS x, round(ST_Y((dp).geom) * 1e7)::bigint AS y
                    FROM ST_DumpPoints(geom) AS dp) points) steps),
       0, 0, half, half,
       array_to_string(ARRAY(SELECT round(h * 10)::int FROM unnest(floor) h), ','),
       NULL, NULL, 0, 0, 0, NULL, NULL, geom, level, NULL, NULL
FROM road_beds;

-- Sidewalk street names: the street each unnamed footway, path or cycleway
-- runs beside, solved by Build Sidewalk Street Names
-- (import/generate-sidewalk-street-names.ts). `zones` is ordered along `geom`:
-- [{ "from": 0, "to": 0.62, "name": "W 3rd St", "source": "geometry" }, ...],
-- `from` and `to` as fractions of its length. /route names its walking stretches from it.
CREATE TABLE IF NOT EXISTS sidewalk_street_names (
  way_id bigint PRIMARY KEY,
  geom geometry(LineString, 4326) NOT NULL,
  zones jsonb NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS sidewalk_street_names_geom_idx ON sidewalk_street_names USING gist (geom);

-- A cycle way's heights on decks and through tunnels, written by Elevate
-- Bicycle Ways (import/elevate-bicycle-ways.ts). Martin serves the column, so
-- it must exist before Martin starts, even on a database imported without it.
DO $$
BEGIN
  IF to_regclass('public.bicycle_ways') IS NOT NULL THEN
    ALTER TABLE bicycle_ways ADD COLUMN IF NOT EXISTS elevation text;
  END IF;
END $$;
