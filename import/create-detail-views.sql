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
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'aboriginal_lands' AND relkind = 'm')
    AND COALESCE(obj_description(to_regclass('aboriginal_lands'), 'pg_class'), '') <> 'v2' THEN
    DROP MATERIALIZED VIEW aboriginal_lands;
  END IF;
END $$;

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

COMMENT ON MATERIALIZED VIEW aboriginal_lands IS 'v2';
CREATE UNIQUE INDEX IF NOT EXISTS aboriginal_lands_fid_idx ON aboriginal_lands (fid);
CREATE INDEX IF NOT EXISTS aboriginal_lands_geom_idx ON aboriginal_lands USING GIST (geom);
CREATE INDEX IF NOT EXISTS aboriginal_lands_label_idx ON aboriginal_lands USING GIST (label);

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
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'fixtures' AND relkind = 'm')
    AND COALESCE(obj_description(to_regclass('fixtures'), 'pg_class'), '') <> 'v2' THEN
    DROP MATERIALIZED VIEW fixtures;
  END IF;
END $$;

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

COMMENT ON MATERIALIZED VIEW fixtures IS 'v2';
CREATE UNIQUE INDEX IF NOT EXISTS fixtures_fid_idx ON fixtures (fid);
CREATE INDEX IF NOT EXISTS fixtures_centroid_idx ON fixtures USING GIST (centroid);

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

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'campus_labels' AND relkind = 'm')
    AND COALESCE(obj_description(to_regclass('campus_labels'), 'pg_class'), '') <> 'v5' THEN
    DROP MATERIALIZED VIEW campus_labels;
  END IF;
END $$;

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

COMMENT ON MATERIALIZED VIEW campus_labels IS 'v5';
CREATE UNIQUE INDEX IF NOT EXISTS campus_labels_fid_idx ON campus_labels (fid);
CREATE INDEX IF NOT EXISTS campus_labels_point_idx ON campus_labels USING GIST (label_point);
CREATE INDEX IF NOT EXISTS campus_labels_geom_idx ON campus_labels USING GIST (geom);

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

-- Names, codes and Wikidata ids of flags, and the key of the picture of each: an
-- id as it is, `of` and the id of whose flag it is, `=` and an ISO code, or a name
-- as `flag_word` makes it.
CREATE TABLE IF NOT EXISTS flag_names (name text PRIMARY KEY, key text NOT NULL);
WITH listed AS (SELECT name, key FROM jsonb_each_text(
-- <flags: written by tools/flags/build.py>
'{
"''s-gravenhage":"Q17493086","=AD":"AD","=AE":"AE","=AF":"AF","=AG":"AG","=AI":"AI","=AL":"AL","=AM":"AM","=AN":"AN","=AO":"AO","=AQ":"AQ","=AR":"AR",
"=AS":"AS","=AT":"AT","=AU":"AU","=AU-ACT":"AU-ACT","=AU-NSW":"AU-NSW","=AU-NT":"AU-NT","=AU-QLD":"AU-QLD","=AU-SA":"AU-SA","=AU-TAS":"AU-TAS",
"=AU-VIC":"AU-VIC","=AU-WA":"AU-WA","=AW":"AW","=AX":"AX","=AZ":"AZ","=BA":"BA","=BB":"BB","=BD":"BD","=BE":"BE","=BE-BRU":"BE-BRU",
"=BE-VAN":"BE-VAN","=BE-VLG":"BE-VLG","=BE-VLI":"BE-VLI","=BE-VOV":"BE-VOV","=BE-VWV":"BE-VWV","=BE-WAL":"BE-WAL","=BE-WBR":"BE-WBR",
"=BE-WHT":"BE-WHT","=BE-WLX":"BE-WLX","=BE-WNA":"BE-WNA","=BF":"BF","=BG":"BG","=BH":"BH","=BI":"BI","=BJ":"BJ","=BM":"BM","=BN":"BN","=BO":"BO",
"=BR":"BR","=BS":"BS","=BT":"BT","=BW":"BW","=BY":"BY","=BZ":"BZ","=CA":"CA","=CA-AB":"CA-AB","=CA-BC":"CA-BC","=CA-NB":"CA-NB","=CA-NL":"CA-NL",
"=CA-NS":"CA-NS","=CA-NT":"CA-NT","=CA-NU":"CA-NU","=CA-ON":"CA-ON","=CA-PE":"CA-PE","=CA-QC":"CA-QC","=CA-SK":"CA-SK","=CA-YT":"CA-YT","=CC":"CC",
"=CD":"CD","=CF":"CF","=CG":"CG","=CH":"CH","=CI":"CI","=CK":"CK","=CL":"CL","=CM":"CM","=CN":"CN","=CO":"CO","=CR":"CR","=CU":"CU","=CV":"CV",
"=CX":"CX","=CY":"CY","=CZ":"CZ","=DE":"DE","=DE-BB":"DE-BB","=DE-BE":"DE-BE","=DE-BW":"DE-BW","=DE-BY":"DE-BY","=DE-HB":"DE-HB","=DE-MV":"DE-MV",
"=DE-NI":"DE-NI","=DE-NW":"DE-NW","=DE-RP":"DE-RP","=DE-SH":"DE-SH","=DE-SL":"DE-SL","=DE-SN":"DE-SN","=DE-ST":"DE-ST","=DE-TH":"DE-TH","=DJ":"DJ",
"=DK":"DK","=DM":"DM","=DO":"DO","=DZ":"DZ","=EC":"EC","=EE":"EE","=EG":"EG","=ER":"ER","=ES":"ES","=ES-AS":"ES-AS","=ES-CM":"ES-CM","=ES-CN":"ES-CN",
"=ES-CT":"ES-CT","=ES-EX":"ES-EX","=ES-GA":"ES-GA","=ES-IB":"ES-IB","=ES-MC":"ES-MC","=ES-MD":"ES-MD","=ES-NC":"ES-NC","=ES-RI":"ES-RI",
"=ES-VC":"ES-VC","=ET":"ET","=EU":"EU","=FI":"FI","=FJ":"FJ","=FK":"FK","=FM":"FM","=FO":"FO","=FR":"FR","=FR-ARA":"FR-ARA","=FR-BFC":"FR-BFC",
"=FR-COR":"FR-COR","=FR-CVL":"FR-CVL","=FR-GF":"FR-GF","=FR-GP":"FR-GP","=FR-IDF":"FR-IDF","=FR-MQ":"FR-MQ","=FR-NAQ":"FR-NAQ","=FR-NOR":"FR-NOR",
"=FR-RE":"FR-RE","=FR-YT":"FR-YT","=GA":"GA","=GB":"GB","=GB-ENG":"GB-ENG","=GB-NIR":"GB-NIR","=GB-SCT":"GB-SCT","=GB-WLS":"GB-WLS","=GD":"GD",
"=GE":"GE","=GG":"GG","=GH":"GH","=GI":"GI","=GL":"GL","=GM":"GM","=GN":"GN","=GQ":"GQ","=GR":"GR","=GS":"GS","=GT":"GT","=GU":"GU","=GW":"GW",
"=GY":"GY","=HK":"HK","=HN":"HN","=HR":"HR","=HT":"HT","=HU":"HU","=ID":"ID","=IE":"IE","=IL":"IL","=IM":"IM","=IN":"IN","=IO":"IO","=IQ":"IQ",
"=IR":"IR","=IS":"IS","=IT":"IT","=JE":"JE","=JM":"JM","=JO":"JO","=JP":"JP","=JP-01":"JP-01","=JP-02":"JP-02","=JP-03":"JP-03","=JP-04":"JP-04",
"=JP-05":"JP-05","=JP-06":"JP-06","=JP-07":"JP-07","=JP-08":"JP-08","=JP-09":"JP-09","=JP-10":"JP-10","=JP-11":"JP-11","=JP-12":"JP-12",
"=JP-13":"JP-13","=JP-14":"JP-14","=JP-15":"JP-15","=JP-16":"JP-16","=JP-17":"JP-17","=JP-18":"JP-18","=JP-19":"JP-19","=JP-20":"JP-20",
"=JP-21":"JP-21","=JP-22":"JP-22","=JP-23":"JP-23","=JP-24":"JP-24","=JP-25":"JP-25","=JP-26":"JP-26","=JP-27":"JP-27","=JP-28":"JP-28",
"=JP-29":"JP-29","=JP-30":"JP-30","=JP-31":"JP-31","=JP-32":"JP-32","=JP-33":"JP-33","=JP-35":"JP-35","=JP-36":"JP-36","=JP-38":"JP-38",
"=JP-39":"JP-39","=JP-40":"JP-40","=JP-41":"JP-41","=JP-42":"JP-42","=JP-43":"JP-43","=JP-44":"JP-44","=JP-45":"JP-45","=JP-46":"JP-46",
"=JP-47":"JP-47","=KE":"KE","=KG":"KG","=KH":"KH","=KI":"KI","=KM":"KM","=KN":"KN","=KP":"KP","=KR":"KR","=KW":"KW","=KY":"KY","=KZ":"KZ","=LA":"LA",
"=LB":"LB","=LC":"LC","=LI":"LI","=LK":"LK","=LR":"LR","=LS":"LS","=LT":"LT","=LU":"LU","=LV":"LV","=LY":"LY","=MA":"MA","=MC":"MC","=MD":"MD",
"=ME":"ME","=MG":"MG","=MH":"MH","=MK":"MK","=ML":"ML","=MM":"MM","=MN":"MN","=MO":"MO","=MP":"MP","=MR":"MR","=MS":"MS","=MT":"MT","=MU":"MU",
"=MV":"MV","=MW":"MW","=MX":"MX","=MY":"MY","=MZ":"MZ","=NA":"NA","=NE":"NE","=NF":"NF","=NG":"NG","=NI":"NI","=NL":"NL","=NL-DR":"NL-DR",
"=NL-FL":"NL-FL","=NL-FR":"NL-FR","=NL-GE":"NL-GE","=NL-GR":"NL-GR","=NL-LI":"NL-LI","=NL-NB":"NL-NB","=NL-NH":"NL-NH","=NL-OV":"NL-OV",
"=NL-UT":"NL-UT","=NL-ZE":"NL-ZE","=NL-ZH":"NL-ZH","=NO":"NO","=NP":"NP","=NR":"NR","=NU":"NU","=NZ":"NZ","=OM":"OM","=PA":"PA","=PE":"PE","=PG":"PG",
"=PH":"PH","=PK":"PK","=PL":"PL","=PN":"PN","=PR":"PR","=PS":"PS","=PT":"PT","=PW":"PW","=PY":"PY","=RO":"RO","=RS":"RS","=RU":"RU","=RW":"RW",
"=SA":"SA","=SB":"SB","=SC":"SC","=SD":"SD","=SE":"SE","=SG":"SG","=SH":"SH","=SI":"SI","=SK":"SK","=SL":"SL","=SM":"SM","=SN":"SN","=SO":"SO",
"=SR":"SR","=SS":"SS","=ST":"ST","=SU":"SU","=SV":"SV","=SX":"SX","=SY":"SY","=SZ":"SZ","=TA":"TA","=TC":"TC","=TD":"TD","=TG":"TG","=TH":"TH",
"=TJ":"TJ","=TK":"TK","=TL":"TL","=TM":"TM","=TN":"TN","=TO":"TO","=TR":"TR","=TT":"TT","=TV":"TV","=TW":"TW","=TZ":"TZ","=UA":"UA","=UG":"UG",
"=US":"US","=US-AK":"US-AK","=US-AL":"US-AL","=US-AR":"US-AR","=US-AZ":"US-AZ","=US-CA":"US-CA","=US-CO":"US-CO","=US-CT":"US-CT","=US-DC":"US-DC",
"=US-DE":"US-DE","=US-FL":"US-FL","=US-GA":"US-GA","=US-HI":"US-HI","=US-IA":"US-IA","=US-ID":"US-ID","=US-IL":"US-IL","=US-IN":"US-IN",
"=US-KS":"US-KS","=US-KY":"US-KY","=US-LA":"US-LA","=US-MA":"US-MA","=US-MD":"US-MD","=US-ME":"US-ME","=US-MI":"US-MI","=US-MN":"US-MN",
"=US-MO":"US-MO","=US-MS":"US-MS","=US-MT":"US-MT","=US-NC":"US-NC","=US-ND":"US-ND","=US-NE":"US-NE","=US-NH":"US-NH","=US-NJ":"US-NJ",
"=US-NM":"US-NM","=US-NV":"US-NV","=US-NY":"US-NY","=US-OH":"US-OH","=US-OK":"US-OK","=US-OR":"US-OR","=US-PA":"US-PA","=US-RI":"US-RI",
"=US-SC":"US-SC","=US-SD":"US-SD","=US-TN":"US-TN","=US-TX":"US-TX","=US-UT":"US-UT","=US-VA":"US-VA","=US-VT":"US-VT","=US-WA":"US-WA",
"=US-WI":"US-WI","=US-WV":"US-WV","=US-WY":"US-WY","=UY":"UY","=UZ":"UZ","=VA":"VA","=VC":"VC","=VE":"VE","=VG":"VG","=VI":"VI","=VN":"VN","=VU":"VU",
"=WS":"WS","=XK":"XK","=YE":"YE","=ZA":"ZA","=ZM":"ZM","=ZW":"ZW","Q1004161":"NL-FR","Q101472":"ID","Q101769":"GA","Q102184":"DJ","Q102198":"SD",
"Q102392":"GB-SCT","Q10255463":"JP-32","Q10259860":"JP-31","Q10259917":"JP-30","Q10260857":"JP-28","Q102939":"HN","Q102944":"CV","Q102953":"GW",
"Q102960":"NG","Q102967":"CI","Q102977":"MR","Q102987":"HT","Q102993":"SZ","Q103001":"MW","Q103019":"MG","Q103037":"UG","Q103046":"NE","Q103055":"LI",
"Q103064":"KP","Q103070":"TG","Q103084":"BI","Q10323532":"JP-25","Q10327845":"JP-23","Q10330482":"JP-22","Q10331599":"JP-16","Q10333600":"JP-18",
"Q10337049":"JP-19","Q10338599":"JP-20","Q10339074":"JP-15","Q10340050":"JP-14","Q103414":"GD","Q10341503":"JP-12","Q103447":"BS","Q10362198":"JP-11",
"Q10364601":"JP-10","Q10367791":"JP-09","Q10371999":"JP-08","Q10373575":"JP-07","Q10374554":"JP-06","Q10375300":"JP-05","Q10375927":"JP-04",
"Q104351":"BB","Q104864896":"FR-BFC","Q104969":"LS","Q105643":"TV","Q1064042":"AU-NSW","Q1074327":"AU-TAS","Q108111555":"Q108111555",
"Q1084035":"Q1084035","Q10867036":"JP-24","Q10883252":"JP-26","Q10885976":"JP-41","Q10903291":"JP-01","Q1091279":"AU-WA","Q1091411":"ES-NC",
"Q10933740":"JP-44","Q10938356":"JP-27","Q10942266":"JP-29","Q10950393":"JP-45","Q11044739":"JP-35","Q110622521":"BE-VAN","Q11071629":"JP-36",
"Q1122078":"CA-AB","Q1130142":"Q1130142","Q114642869":"Q114642869","Q114643306":"Q114643306","Q11472270":"JP-33","Q11493576":"JP-38",
"Q11568240":"JP-43","Q11592479":"JP-40","Q11652663":"JP-42","Q1165949":"CA-ON","Q11672428":"JP-39","Q117758":"KI","Q1193967":"Q1193967",
"Q119605":"US-NJ","Q12143738":"FR-CVL","Q121688":"ES","Q122462":"MX","Q122482":"Q122482","Q124020":"CH","Q124329":"AO","Q126622":"IR","Q127155":"CZ",
"Q127179":"BD","Q127296":"KR","Q127974":"UA","Q128347":"PK","Q128480":"IL","Q1285625":"Q1285625","Q128812":"PT","Q129132":"GR","Q12989":"BE-VLG",
"Q12990":"BE","Q130442":"BJ","Q130449":"LV","Q130458":"EG","Q130481":"BH","Q130774":"AR","Q130807":"SI","Q130811":"RO","Q131147":"CN","Q131204":"VN",
"Q131469":"MT","Q131650":"KZ","Q132633":"BY","Q133015":"HR","Q133022":"LU","Q134247":"AE","Q134252":"BF","Q134521":"BT","Q134627":"PH","Q134874":"BO",
"Q134885":"TH","Q134933":"SN","Q135014":"GM","Q135034":"AG","Q1402799":"Q1402799","Q1418784":"CA-NB","Q1426379":"Q1426379","Q1426515":"ES-MD",
"Q1426561":"CA-NT","Q1426612":"ES-RI","Q1426630":"CA-NU","Q14515862":"BE-VOV","Q1463762":"Q1463762","Q148199":"DE-TH","Q148807":"ES-CT",
"Q154823":"LK","Q156564":"US-AK","Q158591":"GG","Q159538":"SO","Q159741":"NP","Q159746":"MC","Q159865":"MA","Q159872":"CM","Q15994084":"PR",
"Q159986":"ZW","Q160124":"TJ","Q160242":"BW","Q160250":"ZA","Q160255":"PE","Q160260":"NZ","Q160425":"CO","Q160676":"GH","Q160861":"SK","Q160872":"CL",
"Q160877":"SA","Q162033":"BA","Q162068":"ET","Q162699":"YE","Q162781":"IQ","Q162789":"TN","Q162980":"ME","Q162999":"KH","Q163008":"CU","Q163333":"CG",
"Q163753":"MM","Q163832":"RS","Q164584":"CD","Q165230":"SU","Q165500":"GN","Q165538":"VE","Q165542":"EC","Q165545":"KW","Q165550":"OM","Q165552":"MN",
"Q165641":"KG","Q165775":"CF","Q165811":"TD","Q165822":"NA","Q165872":"BN","Q165905":"KE","Q16611":"RU","Q167119":"MK","Q167584":"MD","Q168711":"XK",
"Q168912":"SL","Q168917":"KM","Q168925":"SM","Q168935":"MY","Q168941":"PA","Q169192":"BZ","Q169441":"MV","Q169903":"ML","Q169907":"ST","Q170064":"JO",
"Q170289":"CR","Q170465":"PY","Q170543":"RW","Q170554":"GQ","Q170555":"ER","Q170795":"LR","Q170809":"TZ","Q170814":"ZM","Q171103":"UY",
"Q171117":"GB-ENG","Q171124":"GY","Q172446":"Q172446","Q172517":"JM","Q172530":"QA","Q172533":"NI","Q173201":"SC","Q173535":"TW","Q173548":"MU",
"Q173554":"SV","Q1740429":"Q1740429","Q174487":"KY","Q17493086":"Q17493086","Q178179":"GT","Q1788743":"Q1788743","Q179383":"DM","Q180725":"SR",
"Q18088291":"BE-WNA","Q181120":"KN","Q182514":"FJ","Q182782":"SS","Q184265":"DO","Q184268":"GL","Q184283":"TT","Q184584":"VC","Q184596":"LC",
"Q185271":"PG","Q185273":"FK","Q185277":"NR","Q185285":"VU","Q1856088":"Q1856088","Q185692":"GB-WLS","Q186226":"IM","Q186456":"HK","Q188072":"TO",
"Q1882040":"Q1882040","Q1882506":"NL-FL","Q188477":"WS","Q188609":"PW","Q188839":"AW","Q189604":"AI","Q189612":"JE","Q18983":"US-PA","Q18993":"US-VA",
"Q19000":"US-TX","Q190064":"BM","Q19016":"US-NY","Q190648":"FM","Q191731":"PS","Q193693":"CK","Q19373":"US-SC","Q19374":"US-LA","Q19379":"US-NC",
"Q19427":"US-OR","Q1976984":"BE-WLX","Q1987259":"AQ","Q20020313":"Q20020313","Q200260":"MH","Q202189":"NU","Q202610":"AX","Q2029729":"Q2029729",
"Q204120":"VG","Q204143":"TC","Q204666":"VI","Q2062018":"CA-YT","Q207518":"Q207518","Q20900820":"JP-13","Q209219":"FR-MQ","Q209963":"AN",
"Q211579":"SH","Q2132438":"NL-UT","Q2133401":"NL-LI","Q219726":"US-HI","Q221881":"US-MA","Q224972":"ES-CN","Q2250163":"NL-NB","Q225360":"BG",
"Q2263781":"BE-WHT","Q2264438":"FR-COR","Q2265085":"NL-DR","Q2330297":"NL-OV","Q235445":"NF","Q235829":"GU","Q235846":"PN","Q2366349":"Q2366349",
"Q238759":"MO","Q241083":"US-WI","Q242502":"AS","Q245213":"GS","Q245269":"MS","Q2465763":"BE-WBR","Q2474848":"BE-BRU","Q248102":"US-NH",
"Q252995":"AU-ACT","Q258262":"US-OK","Q2584616":"NL-ZE","Q2586101":"NL-GR","Q2586114":"NL-GE","Q2616924":"NL-NH","Q2616930":"NL-ZH","Q26491":"GE",
"Q266618":"CA-PE","Q270377":"TK","Q2728883":"Q2728883","Q2742210":"Q2742210","Q284396":"US-KS","Q285418":"US-MI","Q2914899":"Q2914899",
"Q2963124":"BE-VWV","Q301628":"US-MS","Q3039088":"Q3039088","Q3039109":"FR-NOR","Q30768":"TL","Q328889":"MP","Q328895":"CC","Q329280":"IO",
"Q33037":"GI","Q330517":"US-CA","Q33213":"AM","Q336328":"CX","Q34494":"AU-VIC","Q34599":"LY","Q36005":"LB","Q369618":"Q369618","Q369833":"US-AR",
"Q383109":"AU-QLD","Q390593":"FR-GP","Q392167":"CA-QC","Q41327":"TM","Q41673":"IN","Q42436":"PL","Q42537":"US","Q42876":"IT","Q43175":"JP",
"Q43192":"FR","Q435103":"ES-IB","Q45136":"SY","Q4575":"FO","Q459788":"Q459788","Q46008":"LA","Q4633":"CY","Q463964":"GB-NIR","Q46585":"NL",
"Q46835":"AT","Q47013273":"Q47013273","Q47891":"FI","Q48160":"DE","Q483659":"SG","Q483774":"UZ","Q48409":"AL","Q484249":"MZ","Q492524":"US-WY",
"Q492541":"US-IA","Q492546":"US-CO","Q495469":"DE-NI","Q497997":"US-AL","Q499127":"US-ME","Q51401":"Q51401","Q520966":"US-RI","Q524824":"US-VT",
"Q525410":"FR-RE","Q527953":"BE-VLI","Q543471":"ES-MC","Q5456649":"FR-IDF","Q5456760":"JP-03","Q5456858":"Q5456858","Q5456894":"Q5456894",
"Q5456895":"Q5456895","Q5456898":"Q5456898","Q5456899":"Q5456899","Q558375":"DE-BB","Q562077":"DE-HB","Q567838":"US-SD","Q583037":"ES-AS",
"Q590821":"US-KY","Q599323":"AU-NT","Q601391":"ES-CM","Q60149":"DK","Q601976":"CA-NS","Q604735":"SX","Q605149":"FR-YT","Q605195":"US-TN",
"Q60845891":"FR-ARA","Q617649":"BE-WAL","Q632491":"US-AZ","Q633087":"US-MT","Q636719":"CA-NL","Q637134":"CA-BC","Q642998":"US-NM","Q663111":"DE-MV",
"Q66424359":"FR-NAQ","Q673117":"US-IN","Q676623":"US-GA","Q687062":"DE-ST","Q687222":"DE-NW","Q693558":"CA-SK","Q693701":"DE-SN","Q693717":"DE-SL",
"Q693758":"DE-RP","Q698379":"DE-SH","Q698762":"DE-BW","Q707471":"DE-BY","Q7218569":"JP-17","Q730106":"US-FL","Q731163":"US-WA","Q734071":"US-NE",
"Q736625":"US-UT","Q736760":"US-ID","Q74484535":"Q74484535","Q752557":"US-MO","Q752559":"US-OH","Q752562":"US-NV","Q752566":"US-DE","Q752569":"US-MD",
"Q752573":"US-CT","Q752837":"US-IL","Q75374":"SB","Q763140":"ES-EX","Q7751423":"JP-02","Q783490":"Q783490","Q79874":"AF","Q80110":"CA","Q81286":"SE",
"Q81471":"EE","Q81477":"LT","Q81526":"AD","Q81676":"AU","Q818665":"TA","Q81952":"TR","Q819691":"DE-BE","Q81970":"HU","Q82194":"BR","Q82205":"IE",
"Q82236":"AZ","Q828147":"US-MN","Q83149":"NO","Q83278":"GB","Q83392":"DZ","Q837312":"US-ND","Q843879":"US-WV","Q854428":"FR-GF","Q8944860":"JP-21",
"Q8980059":"JP-47","Q8980339":"JP-46","Q906340":"US-DC","Q912854":"AU-SA","Q933011":"ES-VC","Q93335":"IS","Q938601":"ES-GA","Q94652289":"Q94652289",
"Q96633914":"Q96633914","Q98055852":"EU","Q98609686":"Q98609686","aboriginal australians":"Q1285625","afro-american":"Q2029729",
"aichi prefecture":"JP-23","akita prefecture":"JP-05","alabama":"US-AL","alaska":"US-AK","alba nuadh":"CA-NS","albania":"AL","alberta":"CA-AB",
"algeria":"DZ","american samoa":"AS","amsterdam":"Q1426379","andorra":"AD","angola":"AO","anguilla":"AI","antarctica":"AQ","antigua and barbuda":"AG",
"antwerpen":"BE-VAN","aomori prefecture":"JP-02","argentina":"AR","arizona":"US-AZ","arkansas":"US-AR","armenia":"AM","army":"Q5456898","aruba":"AW",
"asean":"Q783490","asturias":"ES-AS","asturies":"ES-AS","australia":"AU","australian aboriginal":"Q1285625","australian capital territory":"AU-ACT",
"austria":"AT","auvergne-rhône-alpes":"FR-ARA","azerbaijan":"AZ","baden":"Q1882040","baden-württemberg":"DE-BW","bahamas":"BS","bahrain":"BH",
"bailiwick of guernsey":"GG","bailiwick of jersey":"JE","baleares":"ES-IB","balearic islands":"ES-IB","balears":"ES-IB","bangladesh":"BD",
"bangsamoro":"Q74484535","barbados":"BB","bayern":"DE-BY","belarus":"BY","belgium":"BE","belize":"BZ","bendera ya taifa":"Q2029729","benin":"BJ",
"berlin":"DE-BE","bermuda":"BM","bhutan":"BT","black liberation":"Q2029729","bolivia":"BO","bosnia and herzegovina":"BA","botswana":"BW",
"bourgogne-franche-comté":"FR-BFC","brabant wallon":"BE-WBR","brandenburg":"DE-BB","brazil":"BR","bremen":"DE-HB","british columbia":"CA-BC",
"british indian ocean territory":"IO","british virgin islands":"VG","brunei":"BN","brussels-capital region":"BE-BRU","buddhism":"Q1130142",
"buddhist":"Q1130142","bulgaria":"BG","burkina faso":"BF","burundi":"BI","california":"US-CA","cambodia":"KH","cameroon":"CM","canada":"CA",
"canarias":"ES-CN","canary islands":"ES-CN","cape verde":"CV","castile-la mancha":"ES-CM","castilla-la mancha":"ES-CM","catalonha":"ES-CT",
"catalonia":"ES-CT","catalunya":"ES-CT","cataluña":"ES-CT","cayman islands":"KY","cccp":"SU","central african republic":"CF",
"centre-val de loire":"FR-CVL","chad":"TD","chartered community of navarre":"ES-NC","cherokee nation":"Q5456858","chiba prefecture":"JP-12",
"chicago":"Q1402799","chicasaw":"Q114643306","chickasaw nation":"Q114643306","chile":"CL","china":"CN","choctaw":"Q114642869",
"choctaw nation":"Q114642869","choctaw nation of oklahoma":"Q114642869","christian":"Q1084035","christianity":"Q1084035","christmas island":"CX",
"coast guard":"Q5456895","cocos (keeling) islands":"CC","colombia":"CO","colombie-britannique":"CA-BC","colorado":"US-CO",
"community of madrid":"ES-MD","comoros":"KM","comunidad de madrid":"ES-MD","comunidad foral de navarra":"ES-NC","comunidad valenciana":"ES-VC",
"comunitat valenciana":"ES-VC","confederate":"Q1788743","confederate states of america":"Q1788743","connecticut":"US-CT","cook islands":"CK",
"coq wallon":"BE-WAL","corse":"FR-COR","costa rica":"CR","croatia":"HR","cuba":"CU","cyprus":"CY","czech republic":"CZ","czechia":"CZ",
"côte d''ivoire":"CI","delaware":"US-DE","democratic republic of the congo":"CD","denmark":"DK","djibouti":"DJ","dominica":"DM",
"dominican republic":"DO","drenthe":"NL-DR","east timor":"TL","ecuador":"EC","egypt":"EG","ehime prefecture":"JP-38","eindhoven":"Q2728883",
"el salvador":"SV","england":"GB-ENG","equatorial guinea":"GQ","eritrea":"ER","esperanto":"Q2742210","estonia":"EE","estremadura":"ES-EX",
"eswatini":"SZ","ethiopia":"ET","europe":"Q122482","european union":"EU","extremadura":"ES-EX","falkland islands":"FK","faroe islands":"FO",
"federated states of micronesia":"FM","fiji":"FJ","finland":"FI","flemish region":"BE-VLG","fleurdelisé":"CA-QC","flevoland":"NL-FL",
"florida":"US-FL","france":"FR","friesland":"NL-FR","fukui prefecture":"JP-18","fukuoka prefecture":"JP-40","fukushima prefecture":"JP-07",
"gabon":"GA","galicia":"ES-GA","galiza":"ES-GA","gambia":"GM","gay":"Q51401","gay pride":"Q51401","gelderland":"NL-GE","germany":"DE","ghana":"GH",
"gibraltar":"GI","gifu prefecture":"JP-21","great britain":"GB","greece":"GR","greenland":"GL","grenada":"GD","groningen":"NL-GR",
"guadeloupe":"FR-GP","guam":"GU","guatemala":"GT","guernsey":"GG","guinea":"GN","guinea-bissau":"GW","gunma prefecture":"JP-10","guyana":"GY",
"guyane":"FR-GF","hague":"Q17493086","hainaut":"BE-WHT","haiti":"HT","hawaii":"US-HI","hokkaido":"JP-01","honduras":"HN","hong kong":"HK",
"hungary":"HU","hyogo prefecture":"JP-28","ibaraki prefecture":"JP-08","iceland":"IS","idaho":"US-ID","illes balears":"ES-IB","illinois":"US-IL",
"india":"IN","indiana":"US-IN","indonesia":"ID","international african":"Q2029729","iowa":"US-IA","iran":"IR","iraq":"IQ","ireland":"IE",
"ishikawa prefecture":"JP-17","islamic republic of afghanistan":"Q108111555","islas baleares":"ES-IB","islas canarias":"ES-CN","isle of man":"IM",
"israel":"IL","italy":"IT","ivory coast":"CI","iwate prefecture":"JP-03","jamaica":"JM","japan":"JP","jersey":"JE","jordan":"JO",
"kagoshima prefecture":"JP-46","kanagawa prefecture":"JP-14","kansas":"US-KS","kazakhstan":"KZ","kentucky":"US-KY","kenya":"KE","kiribati":"KI",
"kochi prefecture":"JP-39","kosovo":"XK","kumamoto prefecture":"JP-43","kuwait":"KW","kyoto prefecture":"JP-26","kyrgyzstan":"KG","la rioja":"ES-RI",
"la réunion":"FR-RE","labrador":"CA-NL","laos":"LA","latvia":"LV","lebanon":"LB","lesotho":"LS","lgbt pride":"Q51401","lgbt+ rights":"Q96633914",
"liberia":"LR","libya":"LY","liechtenstein":"LI","lithuania":"LT","lone star":"US-TX","louisiana":"US-LA","macau":"MO","madagascar":"MG",
"madrid":"ES-MD","maine":"US-ME","malawi":"MW","malaysia":"MY","maldives":"MV","mali":"ML","malta":"MT","marcus garvey":"Q2029729",
"marshall islands":"MH","martinique":"FR-MQ","maryland":"US-MD","massachusetts":"US-MA","mauritania":"MR","mauritius":"MU","mayotte":"FR-YT",
"mecklenburg-vorpommern":"DE-MV","mexico":"MX","mia":"Q1463762","michigan":"US-MI","mie prefecture":"JP-24","minnesota":"US-MN",
"missing in action":"Q1463762","mississippi":"US-MS","missouri":"US-MO","miyagi prefecture":"JP-04","miyazaki prefecture":"JP-45","moldova":"MD",
"monaco":"MC","mongolia":"MN","montana":"US-MT","montenegro":"ME","montserrat":"MS","morocco":"MA","mozambique":"MZ","murcia":"ES-MC",
"murcia region":"ES-MC","myanmar":"MM","nafarroa":"ES-NC","nafarroako foru komunitatea":"ES-NC","nagano prefecture":"JP-20",
"nagasaki prefecture":"JP-42","namibia":"NA","namur":"BE-WNA","nara prefecture":"JP-29","national league of pow/mia families":"Q1463762",
"nato":"Q459788","nauru":"NR","navajo":"Q20020313","navajo nation":"Q20020313","navarra":"ES-NC","navarra - nafarroa":"ES-NC","navarre":"ES-NC",
"navy":"Q5456899","nebraska":"US-NE","nepal":"NP","netherlands":"NL","netherlands antilles":"AN","nevada":"US-NV","new brunswick":"CA-NB",
"new hampshire":"US-NH","new jersey":"US-NJ","new mexico":"US-NM","new south wales":"AU-NSW","new york":"US-NY","new zealand":"NZ",
"newfoundland":"CA-NL","newfoundland and labrador":"CA-NL","nicaragua":"NI","niedersachsen":"DE-NI","niger":"NE","nigeria":"NG",
"niigata prefecture":"JP-15","niue":"NU","noord-brabant":"NL-NB","noord-holland":"NL-NH","nord-ouest":"CA-NT","nordrhein-westfalen":"DE-NW",
"norfolk island":"NF","normandie":"FR-NOR","north atlantic treaty organization":"Q459788","north brabant":"NL-NB","north carolina":"US-NC",
"north dakota":"US-ND","north holland":"NL-NH","north korea":"KP","north macedonia":"MK","northern cyprus":"Q207518","northern ireland":"GB-NIR",
"northern mariana islands":"MP","northern territory":"AU-NT","northwest territories":"CA-NT","norway":"NO","nouveau-brunswick":"CA-NB",
"nouvelle-aquitaine":"FR-NAQ","nouvelle-écosse":"CA-NS","nova scotia":"CA-NS","nunavut":"CA-NU","of Q1000":"GA","of Q1005":"GM","of Q1006":"GN",
"of Q1007":"GW","of Q1008":"CI","of Q1009":"CM","of Q1011":"CV","of Q1013":"LS","of Q1014":"LR","of Q1016":"LY","of Q1019":"MG","of Q1020":"MW",
"of Q1025":"MR","of Q1027":"MU","of Q1028":"MA","of Q1029":"MZ","of Q1030":"NA","of Q1032":"NE","of Q1033":"NG","of Q1036":"UG","of Q1037":"RW",
"of Q1037393":"JP-01","of Q1039":"ST","of Q1041":"SN","of Q1042":"SC","of Q1044":"SL","of Q1045":"SO","of Q1049":"SD","of Q1050":"SZ",
"of Q1065":"Q172446","of Q1093":"NL-LI","of Q1095":"BE-VLI","of Q1101":"NL-NB","of Q1113":"BE-VWV","of Q1114":"BE-VOV","of Q1116":"BE-VAN",
"of Q1122":"BE-WBR","of Q11220":"Q5456899","of Q11223":"Q5456894","of Q11224":"Q5456895","of Q1125":"BE-WNA","of Q1126":"BE-WLX","of Q1129":"BE-WHT",
"of Q114":"KE","of Q115":"ET","of Q1166":"US-MI","of Q117":"GH","of Q11703":"VI","of Q1183":"PR","of Q1194":"DE-SH","of Q1196":"DE-MV",
"of Q1197":"DE-NI","of Q1198":"DE-NW","of Q1200":"DE-RP","of Q1201":"DE-SL","of Q1202":"DE-SN","of Q1204":"US-IL","of Q1205":"DE-TH",
"of Q1206":"DE-ST","of Q12060728":"Q1285625","of Q1207":"US-ND","of Q120730":"JP-26","of Q1208":"DE-BB","of Q1211":"US-SD","of Q1212":"US-MT",
"of Q1214":"US-WY","of Q1221":"US-ID","of Q1223":"US-WA","of Q1227":"US-NV","of Q122723":"JP-27","of Q123258":"JP-40","of Q123376":"JP-38",
"of Q1246":"XK","of Q125863":"JP-06","of Q1261":"US-CO","of Q127264":"JP-35","of Q127513":"JP-14","of Q127877":"JP-20","of Q128186":"JP-11",
"of Q128196":"JP-24","of Q129499":"JP-10","of Q1297":"Q1402799","of Q130290":"JP-28","of Q130300":"JP-45","of Q130308":"JP-43","of Q131277":"JP-21",
"of Q131281":"JP-17","of Q131287":"JP-29","of Q131314":"JP-30","of Q131320":"JP-22","of Q131358":"JP-25","of Q132705":"JP-15","of Q132720":"JP-19",
"of Q132751":"JP-32","of Q132929":"JP-16","of Q132936":"JP-33","of Q13353":"MS","of Q133879":"JP-18","of Q133924":"JP-44","of Q133935":"JP-31",
"of Q134093":"JP-39","of Q1370":"US-VA","of Q1371":"US-WV","of Q1384":"US-NY","of Q1387":"US-RI","of Q1391":"US-MD","of Q13917":"FR-IDF",
"of Q1393":"US-DE","of Q13947":"FR-CVL","of Q1397":"US-OH","of Q1400":"US-PA","of Q1408":"US-NJ","of Q1410":"GI","of Q14112":"FR-COR",
"of Q1415":"US-IN","of Q142":"FR","of Q1428":"US-GA","of Q143":"Q2742210","of Q1439":"US-TX","of Q145":"GB","of Q1454":"US-NC","of Q1456":"US-SC",
"of Q14708404":"Q5456858","of Q14773":"MO","of Q148":"CN","of Q1490":"JP-13","of Q1494":"US-MS","of Q1509":"US-TN","of Q15180":"SU",
"of Q1522":"US-NM","of Q1527":"US-MN","of Q1537":"US-WI","of Q1546":"US-IA","of Q155":"BR","of Q1553":"US-NE","of Q1558":"US-KS","of Q15701":"JP-46",
"of Q1581":"US-MO","of Q1588":"US-LA","of Q159":"RU","of Q159583":"Q79198","of Q16":"CA","of Q1603":"US-KY","of Q160420":"JP-41","of Q160734":"JP-36",
"of Q1612":"US-AR","of Q1649":"US-OK","of Q16551":"US-VT","of Q165862":"Q2914899","of Q16635":"GU","of Q16641":"AS","of Q16644":"MP",
"of Q169376":"JP-42","of Q17":"JP","of Q17012":"FR-GP","of Q17054":"FR-MQ","of Q17063":"FR-YT","of Q17070":"FR-RE","of Q173":"US-AL",
"of Q176":"CA-QC","of Q17625913":"Q96633914","of Q1783171":"Q20020313","of Q180573":"Q1740429","of Q18221":"TC","of Q183":"DE",
"of Q18338206":"FR-ARA","of Q184":"BY","of Q18578267":"FR-BFC","of Q18677875":"FR-NOR","of Q18678082":"FR-NAQ","of Q189":"IS",
"of Q189125":"Q47013273","of Q1904":"CA-ON","of Q191":"EE","of Q192184":"SH","of Q1951":"CA-AB","of Q1952":"CA-NS","of Q1965":"CA-NB",
"of Q1973":"CA-BC","of Q1978":"CA-PE","of Q1989":"CA-SK","of Q20":"NO","of Q2003":"CA-NL","of Q2007":"CA-NT","of Q2009":"CA-YT","of Q2023":"CA-NU",
"of Q21":"GB-ENG","of Q211":"LV","of Q212":"UA","of Q21203":"AW","of Q213":"CZ","of Q214":"SK","of Q215":"SI","of Q217":"MD","of Q218":"RO",
"of Q219":"BG","of Q219060":"PS","of Q22":"GB-SCT","of Q220982":"TA","of Q221":"MK","of Q222":"AL","of Q223":"GL","of Q224":"HR","of Q225":"BA",
"of Q227":"AZ","of Q228":"AD","of Q229":"CY","of Q230":"GE","of Q231":"BE-WAL","of Q232":"KZ","of Q233":"MT","of Q235":"MC","of Q236":"ME",
"of Q23635":"BM","of Q23681":"Q207518","of Q237":"VA","of Q238":"SM","of Q240":"BE-BRU","of Q241":"CU","of Q242":"BZ","of Q244":"BB",
"of Q24879":"DE-HB","of Q25":"GB-WLS","of Q252":"ID","of Q25227":"AN","of Q25228":"AI","of Q25230":"GG","of Q25305":"VG","of Q258":"ZA",
"of Q26":"GB-NIR","of Q262":"DZ","of Q26273":"SX","of Q265":"UZ","of Q2680952":"Q1856088","of Q26988":"CK","of Q27":"IE","of Q28":"HU",
"of Q282739":"Q2029729","of Q29":"ES","of Q298":"CL","of Q30":"US","of Q30747910":"Q108111555","of Q31":"BE","of Q31057":"NF","of Q31063":"CX",
"of Q32":"LU","of Q3206":"AU-WA","of Q3224":"AU-NSW","of Q3235":"AU-NT","of Q3258":"AU-ACT","of Q33":"FI","of Q3336808":"Q114643306","of Q334":"SG",
"of Q34":"SE","of Q34020":"NU","of Q34366":"AU-TAS","of Q347":"LI","of Q35":"DK","of Q35086":"GS","of Q35672":"PN","of Q35715":"AU-SA","of Q36":"PL",
"of Q36004":"CC","of Q36074":"AU-QLD","of Q36600":"Q17493086","of Q36687":"AU-VIC","of Q36823":"TK","of Q37":"LT","of Q3769":"FR-GF","of Q38":"IT",
"of Q3845":"Q2366349","of Q39":"CH","of Q3908":"ES-GA","of Q3934":"ES-AS","of Q398":"BH","of Q399":"AM","of Q40":"AT","of Q4018":"ES-NC",
"of Q403":"RS","of Q408":"AU","of Q41":"GR","of Q414":"AR","of Q419":"PE","of Q423":"KP","of Q424":"KH","of Q43":"TR","of Q43448":"IO",
"of Q44843":"JP-09","of Q45":"PT","of Q458":"EU","of Q46":"Q122482","of Q4628":"FO","of Q47134":"Q369618","of Q47896":"JP-04","of Q48326":"JP-03",
"of Q5043":"Q1084035","of Q51":"AQ","of Q5103726":"Q114642869","of Q51406":"Q51401","of Q55":"NL","of Q55088961":"Q94652289","of Q5689":"AX",
"of Q5705":"ES-CT","of Q5720":"ES-VC","of Q5727":"ES-RI","of Q574":"TL","of Q5748":"ES-CM","of Q5756":"ES-MD","of Q5765":"ES-IB","of Q5772":"ES-MC",
"of Q5777":"ES-EX","of Q5785":"KY","of Q5813":"ES-CN","of Q61":"US-DC","of Q615914":"Q3039088","of Q64":"DE-BE","of Q657":"TD","of Q664":"NZ",
"of Q668":"IN","of Q672":"TV","of Q678":"TO","of Q683":"WS","of Q685":"SB","of Q686":"VU","of Q6877935":"Q1882040","of Q691":"PG","of Q694":"NL-ZH",
"of Q695":"PW","of Q697":"NR","of Q6974069":"Q1463762","of Q701":"NL-NH","of Q702":"FM","of Q705":"NL-ZE","of Q707":"NL-FL","of Q709":"MH",
"of Q710":"KI","of Q711":"MN","of Q712":"FJ","of Q71699":"JP-02","of Q717":"VE","of Q71707":"JP-07","of Q7184":"Q459788","of Q724":"US-ME",
"of Q730":"SR","of Q733":"PY","of Q734":"GY","of Q736":"EC","of Q739":"CO","of Q748":"Q1130142","of Q750":"BO","of Q752":"NL-GR","of Q754":"TT",
"of Q757":"VC","of Q759":"US-NH","of Q760":"LC","of Q763":"KN","of Q766":"JM","of Q766445":"JP-47","of Q769":"GD","of Q77":"UY","of Q770":"NL-FR",
"of Q771":"US-MA","of Q772":"NL-DR","of Q773":"NL-OV","of Q774":"GT","of Q775":"NL-GE","of Q776":"NL-UT","of Q7768":"Q783490","of Q778":"BS",
"of Q779":"US-CT","of Q7808426":"Q98609686","of Q781":"AG","of Q782":"US-HI","of Q783":"HN","of Q784":"DM","of Q785":"JE","of Q786":"DO",
"of Q79":"EG","of Q790":"HT","of Q792":"SV","of Q794":"IR","of Q796":"IQ","of Q797":"US-AK","of Q800":"CR","of Q80011":"JP-12","of Q801":"IL",
"of Q804":"PA","of Q80434":"JP-23","of Q805":"YE","of Q806550":"Q74484535","of Q810":"JO","of Q811":"NI","of Q812":"US-FL","of Q813":"KG",
"of Q816":"US-AZ","of Q817":"KW","of Q81863":"JP-05","of Q819":"LA","of Q81931":"Q1788743","of Q822":"LB","of Q824":"US-OR","of Q826":"MV",
"of Q829":"US-UT","of Q83273":"JP-08","of Q833":"MY","of Q836":"MM","of Q837":"NP","of Q842":"OM","of Q843":"PK","of Q846":"QA","of Q851":"SA",
"of Q854":"LK","of Q858":"SY","of Q863":"TJ","of Q8646":"HK","of Q865":"TW","of Q869":"TH","of Q874":"TM","of Q878":"AE","of Q881":"VN",
"of Q884":"KR","of Q889":"AF","of Q902":"BD","of Q912":"ML","of Q916":"AO","of Q917":"BT","of Q921":"BN","of Q9212":"Q5456898","of Q924":"TZ",
"of Q928":"PH","of Q929":"CF","of Q9337":"BE-VLG","of Q945":"TG","of Q948":"TN","of Q953":"ZM","of Q954":"ZW","of Q958":"SS","of Q96":"MX",
"of Q962":"BJ","of Q963":"BW","of Q9648":"FK","of Q965":"BF","of Q967":"BI","of Q9676":"IM","of Q970":"KM","of Q971":"CG","of Q974":"CD",
"of Q977":"DJ","of Q980":"DE-BY","of Q983":"GQ","of Q9832":"Q2728883","of Q985":"DE-BW","of Q986":"ER","of Q9899":"Q1426379","of Q99":"US-CA",
"ohio":"US-OH","oita prefecture":"JP-44","okayama prefecture":"JP-33","okinawa prefecture":"JP-47","oklahoma":"US-OK","oman":"OM","ontario":"CA-ON",
"oost-vlaanderen":"BE-VOV","oregon":"US-OR","osaka prefecture":"JP-27","overijssel":"NL-OV","pakistan":"PK","palau":"PW","palestine":"PS",
"pan-african":"Q2029729","pan-africanism":"Q2029729","panama":"PA","papua new guinea":"PG","paraguay":"PY","pennsylvania":"US-PA",
"people''s republic of china":"CN","peru":"PE","philippines":"PH","pitcairn islands":"PN","poland":"PL","portugal":"PT","pow":"Q1463762",
"pow/mia":"Q1463762","prince edward island":"CA-PE","principado de asturias":"ES-AS","principáu d''asturies":"ES-AS","prisoner of war":"Q1463762",
"prisoners of war":"Q1463762","progress pride":"Q96633914","puerto rico":"PR","qatar":"QA","queensland":"AU-QLD","québec":"CA-QC","raf":"Q2914899",
"rbg":"Q2029729","red black green":"Q2029729","región de murcia":"ES-MC","republic of cyprus":"CY","republic of ireland":"IE",
"republic of the congo":"CG","rheinland-pfalz":"DE-RP","rhode island":"US-RI","roblanvera":"ES-RI","romania":"RO","rotterdam":"Q1856088",
"royal air force":"Q2914899","royal air force ensign":"Q2914899","russia":"RU","rwanda":"RW","saarland":"DE-SL","sachsen":"DE-SN",
"sachsen-anhalt":"DE-ST","saga prefecture":"JP-41","saguenay–lac-saint-jean":"Q3039088","saint helena, ascension and tristan da cunha":"SH",
"saint kitts and nevis":"KN","saint lucia":"LC","saint vincent and the grenadines":"VC","saitama prefecture":"JP-11","samoa":"WS","san marino":"SM",
"saskatchewan":"CA-SK","saudi arabia":"SA","schleswig-holstein":"DE-SH","scotland":"GB-SCT","senegal":"SN","senhera":"ES-CT",
"senyera coronada":"ES-VC","serbia":"RS","seychelles":"SC","señera coronada":"ES-VC","shetland islands":"Q369618","shiga prefecture":"JP-25",
"shimane prefecture":"JP-32","shizuoka prefecture":"JP-22","siam":"TH","sierra leone":"SL","singapore":"SG","sint maarten":"SX","slovakia":"SK",
"slovenia":"SI","solomon islands":"SB","somalia":"SO","south africa":"ZA","south australia":"AU-SA","south carolina":"US-SC","south dakota":"US-SD",
"south georgia and south sandwich islands":"GS","south georgia and the south sandwich islands":"GS","south holland":"NL-ZH","south korea":"KR",
"south sudan":"SS","south vietnam":"Q1740429","soviet union":"SU","soviets":"SU","space force":"Q94652289","spain":"ES","sri lanka":"LK",
"st. kitts and nevis":"KN","st. lucia":"LC","st. vincent and the grenadines":"VC","stars and stripes":"US","state of palestine":"PS","sudan":"SD",
"suriname":"SR","sweden":"SE","switzerland":"CH","syria":"SY","são tomé and principe":"ST","são tomé and príncipe":"ST","taiwan":"TW",
"tajikistan":"TJ","tanzania":"TZ","tasmania":"AU-TAS","tennessee":"US-TN","terre-neuve-et-labrador":"CA-NL","territoires du nord-ouest":"CA-NT",
"texas":"US-TX","thailand":"TH","thüringen":"DE-TH","tino rangatiratanga":"Q98609686","tochigi prefecture":"JP-09","togo":"TG","tokelau":"TK",
"tokushima prefecture":"JP-36","tokyo metropolis":"JP-13","tonga":"TO","tottori prefecture":"JP-31","toyama prefecture":"JP-16",
"trans pride":"Q47013273","transgender pride":"Q47013273","trinidad and tobago":"TT","tristan da cunha":"TA","trnc":"Q207518","tunisia":"TN",
"turkey":"TR","turkish republic of northern cyprus":"Q207518","turkmenistan":"TM","turks and caicos islands":"TC","tuvalu":"TV","uganda":"UG",
"uk":"GB","ukraine":"UA","unia":"Q2029729","union":"GB","union jack":"GB","union of soviet socialist republics":"SU","united arab emirates":"AE",
"united kingdom":"GB","united nations":"Q172446","united states":"US","united states air force":"Q5456894","united states army":"Q5456898",
"united states coast guard":"Q5456895","united states navy":"Q5456899","united states of america":"US","united states space force":"Q94652289",
"united states virgin islands":"VI","universal african":"Q2029729","uruguay":"UY","us air force":"Q5456894","us army":"Q5456898",
"us coast guard":"Q5456895","us navy":"Q5456899","us space force":"Q94652289","usa":"US","usaf":"Q5456894","usar":"Q5456898","uscg":"Q5456895",
"usn":"Q5456899","ussf":"Q94652289","ussr":"SU","utah":"US-UT","utrecht":"NL-UT","uzbekistan":"UZ","valencia":"ES-VC","valencian community":"ES-VC",
"vanuatu":"VU","vatican":"Q79198","vatican city":"VA","venezuela":"VE","vermont":"US-VT","victoria":"AU-VIC","vietnam":"VN","virgin islands":"VI",
"virginia":"US-VA","wakayama prefecture":"JP-30","wales":"GB-WLS","walloon region":"BE-WAL","washington":"US-WA","washington, d.c.":"US-DC",
"west virginia":"US-WV","west-vlaanderen":"BE-VWV","western australia":"AU-WA","western new guinea":"Q2366349","wiphala":"Q1193967",
"wisconsin":"US-WI","wyoming":"US-WY","yamagata prefecture":"JP-06","yamaguchi prefecture":"JP-35","yamanashi prefecture":"JP-19","yemen":"YE",
"yukon":"CA-YT","zambia":"ZM","zeeland":"NL-ZE","zimbabwe":"ZW","zuid-holland":"NL-ZH","åland islands":"AX","île-de-france":"FR-IDF",
"île-du-prince-édouard":"CA-PE","саюз савецкіх сацыялістычных рэспублік":"SU","союз радянських соціалістичних республік":"SU",
"союз советских социалистических республик":"SU","ссср":"SU","ᓄᓇᑦᓯᐊᖅ":"CA-NT","ᓄᓇᕗᑦ":"CA-NU","三重県":"JP-24","三重県旗":"JP-24","京都府":"JP-26",
"京都府旗":"JP-26","佐賀県":"JP-41","佐賀県旗":"JP-41","兵庫県":"JP-28","兵庫県旗":"JP-28","北海道":"JP-01","北海道旗":"JP-01","千葉県":"JP-12","千葉県旗":"JP-12","和歌山県":"JP-30",
"和歌山県旗":"JP-30","埼玉県":"JP-11","埼玉県旗":"JP-11","大分県":"JP-44","大分県旗":"JP-44","大阪府":"JP-27","大阪府旗":"JP-27","奈良県":"JP-29","奈良県旗":"JP-29","宮城県":"JP-04",
"宮城県旗":"JP-04","宮崎県":"JP-45","宮崎県旗":"JP-45","富山県":"JP-16","富山県旗":"JP-16","山口県":"JP-35","山口県旗":"JP-35","山形県":"JP-06","山形県旗":"JP-06","山梨県":"JP-19",
"山梨県旗":"JP-19","岐阜県":"JP-21","岐阜県旗":"JP-21","岡山県":"JP-33","岡山県旗":"JP-33","岩手県":"JP-03","岩手県旗":"JP-03","島根県":"JP-32","島根県旗":"JP-32","徳島県":"JP-36",
"徳島県旗":"JP-36","愛媛県":"JP-38","愛媛県旗":"JP-38","愛知県":"JP-23","愛知県旗":"JP-23","新潟県":"JP-15","新潟県旗":"JP-15","東京都":"JP-13","東京都旗":"JP-13","栃木県":"JP-09",
"栃木県旗":"JP-09","沖縄県":"JP-47","沖縄県旗":"JP-47","滋賀県":"JP-25","滋賀県旗":"JP-25","熊本県":"JP-43","熊本県旗":"JP-43","石川県":"JP-17","石川県旗":"JP-17","神奈川県":"JP-14",
"神奈川県旗":"JP-14","福井県":"JP-18","福井県旗":"JP-18","福岡県":"JP-40","福岡県旗":"JP-40","福島県":"JP-07","福島県旗":"JP-07","秋田県":"JP-05","秋田県旗":"JP-05","群馬県":"JP-10",
"群馬県旗":"JP-10","茨城県":"JP-08","茨城県旗":"JP-08","長崎県":"JP-42","長崎県旗":"JP-42","長野県":"JP-20","長野県旗":"JP-20","青森県":"JP-02","青森県旗":"JP-02","静岡県":"JP-22",
"静岡県旗":"JP-22","高知県":"JP-39","高知県旗":"JP-39","鳥取県":"JP-31","鳥取県旗":"JP-31","鹿児島県":"JP-46","鹿児島県旗":"JP-46"}'
-- </flags>
) AS l(name, key)), gone AS (
  DELETE FROM flag_names f WHERE NOT EXISTS (SELECT 1 FROM listed l WHERE l.name = f.name))
INSERT INTO flag_names SELECT name, key FROM listed
ON CONFLICT (name) DO UPDATE SET key = excluded.key WHERE flag_names.key <> excluded.key;

-- The flags a pole flies, as keys of the pictures under /tiles/objects/flags: up
-- to three, the topmost first, parted by semicolons, or NULL where the tags name
-- none there is a picture of. Whose flag it is counts only where the flag itself is
-- not named, and `country` only where that is not said either. Where a pole stands
-- is never asked.
CREATE OR REPLACE FUNCTION pole_flags(tags jsonb) RETURNS text
LANGUAGE plpgsql STABLE STRICT PARALLEL SAFE AS $$
DECLARE
  denied text[] := '{}';
  kinds CONSTANT text[] := regexp_split_to_array(lower(COALESCE(tags->>'flag:type', 'national')), '\s*;\s*');
  said text;
  flown text;
BEGIN
  IF tags ? 'not:flag:wikidata' THEN
    denied := ARRAY(SELECT key FROM flag_names WHERE name = ANY (regexp_split_to_array(tags->>'not:flag:wikidata', '\s*;\s*')));
  END IF;
  FOREACH said IN ARRAY ARRAY['flag:wikidata', 'flag:name', 'subject:wikidata', 'subject', 'country'] LOOP
    -- A flag that is named but not known may be another one of the same country.
    EXIT WHEN said LIKE 'subject%' AND tags ?| ARRAY['flag:wikidata', 'flag:name'];
    EXIT WHEN said = 'country' AND (tags ?| ARRAY['subject', 'subject:wikidata'] OR NOT kinds && ARRAY['national', 'regional', 'state']);
    CONTINUE WHEN tags->>said IS NULL;
    -- One lookup a word, by the key: a join would hash the whole table for every pole.
    SELECT string_agg(key, ';' ORDER BY nth) INTO flown FROM (
      SELECT key, min(n) AS nth FROM (
        SELECT n, (SELECT f.key FROM flag_names f WHERE f.name = CASE said
          WHEN 'flag:wikidata' THEN word
          WHEN 'subject:wikidata' THEN 'of ' || word
          WHEN 'country' THEN '=' || upper(word)
          ELSE flag_word(word) END) AS key
        FROM regexp_split_to_table(tags->>said, '\s*;\s*') WITH ORDINALITY AS one(word, n)
      ) k
      WHERE key IS NOT NULL AND key <> ALL (denied)
      GROUP BY key ORDER BY nth LIMIT 3
    ) f;
    IF flown IS NOT NULL THEN RETURN flown; END IF;
  END LOOP;
  RETURN NULL;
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
         CASE
           WHEN tags->>'emergency' = 'fire_hydrant' THEN 'hydrant'
           WHEN tags->>'amenity' = 'post_box' THEN 'post_box'
           WHEN tags->>'amenity' = 'bicycle_rental' THEN 'bike_share'
           ELSE 'flagpole'
         END as kind,
         osm_bearing(tags->>'direction') as direction,
         osm_metres(tags->>'height') as height,
         CASE WHEN tags->>'capacity' ~ '^[0-9]{1,3}$' THEN (tags->>'capacity')::int END as capacity,
         COALESCE(osm_colour(tags->>'colour'), osm_colour(tags->>'color')) as colour,
         -- The top of a hydrant tells its flow in many cities.
         CASE WHEN tags->>'emergency' = 'fire_hydrant'
              THEN COALESCE(osm_colour(tags->>'bonnet:colour'), osm_colour(tags->>'cap:colour')) END as cap,
         CASE WHEN tags->>'man_made' = 'flagpole' THEN pole_flags(tags) END as flag
  FROM geo_places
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
       mesh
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
