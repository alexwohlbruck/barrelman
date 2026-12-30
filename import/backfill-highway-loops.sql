-- Brings an existing geo_places in line with the import rule for closed
-- `highway` ways without a full reimport: a roundabout, a path circling a lawn
-- or a cul-de-sac bulb is a line, where every closed way used to be stored as a
-- polygon. Mirrors `is_highway_loop` in osm2pgsql-flex.lua, which applies it on
-- every import and replication diff. Idempotent: a row already a line is not
-- matched again.
--
-- A polygon is stored anticlockwise whichever way its way was drawn, so a loop
-- mapped clockwise comes out reversed here. Only the source data can say; an
-- OSM update that touches the way, or a reimport, puts it right.
--
-- Whatever is built from these rows (street furniture, road markings, sidewalk
-- names) picks the change up the next time it is rebuilt.

BEGIN;

-- One pass over geo_places (the tags index is jsonb_path_ops, which cannot
-- answer a key-exists test). The API pool's statement timeout would cut that
-- short; LOCAL scopes the lift to this transaction.
SET LOCAL statement_timeout = 0;

CREATE TEMP TABLE highway_loops ON COMMIT DROP AS
SELECT id, ST_ExteriorRing(geom) AS ring
FROM geo_places
WHERE osm_type = 'W'
  AND geom_type = 'area'
  -- A way's polygon has one ring; anything else did not come from a closed way.
  AND GeometryType(geom) = 'POLYGON' AND ST_NumInteriorRings(geom) = 0
  AND tags ? 'highway'
  AND tags->>'highway' NOT IN ('services', 'rest_area', 'escape', 'elevator', 'platform')
  AND COALESCE(tags->>'area', '') <> 'yes'
  AND NOT tags ?| array['building', 'building:part', 'indoor', 'landuse', 'leisure',
                        'amenity', 'natural', 'man_made', 'tourism', 'shop',
                        'place', 'area:highway', 'aeroway']
  AND COALESCE(tags->>'railway', '') <> 'platform'
  AND COALESCE(tags->>'public_transport', '') <> 'platform';

-- area_m2 is generated from geom on a fresh import and a plain column on an
-- older database, where it has to be cleared by hand.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_attribute
             WHERE attrelid = 'geo_places'::regclass AND attname = 'area_m2' AND attgenerated = '') THEN
    UPDATE geo_places g SET area_m2 = 0 FROM highway_loops l WHERE g.id = l.id;
  END IF;
END $$;

UPDATE geo_places g
SET geom = l.ring, geom_type = 'line', centroid = ST_Centroid(l.ring)
FROM highway_loops l
WHERE g.id = l.id;

DO $$
BEGIN
  RAISE NOTICE 'highway loops turned from polygons to lines: %', (SELECT count(*) FROM highway_loops);
END $$;

COMMIT;
