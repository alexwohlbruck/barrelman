-- Partial spatial indexes for the map detail views
--
-- Split out of create-detail-views.sql, and the split is the point: that file
-- is run synchronously on every API startup, and building an index over
-- geo_places means scanning all of it. On a continental import that is minutes
-- per index with the API not yet listening — a deploy that looked like a
-- crash. Shipping these was a four-minute outage before the scan was killed.
--
-- So they live here, run out of band: `scripts/import-osm.sh` after an import,
-- and the "Map Detail Indexes" console task otherwise. Missing them costs
-- speed, never correctness — a tile without them is the same tile, read the
-- slow way.
--
-- CONCURRENTLY, unlike the indexes left in create-detail-views.sql, because
-- nothing here runs inside an implicit transaction: psql sends these one
-- statement at a time. That is also why this is a separate file rather than a
-- flag on the other one.

-- Same reasoning as create-transit-views.sql, and the same omission it already
-- fixed there: without these the planner answers a tile request from the plain
-- `geo_places_geom_idx`, gets every feature in the tile envelope, and then
-- throws away everything that is not a car park or a tree. Measured over a
-- Tucson z14 tile, `parking_areas` read 18,866 rows to return 436 — 11,823
-- buffers, which is nothing once they are cached and 650 ms of random reads
-- when they are not. A partial index over exactly the view's predicate turns
-- that into a scan of the 436.
--
-- Trees and furniture are already fast at the zooms they draw at (z16-17 tiles
-- are small), so these are about the cold case and about the planner having an
-- honest row estimate for a jsonb predicate it cannot otherwise guess.
--
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_parking_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'area' AND tags->>'amenity' = 'parking';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_neighbourhood_centroid_idx
  ON geo_places USING gist (centroid)
  WHERE geom_type = 'point' AND tags->>'place' IN ('quarter', 'neighbourhood') AND name IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_trees_centroid_idx
  ON geo_places USING gist (centroid)
  WHERE geom_type = 'point' AND tags->>'natural' = 'tree';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_tree_rows_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'line' AND tags->>'natural' = 'tree_row';

-- Typed woods are a fifth of two million wood polygons, under every other
-- feature in a tile envelope.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_woods_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'area'
    AND (tags->>'natural' = 'wood' OR tags->>'landuse' = 'forest')
    AND tags ?| array['leaf_type', 'wood', 'genus', 'species', 'taxon'];

DROP INDEX CONCURRENTLY IF EXISTS geo_places_street_furniture_centroid_idx;

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_furniture_centroid_idx
  ON geo_places USING gist (centroid)
  WHERE geom_type = 'point'
    AND (tags->>'amenity' IN ('bench', 'waste_basket', 'recycling', 'waste_disposal',
                              'drinking_water', 'bicycle_parking', 'fountain')
         OR tags->>'leisure' = 'picnic_table'
         OR tags->>'highway' = 'street_lamp'
         OR tags->>'barrier' = 'bollard'
         OR tags->>'advertising' = 'billboard');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_fountain_areas_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'area' AND tags->>'amenity' = 'fountain';

-- The ways street_furniture turns each object to face. Its nearest-neighbour
-- search otherwise walks the full geom index past every building and landuse
-- polygon around a bench before it reaches a road.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_highway_lines_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'line' AND tags ? 'highway';

-- Only obstacles can shorten a rack row. The full geometry index also
-- visits every large route and boundary whose box covers the rack.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_rack_obstacles_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('line', 'area')
    AND (COALESCE(tags->>'building', 'no') NOT IN ('no', 'roof')
         OR tags->>'barrier' IN ('wall', 'retaining_wall', 'city_wall', 'fence', 'hedge'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_pitches_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'area' AND tags->>'leisure' = 'pitch';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_object_lines_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('line', 'area')
    AND (tags->>'barrier' IN ('fence', 'wall', 'retaining_wall', 'hedge', 'guard_rail', 'city_wall')
         OR (geom_type = 'line' AND tags->>'power' IN ('line', 'minor_line'))
         OR (geom_type = 'line' AND tags->>'electrified' = 'contact_line'
             AND tags->>'railway' IN ('rail', 'light_rail', 'tram', 'narrow_gauge', 'subway')
             AND COALESCE(tags->>'tunnel', 'no') = 'no'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_object_areas_geom_idx
  ON geo_places USING gist (geom)
  WHERE ((geom_type = 'area'
          AND ((tags->>'power' = 'generator' AND tags->>'generator:source' = 'solar')
               OR (tags->>'power' = 'plant' AND tags->>'plant:source' = 'solar')
               OR tags->>'landuse' = 'flowerbed'
               OR tags->>'natural' IN ('scrub', 'shrubbery')))
         OR (geom_type = 'point' AND tags->>'natural' = 'shrub'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_play_seating_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('point', 'line', 'area')
  AND (tags->>'leisure' IN ('playground', 'outdoor_seating') OR tags ? 'playground' OR tags ? 'outdoor_seating');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_wind_turbines_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('point', 'area')
  AND ((tags->>'power' = 'generator' AND tags->>'generator:source' = 'wind')
       OR tags->>'man_made' IN ('windmill', 'windpump'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_street_objects_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'point'
  AND (tags->>'emergency' = 'fire_hydrant' OR tags->>'amenity' IN ('post_box', 'bicycle_rental')
       OR tags->>'man_made' = 'flagpole');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_bleachers_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'area' AND tags->>'leisure' = 'bleachers';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_gantries_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type = 'line' AND tags->>'man_made' = 'gantry';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_bus_shelters_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('point', 'area')
  AND ((tags->>'highway' = 'bus_stop' AND tags->>'shelter' = 'yes')
       OR (tags->>'amenity' = 'shelter' AND tags->>'shelter_type' = 'public_transport'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_tall_structures_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('point', 'area')
  AND (tags->>'man_made' IN ('mast', 'chimney', 'water_tower', 'communications_tower')
       OR (tags->>'man_made' = 'tower' AND tags->>'tower:type' = 'communication'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_substations_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('point', 'line', 'area')
  AND tags->>'power' IN ('substation', 'transformer', 'portal', 'switch', 'compensator');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_golf_geom_idx
  ON geo_places USING gist (geom)
  WHERE (geom_type = 'area'
         AND tags->>'golf' IN ('tee', 'fairway', 'green', 'rough', 'heavy_rough', 'bunker',
                               'driving_range'))
     OR (geom_type = 'line' AND tags->>'golf' = 'hole')
     OR (geom_type = 'point' AND tags->>'golf' = 'pin');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_golf_tee_idx
  ON geo_places USING gist (ST_StartPoint(geom))
  WHERE geom_type = 'line' AND tags->>'golf' = 'hole' AND tags->>'ref' <> '';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_disc_golf_geom_idx
  ON geo_places USING gist (geom)
  WHERE (geom_type = 'line' AND tags->>'disc_golf' = 'hole')
     OR (geom_type = 'point' AND tags->>'disc_golf' = 'basket');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_disc_golf_tee_idx
  ON geo_places USING gist (ST_StartPoint(geom))
  WHERE geom_type = 'line' AND tags->>'disc_golf' = 'hole' AND tags->>'ref' <> '';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_piste_geom_idx
  ON geo_places USING gist (geom)
  WHERE tags ? 'piste:type' AND geom_type IN ('line', 'area');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_ski_area_geom_idx
  ON geo_places USING gist (geom)
  WHERE (geom_type = 'area' AND tags->>'landuse' = 'winter_sports')
     OR (geom_type = 'point' AND tags->>'aerialway' = 'pylon');

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_track_geom_idx
  ON geo_places USING gist (geom)
  WHERE geom_type IN ('area', 'line') AND tags->>'leisure' = 'track';

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_track_oval_idx
  ON geo_places USING gist (ST_Boundary(ST_ForcePolygonCCW(geom)))
  WHERE geom_type = 'area' AND tags->>'leisure' = 'track'
    AND area_m2 > 2000 AND ST_NRings(geom) = ST_NumGeometries(geom);

-- airfields: a few hundred thousand shapes, read whole at a refresh.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_airfield_geom_idx
  ON geo_places USING gist (geom)
  WHERE tags->>'aeroway' IN ('runway', 'taxiway', 'taxilane', 'apron', 'helipad', 'stopway', 'holding_position', 'parking_position');

-- indoor_features (create-indoor-views.sql) starts from these: a few hundred
-- thousand shapes of tens of millions, so its refresh is not a full scan.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_indoor_geom_idx ON geo_places USING GIST (geom)
  WHERE (tags ? 'level' OR tags ? 'repeat_on' OR tags ? 'indoor'
         OR tags->>'railway' = 'platform' OR tags->>'public_transport' = 'platform'
         OR tags->>'aeroway' = 'gate')
    AND COALESCE(tags->>'indoor', '') <> 'no';

-- Jet bridges join the indoor venue at their gate; most carry no indoor tags.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_jet_bridge_geom_idx ON geo_places USING GIST (geom)
  WHERE tags->>'aeroway' = 'jet_bridge';

-- fixtures and campus_labels (create-detail-views.sql) are stored views, so
-- nothing looks these rows up by place: the indexes exist for the refresh to
-- read instead of the whole table, and a btree is the cheapest to keep. Each
-- WHERE repeats part of its view's, which must go on implying it.
CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_fixtures_idx ON geo_places (osm_id)
  WHERE geom_type = 'point'
    AND (tags->>'railway' IN ('subway_entrance', 'train_station_entrance')
         OR tags->>'highway' = 'elevator'
         OR tags->>'entrance' IN ('main', 'yes', 'shop', 'secondary', 'service', 'staircase', 'exit'));

CREATE INDEX CONCURRENTLY IF NOT EXISTS geo_places_campus_idx ON geo_places (osm_id)
  WHERE geom_type = 'area'
    AND name IS NOT NULL
    AND admin_level IS NULL
    AND NOT tags ? 'building'
    AND (tags ? 'amenity' OR tags ? 'leisure' OR tags ? 'tourism' OR tags ? 'shop' OR tags->>'aeroway' = 'aerodrome'
         OR tags->>'landuse' IN ('retail', 'cemetery', 'religious', 'education', 'recreation_ground', 'military', 'village_green')
         OR (tags->>'landuse' IN ('residential', 'commercial', 'industrial') AND area_m2 < 1000000));
