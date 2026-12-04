-- =============================================================================
-- Road markings: the functions generate-road-markings.sql builds with
-- =============================================================================
-- Installed once before building (import/build-road-markings.ts does it, and
-- replicate-extract.sh where the queue's road test is missing), not by each
-- build: builds run side by side, and two sessions replacing the same function
-- fail each other with "tuple concurrently updated". Run in one transaction,
-- two installs take turns on advisory lock (5393739, 1).
-- =============================================================================
SELECT pg_advisory_xact_lock(5393739, 1);

-- Default lane width in metres by class.
CREATE OR REPLACE FUNCTION road_lane_width(class text) RETURNS float8
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN class IN ('motorway', 'trunk') THEN 3.6
    WHEN class IN ('motorway_link', 'trunk_link', 'primary') THEN 3.4
    WHEN class IN ('primary_link', 'secondary', 'secondary_link', 'tertiary', 'tertiary_link') THEN 3.3
    WHEN class = 'service' THEN 2.8
    WHEN class IN ('cycleway', 'path', 'footway') THEN 1.5
    ELSE 3.0
  END
$$;

-- A way no car drives on: a pedestrian street, a cycleway or a path. Built as
-- a road only where mapped like one (see road_is_marked_way).
CREATE OR REPLACE FUNCTION road_car_free(class text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT class IN ('pedestrian', 'cycleway', 'path', 'footway')
$$;

-- A way that meets streets without making a junction of them: a driveway or
-- alley, or a car-free way.
CREATE OR REPLACE FUNCTION road_minor(class text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT class = 'service' OR road_car_free(class)
$$;

-- A whole number from the front of a tag, or NULL.
CREATE OR REPLACE FUNCTION road_int(value text) RETURNS int
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT NULLIF(substring(value from '^\s*([0-9]{1,2})'), '')::int
$$;

-- 0 before 0, 1 after 1, and an S-curve between with level ends.
CREATE OR REPLACE FUNCTION road_smoothstep(t float8) RETURNS float8
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN t IS NULL OR t >= 1 THEN 1 WHEN t <= 0 THEN 0 ELSE t * t * (3 - 2 * t) END
$$;

-- A line offset sideways (positive to the left of its direction) by a profile
-- along it, `x` metres from its start of `len_m` (the way's mapped length):
--
--   target - (target - start) * (1 - S(x / ease))          its own taper
--          - res * (1 - S((x + res_at) / res_len))         the way before's, run on
--          + tail * S((x - len_m + tail_ease) / tail_ease) its far end's taper
--
-- S is a smoothstep, so a line leaves and joins its place without a kink, and
-- tapers that overlap add up to one curve. Offsets are in metres, `s` mercator
-- units to the metre. Where nothing eases the line is a plain offset curve.
-- `dir_s` and `dir_e`, where given, are the unit directions to offset square
-- to at the ends, halfway between this way's and the next's at a join, so
-- the lines of two ways meet rather than gap on the outside of a bend.
CREATE OR REPLACE FUNCTION road_profile(line geometry, s float8, len_m float8, target float8, start float8, ease float8,
                                        res float8, res_at float8, res_len float8, tail float8, tail_ease float8,
                                        dir_s float8[] DEFAULT NULL, dir_e float8[] DEFAULT NULL)
RETURNS geometry LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  d1 float8 := CASE WHEN start IS NOT NULL AND ease > 0 AND abs(target - start) > 0.01 THEN target - start ELSE 0 END;
  d2 float8 := CASE WHEN res IS NOT NULL AND res_len > res_at AND abs(res) > 0.01 THEN res ELSE 0 END;
  d3 float8 := CASE WHEN tail IS NOT NULL AND tail_ease > 0 AND abs(tail) > 0.05 THEN tail ELSE 0 END;
  -- The stretch, as fractions of the line, where anything eases.
  e1 float8;
  t0 float8;
  step float8;
  pts geometry[];
  out geometry[] := '{}';
  piece geometry;
  n int;
  i int;
  f float8;
  dx float8;
  dy float8;
  dl float8;
  a float8;
  b float8;
  u float8[];
  k float8;
BEGIN
  IF line IS NULL OR len_m IS NULL OR len_m <= 0 OR ST_Length(line) = 0 OR GeometryType(line) <> 'LINESTRING' THEN RETURN NULL; END IF;
  -- Arithmetic leaves 1e-16 where an offset is nil, which GEOS fails to offset by.
  IF abs(target) < 1e-6 THEN target := 0; END IF;
  e1 := least(1, greatest(CASE WHEN d1 <> 0 THEN ease ELSE 0 END, CASE WHEN d2 <> 0 THEN res_len - res_at ELSE 0 END) / len_m);
  t0 := CASE WHEN d3 <> 0 THEN greatest(0, 1 - tail_ease / len_m) ELSE 1 END;
  step := greatest(0.5, least(CASE WHEN d1 <> 0 THEN ease ELSE 'Infinity' END, CASE WHEN d2 <> 0 THEN res_len ELSE 'Infinity' END,
                              CASE WHEN d3 <> 0 THEN tail_ease ELSE 'Infinity' END, 'Infinity') / 12) / len_m;
  -- Head [0, e1], middle [e1, t0], tail [t0, 1]; where head and tail meet, one.
  FOR a, b IN SELECT * FROM (VALUES (0::float8, CASE WHEN e1 >= t0 THEN 1 ELSE e1 END), (e1, t0), (t0, CASE WHEN e1 >= t0 THEN 0 ELSE 1 END)) v(va, vb)
              WHERE vb - va > 1e-9 LOOP
    piece := ST_LineSubstring(line, a, b);
    IF a >= e1 AND b <= t0 THEN
      -- Nothing eases here: GEOS draws it.
      piece := road_offset(piece, target * s);
      IF piece IS NULL OR GeometryType(piece) <> 'LINESTRING' THEN RETURN NULL; END IF;
      out := out || ARRAY(SELECT ST_SetSRID(geom, 0) FROM ST_DumpPoints(piece) ORDER BY path);
      CONTINUE;
    END IF;
    pts := ARRAY(SELECT geom FROM ST_DumpPoints(ST_Segmentize(piece, step * ST_Length(line))) ORDER BY path);
    n := array_length(pts, 1);
    dl := 0;
    FOR i IN 1..n LOOP
      IF i > 1 THEN dl := dl + ST_Distance(pts[i - 1], pts[i]); END IF;
      dx := ST_X(pts[least(i + 1, n)]) - ST_X(pts[greatest(i - 1, 1)]);
      dy := ST_Y(pts[least(i + 1, n)]) - ST_Y(pts[greatest(i - 1, 1)]);
      IF dx = 0 AND dy = 0 THEN CONTINUE; END IF;
      f := COALESCE(a + (b - a) * dl / nullif(ST_Length(piece), 0), a);
      k := road_profile_at(f * len_m, len_m, target, d1, ease, d2, res_at, res_len, d3, tail_ease) * s / sqrt(dx * dx + dy * dy);
      out := out || ST_MakePoint(ST_X(pts[i]) - dy * k, ST_Y(pts[i]) + dx * k);
    END LOOP;
  END LOOP;
  IF array_length(out, 1) < 2 THEN RETURN NULL; END IF;
  -- Square to the join, at the same distance from both ways.
  FOREACH f IN ARRAY ARRAY[0, 1]::float8[] LOOP
    u := CASE WHEN f = 0 THEN dir_s ELSE dir_e END;
    CONTINUE WHEN u IS NULL;
    pts := ARRAY[ST_LineInterpolatePoint(line, f), ST_LineInterpolatePoint(line, CASE WHEN f = 0 THEN least(1, 0.5 * s / ST_Length(line)) ELSE greatest(0, 1 - 0.5 * s / ST_Length(line)) END)];
    dx := abs(ST_X(pts[2]) - ST_X(pts[1])) + abs(ST_Y(pts[2]) - ST_Y(pts[1]));
    CONTINUE WHEN dx = 0;
    -- cos of the angle between the way's own end and the shared direction
    k := (u[1] * (ST_X(pts[2]) - ST_X(pts[1])) + u[2] * (ST_Y(pts[2]) - ST_Y(pts[1]))) / ST_Distance(pts[1], pts[2]) * CASE WHEN f = 0 THEN 1 ELSE -1 END;
    CONTINUE WHEN k < 0.7;
    k := road_profile_at(f * len_m, len_m, target, d1, ease, d2, res_at, res_len, d3, tail_ease) * s / k;
    IF f = 0 THEN out[1] := ST_MakePoint(ST_X(pts[1]) - u[2] * k, ST_Y(pts[1]) + u[1] * k);
    ELSE out[array_length(out, 1)] := ST_MakePoint(ST_X(pts[1]) - u[2] * k, ST_Y(pts[1]) + u[1] * k); END IF;
  END LOOP;
  RETURN ST_RemoveRepeatedPoints(ST_SetSRID(ST_MakeLine(out), ST_SRID(line)));
END
$$;

-- The offset road_profile draws at `x` metres, given its terms.
CREATE OR REPLACE FUNCTION road_profile_at(x float8, len_m float8, target float8, d1 float8, ease float8, d2 float8, res_at float8,
                                           res_len float8, d3 float8, tail_ease float8)
RETURNS float8 LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT target - CASE WHEN d1 <> 0 THEN d1 * (1 - road_smoothstep(x / ease)) ELSE 0 END
                - CASE WHEN d2 <> 0 THEN d2 * (1 - road_smoothstep((x + res_at) / res_len)) ELSE 0 END
                + CASE WHEN d3 <> 0 THEN d3 * road_smoothstep((x - len_m + tail_ease) / tail_ease) ELSE 0 END
$$;

-- How far a way's taper moved the line that ends up at offset `p`, read
-- between the lines whose moves are known (`pos`, `disp`), and held past the
-- outermost.
CREATE OR REPLACE FUNCTION road_field(pos float8[], disp float8[], p float8) RETURNS float8
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  lo int;
  hi int;
  i int;
BEGIN
  IF pos IS NULL OR p IS NULL THEN RETURN 0; END IF;
  -- `pos` is sorted; the nearest at or below `p` and at or above it.
  FOR i IN 1..array_length(pos, 1) LOOP
    IF pos[i] <= p THEN lo := i; END IF;
    IF pos[i] >= p AND hi IS NULL THEN hi := i; END IF;
  END LOOP;
  IF lo IS NULL THEN RETURN COALESCE(disp[hi], 0); END IF;
  IF hi IS NULL OR pos[hi] = pos[lo] THEN RETURN COALESCE(disp[lo], 0); END IF;
  RETURN COALESCE(disp[lo] + (disp[hi] - disp[lo]) * (p - pos[lo]) / (pos[hi] - pos[lo]), 0);
END
$$;

-- How far the tapers have the line headed for offset `p` still to go, `x`
-- metres along a way (see road_profile), from its own, the way before's and
-- the one at its end (`epos`, `edisp` over `ease_e`).
DROP FUNCTION IF EXISTS road_moved(float8[], float8[], float8, float8[], float8[], float8, float8, float8, float8);
CREATE OR REPLACE FUNCTION road_moved(pos float8[], disp float8[], ease float8, res_pos float8[], res_disp float8[],
                                      res_at float8, res_len float8, p float8, x float8,
                                      epos float8[], edisp float8[], ease_e float8, len_m float8)
RETURNS float8 LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  d float8 := 0;
BEGIN
  IF pos IS NOT NULL OR res_pos IS NOT NULL THEN
    d := road_field(pos, disp, p);
    d := -d * (1 - road_smoothstep(x / nullif(ease, 0)))
         - road_field(res_pos, res_disp, p - d) * (1 - road_smoothstep((x + res_at) / nullif(res_len, 0)));
  END IF;
  IF epos IS NOT NULL THEN
    d := d + road_field(epos, edisp, p) * road_smoothstep((x - len_m + ease_e) / nullif(ease_e, 0));
  END IF;
  RETURN d;
END
$$;

-- A line cut into dashes `dash` metres long, a whole number of `period`s
-- along the `len_m` metres of its way, so a dash starts at each end of every
-- way and the pattern runs on across a join; none outside fractions `from_f`
-- to `to_f`.
DROP FUNCTION IF EXISTS road_dashes(geometry, float8, float8, float8, float8);
CREATE OR REPLACE FUNCTION road_dashes(line geometry, len_m float8, period float8, dash float8, from_f float8, to_f float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_Collect(ST_LineSubstring(line, greatest(f0, from_f), least(f1, to_f)) ORDER BY k)
  FROM (SELECT greatest(1, round(len_m / period))::int as n WHERE len_m > 0 AND line IS NOT NULL) c,
       generate_series(0, c.n - 1) k,
       LATERAL (SELECT k::float8 / c.n as f0, least(1, k::float8 / c.n + dash / len_m) as f1) f
  WHERE least(f1, to_f) > greatest(f0, from_f)
$$;

-- ST_OffsetCurve, or NULL for the self-crossing ways GEOS refuses to offset.
CREATE OR REPLACE FUNCTION road_offset(line geometry, distance float8) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
BEGIN
  RETURN ST_OffsetCurve(line, distance, 'join=round quad_segs=2');
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END
$$;

-- A way's corners rounded off, so a curve mapped as a few straight pieces
-- draws as a curve: each run between pinned vertices (`pins`, where something
-- else meets the way) is cut into pieces of at most `step` and corner-cut,
-- which bends it within half a step of each corner. Pins and ends stay put.
CREATE OR REPLACE FUNCTION road_smooth(line geometry, pins geometry, step float8) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  pts geometry[] := ARRAY(SELECT geom FROM ST_DumpPoints(line) ORDER BY path);
  n int := array_length(pts, 1);
  out geometry[] := pts[1:1];
  run geometry[] := pts[1:1];
  i int;
BEGIN
  IF n IS NULL OR n < 3 OR GeometryType(line) <> 'LINESTRING' THEN RETURN line; END IF;
  FOR i IN 2..n LOOP
    run := run || pts[i];
    IF i = n OR (pins IS NOT NULL AND ST_DWithin(pts[i], pins, step * 1e-4)) THEN
      out := out || CASE WHEN array_length(run, 1) < 3 THEN pts[i:i] ELSE (ARRAY(
        SELECT geom FROM ST_DumpPoints(ST_Simplify(ST_ChaikinSmoothing(ST_Segmentize(ST_MakeLine(run), step), 3, true), step * 1e-3))
        ORDER BY path))[2:] END;
      run := pts[i:i];
    END IF;
  END LOOP;
  IF array_length(out, 1) < 2 THEN RETURN line; END IF;
  RETURN ST_SetSRID(ST_MakeLine(out), ST_SRID(line));
EXCEPTION WHEN OTHERS THEN
  RETURN line;
END
$$;

-- The line halfway between two drawn the same way, point for point by
-- fraction along each, in `n` pieces.
CREATE OR REPLACE FUNCTION road_mean(a geometry, b geometry, n int) RETURNS geometry
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_SetSRID(ST_MakeLine(array_agg(ST_MakePoint((ST_X(pa) + ST_X(pb)) / 2, (ST_Y(pa) + ST_Y(pb)) / 2) ORDER BY i)), ST_SRID(a))
  FROM generate_series(0, n) i,
       LATERAL (SELECT ST_LineInterpolatePoint(a, i::float8 / n) as pa, ST_LineInterpolatePoint(b, i::float8 / n) as pb) p
$$;

-- A line drawn in to within `reach` of `spine` wherever it strays further, in
-- pieces of at most `step`. How far each point moves is the most any point
-- within `ease` either side has to, averaged over the same span, so the line
-- bends in smoothly and never ends up further out than `reach`. Its ends stay
-- put.
CREATE OR REPLACE FUNCTION road_pull(line geometry, spine geometry, reach float8, step float8, ease int DEFAULT 6) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  g geometry := ST_Segmentize(line, step);
  n int := ST_NPoints(g);
  x float8[]; y float8[]; ux float8[]; uy float8[]; d float8[]; m float8[]; wide float8[]; mv float8[];
  q geometry; t float8;
  i int; k int;
BEGIN
  IF n < 3 THEN RETURN line; END IF;
  SELECT array_agg(ST_X(p.geom) ORDER BY p.path[1]), array_agg(ST_Y(p.geom) ORDER BY p.path[1]) INTO x, y FROM ST_DumpPoints(g) p;
  ux := array_fill(0::float8, ARRAY[n]); uy := ux; d := ux; m := ux; wide := ux; mv := ux;
  FOR i IN 2..n - 1 LOOP
    q := ST_ClosestPoint(spine, ST_SetSRID(ST_MakePoint(x[i], y[i]), ST_SRID(line)));
    d[i] := sqrt((x[i] - ST_X(q)) ^ 2 + (y[i] - ST_Y(q)) ^ 2);
    IF d[i] > 0 THEN ux[i] := (ST_X(q) - x[i]) / d[i]; uy[i] := (ST_Y(q) - y[i]) / d[i]; END IF;
    m[i] := greatest(0, d[i] - reach);
  END LOOP;
  FOR i IN 1..n LOOP
    FOR k IN greatest(1, i - ease)..least(n, i + ease) LOOP wide[i] := greatest(wide[i], m[k]); END LOOP;
  END LOOP;
  FOR i IN 2..n - 1 LOOP
    t := 0;
    FOR k IN i - ease..i + ease LOOP t := t + wide[greatest(1, least(n, k))]; END LOOP;
    -- held to nothing at the ends, which stay where the way meets its street
    mv[i] := least(d[i], t / (2 * ease + 1)) * least(1, (i - 1)::float8 / ease, (n - i)::float8 / ease);
  END LOOP;
  RETURN ST_SetSRID(ST_MakeLine(ARRAY(SELECT ST_MakePoint(x[o] + ux[o] * mv[o], y[o] + uy[o] * mv[o]) FROM generate_series(1, n) o ORDER BY o)), ST_SRID(line));
END
$$;

-- The area between two lines drawn the same way; NULL if they do not make a
-- polygon.
CREATE OR REPLACE FUNCTION road_between(l geometry, r geometry) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
BEGIN
  RETURN ST_CollectionExtract(ST_MakeValid(ST_MakePolygon(ST_AddPoint(ST_MakeLine(l, ST_Reverse(r)), ST_StartPoint(l)))), 3);
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END
$$;

-- The carriageway between two kerb lines, rounded off at its far end, where
-- the kerbs end at `far_l` and `far_r`.
CREATE OR REPLACE FUNCTION road_body(left_kerb geometry, right_kerb geometry, far_l geometry, far_r geometry)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_Union(road_between(left_kerb, right_kerb),
                  ST_Buffer(ST_LineInterpolatePoint(ST_MakeLine(far_l, far_r), 0.5), ST_Distance(far_l, far_r) / 2, 8))
$$;

-- A length in metres from a width-style tag ("3.5", "3.5 m", "12 ft"), or NULL.
CREATE OR REPLACE FUNCTION road_metres(value text) RETURNS float8
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN value ~ '^\s*[0-9]+(\.[0-9]+)?\s*m?\s*$' THEN substring(value from '[0-9]+(?:\.[0-9]+)?')::float8
    WHEN value ~ '^\s*[0-9]+(\.[0-9]+)?\s*(ft|'')\s*$' THEN substring(value from '[0-9]+(?:\.[0-9]+)?')::float8 * 0.3048
  END
$$;

-- How far up the road hierarchy a class sits; a stop sign on a junction node
-- binds the approaches below the top.
CREATE OR REPLACE FUNCTION road_rank(class text) RETURNS int
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN class IN ('motorway', 'motorway_link') THEN 7
    WHEN class IN ('trunk', 'trunk_link') THEN 6
    WHEN class IN ('primary', 'primary_link') THEN 5
    WHEN class IN ('secondary', 'secondary_link') THEN 4
    WHEN class IN ('tertiary', 'tertiary_link') THEN 3
    WHEN class IN ('unclassified', 'residential', 'busway') THEN 2
    ELSE 1
  END
$$;

-- Metres of carriageway a parking lane takes on one side (OSM's left/right).
CREATE OR REPLACE FUNCTION road_parking_width(tags jsonb, side text) RETURNS float8
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN v IN ('lane', 'parallel', 'diagonal', 'perpendicular', 'marked') THEN
      CASE COALESCE(o, v) WHEN 'diagonal' THEN 4.5 WHEN 'perpendicular' THEN 5.0 ELSE 2.4 END
    WHEN v = 'half_on_kerb' THEN 1.2
    ELSE 0
  END
  FROM (SELECT COALESCE(tags->>('parking:' || side), tags->>'parking:both',
                        tags->>('parking:lane:' || side), tags->>'parking:lane:both') as v,
               COALESCE(tags->>('parking:' || side || ':orientation'), tags->>'parking:both:orientation') as o) t
$$;

-- The stall marks of a parking lane on one side (OSM's left/right), as
-- {metres between them, cotangent of their angle to the kerb, 1 for short
-- ticks only}, or NULL where none are painted: angled stalls unless
-- markings=no, parallel ones in full where marked, and short ticks a car
-- length apart along a parallel lane nobody said is unmarked.
CREATE OR REPLACE FUNCTION road_parking_marks(tags jsonb, side text) RETURNS float8[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN m = 'no' THEN NULL
    WHEN COALESCE(o, v) = 'diagonal' THEN ARRAY[3.1, 0.577, 0]
    WHEN COALESCE(o, v) = 'perpendicular' THEN ARRAY[2.7, 0, 0]
    WHEN m = 'yes' OR v = 'marked' THEN ARRAY[6.1, 0, 0]
    WHEN v IN ('lane', 'parallel') AND COALESCE(o, 'parallel') = 'parallel' THEN ARRAY[6.1, 0, 1]
  END
  FROM (SELECT COALESCE(tags->>('parking:' || side), tags->>'parking:both', tags->>('parking:lane:' || side), tags->>'parking:lane:both') as v,
               COALESCE(tags->>('parking:' || side || ':orientation'), tags->>'parking:both:orientation') as o,
               COALESCE(tags->>('parking:' || side || ':markings'), tags->>'parking:both:markings') as m) t
$$;

-- A bike lane on one side (OSM's left/right): {metres including any painted
-- buffer, metres of buffer, 1 if a track}. In the Americas a track on a street
-- is a parking-protected lane on the carriageway, so it is paved and painted.
CREATE OR REPLACE FUNCTION road_bike(tags jsonb, side text, oneway boolean, americas boolean) RETURNS float8[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN v IN ('lane', 'exclusive_lane', 'opposite_lane') THEN ARRAY[COALESCE(w, 1.6) + b, b, 0]
    -- On a segregated car-free way the cyclists' half is set off by a line.
    WHEN v IN ('track', 'opposite_track') AND road_car_free(tags->>'highway') THEN ARRAY[COALESCE(w, 1.8) + b, b, 0]
    WHEN v IN ('track', 'opposite_track') AND americas THEN ARRAY[COALESCE(w, 1.8) + greatest(b, 0.9), greatest(b, 0.9), 1]
    ELSE ARRAY[0, 0, 0]::float8[]
  END
  FROM (
    SELECT v, road_metres(COALESCE(tags->>('cycleway:' || side || ':width'), tags->>'cycleway:both:width')) as w,
           COALESCE(road_metres(bv), CASE WHEN bv = 'yes' THEN 0.9 END, 0) as b
    FROM (SELECT COALESCE(tags->>('cycleway:' || side), tags->>'cycleway:both',
                   CASE WHEN side = 'right' AND tags->>'cycleway' NOT IN ('opposite_lane', 'opposite_track') THEN tags->>'cycleway'
                        WHEN side = 'left' AND (NOT oneway OR tags->>'cycleway' IN ('opposite_lane', 'opposite_track')) THEN tags->>'cycleway' END) as v,
                 COALESCE(tags->>('cycleway:' || side || ':buffer'), tags->>'cycleway:both:buffer', tags->>'cycleway:buffer') as bv) a
  ) t
$$;

-- A bike lane's tags with a buffer added where none is tagged but a barred
-- area is marked on its traffic side as its rider sees it: the right when the
-- kerb is on their left. The rider runs against the way in a contraflow lane,
-- and on the left of a two-way street.
CREATE OR REPLACE FUNCTION road_bike_barred(tags jsonb, side text, oneway boolean) RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN NOT tags ?| ARRAY['cycleway:' || side || ':marking:left', 'cycleway:' || side || ':marking:right',
                                     'cycleway:both:marking:left', 'cycleway:both:marking:right']
                OR tags ?| ARRAY['cycleway:' || side || ':buffer', 'cycleway:both:buffer', 'cycleway:buffer'] THEN tags
              WHEN CASE WHEN (side = 'left') = NOT (COALESCE(COALESCE(tags->>('cycleway:' || side), tags->>'cycleway:both', tags->>'cycleway')
                                                               IN ('opposite_lane', 'opposite_track'), false)
                                                   OR COALESCE(tags->>('cycleway:' || side || ':oneway'), '') = '-1'
                                                   OR (side = 'left' AND NOT oneway AND COALESCE(tags->>'cycleway:left:oneway', '-1') = '-1'))
                        THEN 'barred_area' IN (tags->>('cycleway:' || side || ':marking:right'), tags->>'cycleway:both:marking:right')
                        ELSE 'barred_area' IN (tags->>('cycleway:' || side || ':marking:left'), tags->>'cycleway:both:marking:left') END
                THEN tags || jsonb_build_object('cycleway:' || side || ':buffer', 'yes')
              ELSE tags END
$$;

-- The bus lanes among `n` lanes, numbered left to right as traffic sees them:
-- from a per-lane `bus:lanes` list, else a count of them at the kerb.
CREATE OR REPLACE FUNCTION road_bus_lanes(per_lane text, kerb_count int, n int) RETURNS int[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN n > 0 AND per_lane IS NOT NULL AND array_length(string_to_array(per_lane, '|'), 1) = n
      THEN ARRAY(SELECT i::int FROM unnest(string_to_array(per_lane, '|')) WITH ORDINALITY u(v, i) WHERE trim(v) = 'designated')
    WHEN kerb_count BETWEEN 1 AND n THEN ARRAY(SELECT generate_series(n - kerb_count + 1, n))
    ELSE '{}'::int[]
  END
$$;

-- Whether a lane divider stood at offset `o` on the way before: strictly
-- between its centre line `split` and its outer edge `edge`, a whole number of
-- lanes `lane_w` from the centre.
CREATE OR REPLACE FUNCTION road_was_divider(o float8, split float8, edge float8, lane_w float8) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT COALESCE(abs(o - split) > 0.2 AND abs(o - edge) > 0.2 AND sign(o - split) = sign(edge - split)
                  AND abs(o - split) < abs(edge - split)
                  AND abs(abs(o - split) / lane_w - round(abs(o - split) / lane_w)) * lane_w < 0.2, false)
$$;

-- A kerb line faired: cut into pieces of at most a metre and run three times through a
-- moving average `h` metres either side, which irons out the bumps and
-- notches a few metres long that ways joining at different widths leave,
-- while a taper tens of metres long keeps its shape. A bump goes out and back,
-- so the kerb heads the same way h to 2h metres before and after it; a corner
-- turns, and is left as built where that turn passes `turn` degrees. No point
-- moves more than `dmax` metres.
CREATE OR REPLACE FUNCTION road_fair_ring(ring geometry, s float8, h int DEFAULT 6, turn float8 DEFAULT 40, dmax float8 DEFAULT 2.5) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  g geometry := ST_Segmentize(ring, s);
  -- The ring closes on its first point; that one is not counted twice.
  n int := ST_NPoints(g) - 1;
  x float8[]; y float8[]; sx float8[]; sy float8[]; w float8[]; k float8[];
  cx float8; cy float8; cw float8; a float8; d float8; m float8;
  i int; j int; pass int;
BEGIN
  IF n < 16 * h OR ST_Length(ring) < 16 * h * s THEN RETURN ring; END IF;
  SELECT array_agg(ST_X(p.geom) ORDER BY p.path[1]), array_agg(ST_Y(p.geom) ORDER BY p.path[1])
  INTO x, y FROM ST_DumpPoints(g) p WHERE p.path[1] <= n;
  -- Three passes of a moving average 2h + 1 points wide, round the ring.
  sx := x; sy := y;
  FOR pass IN 1..3 LOOP
    cx := 0; cy := 0;
    FOR j IN -h..h LOOP
      cx := cx + sx[((j % n) + n) % n + 1]; cy := cy + sy[((j % n) + n) % n + 1];
    END LOOP;
    DECLARE ox float8[] := sx; oy float8[] := sy;
    BEGIN
      FOR i IN 1..n LOOP
        sx[i] := cx / (2 * h + 1); sy[i] := cy / (2 * h + 1);
        cx := cx + ox[((i + h) % n) + 1] - ox[((i - h - 1) % n + n) % n + 1];
        cy := cy + oy[((i + h) % n) + 1] - oy[((i - h - 1) % n + n) % n + 1];
      END LOOP;
    END;
  END LOOP;
  -- How far each point may move: none where the kerb turns between h..2h
  -- behind and h..2h ahead, nor past dmax.
  w := array_fill(0::float8, ARRAY[n]);
  FOR i IN 1..n LOOP
    a := atan2(y[(i + 2 * h - 1) % n + 1] - y[(i + h - 1) % n + 1], x[(i + 2 * h - 1) % n + 1] - x[(i + h - 1) % n + 1])
       - atan2(y[((i - h - 1) % n + n) % n + 1] - y[((i - 2 * h - 1) % n + n) % n + 1],
               x[((i - h - 1) % n + n) % n + 1] - x[((i - 2 * h - 1) % n + n) % n + 1]);
    d := degrees(abs(atan2(sin(a), cos(a))));
    m := sqrt((sx[i] - x[i]) ^ 2 + (sy[i] - y[i]) ^ 2) / s;
    w[i] := least(1, greatest(0, 1 - d / turn)) * least(1, greatest(0, (dmax - m) / (0.5 * dmax)));
  END LOOP;
  -- and that eased in and out over h either side.
  k := w; cw := 0;
  FOR j IN -h..h LOOP cw := cw + w[((j % n) + n) % n + 1]; END LOOP;
  FOR i IN 1..n LOOP
    k[i] := cw / (2 * h + 1);
    cw := cw + w[((i + h) % n) + 1] - w[((i - h - 1) % n + n) % n + 1];
  END LOOP;
  RETURN (SELECT ST_MakeLine(array_agg(ST_SetSRID(ST_MakePoint(x[q] + (sx[q] - x[q]) * k[q], y[q] + (sy[q] - y[q]) * k[q]), ST_SRID(ring)) ORDER BY o))
          FROM generate_series(1, n + 1) o, LATERAL (SELECT (o - 1) % n + 1 as q) e);
END
$$;

-- Every kerb of a carriageway faired (see road_fair_ring).
CREATE OR REPLACE FUNCTION road_fair(g geometry, s float8) RETURNS geometry
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT COALESCE(ST_CollectionExtract(ST_MakeValid(ST_Collect(poly)), 3), g)
  FROM (
    SELECT ST_MakePolygon(max(r.ring) FILTER (WHERE r.k = 0),
                          COALESCE(array_remove(array_agg(r.ring ORDER BY r.k) FILTER (WHERE r.k > 0), NULL), '{}'::geometry[])) as poly
    FROM ST_Dump(g) p,
         LATERAL (SELECT d.path[1] as k, road_fair_ring(ST_ExteriorRing(d.geom), s, 10, 40, 3) as ring FROM ST_DumpRings(p.geom) d) r
    GROUP BY p.path
  ) f
$$;

-- A band of road `from_offset`..`to_offset` to the left of the line.
CREATE OR REPLACE FUNCTION road_strip(line geometry, from_offset float8, to_offset float8) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
BEGIN
  RETURN ST_Buffer(road_offset(line, (from_offset + to_offset) / 2), abs(to_offset - from_offset) / 2, 'endcap=flat join=mitre mitre_limit=2');
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END
$$;

-- The band between two lines drawn by road_profile, from offsets `a` and `b`
-- (each eased from `a0`, `b0`, moved by `ra`, `rb` from the way before, and
-- by `ta`, `tb` toward its end): a lane that follows a tapering kerb.
DROP FUNCTION IF EXISTS road_profile_band(geometry, float8, float8, float8, float8, float8, float8, float8, float8, float8, float8, float8,
                                           float8, float8, float8[], float8[]);
CREATE OR REPLACE FUNCTION road_profile_band(line geometry, s float8, len_m float8, a float8, a0 float8, b float8, b0 float8, ease float8,
                                             ra float8, rb float8, res_at float8, res_len float8, ta float8, tb float8, tail_ease float8,
                                             dir_s float8[] DEFAULT NULL, dir_e float8[] DEFAULT NULL)
RETURNS geometry LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
BEGIN
  RETURN road_between(road_profile(line, s, len_m, a, a0, ease, ra, res_at, res_len, ta, tail_ease, dir_s, dir_e),
                      road_profile(line, s, len_m, b, b0, ease, rb, res_at, res_len, tb, tail_ease, dir_s, dir_e));
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END
$$;

-- Where a line at offset `o` beside the traffic lanes (a bike lane's, or a
-- parking lane's) starts when its road eases in from the way before: a bike
-- lane keeps its place beside the traffic (`at_kerb` false) and a track or a
-- parking lane its place at the kerb, held between the kerb and the traffic
-- lanes there, so neither squeezes those lanes nor steps across at the join.
CREATE OR REPLACE FUNCTION road_side_start(o float8, kerb float8, edge float8, prev_kerb float8, prev_edge float8, at_kerb boolean)
RETURNS float8 LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN kerb <= edge THEN least(prev_edge, greatest(prev_kerb, st)) ELSE greatest(prev_edge, least(prev_kerb, st)) END
  FROM (SELECT CASE WHEN at_kerb THEN prev_kerb + o - kerb ELSE prev_edge + o - edge END as st) t
$$;

-- Where lane divider `i` of `n` (0 the split, `n` the kerb-side edge) stood on
-- the road before, lanes counted outward from `split` toward `edge` at `lw`. A
-- lane opening at the centre keeps the dividers counted from the kerb where they
-- were; one opening at the kerb keeps those counted from the centre.
CREATE OR REPLACE FUNCTION road_divider_start(i int, n int, split float8, edge float8, lw float8, opens_kerb boolean)
RETURNS float8 LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN edge <= split
    THEN greatest(edge, least(split, CASE WHEN opens_kerb THEN split - i * lw ELSE edge + (n - i) * lw END))
    ELSE least(edge, greatest(split, CASE WHEN opens_kerb THEN split + i * lw ELSE edge - (n - i) * lw END)) END
$$;

-- The part of `g` inside the box (or outside it), as `dim` (2 lines, 3
-- polygons). A scoped build cuts live rows it did not make, and GEOS refuses
-- some invalid polygons outright; those are repaired and cut again rather
-- than failing the whole box.
CREATE OR REPLACE FUNCTION road_clip(g geometry, box geometry, inside boolean, dim int) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
BEGIN
  RETURN ST_CollectionExtract(CASE WHEN inside THEN ST_Intersection(g, box) ELSE ST_Difference(g, box) END, dim);
EXCEPTION WHEN OTHERS THEN
  g := ST_MakeValid(g);
  RETURN ST_CollectionExtract(CASE WHEN inside THEN ST_Intersection(g, box) ELSE ST_Difference(g, box) END, dim);
END
$$;

-- Where a `placement` value ("left_of:2", "middle_of:1", "right_of:3") puts the
-- way, as an offset: lanes counted from `edge`, the left edge of the first lane
-- as its traffic sees it, stepping `dir` (-1 rightward along the way, +1 for
-- lanes running against it). NULL for "transition", a lane past the `lanes`
-- there are, or anything else.
CREATE OR REPLACE FUNCTION road_place(value text, edge float8, lane_w float8, dir int, lanes int) RETURNS float8
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT edge + dir * lane_w * CASE split_part(v, ':', 1)
    WHEN 'left_of' THEN n - 1 WHEN 'right_of' THEN n WHEN 'middle_of' THEN n - 0.5 END
  FROM (SELECT trim(value) as v) t, LATERAL (SELECT road_int(split_part(t.v, ':', 2)) as n) c
  WHERE t.v ~ '^(left_of|right_of|middle_of):[0-9]+$' AND n BETWEEN 1 AND lanes
$$;

-- Turn bays in a turn:lanes list of `n` lanes: {lanes at the left that only
-- turn left, lanes at the right that only turn right}. Through traffic keeps
-- to the lanes between, and those are what line up across a junction.
CREATE OR REPLACE FUNCTION road_turn_bays(turns text, n int) RETURNS int[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  WITH l AS (
    SELECT i, v ~ '(^|;)\s*(left|sharp_left|slight_left|reverse)\s*(;|$)' AND v !~ 'through|right' as lo,
              v ~ '(^|;)\s*(right|sharp_right|slight_right)\s*(;|$)' AND v !~ 'through|left|reverse' as ro
    FROM unnest(string_to_array(turns, '|')) WITH ORDINALITY u(v, i)
  ),
  b AS (
    SELECT COALESCE((SELECT min(i) FROM l WHERE NOT lo), n + 1)::int - 1 as lb,
           n - COALESCE((SELECT max(i) FROM l WHERE NOT ro), 0)::int as rb
  )
  SELECT CASE WHEN turns IS NULL OR n < 2 OR array_length(string_to_array(turns, '|'), 1) <> n OR lb + rb >= n
              THEN ARRAY[0, 0] ELSE ARRAY[lb, rb] END
  FROM b
$$;

-- A way road markings are built from: a street or road class above a track,
-- at grade, and a service road only where someone mapped its lanes (there are
-- more of those than of every other class together). A paved car-free way
-- counts where it is mapped like a road: with lanes, with a bike lane or
-- track along a pedestrian street or path, or a bikeway at least 4 m wide.
CREATE OR REPLACE FUNCTION road_is_marked_way(tags jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT COALESCE(tags->>'tunnel', 'no') = 'no'
    AND COALESCE(tags->>'area', 'no') <> 'yes'
    AND (
      (tags->>'highway' IN ('motorway', 'motorway_link', 'trunk', 'trunk_link', 'primary', 'primary_link',
                            'secondary', 'secondary_link', 'tertiary', 'tertiary_link', 'unclassified',
                            'residential', 'living_street', 'service', 'busway')
       AND (tags->>'highway' <> 'service' OR tags ?| ARRAY['lanes', 'lane_markings', 'width', 'width:carriageway']))
      OR (tags->>'highway' IN ('pedestrian', 'cycleway', 'path', 'footway')
          AND COALESCE(tags->>'footway', tags->>'cycleway', tags->>'path', '') NOT IN ('sidewalk', 'crossing', 'access_aisle', 'traffic_island', 'link', 'sidepath')
          AND NOT tags ? 'crossing' AND COALESCE(tags->>'is_sidepath', 'no') = 'no'
          AND COALESCE(tags->>'surface', 'paved') IN ('paved', 'asphalt', 'concrete', 'concrete:plates', 'concrete:lanes', 'chipseal')
          AND ((tags ? 'lanes' AND tags->>'highway' <> 'footway')
               OR (tags->>'highway' <> 'cycleway'
                   AND ARRAY[tags->>'cycleway', tags->>'cycleway:left', tags->>'cycleway:right', tags->>'cycleway:both']
                       && ARRAY['lane', 'track', 'opposite_lane', 'opposite_track'])
               OR ((tags->>'highway' = 'cycleway' OR tags->>'bicycle' = 'designated')
                   AND substring(replace(tags->>'width', ',', '.') from '^\s*([0-9]+(?:\.[0-9]+)?)\s*m?\s*$')::float8 >= 4)))
    )
$$;

-- The unit direction {x, y} of a line at fraction `t`, over `reach` units
-- either side.
CREATE OR REPLACE FUNCTION road_dir(line geometry, t float8, reach float8) RETURNS float8[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN d > 0 THEN ARRAY[(ST_X(b) - ST_X(a)) / d, (ST_Y(b) - ST_Y(a)) / d] END
  FROM (SELECT ST_LineInterpolatePoint(line, greatest(0, t - reach / ST_Length(line))) as a,
               ST_LineInterpolatePoint(line, least(1, t + reach / ST_Length(line))) as b) e,
       LATERAL (SELECT ST_Distance(e.a, e.b) as d) dist
  WHERE ST_Length(line) > 0
$$;

-- A centre lane that traffic both ways turns from: a two-way left-turn lane,
-- unless turn:lanes:both_ways says it is something else.
CREATE OR REPLACE FUNCTION road_twltl(tags jsonb, oneway boolean, both_ways int) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT NOT oneway AND both_ways > 0 AND COALESCE(tags->>'turn:lanes:both_ways', 'left') ~ '(left|right)'
$$;

-- A change:lanes list for `n` lanes, or NULL when it does not name them all;
-- a single change value holds for every lane.
CREATE OR REPLACE FUNCTION road_change(per_lane text, whole text, n int) RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN n > 0 AND per_lane IS NOT NULL AND array_length(string_to_array(per_lane, '|'), 1) = n
      THEN ARRAY(SELECT COALESCE(NULLIF(trim(v), ''), 'yes') FROM unnest(string_to_array(per_lane, '|')) WITH ORDINALITY u(v, i) ORDER BY i)
    WHEN n > 0 AND whole IS NOT NULL THEN array_fill(trim(whole), ARRAY[n])
  END
$$;

-- The paint between lanes `i` and `i + 1` of a change list, numbered left to
-- right as traffic sees them: dashed where either may cross, solid where
-- neither may, and where only one may, a solid line on the side that may not
-- beside a dashed one. Each line is `d` to the left of the divider, `side` +1
-- where the traffic's left is the way's left and -1 where it runs against it.
CREATE OR REPLACE FUNCTION road_lane_divider(change text[], i int, dash text, side int)
RETURNS TABLE (pattern text, d float8) LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT v.pattern, v.d * side
  FROM (SELECT COALESCE(change[i] IN ('no', 'not_right', 'only_left'), false) as l,
               COALESCE(change[i + 1] IN ('no', 'not_left', 'only_right'), false) as r) b,
  LATERAL (VALUES (CASE WHEN b.l = b.r THEN CASE WHEN b.l THEN 'solid' ELSE dash END END, 0.0),
                  (CASE WHEN b.l <> b.r THEN 'solid' END, CASE WHEN b.l THEN 0.1 ELSE -0.1 END),
                  (CASE WHEN b.l <> b.r THEN dash END, CASE WHEN b.l THEN -0.1 ELSE 0.1 END)) v(pattern, d)
  WHERE v.pattern IS NOT NULL
$$;

-- Bars across a band `half` either side of a line, one every `step`, each
-- leaning `lean` times `half` forward on its left: a hatched buffer at 1, the
-- stalls of a parking lane at their angle's cotangent. A `cap` crosses each
-- bar's left end (right end if negative) with a bar that long either side,
-- making a T. Each bar is one multilinestring of the collection returned.
DROP FUNCTION IF EXISTS road_hatch(geometry, float8, float8, float8);
CREATE OR REPLACE FUNCTION road_hatch(line geometry, half float8, step float8, lean float8, cap float8 DEFAULT 0) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  len float8 := ST_Length(line);
  -- Points every half step from the start: bars stand on the odd ones, and
  -- the even ones either side give the way's direction there.
  pts geometry[];
  bars geometry[] := '{}';
  p geometry;
  e geometry;
  dx float8;
  dy float8;
  d float8;
  i int;
BEGIN
  IF GeometryType(line) <> 'LINESTRING' OR len < step THEN RETURN NULL; END IF;
  pts := ST_StartPoint(line) || ARRAY(SELECT geom FROM ST_Dump(ST_LineInterpolatePoints(line, least(1, step / 2 / len), true)) ORDER BY path);
  i := 2;
  WHILE i + 1 <= array_length(pts, 1) LOOP
    p := pts[i];
    dx := ST_X(pts[i + 1]) - ST_X(pts[i - 1]);
    dy := ST_Y(pts[i + 1]) - ST_Y(pts[i - 1]);
    d := sqrt(dx * dx + dy * dy);
    IF d > 0 THEN
      dx := dx / d; dy := dy / d;
      e := ST_MakePoint(ST_X(p) + sign(cap) * (dx * lean - dy) * half, ST_Y(p) + sign(cap) * (dy * lean + dx) * half);
      bars := bars || ST_Multi(ST_Collect(
        ST_MakeLine(ST_MakePoint(ST_X(p) - (dx * lean - dy) * half, ST_Y(p) - (dy * lean + dx) * half),
                    ST_MakePoint(ST_X(p) + (dx * lean - dy) * half, ST_Y(p) + (dy * lean + dx) * half)),
        CASE WHEN cap <> 0 THEN ST_MakeLine(ST_MakePoint(ST_X(e) - dx * abs(cap), ST_Y(e) - dy * abs(cap)),
                                            ST_MakePoint(ST_X(e) + dx * abs(cap), ST_Y(e) + dy * abs(cap))) END));
    END IF;
    i := i + 2;
  END LOOP;
  RETURN ST_SetSRID(ST_Collect(bars), ST_SRID(line));
END
$$;

-- The bars painted across an area, `step` apart along its length and kept
-- `inset` inside its outline: stripes lean 45° off its long axis, crosshatch
-- both ways, and chevrons point back along `u` (the traffic's direction),
-- toward the traffic arriving. Laid out from the area's own shape alone, so
-- every box that builds a piece of it draws the same bars.
CREATE OR REPLACE FUNCTION road_area_hatch(area geometry, pattern text, step float8, ux float8, uy float8, inset float8)
RETURNS geometry LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
  env geometry := ST_OrientedEnvelope(area);
  c geometry := ST_Centroid(env);
  p geometry[] := ARRAY(SELECT geom FROM ST_DumpPoints(ST_ExteriorRing(env)) ORDER BY path);
  e1 float8;
  e2 float8;
  ax float8;
  ay float8;
  len float8;
  reach float8;
  bars geometry[] := '{}';
  t float8;
  cx float8;
  cy float8;
BEGIN
  IF GeometryType(env) <> 'POLYGON' OR array_length(p, 1) < 4 THEN RETURN NULL; END IF;
  e1 := ST_Distance(p[1], p[2]);
  e2 := ST_Distance(p[2], p[3]);
  IF least(e1, e2) <= 0 THEN RETURN NULL; END IF;
  -- The long axis, turned to run with the traffic where that is known.
  IF e1 >= e2 THEN
    ax := (ST_X(p[2]) - ST_X(p[1])) / e1; ay := (ST_Y(p[2]) - ST_Y(p[1])) / e1; len := e1;
  ELSE
    ax := (ST_X(p[3]) - ST_X(p[2])) / e2; ay := (ST_Y(p[3]) - ST_Y(p[2])) / e2; len := e2;
  END IF;
  IF ux IS NOT NULL AND ax * ux + ay * uy < 0 THEN ax := -ax; ay := -ay; END IF;
  reach := len + least(e1, e2);
  t := -reach;
  WHILE t <= reach LOOP
    cx := ST_X(c) + ax * t;
    cy := ST_Y(c) + ay * t;
    -- (ax - ay, ay + ax) leans 45° left of the axis, (ax + ay, ay - ax) right.
    IF pattern IN ('stripes', 'crosshatch') THEN
      bars := bars || ST_MakeLine(ST_MakePoint(cx - (ax - ay) * reach, cy - (ay + ax) * reach), ST_MakePoint(cx + (ax - ay) * reach, cy + (ay + ax) * reach));
    END IF;
    IF pattern = 'crosshatch' THEN
      bars := bars || ST_MakeLine(ST_MakePoint(cx - (ax + ay) * reach, cy - (ay - ax) * reach), ST_MakePoint(cx + (ax + ay) * reach, cy + (ay - ax) * reach));
    END IF;
    IF pattern = 'chevron' THEN
      bars := bars || ST_MakeLine(ARRAY[ST_MakePoint(cx + (ax - ay) * reach, cy + (ay + ax) * reach), ST_MakePoint(cx, cy),
                                        ST_MakePoint(cx + (ax + ay) * reach, cy + (ay - ax) * reach)]);
    END IF;
    t := t + step;
  END LOOP;
  RETURN ST_CollectionExtract(ST_Intersection(ST_SetSRID(ST_Collect(bars), ST_SRID(area)), ST_Buffer(area, -inset)), 2);
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END
$$;

-- Stop lines are laid out in a frame at `p`: `al` metres along the arriving
-- traffic (unit {ux, uy}), `o` to its left.
CREATE OR REPLACE FUNCTION road_frame_point(p geometry, ux float8, uy float8, s float8, o float8, al float8) RETURNS geometry
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_SetSRID(ST_MakePoint(ST_X(p) + (ux * al - uy * o) * s, ST_Y(p) + (uy * al + ux * o) * s), ST_SRID(p))
$$;
CREATE OR REPLACE FUNCTION road_frame_quad(p geometry, ux float8, uy float8, s float8, o0 float8, o1 float8,
                                           al00 float8, al10 float8, al11 float8, al01 float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT ST_MakePolygon(ST_MakeLine(ARRAY[road_frame_point(p, ux, uy, s, o0, al00), road_frame_point(p, ux, uy, s, o1, al10),
                                          road_frame_point(p, ux, uy, s, o1, al11), road_frame_point(p, ux, uy, s, o0, al01),
                                          road_frame_point(p, ux, uy, s, o0, al00)]))
$$;

-- A crosswalk's slope across the traffic: metres further along per metre to
-- the left. NULL for one within 24° of the road, which _rm_walks calls odd.
CREATE OR REPLACE FUNCTION road_walk_slope(wx float8, wy float8, ux float8, uy float8) RETURNS float8
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN abs(wy * ux - wx * uy) >= 0.4 THEN (wx * ux + wy * uy) / (wy * ux - wx * uy) END
$$;

-- The `n` lanes `a`..`b` arriving at a stop line, left to right as offsets.
CREATE OR REPLACE FUNCTION road_stop_lanes(a float8, b float8, n int) RETURNS TABLE (j int, o0 float8, o1 float8)
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT j, least(a, b) + j * abs(b - a) / greatest(n, 1), least(a, b) + (j + 1) * abs(b - a) / greatest(n, 1)
  FROM generate_series(0, greatest(n, 1) - 1) j
$$;

-- Where a stop line's middle stands along the frame at offset `o`: behind `g0 + k * o`
-- (parallel to the crosswalk) and `lim`, slanted along it or square per lane.
CREATE OR REPLACE FUNCTION road_stop_at(o float8, a float8, b float8, n int, g0 float8, k float8, slant boolean, lim float8)
RETURNS float8 LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN slant THEN g0 + k * o - greatest(0, g0 + greatest(k * a, k * b) - lim)
    ELSE (SELECT least(g0 + k * l.o0, g0 + k * l.o1, lim) FROM road_stop_lanes(a, b, n) l
          ORDER BY (o < l.o1 OR l.j = greatest(n, 1) - 1) DESC, l.j LIMIT 1) END
$$;

-- The stop line, 0.45 m deep: one bar, or one per lane.
CREATE OR REPLACE FUNCTION road_stop_bar(p geometry, ux float8, uy float8, s float8, a float8, b float8, n int,
                                         g0 float8, k float8, slant boolean, lim float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE WHEN slant THEN (
    SELECT road_frame_quad(p, ux, uy, s, a, b, ca - d, cb - d, cb + d, ca + d)
    FROM (SELECT road_stop_at(a, a, b, n, g0, k, true, lim) as ca, road_stop_at(b, a, b, n, g0, k, true, lim) as cb,
                 0.225 * sqrt(1 + k * k) as d) c)
  ELSE (
    SELECT ST_Union(road_frame_quad(p, ux, uy, s, l.o0, l.o1, c - 0.225, c - 0.225, c + 0.225, c + 0.225))
    FROM road_stop_lanes(a, b, n) l, LATERAL (SELECT road_stop_at((l.o0 + l.o1) / 2, a, b, n, g0, k, false, lim) as c) c) END
$$;

-- What the approach's paint stops at: the stop line on to `ahead`, `reach`
-- either side of the way. Past the arriving lanes it follows the crosswalk.
-- With a `nudge`, a line between two stepped lanes runs on to the forward one.
CREATE OR REPLACE FUNCTION road_stop_cut(p geometry, ux float8, uy float8, s float8, a float8, b float8, n int,
                                         g0 float8, k float8, slant boolean, lim float8, reach float8, ahead float8, nudge float8)
RETURNS geometry LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  WITH edge AS (SELECT least(a, b) as lo, greatest(a, b) as hi,
                       least(g0 + k * -reach, lim) as c0, least(g0 + k * reach, lim) as c1),
  top AS (SELECT greatest(ahead, g0 + abs(k) * greatest(reach, abs(a), abs(b)), lim) + 1 as t)
  SELECT CASE WHEN slant THEN (
    SELECT road_frame_quad(p, ux, uy, s, -reach, reach, road_stop_at(-reach, a, b, n, g0, k, true, lim),
                           road_stop_at(reach, a, b, n, g0, k, true, lim), t.t, t.t) FROM top t)
  ELSE (
    SELECT ST_Union(q) FROM (
      SELECT road_frame_quad(p, ux, uy, s, l.o0 + CASE WHEN l.j = 0 THEN -nudge WHEN cp > c THEN nudge ELSE -nudge END,
                             l.o1 + CASE WHEN l.j = greatest(n, 1) - 1 THEN nudge WHEN cn > c THEN -nudge ELSE nudge END,
                             c, c, t.t, t.t) as q
      FROM road_stop_lanes(a, b, n) l, top t,
           LATERAL (SELECT road_stop_at((l.o0 + l.o1) / 2, a, b, n, g0, k, false, lim) as c,
                           road_stop_at(l.o0 - 0.01, a, b, n, g0, k, false, lim) as cp,
                           road_stop_at(l.o1 + 0.01, a, b, n, g0, k, false, lim) as cn) c
      UNION ALL
      SELECT road_frame_quad(p, ux, uy, s, -reach, e.lo, e.c0, least(g0 + k * e.lo, lim), t.t, t.t) FROM edge e, top t WHERE e.lo > -reach
      UNION ALL
      SELECT road_frame_quad(p, ux, uy, s, e.hi, reach, least(g0 + k * e.hi, lim), e.c1, t.t, t.t) FROM edge e, top t WHERE e.hi < reach
    ) r) END
$$;

-- Two shapes as one. Where GEOS cannot node them as they are (a
-- TopologyException), they are tried snapped to a millimetre, and failing
-- that the first comes back alone: one corner goes unfilled rather than the
-- build around it failing.
CREATE OR REPLACE FUNCTION road_union(a geometry, b geometry) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN ST_Union(a, b);
EXCEPTION WHEN OTHERS THEN
  BEGIN
    RETURN ST_Union(ST_MakeValid(ST_SnapToGrid(a, 0.001)), ST_MakeValid(ST_SnapToGrid(b, 0.001)));
  EXCEPTION WHEN OTHERS THEN
    RETURN a;
  END;
END
$$;

-- Many shapes as one, the same way; NULL where even the snapped ones fail.
CREATE OR REPLACE FUNCTION road_union(parts geometry[]) RETURNS geometry
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN ST_Union(parts);
EXCEPTION WHEN OTHERS THEN
  BEGIN
    RETURN (SELECT ST_Union(ST_MakeValid(ST_SnapToGrid(g, 0.001))) FROM unnest(parts) g);
  EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
  END;
END
$$;

-- Whether two shapes meet. Paint is not mended until it is cut to the road
-- (yield teeth lie side by side unmerged, and a sliver brought back to
-- degrees can cross itself), and GEOS refuses some of it: those are tested
-- mended.
CREATE OR REPLACE FUNCTION road_touches(a geometry, b geometry) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN ST_Intersects(a, b);
EXCEPTION WHEN OTHERS THEN
  BEGIN
    RETURN ST_Intersects(ST_MakeValid(a), ST_MakeValid(b));
  EXCEPTION WHEN OTHERS THEN
    RETURN false;
  END;
END
$$;
