-- Run with psql -XqAt -v west=... -v south=... -v east=... -v north=...
-- Select by anchor so adjacent batches partition the decks, even on an edge.
BEGIN READ ONLY;
SELECT json_build_object(
  'id', d.id, 'kind', d.kind, 'layer', d.layer, 'ways', d.ways,
  'c', ST_AsGeoJSON(d.geom,7)::json->'coordinates', 'h', d.heights, 'g', d.ground,
  'covered', a.covered, 'cover', a.cover, 'edges', d.edges, 'dates', a.dates, 'missing', a.missing
)
FROM bridge_decks d
CROSS JOIN LATERAL (
  SELECT bool_or(coalesce(g.tags->>'covered','no') <> 'no') AS covered,
         jsonb_agg(DISTINCT jsonb_build_array(w, ST_LineLocatePoint(d.geom, ST_StartPoint(g.geom)),
               ST_LineLocatePoint(d.geom, ST_EndPoint(g.geom))))
           FILTER (WHERE coalesce(g.tags->>'covered','no') <> 'no') AS cover,
         bool_or(g.osm_id IS NULL) AS missing,
         json_agg(DISTINCT t.value ORDER BY t.value) FILTER (WHERE t.value IS NOT NULL) AS dates
  FROM unnest(d.ways) w
  LEFT JOIN geo_places g ON g.osm_type='W' AND g.osm_id=w AND g.geom_type='line'
  LEFT JOIN LATERAL (VALUES (g.tags->>'start_date'), (g.tags->>'bridge:start_date'),
    (g.tags->>'opening_date'), (g.tags->>'reconstruction_date'), (g.tags->>'bridge:reconstruction_date'),
    (g.tags->>'year_built')) t(value) ON true
) a
WHERE d.anchor && ST_MakeEnvelope(:west,:south,:east,:north,4326)
  AND d.anchor_x >= :west * 1e7 AND d.anchor_x < :east * 1e7
  AND d.anchor_y >= :south * 1e7 AND d.anchor_y < :north * 1e7
ORDER BY d.anchor_x, d.anchor_y, d.id;
COMMIT;
