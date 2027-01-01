#!/bin/bash
set -euo pipefail

# =============================================================================
# Refresh one of the map's stored layers
# =============================================================================
#
# Usage: refresh-view.sh <layer>
#
# These layers store their rows instead of computing them per tile request, so
# an OSM edit reaches their tiles only after a refresh. update-osm.sh runs this
# after each update; import-osm.sh refreshes them directly after an import.
#
# A stored layer (see "Stored layers" in import/create-detail-views.sql) is
# built into a new table and renamed over the one being served, so tiles keep
# serving throughout. That needs room for a second copy while it runs, and
# about one more for the sort that puts its rows in spatial order;
# STORED_LAYER_SORT=0 skips the sort where the disk cannot hold it.
#
# The rest are materialized views. A populated one is refreshed CONCURRENTLY:
# Martin keeps reading the old rows until the new ones are ready. That needs a
# unique index and room for a second copy of the view while it runs. A view
# that has never been populated, or has no unique index, gets a plain refresh,
# during which it cannot be read.
#
# Runs from barrelman-ops, like update-osm.sh.
# =============================================================================

VIEW="${1:?usage: refresh-view.sh <layer>}"
STORED=0
case "$VIEW" in
  buildings_3d|coaster_tracks|parking_areas|street_trees|tree_rows|woods|object_lines|stairs|object_areas|golf_features|\
  ski_features|sport_tracks|play_seating|wind_turbines|street_objects|tall_structures|substations|airfields|raceways|street_furniture) STORED=1 ;;
  sport_pitches|indoor_features|fixtures|aboriginal_lands|campus_labels) ;;
  *) echo "Unknown layer: $VIEW" >&2; exit 2 ;;
esac

DB_PASS="${BARRELMAN_DB_PASSWORD:-barrelman}"
DB_URL="postgresql://barrelman@localhost:5432/barrelman"
psql_db() { docker exec -e PGPASSWORD="$DB_PASS" barrelman-db psql "$DB_URL" -v ON_ERROR_STOP=1 "$@"; }
log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

if [ "$STORED" = "1" ]; then
  if [ "$(psql_db -tAc "SELECT to_regclass('${VIEW}_live') IS NOT NULL;")" != "t" ]; then
    log "$VIEW has no ${VIEW}_live definition yet — skipping (the API creates it on startup, from create-detail-views.sql)."
    exit 0
  fi
  # Without its highway index each nearest-way lookup walks the whole geometry
  # index (~12 ms an object on the US import), which turns a daily refresh into hours.
  if [ "$VIEW" = "street_furniture" ] \
    && [ "$(psql_db -tAc "SELECT to_regclass('geo_places_highway_lines_geom_idx') IS NOT NULL;")" != "t" ] \
    && [ "$(psql_db -tAc "SELECT EXISTS (SELECT 1 FROM street_furniture);")" = "t" ]; then
    log "street_furniture: geo_places_highway_lines_geom_idx is missing — skipping. Run the Map Detail Indexes task first."
    exit 0
  fi
  SORTED=true
  [ "${STORED_LAYER_SORT:-1}" = "0" ] && SORTED=false
  log "Building $VIEW (tiles keep serving the current rows)..."
  ROWS=$(psql_db -qtAc "SELECT refresh_stored_layer('$VIEW', sorted => $SORTED);")
  log "$VIEW rebuilt: $ROWS rows."
  exit 0
fi

POPULATED=$(psql_db -tAc "SELECT relispopulated FROM pg_class WHERE relname = '$VIEW' AND relkind = 'm';")

if [ -z "$POPULATED" ]; then
  log "$VIEW does not exist yet — skipping (create-detail-views.sql makes it)."
  exit 0
fi

HAS_UNIQUE=$(psql_db -tAc "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
  WHERE c.relname = '$VIEW' AND i.indisunique AND i.indisvalid);")

# A newer definition waits beside the served one: fill that and serve it.
if [ "$(psql_db -tAc "SELECT to_regclass('${VIEW}_next') IS NOT NULL;")" = "t" ]; then
  log "Building the new version of $VIEW (tiles keep serving the current one)..."
  psql_db -qtAc "SELECT finish_view('$VIEW');" > /dev/null
elif [ "$POPULATED" = "t" ] && [ "$HAS_UNIQUE" = "t" ]; then
  log "Refreshing $VIEW (concurrently, tiles keep serving)..."
  psql_db -c "REFRESH MATERIALIZED VIEW CONCURRENTLY $VIEW;"
elif [ "$POPULATED" = "t" ]; then
  log "Refreshing $VIEW (no unique index, so tiles pause until it finishes)..."
  psql_db -c "REFRESH MATERIALIZED VIEW $VIEW;"
else
  log "Populating $VIEW for the first time..."
  psql_db -c "REFRESH MATERIALIZED VIEW $VIEW;"
fi
log "$VIEW refreshed."
