#!/bin/bash
set -euo pipefail

# =============================================================================
# Add the roof fields to a buildings_3d too large to rebuild
# =============================================================================
#
# Usage: add-building-roofs.sh [start page]
#
# `refresh-view.sh buildings_3d` builds the roof fields into the layer, and
# needs room for a second copy of it. Where there is none, this puts them in a
# small table beside the layer served since before it was stored, and
# `buildings_3d` joins the two (see fill_buildings_3d_added in
# import/create-detail-views.sql). It takes about 100 MB for 80 million
# buildings and leaves the rows already served alone.
#
# It reads geo_places once, PIECE pages (8 kB each) at a time, and rests after
# each piece for as long as the piece took. It stops when less than MIN_FREE_GB
# is left, or after UNTIL (HH:MM, UTC). Every piece is kept, and the last line
# says where to go on.
#
# Like the rest of a layer that OSM updates do not refresh, the fields stay as
# they were on the day of this run. Runs from barrelman-ops, like refresh-view.sh.
# =============================================================================

START="${1:-0}"
PIECE="${PIECE:-25000}"
MIN_FREE_GB="${MIN_FREE_GB:-20}"
UNTIL="${UNTIL:-}"

DB_PASS="${BARRELMAN_DB_PASSWORD:-barrelman}"
DB_URL="postgresql://barrelman@localhost:5432/barrelman"
psql_db() { docker exec -e PGPASSWORD="$DB_PASS" barrelman-db psql "$DB_URL" -v ON_ERROR_STOP=1 "$@"; }
log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

PAGES=$(psql_db -tAc "SELECT pg_relation_size('geo_places') / current_setting('block_size')::int;")
ROWS=0
BEGAN=$(date -u +%H%M)
for ((AT = START; AT < PAGES; AT += PIECE)); do
  FREE=$(docker exec barrelman-db df --output=avail -BG /var/lib/postgresql/data | tail -1 | tr -dc 0-9)
  if [ "$FREE" -lt "$MIN_FREE_GB" ]; then log "Only $FREE GB free, stopped. Go on with: $0 $AT"; exit 1; fi
  NOW=$(date -u +%H%M)
  # Past UNTIL, also where the run goes over midnight.
  if [ -n "$UNTIL" ] && [ $(((10#$NOW - 10#$BEGAN + 2400) % 2400)) -ge $(((10#${UNTIL/:/} - 10#$BEGAN + 2400) % 2400)) ]; then
    log "It is $UNTIL UTC, stopped. Go on with: $0 $AT"; exit 0
  fi
  T=$SECONDS
  N=$(psql_db -qtAc "SET lock_timeout = '10s'; SET statement_timeout = '15min'; SELECT fill_buildings_3d_added($AT, $PIECE);") ||
    { log "Failed. Go on with: $0 $AT"; exit 1; }
  ROWS=$((ROWS + N))
  log "Pages $AT to $((AT + PIECE)) of $PAGES: $N buildings in $((SECONDS - T)) s, $FREE GB free."
  sleep $((SECONDS - T))
done
psql_db -qc "ANALYZE buildings_3d_added;"
log "Done: $ROWS buildings with roof fields, $(psql_db -tAc "SELECT pg_size_pretty(pg_total_relation_size('buildings_3d_added'));")."
