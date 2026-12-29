#!/bin/bash
set -euo pipefail
# =============================================================================
# Rebuild road markings where the map changed
# =============================================================================
#
# Works off its rows of detail_dirty, which replicate-extract.sh fills with the old
# and new outlines of the roads, crossings and signals each diff touched
# (import/queue-road-markings.sql), when ROAD_MARKINGS_INCREMENTAL=1. The queue
# is cut into grid cells (import/road-markings-dirty-cells.sql plans the run),
# and the cells that already have road markings, or border some, are rebuilt
# in place by import/build-road-markings.ts: neighbouring cells as one block,
# ROAD_MARKINGS_WORKERS blocks at a time. Entries in areas nobody
# built are dropped, and a database that never built road markings has its
# queue emptied, so neither does any work here.
#
# Called by update-osm.sh after each replication run when
# ROAD_MARKINGS_INCREMENTAL=1, and runnable on its own. A run rebuilds at most
# ROAD_MARKINGS_MAX_CELLS cells; the rest stays queued for the next one. A
# database updated through osm2pgsql's middle tables does not fill the queue,
# so there this is a no-op.
#
# A cell that fails to build is logged and skipped, and the entries over it go
# to the back of the queue; after MAX_ATTEMPTS failed runs they are dropped.
# While "Build Road Markings" runs this leaves the queue as it is, rather than
# waiting days behind it.
#
# Environment:
#   BARRELMAN_DB_PASSWORD     DB password (default: barrelman)
#   ROAD_MARKINGS_CELL        cell size in degrees (default 0.02, about 2 km)
#   ROAD_MARKINGS_MAX_CELLS   cells per run (default 500)
#   ROAD_MARKINGS_WORKERS     blocks built at a time (default 4)
# =============================================================================

DB_PASS="${BARRELMAN_DB_PASSWORD:-barrelman}"
DB_URL="postgresql://barrelman@localhost:5432/barrelman"
CELL="${ROAD_MARKINGS_CELL:-0.02}"
MAX_CELLS="${ROAD_MARKINGS_MAX_CELLS:-500}"
MAX_ATTEMPTS=3
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

# Both end up inside SQL text.
if ! [[ "$CELL" =~ ^[0-9]*\.?[0-9]+$ ]] || ! [[ "$MAX_CELLS" =~ ^[0-9]+$ ]] || [ "$MAX_CELLS" -lt 1 ]; then
  log "ERROR: ROAD_MARKINGS_CELL ($CELL) must be a positive number of degrees, ROAD_MARKINGS_MAX_CELLS ($MAX_CELLS) a positive whole number." >&2
  exit 1
fi

# SQL on stdin. docker exec -i reads stdin whether psql wants it or not, so
# every call is given its own.
psql_db() { PGPASSWORD="$DB_PASS" docker exec -i -e PGPASSWORD barrelman-db psql "$DB_URL" -v ON_ERROR_STOP=1 -qAt "$@"; }
q() { psql_db -c "$1" < /dev/null; }

if [ "$(q "SELECT to_regclass('detail_dirty') IS NOT NULL OR to_regclass('road_markings_dirty') IS NOT NULL")" != "t" ]; then
  log "Road markings: nothing queued."
  exit 0
fi
# Moves a queue from before detail_dirty over.
psql_db -c "SET client_min_messages = warning" -f /app/import/detail-queue-table.sql < /dev/null > /dev/null

if [ "$(q "SELECT to_regclass('road_surfaces') IS NOT NULL")" != "t" ]; then
  dropped=$(q "WITH gone AS (DELETE FROM detail_dirty WHERE layer = 'road_markings' RETURNING 1) SELECT count(*) FROM gone")
  log "Road markings were never built here; emptied the queue ($dropped entries)."
  exit 0
fi

plan=$(psql_db -F " " -v cell="$CELL" -v max_cells="$MAX_CELLS" -v max_attempts="$MAX_ATTEMPTS" \
  -c "SET client_min_messages = warning" -f /app/import/road-markings-dirty-cells.sql < /dev/null)
entries=""
cells=()
while read -r kind a b; do
  case "$kind" in
    dropped)
      if [ "${a:-0}" != "0" ]; then log "Road markings: dropped $a entries where none are built."; fi
      if [ "${b:-0}" != "0" ]; then
        log "WARNING: road markings: gave up on $b entries after $MAX_ATTEMPTS failed runs." >&2
      fi
      ;;
    entries) entries="$a" ;;
    cell) cells+=("$a $b") ;;
  esac
done <<< "$plan"

total=${#cells[@]}
log "Road markings: $total cell(s) to rebuild."

# Cells not rebuilt this run, as SQL rows (cx, cy, failed).
pending=()
built=0
if [ "$total" -gt 0 ]; then
  list=$(mktemp)
  results=$(mktemp)
  trap 'rm -f "$list" "$results"' EXIT
  printf '%s\n' "${cells[@]}" > "$list"
  (cd "$PROJECT_DIR" && ROAD_MARKINGS_CELL="$CELL" nice -n 10 bun run import/build-road-markings.ts --cells "$list" --results "$results") || true
  if grep -qx busy "$results"; then
    log "Road markings: a build is running; leaving the queue for the next run."
    exit 0
  fi
  for cell in "${cells[@]}"; do
    read -r cx cy <<< "$cell"
    if grep -qx "ok $cx $cy" "$results"; then
      built=$((built + 1))
    elif grep -qx "failed $cx $cy" "$results"; then
      pending+=("($cx, $cy, true)")
    else
      pending+=("($cx, $cy, false)")
    fi
  done
fi

# Clear the picked entries all of whose cells were rebuilt. One over a failed
# cell counts an attempt; one over a cell the build never reached waits as it is.
failed=0
if [ -n "$entries" ]; then
  values="(NULL::int, NULL::int, NULL::boolean)"
  if [ ${#pending[@]} -gt 0 ]; then values=$(IFS=,; echo "${pending[*]}"); fi
  result=$(psql_db -F " " <<SQL
CREATE TEMP TABLE _picked AS SELECT unnest('{$entries}'::bigint[]) AS id;
WITH pending(cx, cy, failed) AS (VALUES $values),
hit AS (
  SELECT d.id, bool_or(p.failed) AS failed
  FROM detail_dirty d
  JOIN _picked USING (id)
  JOIN pending p
    ON p.cx BETWEEN floor(ST_XMin(d.box) / $CELL) AND floor(ST_XMax(d.box) / $CELL)
   AND p.cy BETWEEN floor(ST_YMin(d.box) / $CELL) AND floor(ST_YMax(d.box) / $CELL)
  GROUP BY d.id
),
retried AS (
  UPDATE detail_dirty d SET attempts = d.attempts + 1
  FROM hit WHERE hit.id = d.id AND hit.failed
  RETURNING 1
),
cleared AS (
  DELETE FROM detail_dirty d
  USING _picked p
  WHERE d.id = p.id AND NOT EXISTS (SELECT 1 FROM hit WHERE hit.id = d.id)
  RETURNING 1
)
SELECT (SELECT count(*) FROM cleared), (SELECT count(*) FROM retried);
SQL
  )
  read -r cleared retried <<< "$result"
  failed=$(printf '%s\n' "${pending[@]}" | grep -c 'true' || true)
else
  cleared=0
  retried=0
fi
left=$(q "SELECT count(*) FROM detail_dirty WHERE layer = 'road_markings'")
log "Road markings: rebuilt $built cell(s); cleared $cleared queue entries, $left left."
if [ "$failed" -gt 0 ]; then
  log "WARNING: road markings: $failed cell(s) failed; $retried entries over them go to the back of the queue." >&2
  exit 1
fi
