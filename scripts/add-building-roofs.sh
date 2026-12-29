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
# is left, or after UNTIL (HH:MM, UTC), and may be killed at any time: a piece is
# kept whole or not at all. Run again without a start page, it goes on where the
# last run stopped. `add-building-roofs.sh 0` reads everything again.
#
# WATCH_URL is one or more URLs of the API, separated by spaces, that read the
# database and are not cached, such as a search. They are timed before the first
# piece and all through each one (with BARRELMAN_API_KEY, if set). Where the
# median rises by more than a quarter, and by 5 ms, the run rests for PAUSE
# seconds; if that does not bring it down, or it rises again at once three times
# running, the run stops.
#
# Like the rest of a layer that OSM updates do not refresh, the fields stay as
# they were on the day of this run. Runs from barrelman-ops, like refresh-view.sh.
# =============================================================================

PIECE="${PIECE:-25000}"
MIN_FREE_GB="${MIN_FREE_GB:-20}"
UNTIL="${UNTIL:-}"
WATCH_URL="${WATCH_URL:-}"
PAUSE="${PAUSE:-60}"
WATCH_EVERY="${WATCH_EVERY:-0.2}"
LOCK_PAUSE="${LOCK_PAUSE:-5}"

DB_PASS="${BARRELMAN_DB_PASSWORD:-barrelman}"
DB_URL="postgresql://barrelman@localhost:5432/barrelman"
psql_db() { PGPASSWORD="$DB_PASS" docker exec -e PGPASSWORD barrelman-db psql "$DB_URL" -v ON_ERROR_STOP=1 "$@"; }
log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

PAGES=$(psql_db -tAc "SELECT pg_relation_size('geo_places') / current_setting('block_size')::int;")
START="${1:-$(psql_db -tAc "SELECT buildings_3d_added_next();")}"
if [ "$START" -ge "$PAGES" ]; then log "All $PAGES pages are done. To read them again: $0 0"; exit 0; fi
if [ "$START" -gt 0 ]; then log "Going on at page $START of $PAGES."; fi

# Response times in ms: one request, a URL after the other in turn, and the
# median of some. A request that fails counts as 10 s. The key goes in by stdin,
# not on the command line.
TIMES="$(mktemp)"; trap 'rm -f "$TIMES"' EXIT
TURN=0
read -ra URLS <<< "$WATCH_URL"
time_api() {
  local url="${URLS[$((TURN++ % ${#URLS[@]}))]}" t
  t=$(printf '%s\n' "${BARRELMAN_API_KEY:+header = \"Authorization: Bearer $BARRELMAN_API_KEY\"}" |
    curl -K - -sf -o /dev/null -m 10 -w '%{time_total}' "$url") || t=10
  awk -v t="$t" 'BEGIN { printf "%d\n", t * 1000 }' >> "$TIMES"
}
median() { sort -n "$TIMES" | awk '{ a[NR] = $1 } END { print a[int((NR + 1) / 2)] }'; }
measure() { : > "$TIMES"; for _ in {1..20}; do time_api; sleep "$WATCH_EVERY"; done; median; }
too_slow() { [ $(($1 * 4)) -gt $((USUAL * 5)) ] && [ "$1" -ge $((USUAL + 5)) ]; }

SLOW=0
if [ -n "$WATCH_URL" ]; then
  USUAL=$(measure)
  if [ "$USUAL" -ge 10000 ]; then log "WATCH_URL does not answer, nothing done."; exit 1; fi
  log "The API answers in $USUAL ms."
  : > "$TIMES"
fi

# The first call puts the small table into the view that is served, and tiles
# wait while it waits for that. So it goes ahead of the work, with a short limit.
fill() { psql_db -qtAc "SET lock_timeout = '1s'; SET statement_timeout = '15min'; SELECT fill_buildings_3d_added($1, $2);"; }
for TRY in {1..10}; do
  fill "$START" 0 > /dev/null && break
  if [ "$TRY" = 10 ]; then log "The layer stays locked, nothing done. Try again later."; exit 1; fi
  sleep "$LOCK_PAUSE"
done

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
  exec 3< <(fill "$AT" "$PIECE")
  FILL=$!
  while [ -n "$WATCH_URL" ] && kill -0 "$FILL" 2>/dev/null; do time_api; sleep "$WATCH_EVERY"; done
  N=$(cat <&3)
  wait "$FILL" || { log "Failed. Go on with: $0 $AT"; exit 1; }
  ROWS=$((ROWS + N))
  log "Pages $AT to $((AT + PIECE)) of $PAGES: $N buildings in $((SECONDS - T)) s, $FREE GB free."
  TOOK=$((SECONDS - T))

  # Short pieces are judged together, once there are ten requests.
  if [ -n "$WATCH_URL" ] && [ "$(wc -l < "$TIMES")" -ge 10 ]; then
    MS=$(median)
    if too_slow "$MS"; then
      SLOW=$((SLOW + 1))
      log "The API took $MS ms instead of $USUAL, resting $PAUSE s."
      sleep "$PAUSE"
      if [ "$SLOW" -ge 3 ] || too_slow "$(measure)"; then
        log "The API stays slow, stopped. Go on with: $0 $((AT + PIECE))"; exit 1
      fi
    else
      SLOW=0
    fi
    : > "$TIMES"
  fi
  sleep "$TOOK"
done
psql_db -qc "ANALYZE buildings_3d_added;"
log "Done: $ROWS buildings with roof fields, $(psql_db -tAc "SELECT pg_size_pretty(pg_total_relation_size('buildings_3d_added'));")."
