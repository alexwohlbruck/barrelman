#!/bin/bash
set -euo pipefail

# =============================================================================
# Barrelman Daily OSM Update (Patch Import)
# =============================================================================
#
# Applies OSM changes and re-runs post-processing. Everything runs inside the
# barrelman-db container.
#
# Run it from the console (Scripts → "OSM Update") or, for the daily refresh,
# from Schedules — a scheduled run is an ordinary tracked job with logs and a
# progress bar. That replaces the host crontab this script used to document:
# cron drove it with `docker exec` and left no trace in the job list.
#
# MODES:
#   replication (default)
#     Applies incremental diffs from Geofabrik's replication server. Fast —
#     only processes changes since the last run. Auto-initializes replication
#     state if not already set up.
#
#     A database that kept osm2pgsql's middle tables is updated with
#     osm2pgsql-replication, as described below. One without them (a large
#     import usually drops them) is updated through region.osm.pbf by
#     replicate-extract.sh, which re-imports only the objects each diff touches
#     and re-derives only their rows.
#
#     The cursor lives in the database (osm2pgsql_properties), not in a
#     timestamp, so this can be run at any interval and still applies every
#     diff since the last successful run. The one hard deadline is upstream
#     retention: Geofabrik keeps roughly four months of diffs, and a database
#     that falls further behind than that can only be recovered with a full
#     re-import followed by init-replication.
#
#     Each chunk is also applied to /data/region.osm.pbf (see
#     apply-osm-diff.sh), because osm2pgsql updates Postgres alone and
#     GraphHopper builds its graph from that file.
#
#   full
#     Downloads the latest extracts and re-imports from scratch. Slower
#     but always consistent. No initialization needed.
#
# CONFIGURATION (set in .env, or pass with -e when running in a container):
#   Inside barrelman-ops there is no /app/.env to source — .env is in
#   .dockerignore — so these arrive through the service's `environment:`
#   block in docker-compose.yml, or per-job from the console.
#   UPDATE_MODE                 replication | full  (default: replication)
#   GEOFABRIK_URL               Full extract download URL
#   GEOFABRIK_REPLICATION_URL   Diff update server URL (replication mode only).
#                               Defaults to the REGIONS-resolved feed.
#   BARRELMAN_DB_PASSWORD       DB password (default: barrelman)
#   REBUILD_GRAPHHOPPER         1 (default) rebuilds the routing graph when the
#                               extract changed; 0 leaves it for a separate run
#   REBUILD_BASEMAP             the same for the PMTiles basemap
#   REFRESH_BUILDINGS_3D        1 (default) refreshes buildings_3d after the
#                               update; 0 leaves it for refresh-view.sh
#   VIEW_REFRESH_JOBS           how many of the map's materialized views are
#                               refreshed at once (default 3)
#   ROAD_MARKINGS_INCREMENTAL   1 queues the roads each replication cycle
#                               touches and rebuilds road markings there
#                               (update-road-markings.sh); 0 (default) leaves
#                               them for a "Build Road Markings" run
#   BRIDGE_DECKS_INCREMENTAL    1 (default) queues the bridges each replication
#                               cycle touches and rebuilds their decks
#                               (update-bridge-decks.ts); 0 leaves them for a
#                               "Build Bridge Decks" run
#   TUNNEL_CUTS_INCREMENTAL     1 (default) queues the tunnels each replication
#                               cycle touches and rebuilds their cuts
#                               (update-tunnel-cuts.ts); 0 leaves them for a
#                               "Build Tunnel Cuts" run
#   SIDEWALK_STREET_NAMES_INCREMENTAL
#                               1 (default) queues the highways each replication
#                               cycle touches and renames the sidewalks around
#                               them (update-sidewalk-street-names.ts); 0 leaves
#                               them for a "Build Sidewalk Street Names" run
#   REPLICATION_MAX_DIFFS       without middle tables: diffs applied per cycle
#
# SCHEDULING:
#   Console → Schedules. The seeded "OSM Update" entry runs daily at 03:00 with
#   UPDATE_MODE=replication; enable it to turn it on.
# =============================================================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="$PROJECT_DIR/.env"

if [ -f "$ENV_FILE" ]; then
  set -a; source "$ENV_FILE"; set +a
fi

DB_PASS="${BARRELMAN_DB_PASSWORD:-barrelman}"
# The password travels as PGPASSWORD, never inside DB_URL. osm2pgsql quotes its
# full connection string in the errors it raises, and those land in the job log
# the console shows — so a URL carrying the password published it on every
# failure.
DB_URL="postgresql://barrelman@localhost:5432/barrelman"

# docker exec into barrelman-db with the password set. Takes the same arguments
# as `docker exec`, container name included.
db_exec() { docker exec -e PGPASSWORD="$DB_PASS" "$@"; }

# shellcheck source=bounded-jobs-lib.sh
. "$SCRIPT_DIR/bounded-jobs-lib.sh"

# shellcheck source=db-files-lib.sh
. "$SCRIPT_DIR/db-files-lib.sh"
send_db_files "$PROJECT_DIR" \
  || { echo "ERROR: could not give barrelman-db the scripts of this version. Nothing was changed." >&2; exit 1; }

# What a replicated change still owes, kept in the database until it is done:
# a run that dies after applying diffs leaves its views and rebuilds to the next
# run, which would otherwise find nothing new and skip them. Holds the extract's
# mtime from before the first unfinished run.
owed_sql() { db_exec barrelman-db psql "$DB_URL" -qtAc "$1"; }
owed_get() {
  owed_sql "CREATE TABLE IF NOT EXISTS osm_update_owed (id int PRIMARY KEY DEFAULT 1 CHECK (id = 1), pbf_mtime bigint NOT NULL)"
  owed_sql "SELECT pbf_mtime FROM osm_update_owed"
}
owed_set() { owed_sql "INSERT INTO osm_update_owed (pbf_mtime) VALUES ($1) ON CONFLICT (id) DO NOTHING"; }
owed_clear() { owed_sql "DELETE FROM osm_update_owed"; }

# A view or derived step that fails is reported and the rest go on; the run then
# exits non-zero and leaves the work owed.
DERIVED_RC=0
derived_failed() {
  DERIVED_RC=1
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: $1 failed (see above). The rest of the update continues; the next run retries it." >&2
}

# The materialized map views, after the database changed. See refresh-view.sh.
# Only buildings can be turned off; refresh-view.sh skips furniture without its index.
# One layer's incremental update, when its switch (default $2) is on. A
# failure is reported and the update goes on: ANALYZE and the routing graph
# matter more than one detail layer, and the queue keeps what was missed.
run_incremental() {
  local flag="$1" default="$2" layer="$3" task="$4"
  shift 4
  if [ "${!flag:-$default}" != "1" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Incremental $layer off ($flag=0) — skipping."
    return 0
  fi
  local rc=0
  "$@" || rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: $layer update failed (exit $rc, see above)." >&2
    echo "  The rest of the OSM update continues. What was not rebuilt stays queued" >&2
    echo "  for the next run, or run \"$task\" on its own." >&2
  fi
}

refresh_views() {
  local views=(street_furniture sport_pitches indoor_features fixtures aboriginal_lands campus_labels
               street_trees parking_areas object_lines stairs object_areas tree_rows woods
               golf_features ski_features sport_tracks coaster_tracks play_seating wind_turbines street_objects tall_structures substations airfields raceways)
  if [ "${REFRESH_BUILDINGS_3D:-1}" = "1" ]; then
    views=(buildings_3d "${views[@]}")
  else
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] 3D buildings refresh disabled (REFRESH_BUILDINGS_3D=0) — skipping."
  fi
  # No view reads another, so they refresh side by side.
  run_bounded "${VIEW_REFRESH_JOBS:-3}" "$SCRIPT_DIR/refresh-view.sh" "${views[@]}"
  local view
  for view in ${BOUNDED_FAILED[@]+"${BOUNDED_FAILED[@]}"}; do
    derived_failed "the $view refresh"
  done
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Refreshing station labels..."
  (cd "$PROJECT_DIR" && nice -n 10 bun run import/refresh-station-labels.ts) \
    || echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: station labels refresh failed; the previous labels stay. Run \"Refresh Station Labels\"." >&2
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Building station paths..."
  (cd "$PROJECT_DIR" && nice -n 10 bun run import/build-station-paths.ts) \
    || echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: station paths build failed; the previous build stays. Run \"Build Station Paths\"." >&2
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Cutting states into parts for /route..."
  db_exec -i barrelman-db psql "$DB_URL" -v ON_ERROR_STOP=1 -q -c "SET client_min_messages = warning" -f - \
    < "$PROJECT_DIR/import/build-state-parts.sql" \
    || echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: state_parts rebuild failed; /route keeps the previous states. Run \"Build Route State Parts\"." >&2
  # Road markings are off by default: a country's take most of a day to build,
  # and an update steps aside for that build until it is done. Bridge
  # decks are on: their queue only holds what was built, so this is minutes,
  # niced since it runs here beside the jobs ops serves.
  run_incremental ROAD_MARKINGS_INCREMENTAL 0 "road markings" "Update Road Markings" \
    "$SCRIPT_DIR/update-road-markings.sh"
  run_incremental BRIDGE_DECKS_INCREMENTAL 1 "bridge decks" "Update Bridge Decks" \
    bash -c "cd '$PROJECT_DIR' && exec nice -n 10 bun run import/update-bridge-decks.ts"
  run_incremental TUNNEL_CUTS_INCREMENTAL 1 "tunnel cuts" "Update Tunnel Cuts" \
    bash -c "cd '$PROJECT_DIR' && exec nice -n 10 bun run import/update-tunnel-cuts.ts"
  run_incremental SIDEWALK_STREET_NAMES_INCREMENTAL 1 "sidewalk street names" "Update Sidewalk Street Names" \
    bash -c "cd '$PROJECT_DIR' && exec nice -n 10 bun run import/update-sidewalk-street-names.ts"
}

# The graph rebuild waits for its build and keeps the old graph serving if the
# new one fails, so a failure is held: the basemap and the rest of the update
# still run, and the job exits with the rebuild's status at the end.
GRAPHHOPPER_RC=0
rebuild_graphhopper() {
  "$SCRIPT_DIR/rebuild-graphhopper.sh" || GRAPHHOPPER_RC=$?
  if [ "$GRAPHHOPPER_RC" -eq 75 ]; then
    GRAPHHOPPER_RC=0
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: GraphHopper rebuild skipped: too little memory for its heap (see above). Routing keeps the graph it has." >&2
  elif [ "$GRAPHHOPPER_RC" -ne 0 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: GraphHopper rebuild failed (exit $GRAPHHOPPER_RC, see above). The previous graph keeps serving." >&2
  fi
}

# Rollback copies past their keep period, each released only while its live
# copy is serving. A rebuild does this for its own; this covers the nights
# nothing is rebuilt.
expire_rollback_copies() {
  local script
  for script in rebuild-graphhopper.sh rebuild-basemap.sh rebuild-motis.sh; do
    bash "$SCRIPT_DIR/$script" --expire-prev || true
  done
}

# Rebuild what reads region.osm.pbf, if the update moved it. Takes the extract's
# mtime from before and after the update.
rebuild_consumers() {
  local before="$1" after="$2"
  expire_rollback_copies
  # A graph rebuild costs hours, a second graph's worth of disk and a second
  # JVM, so it is only worth doing when the extract it reads actually moved. Before the extract was patched above, this ran unconditionally and
  # rebuilt an identical graph on every replication run.
  if [ "$after" != "$before" ] \
    && [ "${REBUILD_GRAPHHOPPER:-1}" != "1" ] && [ "${REBUILD_BASEMAP:-1}" != "1" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Extract changed, but the GraphHopper and basemap rebuilds are off — skipping both."
  elif [ "$after" != "$before" ]; then
    # A patched extract can be structurally valid and still be unusable. Geofabrik
    # clips its diffs to one region's polygon, so a node deleted there is dropped
    # from the merged extract while a way from a neighbouring region's extract goes
    # on referencing it — the case apply-osm-diff.sh notes but treats as cosmetic.
    # It is not. libosmium raises `invalid location` on the first dangling
    # reference, so MOTIS's import dies outright. GraphHopper does not: it built a
    # graph from an extract carrying 1571 such references without complaint, which
    # is the worse half of this — the ways involved are simply absent from the
    # routing graph, and nothing says so.
    #
    # Checked here rather than per chunk in apply-osm-diff.sh: this is a full pass
    # over a multi-gigabyte file, and once per run — immediately before the
    # consumers that would choke on it — is enough.
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Verifying the patched extract's referential integrity..."
    # Two things here are load-bearing, both learned the hard way:
    #
    #   2>&1  — check-refs writes its whole report to stderr, not stdout. Discard
    #           stderr and the command yields nothing at all.
    #   || true — under `set -o pipefail` this would otherwise abort the script on
    #           every run. check-refs exits non-zero whenever ANY reference is
    #           missing, and a bounded extract always has missing relation members
    #           (a healthy one here reports 924). Its exit status is useless as a
    #           verdict; only the parsed node count decides.
    CHECK_REFS_OUT="$(docker exec barrelman-db osmium check-refs -r "$PBF_FILE" 2>&1 || true)"
    MISSING_NODES="$(printf '%s\n' "$CHECK_REFS_OUT" \
      | sed -n 's/^Nodes  *in ways  *missing: *//p' | tr -cd '0-9')"

    # An empty parse means the check did not run (no osmium, unreadable file) —
    # distinct from "ran and found nothing". Failing open there would restore the
    # exact silence this guard exists to remove, so say so and stop.
    if [ -z "$MISSING_NODES" ]; then
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: could not verify $(basename "$PBF_FILE") —" >&2
      echo "  'osmium check-refs' produced no node count. Skipping the rebuilds rather" >&2
      echo "  than feeding them an unverified extract." >&2
      exit 1
    fi

    # Relations may reference objects outside the extract — that is normal for any
    # bounded region and is not checked. Only ways with missing nodes are fatal.
    if [ "$MISSING_NODES" -gt 0 ]; then
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: $(basename "$PBF_FILE") has ${MISSING_NODES} node(s) referenced by ways" >&2
      echo "  but absent from the file. Every consumer of the extract will fail on it:" >&2
      echo "    MOTIS       — import aborts: unable to import: invalid location" >&2
      echo "    GraphHopper — builds anyway, without the affected ways and without" >&2
      echo "                  reporting it, so street routing quietly loses roads" >&2
      echo "  Postgres is updated and consistent; only the extract is damaged." >&2
      echo "  Rebuild it from fresh extracts with UPDATE_MODE=full, which re-downloads" >&2
      echo "  and re-merges rather than patching. Skipping the rebuilds below." >&2
      exit 1
    fi
    echo "  Extract is intact (no ways reference missing nodes)."

    # The old graph keeps serving while the new one builds, but the build is
    # hours for a country and needs a second graph's worth of disk and a second
    # JVM's heap. REBUILD_GRAPHHOPPER=0 leaves the graph for a separate, less
    # frequent "Rebuild GraphHopper" run.
    if [ "${REBUILD_GRAPHHOPPER:-1}" = "1" ]; then
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Extract changed — triggering GraphHopper graph rebuild..."
      rebuild_graphhopper
    else
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] GraphHopper rebuild disabled (REBUILD_GRAPHHOPPER=0) — skipping."
    fi

    # The basemap is rendered from the same extract, so the mtime guard above is
    # exactly the right condition for it too: if region.osm.pbf did not move,
    # planetiler would spend four minutes producing an identical archive.
    #
    # Without this the basemap was the one output that never tracked an update.
    # Postgres got the diff, GraphHopper got a fresh graph, and the map still
    # showed whatever planetiler last rendered by hand — because martin serves
    # the DB-backed sources live but the `basemap` source is a static PMTiles
    # file, and nothing in the pipeline rebuilt it.
    if [ "${REBUILD_BASEMAP:-1}" = "1" ]; then
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Extract changed — triggering basemap rebuild..."
      "$SCRIPT_DIR/rebuild-basemap.sh"
    else
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] Basemap rebuild disabled (REBUILD_BASEMAP=0) — skipping."
    fi
  else
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Extract unchanged — skipping GraphHopper and basemap rebuilds."
  fi
}

UPDATE_MODE="${UPDATE_MODE:-replication}"
GEOFABRIK_URL="${GEOFABRIK_URL:-https://download.geofabrik.de/north-america/us/north-carolina-latest.osm.pbf}"

# The extract that GraphHopper and MOTIS read, and that replication now patches.
PBF_FILE="/data/region.osm.pbf"
# Retained between chunks so apply-osm-diff.sh can find the diff — the hook is
# handed a sequence number, not a path.
DIFF_FILE="/data/replication-diff.osc.gz"

# Resolve the extracts and replication feeds from the unified REGIONS config,
# the same way run-import.sh does, so an install that imported four states does
# not silently update one. Falls back to the legacy single-URL vars.
OSM_EXTRACTS="$(cd "$PROJECT_DIR" && bun run src/config/regions.ts osm-extracts 2>/dev/null | tr '\n' ' ' || true)"
OSM_REPLICATION="$(cd "$PROJECT_DIR" && bun run src/config/regions.ts osm-replication 2>/dev/null || true)"

REPLICATION_COUNT="$(printf '%s\n' "$OSM_REPLICATION" | grep -c . || true)"
# Kept apart from the REGIONS default below. Replication from the extract
# (replicate-extract.sh) follows the feed recorded in the extract it patches,
# and only an explicit setting should override that.
REPLICATION_URL_OVERRIDE="${GEOFABRIK_REPLICATION_URL:-}"
GEOFABRIK_REPLICATION_URL="${GEOFABRIK_REPLICATION_URL:-$(printf '%s\n' "$OSM_REPLICATION" | head -n1)}"
GEOFABRIK_REPLICATION_URL="${GEOFABRIK_REPLICATION_URL:-https://download.geofabrik.de/north-america/us/north-carolina-updates/}"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Starting OSM update (mode: $UPDATE_MODE)"

# ── Step 1: Apply OSM changes ────────────────────────────────────────────────

if [ "$UPDATE_MODE" = "full" ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] [1/8] Running full re-import..."
  echo "  Regions: ${REGIONS:-north-carolina,nyc-metro}"
  echo "  Extracts: ${OSM_EXTRACTS:-$GEOFABRIK_URL}"

  # Let import-osm.sh do the downloading. It already merges multiple extracts
  # into one region.osm.pbf; the wget that used to live here fetched only
  # GEOFABRIK_URL and overwrote that merge, quietly shrinking a four-state
  # install to one state on the next "full" update. FORCE_DOWNLOAD is what
  # makes this a refresh rather than a re-import of the extract on disk, so it
  # defaults on here; an operator replaying a known-good download can still
  # pass 0.
  db_exec \
    -e DATABASE_URL="$DB_URL" \
    -e GEOFABRIK_URL="$GEOFABRIK_URL" \
    -e FORCE_DOWNLOAD="${FORCE_DOWNLOAD:-1}" \
    ${OSM_EXTRACTS:+-e OSM_EXTRACTS="$OSM_EXTRACTS"} \
    barrelman-db bash /app/scripts/import-osm.sh

  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Triggering GraphHopper graph rebuild..."
  rebuild_graphhopper

  # A full re-import always replaces the extract, so there is no mtime guard to
  # apply here — the basemap is stale by definition.
  if [ "${REBUILD_BASEMAP:-1}" = "1" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Triggering basemap rebuild..."
    "$SCRIPT_DIR/rebuild-basemap.sh"
  else
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Basemap rebuild disabled (REBUILD_BASEMAP=0) — skipping."
  fi

  # Full import runs the complete pipeline — we're done
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Full re-import complete."
  exit "$GRAPHHOPPER_RC"
fi

# ── Replication mode ─────────────────────────────────────────────────────────

# osm2pgsql's middle tables, which only a --slim import keeps, are what
# osm2pgsql-replication applies diffs through. They are also the bulk of the
# database (most of it on a country-sized extract), so an operator short of disk
# may have dropped them after the import. Without them neither `init` nor
# `update` can run, so such a database replicates through the extract instead
# (replicate-extract.sh).
HAS_MIDDLE=$(db_exec barrelman-db \
  psql "$DB_URL" -tAc "SELECT to_regclass('planet_osm_ways') IS NOT NULL;")

# The feed the database's cursor follows, or empty before the first run.
# osm2pgsql-replication reads its own cursor and ignores GEOFABRIK_REPLICATION_URL.
cursor_feed() {
  db_exec barrelman-db psql "$DB_URL" -tAc "$1" 2>/dev/null | head -n1 || true
}
if [ "$HAS_MIDDLE" = "t" ]; then
  # osm2pgsql 1.8, which barrelman-db ships, keeps the first; 1.9+ the second.
  FOLLOWED_FEED="$(cursor_feed "SELECT url FROM planet_osm_replication_status LIMIT 1")"
  FOLLOWED_FEED="${FOLLOWED_FEED:-$(cursor_feed "SELECT value FROM osm2pgsql_properties WHERE property = 'replication_base_url'")}"
else
  FOLLOWED_FEED="${REPLICATION_URL_OVERRIDE:-$(cursor_feed "SELECT base_url FROM osm_replication_state")}"
fi

# A cursor left over from a region that REGIONS no longer selects patches the
# extract with ways whose untouched nodes it never had, and leaves the selected
# regions frozen. Stop before any of it, not after hours of post-processing.
if [ -n "$FOLLOWED_FEED" ] && [ -n "$OSM_REPLICATION" ] \
  && [ "$(cd "$PROJECT_DIR" && bun run src/config/regions.ts is-feed "$FOLLOWED_FEED" 2>/dev/null)" != "true" ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: the database follows the replication feed" >&2
  echo "    $FOLLOWED_FEED" >&2
  echo "  which is not one of the feeds REGIONS (${REGIONS:-default}) selects:" >&2
  printf '    %s\n' $OSM_REPLICATION >&2
  echo "  Its diffs belong to another region. Re-import with UPDATE_MODE=full, which" >&2
  echo "  resets the cursor to the selected regions. Nothing was changed." >&2
  exit 1
fi

# osm2pgsql-replication tracks a single upstream feed per database, so a
# multi-region install cannot follow all of its regions' diffs. Say so rather
# than reporting success on an update that covered one state out of four.
if [ "${REPLICATION_COUNT:-0}" -gt 1 ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] WARNING: REGIONS resolves to $REPLICATION_COUNT replication feeds, but"
  echo "  the database follows only one. Diffs will be applied from:"
  echo "    ${FOLLOWED_FEED:-$GEOFABRIK_REPLICATION_URL}"
  echo "  The other regions stay at their last full import. Use UPDATE_MODE=full to refresh them all."
fi

# Before any diff: from here on the diffs keep the table current.
db_exec -e DATABASE_URL="$DB_URL" barrelman-db bash /app/scripts/backfill-area-label-nodes.sh "$PBF_FILE" \
  || { echo "Area label backfill failed. Stopping before diffs so the next run can retry." >&2; exit 1; }

if [ "$HAS_MIDDLE" != "t" ]; then
  # No middle tables: follow the diffs through the extract instead. See the
  # header of replicate-extract.sh for how, and why it needs no middle tables.
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] No osm2pgsql middle tables (planet_osm_ways) — replicating through $(basename "$PBF_FILE") instead."
  if ! docker exec barrelman-db test -f "$PBF_FILE"; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: $PBF_FILE is missing too, so there is nothing to replicate from." >&2
    echo "  Refresh with UPDATE_MODE=full, which re-imports from scratch, or disable" >&2
    echo "  the OSM Update schedule." >&2
    exit 1
  fi

  PBF_MTIME_BEFORE=$(docker exec barrelman-db stat -c %Y "$PBF_FILE" 2>/dev/null || echo 0)
  OWED="$(owed_get)"
  if [ -n "$OWED" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] An earlier update stopped before its views and rebuilds were done — doing them in this run."
    PBF_MTIME_BEFORE="$OWED"
  fi
  REPLICATION_LOG="$(mktemp)"
  trap 'rm -f "$REPLICATION_LOG"' EXIT
  # A failure is held until the follow-up steps have run: cycles that
  # committed before it are real changes, and the next run's "before" mtime
  # would already include them, so skipping the rebuilds now would skip them
  # for good.
  REPLICATION_RC=0
  db_exec \
    -e DATABASE_URL="$DB_URL" \
    -e OSM_PBF_FILE="$PBF_FILE" \
    ${REPLICATION_URL_OVERRIDE:+-e GEOFABRIK_REPLICATION_URL="$REPLICATION_URL_OVERRIDE"} \
    ${REPLICATION_MAX_DIFFS:+-e REPLICATION_MAX_DIFFS="$REPLICATION_MAX_DIFFS"} \
    ${REPLICATION_ALLOW_SHRINK:+-e REPLICATION_ALLOW_SHRINK="$REPLICATION_ALLOW_SHRINK"} \
    -e ROAD_MARKINGS_INCREMENTAL="${ROAD_MARKINGS_INCREMENTAL:-0}" \
    -e BRIDGE_DECKS_INCREMENTAL="${BRIDGE_DECKS_INCREMENTAL:-1}" \
    -e TUNNEL_CUTS_INCREMENTAL="${TUNNEL_CUTS_INCREMENTAL:-1}" \
    -e SIDEWALK_STREET_NAMES_INCREMENTAL="${SIDEWALK_STREET_NAMES_INCREMENTAL:-1}" \
    barrelman-db bash /app/scripts/replicate-extract.sh | tee "$REPLICATION_LOG" \
    || REPLICATION_RC=$?
  PBF_MTIME_AFTER=$(docker exec barrelman-db stat -c %Y "$PBF_FILE" 2>/dev/null || echo 0)

  # The derived columns were redone inside the swap; only the stored views and
  # the planner statistics are left.
  if grep -q '^REPLICATION_APPLIED=1' "$REPLICATION_LOG" || [ "$PBF_MTIME_AFTER" != "$PBF_MTIME_BEFORE" ]; then
    owed_set "$PBF_MTIME_BEFORE"
  fi
  if grep -q '^REPLICATION_APPLIED=1' "$REPLICATION_LOG" || [ -n "$OWED" ]; then
    refresh_views
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Running ANALYZE..."
    db_exec barrelman-db psql "$DB_URL" -c "ANALYZE geo_places; ANALYZE bicycle_ways; ANALYZE bicycle_routes;"
  fi

  rebuild_consumers "$PBF_MTIME_BEFORE" "$PBF_MTIME_AFTER"
  if [ "$DERIVED_RC" -eq 0 ] && [ "$GRAPHHOPPER_RC" -eq 0 ]; then
    owed_clear
  fi
  if [ "$REPLICATION_RC" -ne 0 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: replication stopped partway (exit $REPLICATION_RC, see above)." >&2
    echo "  Cycles logged as applied are committed. The next run resumes from there." >&2
    exit "$REPLICATION_RC"
  fi
  if [ "$DERIVED_RC" -ne 0 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: some views or derived layers failed (see the warnings above); the next run retries them." >&2
    exit 1
  fi
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] OSM update complete."
  exit "$GRAPHHOPPER_RC"
fi

# Auto-initialize replication state if missing.
#
# Which table holds this depends on the osm2pgsql version. Version 1.8, which
# barrelman-db ships, writes planet_osm_replication_status (url, sequence,
# importdate). Version 1.9 and later use osm2pgsql_properties. Checking only
# osm2pgsql_properties never matched on this image, so every run re-ran
# `osm2pgsql-replication init`. That reset the cursor back to the sequence of the
# first import and re-applied every diff since, so each run did more work than
# the last. Once that sequence is older than the four months or so of diffs
# Geofabrik keeps, every run fails. Check the table this image writes first.
INIT_CHECK=$(db_exec barrelman-db \
  psql "$DB_URL" -tAc \
  "SELECT count(*) FROM planet_osm_replication_status;" 2>/dev/null || echo "0")

if [ "${INIT_CHECK:-0}" = "0" ]; then
  INIT_CHECK=$(db_exec barrelman-db \
    psql "$DB_URL" -tAc \
    "SELECT count(*) FROM osm2pgsql_properties WHERE property='replication_base_url';" 2>/dev/null || echo "0")
fi

if [ "$INIT_CHECK" = "0" ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Replication not initialized — running init..."
  db_exec barrelman-db \
    osm2pgsql-replication init \
      -d "$DB_URL" \
      --server "$GEOFABRIK_REPLICATION_URL"
fi

PBF_MTIME_BEFORE=$(docker exec barrelman-db stat -c %Y "$PBF_FILE" 2>/dev/null || echo 0)

# --post-processing patches region.osm.pbf with each chunk as it lands, so the
# routing graph tracks the database instead of the last full import. The hook
# runs before the cursor advances, so a failed patch is retried rather than
# skipped. See apply-osm-diff.sh.
#
# --output=flex is not redundant. osm2pgsql-replication builds its own append
# command and passes only what it is given after `--`; without an explicit
# output the binary falls back to the pgsql output and dies on the Lua style
# with "Weird style line ...:1". osm2pgsql 1.9+ can recover the output from
# osm2pgsql_properties, but the version in barrelman-db predates that table.
#
# --flat-nodes is passed for the same reason, and matters more: if the import
# put node coordinates in a flat file, an append that omits the flag looks for
# them in a planet_osm_nodes that was never populated. Every way in the diff
# then resolves to no geometry, so the update quietly deletes real roads
# instead of failing. It must stay in step with OSM2PGSQL_FLAT_NODES in
# import-osm.sh — both read the same variable so they cannot drift.
# An append writes only to tables the import created; a database imported
# before the style gained turn_restrictions gets it empty, filled on re-import.
db_exec barrelman-db psql "$DB_URL" -c "
CREATE TABLE IF NOT EXISTS turn_restrictions (
  relation_id int8 NOT NULL, restriction text NOT NULL,
  from_way int8 NOT NULL, via_node int8 NOT NULL, to_way int8 NOT NULL);
CREATE INDEX IF NOT EXISTS turn_restrictions_relation_id_idx ON turn_restrictions (relation_id);"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [1/8] Applying OSM diffs (database + extract)..."
db_exec \
  -e OSM_DIFF_FILE="$DIFF_FILE" \
  -e OSM_PBF_FILE="$PBF_FILE" \
  barrelman-db \
  osm2pgsql-replication update \
    -d "$DB_URL" \
    --diff-file "$DIFF_FILE" \
    --post-processing /app/scripts/apply-osm-diff.sh \
    -- \
    --output=flex \
    --style /app/import/osm2pgsql-flex.lua \
    --slim \
    ${OSM2PGSQL_FLAT_NODES:+--flat-nodes=$OSM2PGSQL_FLAT_NODES}

docker exec barrelman-db rm -f "$DIFF_FILE" || true

PBF_MTIME_AFTER=$(docker exec barrelman-db stat -c %Y "$PBF_FILE" 2>/dev/null || echo 0)

# ── Step 2: Post-import SQL (idempotent — ensures columns + extracts new data)
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [2/8] Running post-import SQL..."
db_exec barrelman-db psql "$DB_URL" -f /app/import/post-import.sql
# The query-serving indexes moved out of post-import.sql (a full import builds
# them after enrichment — see finalize-indexes.sql). On an already-indexed
# database every statement here is an IF NOT EXISTS no-op, so this preserves
# the old "post-import guarantees the indexes exist" contract for updates.
db_exec barrelman-db psql "$DB_URL" -f /app/import/finalize-indexes.sql

# ── Step 3: Generate codes (incremental — only new/changed rows) ─────────────
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [3/8] Extracting codes..."
db_exec barrelman-db psql "$DB_URL" -c "
UPDATE geo_places
SET codes = sub.codes
FROM (
  SELECT id,
    array_agg(DISTINCT lower(trim(code))) FILTER (WHERE trim(code) <> '') AS codes
  FROM geo_places,
  LATERAL unnest(
    string_to_array(coalesce(tags->>'iata', ''), ';') ||
    string_to_array(coalesce(tags->>'icao', ''), ';') ||
    string_to_array(coalesce(tags->>'ref', ''), ';') ||
    string_to_array(coalesce(tags->>'short_name', ''), ';') ||
    string_to_array(coalesce(tags->>'abbreviation', ''), ';') ||
    string_to_array(coalesce(tags->>'alt_name', ''), ';')
  ) AS code
  WHERE tags IS NOT NULL
    AND (
      tags->>'iata' IS NOT NULL OR
      tags->>'icao' IS NOT NULL OR
      tags->>'ref' IS NOT NULL OR
      tags->>'short_name' IS NOT NULL OR
      tags->>'abbreviation' IS NOT NULL OR
      tags->>'alt_name' IS NOT NULL
    )
  GROUP BY id
) sub
WHERE geo_places.id = sub.id
  AND (geo_places.codes IS NULL OR geo_places.codes <> sub.codes);
"

# ── Step 4: Generate abbreviations (incremental — only missing rows) ─────────
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [4/8] Generating abbreviations..."
db_exec barrelman-db psql "$DB_URL" -c "
UPDATE geo_places
SET name_abbrev = sub.abbrev
FROM (
  SELECT id,
    lower(string_agg(left(word, 1), '' ORDER BY ord)) AS abbrev
  FROM (
    SELECT id, word, ord
    FROM geo_places,
    LATERAL unnest(regexp_split_to_array(name, '\s+')) WITH ORDINALITY AS t(word, ord)
    WHERE name IS NOT NULL
      AND name_abbrev IS NULL
      AND name ~ '^[\w\s\d\-''\.&]+\$'
  ) words
  WHERE lower(word) NOT IN (
    'of','the','and','at','in','for','a','an',
    'de','la','le','les','du','des','et','au',
    'der','die','das','von','und','im','am',
    'del','los','las','el','dos','e',
    'di','della','dei','degli'
  )
  AND length(word) > 0
  GROUP BY id
  HAVING count(*) >= 2
) sub
WHERE geo_places.id = sub.id;
"

# ── Step 5: Generate road intersections ──────────────────────────────────────
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [5/8] Generating road intersections..."
db_exec barrelman-db psql "$DB_URL" -f /app/import/generate-intersections.sql

# ── Step 6: Resolve parent context (incremental — only NULL rows + cascade) ──
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [6/8] Resolving parent context (incremental)..."
db_exec barrelman-db psql "$DB_URL" -f /app/import/resolve-parent-context-incremental.sql

# ── Step 7: Rebuild tsvectors (intersections + new/changed rows only) ────────
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [7/8] Rebuilding tsvectors (intersections + new rows)..."
db_exec barrelman-db psql "$DB_URL" -v scope='intersections' -f /app/import/rebuild-tsvectors.sql

refresh_views

# ── Step 8: ANALYZE ──────────────────────────────────────────────────────────
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [8/8] Running ANALYZE..."
db_exec barrelman-db psql "$DB_URL" -c "ANALYZE geo_places; ANALYZE bicycle_ways; ANALYZE bicycle_routes;"

rebuild_consumers "$PBF_MTIME_BEFORE" "$PBF_MTIME_AFTER"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] OSM update complete."
exit "$GRAPHHOPPER_RC"
