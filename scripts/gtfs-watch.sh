#!/bin/bash
set -euo pipefail

# =============================================================================
# Barrelman nightly GTFS update watcher
# =============================================================================
#
# GTFS static feeds are republished by agencies on no fixed cadence, and nothing
# refreshes them automatically — download-gtfs.sh is only ever run by hand. This
# job closes that gap: it detects which imported feeds have a newer version
# upstream (via Transitland's per-feed sha1), re-imports only the regions that
# changed, then rebuilds the MOTIS dataset so the new schedules go live.
#
# Flow:
#   1. Detect drift (scripts/gtfs-watch.ts, run inside the barrelman container).
#   2. First run  -> just record the current shas as a baseline; no re-import.
#      No changes  -> exit (the common case; no expensive work).
#      Changes     -> re-import each changed region (download-gtfs.sh), record
#                     the new shas, then rebuild MOTIS (scripts/rebuild-motis.sh).
#
# Runs in barrelman-ops (it needs the docker socket to reach its siblings).
# Scheduled nightly from the console — Schedules → "Check for GTFS Updates" —
# which enqueues it as a tracked job. Also runnable by hand:
#   ./scripts/gtfs-watch.sh
#
# Skips silently if the barrelman container is not present.
# =============================================================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BARRELMAN_DIR="$(dirname "$SCRIPT_DIR")"
cd "$BARRELMAN_DIR"
[ -f "$BARRELMAN_DIR/.env" ] && { set -a; source "$BARRELMAN_DIR/.env"; set +a; }

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] [gtfs-watch] $*"; }

if ! docker ps --format '{{.Names}}' | grep -q '^barrelman$'; then
  log "barrelman container not found — skipping"
  exit 0
fi
# Most nights no feed changed and nothing below rebuilds MOTIS, so the old
# rollback dataset is released here once it is past its keep period.
bash "$SCRIPT_DIR/rebuild-motis.sh" --expire-prev || true

if [ -z "${TRANSITLAND_API_KEY:-}" ]; then
  log "TRANSITLAND_API_KEY not set — skipping"
  exit 0
fi

# Detection runs the repo script inside the container with the baked image, so
# no redeploy is needed to update watcher logic — just re-copy it each run.
run_watch() { # args passed through to gtfs-watch.ts (e.g. --record)
  docker cp "$SCRIPT_DIR/gtfs-watch.ts" barrelman:/tmp/gtfs-watch.ts >/dev/null
  docker exec -w /app -e TRANSITLAND_API_KEY="$TRANSITLAND_API_KEY" \
    barrelman bun /tmp/gtfs-watch.ts "$@"
}

log "Checking upstream feed versions..."
OUT="$(run_watch --check)"
echo "$OUT" | grep -v '^BASELINE=\|^CHANGED_REGION=' || true

BASELINE="$(echo "$OUT" | sed -n 's/^BASELINE=//p' | tail -1)"
# One line per region: a region can be a bbox ("w,s,e,n") or several joined
# by ";", so no separator inside a single line is safe to split on.
mapfile -t REGION_LIST < <(echo "$OUT" | sed -n 's/^CHANGED_REGION=//p')

if [ "${BASELINE:-0}" = "1" ]; then
  log "First run — recording current feed versions as baseline (no re-import)."
  run_watch --record
  log "Baseline recorded. Future runs will detect changes."
  exit 0
fi

if [ "${#REGION_LIST[@]}" -eq 0 ]; then
  log "No feed updates. Nothing to do."
  exit 0
fi

log "Updated regions: ${REGION_LIST[*]} — re-importing."
for region in "${REGION_LIST[@]}"; do
  [ -z "$region" ] && continue
  log "Re-importing GTFS for region: $region"
  # Runs here in barrelman-ops, NOT `docker exec barrelman`: both containers
  # mount ./data/gtfs, but the API's copy is :ro. Exec'd into barrelman, every
  # feed died on "EROFS: read-only file system" and the run still ended
  # "Processed 0 feeds" with status 0 — so the new shas got recorded below and
  # the drift was never retried.
  GTFS_REGION="$region" TRANSITLAND_API_KEY="$TRANSITLAND_API_KEY" \
    bash "$SCRIPT_DIR/download-gtfs.sh"
done

log "Recording new feed versions."
run_watch --record

log "Rebuilding MOTIS to publish the updated schedules."
# Invoked through bash rather than executed: the file's mode is not something
# this script should have to depend on.
bash "$SCRIPT_DIR/rebuild-motis.sh"

log "GTFS update complete."
