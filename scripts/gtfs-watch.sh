#!/bin/bash
set -euo pipefail

# =============================================================================
# Barrelman nightly GTFS update watcher
# =============================================================================
#
# GTFS static feeds are republished by agencies on no fixed cadence, and nothing
# refreshes them automatically — download-gtfs.sh is only ever run by hand. This
# job closes that gap: it detects which imported feeds have a newer version
# upstream (via Transitland's per-feed sha1), re-imports only those feeds, then
# rebuilds the MOTIS dataset so the new schedules go live.
#
# Flow:
#   1. Detect drift (scripts/gtfs-watch.ts).
#   2. First run  -> just record the current shas as a baseline; no re-import.
#      Changes     -> re-import the changed feeds, region by region. The import
#                     records each feed's new sha once that feed is done, so a
#                     feed that failed is tried again the next night.
#   3. Rebuild MOTIS (scripts/rebuild-motis.sh) when a feed has been imported
#      since the last successful rebuild — including on an earlier night whose
#      rebuild failed. Nothing changed and nothing pending is the common case
#      and exits here.
#
# Runs in barrelman-ops (it needs the docker socket to reach its siblings, and
# bun for the watcher and the import).
# Scheduled nightly from the console — Schedules → "Check for GTFS Updates" —
# which enqueues it as a tracked job. Also runnable by hand:
#   docker compose exec barrelman-ops bash scripts/gtfs-watch.sh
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

run_watch() { bun "$SCRIPT_DIR/gtfs-watch.ts" "$@"; }

log "Checking upstream feed versions..."
OUT="$(run_watch --check)"
echo "$OUT" | grep -v '^BASELINE=\|^CHANGED_FEEDS=' || true

BASELINE="$(echo "$OUT" | sed -n 's/^BASELINE=//p' | tail -1)"
# One line per region, "<feed ids><tab><region>". The region is everything
# after the tab: it can be a bbox ("w,s,e,n") or several joined by ";".
mapfile -t CHANGED < <(echo "$OUT" | sed -n 's/^CHANGED_FEEDS=//p')

if [ "${BASELINE:-0}" = "1" ]; then
  log "First run — recording current feed versions as baseline (no re-import)."
  run_watch --record
  log "Baseline recorded. Future runs will detect changes."
  exit 0
fi

# download-gtfs.sh exits 3 when the import finished but too many of its feeds
# failed. What it did import is complete, so that still gets published.
IMPORT_STATUS=0
for line in "${CHANGED[@]}"; do
  feed_ids="${line%%$'\t'*}"
  region="${line#*$'\t'}"
  if [ -z "$feed_ids" ] || [ -z "$region" ]; then continue; fi
  log "Re-importing changed feeds for region $region: $feed_ids"
  # Runs here in barrelman-ops, NOT `docker exec barrelman`: both containers
  # mount ./data/gtfs, but the API's copy is :ro.
  rc=0
  GTFS_REGION="$region" GTFS_FEED_IDS="$feed_ids" TRANSITLAND_API_KEY="$TRANSITLAND_API_KEY" \
    bash "$SCRIPT_DIR/download-gtfs.sh" || rc=$?
  if [ "$rc" != 0 ] && [ "$IMPORT_STATUS" != 1 ]; then
    IMPORT_STATUS=$([ "$rc" = 3 ] && echo 3 || echo 1)
  fi
done

# An import that died can leave a feed's zip half prepared. Its sha is not
# recorded, so tomorrow imports it again, and MOTIS waits for that.
if [ "$IMPORT_STATUS" = 1 ]; then
  log "ERROR: an import failed — not rebuilding MOTIS. The feeds it did not finish stay marked as changed."
  exit 1
fi

if [ "$(run_watch --pending)" != "MOTIS_PENDING=1" ]; then
  log "No feed imported since the last MOTIS rebuild. Nothing to do."
  exit "$IMPORT_STATUS"
fi

log "Rebuilding MOTIS to publish the updated schedules."
# Invoked through bash rather than executed: the file's mode is not something
# this script should have to depend on. A rebuild that fails leaves its feeds
# pending, so the next run rebuilds even if no feed changes by then.
bash "$SCRIPT_DIR/rebuild-motis.sh"

if [ "$IMPORT_STATUS" != 0 ]; then
  log "ERROR: schedules published, but too many of the changed feeds failed to import. See the import log above."
  exit 1
fi
log "GTFS update complete."
