#!/bin/bash
set -euo pipefail

# =============================================================================
# Contour lines (gdal_contour over Mapterhorn terrain → contours.mbtiles)
# =============================================================================
#
# Draws metre and foot contour lines for the areas CONTOUR_COVERAGE picks from
# config/contours.json and writes them into contours.mbtiles beside martin's
# other archives, which martin serves as the `contours` source.
#
# The build runs import/build_contours.py in a pinned GDAL image. It works one
# z10 cell at a time into contours.next.mbtiles and records each finished cell,
# so a run that is stopped, killed or out of disk resumes where it left off.
# The archive is swapped in only once every cell is built.
#
# Flags:
#   --limit N     build at most N more cells, then stop without swapping
#                 (measures a sample; run again to continue)
#   --cells LIST  build only these z/x/y cells (comma-separated), no swap
#   --fresh       discard a half-built contours.next.mbtiles and start over
#
# Environment:
#   CONTOUR_COVERAGE          areas from config/contours.json, comma-separated
#                             (default north-america,europe)
#   CONTOURS_DEM_TILES        terrarium WebP template
#                             (default https://tiles.mapterhorn.com/{z}/{x}/{y}.webp)
#   CONTOURS_WORKERS          parallel cells (default 2)
#   CONTOURS_CONTAINER_MEMORY memory cap for the build container (default 4g)
#   CONTOURS_MIN_FREE_GB      stop, resumably, when the volume has less free
#                             (default 10)
#   CONTOURS_IMAGE            GDAL image with Python and numpy
# =============================================================================

CONTAINER="barrelman-martin"
ARCHIVE="contours.mbtiles"
STAGING="contours.next.mbtiles"
LOCK_NAME=".contours-build.lock"
BUILD_NAME="barrelman-contours-build"
IMAGE="${CONTOURS_IMAGE:-ghcr.io/osgeo/gdal:ubuntu-small-3.11.4@sha256:4b94b5e76e8b5616a4d5dc38e6e20def10ab70c3487eeb923d90547372e70a03}"
HELPER_IMAGE="${CONTOURS_HELPER_IMAGE:-alpine}"
COVERAGE="${CONTOUR_COVERAGE:-north-america,europe}"
DEM_TILES="${CONTOURS_DEM_TILES:-}"
[ -n "$DEM_TILES" ] || DEM_TILES='https://tiles.mapterhorn.com/{z}/{x}/{y}.webp'
WORKERS="${CONTOURS_WORKERS:-2}"
MEMORY="${CONTOURS_CONTAINER_MEMORY:-4g}"
MIN_FREE_GB="${CONTOURS_MIN_FREE_GB:-10}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

log() { echo "[$(date '+%H:%M:%S')] [contours] $*"; }

LIMIT=""
CELLS=""
FRESH=0
while [ $# -gt 0 ]; do
  case "$1" in
    --limit) LIMIT="$2"; shift 2 ;;
    --cells) CELLS="$2"; shift 2 ;;
    --fresh) FRESH=1; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if ! docker ps -a --format '{{.Names}}' | grep -q "^${CONTAINER}\$"; then
  log "container '${CONTAINER}' not found — skipping"
  exit 0
fi

# The archive goes where martin reads it, which in dev is a bind mount and in
# production a named volume; .Source resolves both (see rebuild-basemap.sh).
OUT_DIR="$(docker inspect "$CONTAINER" \
  --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Source}}{{end}}{{end}}')"
if [ -z "$OUT_DIR" ]; then
  log "could not resolve the /data mount for ${CONTAINER} — skipping" >&2
  exit 0
fi
io_sh() { docker run --rm -v "${OUT_DIR}:/out" "$HELPER_IMAGE" sh -c "$1"; }

AREAS="$(python3 - "$ROOT/config/contours.json" "$COVERAGE" <<'EOF'
import json, sys
areas = json.load(open(sys.argv[1]))["areas"]
keys = [k.strip() for k in sys.argv[2].split(",") if k.strip()]
unknown = [k for k in keys if k not in areas]
if unknown or not keys:
    sys.exit(f"CONTOUR_COVERAGE names unknown areas {unknown}; known: {', '.join(areas)}")
print(json.dumps({k: areas[k] for k in keys}))
EOF
)"

if ! io_sh "mkdir /out/${LOCK_NAME}" >/dev/null 2>&1; then
  log "another contour build is running — skipping (clear a stale lock: rm -rf <data>/${LOCK_NAME})"
  exit 0
fi
cleanup() {
  docker rm -f "$BUILD_NAME" >/dev/null 2>&1 || true
  io_sh "rmdir /out/${LOCK_NAME}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

if [ "$FRESH" = 1 ]; then
  log "discarding any half-built ${STAGING}"
  io_sh "rm -rf /out/${STAGING} /out/.contours-work"
fi

ARGS=(--areas "$AREAS" --out "/out/${STAGING}" --dem-template "$DEM_TILES"
      --workers "$WORKERS" --min-free-gb "$MIN_FREE_GB" --work-dir /out/.contours-work)
[ -n "$LIMIT" ] && ARGS+=(--limit "$LIMIT")
[ -n "$CELLS" ] && ARGS+=(--cells "$CELLS")

log "building ${COVERAGE} with ${WORKERS} workers (${MEMORY} cap) from ${DEM_TILES}"
docker rm -f "$BUILD_NAME" >/dev/null 2>&1 || true
# The scripts are copied in rather than bind-mounted: this runs in
# barrelman-ops, whose paths mean nothing to the Docker daemon.
docker create --name "$BUILD_NAME" --memory "$MEMORY" -v "${OUT_DIR}:/out" \
  "$IMAGE" python3 /contours/build_contours.py "${ARGS[@]}" >/dev/null
STAGE_SRC="$(mktemp -d)"
cp "$ROOT/import/build_contours.py" "$ROOT/import/contour_plan.py" "$STAGE_SRC/"
docker cp "$STAGE_SRC" "$BUILD_NAME:/contours"
rm -rf "$STAGE_SRC"
STARTED=$(date +%s)
set +e
docker start -a "$BUILD_NAME"
CODE=$?
set -e
log "build exited ${CODE} after $(( $(date +%s) - STARTED ))s"

case "$CODE" in
  0) ;;
  3) log "stopped for disk space; free some and run again to resume"; exit 1 ;;
  *) log "ERROR: build failed — ${ARCHIVE} left as it was" >&2; exit 1 ;;
esac

if [ -n "$LIMIT" ] || [ -n "$CELLS" ]; then
  log "partial build kept as ${STAGING}; run without --limit/--cells to finish and swap it in"
  exit 0
fi

log "swapping in the new archive"
io_sh "set -e
if [ -f /out/${ARCHIVE} ]; then mv -f /out/${ARCHIVE} /out/${ARCHIVE}.prev; fi
mv -f /out/${STAGING} /out/${ARCHIVE}
rm -rf /out/.contours-work"

# Martin keeps the old inode open until it restarts (see rebuild-basemap.sh).
docker restart "$CONTAINER" >/dev/null
log "done; martin restarted. Previous archive kept as ${ARCHIVE}.prev"
