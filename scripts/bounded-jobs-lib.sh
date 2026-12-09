# Sourced by scripts/update-osm.sh. Tested in scripts/bounded-jobs-lib.test.ts.

# Runs "<command> <item>" for every item, at most <max> at a time, and waits
# for all of them. One failing does not stop the rest; the items that failed
# are left in BOUNDED_FAILED, in the order given.
#   $1 max at once (anything but a positive integer means 1)
#   $2 command   $3.. items
run_bounded() {
  local max="$1" cmd="$2"
  shift 2
  case "$max" in '' | *[!0-9]* | 0) max=1 ;; esac
  local failed running=0 item
  failed="$(mktemp -d)"
  for item in "$@"; do
    if [ "$running" -ge "$max" ]; then
      wait -n || true
      running=$((running - 1))
    fi
    ("$cmd" "$item" || : > "$failed/$item") &
    running=$((running + 1))
  done
  wait
  BOUNDED_FAILED=()
  for item in "$@"; do
    if [ -e "$failed/$item" ]; then BOUNDED_FAILED+=("$item"); fi
  done
  rm -rf "$failed"
}
