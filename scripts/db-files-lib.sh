# shellcheck shell=bash
# Gives barrelman-db this checkout's import/ and scripts/. They are baked into its
# image too, but a deploy moves the API and the worker without it, since a new
# database container means a restart of Postgres. What runs in there has to be the
# version of the script that calls it.
#
#   . "$SCRIPT_DIR/db-files-lib.sh"; send_db_files "$PROJECT_DIR"
send_db_files() {
  # A script that runs in there now keeps the file it opened: tar puts new ones beside it.
  tar -C "$1" -cf - import scripts \
    | docker exec -i barrelman-db tar -C /app --no-same-owner -xf -
}
