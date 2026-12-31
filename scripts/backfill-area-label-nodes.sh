#!/bin/bash
# Fills area_label_nodes on a database imported before osm2pgsql-flex.lua wrote
# it, from the extract the database follows. Mirrors `insert_area_label_nodes`
# there. Skips a completed fill, even for an empty region. update-osm.sh runs it before
# applying diffs, which then keep the table current.
#
# Runs inside barrelman-db:
#   docker exec -e DATABASE_URL=… barrelman-db bash /app/scripts/backfill-area-label-nodes.sh [pbf]
set -euo pipefail

PBF="${1:-/data/region.osm.pbf}"
export PGOPTIONS="${PGOPTIONS:-} -c client_min_messages=warning"
q() { psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -qtA -c "$1"; }

q "CREATE TABLE IF NOT EXISTS area_label_nodes (relation_id int8 NOT NULL, role text NOT NULL, node_id int8 NOT NULL);
   CREATE INDEX IF NOT EXISTS area_label_nodes_relation_id_idx ON area_label_nodes (relation_id);"
filled=$(q "SELECT EXISTS (SELECT 1 FROM area_label_nodes)
    OR COALESCE(obj_description('area_label_nodes'::regclass, 'pg_class'), '') = 'backfilled'")
[ "$filled" = "f" ] || exit 0
[ -f "$PBF" ] || { echo "  $PBF is missing, so existing relation members cannot be recovered."; exit 0; }

echo "  Reading where areas want their labels from $(basename "$PBF")..."
# COPY accepts EOF as success, even when osmium failed halfway through.
# Send COMMIT only after the whole pipeline succeeds. Otherwise disconnect
# with the transaction open so the next run can retry from scratch.
{
  echo 'BEGIN;'
  echo 'COPY area_label_nodes (relation_id, role, node_id) FROM STDIN;'
  # OPL: r123 … Mn456@label,w789@outer
  osmium tags-filter "$PBF" r/type=boundary,multipolygon,site,associatedStreet,building --omit-referenced -f opl -o - \
    | awk '{
        for (i = 2; i <= NF; i++) if (substr($i, 1, 1) == "M") {
          n = split(substr($i, 2), member, ",")
          for (j = 1; j <= n; j++)
            if (member[j] ~ /^n[0-9]+@(label|admin_centre)$/) {
              split(substr(member[j], 2), part, "@")
              print substr($1, 2) "\t" part[2] "\t" part[1]
            }
        }
      }'
  echo '\.'
  echo "COMMENT ON TABLE area_label_nodes IS 'backfilled';"
  echo 'COMMIT;'
} | psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q
echo "  $(q "SELECT count(*) FROM area_label_nodes") label nodes."
