# USGS bridge heights

This optional input refines an existing deck build. Only generated NAVD88 lines
go into ops. No new service, API field, database migration or per-bridge edits.
Keep lidar and the progress database off the serving machine.

## Prepare the file on a worker

1. Use a recent local copy with decks already built. Pick a contiguous area
   inside one or more [USGS 3DEP EPT surveys](https://registry.opendata.aws/usgs-lidar/).
   Check its acquisition metadata for NAVD88 heights **in metres**, and use
   only conterminous US projects. EPT often records only the horizontal
   reference. Project names and publication years do not date the returns.
   Include connecting ramps. Where the area reaches past a survey's edge, name
   the next one after a comma: a deck is read from the first that shows it.
   A second survey is used only if five decks that both show differ by 0.5 m
   at most, in the median. This example covers two 0.025° cells in Brooklyn.
2. From the checkout root, with psql configured for that copy and Python
   3.11 or newer, run the following. Use a new working directory per export
   and survey, one reader at a time. Export again after upgrading the
   reader. Older exports without `cover` ranges and `edges` cannot prove a
   lower surface, even if the same points are still cached.

```bash
psql -XqAt -v ON_ERROR_STOP=1 -v west=-74 -v south=40.675 \
  -v east=-73.975 -v north=40.725 -f tools/deck-lidar/export.sql > decks.jsonl
uv run --no-project --with numpy --with 'laspy[lazrs]>=2.5,<3' \
  python3 tools/deck-lidar/derive.py decks.jsonl \
  NY_NewYorkCity,USGS_Lidar_Point_Cloud_NJ_SdL5_2014_LAS_2015 work/ny
wc -lc work/ny/{profiles,rejected}.jsonl
```

The reader walks the EPT hierarchy and requests only LAZ tiles near a deck.
It starts requests at least 300 ms apart and retries transient failures with
backoff. Stop and repeat the same command to resume. SQLite checkpoints every
completed deck by input, project and reader revision. Output files replace
earlier results only at the end. Use a fresh directory if upstream data changes
under the same project name. For corrupt cached tiles, remove just the worker's
`tiles/` directory before resuming. Use only output from a successful run.

Each station considers returns within 1.5 m, normally every 3 m. The reader
follows a smooth path through clustered heights, dropping isolated points,
withheld returns and noise. It uses the earliest adjusted GPS year near the
line and rejects unknown flight years, ambiguous mapped dates and flights in
or before the latest mapped opening, construction or reconstruction year.
Missing bridge dates are common. They leave a risk of a replaced bridge.

Inspect `rejected.jsonl` by deck ID and reason. A line needs five stations,
at least 70% coverage, visible ends, no gap over 60 m and no large jump.
For a sparse or broken road trace the reader can try a parallel track 3 m
away within the mapped width. It must agree with visible centre returns,
including both sides of a gap. The whole replacement passes the same checks.
An open span close to terrain, an apparent roof at both ends or a link under
12 m needs LAS bridge class 17 at the measured level at five or more stations
and at least 60% of the line. Very short links use five closer stations.

Covered ways are excluded unless a road has a continuous lower trace and
a distinct upper trace 2.5–15 m higher over at least 60% of the cover
and five stations. The lower trace must continue the open part of the same
road. When fewer than five open stations fit, it must meet a unique surveyed
open road at an end. Export that neighbour in the same batch. The import
checks the covered members again and drops a dependent line if its open
neighbour is unavailable. Never edit a generated file to fill gaps.

When two open levels pass, the import can switch to the other level only if
it alone meets the measured continuation. It follows unbranched chains of
tunnel ways to the next deck, allowing for grade. No tunnel interior is
inferred from the roof. Check dates, cover and adjoining profiles before
expanding an area.

## Budget

The cache defaults to 2 GiB per worker directory (`--cache-mib`). Allow at
least 3 GiB for one regional batch including output, temporary files and
checkpoints. Reclaim completed caches before starting more batches. A cold
four-city pilot of 13 decks downloaded 107 MB in 281 seconds. Long decks
and cold caches cost more. A larger study estimated about 35 GB of transfers
for 15,000 decks. With one throttled reader allow days and measure a batch
first. Neither download size nor time is a disk reservation.

On the server budget the combined file, its in-memory parsed copy, saved rows,
database WAL and new meshes. An isolated two-cell subset built 53 decks in
about two minutes including before/after checks with warm terrain. Allow
at least 2 MiB for its compressed meshes.
A full cell can cost much more. Measure with `wc -c`, `pg_total_relation_size`,
`du` and `df` before and after the first cell. With only 28 GB free, keep
the old meshes, run one area at a time and stop before the next area if there
is insufficient headroom for its measured growth and rollback. Avoid a
country-wide build or a database clone on the server.

## Trial and rollout

First rehearse both directions below on an isolated copy with a separate mesh
directory. Use the same OSM snapshot, terrain and landmark inputs before and
after. Compare deck IDs, ways, geometry, heights, neighbouring joins and
crossings. Inspect both road and deck tiles, decoded meshes, route profiles
and tunnel mouths. Do not proceed with a new unexplained defect.

Pause replication, other deck writers and mesh cleanup. Keep the old environment
and profile file. Save the affected rows under a unique dated name **before**
writing. The example assumes a rehearsal confirmed no additional cells are
taken in for moving decks or conflicting IDs. Include every additional cell
in both save and restore predicates if the build expands. Keep a database
backup off-host in case the snapshot differs. Do not run against an evolving
map. Use psql with `ON_ERROR_STOP=1`.

```sql
BEGIN;
SELECT pg_advisory_xact_lock(5393739, 1);
CREATE TABLE decks_before_20261229 AS SELECT * FROM bridge_decks
 WHERE anchor_x >= -740000000 AND anchor_x < -739750000
   AND anchor_y >= 406750000 AND anchor_y < 407250000;
CREATE TABLE cells_before_20261229 AS SELECT * FROM bridge_deck_cells
 WHERE w >= -740000000 AND e <= -739750000 AND s >= 406750000 AND n <= 407250000;
COMMIT;
```

Copy the complete, versioned file to the ops data volume. Combine disjoint
outputs first if keeping earlier regions. Verify the checksum after copying.
Pass the path explicitly for the trial. Run the two commands separately,
checking each log for skipped lines, clashes and unexpected extra cells.

```bash
docker compose cp work/ny/profiles.jsonl barrelman-ops:/data/decks-20261229.jsonl
docker compose exec -T -e BRIDGE_DECKS_LIDAR=/data/decks-20261229.jsonl barrelman-ops \
  bun run import/generate-bridge-decks.ts --bbox=-73.999,40.676,-73.976,40.699 --cell=0.025
docker compose exec -T -e BRIDGE_DECKS_LIDAR=/data/decks-20261229.jsonl barrelman-ops \
  bun run import/generate-bridge-decks.ts --bbox=-73.999,40.701,-73.976,40.724 --cell=0.025
```

Each cell commits separately. Exact membership, sampled centreline, kind,
layer and dates are checked again. Existing model surveys win, and a deck with
a height mapped in OSM (`ele`) keeps it. A lower roadway measured at the height
of the one over it is left as built: the reader saw the upper one. The measured
side eases into an unmeasured shared end. The build compares grades, bends,
spikes, steps, overlaps, crossing clearances and changes of grade at joins
with the ordinary build. It can retain the ordinary segment at a conflict
and taper back to measurements. If the resulting profile still fails, the
whole deck keeps its original heights. Capture stderr and inspect each
`Skipping lidar` entry for the deck ID, rule and any conflicting neighbour.
Reconcile these with the worker rejections. Budget extra CPU in dense areas. A removed or renumbered deck may simply have no match. Compare
accepted IDs to stored rows. A previously kept deck can remain protected by
the ordinary build.

After approval, persist `BRIDGE_DECKS_LIDAR` in the ops environment and
recreate ops so subsequent builds and updates see the same file. Changing it
does not queue cells. Leave incremental builds disabled during rollout.
Restart Martin, wait for health, then restart the API and verify `/health`.
Invalidate any downstream tile caches and use a fresh client. Compare both
`bridge_decks` and `osm_roads`, routes twice after warmup, and the original
views against baseline. Retain backups until sign-off.

## Roll back

Stop further builds, restore the previous ops setting and file, and keep
writers paused. For exactly the same two cells, restore the saved rows and
their original content-addressed mesh references in one transaction.

```sql
BEGIN;
SELECT pg_advisory_xact_lock(5393739, 1);
DELETE FROM bridge_decks WHERE anchor_x >= -740000000 AND anchor_x < -739750000
 AND anchor_y >= 406750000 AND anchor_y < 407250000;
INSERT INTO bridge_decks SELECT * FROM decks_before_20261229;
DELETE FROM bridge_deck_cells WHERE w >= -740000000 AND e <= -739750000
 AND s >= 406750000 AND n <= 407250000;
INSERT INTO bridge_deck_cells SELECT * FROM cells_before_20261229;
COMMIT;
```

Repeat cache invalidation and comparisons. Confirm the saved rows match in
both directions before resuming writers. Retire dated backups and unreferenced
meshes only after acceptance and the client cache retention period.
