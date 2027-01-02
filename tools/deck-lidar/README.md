# USGS bridge heights

This optional input refines an existing deck build. Only generated NAVD88 lines
go into ops. No new service, API field, database migration or per-bridge edits.
Keep lidar and the progress database off the serving machine.

## Prepare the file on a worker

1. Use a recent local copy with decks already built. Pick a contiguous area
   inside one or more [USGS 3DEP EPT surveys](https://registry.opendata.aws/usgs-lidar/).
   Use only conterminous US projects. A survey must state NAVD88 heights in
   metres, in its own header or those of its files. One that states nothing is
   taken only beside one that does and overlaps it; one that states anything
   else is refused. Project names and publication years do not date the returns.
   Include connecting ramps. Where the area reaches past a survey's edge, name
   the next one after a comma: a deck is read from the first that shows it.
   A second survey is used only if five decks that both show, and four in five
   of them, lie within 0.5 m of each other, up or down. This example covers two 0.025° cells in Brooklyn.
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
A road's doubt of a roof is also lifted where at least one open road already
measured ends on it, and every one that does is within 0.5 m of its height:
no road joins a roof at its level. Without such a road it stays out.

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

## What the import checks

`profiles.jsonl` starts with its number of decks and a checksum. A file that is
missing, cut off, edited or over 64 MiB stops a build or an update before it
reads the queue, so no entry loses a try and no cell is written. To cover
several regions, export and read them in one run rather than joining files.

Each deck is matched on the present map: ways, line, kind, layer, cover and
dates. Landmark surveys win, and so does a height in OSM (`ele`) on a node or
way of the deck or on its bridge. Readings are eased into neighbours that have
none. A reading keeps the ordinary height around a place, and the whole deck
does if that does not help, where it would

- put a deck on the other side of a road, walkway or track it crosses or lies
  over, or leave less room than what passes under needs (5.3 m for roads and
  tracks, 4 m for walkways, deck included), or less than there was if that was
  short already;
- come down on a way on the ground under it in the same sense;
- leave a step at a landing that was not there: where the road's heights beyond
  the deck end, or where the deck ends over 1.5 m above the terrain, from which
  the MapLibre map lays no road bed;
- take a roadway, walkway or track a storey away from the one beside it that
  stays;
- make a step, overlap, sharp bend or steep grade worse.

Each deck left as it was is logged as `Skipping lidar` with the reason.

## Roll out

Rehearse on a copy first. Then, on the server, with the file in the ops data
volume:

```bash
docker compose cp work/ny/profiles.jsonl barrelman-ops:/data/decks-ny.jsonl
R="docker compose exec -T barrelman-ops bun run import/roll-out-bridge-decks.ts"
$R apply --name ny --bbox=-73.999,40.776,-73.876,40.899 --lidar /data/decks-ny.jsonl --dry-run
$R apply --name ny --bbox=-73.999,40.776,-73.876,40.899 --lidar /data/decks-ny.jsonl
```

`--bbox` takes whole 0.025° cells. All of them are built before anything is
written and then replace the old decks at once. Nothing changes if decks were
never built somewhere in the area, if a deck has moved out of it or its id is
held by one outside (take a larger box), if a stored deck's mesh is missing, or
if two decks would change places. Updates step aside meanwhile and leave
their queue.

Then set `BRIDGE_DECKS_LIDAR` to the same path in the ops environment and
recreate ops. Until that is done builds and updates refuse to run, as they would
undo the rollout a cell at a time. Restart Martin, then the API.

## Roll back

```bash
$R rollback --name ny
```

This puts the replaced rows back exactly, in one transaction, and touches no
other cell. Cells an OSM update rebuilt since the rollout are queued again, so
that the next Update Bridge Decks brings them up to date with the old heights.
Then unset `BRIDGE_DECKS_LIDAR`, recreate ops and restart Martin and the API.

Maps may show a tile from their cache for up to a week. The mesh files of both
generations are therefore held under `rollouts/` in `BRIDGE_MESH_DIR` as well,
and `finish --name ny` is refused until eight days after the last change. It
drops the kept rows and the second names, and ends the way back. `status` lists
rollouts.
