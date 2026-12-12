"""Contour lines from terrarium DEM tiles, written to one MBTiles of vector tiles.

The work is split into cells, one per tile at CELL_ZOOM. Each cell reads its DEM
with a margin, draws metre and foot contours with GDAL, tiles them at every zoom
from CELL_ZOOM to the max zoom, and keeps only the tiles inside the cell, so
cells never overlap and a run can stop and resume at any cell.

Run by scripts/build-contours.sh inside a GDAL image. Pure helpers live in
contour_plan.py, which has its own tests.
"""

import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed

import numpy as np
from osgeo import gdal, ogr, osr

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from contour_plan import (  # noqa: E402
    BANDS,
    CELL_ZOOM,
    DEM_ZOOM,
    MAX_ZOOM,
    Band,
    downsample,
    cells_for_bboxes,
    decode_terrarium,
    is_index,
    mbtiles_metadata,
    smooth,
    tile_bounds_3857,
    tile_range_in_cell,
)

gdal.UseExceptions()
ogr.UseExceptions()

EARTH = 20037508.342789244
TILE_PX = 512
MARGIN_PX = 48
SKIP_RELIEF_M = 5.0
MIN_LENGTH_PX = 3
NODATA = -99999.0
CACHE_MAX_BYTES = 2 << 30
USER_AGENT = "barrelman-contours"
EXIT_DISK = 3
FEET_PER_METRE = 3.28084


class DemTiles:
    """Terrarium tiles from a {z}/{x}/{y} template, cached on disk; a 404 is no data."""

    def __init__(self, template: str, cache_dir: str):
        self.template = template
        self.cache_dir = cache_dir

    def _path(self, z, x, y):
        return os.path.join(self.cache_dir, str(z), str(x), f"{y}.webp")

    def _fetch(self, z, x, y):
        path = self._path(z, x, y)
        if os.path.exists(path):
            return path if os.path.getsize(path) else None
        url = self.template.replace("{z}", str(z)).replace("{x}", str(x)).replace("{y}", str(y))
        body = b""
        for attempt in range(4):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
                with urllib.request.urlopen(req, timeout=60) as res:
                    body = res.read()
                break
            except urllib.error.HTTPError as e:
                if e.code in (204, 404):
                    break
                if attempt == 3:
                    raise
            except (urllib.error.URLError, TimeoutError):
                if attempt == 3:
                    raise
            time.sleep(2 ** attempt)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.{os.getpid()}.part"
        with open(tmp, "wb") as f:
            f.write(body)
        os.replace(tmp, path)
        return path if body else None

    def _decode(self, path):
        if path is None:
            return None
        ds = gdal.Open(path)
        rgb = ds.ReadAsArray()
        return decode_terrarium(rgb[0], rgb[1], rgb[2])

    def mosaic(self, z: int, x0: int, y0: int, x1: int, y1: int):
        """Elevation over tiles x0..x1, y0..y1 inclusive (NaN where missing) and its geotransform."""
        coords = [(x, y) for y in range(y0, y1 + 1) for x in range(x0, x1 + 1)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            paths = list(pool.map(lambda c: self._fetch(z, c[0] % (1 << z), c[1]), coords))
        out = np.full(((y1 - y0 + 1) * TILE_PX, (x1 - x0 + 1) * TILE_PX), np.nan, dtype=np.float32)
        for (x, y), path in zip(coords, paths):
            tile = self._decode(path)
            if tile is not None:
                r, c = (y - y0) * TILE_PX, (x - x0) * TILE_PX
                out[r:r + TILE_PX, c:c + TILE_PX] = tile
        west, _, _, north = tile_bounds_3857(z, x0, y0)
        px = 2 * EARTH / (1 << z) / TILE_PX
        return out, (west, px, 0, north, 0, -px)


def cell_dem(tiles: DemTiles, cell):
    """The cell's elevation at DEM_ZOOM with MARGIN_PX around it."""
    cz, cx, cy = cell
    k = 1 << (DEM_ZOOM - cz)
    n = 1 << DEM_ZOOM
    y0, y1 = max(0, cy * k - 1), min(n - 1, cy * k + k)
    dem, geo = tiles.mosaic(DEM_ZOOM, cx * k - 1, y0, cx * k + k, y1)
    top = (cy * k - y0) * TILE_PX - MARGIN_PX
    bottom = top + k * TILE_PX + 2 * MARGIN_PX
    left = TILE_PX - MARGIN_PX
    right = left + k * TILE_PX + 2 * MARGIN_PX
    top_c = max(0, top)
    dem = dem[top_c:bottom, left:right]
    return dem, (geo[0] + left * geo[1], geo[1], 0, geo[3] + top_c * geo[5], 0, geo[5])


def dem_raster(dem: np.ndarray, geo, srs):
    data = np.where(np.isnan(dem), NODATA, dem).astype(np.float32)
    rows, cols = data.shape
    mem = gdal.GetDriverByName("MEM").Create("", cols, rows, 1, gdal.GDT_Float32)
    mem.SetGeoTransform(geo)
    mem.SetProjection(srs.ExportToWkt())
    band = mem.GetRasterBand(1)
    band.SetNoDataValue(NODATA)
    band.WriteArray(data)
    return mem


def write_band(out_ds, dem: np.ndarray, geo, srs, unit: str, band: Band) -> int:
    """Draws one band's lines into its own layer of out_ds; returns how many."""
    factor = 2 ** (DEM_ZOOM - band.dem_zoom)
    coarse = downsample(dem, factor)
    if unit == "ft":
        coarse = coarse * FEET_PER_METRE
    coarse_geo = (geo[0], geo[1] * factor, 0, geo[3], 0, geo[5] * factor)
    mem = dem_raster(coarse, coarse_geo, srs)

    scratch = gdal.GetDriverByName("MEM").Create("", 0, 0, 0, gdal.GDT_Unknown)
    raw = scratch.CreateLayer("raw", srs=srs, geom_type=ogr.wkbLineString)
    raw.CreateField(ogr.FieldDefn("ele", ogr.OFTReal))
    gdal.ContourGenerateEx(mem.GetRasterBand(1), raw, options=[
        f"LEVEL_INTERVAL={band.interval}", "ELEV_FIELD=ele", f"NODATA={NODATA}",
    ])

    out = out_ds.CreateLayer(band.layer_key, srs=srs, geom_type=ogr.wkbLineString)
    out.CreateField(ogr.FieldDefn("ele", ogr.OFTInteger))
    out.CreateField(ogr.FieldDefn("idx", ogr.OFTInteger))
    defn = out.GetLayerDefn()
    min_length = MIN_LENGTH_PX * coarse_geo[1]
    count = 0
    out.StartTransaction()
    for feat in raw:
        ele = int(round(feat.GetField("ele")))
        geom = feat.GetGeometryRef()
        if ele == 0 or geom.Length() < min_length:
            continue
        f = ogr.Feature(defn)
        f.SetField("ele", ele)
        f.SetField("idx", 1 if is_index(ele, band) else 0)
        f.SetGeometry(geom)
        out.CreateFeature(f)
        count += 1
    out.CommitTransaction()
    return count


def build_cell(cell, dem_template: str, cache_dir: str, tmp_root: str, simplification: float):
    """Returns (cell, mbtiles path or None, stats); a failed cell is retried on the next run."""
    started = time.time()
    try:
        return _build_cell(cell, dem_template, cache_dir, tmp_root, simplification, started)
    except Exception as e:  # noqa: BLE001
        return cell, None, {"error": str(e).splitlines()[0], "seconds": time.time() - started}


def _build_cell(cell, dem_template, cache_dir, tmp_root, simplification, started):
    tiles = DemTiles(dem_template, cache_dir)
    srs = osr.SpatialReference()
    srs.ImportFromEPSG(3857)

    preview, _ = tiles.mosaic(*cell, cell[1], cell[2])
    valid = preview[~np.isnan(preview)]
    if valid.size == 0 or float(valid.max() - valid.min()) < SKIP_RELIEF_M or float(valid.max()) <= 0:
        return cell, None, {"skipped": True, "seconds": time.time() - started}

    dem, geo = cell_dem(tiles, cell)
    dem = smooth(dem)

    conf = {b.layer_key: {"target_name": b.target, "minzoom": b.minzoom, "maxzoom": b.maxzoom}
            for bands in BANDS.values() for b in bands}
    z, x, y = cell
    tmp_dir = tempfile.mkdtemp(dir=tmp_root)
    path = os.path.join(tmp_dir, f"cell-{z}-{x}-{y}.mbtiles")
    out_ds = gdal.GetDriverByName("MBTiles").Create(path, 0, 0, 0, gdal.GDT_Unknown, options=[
        f"MINZOOM={CELL_ZOOM}", f"MAXZOOM={MAX_ZOOM}", f"CONF={json.dumps(conf)}",
        "BUFFER=32", f"SIMPLIFICATION={simplification}",
        "MAX_SIZE=1000000", f"TEMPORARY_DB={os.path.join(tmp_dir, 'features.db')}",
    ])
    features = sum(write_band(out_ds, dem, geo, srs, unit, b) for unit, bands in BANDS.items() for b in bands)
    out_ds = None
    return cell, path, {"skipped": False, "features": features, "seconds": time.time() - started}


def prune_cache(cache_dir: str, max_bytes: int):
    """Drops the oldest DEM tiles once the cache passes max_bytes; rows of cells reuse their neighbours'."""
    files = []
    for root, _, names in os.walk(cache_dir):
        for n in names:
            p = os.path.join(root, n)
            try:
                st = os.stat(p)
            except FileNotFoundError:
                continue
            files.append((st.st_mtime, st.st_size, p))
    total = sum(f[1] for f in files)
    if total <= max_bytes:
        return
    for _, size, p in sorted(files):
        if total <= max_bytes * 0.7:
            break
        try:
            os.remove(p)
        except FileNotFoundError:
            pass
        total -= size


def open_archive(path: str, coverage_label: str, bounds):
    db = sqlite3.connect(path)
    db.executescript("""
        PRAGMA journal_mode=DELETE;
        CREATE TABLE IF NOT EXISTS metadata (name TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE IF NOT EXISTS tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB);
        CREATE UNIQUE INDEX IF NOT EXISTS tile_index ON tiles (zoom_level, tile_column, tile_row);
        CREATE TABLE IF NOT EXISTS contour_cells (z INTEGER, x INTEGER, y INTEGER, state TEXT, seconds REAL, PRIMARY KEY (z, x, y));
    """)
    for name, value in mbtiles_metadata(coverage_label, bounds).items():
        db.execute("INSERT OR REPLACE INTO metadata VALUES (?, ?)", (name, value))
    db.commit()
    return db


def merge_cell(db, cell, cell_path: str, stats) -> int:
    count = 0
    if stats.get("error"):
        return 0
    if cell_path:
        src = sqlite3.connect(cell_path)
        rows = src.execute("SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles").fetchall()
        src.close()
        for z, x, tms_y, data in rows:
            y = (1 << z) - 1 - tms_y
            if not tile_range_in_cell(cell, z, x, y):
                continue
            db.execute("INSERT OR REPLACE INTO tiles VALUES (?, ?, ?, ?)", (z, x, tms_y, data))
            count += 1
        shutil.rmtree(os.path.dirname(cell_path), ignore_errors=True)
    state = "skipped" if stats.get("skipped") else "done"
    db.execute("INSERT OR REPLACE INTO contour_cells VALUES (?, ?, ?, ?, ?)", (*cell, state, stats["seconds"]))
    db.commit()
    return count


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--areas", required=True, help="JSON: {key: {label, bboxes}} for the chosen coverage")
    p.add_argument("--out", required=True)
    p.add_argument("--dem-template", default="https://tiles.mapterhorn.com/{z}/{x}/{y}.webp")
    p.add_argument("--simplification", type=float, default=8,
                   help="Douglas-Peucker tolerance in tile units (4096 a tile)")
    p.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    p.add_argument("--limit", type=int, default=0, help="Stop after this many cells (for a measured sample)")
    p.add_argument("--cells", default="", help="Only these cells, as z/x/y joined by commas")
    p.add_argument("--work-dir", default="")
    p.add_argument("--min-free-gb", type=float, default=10,
                   help="Stop, resumably, when the output volume has less free space")
    args = p.parse_args()

    areas = json.loads(args.areas)
    bboxes = [b for a in areas.values() for b in a["bboxes"]]
    label = ", ".join(a["label"] for a in areas.values())
    if args.cells:
        cells = [tuple(int(v) for v in c.split("/")) for c in args.cells.split(",")]
    else:
        cells = cells_for_bboxes(bboxes)

    work = args.work_dir or os.path.join(os.path.dirname(os.path.abspath(args.out)), ".contours-work")
    cache_dir = os.path.join(work, "dem-cache")
    tmp_root = os.path.join(work, "cells")
    os.makedirs(cache_dir, exist_ok=True)
    os.makedirs(tmp_root, exist_ok=True)

    west = min(b[0] for b in bboxes)
    south = min(b[1] for b in bboxes)
    east = max(b[2] for b in bboxes)
    north = max(b[3] for b in bboxes)
    db = open_archive(args.out, label, (west, south, east, north))
    done = {tuple(r) for r in db.execute("SELECT z, x, y FROM contour_cells")}
    todo = [c for c in cells if c not in done]
    if args.limit:
        todo = todo[: args.limit]
    print(f"[contours] {len(cells)} cells in coverage, {len(done)} already built, {len(todo)} to build "
          f"with {args.workers} workers", flush=True)

    started = time.time()
    built = skipped = failed = tiles = 0
    out_of_disk = False
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(build_cell, c, args.dem_template, cache_dir, tmp_root, args.simplification)
                   for c in todo]
        for i, fut in enumerate(as_completed(futures), 1):
            cell, path, stats = fut.result()
            tiles += merge_cell(db, cell, path, stats)
            if stats.get("error"):
                failed += 1
                print(f"[contours] cell {cell[0]}/{cell[1]}/{cell[2]} failed: {stats['error']}", flush=True)
            elif stats["skipped"]:
                skipped += 1
            else:
                built += 1
            if i % 50 == 0:
                prune_cache(cache_dir, CACHE_MAX_BYTES)
            if i % 50 == 0 or i == len(todo):
                print(f"[contours] {i}/{len(todo)} cells: {built} built, {skipped} without relief, "
                      f"{failed} failed, {time.time() - started:.0f}s, "
                      f"{os.path.getsize(args.out) / 1e6:.0f} MB", flush=True)
            if shutil.disk_usage(os.path.dirname(os.path.abspath(args.out))).free < args.min_free_gb * 1e9:
                print(f"[contours] under {args.min_free_gb} GB free; stopping (run again to resume)", flush=True)
                out_of_disk = True
                for f in futures:
                    f.cancel()
                break

    db.close()
    elapsed = time.time() - started
    size = os.path.getsize(args.out)
    print(f"[contours] built {built} cells, skipped {skipped} without relief, {failed} failed, "
          f"in {elapsed:.0f}s; {tiles} tiles; archive {size / 1e6:.1f} MB", flush=True)
    shutil.rmtree(tmp_root, ignore_errors=True)
    if out_of_disk:
        return EXIT_DISK
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
