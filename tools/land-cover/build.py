"""Build land_cover.pmtiles, the worldwide land cover tiles, from ESA WorldCover.

    python build.py <work dir> [--jobs 3] [--bounds west,south,east,north]

Three resumable steps, each skipping what is already in the work directory:
the 80 m overview of every WorldCover tile is fetched, the classes are put on
one Web Mercator raster per zoom, and every tile is cut and simplified from
its zoom's raster. See README.md for what each needs.
"""
import argparse, functools, gzip, hashlib, json, os, sqlite3, time, urllib.request, zlib
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import Pool

import numpy as np

import polygons
from polygons import CLASSES, REMAP, SIDE

BUCKET = "https://esa-worldcover.s3.eu-central-1.amazonaws.com"
SOURCE = "v200/2021/map/ESA_WorldCover_10m_2021_v200_%s_Map.tif"
OVERVIEW = 4500          # pixels a side of the overview read, over 3 degrees
MAX_ZOOM = 8
BASE_LEVEL = 9           # rasters start one level finer than the last tiles
CHUNK = 4096
CREDIT = ('<a href="https://esa-worldcover.org/en/data-access" target="_blank">© ESA WorldCover project 2021 / '
          "Contains modified Copernicus Sentinel data (2021) processed by ESA WorldCover consortium</a>")


def store(path, array):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".part", "wb") as f:
        f.write(zlib.compress(array.tobytes(), 2))
    os.replace(path + ".part", path)


# ── 1. WorldCover ────────────────────────────────────────────────────────

def source_tiles():
    grid = json.load(urllib.request.urlopen(f"{BUCKET}/esa_worldcover_grid.geojson", timeout=60))
    return [f["properties"]["ll_tile"] for f in grid["features"]]


def corner(name):
    lat, lon = int(name[1:3]), int(name[4:7])
    return (lon if name[3] == "E" else -lon), (lat if name[0] == "N" else -lat)


def fetch(name):
    import rasterio

    path = f"source/{name}.z"
    if os.path.exists(path):
        return
    for attempt in range(5):
        try:
            with rasterio.open(f"/vsicurl/{BUCKET}/{SOURCE % name}", OVERVIEW_LEVEL=2) as d:
                a = d.read(1)
            if a.shape != (OVERVIEW, OVERVIEW):
                raise ValueError(f"{name} is {a.shape}")
            return store(path, a)
        except Exception:
            if attempt == 4:
                raise
            time.sleep(3 * (attempt + 1))


# ── 2. One raster per zoom ───────────────────────────────────────────────

def width(level):
    return SIDE << level


def chunk_path(level, cx, cy):
    return f"raster/{level}/{cx}_{cy}.z"


@functools.lru_cache(12)
def chunk(level, cx, cy):
    side = min(CHUNK, width(level))
    n = width(level) // side
    path = chunk_path(level, cx % n, cy)
    if not 0 <= cy < n or not os.path.exists(path):
        return None
    with open(path, "rb") as f:
        return np.frombuffer(zlib.decompress(f.read()), np.uint8).reshape(side, side)


def window(level, x0, y0, w, h):
    """Classes over any window: it wraps east to west and is empty past the poles."""
    side = min(CHUNK, width(level))
    out = np.zeros((h, w), np.uint8)
    for cy in range(y0 // side, (y0 + h - 1) // side + 1):
        for cx in range(x0 // side, (x0 + w - 1) // side + 1):
            a = chunk(level, cx, cy)
            if a is None:
                continue
            X, Y = cx * side, cy * side
            xa, xb = max(x0, X), min(x0 + w, X + side)
            ya, yb = max(y0, Y), min(y0 + h, Y + side)
            out[ya - y0:yb - y0, xa - x0:xb - x0] = a[ya - Y:yb - Y, xa - X:xb - X]
    return out


@functools.lru_cache(6)
def source(lon, lat):
    path = f"source/{'N' if lat >= 0 else 'S'}{abs(lat):02d}{'E' if lon >= 0 else 'W'}{abs(lon):03d}.z"
    if not os.path.exists(path):
        return None
    with open(path, "rb") as f:
        return REMAP[np.frombuffer(zlib.decompress(f.read()), np.uint8).reshape(OVERVIEW, OVERVIEW)]


def base_chunk(at):
    cx, cy = at
    if os.path.exists(chunk_path(BASE_LEVEL, cx, cy)):
        return
    w = width(BASE_LEVEL)
    lon = (np.arange(cx * CHUNK, (cx + 1) * CHUNK) + 0.5) / w * 360 - 180
    y = (np.arange(cy * CHUNK, (cy + 1) * CHUNK) + 0.5) / w
    lat = np.degrees(np.arctan(np.sinh(np.pi * (1 - 2 * y))))
    out = np.zeros((CHUNK, CHUNK), np.uint8)
    # WorldCover stops at 60° south; what lies beyond is Antarctica.
    out[lat < -60] = CLASSES.index("ice")
    west, south = np.floor(lon / 3).astype(int) * 3, np.floor(lat / 3).astype(int) * 3
    per_degree = OVERVIEW / 3
    for la in np.unique(south):
        rows = np.nonzero(south == la)[0]
        for lo in np.unique(west):
            a = source(int(lo), int(la))
            if a is None:
                continue
            cols = np.nonzero(west == lo)[0]
            r = np.clip(((la + 3 - lat[rows]) * per_degree).astype(int), 0, OVERVIEW - 1)
            c = np.clip(((lon[cols] - lo) * per_degree).astype(int), 0, OVERVIEW - 1)
            found, at = a[r[:, None], c], np.ix_(rows, cols)
            out[at] = np.where(found == 0, out[at], found)
    if out.any():
        store(chunk_path(BASE_LEVEL, cx, cy), out)


def halved_chunk(at):
    level, cx, cy = at
    if os.path.exists(chunk_path(level, cx, cy)):
        return
    side = min(CHUNK, width(level))
    out = polygons.halve(window(level + 1, 2 * cx * side - 1, 2 * cy * side - 1, 2 * side + 2, 2 * side + 2), 11)
    if out.any():
        store(chunk_path(level, cx, cy), out)


# ── 3. Tiles ─────────────────────────────────────────────────────────────

# Tiles with one class all over, as at sea and on the ice caps, are all alike.
PLAIN = {}


def tile(at):
    z, x, y = at
    last = z == MAX_ZOOM
    least = 160 if last else 240
    rim = polygons.rim(least)
    side = SIDE + 2 * rim
    a = window(z, x * SIDE - rim, y * SIDE - rim, side, side)
    low, high = int(a.min()), int(a.max())
    plain = (z, high) if low == high else None
    if plain in PLAIN:
        return at, PLAIN[plain]
    # Clients overzoom the last tiles, perhaps past every other source of
    # water, so those carry their own and cover the open sea too.
    if not last and not a.any():
        return at, None
    body = polygons.build(a, least=least, tol=1.0, votes=2, water=last)[0]
    out = gzip.compress(body, 9, mtime=0) if body else None
    if plain:
        PLAIN[plain] = out
    return at, out


def blocks(n, xs, ys):
    """Every cell of an n by n grid within two ranges, neighbours together so caches hit."""
    for by in range(0, n, 4):
        for bx in range(0, n, 4):
            for y in range(max(by, ys[0]), min(by + 4, n, ys[1] + 1)):
                for x in range(max(bx, xs[0]), min(bx + 4, n, xs[1] + 1)):
                    yield x, y


def span(bounds, n):
    """Columns and rows of an n by n grid of the world that `bounds` meets."""
    w, s, e, n_ = bounds
    row = lambda lat: (1 - np.arcsinh(np.tan(np.radians(lat))) / np.pi) / 2 * n
    clip = lambda v: int(min(max(v, 0), n - 1))
    return (clip((w + 180) / 360 * n), clip((e + 180) / 360 * n)), (clip(row(min(n_, 85.05))), clip(row(max(s, -85.05))))


def pack(db, out):
    from pmtiles.tile import Compression, TileType, zxy_to_tileid
    from pmtiles.writer import write

    rows = sorted((zxy_to_tileid(z, x, y), z, x, y) for z, x, y in db.execute("select z,x,y from t where b is not null"))
    with write(out + ".part") as w:
        for i, *at in rows:
            w.write_tile(i, db.execute("select b from t where z=? and x=? and y=?", at).fetchone()[0])
        w.finalize(
            dict(tile_type=TileType.MVT, tile_compression=Compression.GZIP, min_zoom=0, max_zoom=MAX_ZOOM,
                 min_lon_e7=-1800000000, min_lat_e7=-850511287, max_lon_e7=1800000000, max_lat_e7=850511287,
                 center_zoom=2, center_lon_e7=0, center_lat_e7=0),
            dict(name="Land cover", description="Simplified from ESA WorldCover 2021 v200 (CC-BY 4.0)",
                 attribution=CREDIT, type="overlay",
                 vector_layers=[dict(id="land_cover", minzoom=0, maxzoom=MAX_ZOOM, fields={"class": "String"})]))
    os.replace(out + ".part", out)
    digest = hashlib.sha256()
    with open(out, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    print(f"{out}: {len(rows)} tiles, {os.path.getsize(out) / 1e6:.0f} MB, sha256 {digest.hexdigest()}")


def main():
    args = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    args.add_argument("work")
    args.add_argument("--jobs", type=int, default=3)
    args.add_argument("--bounds", type=lambda v: tuple(map(float, v.split(","))), default=(-180, -90, 180, 90))
    args = args.parse_args()
    os.environ.update(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR", GDAL_HTTP_MAX_RETRY="5", GDAL_HTTP_TIMEOUT="60")
    os.makedirs(args.work, exist_ok=True)
    os.chdir(args.work)
    w, s, e, n = args.bounds
    names = [t for t in source_tiles() if w < corner(t)[0] + 3 and corner(t)[0] < e and s < corner(t)[1] + 3 and corner(t)[1] < n]
    print(len(names), "WorldCover tiles")
    with ThreadPoolExecutor(4) as threads:
        list(threads.map(fetch, names))
    db = sqlite3.connect("tiles.db")
    db.execute("create table if not exists t(z int, x int, y int, b blob, primary key(z, x, y))")
    with Pool(args.jobs) as pool:
        cells = lambda level, side: blocks(max(width(level) // side, 1), *span(args.bounds, max(width(level) // side, 1)))
        list(pool.imap_unordered(base_chunk, cells(BASE_LEVEL, CHUNK), chunksize=16))
        for level in range(BASE_LEVEL - 1, -1, -1):
            list(pool.imap_unordered(halved_chunk, [(level, *c) for c in cells(level, CHUNK)], chunksize=4))
            print("raster", level)
        have = set(db.execute("select z,x,y from t"))
        todo = ((z, *c) for z in range(MAX_ZOOM + 1) for c in cells(z, SIDE) if (z, *c) not in have)
        for k, (at, body) in enumerate(pool.imap_unordered(tile, todo, chunksize=16)):
            db.execute("insert or replace into t values(?,?,?,?)", (*at, body))
            if k % 1000 == 0:
                db.commit()
                print("tiles", k)
    db.commit()
    pack(db, "land_cover.pmtiles")


if __name__ == "__main__":
    main()
