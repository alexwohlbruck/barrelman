"""Pure parts of the contour build: cells, bands, terrarium decoding, metadata."""

import json
import math
import warnings
from dataclasses import dataclass

import numpy as np

CELL_ZOOM = 10
MAX_ZOOM = 13
DEM_ZOOM = 12
EARTH = 20037508.342789244


@dataclass(frozen=True)
class Band:
    target: str
    interval: int
    index_every: int
    minzoom: int
    maxzoom: int
    dem_zoom: int

    @property
    def layer_key(self) -> str:
        return f"{self.target}_{self.interval}"


# Each zoom range carries only its own interval, so z12 shows 20 m lines without
# the 50 m ones from z10 wedged between them. Coarser bands are drawn from a
# coarser DEM, which keeps their tiles small.
BANDS = {
    "m": [
        Band("contour", 50, 250, 10, 11, 10),
        Band("contour", 20, 100, 12, 12, 11),
        Band("contour", 10, 50, 13, MAX_ZOOM, DEM_ZOOM),
    ],
    "ft": [
        Band("contour_ft", 100, 500, 10, 11, 10),
        Band("contour_ft", 50, 250, 12, 12, 11),
        Band("contour_ft", 25, 100, 13, MAX_ZOOM, DEM_ZOOM),
    ],
}


def is_index(ele: int, band: Band) -> bool:
    return ele % band.index_every == 0


def lng_to_x(lng: float, z: int) -> float:
    return (lng + 180.0) / 360.0 * (1 << z)


def lat_to_y(lat: float, z: int) -> float:
    lat = max(min(lat, 85.0511), -85.0511)
    r = math.radians(lat)
    return (1.0 - math.log(math.tan(r) + 1.0 / math.cos(r)) / math.pi) / 2.0 * (1 << z)


def cells_for_bboxes(bboxes, z: int = CELL_ZOOM):
    """Every z tile touching any [west, south, east, north] box, each once, in row order."""
    seen = set()
    n = 1 << z
    for west, south, east, north in bboxes:
        x0 = max(0, int(math.floor(lng_to_x(west, z))))
        x1 = min(n - 1, int(math.ceil(lng_to_x(east, z))) - 1)
        y0 = max(0, int(math.floor(lat_to_y(north, z))))
        y1 = min(n - 1, int(math.ceil(lat_to_y(south, z))) - 1)
        for y in range(y0, y1 + 1):
            for x in range(x0, x1 + 1):
                seen.add((z, x, y))
    return sorted(seen, key=lambda c: (c[2], c[1]))


def tile_bounds_3857(z: int, x: int, y: int):
    size = 2 * EARTH / (1 << z)
    west = -EARTH + x * size
    north = EARTH - y * size
    return west, north - size, west + size, north


def tile_range_in_cell(cell, z: int, x: int, y: int) -> bool:
    cz, cx, cy = cell
    if z < cz:
        return False
    shift = z - cz
    return (x >> shift) == cx and (y >> shift) == cy


def decode_terrarium(r: np.ndarray, g: np.ndarray, b: np.ndarray) -> np.ndarray:
    """Metres, NaN where the tile was missing (all three channels zero)."""
    ele = r.astype(np.float32) * 256.0 + g.astype(np.float32) + b.astype(np.float32) / 256.0 - 32768.0
    ele[(r == 0) & (g == 0) & (b == 0)] = np.nan
    return ele


_KERNEL = np.array([1, 4, 6, 4, 1], dtype=np.float32)


def _blur_axis(a: np.ndarray, axis: int) -> np.ndarray:
    pad = [(0, 0), (0, 0)]
    pad[axis] = (2, 2)
    p = np.pad(a, pad, mode="edge")
    out = np.zeros_like(a)
    for i, w in enumerate(_KERNEL):
        sl = [slice(None), slice(None)]
        sl[axis] = slice(i, i + a.shape[axis])
        out += w * p[tuple(sl)]
    return out


def smooth(dem: np.ndarray) -> np.ndarray:
    """A 5 × 5 binomial blur that ignores missing cells, so lines don't wobble along pixel steps."""
    valid = ~np.isnan(dem)
    values = np.where(valid, dem, 0).astype(np.float32)
    weights = valid.astype(np.float32)
    num = _blur_axis(_blur_axis(values, 0), 1)
    den = _blur_axis(_blur_axis(weights, 0), 1)
    with np.errstate(invalid="ignore", divide="ignore"):
        out = num / den
    out[~valid] = np.nan
    return out


def downsample(dem: np.ndarray, factor: int) -> np.ndarray:
    """Block mean over factor × factor cells, ignoring missing ones."""
    if factor == 1:
        return dem
    rows, cols = (dem.shape[0] // factor) * factor, (dem.shape[1] // factor) * factor
    blocks = dem[:rows, :cols].reshape(rows // factor, factor, cols // factor, factor)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        return np.nanmean(blocks, axis=(1, 3)).astype(np.float32)


def mbtiles_metadata(label: str, bounds) -> dict:
    fields = {"ele": "Number", "idx": "Number"}
    layers = []
    for unit, bands in BANDS.items():
        layers.append({
            "id": bands[0].target,
            "description": f"Contour lines in {'metres' if unit == 'm' else 'feet'}; idx is 1 on index lines",
            "fields": fields,
            "minzoom": min(b.minzoom for b in bands),
            "maxzoom": max(b.maxzoom for b in bands),
        })
    west, south, east, north = bounds
    return {
        "name": "contours",
        "description": f"Contour lines from Mapterhorn terrain: {label}",
        "format": "pbf",
        "type": "overlay",
        "minzoom": str(CELL_ZOOM),
        "maxzoom": str(MAX_ZOOM),
        "bounds": f"{west},{south},{east},{north}",
        "attribution": '<a href="https://mapterhorn.com/attribution">© Mapterhorn</a>',
        "json": json.dumps({"vector_layers": layers}),
    }
