# Land cover tiles

Builds `land_cover.pmtiles`: worldwide land cover as crisp polygons, z0 to z8,
for zoomed-out maps. It is made once from a static dataset, so it runs on any
machine with room to work, not on the server and not on a schedule.

```bash
python -m venv venv && venv/bin/pip install -r requirements.txt
venv/bin/python build.py work --jobs 3
```

It resumes where it stopped. `--bounds west,south,east,north` builds a sample.

| Step | Reads | Writes to the work directory |
|---|---|---|
| Fetch | the 80 m overview of all 2,651 [ESA WorldCover 2021 v200](https://esa-worldcover.org) tiles, about 4 GB | `source/` |
| Rasters | `source/` | `raster/`, one Web Mercator raster per zoom |
| Tiles | `raster/` | `tiles.db`, then `land_cover.pmtiles` |

Allow 20 GB of disk and a few hours on three cores. Delete the work directory
afterwards.

## What is in a tile

One layer, `land_cover`, of polygons with a `class`: `forest`, `scrub`,
`grass`, `crop`, `built`, `bare`, `ice`, `wetland` (mangroves included) or
`moss`. At z8, where clients start to overzoom, there is also `water`, for
places no other source covers. Draw it over the rest.

- Each zoom has its own raster, halved by a weighted vote, so a class keeps its
  share of the land as it is generalised.
- Specks under 240 pixels (a tile is 1024 pixels wide; 160 at z8, which is
  shown enlarged) join their surroundings. Borders are relaxed off the pixel grid
  and simplified to one pixel.
- A border is simplified once, the same way for the areas on either side of it
  and in every tile it crosses, so nothing gaps or overlaps.
- Land runs up to 24 pixels under water, so the shoreline drawn over it decides
  where the land ends.
- WorldCover stops at 60° south. Everything beyond is `ice`.

## Licence

WorldCover is licensed under
[CC-BY 4.0](https://creativecommons.org/licenses/by/4.0/). A map that draws
these tiles must show:

> © ESA WorldCover project 2021 / Contains modified Copernicus Sentinel data (2021) processed by ESA WorldCover consortium
