import json
import math
import os
import unittest

import numpy as np

from contour_plan import (
    BANDS,
    CELL_ZOOM,
    MAX_ZOOM,
    cells_for_bboxes,
    decode_terrarium,
    downsample,
    is_index,
    mbtiles_metadata,
    smooth,
    tile_bounds_3857,
    tile_range_in_cell,
)


class BandsTest(unittest.TestCase):
    def test_each_zoom_has_exactly_one_band_per_unit(self):
        for unit, bands in BANDS.items():
            for z in range(CELL_ZOOM, MAX_ZOOM + 1):
                covering = [b for b in bands if b.minzoom <= z <= b.maxzoom]
                self.assertEqual(len(covering), 1, f"{unit} z{z}")

    def test_intervals_are_10_20_50_metres_and_25_50_100_feet(self):
        self.assertEqual(sorted(b.interval for b in BANDS["m"]), [10, 20, 50])
        self.assertEqual(sorted(b.interval for b in BANDS["ft"]), [25, 50, 100])

    def test_index_lines(self):
        ten = next(b for b in BANDS["m"] if b.interval == 10)
        self.assertTrue(is_index(1450, ten))
        self.assertFalse(is_index(1440, ten))
        quarter = next(b for b in BANDS["ft"] if b.interval == 25)
        self.assertTrue(is_index(5300, quarter))
        self.assertFalse(is_index(5325, quarter))


class CellsTest(unittest.TestCase):
    def test_box_inside_one_cell(self):
        self.assertEqual(cells_for_bboxes([[-121.8, 46.6, -121.7, 46.7]]), [(CELL_ZOOM, 165, 361)])

    def test_overlapping_boxes_share_cells(self):
        one = cells_for_bboxes([[-122.0, 46.0, -121.0, 47.0]])
        both = cells_for_bboxes([[-122.0, 46.0, -121.0, 47.0], [-121.5, 46.5, -121.2, 46.8]])
        self.assertEqual(one, both)

    def test_every_configured_area_has_valid_boxes(self):
        path = os.path.join(os.path.dirname(__file__), "..", "config", "contours.json")
        areas = json.load(open(path))["areas"]
        self.assertIn("north-america", areas)
        for key, area in areas.items():
            for west, south, east, north in area["bboxes"]:
                self.assertLess(west, east, key)
                self.assertLess(south, north, key)
            self.assertTrue(cells_for_bboxes(area["bboxes"]), key)

    def test_tiles_belong_to_one_cell(self):
        cell = (CELL_ZOOM, 165, 361)
        self.assertTrue(tile_range_in_cell(cell, 13, 165 * 8 + 7, 361 * 8))
        self.assertFalse(tile_range_in_cell(cell, 13, 166 * 8, 361 * 8))
        self.assertFalse(tile_range_in_cell(cell, CELL_ZOOM - 1, 82, 180))

    def test_tile_bounds_cover_the_world_at_zoom_0(self):
        west, south, east, north = tile_bounds_3857(0, 0, 0)
        self.assertAlmostEqual(west, -north)
        self.assertAlmostEqual(east, -south)
        self.assertAlmostEqual(east, math.pi * 6378137, places=3)


class TerrariumTest(unittest.TestCase):
    def test_decodes_heights_and_marks_missing(self):
        r = np.array([[128, 0]], dtype=np.uint8)
        g = np.array([[100, 0]], dtype=np.uint8)
        b = np.array([[128, 0]], dtype=np.uint8)
        ele = decode_terrarium(r, g, b)
        self.assertAlmostEqual(float(ele[0, 0]), 100.5)
        self.assertTrue(np.isnan(ele[0, 1]))


class RasterTest(unittest.TestCase):
    def test_smooth_keeps_a_plane_and_its_holes(self):
        y, x = np.mgrid[0:20, 0:20].astype(np.float32)
        plane = 3 * x + 2 * y
        plane[5, 5] = np.nan
        out = smooth(plane)
        self.assertTrue(np.isnan(out[5, 5]))
        np.testing.assert_allclose(out[10:15, 10:15], plane[10:15, 10:15], rtol=1e-5)

    def test_downsample_averages_blocks_ignoring_missing(self):
        dem = np.array([[1, 3, 10, 10], [5, np.nan, 10, 10]], dtype=np.float32)
        np.testing.assert_allclose(downsample(dem, 2), [[3, 10]])


class MetadataTest(unittest.TestCase):
    def test_lists_both_layers_for_martin(self):
        meta = mbtiles_metadata("Europe", (-25, 34.5, 45, 71.5))
        layers = {l["id"]: l for l in json.loads(meta["json"])["vector_layers"]}
        self.assertEqual(set(layers), {"contour", "contour_ft"})
        self.assertEqual(layers["contour"]["minzoom"], CELL_ZOOM)
        self.assertEqual(meta["format"], "pbf")
        self.assertIn("Mapterhorn", meta["attribution"])


if __name__ == "__main__":
    unittest.main()
