import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import urllib.error

import laspy
import numpy as np

from derive import Tiles, derive, flight_year, layers, read_points, reject, trace


class Reader(unittest.TestCase):
    def test_points_in_child_hierarchy(self):
        las = laspy.create(point_format=3)
        las.x = np.array([0] * 6)
        las.y = np.array([0] * 5 + [10])
        las.z = np.array([8] * 4 + [90, 90])
        las.classification = np.array([1] * 4 + [7, 1])
        las.gps_time = np.array([300283757.0] * 6)
        data = io.BytesIO()
        las.write(data, do_compress=True)
        tiles = {
            "ept.json": json.dumps(
                dict(
                    bounds=[-1, -1, -1, 31, 31, 31],
                    srs=dict(horizontal="3857"),
                    dataType="laszip",
                )
            ),
            "ept-hierarchy/0-0-0-0.json": '{"0-0-0-0":0,"1-0-0-0":-1,"1-1-1-0":5}',
            "ept-hierarchy/1-0-0-0.json": '{"1-0-0-0":6}',
            "ept-data/1-0-0-0.laz": data.getvalue(),
        }
        self.assertEqual(
            read_points(tiles.__getitem__, np.array([[0, 0]]), 1),
            ([(0, [(8, 4)])], 2021),
        )
        self.assertIsNone(flight_year(12345))

    def test_path_ignores_isolated_high_returns(self):
        points = [
            (i * 3, layers([8] * 5 + ([13] * 20 if i == 3 else []))) for i in range(8)
        ]
        self.assertEqual(trace(points), [(i * 3, 8) for i in range(8)])

    def test_checks(self):
        d = dict(
            covered=True,
            missing=False,
            id="d",
            ways=[1],
            kind="road",
            layer=1,
            dates=None,
            h=[0, 0],
            g=[0, 0],
        )
        self.assertEqual(derive(d, "survey", None)["reason"], "covered")
        line = [(i * 3, 6) for i in range(31)]

        def check(**fields):
            return reject({**d, **fields}, [0, 90], line, 2021)

        self.assertEqual(check(), "possible roof at both ends")
        self.assertEqual(check(g=[6, 6]), "no clear span above ground")
        self.assertEqual(
            check(dates=["1990", "2021-07-01"]), "flight not later than bridge"
        )
        self.assertEqual(check(dates=["unknown"]), "unclear bridge date")
        self.assertIsNone(check(h=[5, 0], dates=["1990"]))
        line[3] = (9, 9)
        self.assertEqual(check(), "height jump")
        del line[2:16]
        self.assertEqual(check(), "under 70% seen")

    @patch("derive.time.sleep")
    @patch("derive.urllib.request.urlopen")
    def test_throttle_resume_and_eviction(self, url, sleep):
        url.side_effect = [
            urllib.error.HTTPError("u", 429, "wait", {"Retry-After": "10"}, None),
            io.BytesIO(b"aa"),
            io.BytesIO(b"bb"),
        ]
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            self.assertEqual(Tiles(path, 2).get("a"), b"aa")
            sleep.assert_any_call(10)
            cache = Tiles(path, 2)
            self.assertEqual(cache.get("a"), b"aa")
            self.assertEqual(cache.get("b"), b"bb")
            self.assertEqual(url.call_count, 3)
            self.assertEqual(cache.used, 2)
