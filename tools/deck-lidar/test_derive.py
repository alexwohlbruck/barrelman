import io
import json
import tempfile
import unittest
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import laspy
import numpy as np
from derive import (
    Tiles,
    agree,
    derive,
    joined,
    disagreement,
    flight_year,
    layers,
    read_points,
    reject,
    run,
    states_navd88_metres,
    trace,
)

STATED = "derive.states_navd88_metres"


def profiles(work):
    """The lines of a finished file, without the line that seals them."""
    seal, *rows = (work / "profiles.jsonl").read_text().splitlines()
    assert json.loads(seal)["decks"] == len(rows)
    return rows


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
                {
                    "bounds": [-1, -1, -1, 31, 31, 31],
                    "srs": {"horizontal": "3857"},
                    "dataType": "laszip",
                }
            ),
            "ept-hierarchy/0-0-0-0.json": '{"0-0-0-0":0,"1-0-0-0":-1,"1-1-1-0":5}',
            "ept-hierarchy/1-0-0-0.json": '{"1-0-0-0":6}',
            "ept-data/1-0-0-0.laz": data.getvalue(),
        }
        self.assertEqual(
            read_points(tiles.__getitem__, np.array([[0, 0]]), 1),
            ([(0, [(8, 4)])], 2021, [[]]),
        )
        self.assertIsNone(flight_year(12345))

    def test_path_ignores_isolated_high_returns(self):
        points = [
            (i * 3, layers([8] * 5 + ([13] * 20 if i == 3 else []))) for i in range(8)
        ]
        self.assertEqual(trace(points), [(i * 3, 8) for i in range(8)])

    def test_short_ramp_needs_bridge_returns_on_the_selected_level(self):
        deck = {
            "id": "ramp",
            "ways": [17],
            "kind": "road",
            "layer": 2,
            "dates": None,
            "covered": False,
            "missing": False,
            "h": [10, 10],
            "g": [5, 5],
            "c": [[-74, 40], [-73.9999, 40]],
        }

        def read(z):
            def reader(xy, scale, step):
                self.assertEqual(len(xy), 5)
                return (
                    [(i * step, [(5, 9)]) for i in range(5)],
                    2020,
                    [[np.float64(z)] * 8 for _ in xy],
                )

            return derive(deck, "survey", reader)

        self.assertEqual(read(11)["reason"], "no clear span above ground")
        self.assertEqual(json.loads(json.dumps(read(5)))["line"][0][2], 5)

    @patch("derive.derive")
    @patch(STATED, return_value=True)
    def test_resume_after_interruption_rechecks_changed_rows(self, _, measure):
        with tempfile.TemporaryDirectory() as root:
            work = Path(root)
            args = SimpleNamespace(
                input=work / "export", work=work, survey="s", cache_mib=1
            )
            args.input.write_text('{"id":"a"}\n{"id":"b"}\n')
            measure.side_effect = [{"id": "a", "survey": "s"}, OSError("offline")]
            with self.assertRaises(OSError):
                run(args)
            self.assertFalse((work / "profiles.jsonl").exists())
            measure.side_effect = [{"id": "b", "reason": "covered"}]
            run(args)
            self.assertEqual([json.loads(r)["id"] for r in profiles(work)], ["a"])
            self.assertEqual(
                json.loads((work / "rejected.jsonl").read_text())["id"], "b"
            )
            args.input.write_text('{"id":"a","covered":true}\n')
            measure.side_effect = [{"id": "a", "reason": "covered"}]
            run(args)
            self.assertEqual(profiles(work), [])
            self.assertEqual(measure.call_count, 4)

    @patch("derive.derive")
    @patch(STATED, return_value=True)
    def test_a_deck_past_the_edge_of_one_survey_is_read_from_the_next(self, _, measure):
        def scan(d, survey, reader):
            if survey == "east" and d["id"] == "far":
                return {"id": "far", "reason": "too few returns", "seen": 0}
            z = 8 if survey == "east" else 8.1 + self.off
            return {
                "id": d["id"],
                "kind": "road",
                "line": [[0, 0, z], [1, 0, z]],
                "survey": survey,
            }

        measure.side_effect = scan
        for self.off, agrees in ((0, True), (17, False)):
            with tempfile.TemporaryDirectory() as root:
                work = Path(root)
                args = SimpleNamespace(
                    input=work / "export", work=work, survey="east,west", cache_mib=1
                )
                decks = [{"id": f"d{i}"} for i in range(8)] + [{"id": "far"}]
                args.input.write_text("\n".join(json.dumps(d) for d in decks))
                if not agrees:
                    with self.assertRaisesRegex(ValueError, "west stands 17.10 m off"):
                        run(args)
                    self.assertFalse((work / "profiles.jsonl").exists())
                    continue
                run(args)
                rows = list(map(json.loads, profiles(work)))
                self.assertEqual({r["id"]: r["survey"] for r in rows}["far"], "west")
                self.assertEqual([r["survey"] for r in rows[:8]], ["east"] * 8)
                # Without a deck that only the other shows, one shared deck is enough.
                args.input.write_text(json.dumps(decks[0]))
                run(args)
                # With one, it is not: nothing tells whether the two agree.
                args.input.write_text("\n".join(map(json.dumps, (decks[0], decks[-1]))))
                with self.assertRaisesRegex(ValueError, "west shares only 1 deck"):
                    run(args)

    @patch("derive.read_points")
    @patch(STATED, return_value=True)
    def test_resume_rechecks_cover_when_an_open_neighbour_disappears(self, _, points):
        def scan(get, xy, scale, step):
            levels = [(9, 8)] if xy[0][0] < 0 else [(9, 8), (15, 60)]
            return (
                [(i * step, levels) for i in range(len(xy))],
                2020,
                [[] for _ in xy],
            )

        points.side_effect = scan
        deck = {
            "id": "d",
            "ways": [1],
            "kind": "road",
            "layer": 1,
            "dates": None,
            "covered": True,
            "missing": False,
            "cover": [[1, 0, 1]],
            "edges": [4, 4],
            "c": [[0, 0], [0.001, 0]],
            "h": [8, 8],
            "g": [15, 15],
        }
        other = dict(
            deck,
            id="open",
            ways=[2],
            covered=False,
            cover=None,
            c=[[-0.001, 0], [0, 0]],
            g=[3, 3],
        )
        with tempfile.TemporaryDirectory() as root:
            work = Path(root)
            args = SimpleNamespace(
                input=work / "export", work=work, survey="s", cache_mib=1
            )
            # The covered deck is first in the file, but depends on the second.
            args.input.write_text(json.dumps(deck) + "\n" + json.dumps(other))
            run(args)
            run(args)
            self.assertEqual(points.call_count, 2)
            rows = profiles(work)
            self.assertEqual(json.loads(rows[1])["lower"]["peer"], "open")
            args.input.write_text(json.dumps(deck))
            run(args)
            self.assertEqual(profiles(work), [])
            self.assertEqual(
                json.loads((work / "rejected.jsonl").read_text())["id"], "d"
            )

    def test_surveys_that_differ_up_and_down_do_not_agree(self):
        flat = {"line": [[0, 0, 5]] * 5}
        split = {"line": [[0, 0, 5 + d] for d in (-10, -10, 0, 10, 10)]}
        self.assertEqual(disagreement(flat, split), 10)
        with self.assertRaisesRegex(ValueError, "off the surveys"):
            agree("s", [10, 10, 0, 10, 10])
        with self.assertRaisesRegex(ValueError, "off the surveys"):
            agree("s", [0, 0, 0, 10, 10])
        # One bridge of five rebuilt between the flights.
        agree("s", [0.1, 0, 0.3, 0.2, 9])

    def test_a_survey_states_its_datum_and_unit_in_its_header_or_its_files(self):
        def survey(vertical=None, name=None, unit="1.0"):
            srs = {"horizontal": "3857", **({"vertical": vertical} if vertical else {})}
            wkt = (
                f'COMPD_CS["x",VERT_CS["{name}",VERT_DATUM["u",2005],UNIT["m",{unit}]]]'
            )
            files = {
                "ept.json": json.dumps({"srs": srs}).encode(),
                "ept-sources/0.json": json.dumps(
                    {"a.laz": {"srs": {"wkt": wkt if name else "PROJCS[]"}}}
                ).encode(),
            }
            return lambda path: files[path]

        self.assertTrue(states_navd88_metres(survey(vertical="5703")))
        self.assertTrue(states_navd88_metres(survey(name="NAVD88 - Geoid12A (Meters)")))
        self.assertFalse(states_navd88_metres(survey()))
        for wrong in (
            survey(vertical="6360"),
            survey(name="NAVD88 - Geoid12A (Feet)", unit="0.3048006096"),
            survey(name="EGM96 height"),
        ):
            with self.assertRaisesRegex(ValueError, "does not declare NAVD88 metres"):
                states_navd88_metres(wrong)

        def missing(path):
            if path == "ept.json":
                return b'{"srs":{}}'
            raise urllib.error.HTTPError(path, 403, "no such key", {}, None)

        self.assertFalse(states_navd88_metres(missing))

    @patch("derive.derive")
    def test_a_survey_that_states_no_datum_needs_one_that_does_beside_it(self, measure):
        def scan(d, survey, reader):
            z = {"silent": 8, "stated": 8.1 + self.off}[survey]
            if d["id"] == "lone" and survey == "stated":
                return {"id": "lone", "reason": "too few returns"}
            return {
                "id": d["id"],
                "kind": "road",
                "line": [[0, 0, z]],
                "survey": survey,
            }

        measure.side_effect = scan
        for names, decks, self.off, error in (
            ("silent", 6, 0, "no survey here states"),
            ("silent,stated", 6, 0, None),
            ("silent,stated", 6, 3, "off the surveys"),
            ("silent,stated", 0, 0, "no vertical datum"),
            ("silent,stated", 3, 0, "shares only 3"),
        ):
            with (
                tempfile.TemporaryDirectory() as root,
                patch(STATED, side_effect=[n == "stated" for n in names.split(",")]),
            ):
                work = Path(root)
                args = SimpleNamespace(
                    input=work / "export", work=work, survey=names, cache_mib=1
                )
                ids = [f"d{i}" for i in range(decks)] + ["lone"]
                args.input.write_text("\n".join(json.dumps({"id": i}) for i in ids))
                if not error:
                    run(args)
                    self.assertEqual(len(profiles(work)), 7)
                    continue
                with self.assertRaisesRegex(ValueError, error):
                    run(args)
                self.assertFalse((work / "profiles.jsonl").exists())

    def test_checks(self):
        d = {
            "covered": True,
            "missing": False,
            "id": "d",
            "ways": [1],
            "kind": "road",
            "layer": 1,
            "dates": None,
            "h": [0, 0],
            "g": [0, 0],
        }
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

    def test_cover_needs_a_continuous_lower_surface_from_open_road(self):
        deck = {
            "id": "d",
            "ways": [1, 2],
            "kind": "road",
            "layer": 1,
            "dates": None,
            "covered": True,
            "missing": False,
            "cover": [[2, 0.25, 1]],
            "edges": [4, 4],
            "c": [[0, 0], [0.001, 0]],
            "h": [9, 14],
            "g": [4, 15],
        }

        def measure(lower, upper=15):
            def reader(xy, scale, step):
                n = len(xy) // 3
                ls = []
                for j in range(3):
                    for i in range(n):
                        h = 9 if i < n / 4 else lower if j == 2 else upper
                        ls.append((len(ls) * step, [(h, 12)]))
                return ls, 2020, [[] for _ in ls]

            return derive(deck, "test", reader)

        self.assertEqual(measure(9)["line"][-1][2], 9)
        self.assertEqual(measure(9)["lower"]["ways"], [2])
        self.assertIn("reason", measure(15))  # only the roof
        self.assertIn("reason", measure(6))  # jumps from the open end
        self.assertIn("reason", measure(9, 9.1))  # one surface
        deck["cover"] = [[2, 0, 1]]
        self.assertIn("reason", measure(9))  # no open witness

    def test_keeps_a_second_measured_level_for_a_junction(self):
        deck = {
            "id": "r",
            "ways": [2],
            "kind": "road",
            "layer": 1,
            "dates": None,
            "covered": False,
            "missing": False,
            "h": [4, 7],
            "g": [2, 2],
            "c": [[0, 0], [0.001, 0]],
        }

        def reader(xy, scale, step):
            return (
                [(i * step, [(6, 8), (14, 30)]) for i in range(len(xy))],
                2020,
                [[] for _ in xy],
            )

        result = derive(deck, "test", reader)
        self.assertEqual(result["line"][0][-1], 14)
        self.assertEqual(result["alternate"], [6, 6])

    def test_all_covered_needs_its_measured_neighbour(self):
        deck = {
            "id": "d",
            "ways": [1],
            "kind": "road",
            "layer": 1,
            "dates": None,
            "covered": True,
            "missing": False,
            "cover": [[1, 0, 1]],
            "edges": [4, 4],
            "c": [[0, 0], [0.001, 0]],
            "h": [8, 8],
            "g": [15, 15],
        }

        def reader(xy, scale, step):
            return (
                [(i * step, [(9, 8), (15, 60)]) for i in range(len(xy))],
                2020,
                [[] for _ in xy],
            )

        self.assertIn("reason", derive(deck, "test", reader))
        deck["neighbours"] = [[0, "other", 9.1]]
        self.assertEqual(derive(deck, "test", reader)["lower"]["peer"], "other")
        deck["neighbours"] = [[0, "other", 12]]
        self.assertIn("reason", derive(deck, "test", reader))

    def test_a_road_that_joins_at_its_height_clears_the_doubt_of_a_roof(self):
        # 90 m to the east at 41 to 42 m; its deck is known near the ground.
        line = [[-73.93 + i * 3.56e-5, 40.846, 41 + i / 30] for i in range(31)]
        middle = (-73.93 + 15 * 3.56e-5, 40.846)
        beside = (middle[0], 40.846 + 5 / 110950)
        self.assertTrue(joined(line, {middle: [("a", 41.6)]}))
        self.assertTrue(joined(line, {middle: [("a", 41.6)], beside: [("b", 30)]}))
        self.assertFalse(joined(line, {}))
        self.assertFalse(joined(line, {beside: [("b", 41.5)]}))
        # The road under a roof.
        self.assertFalse(joined(line, {middle: [("a", 35)]}))
        self.assertFalse(joined(line, {middle: [("a", 41.6)], (line[0][0], 40.846): [("b", 35)]}))

    def test_a_doubted_road_is_kept_with_its_line(self):
        deck = {
            "id": "d", "missing": False, "covered": False, "ways": [1], "kind": "road", "layer": 1,
            "dates": None, "h": [30] * 31, "g": [30] * 31,
            "c": [[-73.93 + i * 3.56e-5, 40.846] for i in range(31)],
        }

        def reader(xy, scale, step):
            at = np.arange(len(xy)) * step
            return [(x, [(41.0, 20)]) for x in at], 2014, [[] for _ in xy]

        found = derive(deck, "test", reader)
        self.assertEqual(found["reason"], "possible roof at both ends")
        self.assertEqual(found["doubt"]["line"][3][2], 41)
        self.assertNotIn("doubt", derive({**deck, "kind": "rail"}, "test", reader))

    def test_classified_bridge_returns_disambiguate_high_landings(self):
        d = {"kind": "road", "h": [0, 0], "g": [0, 0], "dates": None}
        line = [(i * 3, 8) for i in range(31)]
        self.assertEqual(reject(d, [0, 90], line, 2021), "possible roof at both ends")
        self.assertIsNone(reject(d, [0, 90], line, 2021, bridge=True))

    def test_gap_can_use_a_continuous_parallel_track_only_on_the_same_level(self):
        d = {
            "id": "e",
            "ways": [1],
            "kind": "road",
            "layer": 1,
            "dates": None,
            "covered": False,
            "missing": False,
            "c": [[0, 0], [0.003, 0]],
            "h": [10, 10],
            "g": [0, 0],
            "edges": [4, 4],
        }

        def measure(level):
            def reader(xy, scale, step):
                samples = []
                for i, (x, y) in enumerate(xy):
                    heights = (
                        [(level, 10)]
                        if abs(y) > 1
                        else []
                        if 95 < x < 176
                        else [(10, 14)]
                    )
                    samples.append((i * step, heights))
                return samples, 2020, [[] for _ in samples]

            return derive(d, "test", reader)

        self.assertEqual(measure(10.1)["line"][1][-1], 10.1)
        self.assertEqual(measure(17)["reason"], "gap over 60 m")
