"""Derive NAVD88 deck profiles from USGS 3DEP Entwine Point Tiles, offline from Barrelman."""

import argparse
import collections
import datetime
import hashlib
import io
import itertools
import json
import math
import re
import sqlite3
import time
import urllib.error
import urllib.request
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead
from pathlib import Path

import laspy
import numpy as np

STEP, SIDE = 3, 1.5
RADIUS = 6378137
BASE = "https://s3-us-west-2.amazonaws.com/usgs-lidar-public/"


class Tiles:
    """One serial reader. Only complete responses enter the bounded LRU."""

    def __init__(self, root, limit):
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        self.limit = limit
        self.used = self.downloaded = self.next_request = 0
        self.files = collections.OrderedDict()
        for p in sorted(root.glob("*.tile"), key=lambda p: p.stat().st_mtime):
            self.files[p] = p.stat().st_size
            self.used += self.files[p]
        self.trim()

    def trim(self):
        while self.used > self.limit:
            p, size = self.files.popitem(last=False)
            p.unlink()
            self.used -= size

    def get(self, key):
        p = self.root / (hashlib.sha256(key.encode()).hexdigest() + ".tile")
        if p in self.files:
            self.files.move_to_end(p)
            return p.read_bytes()
        req = urllib.request.Request(
            BASE + key, headers={"User-Agent": "python-urllib"}
        )
        for attempt in range(5):
            time.sleep(max(0, self.next_request - time.monotonic()))
            self.next_request = time.monotonic() + 0.3
            try:
                with urllib.request.urlopen(req, timeout=60) as response:
                    data = response.read()
                break
            except (OSError, IncompleteRead) as err:
                delay = 2 ** (attempt + 1)
                if isinstance(err, urllib.error.HTTPError):
                    if err.code not in (408, 429, 500, 502, 503, 504):
                        raise
                    retry = err.headers.get("Retry-After")
                    if retry:
                        seconds = (
                            int(retry)
                            if retry.isdecimal()
                            else parsedate_to_datetime(retry).timestamp() - time.time()
                        )
                        delay = max(delay, seconds)
                if attempt == 4:
                    raise
                time.sleep(delay)
        self.downloaded += len(data)
        tmp = p.with_suffix(".part")
        tmp.write_bytes(data)
        tmp.replace(p)
        self.files[p] = len(data)
        self.used += len(data)
        self.trim()
        return data


def stations(coords):
    def mercator(lon, lat):
        return RADIUS * math.radians(lon), RADIUS * math.asinh(
            math.tan(math.radians(lat))
        )

    points = [mercator(*p) for p in coords]
    scale = 1 / math.cos(math.radians(coords[0][1]))
    distances = np.r_[
        0, np.cumsum([math.dist(a, b) / scale for a, b in itertools.pairwise(points)])
    ]
    # Short slip roads can be as little as one deck sample long. Require
    # five stations there too, and independent LAS bridge classification.
    step = distances[-1] / 4 if 6 <= distances[-1] < 4 * STEP else STEP
    at = np.arange(0, distances[-1] + 1e-6, step)
    return (
        np.array([np.interp(at, distances, axis) for axis in zip(*points)]).T,
        distances,
        scale,
        step,
    )


NAVD88 = re.compile(r"NAVD[ _]?(19)?88|North[ _]American[ _]Vertical[ _]Datum", re.I)


def states_navd88_metres(get):
    """Whether a survey states that its heights are NAVD88 metres.

    Older EPT projects leave the vertical reference out of their own header;
    some keep it in the headers of the files they were built from. One that
    states another datum or unit is refused, one that states none is False.
    """
    vertical = json.loads(get("ept.json"))["srs"].get("vertical")
    if vertical:
        if str(vertical) != "5703":
            raise ValueError("survey does not declare NAVD88 metres")
        return True
    try:
        sources = get("ept-sources/0.json").decode()
    except urllib.error.HTTPError as err:
        if err.code not in (403, 404):
            raise
        return False
    stated = re.findall(
        r'VERT(?:_CS|CRS)\["([^"]*)".*?UNIT\["[^"]*",\s*([0-9.]+)',
        sources.replace('\\"', '"'),
    )
    if any(not NAVD88.search(name) or float(unit) != 1 for name, unit in stated):
        raise ValueError("survey does not declare NAVD88 metres")
    return bool(stated)


def tile_keys(get, samples, r):
    ept = json.loads(get("ept.json"))
    if str(ept["srs"]["horizontal"]) != "3857" or ept["dataType"] != "laszip":
        raise ValueError("expected USGS Web Mercator LAZ")
    b = ept["bounds"]
    hierarchy = json.loads(get("ept-hierarchy/0-0-0-0.json"))

    def walk(d, x, y, z):
        key = f"{d}-{x}-{y}-{z}"
        if key not in hierarchy:
            return
        w = (b[3] - b[0]) / 2**d
        lo = np.array([b[0] + x * w, b[1] + y * w])
        if not np.any(np.all((samples >= lo - r) & (samples <= lo + w + r), axis=1)):
            return
        if hierarchy[key] == -1:
            hierarchy.update(json.loads(get(f"ept-hierarchy/{key}.json")))
        if hierarchy[key] > 0:
            yield key
        for i in range(8):
            yield from walk(
                d + 1, 2 * x + (i & 1), 2 * y + ((i >> 1) & 1), 2 * z + (i >> 2)
            )

    yield from walk(0, 0, 0, 0)


def flight_year(seconds):
    # EPT repacking sometimes drops the LAS time flag. A GPS week is at
    # most 604800 s. Accept only unambiguous adjusted standard GPS times.
    if not 604800 < seconds < 1e9:
        return None
    date = datetime.datetime(1980, 1, 6) + datetime.timedelta(
        seconds=seconds + 1e9 - 18
    )
    return date.year if date.year <= datetime.date.today().year else None


def read_points(get, xy, scale, step=STEP):
    bridges = [[] for _ in xy]
    groups = [[] for _ in xy]
    r = SIDE * scale
    oldest = math.inf
    for key in tile_keys(get, xy, r):
        las = laspy.read(io.BytesIO(get(f"ept-data/{key}.laz")))
        ok = ~np.isin(las.classification, [7, 18]) & ~np.asarray(
            las.withheld, dtype=bool
        )
        x, y, z = (np.asarray(a)[ok] for a in (las.x, las.y, las.z))
        if not len(x):
            continue
        times = np.asarray(las.gps_time)[ok] if hasattr(las, "gps_time") else None
        classes = np.asarray(las.classification)[ok]
        order = np.argsort(x)
        for (u, v), group, deck in zip(xy, groups, bridges):
            low, high = np.searchsorted(x, [u - r, u + r], sorter=order)
            ids = order[low:high]
            ids = ids[np.hypot(x[ids] - u, y[ids] - v) <= r]
            if len(ids):
                group.extend(z[ids])
                deck.extend(z[ids[classes[ids] == 17]])
                year = (
                    flight_year(float(times[ids].min())) if times is not None else None
                )
                oldest = min(oldest, year or 0)
    samples = [(i * step, layers(g)) for i, g in enumerate(groups)]
    return samples, oldest if 0 < oldest < math.inf else None, bridges


def classified(samples, bridges, line):
    """LAS 17 means bridge deck. Only count returns on the selected level."""
    counts = {(at, z): n for at, ls in samples for z, n in ls}
    by_at = {at: group for (at, _), group in zip(samples, bridges)}
    supported = sum(
        sum(abs(h - z) <= 0.25 for h in by_at[at]) >= max(4, counts[at, z] / 2)
        for at, z in line
    )
    return bool(supported >= max(5, 0.6 * len(line)))


def layers(group):
    z = np.sort(group)
    return [
        (round(float(np.median(p)), 2), len(p))
        for p in np.split(z, np.where(np.diff(z) > 0.6)[0] + 1)
        if len(p) >= 4
    ]


def trace(samples):
    """Least-cost path through height clusters. Pay for gaps, thin returns and steep changes."""
    use = [(at, ls) for at, ls in samples if ls]
    nodes = [
        (j, at, z, 1 - c / sum(n for _, n in ls))
        for j, (at, ls) in enumerate(use)
        for z, c in ls
    ]
    best = []
    for i, (j, at, z, thin) in enumerate(nodes):
        choice = (0.7 * j, -1)
        for m in range(i - 1, -1, -1):
            prev, start, y, _ = nodes[m]
            if j == prev:
                continue
            if j - prev > 50:
                break
            cost = (
                best[m][0]
                + 0.7 * (j - prev - 1)
                + 3 * max(0, abs(z - y) - 0.07 * (at - start) - 0.05)
                + 0.3 * abs(z - y)
            )
            if cost < choice[0]:
                choice = cost, m
        best.append((choice[0] + 0.4 * thin, choice[1]))
    line = []
    if nodes:
        m = min(
            range(len(nodes)),
            key=lambda i: best[i][0] + 0.7 * (len(use) - 1 - nodes[i][0]),
        )
        while m >= 0:
            line.append(nodes[m][1:3])
            m = best[m][1]
    return line[::-1]


ROOF = "possible roof at both ends"


def reject(d, distances, line, year, bridge=False):
    if len(line) < 5:
        return "too few returns"
    if not year:
        return "unknown flight date"
    for date in d["dates"] or []:
        years = re.findall(r"(?<!\d)\d{4}(?!\d)", date)
        if not years:
            return "unclear bridge date"
        if max(map(int, years)) >= year:
            return "flight not later than bridge"
    at, z = np.array(line).T
    if len(line) < 0.7 * distances[-1] / STEP:
        return "under 70% seen"
    if np.diff(at).max() > 60:
        return "gap over 60 m"
    if at[0] > 30 or distances[-1] - at[-1] > 33:
        return "end missing"
    limit = 0.12 if d["kind"] == "path" else 0.10
    if np.any(np.abs(np.diff(z)) > limit * np.diff(at) + 0.25):
        return "height jump"
    above = z - np.interp(at, distances, d["g"])
    if not bridge and (distances[-1] < 4 * STEP or np.count_nonzero(above > 1) < 3):
        return "no clear span above ground"
    if not bridge and all(
        h - g < 1 and top - g >= 3
        for h, g, top in zip(
            (d["h"][0], d["h"][-1]), (d["g"][0], d["g"][-1]), (z[0], z[-1])
        )
    ):
        return ROOF
    return None


# How near a measured road's end must come to a doubted line to join it, and the
# most the two may stand apart there, in metres.
JOINS, MEETS = 1.5, 0.5


def joined(line, ends):
    """Whether open roads already measured run into a line taken for a roof:
    at least one does, and each at the line's own height. A roof has no road
    joining it at its level; one over a road has that road well below."""
    scale = math.cos(math.radians(line[0][1]))
    points = np.array([(x * 111320 * scale, y * 110950, z) for x, y, z in line])
    gaps = []
    for (x, y), found in ends.items():
        at = np.array((x * 111320 * scale, y * 110950))
        a, b = points[:-1, :2], points[1:, :2]
        run = b - a
        t = np.clip(
            np.sum((at - a) * run, axis=1) / np.maximum(np.sum(run**2, axis=1), 1e-9),
            0,
            1,
        )
        off = np.hypot(*(a + run * t[:, None] - at).T)
        i = int(np.argmin(off))
        if off[i] <= JOINS:
            here = points[i, 2] + (points[i + 1, 2] - points[i, 2]) * t[i]
            gaps += [abs(z - here) for _, z in found]
    return bool(gaps) and max(gaps) <= MEETS


def side_strips(d, xy, scale):
    tangent = np.gradient(xy, axis=0)
    side = np.column_stack((-tangent[:, 1], tangent[:, 0]))
    side /= np.maximum(np.linalg.norm(side, axis=1), 1e-9)[:, None]
    for sign, width in zip((-1, 1), reversed(d.get("edges") or [])):
        if width >= 3:
            yield sign * 3, xy + side * sign * 3 * scale


def same_level(line, other):
    """A side track must agree with visible centre returns along the road,
    including the shoulders of any gap. It replaces the whole trace."""
    observations = dict(line)
    paired = [(x, abs(h - observations[x])) for x, h in other if x in observations]
    if len(paired) < max(5, 0.7 * len(line)):
        return False
    if sum(error <= 0.5 for x, error in paired) < 0.9 * len(paired):
        return False
    x, z = np.array(other).T
    return all(
        abs(h - np.interp(t, x, z)) <= 0.5
        for a, b in itertools.pairwise(line)
        if b[0] - a[0] > 60
        for t, h in (a, b)
    )


def lower_surface(d, xy, distances, scale, step, reader):
    """Follow the open roadway under a separate, sustained upper surface.

    A roof can obscure the centre. Look one lane to either side, still
    inside the mapped carriageway, and require one continuous track.
    """
    if d["kind"] != "road" or not d.get("cover") or len(xy) < 10:
        return None
    at = np.arange(len(xy)) * step
    covered = np.zeros(len(xy), dtype=bool)
    for _, a, b in d["cover"]:
        if a is None or b is None or abs(a - b) < 1e-6:
            return None
        covered |= (at >= min(a, b) * distances[-1]) & (at <= max(a, b) * distances[-1])
    controls = d.get("neighbours", []) if (~covered).sum() < 5 else []
    if covered.sum() < 5 or ((~covered).sum() < 5 and not controls):
        return None
    strips = [xy, *(strip for _, strip in side_strips(d, xy, scale))]
    data, year, _ = reader(np.concatenate(strips), scale, step)
    n = len(xy)
    tracks = [[ls for _, ls in data[i : i + n]] for i in range(0, len(data), n)]
    open_line = trace([(x, ls) for x, ls, c in zip(at, tracks[0], covered) if not c])
    if not controls and len(open_line) < max(5, 0.7 * (~covered).sum()):
        return None
    witness = dict(open_line)
    # A dense roof can win the unrestricted trace even when the same
    # stations also see the road. Try the lower returns separately too.
    lower = [
        [
            [
                (h, count)
                for h, count in ls
                if any(2.5 <= high - h <= 15 for high, _ in ls)
            ]
            for ls in strip
        ]
        for strip in tracks
    ]
    for strip in tracks + lower:
        line = trace(
            [
                (float(x), strip[i] if covered[i] else tracks[0][i])
                for i, x in enumerate(at)
            ]
        )
        z = dict(line)
        if any(x not in z or abs(z[x] - h) > 0.3 for x, h in witness.items()):
            continue
        if reject(d, distances, line, year, bridge=True):
            continue
        if any(
            abs(line[end][1] - height) > 0.5 or abs(line[end][0] - distances[end]) > 6
            for end, _, height in controls
        ):
            continue
        # Discard rooftops and single thin returns. Another coherent line
        # must be visible at least a vehicle height above this one.
        upper = trace(
            [
                (
                    x,
                    [
                        (h, count)
                        for track in tracks
                        for h, count in track[i]
                        if 2.5 <= h - z[x] <= 15
                    ],
                )
                for i, x in enumerate(at)
                if covered[i] and x in z
            ]
        )
        if len(upper) < max(5, 0.6 * covered.sum()):
            continue
        if any(
            abs(b - a) > 0.12 * (y - x) + 0.25
            for (x, a), (y, b) in itertools.pairwise(upper)
        ):
            continue
        return (
            line,
            year,
            dict(
                ways=sorted(w for w, _, _ in d["cover"]),
                open=len(open_line),
                paired=len(upper),
                **({"peer": controls[0][1]} if controls else {}),
            ),
        )
    return None


def derive(d, survey, reader):
    record = {"id": d["id"], "survey": survey}
    if d["missing"] or not d["ways"]:
        return dict(record, reason="unknown way")
    if d["covered"] and not d.get("cover"):
        return dict(record, reason="covered")
    xy, distances, scale, step = stations(d["c"])
    if d["covered"]:
        lower = lower_surface(d, xy, distances, scale, step, reader)
        if not lower:
            return dict(record, reason="no continuous lower surface from open road")
        line, year, record["lower"] = lower
        record["classified"] = False
    else:
        samples, year, bridges = reader(xy, scale, step)
        line = trace(samples)
        record["classified"] = classified(samples, bridges, line)
    record.update(year=year, seen=len(line))
    reason = reject(d, distances, line, year, record["classified"] or "lower" in record)
    if (
        not d["covered"]
        and d["kind"] == "road"
        and year
        and reason in ("gap over 60 m", "end missing", "under 70% seen", "height jump")
    ):
        for offset, strip in side_strips(d, xy, scale):
            points, flight, classes = reader(strip, scale, step)
            candidate = trace(points)
            if not flight or not same_level(line, candidate):
                continue
            supported = classified(points, classes, candidate)
            if reject(d, distances, candidate, min(year, flight), supported):
                continue
            samples, bridges, line = points, classes, candidate
            record.update(
                year=min(year, flight),
                classified=supported,
                seen=len(line),
                offset=offset,
            )
            reason = None
            break
    if reason and reason != ROOF:
        return dict(record, reason=reason)
    at, z = np.array(line).T
    heights = np.interp(distances, at, z).round(2)
    if reason and d["kind"] == "road" and not d["covered"]:
        # Kept until every open road is measured: see `joined`.
        held = [[*p, float(h)] for p, h in zip(d["c"], heights)]
        doubt = dict(datum="NAVD88", kind=d["kind"], layer=d["layer"], ways=d["ways"])
        return dict(record, reason=reason, doubt=dict(doubt, line=held))
    if reason:
        return dict(record, reason=reason)
    if not d["covered"]:
        # Keep a second independently usable level only for a continuation
        # that disambiguates the two. Never blend across the vertical gap.
        remaining = [
            (x, [(h, count) for h, count in ls if abs(h - top) >= 2.5])
            for (x, ls), top in zip(samples, np.interp([x for x, _ in samples], at, z))
        ]
        other = trace(remaining)
        if not reject(d, distances, other, year, classified(samples, bridges, other)):
            record["alternate"] = (
                np.interp(distances, *np.array(other).T).round(2).tolist()
            )
    return dict(
        record,
        datum="NAVD88",
        kind=d["kind"],
        layer=d["layer"],
        ways=d["ways"],
        line=[[*p, float(h)] for p, h in zip(d["c"], heights)],
    )


def open_first(source, ends):
    """Read open roads first so a split at a covered way keeps its witness."""
    for covered in (False, True):
        source.seek(0)
        for row in source:
            d = json.loads(row)
            if bool(d.get("covered")) != covered:
                continue
            if covered and d.get("cover"):
                d["neighbours"] = [
                    [i, *matches[0]]
                    for i in (0, -1)
                    if len(matches := ends.get(tuple(d["c"][i]), [])) == 1
                ]
            yield d


def best(records):
    """The first survey that yields a line, or the refusal that saw most of the deck."""
    records = list(records)
    good = next((r for r in records if "reason" not in r), None)
    return good or max(records, key=lambda r: r.get("seen", 0))


def disagreement(first, other):
    """How far two readings of one deck lie apart, either way, where neither was refused."""
    if "reason" in first or "reason" in other:
        return None
    gaps = [abs(b[2] - a[2]) for a, b in zip(first["line"], other["line"])]
    return float(np.median(gaps))


# Decks two surveys must both show before one is trusted beside the other, the
# most a deck may stand apart in them, in metres, and how many of the decks
# must keep to it: feet or another datum are far more, on every deck. A bridge
# rebuilt between two flights is one that does not.
SHARED, AGREE, MOST = 5, 0.5, 0.8


def agree(survey, gaps):
    """Refuse a survey that is not at the heights of the ones before it."""
    if len(gaps) < SHARED:
        raise ValueError(
            f"{survey} shares only {len(gaps)} decks with the surveys before it: add decks both cover"
        )
    if sum(g <= AGREE for g in gaps) < MOST * len(gaps):
        raise ValueError(
            f"{survey} stands {np.median(gaps):.2f} m off the surveys before it, up or down"
        )


def referenced(stated, shared, used):
    """Refuse lines whose datum and unit nothing vouches for: every survey used
    states NAVD88 metres itself, or is held to one that does by the decks both show."""
    silent = [s for s in used if not stated[s]]
    # The comparisons chain the surveys: each was held to those before it.
    if silent and not any(stated[s] for s in stated if s in used or shared.get(s)):
        raise ValueError(
            f"{', '.join(silent)}: no vertical datum or unit stated, and no survey that states them to compare with"
        )


def sealed(lines):
    """The profiles behind a line with their number and checksum, for the import to check."""
    seal = dict(decks=lines.count(b"\n"), sha256=hashlib.sha256(lines).hexdigest())
    return json.dumps(seal, separators=(",", ":")).encode() + b"\n" + lines


def run(args):
    root = args.work
    tiles = Tiles(root / "tiles", args.cache_mib * 1024**2)
    surveys = args.survey.split(",")

    def reader(survey):
        return lambda xy, scale, step: read_points(
            lambda path: tiles.get(survey + "/" + path), xy, scale, step
        )

    stated = {
        survey: states_navd88_metres(lambda path, s=survey: tiles.get(s + "/" + path))
        for survey in surveys
    }
    if not any(stated.values()):
        raise ValueError(
            "no survey here states NAVD88 metres: name one that does and overlaps"
        )

    # Resume per input row, survey and algorithm revision. Re-emit only
    # records belonging to this export, even after deletions or retagging.
    with (
        sqlite3.connect(root / "progress.sqlite") as db,
        args.input.open() as source,
        (root / "profiles.tmp").open("w") as good,
        (root / "rejected.tmp").open("w") as bad,
    ):
        db.execute(
            "create table if not exists results (key text primary key, result text not null)"
        )
        version = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        ends = collections.defaultdict(list)
        shared = {survey: [] for survey in surveys[1:]}
        used = set()
        doubted = []

        def measure(d, row, survey):
            key = hashlib.sha256((version + survey + row).encode()).hexdigest()
            hit = db.execute(
                "select result from results where key=?", (key,)
            ).fetchone()
            if hit:
                return json.loads(hit[0])
            record = derive(d, survey, reader(survey))
            result = json.dumps(record, separators=(",", ":"), allow_nan=False)
            db.execute("insert into results values (?,?)", (key, result))
            db.commit()
            return json.loads(result)

        for i, d in enumerate(open_first(source, ends), 1):
            row = json.dumps(d, separators=(",", ":"))
            records = []
            for survey in surveys:
                read = any("reason" not in r for r in records)
                # Past the first reading only to compare the surveys.
                if read and (d.get("covered") or len(shared[survey]) >= SHARED):
                    continue
                records.append(measure(d, row, survey))
                if read:
                    gap = disagreement(best(records[:-1]), records[-1])
                    if gap is not None:
                        shared[survey].append(gap)
            record = best(records)
            if "doubt" in record:
                doubted.append(record)
                continue
            if "reason" not in record:
                used.add(record.get("survey"))
            if (
                record.get("kind") == "road"
                and not d.get("covered")
                and "alternate" not in record
            ):
                for end in (0, -1):
                    x, y, z = record["line"][end]
                    ends[x, y].append((d["id"], z))
            print(
                json.dumps(record, separators=(",", ":"), allow_nan=False),
                file=bad if "reason" in record else good,
            )
            if i % 25 == 0:
                print(i, "decks,", tiles.downloaded, "bytes fetched", flush=True)
        for record in doubted:
            held = record.pop("doubt")
            kept = joined(held["line"], ends)
            if kept:
                record = {k: v for k, v in record.items() if k != "reason"} | held
                used.add(record["survey"])
            print(
                json.dumps(record, separators=(",", ":"), allow_nan=False),
                file=good if kept else bad,
            )
    for survey, gaps in shared.items():
        # One that no line came from and that vouches for none needs no comparison.
        if survey not in used and (not gaps or all(stated[s] for s in used)):
            continue
        agree(survey, gaps)
        print(survey, f"agrees to {np.median(gaps):.2f} m on {len(gaps)} decks")
    referenced(stated, shared, used)
    good = root / "profiles.tmp"
    good.write_bytes(sealed(good.read_bytes()))
    for name in ("rejected", "profiles"):
        (root / f"{name}.tmp").replace(root / f"{name}.jsonl")
    print("Downloaded", tiles.downloaded, "bytes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument(
        "survey",
        help="USGS EPT projects, comma separated, the preferred first; one must state NAVD88 metres",
    )
    parser.add_argument("work", type=Path)
    parser.add_argument("--cache-mib", type=int, default=2048)
    args = parser.parse_args()
    if args.cache_mib < 1 or not re.fullmatch(
        r"[A-Za-z0-9_-]+(,[A-Za-z0-9_-]+)*", args.survey
    ):
        parser.error("invalid survey or cache size")
    run(args)
