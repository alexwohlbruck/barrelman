#!/usr/bin/env python3
"""Pictures of flags for flagpoles, and the lookup that finds them from OSM tags.

    uv run --no-project --with pillow --with resvg-py python3 tools/flags/build.py

Which flags there are, their names, codes and Wikidata ids come from the
name-suggestion-index, the list OpenStreetMap editors tag flagpoles from. The
picture is the one Wikidata names for the flag, from Wikimedia Commons, and is
taken only under a licence that asks for nothing. A country whose picture there
asks for more gets that of the public domain set `country-flags`.

Writes `assets/objects/flags/<key>.png`, `assets/objects/flags/index.json` with
the source and licence of each, and the lookup between the marks in
`import/create-detail-views.sql`. Nothing here is written by hand: to add a flag,
add it to the name-suggestion-index. Downloads are kept in `--cache`.
"""

import argparse
import concurrent.futures
import hashlib
import io
import json
import math
import re
import time
import unicodedata
import urllib.parse
import urllib.request
from pathlib import Path

import resvg_py
from PIL import Image, ImageChops

ROOT = Path(__file__).resolve().parents[2]
PICTURES = ROOT / "assets/objects/flags"
VIEWS = ROOT / "import/create-detail-views.sql"
MARKS = ("-- <flags: written by tools/flags/build.py>\n", "-- </flags>\n")

INDEX = "https://raw.githubusercontent.com/osmlab/name-suggestion-index/main/data/flags/man_made/flagpole.json"
COUNTRY_FLAGS = "https://raw.githubusercontent.com/hampusborgos/country-flags/main/svg/{}.svg"
WIKIDATA = "https://www.wikidata.org/w/api.php"
COMMONS = "https://commons.wikimedia.org/w/api.php"
AGENT = {"User-Agent": "flag-sheet-builder/1.0"}

FREE = {"Public domain", "CC0", "Copyrighted free use"}
# The red cross and trade marks may not be shown freely, whoever drew the picture.
# Some countries protect their flag in the same way against use as a mark, which
# showing where it flies is not.
PROTECTED = {"trademarked", "ihl"}
# Brands and their logos are left out.
BRANDS = {"advertising"}
# Pixels a picture has in all, so that cloths of one area are equally sharp.
PIXELS = 26_000
SHADES = 64


def fetch(url, cache):
    """What is at an address, or None where there is nothing."""
    kept = cache / hashlib.sha256(url.encode()).hexdigest()[:24]
    if kept.exists():
        return kept.read_bytes()
    for attempt in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=AGENT), timeout=60) as answer:
                body = answer.read()
            kept.write_bytes(body)
            return body
        except OSError as error:
            if getattr(error, "code", 0) == 404:
                return None
            if attempt == 5:
                raise
            time.sleep(4 * (attempt + 1))


def ask(base, cache, **query):
    return json.loads(fetch(f"{base}?{urllib.parse.urlencode(query)}", cache))


def batches(items, size=50):
    items = sorted(items)
    return [items[k : k + size] for k in range(0, len(items), size)]


def entities(ids, cache):
    """The flag pictures and ISO codes Wikidata has for each id."""
    out = {}
    for some in batches(ids):
        answer = ask(WIKIDATA, cache, action="wbgetentities", ids="|".join(some), props="claims", format="json")
        for name, entity in answer["entities"].items():

            def values(prop):
                claims = [c for c in entity.get("claims", {}).get(prop, []) if c["rank"] != "deprecated" and "datavalue" in c["mainsnak"]]
                best = [c for c in claims if c["rank"] == "preferred"] or claims
                return [c["mainsnak"]["datavalue"]["value"] for c in best]

            out[name] = {"P18": (values("P18") or [None])[0], "P41": (values("P41") or [None])[0], "codes": values("P297") + values("P300")}
    return out


def pictures(files, cache):
    """Where Commons has each file, and its licence."""
    out = {}
    for some in batches(files):
        answer = ask(
            COMMONS, cache, action="query", titles="|".join("File:" + f for f in some), prop="imageinfo", format="json",
            iiprop="url|sha1|extmetadata", iiurlwidth=500, iiextmetadatafilter="LicenseShortName|Restrictions",
        )
        names = {n["to"]: n["from"] for n in answer["query"].get("normalized", [])}
        for page in answer["query"]["pages"].values():
            info = (page.get("imageinfo") or [None])[0]
            if info:
                meta = {k: v["value"] for k, v in info["extmetadata"].items()}
                out[names.get(page["title"], page["title"])[5:]] = {
                    "url": info["thumburl"], "sha1": info["sha1"], "licence": meta.get("LicenseShortName"),
                    "limits": set(filter(None, (meta.get("Restrictions") or "").split("|"))),
                }
    return out


def plain(name):
    """A name as `flag_word` in create-detail-views.sql makes it."""
    name = unicodedata.normalize("NFC", name).lower().replace("_", " ").strip()
    name = re.sub(r"^(the )?flag of ", "", name)
    name = re.sub(r"^the ", "", name)
    return re.sub(r"( state| national)? flag$", "", name).strip()


def keyed(items, known):
    """Each flag under its ISO code where it is the flag of that place, else its Wikidata id."""
    coded, places = {}, {"national", "regional", "governmental"}
    for item in items:
        code = re.match(r"([A-Z]{2}(-[A-Z0-9]{1,3})?) - ", item["displayName"])
        if code and item["tags"]["flag:type"] in places:
            coded.setdefault(code[1], []).append(item)
    keys = {}
    for code, own in coded.items():
        named = [i for i in own if code in known.get(i["tags"].get("subject:wikidata"), {}).get("codes", [])]
        if len(named or own) == 1:
            keys[(named or own)[0]["id"]] = code
    return [(keys.get(i["id"]) or i["tags"].get("flag:wikidata"), i) for i in items if i["id"] in keys or "flag:wikidata" in i["tags"]]


def shrunk(body):
    """The picture in its own proportions, a few colours, and opaque unless it has a shape of its own."""
    if body.lstrip().startswith((b"<svg", b"<?xml")):
        body = bytes(resvg_py.svg_to_bytes(svg_string=body.decode(), width=500))
    picture = Image.open(io.BytesIO(body)).convert("RGBA")
    across, down = picture.size
    wide = math.sqrt(PIXELS * across / down)
    size = (round(wide), round(wide * down / across))
    # Cloth is held along its hoist: where that is see-through, the drawing lacks its white ground.
    if sum(picture.crop((0, 0, 1, down)).getchannel("A").histogram()[128:]) < down / 2:
        picture = Image.alpha_composite(Image.new("RGBA", picture.size, "white"), picture)
    clear = sum(picture.getchannel("A").histogram()[:128]) / (across * down)
    if picture.getchannel("A").getextrema()[0] == 255:
        return few(picture.convert("RGB").resize(size, Image.LANCZOS))
    alpha = picture.getchannel("A").resize(size, Image.LANCZOS)
    # Colour weighted by how opaque it is, so that no edge takes on what lies beside it.
    weighted = Image.merge("RGB", [ImageChops.multiply(c, picture.getchannel("A")) for c in picture.split()[:3]])
    small, cover = weighted.resize(size, Image.LANCZOS), alpha.load()
    colours = small.load()
    for y in range(size[1]):
        for x in range(size[0]):
            share = max(cover[x, y], 1) / 255
            colours[x, y] = tuple(min(255, round(c / share)) for c in colours[x, y])
    if clear < 0.01:
        return few(small)
    near = {}
    solid = [(x, y) for y in range(size[1]) for x in range(size[0]) if cover[x, y] > 127]
    rows = {}
    for x, y in solid:
        rows.setdefault(y, []).append(x)
    for y in range(size[1]):
        row = rows.get(y) or rows[min(rows, key=lambda r: abs(r - y))]
        for x in range(size[0]):
            if cover[x, y] <= 127:
                near[x, y] = colours[min(row, key=lambda c: abs(c - x)), y if y in rows else min(rows, key=lambda r: abs(r - y))]
    for at, colour in near.items():
        colours[at] = colour
    out = few(small).convert("RGBA")
    out.putalpha(alpha)
    return out


def few(picture):
    return picture.quantize(SHADES, method=Image.Quantize.MEDIANCUT, kmeans=2, dither=Image.Dither.NONE).convert("RGB")


def lookup(flags):
    """Names, codes and ids to keys. What means two flags is left out, unless only one of them has a code."""
    found = {}
    for key, item in flags:
        tags = item["tags"]
        names = [tags[k] for k in ("flag:name", "flag:name:en", "subject", "subject:en") if k in tags] + item.get("matchNames", [])
        for name in {plain(n) for n in names} - {""}:
            found.setdefault(name, set()).add(key)
        found.setdefault(tags.get("flag:wikidata", ""), set()).add(key)
        found.setdefault("of " + tags.get("subject:wikidata", ""), set()).add(key)
        if not key.startswith("Q"):
            found.setdefault("=" + key, set()).add(key)
    out = {}
    for name, keys in sorted(found.items()):
        coded = [k for k in keys if not k.startswith("Q")]
        if name not in ("", "of ") and (len(keys) == 1 or (len(coded) == 1 and name.startswith("of "))):
            out[name] = (coded or list(keys))[0]
    return out


def main():
    options = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    options.add_argument("--cache", type=Path, default=Path("/tmp/flags"))
    cache = options.parse_args().cache
    cache.mkdir(parents=True, exist_ok=True)

    items = [i for i in json.loads(fetch(INDEX, cache))["items"] if i["tags"]["flag:type"] not in BRANDS]
    ids = {i["tags"][k] for i in items for k in ("flag:wikidata", "subject:wikidata") if k in i["tags"]}
    known = entities({one for some in ids for one in some.split(";")}, cache)
    found = keyed(items, known)

    def of(item):
        """The drawing of a flag, else the flag of whose it is. A photograph is no picture of one."""
        for tag, prop in (("flag:wikidata", "P18"), ("subject:wikidata", "P41")):
            file = known.get(item["tags"].get(tag), {}).get(prop)
            if file and file.lower().endswith((".svg", ".png")):
                return file
        return None

    files = pictures({of(i) for _, i in found} - {None}, cache)

    sources, without = {}, []
    for key, item in found:
        file = files.get(of(item))
        country = re.fullmatch("[A-Z]{2}", key) and item["tags"]["flag:type"] == "national"
        if file and file["licence"] in FREE and (country or not file["limits"] & PROTECTED):
            sources[key] = {"file": of(item), "licence": file["licence"], "sha1": file["sha1"], "url": file["url"]}
        elif country:
            sources[key] = {"file": f"country-flags/{key.lower()}", "licence": "Public domain", "url": COUNTRY_FLAGS.format(key.lower())}
        else:
            without.append(f"{item['displayName']}: {file['licence'] if file else 'no picture'}")
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        bodies = dict(zip(sources, pool.map(lambda s: fetch(s["url"], cache), sources.values())))
    for key in [k for k, body in bodies.items() if body is None]:
        without.append(f"{key}: nothing at {sources[key]['file']}")
        del bodies[key], sources[key]

    PICTURES.mkdir(parents=True, exist_ok=True)
    for old in PICTURES.glob("*.png"):
        old.unlink()
    with concurrent.futures.ProcessPoolExecutor(3) as pool:
        for key, picture in zip(bodies, pool.map(shrunk, bodies.values(), chunksize=16)):
            picture.save(PICTURES / f"{key}.png", optimize=True)
    index = {k: {n: v for n, v in s.items() if n != "url"} for k, s in sorted(sources.items())}
    (PICTURES / "index.json").write_text(json.dumps(index, ensure_ascii=False, indent=1) + "\n")

    names = lookup([(k, i) for k, i in found if k in sources])
    rows, line = [], ""
    for name, key in names.items():
        one = f"{json.dumps(name, ensure_ascii=False)}:{json.dumps(key)},".replace("'", "''")
        if len(line) + len(one) > 150:
            rows.append(line)
            line = ""
        line += one
    rows.append(line.rstrip(","))
    body = "'{\n" + "\n".join(rows) + "}'\n"
    text = VIEWS.read_text()
    before, rest = text.split(MARKS[0])
    VIEWS.write_text(before + MARKS[0] + body + MARKS[1] + rest.split(MARKS[1])[1])

    size = sum(p.stat().st_size for p in PICTURES.glob("*.png"))
    print(f"{len(sources)} flags, {size} bytes, {len(names)} names; without a picture that is free:", *without, sep="\n  ")


if __name__ == "__main__":
    main()
