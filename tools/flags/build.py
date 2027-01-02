#!/usr/bin/env python3
"""Pictures of flags for flagpoles, and the lookup that finds them from OSM tags.

    uv run --no-project --with pillow --with resvg-py python3 tools/flags/build.py

Which flags there are, their names, codes and Wikidata ids come from the
name-suggestion-index, the list OpenStreetMap editors tag flagpoles from. The
picture is the one Wikidata names for the flag, from Wikimedia Commons, and is
taken where it is free, or free with a credit (CC BY and CC BY-SA). A country whose
picture there asks for more gets that of the public domain set `country-flags`.

Writes `assets/objects/flags/<key>.png`, `assets/objects/flags/index.json` with
the source and licence of each and whom to credit, and the lookup between the marks in
`import/create-detail-views.sql`. Nothing here is written by hand: to add a flag,
add it to the name-suggestion-index. Downloads are kept in `--cache`.

A wrong flag is worse than none, so the lookup says of each name what kind of flag
it means and where, and `pole_flags` takes only what the tags settle. A flag that
Wikidata does not give as the one its subject flies today is found by its own id
alone. `index.json` repeats the limits Commons states on use beyond copyright;
`--without insignia` leaves out all flags with that one.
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
from html.parser import HTMLParser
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
# Licences that ask for a credit, with their version. None that forbids changes or trade.
CREDITED = re.compile(r"CC BY(-SA)? \d\.\d( [a-z]{2,3})?")
SCALED = "Scaled down and reduced to a few colours"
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
    """What Wikidata says today of each id: its pictures, its flags, its ISO codes and whether it still exists."""
    out = {}
    for some in batches(ids):
        answer = ask(WIKIDATA, cache, action="wbgetentities", ids="|".join(some), props="claims", format="json")
        for name, entity in answer["entities"].items():

            def values(prop, best=True):
                claims = [c for c in entity.get("claims", {}).get(prop, []) if c["rank"] != "deprecated" and "datavalue" in c["mainsnak"]]
                claims = [c for c in claims if "P582" not in c.get("qualifiers", {})]
                preferred = [c for c in claims if c["rank"] == "preferred"]
                return [c["mainsnak"]["datavalue"]["value"] for c in (best and preferred) or claims]

            drawings = {prop: [f for f in values(prop) if f.lower().endswith((".svg", ".png"))] for prop in ("P18", "P41")}
            out[name] = {
                "image": drawings["P18"], "flag image": drawings["P41"], "flags": {v["id"] for v in values("P163")},
                "codes": values("P297") + values("P300"), "gone": bool(values("P576", best=False)),
            }
    return out


class Words(HTMLParser):
    """The text of a piece of HTML that a reader sees, without `boxes`, which hold notes and links to talk pages."""

    VOID = {"br", "img", "hr", "wbr"}

    def __init__(self, boxes):
        super().__init__()
        self.boxes = boxes
        self.text, self.hidden = [], []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        style = (attrs.get("style") or "").replace(" ", "")
        box = tag in ("div", "table", "sub", "sup")
        skip = tag in ("style", "script") or "display:none" in style or (box and not self.boxes)
        if tag not in self.VOID and (self.hidden or skip):
            self.hidden.append(tag)
        elif not self.hidden and tag in ("br", "p", "li", "div", "table"):
            self.text.append(", ")

    def handle_endtag(self, tag):
        if tag in self.hidden:
            while self.hidden.pop() != tag:
                pass

    def handle_data(self, data):
        if not self.hidden:
            self.text.append(data)


def words(markup):
    """A field of Commons as plain text on one line, or None where nothing is left. What is in boxes counts only
    where there is nothing else."""
    for boxes in (False, True):
        reader = Words(boxes)
        reader.feed(markup or "")
        reader.close()
        text = re.sub(r"( ?[,;])+", ",", " ".join("".join(reader.text).split())).strip(" ,").replace(":,", ":")
        if text:
            # What Commons writes where the author is only known from a claim.
            assumed = re.fullmatch(r"No machine-readable author provided\. (.+) assumed \(based on copyright claims\)\.", text)
            return assumed[1] if assumed else text
    return None


def secure(address):
    return address and re.sub("^http:", "https:", address)


def pictures(files, cache):
    """Where Commons has each file, and its licence."""
    out = {}
    for some in batches(files):
        answer = ask(
            COMMONS, cache, action="query", titles="|".join("File:" + f for f in some), prop="imageinfo", format="json",
            iiprop="url|sha1|extmetadata", iiurlwidth=500, iiextmetadatafilter="LicenseShortName|LicenseUrl|Artist|Attribution|ObjectName|Restrictions",
        )
        names = {n["to"]: n["from"] for n in answer["query"].get("normalized", [])}
        for page in answer["query"]["pages"].values():
            info = (page.get("imageinfo") or [None])[0]
            if info:
                meta = {k: v["value"] for k, v in info["extmetadata"].items()}
                asked = names.get(page["title"], page["title"])[5:]
                out[asked] = {
                    # A file that was replaced by another gives that one's address.
                    "leads on": f"/{asked.replace(' ', '_')}/" not in urllib.parse.unquote(info["thumburl"]), "url": info["thumburl"], "sha1": info["sha1"], "licence": meta.get("LicenseShortName"),
                    "credit": {
                        "author": words(meta.get("Attribution")) or words(meta.get("Artist")),
                        "title": words(meta.get("ObjectName")) or Path(asked).stem,
                        "licenceUrl": secure(meta.get("LicenseUrl")), "page": info["descriptionurl"], "changes": SCALED,
                    },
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
    """Each flag under its ISO code where it is the flag of that place, else its Wikidata id.
    Two entries of one flag have one key."""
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
    same = {i["tags"]["flag:wikidata"]: keys[i["id"]] for i in items if i["id"] in keys and "flag:wikidata" in i["tags"]}
    return [(keys.get(i["id"]) or same.get(i["tags"].get("flag:wikidata")) or i["tags"].get("flag:wikidata"), i) for i in items]


def usable(file):
    """Whether a file may be shown: free, or with a credit that can be given in full."""
    credit = file["credit"]
    credited = CREDITED.fullmatch(file["licence"] or "") and credit["author"] and credit["licenceUrl"]
    return file["licence"] in FREE or bool(credited)


def drawing(item, known):
    """The file that shows a flag: its own flag image, or the one image that names too, else that of its subject."""
    flag, subject = (known.get(item["tags"].get(k), {}) for k in ("flag:wikidata", "subject:wikidata"))
    own, image = flag.get("flag image", []), flag.get("image", [])
    both = [f for f in image if f in own]
    return next(iter(both or own or image or subject.get("flag image", [])), None)


def flown(item, known):
    """Whether the subject still exists and flies this flag today, by its flag or by its picture."""
    subject = known.get(item["tags"].get("subject:wikidata"), {})
    if not subject or subject["gone"]:
        return False
    return item["tags"].get("flag:wikidata") in subject["flags"] or drawing(item, known) in subject["flag image"]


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


def country(item):
    """The country in front of an entry's name, as in `US-NC - North Carolina`."""
    code = re.match(r"([A-Z]{2})(-[A-Z0-9]{1,3})? - ", item["displayName"])
    return code and code[1]


def lookup(items, keys, known, shown):
    """What may be said of a flag, and its key: rows of what is said, the words, the key, the kind
    of flag, the countries it belongs to, whether one of them has to be named, and whether the
    words are only another name for it. An entry that may not be found that way has an empty
    key, and so keeps others from being taken for it."""

    def names(item):
        tags = item["tags"]
        return {plain(tags[k]) for k in ("flag:name", "flag:name:en", "subject", "subject:en") if k in tags} - {""}

    def rival(item):
        """Whether another flag of the same country and kind goes by one of its names."""
        others = (o for o in items if o is not item and country(o) and country(o) == country(item))
        alike = (o for o in others if o["tags"]["flag:type"] == item["tags"]["flag:type"])
        return any(names(item) & (names(o) | {plain(n) for n in o.get("matchNames", [])}) for o in alike)

    rows = set()
    for item in items:
        tags, key = item["tags"], keys.get(item["id"], "")
        kind, key = tags["flag:type"], key if key in shown else ""
        if key and "flag:wikidata" in tags:
            rows.add(("flag", tags["flag:wikidata"], key, "", "", False, False))
        sure = key if flown(item, known) and not rival(item) else ""
        scope = [str(p) for p in item["locationSet"]["include"]]
        wide = scope == ["001"]
        places = {country(item)} - {None} if wide else {p[:2].upper() for p in scope if p[:2].isalpha()}
        about = (kind, " ".join(sorted(places)), not wide)
        if "subject:wikidata" in tags:
            rows.add(("subject", tags["subject:wikidata"], sure, *about, False))
        if key and not key.startswith("Q"):
            rows.add(("code", key, sure, *about, False))
        rows |= {("name", name, sure, *about, False) for name in names(item)}
        rows |= {("name", name, sure, *about, True) for name in {plain(n) for n in item.get("matchNames", [])} - names(item) - {""}}
    return sorted(rows)


def settled(pictures, sources):
    """Keys whose picture is another's, and the key it goes by: one flag under two ids is one. A place whose
    drawing leads to the flag of another, or that is a part of a country and has the flag of the whole, has no
    known flag of its own, which is None. Two places that do share a flag both keep it."""
    alike, out = {}, {}
    for key, picture in pictures.items():
        alike.setdefault((picture.size, picture.tobytes()), []).append(key)
    for keys in alike.values():
        first = min(keys, key=lambda k: (k.startswith("Q"), sources[k]["leads on"], len(k), k))
        for key in set(keys) - {first}:
            if key.startswith("Q"):
                out[key] = first
            elif key.startswith(first + "-") or sources[key]["leads on"]:
                out[key] = None
    return out


def main():
    options = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    options.add_argument("--cache", type=Path, default=Path("/tmp/flags"))
    options.add_argument("--without", action="append", default=[], metavar="LIMIT", help="leave out flags whose file Commons states this limit for")
    options = options.parse_args()
    cache = options.cache
    cache.mkdir(parents=True, exist_ok=True)

    listed = json.loads(fetch(INDEX, cache))["items"]
    ids = {one for i in listed for k in ("flag:wikidata", "subject:wikidata") for one in i["tags"].get(k, "").split(";") if one}
    known = entities(ids, cache)
    found = [(k, i) for k, i in keyed([i for i in listed if i["tags"]["flag:type"] not in BRANDS], known) if k]
    files = pictures({drawing(i, known) for _, i in found} - {None}, cache)

    sources, without = {}, []
    for key, item in found:
        name = drawing(item, known)
        file = files.get(name)
        nation = re.fullmatch("[A-Z]{2}", key) and item["tags"]["flag:type"] == "national"
        if file and file["limits"] & set(options.without):
            without.append(f"{item['displayName']}: left out, {', '.join(sorted(file['limits']))}")
        elif file and usable(file) and (file["licence"] in FREE or not nation or not fetch(COUNTRY_FLAGS.format(key.lower()), cache)):
            sources[key] = {"file": name, "licence": file["licence"], "sha1": file["sha1"], "limits": sorted(file["limits"]), "url": file["url"], "leads on": file["leads on"]}
            if file["licence"] not in FREE:
                sources[key] |= file["credit"]
        elif nation:
            limits = sorted(file["limits"]) if file else []
            sources[key] = {"file": f"country-flags/{key.lower()}", "licence": "Public domain", "limits": limits, "url": COUNTRY_FLAGS.format(key.lower()), "leads on": False}
        elif key not in sources:
            without.append(f"{item['displayName']}: {file['licence'] if file else 'no picture'}")
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        bodies = dict(zip(sources, pool.map(lambda s: fetch(s["url"], cache), sources.values())))
    for key in [k for k, body in bodies.items() if body is None]:
        without.append(f"{key}: nothing at {sources[key]['file']}")
        del bodies[key], sources[key]

    with concurrent.futures.ProcessPoolExecutor(3) as pool:
        drawn = dict(zip(bodies, pool.map(shrunk, bodies.values(), chunksize=16)))
    twins = settled(drawn, sources)
    for key, other in twins.items():
        without.append(f"{key}: the same picture as {other}" if other else f"{key}: only the flag of another place")
        del drawn[key], sources[key]
    PICTURES.mkdir(parents=True, exist_ok=True)
    for old in PICTURES.glob("*.png"):
        old.unlink()
    for key, picture in drawn.items():
        picture.save(PICTURES / f"{key}.png", optimize=True)
    index = {k: {n: v for n, v in s.items() if n not in ("url", "leads on")} for k, s in sorted(sources.items())}
    (PICTURES / "index.json").write_text(json.dumps(index, ensure_ascii=False, indent=1) + "\n")

    keys = {i["id"]: twins.get(k, k) or "" for k, i in found}
    rows = [json.dumps(row, ensure_ascii=False, separators=(",", ":")).replace("'", "''") for row in lookup(listed, keys, known, drawn)]
    lines = []
    for row in rows:
        if lines and len(lines[-1]) + len(row) < 150:
            lines[-1] += "," + row
        else:
            lines.append(row)
    body = "'[\n" + ",\n".join(lines) + "]'\n"
    text = VIEWS.read_text()
    before, rest = text.split(MARKS[0])
    VIEWS.write_text(before + MARKS[0] + body + MARKS[1] + rest.split(MARKS[1])[1])

    size = sum(p.stat().st_size for p in PICTURES.glob("*.png"))
    print(f"{len(sources)} flags, {size} bytes, {len(rows)} rows; not shown:", *without, sep="\n  ")


if __name__ == "__main__":
    main()
