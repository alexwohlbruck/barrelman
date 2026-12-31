# Vendored map assets

Served by `/fonts` and `/sprites` (`src/routes/map-assets.ts`) for the styles
in `src/styles/`, and by `/tiles/objects/models` (`src/routes/object-models.ts`) and `/tiles/objects/flags` (`src/routes/object-flags.ts`). Baked into the image by the Dockerfile's `COPY . .`.

## Fonts

`fonts/Noto Sans Regular`, `fonts/Noto Sans Bold` and `fonts/Noto Sans Italic`
are glyph PBFs from the OpenMapTiles fonts release
[v2.0](https://github.com/openmaptiles/fonts/releases/tag/v2.0)
(`noto-sans.zip`), unchanged.

Only the ranges `0-255.pbf` through `8192-8447.pbf` (U+0000 to U+20FF) are
kept: 33 ranges per font, 99 files, about 7 MB. The full release carries all
256 ranges per font, about 100 MB in all, most of it CJK. A range missing here
is answered with an empty glyph set.

To add ranges, unzip the same release and copy the extra `<start>-<end>.pbf`
files into each font's directory.

The fonts are Noto Sans by Google, under the SIL Open Font License 1.1. The
licence text is in `fonts/LICENSE-OFL.txt`, copied from
`noto-sans/LICENSE` in the OpenMapTiles fonts repository.

## Sprites

| File | Upstream | Commit |
|---|---|---|
| `sprites/osm-bright{,@2x}.{json,png}` | https://github.com/openmaptiles/osm-bright-gl-style (`gh-pages`, `sprite*`) | 286b174adbd6e8693887841d6cfdf7445cd5f8c0 |
| `sprites/dark-matter{,@2x}.{json,png}` | https://github.com/openmaptiles/dark-matter-gl-style (`gh-pages`, `sprite*`) | 9769cd7a3642e607bb867c4c0c18bed714f52f5a |

Renamed from `sprite*` to the style's name and otherwise unchanged. They are
part of each style and under the same licences: code BSD-3-Clause, design
CC-BY 4.0. Both licences are reproduced in `src/styles/LICENSE.md`.

## Object models

`objects/objects.<hash>.pack` holds the models of trees, street furniture,
fences and other small objects from [Parchment](https://github.com/alexwohlbruck/parchment)
(`web/public/models`), unchanged, under Parchment's licence, which is this
repository's too. The hash is the first 12 hex digits of its SHA-256. To
update it, replace the file with the newer one; there must be only one.

## Flags

`objects/flags/<key>.png` are flags drawn small by `tools/flags/build.py`.
Which flags there are comes from the
[name-suggestion-index](https://github.com/osmlab/name-suggestion-index)
(BSD-3-Clause) and [Wikidata](https://www.wikidata.org) (CC0). The drawings are
from Wikimedia Commons: those marked public domain, CC0 or free for any use, and
those under CC BY or CC BY-SA, whose authors `/tiles/objects/flags/credits` names.
These are scaled down and reduced to a few colours, and stay under the licence
they came with. A country whose drawing there asks for a credit or more has that of
[country-flags](https://github.com/hampusborgos/country-flags) (public domain).
`objects/flags/index.json` gives the file, its SHA-1 and its licence for each, and
in `limits` what Commons says of its use beyond copyright, such as `insignia`
(laws on flags and emblems) or `trademarked`. `tools/flags/build.py --without
insignia` leaves out all flags with that limit.

The names and ids in `import/create-detail-views.sql` between the marks of that
script are taken from the name-suggestion-index, whose licence is:

>
> Copyright 2026, name-suggestion-index contributors
>
> Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following conditions are met:
>
> 1. Redistributions of source code must retain the above copyright notice, this list of conditions and the following disclaimer.
>
> 2. Redistributions in binary form must reproduce the above copyright notice, this list of conditions and the following disclaimer in the documentation and/or other materials provided with the distribution.
>
> 3. Neither the name of the copyright holder nor the names of its contributors may be used to endorse or promote products derived from this software without specific prior written permission.
>
> THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
