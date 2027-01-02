# Changelog

All notable changes to Barrelman are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[semantic versioning](https://semver.org/).

Entries accumulate under `[Unreleased]` as work lands. Cutting a version stamps
that section with the version and date — `scripts/changelog.sh release X.Y.Z`
does it — and the release pipeline turns it into the GitHub Release notes.

## [Unreleased]

### Added

* **Lids and other wide decks are sent whole.** `bridge_decks` tiles carry `outline`, the mapped edge of a bridge that is one deck with a junction on it, such as a lid over a freeway, so that a map can draw the paving between its roads. It is left out where roads in the outline cross without sharing a node, or are on different layers or levels. Run Build Bridge Decks to fill it in, after the API and the worker run this version: an older one writes rows without it.

### Changed

* Roads on such a deck that the terrain has as its ground, as over a sunken freeway, lie on its surface rather than on an arch from one end to the other. In Atlanta, at Capitol Avenue and Memorial Drive, that arch stood up to 1.6 m over the deck.

### Fixed

* **Bridges built into a slope keep every height mapped on them.** An `ele` on a deck's node was left out where the terrain lies more than 1 m over it, though the terrain there is the bank or the deck above. It now counts where the deck runs through it from the heights on either side. Levelling a ramp with the road beside it no longer moves it off such a height either. Rebuild the decks concerned to see it. A deck that comes out from under another at its end lands on the road there, no longer 2 m below its last mapped height. Nor does a deck climb to the street over a tunnel it runs into, or to a wall where it goes on as another deck.

## [0.10.109] - 2027-01-02

### Fixed

* **Long bridges drawn by several models follow every survey.** A road mapped as one way across several landmark models took its heights from only one of them, so the rest of the bridge stood at guessed heights: up to 15 m too low on the Pulaski Skyway. Rebuild the bridge decks there after upgrading.

## [0.10.108] - 2027-01-01

### Fixed

* **New bridge models lose the map's own piers straight away.** Importing landmarks now rebuilds the bridges under new, changed and removed models, where before they waited for a nightly update with "Update bridge decks" on. Bridges whose model has no surveyed heights are rebuilt too.

## [0.10.107] - 2027-01-01

### Fixed

* Updating no longer leaves campus and Indigenous land labels unreadable while their new version is built: the old one is served until then. Map layers that fail to build after an update are tried again, and the log says whether all are current.
* The daily update gives the database container the scripts it runs there, so an API and worker update does not need a new database container.
* Offline street and corridor downloads retry interrupted bridge and tunnel height lookups on the next request. The cached graph keeps completed profiles and leaves structures with no known height unprofiled.
* **Faster street furniture refreshes.** Run Build Map Detail Tile Indexes once after upgrading to limit bike rack clearance checks to buildings and barriers. Other objects skip the wall lookup unless they can turn toward or away from their surroundings. Tile contents are unchanged.

### Changed

* **Names of areas stand where OpenStreetMap puts them.** `campus_labels` and `aboriginal_lands` read a relation's `label` member, then its `admin_centre`, then a quarter or neighbourhood node of the same name, each only if it lies inside the area. Only without any of them is the name at the middle of the area's widest part, as before. No new import is needed: the next OSM Update fills the new `area_label_nodes` table from the extract it follows.

* **Dumpster orientation.** The next rebuild of `street_furniture` (v9) adds facing directions for dumpsters and includes small disposal areas that are not buildings. Refresh cached furniture tiles after the rebuild.

* **Waste disposal points in raw road tiles.** Clients laying out parking bays can avoid mapped dumpsters, including nodes outside any way. Rebuild existing road files to include them.

### Added

* **Flags on flagpoles.** `street_objects` tiles say in `flag` what a flagpole flies where OpenStreetMap does: `US`, `US-NC` or a Wikidata id, up to three parted by `;`. `GET /tiles/objects/flags/{key}` gives the picture of each. 475 flags of countries, states, regions and some cities and organisations are known; brands are left out. The field is empty until the next rebuild of `street_objects`, which starts by itself after the update.

* **Landmarks over ground the terrain has wrong.** A landmark tile's `fillholes` marks a model whose site the terrain survey caught still dug out, so a map can fill the hole before standing it there. The next landmark import reads it without waiting for a new release.

* **Transit legs know their bridges and tunnels.** A vehicle's leg in `/transit/intermodal-route` carries the same `structures`: the elevated track, bridge or tunnel it runs on, with its height. Legs whose shape is only a line from stop to stop, and ferries, carry none.
* `/route/corridor` and `/route/graph` packages list the edges on bridges, in tunnels and under roofs in `structures`, with the same heights, so a route worked out offline can run on its bridges too.

* `object_lines` tiles carry more of what is mapped, for clients that build barriers along their lines: `fence_type`, `wall`, `material`, `colour`, `kerb`, `width`, `metres`, `area`, `sides`, `layer` and `min_height`, and the kinds jersey, noise and cable barrier, handrail, chain, rope, ditch, kerb and gate. Existing kinds and fields are unchanged. The layer keeps serving what it has, with the new fields empty, until the API has rebuilt it after it starts.

* **Parking lots and platforms mapped as relations.** Raw road tiles (`osm_roads`) held only those mapped as one closed way; the 2 % of lots mapped as multipolygons, mostly the large ones with islands, were missing. Their outer and inner outlines are now sent as closed ways with tags of their own (`ring`, `ring:of`, `relation`) and ids from 10¹². They carry no `amenity`, so a client that does not know them sees no difference. Only from a road file: build it again after the upgrade.

## [0.10.106] - 2026-12-30

### Added

* **Nets, goals and tables.** Single pitches now place padel and badminton nets, handball and futsal goals, field and ice hockey goals, and table tennis tables.

### Fixed

* **Tennis blocks.** Courts follow the orientation and count that best fit the mapped outline. Large blocks no longer lose nets or hoops to the old numbering limit. Existing installations need to recreate the `sport_pitches` materialized view and its indexes from the new SQL for that fix. Refreshing the old view only updates placement.

## [0.10.105] - 2026-12-30

### Added

* **Tyre walls and pit lanes.** The `raceways` layer now includes mapped tyre barriers as `kind=tyres`. Renderers should draw only `kind=line` and `kind=area` as track. Dedicated pit lanes default to 8 m where no width is mapped. Named kart tracks tagged for multiple sports use karting widths. Startup refreshes the stored layer to v3.

## [0.10.104] - 2026-12-29

### Added

* **Outdoor courses and trails.** Rebuild `sport_tracks` once to include mapped equestrian and cycling tracks, mountain bike trails with their original grading systems, and skatepark obstacles. The running track kinds remain unchanged. Rebuild `raceways` to include mapped start/finish points and flag dedicated pit lanes.

## [0.10.103] - 2026-12-29

### Added

* **How many bikes a rack holds.** `street_furniture` tiles give `capacity` for bike parking, and `form` also says `stands` and `wide_stands`. Bike lockers and sheds, left out so far, are served as the new `kind`s `bicycle_lockers` and `bicycle_shed`, so nothing changes for a client that draws a rack for `bicycle_parking`. `room` is how far a row of them may reach before a wall, and racks on a wall have their back to it. The layer is built anew once.

## [0.10.102] - 2026-12-27

### Added

* **What street furniture looks like.** `street_furniture` tiles say more of a bench, bin, lamp, bollard or bike rack where OpenStreetMap does: `material`, `colour`, `form`, `backrest`, `armrest`, `covered`, `seats`, `lights` and `height`. `street_objects` gains `colour`, and `cap` for the top of a hydrant. Colours come as `#rrggbb` and materials from a short list. `kind` and `direction` are unchanged, and the new fields are empty until each layer's next rebuild.

## [0.10.101] - 2026-12-27

### Added

* **Fountains with their outline.** Fountains mapped as an area were not served; `street_furniture` now has them as `kind` `fountain_basin`, a point that carries the outline. All fountains carry their tags `fountain`, `lit`, `height` and `material`. No other object changes. Run **Map Detail Indexes** once, then rebuild `street_furniture`.
* **Bus shelters, sign gantries and bleachers.** The tile source `street_objects` has a new `kind`, `bus_shelter`, for shelters mapped by themselves and for bus stops tagged `shelter=yes`, turned to the nearest road. Another new `kind`, `gantry`, has the sign gantries over roads with their `width`, facing the traffic, and `bleachers` has those beside a pitch or track with `width` and `depth`, facing it. Nothing else in the layer changes. Run **Map Detail Indexes** once, then rebuild `street_objects`.
* **Bridge decks that a rebuild leaves alone.** Where stored heights are known to be better than what the rules make, `UPDATE bridge_decks SET kept = true WHERE id = ANY(...)` marks the rows. Build Bridge Decks and Update Bridge Decks keep a marked row while its ways, their layer and their line are the same in OSM and give it no height; else they replace it, unmarked.

### Fixed

* **A long bridge is one deck from whichever area it is built.** Decks are built area by area, and a road was followed past an area's edge only from an end that stood alone. Where a ramp joined it just outside, the area built the near stretch as a deck of its own, beside the whole one of the next area: the Pulaski Skyway in New Jersey was served twice, 25 m apart in height. Every way at every joint of a deck that reaches into the area is read now.

## [0.10.100] - 2026-12-27

### Added

* **Racing circuits.** A new `raceways` detail source, in the `detail` bundle: `highway=raceway` from kart tracks to speedways, with sport, surface, bridge, layer and a width in metres, from the tag or from what is usual for the sport and fits between the bends. Built like the other stored layers, on the first refresh after the upgrade.

### Fixed

* **A long viaduct comes down again past the high span over a canal.** A deck over any open water ran straight from its highest point to its ends. In New Orleans 100 m of the Harvey Canal, which ships need 29 m of room over, held kilometres of the Westbank Expressway up to 17 m too high, with the ramps beside it. Now only a deck with more than 2 % of its length over open water runs so; the others follow their ground.
* **A station's passage no longer lifts the railway.** A passage between flights of steps stands on their guess, 6 m for each of their layers, and the line over it was bent up to clear that: by 16 m at Adams/Wabash in Chicago's Loop, and 8 m on Van Buren Street. A railway now keeps its height over a walkway that other walkways alone carry. Where the steps on both sides of a passage are mapped above the track, it runs over the track, whatever its own `layer` says. And a walkway comes down from its layers' height to what it must clear, where nobody could climb that high.
* **The Golden Gate Bridge runs through its north anchorage.** 108 m of its roadways and sidewalks there are mapped without a `bridge`, and dropped to the ground. A piece between two bridges of the same road, up to 300 m long, is now the bridge's where the map marks it so: on the layer of both, and with a `bridge:structure` or within a bridge's outline. Between two surveyed places up to 150 m apart a deck runs straight from one to the other.
* **A railway's bridge ends at the railway's height.** An end put on the street under the track, too low for a train to climb from, now stands level with the other end, and with the next track of its bridge. Not on trams, funiculars, rack railways and others that climb steeper than a train, nor on a street with a former railway in it. Elevated lines tagged `layer=2` that meet no track of a lower layer stand one level over the street, not two: the junctions of Chicago's Loop were 5 m too high.
* **A bridge mapped in pieces no longer comes down to the river between them.** Bridges that open are often mapped as their spans, with 13 to 25 m of road over the piers left without a `bridge`. Each span landed there, on what the terrain has: the Eisenhower Expressway, 18th Street, Halsted Street and Ohio Street in Chicago lay up to 12 m too low. Such a piece now belongs to its bridge, unless the terrain has a bank or an island for it.
* **Streets and plazas on a structure the terrain keeps as ground stay on it.** Where such a deck crossed a road or path below, the terrain was taken for that road's ground and the deck was lifted 4 to 7 m over itself, with every deck that rests on it: North Columbus Drive and Cityfront Plaza in Chicago. Terrain that runs level along a deck across a road that lies well below on both sides is now read as the deck. A bridge's end is also no longer put on the terrain of a street over it, where its own street goes on underground.
* **The road between two bridges comes up to the second as it comes down from the first.** Where the terrain has lost the bank before the next bridge, the road dropped into the gap there, by up to 6 m, if the bridges are over 90 m apart. A road could also rise off its bank, the farther the higher, where its bridge was found to land a little under the ground; it stays on the bank. And where the terrain is low only right at a bridge's end, for up to 24 m, the road has a short row of heights that carries it from the deck onto its bank.
* **A surveyed ramp keeps its survey to its very end where the terrain has lost the bank there.** The last 12 m before an end on the ground were left to the terrain, and where that lay metres too low the ramp fell to it. The survey now holds there when, carried on at its own slope, it comes down to the terrain within 60 m past the end; the road runs on down from it. A surveyed ramp is also no longer pulled level with one it runs beside.
* **Bridges no longer end on the water where the terrain has lost their abutments.** Bare-earth terrain can lose the ground at a bridge's end with the bridge, down to the river or a shelf of its bank, and the deck came down to that, metres under the street and under the bridge beside it. The end now lands on the street past the bank, where the deck's other end or a deck beside it stands at about that height. The change reaches existing decks as they are rebuilt.

## [0.10.99] - 2026-12-26

### Added

* **Bridge heights from the National Bridge Inventory.** Where OSM has no height for a US road bridge over navigable water, its deck now stands at the clearance the federal inventory records for it (3,850 bridges, in `config/bridge-clearances/`), rather than at a guess by the width of the water. Heights in OSM and surveyed heights still come first. The change reaches existing decks as they are rebuilt.
* Raw road tiles (`osm_roads`) carry the hatched areas painted on roads: `road_marking=restriction` and `traffic_calming=painted_island`, with their `pattern`, `colour` and `stroke`.
* **Airfields.** A new `airfields` detail source, in the `detail` bundle: runways, taxiways, aprons and helipads with their surface and width, whole runways with both thresholds and the numbers painted there, which others cross it and which of them gives way, displaced thresholds, blast pads, stands, and holding positions turned across their taxiway. The basemap has only a class and a ref for these
* **Runways in raw road tiles.** `osm_roads` also carries `aeroway=runway` ways near a tile, with their surface and width, so a renderer can leave a runway free of the service roads that cross it. The format is unchanged. An instance that serves these tiles from a file has them after the file is built again.
* **Landmarks that go below the ground.** Landmark tiles carry `opening`, the outline of the ground a client may leave out, and `below`, the model to draw while it does. Only landmarks whose dataset gives them have either, and a client that keeps its ground closed can ignore both.

### Fixed

* **Road files hold painted areas, and several extracts keep all their positions.** `build-osm-roads.ts` left the hatched areas out before it looked at them. With `--index sparse_file_array,<path>` and several `--pbf`, it now clears the store between extracts; what the one before left in it lost positions.
* **Benches turn their back to what is behind them.** `street_furniture` turned every bench without a mapped `direction` to its nearest path. One right in front of a building, wall, fence, lawn or garden now faces away from that, and one beside water or a playground faces it. Benches standing on the same path face the same side of it. Of 1,544 benches with a mapped direction in New York, Charlotte and San Francisco, with that direction hidden, 74% come out within 30 degrees of it (66% before). A mapped `direction` still wins.
* Benches mapped as lines or areas are in `street_furniture`, at their middle and facing across their length.
* `street_furniture` is a stored layer: a changed definition serves the old rows until the new ones are built, where before the layer went empty. The API does not replace an existing materialized view by itself; run `scripts/refresh-view.sh street_furniture` once, or let the next OSM Update do it.
* Closed `highway` ways that are a square (`place`), a station platform, an `area:highway` or an `aeroway` stay areas in the import and in "Backfill Highway Loops", without needing `area=yes`.
* **One failed download no longer ends a landmark import.** A single HTTP 503 from the host among thousands of files stopped the import and left the old release in place. Each file is now tried up to 6 times with growing pauses, or after the wait the server asks for in `Retry-After`, up to two minutes. Dropped connections and timeouts are tried again as well; a refusal such as a 404 is not.

## [0.10.98] - 2026-12-26

### Added

* **Wind turbines.** A new tile source `wind_turbines` (zooms 10 to 14) carries wind turbines, windmills and wind pumps as points, with their height, hub height, rotor diameter and output where those are mapped. No existing layer changes. Run **Map Detail Indexes** once after upgrading; the layer fills itself in the background.
* **Masts, chimneys and water towers.** A new tile source `tall_structures` (zooms 10 to 14) carries those that are not mapped as buildings as points, with height, width and construction where they are mapped.
* **Electrical substations.** A new tile source `substations` (zooms 13 to 15) carries substations in the open as whole outlines with their type, voltage and barrier, the transformers, portals and switches mapped inside them, and the point where a service road reaches the outline. No existing layer changes. Run **Map Detail Indexes** once after updating.
* **Hydrants, post boxes, flagpoles and bike docks.** A new tile source `street_objects` (zooms 15 and 16) carries them as points, post boxes and docks turned to the road.
* **Playgrounds and outdoor seating.** A new tile source `play_seating` (zooms 14 to 16) carries playground and seating outlines, each mapped piece of play equipment, and the cafés and restaurants that say they have outdoor seating. No existing layer changes. Run **Map Detail Indexes** once after upgrading; the layer fills itself in the background.

### Fixed

* **Bridges over lakes and quiet rivers stand low again.** Release 0.10.97 left room for ships beneath any road bridge over water wider than 100 m whose height nothing records. That put the Harvard Bridge in Boston 20 m over the Charles, where it stands about 6 m. The room is now left only where OpenStreetMap says ships pass beneath: a waterway tagged `ship=yes` or `designated`, a `waterway=fairway`, or a channel or route among its seamarks. A `maxheight` on a bridge's outline rules it out. Recorded clearances and `ele` on a bridge's nodes set the height as before. Decks already built keep their height until they are built again.
* **A ramp no longer starts high in the air beside a hill.** A deck may start from an embankment the terrain has lost, now of at most 12 m. A road that crosses a hill in OpenStreetMap, because the cut for it is still to be dug, had lifted a ramp's end in Asheville 20 m off the ground.

## [0.10.97] - 2026-12-26

### Fixed

* **Bridges nobody has surveyed stand nearer their real height.** The rules, checked against lidar:
  * Where the terrain has lost the walled fill of an approach together with its bridge, the deck starts from that fill: at the road's level past the step in the ground, or as high as it must to clear the road or track it crosses, unless the bank still stands over one close by. It no longer climbs from the bottom of the hole.
  * A survey close to a deck's end counts for more than what the terrain has beyond it. A short link that lies on a raised deck rises with it, and a deck is not raised where a short road bridge joins it to low ground.
  * A way mapped as a road's sidewalk ends level with that road's deck where the terrain at its own end lies over 2 m lower. It no longer comes down into the river its bridge crosses.
  * A long viaduct that would stand more than 6 m too high on a straight line between its ends comes down over the ground it crosses, as real ones do, unless it is over open water. A bend is no sharper than a road's, and it does not rise and fall more often than decks of its length do.
  * Over water wider than 100 m with no recorded height, a road stands higher, by up to 20 m, as ships need, unless one of its spans opens for them. Tidal rivers mapped only by their coast count as water.
* **The road between a bridge and the ground runs evenly.** Where the terrain has lost the approach together with the bridge, the deck ended metres over a hole, and a map drew the road down into it and up again. The road on from such a deck now has heights of its own, for up to 150 m, to where the ground is the road's again. `/tiles/osm_roads` sends them as kind `3`, a road on the ground whose height is not the terrain's; readers pass over kinds they do not know. They appear once a bridge's deck is built again.

## [0.10.96] - 2026-12-26

### Added

* **Whole buildings.** The tile source `buildings_3d_whole` serves the buildings of `buildings_3d` with their whole outline in every tile they reach into, so a client can stand a building that a tile edge cuts at one height. It reads the same table, so nothing is rebuilt. To serve it, add its entry to your `martin-config.yaml` and restart Martin.

### Changed

* "Update Bridge Decks" takes the newest changes first. It took the oldest, so behind a backlog a bridge changed in OpenStreetMap, or given a height with `ele`, kept its old deck for weeks; now it shows after the next night's update. Older entries whose cells are rebuilt anyway are cleared along with it, so a backlog shrinks without more work. Cells per run stay as they are.

### Fixed

* **`ele` on a bridge's nodes holds past its survey.** A way with a surveyed height lost every `ele` tagged on it, also where the survey does not reach, such as at an end that meets the ground. Two decks of the Williamsburg Bridge would have come down 6 m there.
* **A bridge's surveyed height runs out along the ramps and viaducts joined to it.** They keep the heights they have without the survey, and its correction fades along them, at most 10% steep. Before, a survey made walls of short ramps, pulled long viaducts straight, and let a deck drop to the terrain within a few metres of its end. Where a survey stands high over the road a deck ends at, the deck now leaves it and comes down to that road by itself, at most 10% steep; a railway bridge keeps its survey to its end. Where the terrain is at the surveyed height within 60 m past the end, as on a hillside, the survey is kept and the end is no longer `grounded`. No deck gets a sharp bend from a survey: it leaves the last surveyed point in a curve, and where the points of a survey disagree it runs between them.
* A road or track without a bridge tag between two bridges, up to 200 m long, is part of the deck where a landmark's survey names it. Before, the bridges at either end of it each came down to the ground there, up to 7 m below the survey.

## [0.10.95] - 2026-12-25

### Fixed

* `POST /match` no longer takes the long way round in a plaza. A recorded point a few metres off could snap to a neighbouring path with no link to the right one, and the route went there and back: a 376 m walk beside the Brooklyn Bridge came back as 1,468 m, now 385 m. Such a stretch is routed again without the points to blame, and the shorter route is taken if it follows the trace no worse.

## [0.10.94] - 2026-12-25

### Added

* **Routes know their bridges and tunnels.** Each path of `/route` and `/match` carries `structures`: the bridges, tunnels and covered ways along it, with their OSM ways and layer, the bridge deck the path rides, and a height profile in metres above sea level and above the ground, taken from the same decks `/tiles/osm_roads` sends. A map can so lay a route on a bridge instead of under it. A height that is not known is left out, never 0. The third coordinate of a path's points is still the ground, and nothing else in the answer changes. `/match` also gives `osm_way_id` and `country` details, and `osmWayId` on its edge segments, where the graph has them, as `/route` does.

### Fixed

* `POST /match` on foot or by bike also routes across spaces that 26 to 100 paths cross, such as the one at Grand Central, instead of matching in them. A 160 m walk there kept the matcher busy past its ten seconds and answered only after that; it now takes under half a second and gives the same route.

## [0.10.93] - 2026-12-25

### Fixed

* `POST /match` on foot or by bike routes across big plazas instead of matching in them, and marks the stretch `plaza`. The routing graph joins the corners of a plaza by up to 1900 paths, and the matcher tried every pair of those near two points: millions of searches, which kept a GraphHopper core busy long after the answer.
* A feed keeps its timetable until the next one begins. Agencies publish the next season days or weeks ahead, often without what is left of this one; importing it at once took the agency off the timetable until then.
* A Portolan sync no longer replaces a feed with an export that runs over a quarter fewer trips in the next 14 days, or that has yet to begin.

## [0.10.92] - 2026-12-25

### Added

* `/health` says when a transit rebuild was held back: `timetable` in the transit section carries the last rebuild's verdict and the number of feeds it would have lost.

### Fixed

* **A transit rebuild can no longer take away service that is running.** `scripts/rebuild-motis.sh` compares the new dataset with the one being served before the swap. It keeps the old one and lists the feeds when 10 or more of them (and at least 5%) would have no service in the next 14 days, or when over a quarter of the trips would go. `--accept-loss` lets such a build through where the feeds were removed on purpose.
* The nightly feed check fetches a feed again when the timetable on disk has run out, is not the one its recorded version was imported from, or ends more than a week before the current version does. Before, it only looked at the version number, so an old file under a current number stayed. Where the agency's own file has run out and Transitland's copy has not, the import takes that copy.
* A Portolan sync no longer replaces a feed with an export whose service ends sooner.

## [0.10.91] - 2026-12-25

### Fixed

* `POST /route/corridor` answers instead of failing with a 500 for every route.

## [0.10.90] - 2026-12-25

### Added

* **Driving corridors.** `POST /route/corridor` takes a route as `[lng, lat]` points and returns the drivable streets around it and its destination as a street graph package with `profile: "driving"`: car access, one-way direction, road class and `maxspeed` on each edge, and turn restrictions. Turn restrictions come from a new `turn_restrictions` table that fills at the next full OSM import; until then the list is empty.
* Vehicle positions carry `stopId` and `stopStatus` when the feed places a vehicle by its stop, and `estimated: true` where the position is worked out rather than measured, as for the NYC subway.

### Fixed

* **`POST /match` can no longer fill GraphHopper's cores.** GraphHopper has no time limit for map matching and goes on with a trace after the caller has given up, for hours where two neighbouring points have no way between them. Each search inside the matcher now stops after 3000 visited nodes and the stretch is routed instead, at most `MATCH_CONCURRENCY` calls (6) run at once, counted until GraphHopper has really finished, with clients taking turns when all are busy, and a trace may be at most 5000 km long.
* Transit searches no longer fail after a restart near places with several stops the timetable lacks. MOTIS refuses a search for the first stop it does not know and names only that one; Barrelman dropped them one by one and gave up after five. It now goes on for as many as there are, a few milliseconds each, once after a restart.

## [0.10.89] - 2026-12-24

### Added

* `buildings_3d` tiles say how a roof is built, after OpenStreetMap's Simple 3D Buildings scheme: `roof_shape`, `roof_height`, `roof_angle`, `roof_direction`, `roof_across` and `eaves_height`, `top_height` and `base_height` where the mapped value differs from `render_height` (feet, decimal commas, storeys under the roof), `material` and `roof_material`, `part` for columns, steps, balconies and free-standing roofs, `underground`, and `roof_ring`, the whole outline of a pitched building that a tile edge cuts. A building that maps none of these carries none of them, and every field served before is unchanged. The table is rebuilt in the background on the first start after upgrading and the old one serves until then. Where `buildings_3d` is still a materialized view it keeps serving too, without the new fields, until `scripts/refresh-view.sh buildings_3d` or an OSM Update replaces it. Where the disk has no room for that second copy, `scripts/add-building-roofs.sh` puts the new fields in a small table beside the old layer instead, in pieces that can be stopped and gone on with, watching the API's response times if given a `WATCH_URL`. A layer whose view was dropped while its old rows are still there is served from them again on the next start, rather than from an empty table. Add the new properties to `martin-config.yaml` only after the upgraded API has started once, then restart Martin: it leaves out a layer that lacks a property its configuration names.

## [0.10.88] - 2026-12-24

### Added

* Bridge decks stand at surveyed heights where the landmark dataset has them. A bridge's model may come with the height of each roadway, path and track on it, read from lidar; "Import 3D landmarks" stores them, the decks on them are held to them ahead of OSM's `ele` tags and of any guess, and the decks near a new or changed survey are queued for "Update Bridge Decks". `import/check-surveyed-decks.ts` compares the stored decks with their surveys. Bridges without one, and landmark datasets that send none, are built as before.

### Changed

* Raw road tiles (`/tiles/osm_roads`) also carry paths, tracks, steps, railways, tram lines, platforms, piers, kerbs and single parking spaces, with the tags that shape them (`gauge`, `kerb:*`, `handrail`, `step_count` and others). The format is unchanged. A server that answers from a file of roads serves what that file was built with until it is built again with `scripts/build-osm-roads.ts`.

### Fixed

* A stored map layer (`buildings_3d` and the rest of its kind) stays served when an upgrade gives it new columns. Martin leaves out a layer that lacks a property its configuration names, and the new columns were missing until the layer had been rebuilt. They are now added, empty, when the API starts. Where the layer is still a view or a materialized view from an earlier release, that serves as `<layer>_before` behind a view with the new columns until the layer's first refresh.

## [0.10.87] - 2026-12-24

### Added

* **Steps.** A new `stairs` tile source gives outdoor flights of steps, z14–16, as lines or areas with their `step_count`, `width`, handrails, ramp and the rest, for clients that build them in 3D. It is asked for by name and is not in the `detail` bundle, so existing tiles are unchanged. An existing database fills the table in the background at the first start, or with "Refresh Detail Layer".

### Changed

* The `Caddyfile` turns HTTP/3 off. When a map asked for many tiles at once, HTTP/3 downloads stalled together for one to three seconds; HTTP/2 downloads did not. A `Caddyfile` of your own needs `servers { protocols h1 h2 }` in its global block.

## [0.10.86] - 2026-12-23

### Changed

* `cycling_tiles` colours a street down where it crosses a busier one. From z14 a way's `score` dips to what the crossing costs, from the busier street's speed, lanes and class. Traffic signals take 60 % of that off and an all-way stop 40 %. `way_score` and route scoring are unchanged.

## [0.10.85] - 2026-12-23

### Added

* `/tiles/osm_roads` tiles end with the bridge decks near them: the line, width and height, about every 6 m, of each roadway, path and track on a bridge, and the ways it is made of. A renderer that builds its own streets can raise them onto the bridge. They come from the table "Build Bridge Decks" fills, joined when a tile is served, so no road file needs rebuilding. If they cannot be read, the roads are sent without them and cached for a minute only. Readers that know nothing of them ignore them; compressed, a tile without bridges barely changes and a city tile typically grows by 1 to 7 %, or up to 20 % under elevated railways and stacked interchanges.

## [0.10.84] - 2026-12-23

### Changed

* Browsers may remember for a day, instead of five seconds, that a page may send its key (`Access-Control-Max-Age`), which saves a round trip on most tile requests from another origin.
* Empty tiles (`204`) from Martin sources and `/tiles/osm_roads` are cacheable for an hour, instead of a day plus a week of stale answers, so data added by an import shows up sooner.

## [0.10.83] - 2026-12-22

### Fixed

* Rate-limit penalties load from the database again. Reading them back failed on every refresh, so a caller boxed on one replica was not refused by the others and a restart cleared every box.

### Added

* `/tiles/osm_roads` works on instances whose database keeps no raw OSM ways and nodes. "Build Raw Roads File" (`scripts/build-osm-roads.ts`) collects the roads of an extract into one file, on this machine or another, and the endpoint reads it when the middle tables are missing. A missing or damaged file answers `501`, as before.

## [0.10.82] - 2026-12-22

### Added

* An optional `land_cover` tile source: worldwide forest, scrub, grass, crops, bare ground, ice and wetland as crisp polygons from z0 to z8, for zoomed-out maps where the basemap has almost no land cover. It is one static archive simplified from ESA WorldCover 2021 (CC-BY 4.0), built off the server and served by Martin. It ships commented out in `martin-config.yaml`; copy the archive into place before enabling it. `tools/land-cover` builds it, and the self-hosting guide covers installing it. No existing source changes.

* Traffic signals on bridges get masts in the `road_glyphs` tiles, named `bridge-signal-1` to `bridge-signal-4` so that only a client drawing bridge decks stands them. They appear where road markings are next built.

## [0.10.81] - 2026-12-22

### Added

* `GET /tiles/objects/models` names a pack of 3D models for the trees, street furniture, fences and other small objects in the detail tiles, and `/tiles/objects/models/{file}` serves it. The models are Parchment's own, in one file of about 0.5 MB compressed.

## [0.10.80] - 2026-12-22

### Added

* `GET /tiles/osm_roads/15/{x}/{y}` returns the raw OpenStreetMap roads, cycleways, mapped sidewalks, crossings and parking outlines around a tile, with their node ids, exact coordinates and street tags, for clients that generate their own street geometry. It is a compact binary format described in the API reference, not a vector tile. It is read live from osm2pgsql's own tables, so there is no import step and nothing to run. At most four are read at once, so it cannot crowd out search, and finished tiles are kept in memory for an hour (64 MB at most). An import that keeps its nodes in a flat file cannot serve it and answers `501`.

## [0.10.79] - 2026-12-20

### Added

* `GET /building` returns the building at a point, unnamed ones included, with its footprint and whether it stands detached from its neighbours.

### Fixed

* **Closed roads and paths are lines again.** The OSM import stored every closed way as a polygon, so a path circling a lawn, a roundabout or a cul-de-sac bulb was invisible to anything looking for the nearest road or path. Benches around such a path turned their backs on it and faced a pavement farther off. A closed `highway` way is now a line unless it says `area=yes`, is a rest area, services, escape lane, lift or platform, or carries another tag that makes it an area. Closed cycleways reach `bicycle_ways` too. Imports and OSM updates apply the rule from now on. For an existing database, run **Backfill Highway Loops** and then **Refresh Street Furniture**. The backfill cannot tell which way a loop was drawn, so one mapped clockwise stays reversed until an update or reimport rewrites it.

## [0.10.78] - 2026-12-17

### Fixed

* Stops keep portolan's OSM names ("McDowell Street", not "McDowell St CityLYNX") through every GTFS import. Check for GTFS Updates used to replace them with the raw Transitland download whenever a feed changed. A stop the agency has renamed or moved since portolan built keeps the agency's version.

* Merge Transit Tiles no longer reports a pyramid stale right after merging it when a member was written in the same millisecond the merge started.

### Added

* **Apply Portolan Stop Names** (`import/apply-portolan-stop-names.ts`) applies those names to the GTFS zips already on disk and to `gtfs_stops`, then marks the feeds for the next MOTIS rebuild.

## [0.10.77] - 2026-12-14

### Fixed

* After a MOTIS rebuild, the realtime relay re-indexes its feeds one at a time (`RT_STATIC_INDEX_REBUILDS`), each still served by its old index meanwhile. Swapping in a new dataset no longer briefly doubles the API's memory.
* Build Road Markings no longer fails with `invalid input syntax for type integer: "NaN"` when run without an area. An earlier build that left empty road surfaces made it plan a cell with no coordinates.

## [0.10.76] - 2026-12-13

### Fixed

* The realtime relay no longer spikes the API's memory while Check for GTFS Updates runs. It re-reads a feed's timetable only after MOTIS loads a new dataset, keeps those timetables within `RT_STATIC_INDEX_MAX_MB`, and fetches each feed at most once per MOTIS poll.

## [0.10.75] - 2026-12-13

### Added

* **Contour lines.** A new Build Contours script draws metre and foot contour lines from Mapterhorn terrain into `contours.mbtiles`, which martin serves as the `contours` source (`contour` and `contour_ft` layers, z10–z13, with `ele` and an `idx` flag on index lines). The areas it covers come from `config/contours.json`, chosen with `CONTOUR_COVERAGE`. It ships with North America, Europe and six mountain ranges, and adding an area is one entry in that file. A build resumes where it stopped and stops itself when the disk runs low. North America and Europe take about 48 GB; the mountain ranges alone take about 9 GB. The martin source ships commented out: uncomment it after the first build. See *Contour lines* in Importing data.

### Changed

* `barrelman-ops` is capped at 8 GB with no swap (`BARRELMAN_OPS_MEM_LIMIT`), so a runaway job is killed on its own instead of pushing the API and routing engines into swap. Recreate the worker to apply it.

### Fixed

* Check for GTFS Updates no longer runs the host out of memory while dropping trips another feed already runs. That step now streams each feed's stop times and needs about a fifth of the memory.
* `STORED_LAYER_SORT=0` in `.env` now reaches OSM Update. Compose did not pass it to `barrelman-ops`, so the low-disk build was impossible to turn on there.

## [0.10.74] - 2026-12-12

### Added

* Transit legs in directions and trips carry `lastStopName` and `lastStopId`, the trip's final stop. Clients can show it where a feed's headsign is only a direction such as "Inbound".

## [0.10.73] - 2026-12-12

### Fixed

* The nightly OSM update stops in seconds, with a clear error, when the database follows the replication feed of regions that `REGIONS` no longer selects. It used to apply those regions' diffs, damage `region.osm.pbf`, and fail only after hours of post-processing. A full re-import now resets the feed to the selected regions.
* Releases no longer time out while a console job runs. The deploy updates the API straight away and recreates the ops worker once its job has finished, instead of waiting two hours and giving up.

## [0.10.72] - 2026-12-11

### Fixed

* `/contains` no longer lists time zones, postcodes, electoral districts, census or statistical areas, or maritime limits as areas containing a point. A café in Brooklyn listed `America/New_York` among its containing areas.

## [0.10.71] - 2026-12-09

### Changed

* Tile serving negotiates Brotli alongside gzip across Martin proxy tiles, Portolan tiles, landmark tiles/models and bridge-mesh indexes, forwards Martin's Brotli or gzip bytes untouched, requests uncompressed tiles from Martin before splicing `?decks=1` meshes (compressing once on the way out), preserves empty `204` responses from Martin, and adds `ETag` / `Vary: Accept-Encoding` to landmark tiles and bridge indexes.
* Detail tile layers drop redundant per-feature string `id` properties where native MVT `fid` is already served, omit absent tags as `NULL` instead of empty strings, filter non-surface parking lots in SQL, raise `object_lines` to `minzoom: 16`, store `woods` as bounding envelopes, and bound `buildings_3d.group_id` while omitting `render_min_height = 0`.

## [0.10.70] - 2026-12-09


### Changed

* Transit routing runs its post-search enrichment (interchangeable routes, direction labels and feed attribution) in parallel, batches and caches interchangeable-route lookups per feed, and uses a lightweight MOTIS-only warm-up query instead of the full itinerary pipeline. MOTIS config generation now defaults to 60 timetable days and 7-minute transfer footpaths to keep the transfer graph compact and cache-resident.
* Directions (`/route`, `/route/hazards`, `/route/lanes`) reuse precomputed route polylines, share OSM way tags between edge-tagging and overpass checks, skip sidewalk-name lookups on car-only routes, scope edge-node and hazard matching to matched route pieces, and replace quadratic segment/lane sweeps with linear passes.
* "Build Road Markings" builds several blocks at a time and carries on where it left off when stopped, so the whole US takes most of a day rather than several; `ROAD_MARKINGS_WORKERS` sets how many.
* "Update Road Markings" rebuilds neighbouring cells together and several blocks at a time.
* WAL and new TOAST values are compressed with lz4 by default. Set `BARRELMAN_DB_WAL_COMPRESSION=on` and `BARRELMAN_DB_TOAST_COMPRESSION=pglz` for the old behaviour.
* A MOTIS rebuild remembers the feeds MOTIS could not load and leaves them out from the start until a feed's zip changes, instead of failing one import per feed every run.
* A MOTIS rebuild with `MOTIS_STREET_ROUTING=gbfs` deletes its clipped extract once the build has read the repaired copy of it.
* The bundled `Caddyfile` compresses API responses.
* Build Road Beds, Build Tunnel Cuts and Build Sidewalk Street Names work out several cells at once (`GENERATOR_WORKERS`, 4 unless set) and skip the cells of an area with nothing in them, so a wide area builds faster. What they store is unchanged.
* Eleven detail tile layers are read from their own spatially ordered tables instead of being worked out from `geo_places` on every tile: `street_trees`, `parking_areas`, `object_lines`, `object_areas`, `tree_rows`, `woods`, `golf_features`, `ski_features`, `sport_tracks`, `coaster_tracks` and `buildings_3d`. Tiles are unchanged. OSM Update rebuilds them after each update, and a database from an earlier release keeps serving its views until the first rebuild replaces them.
* Refreshing `buildings_3d` builds a new table and swaps it in rather than refreshing a materialized view concurrently, so it needs one spare copy on disk instead of a copy plus a diff, and no longer keeps a unique index nothing read. "Store in spatial order" on Refresh 3D Buildings (`STORED_LAYER_SORT=0`) skips the sort where the disk cannot hold its spill.
* "Refresh Detail Layer" in the console rebuilds one of the stored detail layers by hand.
* OSM Update no longer rewrites every place inside a boundary whose relation was replaced by an identical one, such as a state that arrived broken one night and whole the next. Only places whose search context actually changes are written.
* OSM Update refreshes the map's stored views three at a time. Set `VIEW_REFRESH_JOBS`, or "Views refreshed at once" in the console, to change that.
* Without middle tables, each replication cycle reads the full extract three fewer times, from a relations-only copy kept beside it.
* `geo_places_geom_type_idx` and `geo_places_osm_type_idx` are no longer built. Nothing read them; drop them from an existing database to get about 4 GB back on a US import.
* **Check for GTFS Updates** re-imports only the feeds whose upstream version changed, not every feed in their region. `GTFS_FEED_IDS` (or `--feed-ids`) does the same for a manual import.
* **Import GBFS Systems** skips systems in countries your regions do not reach, fetches 16 systems at a time and writes stations in batches. It needs the boundary catalog to tell countries apart; `--all-countries` fetches everything as before.
* **Check for GTFS Updates** now runs its checks in `barrelman-ops` itself, so run it there by hand: `docker compose exec barrelman-ops bash scripts/gtfs-watch.sh`.

### Fixed

* **Check for GTFS Updates** re-applies Portolan's corrections after it re-imports a region. It used to leave every feed in that region on the raw upstream zip, losing corrected stop names, stop positions and shapes until the next Portolan import.
* A Portolan import no longer lands the previous corrected zip for a feed that changed upstream but failed to rebuild.
* "Build Road Markings" no longer fails after ten seconds when started from the console.
* A junction GEOS cannot node no longer fails the road-markings build around it: its corner goes unfilled, and a cell that still cannot be built is reported on its own.
* Tiles, TileJSON, styles, glyphs, sprites and brand logos no longer answer `Vary: *`, which stopped browsers and CDNs from caching them.
* Console tasks that run SQL in the API (Post-import, Generate Codes, Generate Abbreviations, Rebuild Tsvectors, parent context, and the SQL-file tasks) no longer stop at the 10-second query timeout.
* An index task interrupted mid-build no longer leaves an invalid index that later runs skip. Run **Build Map Detail Tile Indexes** again and it is rebuilt.
* Refreshing `fixtures` and `campus_labels` no longer reads the whole of `geo_places`. Run **Build Map Detail Tile Indexes** once to build their indexes.
* A feed that fails to download or import is no longer marked as up to date, so the next nightly check tries it again.
* A MOTIS rebuild that fails after a GTFS update is retried on the next check, even when no feed has changed since.
* A rate-limited or hung Transitland lookup no longer reads as "no update" for that feed, and the check fails outright when Transitland answers for no feed at all.

### Added

* The database records per-statement timing in `pg_stat_statements`, with block I/O time. Recreate `barrelman-db` to load it; the API creates the extension at its next start.
* `BARRELMAN_DB_MAX_WORKER_PROCESSES`, `BARRELMAN_DB_MAX_PARALLEL_WORKERS` and `BARRELMAN_DB_TOAST_COMPRESSION` set the Postgres worker pool and TOAST compression.
* Rollback copies of the routing graph, the MOTIS dataset and the basemap are deleted after `GRAPHHOPPER_PREV_KEEP_DAYS` (7), `MOTIS_PREV_KEEP_DAYS` (2) and `BASEMAP_PREV_KEEP_DAYS` (2) days, while the live copy is serving. `--expire-prev` on each rebuild script runs the check alone.
* `scripts/deploy.sh` removes barrelman images built over 14 days ago after a successful deploy, keeping the ones `rollback.sh` restores. `--prune-days` changes or disables it.
* Transit tiles under `/tiles/portolan` carry an `ETag` and answer `If-None-Match` with `304`.

## [0.10.69] - 2026-12-02

### Added

* The `fixtures` tile layer also carries shop, side, service, stairwell and exit doors, not only main entrances.

### Fixed

* 3D footbridges a landmark model draws no longer poke their own deck end and railings up through the model's landing on the shore.
* A detail tile's piece of a 3D bridge deck no longer claims to meet the ground where the tile cut it mid-span.

## [0.10.68] - 2026-11-30

### Changed

* A fountain standing in any mapped body of water, not only a tagged pond or lake, is served as a `fountain_jet`, so most fountains in ponds now draw as a plume instead of a basin.

## [0.10.67] - 2026-11-30

### Added

* Places carry open reviews from [Mangrove](https://mangrove.reviews): `/place/{osmType}/{osmId}` returns their rating, text, photos and author, and search finds a place by the words its reviews use. A schedule imports the day's changes every night and ships enabled; set `MANGROVE_DUMP_URL=off` to opt out.
* Places can store the listing they match at an external provider, such as a Google or Foursquare id, through `/place/{osmType}/{osmId}/matches`, with an optional display name for listings that can't be looked up for free. Matches survive full and partial OSM re-imports and are included in backups. Only the service credential can write them.
* The basemap names buildings that aren't otherwise a place, such as the halls of a school or college campus.
* A new `campus_labels` tile layer in the `detail` bundle names campuses, parks, hospitals, airports, shopping centres and residential communities at the middle of their grounds, with the zoom from which each reads as an area. A `campus_areas` layer carries their grounds.

### Fixed

* The nightly transit rebuild no longer fails when a feed's only realtime URLs are ones MOTIS is told not to poll. The generated config listed an empty `rt:` for that feed, and MOTIS rejected the whole config, so schedules stopped updating.
* A transit feed that lists a stop twice imports with the first entry. The University of Arizona CatTran shuttle updates again.
* A transit feed whose files mix Windows and Unix line endings keeps every trip. MARC lost a train and stopped updating.
* Transit feeds with a few broken timetable rows import instead of being skipped: rows at flex zones or undefined stops are left out, padded stop ids are trimmed, and stray quotes in names are read as text. Ten US feeds, including Owensboro, Red Rose Transit and Orleans Express, update again.
* A place named exactly what you typed now ranks above a spelling correction of that word. "dimes square" finds the restaurant Dimes on Canal St instead of only Times Square.
* Search scores every match by distance before trimming the list, so a large park or a nearby station is no longer dropped for weaker matches found first. Typing "Central Park" in Midtown suggests the park.
* A place whose alternative name is exactly what you typed ranks like an exact name. "Penn Station" in Midtown finds the 34th Street–Penn Station subway station instead of a platform in New Jersey.
* A one-word name like "Starbucks" no longer puts far-away places that list it as an alternative name above the nearby matches.
* A cycling or bus route named after a place ranks below the place itself, so "Central Park" leads with the park.

## [0.10.66] - 2026-11-24

### Fixed

* Searching for a numbered line with its mode, like "4 train" or "7 line", returns the line first. Because the query starts with a digit, it was treated as an address, and street addresses such as "4 Trainor Place" pushed the line out of the results.

## [0.10.65] - 2026-11-24

### Fixed

* Bikeways on bridges drawn as 3D models, like the Manhattan and Williamsburg bridges and the George Washington Bridge's North Walk, are painted green over the model, as the Brooklyn Bridge's bike lane already was. Rebuild the bridge decks after upgrading.
* A two-way bike lane on a one-way street, like Plaza Street East at Grand Army Plaza, shows bike symbols facing both ways, each in its own half, and a contraflow lane's symbols face its riders. Rebuild road markings after upgrading.

## [0.10.64] - 2026-11-24

### Fixed

* A walkway pinned to measured heights follows them between its pins instead of bulging metres above them, as the Williamsburg Bridge's paths did where a clearance over the roadway beside them was assumed too large. Rebuild the bridge decks after upgrading.
* Cycling routes keep to a bike track's line through junctions. They no longer swerve across the avenue at sharrowed mixing zones, such as 6th Avenue's in Manhattan, or jog sideways where the number of lanes changes.

## [0.10.63] - 2026-11-23

### Fixed

* A portolan sync no longer stops partway through re-importing corrected feeds. A feed with no fixed-route service (a flex-only paratransit feed, for one) is skipped as the GTFS importer skips it, and any other failed import keeps that feed's previous zip and rows. The run carries on and rebuilds MOTIS, then reports the failures. Until now one such feed ended the run before MOTIS was rebuilt, so corrected schedules never reached riders.
* **Portolan Check for Updates** takes **Parallel feed builds**, and its seeded schedule uses 2. A first check on a workspace with no recorded upstream versions rebuilds every feed.
* A portolan feed whose GTFS zip goes missing from the workspace no longer drops off the map without a word. **Portolan Check for Updates** downloads any missing zip, and fails when a hand-placed feed has none. It now ships as a seeded daily schedule; turn it on under Schedules. Needs portolan 0.5.4 or later.
* Streets on a lid over a sunken motorway, like Atlanta's Memorial Drive over the Downtown Connector, lie on the lid instead of standing up to 6 m above it, and roads crossing at a junction there meet at one height. Ramps and parking aisles on such a lid cover their own lanes, not the whole bridge. Rebuild the bridge decks after upgrading.
* A short bridge over a cut carries on level to the top of each bank and meets the street there, instead of dipping toward the bottom of the cut or stopping short of the bank. A road's mapped sidewalks join its deck rather than standing apart as separate slabs. Rebuild the bridge decks after upgrading.
* Walkways on bridges drawn as 3D models, like the Brooklyn, Williamsburg and Golden Gate bridges, are left to the model or meet it, instead of a second walkway standing metres above or below it. Rebuild the bridge decks after upgrading.

## [0.10.62] - 2026-11-23

### Changed

* With `NODE_ENV=production`, the API refuses to start while `BARRELMAN_API_KEY` or `BARRELMAN_DB_PASSWORD` is still the published placeholder. See troubleshooting for changing the database password in place.
* Routing, isochrone, transit and map-matching requests answer an engine failure with a generic 502 and a request id instead of the engine's own error text. Errors from a rejected request (4xx) still pass through.
* `POST /search` refuses a route corridor longer than 5000 points.

## [0.10.61] - 2026-11-23

### Added

* Walking routes cross plazas and other pedestrian areas directly, curving smoothly around fountains, buildings and walls without leaving the area, instead of following its outline. ETAs follow the curve. Rebuild GraphHopper after upgrading.

## [0.10.60] - 2026-11-22

### Fixed

* Realtime no longer drops trains an agency runs on a trip its timetable only has for another day, as when a night reroute uses next week's trips. They are added with their live times.
* A train running early, or matched to a later schedule, no longer shows a departure from stops it has already passed.

## [0.10.59] - 2026-11-21

### Fixed

* The Mike O'Callaghan–Pat Tillman Memorial Bridge's deck rises to its true crest, 269.6 m over the Colorado River, instead of running straight between its ends up to 2.5 m low. After upgrading, run Build Bridge Decks over the canyon (`--bbox -114.746,36.010,-114.736,36.016`).

* Transit plans no longer send riders through an entrance that only reaches the other direction's platform. Entrances signed for a direction ("A,C trains to Manhattan", "Uptown", "Inbound only", "Richtung …") are matched against the ride. Where an agency's GTFS pathways leave an entrance unconnected to a platform, station paths no longer guess a route between them. Rebuild station paths after upgrading.

### Changed

* Basemap POIs rank by importance, so a city's best-known hospital, park or museum keeps its label over a minor neighbour. Each POI carries an `importance` score from 0 to 100. Rebuild the basemap after upgrading.

## [0.10.58] - 2026-11-21

### Fixed

* One agency's realtime server hanging no longer holds back every feed's live updates for 30 seconds: MOTIS gives each URL 15 s (`MOTIS_RT_HTTP_TIMEOUT`). Regenerate the MOTIS config after upgrading.

## [0.10.57] - 2026-11-20

### Fixed

* The OSM update rebuilds the states used by `/route` again, instead of failing on every run because the SQL file wasn't found.
* A GraphHopper rebuild without memory for its full heap is skipped and routing keeps serving, instead of stalling for hours with routing down. A build whose log stops moving for 3 hours is stopped.

## [0.10.56] - 2026-11-20

### Added

* Indigenous lands — reserves, Inuit Owned Lands and other tribal and settlement lands — are served as map tiles, each parcel labelled in its Indigenous-language name where one is tagged. Restart Martin after upgrading so it picks up the new sources.

### Fixed

* Service alerts reach transit routing from feeds that name a route the way MOTIS rejects, such as NYC Bus Time's, instead of the whole feed being dropped each poll.
* MOTIS stops polling other systems' realtime that an operator lists for every one of its systems, such as BC Transit's 32, which slowed its update cycle. Run **Measure Realtime Matching**, then regenerate the MOTIS config, after upgrading.

## [0.10.55] - 2026-11-20

### Fixed

* An OSM update that stops after applying its diffs no longer loses the rest of its work: a failed view refresh no longer aborts the run, and the next run finishes the refreshes, bridge decks and rebuilds it still owed instead of finding nothing new and skipping them.
* The console's job history loads again: the list no longer carries every stage name of each past run (one nightly update had kept 236,893), and a list that fails to load says why instead of showing no jobs.

## [0.10.54] - 2026-11-19

### Fixed

* Tiles and searches no longer stall for seconds every time MOTIS polls realtime: the relay rewrites feeds on a worker thread.
* MOTIS stops polling vehicle-position URLs it never reads, and trip-update URLs that match nothing in their feed's timetable. Run **Measure Realtime Matching**, then regenerate the MOTIS config, after upgrading.
* The throttle's penalty flush no longer fails on every tick.

## [0.10.53] - 2026-11-19

### Fixed

* Elevated tracks stand at their real height over the streets, 2 m higher than before for their girders, and a track ending at a junction meets the line it joins instead of floating above it: NYC's els now land within a metre or two of lidar. Rebuild the bridge decks after upgrading.


## [0.10.52] - 2026-11-19

### Fixed

* Elevated subway lines run just over their streets wherever they are rebuilt, not only in small areas: a line crossing another partway along no longer rides a long ramp up to it. Rebuild the bridge decks after upgrading.

## [0.10.51] - 2026-11-19

### Added

### Changed

* Sign-in and account deletion emails include autofill metadata to help compatible mail apps recognize your verification code.

### Fixed

* Unmarked parallel parking lanes show T marks off their traffic edge, rather than loose ticks that looked like stray lane dashes. Rebuild the road markings to redraw them.
* The lower level of a double-deck road is drawn at its own height, not the upper deck's. Lidar takes the upper deck for ground, so a road under a higher road or deck now takes the heights tagged `ele` on its nodes, even below the terrain, and its road bed levels the ground down to them. Covered stretches are carried straight between the road either side instead of dipping into the terrain under their cover. Rebuild the bridge decks, then the road beds, after upgrading.
* A short bridge between embankment stretches stays on its embankment instead of dropping onto a deck alongside it, and starts at the road it lands on rather than in the hollow the terrain blurs its end into.
* A cell's road beds now drop those of ways that have since become bridges or tunnels.
* A suspension bridge's lower decks hang a deck's depth apart below its top roadway, and heights tagged over water are measured from sea level, so the Manhattan, Williamsburg and Verrazzano decks meet their towers.
* Roads and paths under construction get bridge decks, as the map already draws them: the George Washington Bridge's South Walk no longer lies on the river.
* Subway tracks crossing a bridge take the bridge's height, and elevated subway lines run just over the streets they follow instead of on one long ramp between their ends. Rebuild the bridge decks after upgrading.
* Trip plans consider every stop within walking distance, not just the four nearest stations, so a bus at the corner shows up next to a subway a few blocks away. Plans are also two to three times faster.

## [0.10.50] - 2026-11-13

### Added

* **Road beds.** Motorways, trunk and primary roads whose carriageway the terrain does not hold level (an embankment's or cutting's walls blurred into slopes) are recorded in a new `road_beds` table, served with the tunnel cuts, so a map can level the ground under them and their lanes stop leaning and wobbling. Run "Build Road Beds" after upgrading.

### Fixed

* A covered road's deck stands at the heights OSM tags on its nodes even where the terrain takes its roof for ground, as on the levels of Brooklyn's Triple Cantilever, and its deck is marked roofed so the map can carve that roof away. Rebuild the bridge decks after upgrading.
* A road passing under a bridge no longer has its lane paint drawn on the bridge's deck. Paint goes on a deck only where its road runs along it or the deck is its road's own, and a road tagged `covered=yes` stays on the ground whatever its `layer` (the Brooklyn-Queens Expressway under the Brooklyn Bridge's approach). Road markings keep the way they were painted for; rebuild the road markings, then the bridge decks, for existing paint to take it.

## [0.10.49] - 2026-11-13

### Fixed

* Departure boards and trip plans leave out timetable runs the agency says aren't running: a run that should have left over 5 minutes ago and is missing from the agency's live feed, on a route where the feed reports most running trips.

## [0.10.48] - 2026-11-13

### Fixed

* A departure the agency is predicting now shows as live even when MOTIS failed to attach the update, using the agency's time for that trip. Orlando's LYNX boards showed every bus at its timetable time this way.

## [0.10.47] - 2026-11-13

### Fixed

* Trains a service change takes off a line no longer show as departing. When the agency reroutes a route onto trains the timetable doesn't have (the 4 ending at Grand Central for night work), the timetable's runs it stops reporting are now cancelled instead of shown at their scheduled times.

## [0.10.46] - 2026-11-13

### Fixed

* Departure boards and trip plans show live times to the second, from the agency's own latest prediction. MOTIS keeps whole minutes, rounded down, and lags a poll behind, so live times often read one to two minutes early.

## [0.10.45] - 2026-11-13

### Fixed

* A GTFS import no longer stops relaying a feed's realtime because it was measured while service was thin. Imports run around 2 AM, when Pittsburgh, Atlanta and Charlotte publish too few updates to judge, and losing the relay left most of their buses on timetable times all day.

## [0.10.44] - 2026-11-13

### Fixed

* Nightly MOTIS rebuilds no longer discard every new timetable. The check that loads the new dataset asked MOTIS for every stop in the world, which it refuses, so MOTIS kept serving an old timetable. Feeds whose trip ids change daily, like the NYC subway's, then lost all realtime.

## [0.10.43] - 2026-11-12

### Added

- Bike suitability. Every rideable way is scored 0–100 from its tags (traffic
  stress, bike facility, surface, incline and more) and served with the
  existing cycling ways as one `cycling_tiles` Martin source, z9–16. Deploying
  needs that source in `martin-config.yaml`; Martin reads it at startup.
- `POST /route` with `profile: "bike"` accepts `bike_suitability: { weight }`,
  from 0 (fastest) to 1 (safest), and steers the route away from the most
  stressful streets in its corridor.

### Changed

- The console now works on a phone. Below tablet width the sidebar folds into
  a drawer behind a menu button, pages use tighter margins, wide tables scroll
  sideways instead of overflowing, and dialogs fit the screen and scroll when
  they are taller than it. Form fields no longer make iOS zoom in on focus.
- Transit plans start from a wider spread of nearby routes. One line can no
  longer take every access-station slot, so a bus stop next to a streetcar line
  is considered. Plans that ride one stop only to walk back to another line now
  walk there directly, and an itinerary beaten on every count by another is
  dropped.
- MOTIS no longer builds or holds its address geocoder, which Barrelman never
  used, and `MOTIS_THREADS` optionally caps its request threads. Both lower its
  peak memory; they take effect at the next MOTIS import.

### Fixed

- GraphHopper's healthcheck no longer leaves zombie processes behind.

## [0.10.42] - 2026-11-12

### Fixed

* Console dialogs that are taller than the window now scroll instead of running off the bottom of the screen. Before, the end of a long script form like OSM Update, including its Run button, could not be reached.

## [0.10.41] - 2026-11-10

### Fixed

* Realtime that MOTIS used to drop now reaches it. A new `/gtfs-rt` relay matches trip updates to their scheduled runs by stops and times, dates the ones without a start date (51 of 111 live US feeds, which MOTIS read as tomorrow's runs every evening), adds unscheduled trains and cancels silent ones. It also fetches feeds that redirect, that serve half-written files, or that refuse the server's network (through `RT_EGRESS_PROXY`). The import decides per URL which need it. MOTIS's open-file limit is raised so polls stop failing, and the nightly GTFS check moves to 05:45 UTC.
* GTFS imports now find agencies whose region lists only a keyed aggregate (BART, Caltrain, VTA, AC Transit), unpack `archive.zip#inner.zip` feeds (SEPTA), read stray quote marks as text, trim feeds that pad every field so MOTIS stops dropping them (Metra), drop trips a sibling feed already runs (RTD's flex feed repeated every Denver trip), and keep corrected realtime URLs while dropping ones that are gone or stale. `--feed-ids` imports just the named feeds.

## [0.10.40] - 2026-11-10

### Added

* **Bridge decks stand at the heights OSM tags on their nodes.** An `ele` on a node of a bridge's highway or railway way (metres above sea level, the terrain's datum: NAVD88 in the US) pins its deck there exactly, and the deck runs through its pins on straight grades and parabolic vertical curves, as the road does, rather than arching low over the ground or water. Tag a few nodes of each carriageway, at the grade breaks and the crest: three on the San Diego–Coronado Bridge, which is drawn 5–20 m up over the bay today, put its whole 2.6 km within 0.3 m of the lidar roadway. A value below the ground or more than 150 m above it is left out. A seamark charting a bridge's clearance (`seamark:bridge:clearance_height`, or `_closed` for an opening bridge) now lifts the deck over it from a node or way under the bridge, not only from the `man_made=bridge` outline, and `ele` on the outline or a bridge way is a least height for its crest. Replication queues the decks of a node whose `ele` changes. Run "Build Bridge Decks" after upgrading for existing decks to take them.

## [0.10.39] - 2026-11-10

### Added

* Signed directions and entrance names. Transit legs from `/transit/intermodal-route` and `/transit/route`, and departures from `/transit/departures`, carry `directionLabel`, what the platform's signs call the direction ("Uptown & The Bronx"), beside the terminal in `headsign`. Station entrances from `/transit/nearest-entrance` and `/transit/station` carry `cornerLabel` ("Broadway & West 28th Street · NW corner"), derived from the streets of the nearest intersection, and `entryAllowed`/`exitAllowed`. `nearest-entrance` takes `purpose=enter|exit` to skip entrances that only let you out or only let you in, and the new `GET /transit/entrances` lists every candidate. Labels come from OSM (`destination` on platforms tied by `gtfs:stop_id`, `entrance=exit|entry`), enriched for the NYC subway by the MTA's Subway Stations and Entrances open data. They are stored in the new `stop_direction_labels`, `agency_entrances` and `entrance_labels` tables, created at startup and rebuilt by the new **Refresh Station Labels** task, which OSM Update, the full import and every feed import run. Run it once after upgrading.
* Walking paths inside stations. Every import builds a level-aware walking graph of each rail station complex from OSM and stores a time for every platform-to-platform and platform-to-entrance pair, served by the new `GET /transit/stations/{id}/paths`. Each time carries its `source` (`graph`, `bridged` for a gap of up to 30 m in the map, `agency` from a feed's `pathways.txt`, or `estimated` from platform geometry), a `confidence` and `uncertaintyS`; `graph` and `bridged` paths also carry a line with per-vertex levels, compact steps and the best place to stand on the platform. `transfers.txt` takes these times over an agency's flat minimum (the MTA's 180 s) but never over a forbidden transfer; against a time the agency set for that pair, only a walked (`graph` or `bridged`) path wins. The GraphHopper walk stays where no station path applies. Built into new `station_complexes`, `station_platforms` and `station_paths` tables by the new **Build Station Paths** task, which OSM Update and the full import run; run it once after upgrading, before the next GTFS import. Costs and fitted constants are in `config/station-paths.json`.
* Station guidance on transit plans. Train legs from `/transit/intermodal-route` carry `transfer`, the kind of change from the previous train (`same_platform`, `in_station`, `in_system_passage` or `out_of_system`) with whether it `surfaces` and, out of system, whether re-entry is free; `entrance` and `exit`, the entrance or exit that makes street walk plus station path shortest, with its name and corner label, also for a train boarded after a bus; and `boardingPosition`, front, middle or back of the train for the exit or transfer at the alighting station. Walks on the mapped station come with a drawn line, a level per vertex and written steps ("Take the stairs down to the mezzanine", "Exit at Broadway & West 28th Street · NW corner"); estimated walks carry only their two ends. Out-of-system transfers count 20 s for the fare gates in the plan.
* Account holders can delete their own account from **Delete account** on the console's account page, or with `DELETE /account`. They type their email back and confirm with a passkey or a code emailed for the purpose (`POST /account/delete/request`); a session alone is refused. The deletion goes through the same path as an administrator's: outstanding overage is reported and the Polar subscription revoked first, a Polar failure keeps the account and answers 502, and the only administrator is refused with 409. Every session ends and the cookie is cleared. Deleting an account now also erases its rows in `accounts_request_metrics`, which has no foreign key and was previously left to age out.
* `GET /account/export` and an **Export data** button download a JSON file of everything held about the signed-in account: profile, terms, billing state, linked identities, passkeys, API keys, sessions, usage, a 90-day request summary, the credit ledger, the moderation log and abuse signals. Key hashes, passkey keys and session ids are never included. Limited to once a minute per account. Retention periods for each kind of account data are listed under [Accounts → Your data](https://docs.barrelman.dev/usage/accounts#your-data).
* A TypeScript SDK, `@barrelman/sdk`, in `sdk/typescript`. It wraps search, autocomplete, forward and reverse geocoding, places, routing, isochrones, map matching, transit routes, stops and departures, and builds style and TileJSON URLs for MapLibre. Request types are generated from the OpenAPI spec with `bun run generate`, errors arrive as a `BarrelmanError` with the status, `code`, request id and `Retry-After`, and retries on 429 and 5xx can be turned on. It uses only `fetch`, so it runs in browsers, Node 18 or later, Bun and Deno. It is not on npm yet. CI checks that the generated types match `docs/openapi.json`.
* Operator alerts. Set `ALERT_WEBHOOK_URL` and Barrelman POSTs an alert when a scheduled job fails and when that schedule next succeeds, when Postgres, GraphHopper, Martin or MOTIS fails three health checks in a row (`ALERT_DEPENDENCY_CYCLES`) and when it comes back, and when a data volume, the Postgres one included, passes `ALERT_DISK_PERCENT` (default 90). `barrelman-ops` now mounts the database volume read-only for that check. `ALERT_WEBHOOK_FORMAT` chooses `ntfy`, `slack` or `json`, so an ntfy topic URL is enough to get alerts on a phone. Set the variables on both `barrelman` and `barrelman-ops`. See [monitoring and alerts](https://docs.barrelman.dev/self-hosting/operations#monitoring-and-alerts).
* Optional error tracking. With `SENTRY_DSN` set, the API and the ops worker report unhandled errors and 5xx responses to Sentry or a compatible service, tagged with the release and `SENTRY_ENVIRONMENT`. Request bodies, headers, cookies, query strings, API keys and email addresses are stripped first. Without a DSN the SDK is never loaded.
* `POST /billing/change-plan` moves an existing subscription onto another plan with Polar's proration: upgrades are invoiced at once, downgrades credited to the next invoice. With no subscription yet it returns a checkout link. The console's plan buttons use it and ask for confirmation first. A plan checkout for an account that already has a subscription is refused with 409.
* `GET /billing/status` reports the subscription's status, whether it is cancelled at the period end, and the period end date. The console shows "Cancels on" with the date, and a banner linking to the billing portal while a payment is past due.
* Webhook deliveries are deduplicated by their `webhook-id` in a new `accounts_billing_webhook_events` table, created at startup and pruned after 30 days by the account sweep. The account table gains `subscription_*` columns, also added at startup.
* `order.refunded` is handled. A refunded credit pack takes its credits back with a negative ledger entry in proportion to the amount refunded; a refunded subscription payment re-reads the subscription and returns the account to free if Polar revoked it. Subscribe the webhook to `order.refunded`, `subscription.created`, `subscription.uncanceled` and `subscription.past_due` (see `docs/polar-setup.md`), and give the Polar token `customers:write` and `subscriptions:write`.
* Automated backups of everything an import cannot rebuild: accounts, sessions, passkeys, API keys, usage, the credit ledger, moderation history, schedules, job history, regions and landmark state. **Back Up Database** in the console (`scripts/backup-db.sh`) writes a verified `pg_dump` to `/data/backups`, copies it to any S3-compatible bucket (AWS, Hetzner Object Storage, Cloudflare R2, Backblaze B2) when `BACKUP_S3_BUCKET` is set, and prunes old copies after 7 days locally and 30 remotely. Fresh installs get a disabled nightly schedule at 02:15; existing instances can add one under Schedules. **Restore Drill** (`scripts/restore-db.sh`) restores a backup into a scratch database and prints row counts, and the same script restores over the live tables from the shell with a confirmation variable. See Operations → Backups.
* **Reconcile Billing** task in the console, with a seeded daily schedule that ships disabled. It re-reads the subscription of every account linked to Polar, corrects the plan and billing period, and logs any account whose Polar meter shows a different overage quantity from what barrelman has reported this cycle. It does nothing unless billing is enabled.
* Each GTFS feed's licence is recorded from Transitland: SPDX id or licence URL, the yes/no/unknown answers for commercial use, redistribution, derived products and use without attribution, and the attribution text the agency asks for. The import records it as it discovers feeds, and `gtfs-watch --record` refreshes it. Run the new **Refresh Feed Licences** task once after upgrading to fill it in for feeds already imported; it needs `TRANSITLAND_API_KEY`, which Compose now also passes to the API.
* Transit responses credit the feeds they draw on in an `attribution` list of `{ feedId, agency, text, url }`: beside the itineraries of `/transit/route` and `/transit/intermodal-route`, on each board of `/transit/departures`, and on `/transit/route-detail`. `/transit/stops` and `/transit/routes` stay bare arrays; their rows' `feedId`s resolve through the new `GET /transit/attribution?feedIds=…`.
* `GTFS_LICENCE_POLICY=commercial` withholds feeds whose licence explicitly forbids commercial use or redistribution. The import skips them and removes their stops, routes and zip, `motis/config.yml` leaves them out, and transit responses drop them at once. A feed with no licence on record, or with `unknown` answers, is still served. The default, `off`, only records licences. Set it in `.env`; both the API and `barrelman-ops` read it.
* GBFS systems keep the licence and attribution fields of `system_information` (GBFS v2.3+) when they publish them, and return them as `license` in `/gbfs/systems` and the `systems` list of `/gbfs/nearby-stations`. Re-run the GBFS systems import to pick them up.
* The console's Data view lists each feed's licence with its commercial and redistribution answers, and counts the feeds that forbid commercial use.
* Authentication, credit and rate-limit refusals carry a stable `code` beside the `error` message: `missing_key`, `invalid_key`, `insufficient_credits`, `overage_limit_reached`, `account_suspended`, `scope_denied`, `origin_denied`, `rate_limited` and `too_many_failures`. Branch on `code`; the message wording may change.
* `BARRELMAN_ADMIN_REQUIRE_PASSKEY=true` lets an admin-role session reach `/admin/*` only if it was signed in with a passkey. Admin-scoped API keys are unaffected, and such a session can't put the `admin` scope on a key either. An administrator without a passkey sees a notice in the console pointing them to their account page, which stays reachable. It is off by default, and it waits, with a warning at startup, until at least one administrator has a passkey, so it can't lock everyone out. Sessions now record how they were signed in (`accounts_sessions.auth_method`, added at startup); sessions from before the upgrade count as not-passkey. See [hardening admin access](https://docs.barrelman.dev/self-hosting/configuration#hardening-admin-access).
* `BARRELMAN_ADMIN_ALLOWED_IPS` restricts `/admin/*` to a comma-separated list of IPv4 and IPv6 CIDRs, for every admin credential. Unset allows any address. It reads the client address the same way the rate limits do, so `BARRELMAN_TRUSTED_PROXY_HOPS` must be right.
* `scripts/deploy.sh <host> <version>` deploys a release to a host that pins barrelman's images, from your own machine over ssh. It takes a lock on the host, refuses while an ops job runs, backs up and edits the compose file that pins the images, pulls, recreates only the chosen services, waits for `/health`, logs to `/opt/barrelman/deploy.log`, and rolls back on failure. `scripts/rollback.sh <host>` returns to the refs before the last deploy. See [Operations → Deploying a version from your machine](https://docs.barrelman.dev/self-hosting/operations#deploying-a-version-from-your-machine).
* **TileJSON and a basemap style for MapLibre.** `GET /tiles/<source>.json` returns TileJSON 3.0.0 for any source, bundle or comma-joined composite, with its zoom range, bounds and `vector_layers` from Martin, tile URLs on this API, and the `attribution` that source owes (OpenStreetMap everywhere, OpenMapTiles on the basemap, Mapterhorn on elevation-derived layers and the `detail` bundle). `GET /styles/basemap.json` and `/styles/basemap-dark.json` are MapLibre styles based on the OpenMapTiles OSM Bright and Dark Matter styles (BSD-3-Clause code, CC-BY 4.0 design), so `style: 'https://api.barrelman.dev/styles/basemap.json?api_key=…'` draws a map with its credits shown. A key passed as `?api_key=` is carried into the source and tile URLs; a Bearer key never is. Both need a `tiles` key and cost no credits. URLs are built from `BARRELMAN_SERVER_ORIGIN`, so set it on any instance that serves maps beyond localhost.
* **Glyphs and sprites are served by Barrelman.** `GET /fonts/{fontstack}/{range}.pbf` serves Noto Sans Regular, Bold and Italic (SIL OFL 1.1, from the OpenMapTiles fonts v2.0 release) for the ranges 0-255 through 8192-8447, which covers Latin, Greek, Cyrillic, Arabic, Hebrew, the Indic scripts and general punctuation among others. Other ranges, CJK included, answer an empty glyph set, so those labels are left out and the map still draws. `GET /sprites/osm-bright` and `/sprites/dark-matter` (`.json`, `.png`, `@2x`) serve the two styles' icon sheets. Both styles now point at these on `BARRELMAN_SERVER_ORIGIN` instead of demotiles.maplibre.org and openmaptiles.github.io. Fonts and sprites take no key, cost no credits and are limited per address, since MapLibre requests them without a key. The files live in `assets/` (about 7 MB) and are baked into the image; the dev Compose file mounts it, so recreate the `barrelman` container after pulling.
* **Brand logos are served by Barrelman, with their licence.** `logoUrl` on `/brands` and `/brands/{key}` now points at `GET /brand-logos/{qid}` on this API instead of hotlinking Wikimedia Commons. The first request fetches the file from Commons and stores it in the new `brand_logo_files` table; later ones are answered from there with a month's cache and an ETag. SVGs are passed through as SVG with `Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'` and `nosniff`. The route takes no key and costs no credits, since the brand lookup that handed out the URL was already charged and an `<img>` cannot send a key. Brands also carry `logoLicense` (licence name and URL, whether credit is required, public domain, trademark, Commons file page) and `logoAttribution`, a credit line to show when the licence asks for one. New logos get their licence when resolved; run **Backfill Brand Logo Licences** once after upgrading for logos resolved before. Requests to Wikimedia now send a `Barrelman/<version>` User-Agent with contact links.

### Changed

* **GraphHopper and MOTIS rebuilds are staged, checked and reversible.** `rebuild-graphhopper.sh` builds the new graph into `graph-cache.next` with a one-off container from the image and mounts the server runs, and `rebuild-motis.sh` builds into `data.next`. Each checks the result before it replaces anything: the import's exit status, the graph files and every profile's landmarks (GraphHopper), `tt.bin` and a trip count from the import's own report (MOTIS). Optionally a trial server loads the new dataset and answers a request. Only then does the script swap directories and restart the server. The replaced dataset is kept as `graph-cache.prev` or `data.prev`, and `--rollback` (also in the console) swaps back. If the server does not start on the new dataset, the previous one is put back automatically. MOTIS no longer moves the live dataset aside before importing, which is how a run of failed nightly rebuilds once left no good timetable at all.
* By default both scripts still stop their server for the build, so routing or transit is down for it as before: two copies of an engine in memory at once has OOM-killed production MOTIS. Set `GRAPHHOPPER_BUILD_ALONGSIDE` or `MOTIS_BUILD_ALONGSIDE` to `true` to keep the server up through the build, so it is down only for the restart, or to `auto` to do so only when the memory is there (the build heap plus 4 GB for GraphHopper, 12 GB for MOTIS); otherwise `auto` stops the server and logs why. `--stop-server` forces the stop. Unless `GRAPHHOPPER_BUILD_JAVA_OPTS` is set, the build heap is the serving `GRAPHHOPPER_JAVA_OPTS` cut to the memory available less 1 GB. The build and import containers run under fixed names, and a rebuild refuses to start while an orphaned one is still running.
* A rebuild needs free space of about 1.2 times the current graph or timetable on its volume and refuses to start without it, saying how much it needs. It deletes `.prev` to make room only when that is enough and the live dataset is serving. Keeping `.prev` costs another full dataset, 29 GB for a United States graph; delete it by hand on a small disk. The trial servers are controlled by `GRAPHHOPPER_VERIFY_ROUTE` (with `GRAPHHOPPER_VERIFY_MIN_RAM_GB`, default 48) and `MOTIS_VERIFY_SERVER`; both default to `auto`. See [rebuilding the routing engines](https://docs.barrelman.dev/self-hosting/operations#rebuilding-the-routing-engines).
* `rebuild-graphhopper.sh` now waits for the build, so **Rebuild GraphHopper** runs for as long as the graph import takes. `run-import.sh` and `update-osm.sh` wait for it too and exit non-zero if it failed, leaving the previous graph in place. Recreate `barrelman-ops` to pick up the new scripts.
* **Script parameters are validated before a job is queued.** Each value has to match its parameter's type: an option from the list, a whole number, a region key, a relative path, a bounding box, and so on. A value starting with `-` is refused unless the parameter allows it. A positional parameter is passed as one argument instead of being split on spaces, except the feed lists, where each feed is its own argument and is checked on its own. A bad value gets a `400` naming the field, a schedule with one is refused when saved, and a queued job with one fails without running.
* **The penalty box survives restarts and is shared between replicas.** A caller boxed for a stream of rejected requests stays boxed through a deploy, and a box set on one API replica reaches the others within about 15 seconds. Penalties are written to a new `accounts_throttle_penalties` table, created at startup, keyed by a hash of the account and address rather than the address itself, and pruned once they expire. Checks still run from memory. The table is ephemeral and is not backed up. The per-minute limits and concurrency caps remain per replica; Abuse controls explains what that means with several replicas.
* Revoking an API key, changing its scopes, origins or rate-limit exemption, suspending or deleting an account, and changing a plan or credit balance now take effect on every API replica at once rather than after their caches expire (up to a minute for keys). Each replica listens on the Postgres channel `barrelman_cache`. A connection pooler in transaction mode does not carry `LISTEN`, so `DATABASE_URL` should point at Postgres directly or at a session-mode pool.
* Sign-in, session checks, API-key lookup, credit spending and usage metering now run on their own small connection pool, so a burst of slow searches can no longer hold up authentication or metering. The main pool grows from postgres-js's default of 10 to 20 connections. Both are configurable (`DB_POOL_MAX`, `DB_ACCOUNTS_POOL_MAX`); with the defaults, the API, `barrelman-ops`, a running import script and Martin together stay under Postgres's 100 connections.
* **Pricing follows the work a request asks for.** A bundled or comma-joined tile costs 1 credit per source it reads (`detail` is 18 sources, so 18 credits), the same as fetching each source alone. `/isochrone` costs 40 credits per contour, so `durations=300,600,900` is 120. `POST /match` costs 12 credits per started hundred points. `/isochrone/modes` is now free. `X-Barrelman-Credits-Charged` reports the amount on every response. Callers on a metered plan who use bundles or multi-contour isochrones will see higher charges.
* **The `/graphhopper` proxy forwards `route`, `info` and `health` only.** Other sub-paths, including `/graphhopper/isochrone`, `/spt`, `/matrix` and `/match`, answer `404`. Use `GET /isochrone` and `POST /match`, which apply their own limits and pricing.
* **`POST /transit/discover-rt-urls` moved to `POST /admin/transit/discover-rt-urls`** and now needs an administrator. It spends the operator's `TRANSITLAND_API_KEY` and writes to `gtfs_feeds`, which a `transit`-scoped key should not be able to do. The "Backfill GTFS-RT URLs" script in the console does the same job.
* Size parameters are capped: `limit` at 200 rows (50 for `/brands` and `/geocode/reverse`), `offset` at 10,000, nearby `radius` at 10 km (`/transit/*`, `/gbfs/*`, `/geocode/reverse`), `/search` `radius` at 500 km and `buffer` at 50 km, departures `n` at 1,000 and `windowMinutes` at a day, and comma-separated id lists at 500 entries. A larger value is clamped to the cap rather than refused.
* Every response carries an `X-Request-Id` header. A well-formed incoming `X-Request-Id` is kept. A server error now answers `{ "error": "<generic message>", "requestId": "…" }` and logs the underlying error with that id; the `detail` field that used to carry the exception text is gone. Validation and other 4xx messages are unchanged.
* A request to a key-guarded or admin route that fails validation and carries no valid credential gets the `401` the guard would have given, rather than a `422` describing the expected schema.
* **The API's port 5001 now publishes on `127.0.0.1` by default** (`BARRELMAN_API_BIND_ADDR`), like the other services. A reverse proxy in the Compose network or on the host keeps working unchanged. An instance reached directly on `:5001` from another machine, with no proxy in front, needs `BARRELMAN_API_BIND_ADDR=0.0.0.0` in `.env` before upgrading.
* Session and sign-in cookies carry `Secure` whenever `BARRELMAN_SERVER_ORIGIN` or `BARRELMAN_CONSOLE_ORIGIN` is `https://`, not only under `NODE_ENV=production`.
* Client addresses are hashed with HMAC-SHA256 under a secret before they are stored, in place of a plain SHA-256. The key is `BARRELMAN_IP_HASH_SECRET`, or derived from `BARRELMAN_API_KEY` when that is unset, so no configuration is required. Hashes stored before the upgrade no longer match: each address's daily sign-up count starts again from zero, and the multi-account check stops linking new sign-ups to addresses recorded before the upgrade.
* `POST /auth/verify-code` checks the code before it reports a suspended account. A wrong code now gets the same `401` for an unknown, active or suspended account; the suspension reason is shown only after a correct code.
* `graphhopper-config.yml` sets `routing.max_visited_nodes` to 5,000,000, so one route search can no longer run unbounded. Restart `barrelman-graphhopper` to apply it; no graph rebuild is needed. A route that hits the cap fails with "maximum nodes exceeded".
* **Third-party images are pinned by digest.** Martin 1.16.1, MOTIS 2.11.4, the June 2026 GraphHopper 12.0 snapshot, Kokoro v0.9.0 and the Pelias images no longer move on `docker compose pull` or under Watchtower. MOTIS 2.11.4 is today's `:latest`; if your timetable was built by an older version, run `scripts/rebuild-motis.sh` after the container is recreated on the pin. Moving a pin is described under "Upgrading pinned images" in the operations guide. `scripts/rebuild-motis.sh` now imports with the image the MOTIS container runs, so the timetable it writes always matches the server.
* The API, database, Martin, GraphHopper and MOTIS have Compose healthchecks, so `docker compose ps` shows whether each is serving. GraphHopper reads as unhealthy while a first graph import runs.
* The repository's `Caddyfile` holds requests for up to 30 seconds while the API restarts instead of answering 502, and sends HSTS, `nosniff`, `Referrer-Policy` and `frame-ancestors 'none'` on both hosts. The production guide's sample Caddyfile does the same.
* Dependencies upgraded for security fixes: elysia 1.4.30, drizzle-orm 0.45, axios 1.21, nodemailer 10, csv-parse 7 and @simplewebauthn/server 14. Existing passkeys keep working. The console moves to maplibre-gl 6. After pulling, rebuild with `./start.sh dev --build` on a dev stack so the new packages replace the old `node_modules` volume.
* **Empty transit plans aren't charged.** When `/transit/route` or `/transit/intermodal-route` finds no itinerary, the charge is refunded, `X-Barrelman-Credits-Charged` reads 0, and the response carries `warnings` saying no itinerary was found. On an instance whose MOTIS was built without a street graph (timetable-only, which a US-sized street network forces), a bike, car, park-and-ride or rental plan can never answer, and the warning says that access beyond walking isn't available there. The API reads the build mode from `/gtfs-data/config.yml`. The request still counts in usage, at zero credits.

### Fixed

* Transit plans no longer leave the station and pay again to change trains when the in-system transfer gets you there just as fast. When a plan changes trains by walking between two rail stations, and the same two trains also meet at a transfer the agency lists, the plan is moved onto that transfer: same trains, same arrival, no second fare. In New York the G now meets the 7 at Court Sq, not by walking from 21 St to Hunters Point Av. A walk between stations that stays in the plan counts as a second fare, ten minutes, when ranking plans, unless the feed's fares make the change free. Free out-of-system transfers the agency lists keep the agency's time. Plans arriving together prefer changing inside the gates, then less walking.

* A transfer's walk leg in `/transit/intermodal-route` lasts as long as the walk. It used to include the planner's per-interchange margin (3 minutes by default), so a 90-second platform change read as a 5-minute walk; the margin now shows as waiting.

* A successful request now clears the penalty-box strikes of the signed-in caller who made it. It used to clear a key the strikes were never recorded under, so they only decayed after ten minutes, and a client that failed now and then between successes could still end up boxed.
* Metered overage reaches the Polar customer. Checkout now sets our user id as the customer's external id, which overage events are keyed on, and a sync or subscription webhook sets it on existing customers that have none. Overage reported before this release matched no customer and was not billed.
* Cancelling a subscription keeps the plan until the end of the period already paid for. `subscription.canceled` used to drop the account to free the moment the customer scheduled the cancellation. The plan now ends on `subscription.revoked`, and only when the revoked subscription is the one behind the current plan.
* The plan follows the subscription's status instead of being re-applied on every `subscription.updated`. Webhooks that arrive late or out of order are ignored once a newer state is stored, and a revoked subscription stays revoked, so a delayed update can no longer restore a paid plan.
* A failed renewal payment keeps the paid plan while Polar retries it, and the customer gets one email when the payment first fails. The account moves to free if the subscription is revoked.
* Upgrading or downgrading no longer opens a second subscription billed alongside the first.
* Deleting an account reports its outstanding overage and revokes its Polar subscription first. If Polar cannot be reached the deletion is refused with a 502 and the account is kept, so no subscription is left charging a deleted account.
* Credit packs and operator grants are now used up. Usage is counted per cycle while the ledger is all-time, so a pack used to come back in full at the start of every month. When a cycle closes, the pack credit it consumed is now written to the credit history as a negative entry. A pack bought after a cycle closed is never applied to it, and credits already billed as overage are not also taken from a pack. Packs can still be bought on the Free plan.
* Paid plans' allowances reset on the subscription's renewal day, matching when Polar bills, instead of on the 1st. Free stays on calendar months. `GET /account/credits` adds `cycleStartedAt`, and `/account/usage` defaults to the account's own cycle. The renewal date is stored per account (`billing_period_start`); until one is recorded, an account stays on calendar months. A plan change mid-cycle splits the cycle at that day, and each part includes its plan's allowance prorated by the days it covers, so switching to a bigger plan and back cannot collect a second allowance. Usage before the change is settled and billed under the old plan, and the new plan judges only what comes after. A new subscription keeps a whole allowance, and Free is not prorated.
* Overage reporting no longer drops usage. The stretch between a cycle's last report and its end is reported after the rollover. Accounts that are suspended, or that move to Free mid-cycle, are still billed for overage they accrued. Each report carries a deterministic Polar `externalId`, a failed batch is kept and resent unchanged, and an advisory lock keeps two replicas from reporting at once.

### Documentation

* A new [Attribution](https://docs.barrelman.dev/attribution) page says what an app must credit when it shows Barrelman data: OpenStreetMap, OpenMapTiles, Mapterhorn terrain, transit agencies, 3D landmarks and brand logos. It includes a MapLibre example and explains what the ODbL asks of anyone who redistributes the data.
* [Stability and errors](https://docs.barrelman.dev/usage/stability) sets out what the API keeps stable on 0.x and how breaking changes are announced: a **Deprecated** changelog entry at least 90 days ahead, `Deprecation` and `Sunset` headers on the affected endpoint, and 30 days' email notice of pricing changes to paying accounts. It also documents the error body, the `X-Request-Id` header and the refusal codes.
* The changelog is published at [docs.barrelman.dev/changelog](https://docs.barrelman.dev/changelog), built from this file. Unreleased entries are left out.
* [Getting Started](https://docs.barrelman.dev/usage) shows the search, reverse geocoding, transit and match examples in JavaScript (`fetch`) and Python (`requests`) beside curl, and gains a Support section: email support@barrelman.dev with the `X-Request-Id` of a failed request, and check the [status page](https://barrelman.dev/status).
### Fixed

* Park-and-ride (`preTransitModes: ["CAR_PARKING"]`) drives on GraphHopper to a nearby rail or ferry station, preferring one with a `park_ride` lot, and rides from there. It no longer fails with `no connecting way` on MOTIS street graphs, or drives into the city centre for a short bus ride.

## [0.10.38] - 2026-11-03

### Added

* `POST /route/lanes` draws a driving route in its lanes and says which lanes lead on at each turn, from the ways' OSM lane tags read by the road markings' rules. Lane changes curve in before the stop line and turns follow an arc; left-hand traffic is supported. With `profile: "bike"` the line runs down the bike lane, or just inside the outer traffic lane, and separately mapped paths keep their own line. Billed as routing.
* `/route` edge segments carry `osmWayId` and `country` where the routing graph has them. `graphhopper-config.yml` now encodes `osm_way_id`; run `scripts/rebuild-graphhopper.sh` after upgrading for lane geometry.
* Walking and cycling `/route` edge segments say more for turn-by-turn guidance: crosswalk islands, push-button signals and diagonal crossings, passages through buildings, which side the bike lane is on, station entrances, levels, escalators and elevators. Run the "Build Route Context Indexes" task after upgrading for entrances, elevators and push buttons on nodes.
* **Gores are paved and hatched.** Where a ramp leaves a road, or two ramps
  part, the wedge between their carriageways is paved with white chevrons out
  to the nose, on the ground and on bridges, with no area mapped for it.

### Changed

* The basemap can be rendered to zoom 15 (`BASEMAP_MAXZOOM=15`; the default stays 14). Close-in views stop stretching zoom-14 tiles that clients lay out again for every deeper tile, so a city centre lays out about a third as much basemap per close-in view (DC: a 360–410 KB zoom-14 tile against 75–160 KB zoom-15 ones); the archive is about twice the size, and the render needs far more sort space and memory. Clients keep working against a z15 archive unchanged, and can raise their basemap maxzoom to 15 to benefit.

* `indoor_map` flights are one point per escalator or stair at its middle, with `width`, `length` and uphill `bearing`, in place of per-tread polygons and the `height` column. A `down` flight beside an `up` one climbs the same way. Stairwells and lift shafts no longer get walls.
* **Bridge decks at junctions and splits.** A deck stays inside its bridge's
  outline, so a junction carried on a bridge is no longer a slab reaching over
  the ground beside it, and a ramp stays level with the road it leaves until
  the gore's nose, which its deck paves.

### Fixed

* Basemap renders no longer run the data volume out of space. The archive from two renders ago is removed before rendering instead of after, planetiler's sort files can live on another disk (`BASEMAP_TMP_DIR`), and a failed render cleans them up. A render that fills its disk crashes planetiler with `ArrayIndexOutOfBoundsException` and leaves the basemap stale.

* Requests made with the service key (`BARRELMAN_API_KEY`) get their own per-address ceiling, `BARRELMAN_SERVICE_RPM` (default 6000/min), instead of the anonymous 120/min, which a backend fanning out one trip plan's calls hit at once.

## [0.10.37] - 2026-11-02

### Fixed

* 3D buildings no longer flicker in a checkerboard where a tall building part rises out of a shorter one drawn round its base, as the GM Building's tower does from its podium. Each part now has the footprints of overlapping parts that span at least its whole height cut out of it. The `buildings_3d` view is rebuilt on the first start after upgrading, and the 3D buildings layer is empty until that finishes, which takes hours on a country-sized import.
* Portolan syncs print the feeds that have GTFS but are on no map (needs portolan 0.5.3). Portolan 0.5.3 also stops a failed metro-area group from hiding its members. That failure took Chicago's L, Metra and South Shore Line, and transit in Boston, St. Louis, San Diego, Denver and Toronto, off the transit layer.
* Transit trips that their feed publishes without a shape no longer draw as straight lines between stops. The GTFS import lends each one the shape of a trip on the same route that runs past all of its stops; in New York that fixes about 6,000 subway trips, mostly short-turn and local runs. Run the "Fill Trip Shapes" task and rebuild MOTIS to apply it to feeds already imported.

## [0.10.36] - 2026-10-30

### Added

* `POST /route/hazards` lists the hazards along a route from OSM tags the routing graph doesn't carry: traffic lights, stop and give-way signs facing the route, tram rails and shallow tram crossings, unlit, flood-prone and sidewalk-less ways, low clearances, tolls, speed cameras, traffic calming, movable bridges and posted hazards. Run the "Build Route Hazard Indexes" task after upgrading to keep it fast. Billed as routing.
* Walking routes name the street a separately mapped sidewalk runs beside, so directions can say "Turn left onto W 3rd St" instead of "Turn left". Run Build Sidewalk Street Names, and rebuild the routing graph once, to turn it on.
* `/route` describes what a route passes for voice guidance: each crosswalk segment names the road it crosses (`crossingName`), and each path lists the roads and railways passing over it (`overpasses`), the states or provinces it runs through (`states`), and, on foot, the parks it enters (`parks`). Run the "Build Route Context Indexes" task after upgrading to turn it on.

### Changed

* Vector tiles leave `/tiles` as Martin compressed them instead of being unzipped and compressed again, which took about 10 ms of API time per dense tile. Every tile now carries an `ETag`, so a browser or CDN holding an expired tile revalidates with a `304` instead of downloading it again.
* Line heights on bridge decks and through tunnels are written when the data is built, not on each tile request: into each transit pyramid as portolan builds it, and into `bicycle_ways.elevation` by Elevate Bicycle Ways. Serving tiles costs nothing extra.

### Fixed

* Searching a park, campus or other large place by name finds it again. "central park" typed in Midtown Manhattan returned the buildings, bus stops and streets named for the park, but not the park. Typeahead looked only at the places nearest the map, and the park's centre is 2 km away. Large named areas now get a search stage of their own, built from a new index (`geo_places_large_area_cell_idx`) that the API creates in the background after upgrading. A place named exactly what was typed now also edges out one with the same words in another order ("Park Central").
* Typeahead corrects a misspelt word even when the words as typed matched something. It used to try corrections only when nothing matched at all, so "prospect prak" showed the town of Prospect and never the park, and "central parc" showed only Trump Parc. A word now counts as misspelt when a spelling one or two edits away is at least 100 times more common, which a word still being typed ("centra") never is.
* A multi-word search is no longer topped by unrelated places hundreds of miles away whose `ref` or `alt_name` matches it, like a shoe store in Virginia tagged `ref=Central Park`. Only a code-shaped query, such as an airport code, still pins its matches regardless of distance.
* Brand suggestions no longer offer a brand that only shares a query's first word. "central park" suggested Central Market and Central Bank, each within the allowed one or two edits of a typo. A misspelling now has to keep each word's first letter, as real typos do.
* A small town far away no longer takes the top search result from a closer match. A town's search reach now follows its population when OSM records one, so "jamaica" from Brooklyn finds the Jamaica LIRR station instead of Jamaica, Vermont (pop. 1,005, 285 km away).
* The nightly GTFS import no longer fails, so the MOTIS rebuild after it runs again. It misread every feed file that opens with a UTF-8 byte-order mark, as many Windows-written feeds do. Those feeds looked like timetables with no trips: 122 US feeds were rejected outright, and before that they imported without any lines at their stops. Any one failed feed also failed the whole run, which skipped the walking transfers and the MOTIS rebuild for every other feed. GTFS-Flex-only feeds are now skipped as having nothing to import. The run fails only when more than 15% of feeds fail, and otherwise lists the ones that did.
* A GTFS feed that fails or is skipped now keeps its previous ZIP, matching the database contents it keeps. Its new download used to overwrite that ZIP before the import was checked. One night a near-empty download (later padded with only `transfers.txt`) then made the MOTIS rebuild abort with "no loader for gtfs/67.zip found". The MOTIS rebuild now also drops a feed named in that error and retries, instead of reading it as a street-routing failure.
* The GTFS import uses about half the memory on large feeds, and no longer gets OOM-killed partway through the United States. It used to hold all of `stop_times.txt` as one record per row, both to derive each stop's lines and to rewrite trip ids for realtime matching. For New York's Brooklyn bus feed alone, the rewrite peaked at 6.8 GB; it now streams the file and peaks at 1.6 GB.
* Bikeshare, scooter, bike and park-and-ride trips no longer vanish after a MOTIS rebuild. MOTIS's street import fails on a way whose node is missing, which replication leaves behind in a merged extract, and on a junction with more than 16 ways, which the United States has a few of. The rebuild then quietly fell back to a timetable-only dataset that answers none of those trips. It now builds MOTIS from a copy of the extract without those ways, and the extract itself is untouched. If street routing still can't build, the log names the cause and the job fails rather than reporting success. Set `MOTIS_STREET_ROUTING=0` to choose timetable-only deliberately, or `MOTIS_STREET_ROUTING=gbfs` to build MOTIS's street graph only around your bikeshare systems. That is the setting for a region too large to build whole, like the United States on a 32 GB host.
* GTFS feed replacements now commit stops, routes, stop-route associations, transfers, and shapes together. Incomplete timetables and failed database writes retain the previous feed and report an import failure instead of leaving stations with missing service data.

## [0.10.35] - 2026-10-28

### Added

* Cycle ways and transit ribbons from zoom 13 carry an `elevation` property with their height on bridge decks and depth through tunnels, and transit stations and route bullets the height of their line, so a 3D map can draw them at the right level.

## [0.10.34] - 2026-10-27

### Fixed

* Restore missing 3D landmark models at startup even when their published release has not changed.

## [0.10.33] - 2026-10-27

### Added

* Generate navigation speech with selectable voices, languages and speed using an optional self-hosted Kokoro container.

### Changed

### Fixed

* Restore missing 3D landmark models at startup even when their published release has not changed.

## [0.10.32] - 2026-10-26

### Fixed

* Transit routing tries every pairing of the four stations nearest each end. It used to stop at twelve of the sixteen pairs, which dropped the fourth station near the origin, so a direct train from that station never came back.
* A transit search returns trips in order of arrival, so the first train is listed. It used to rank by ride length, which let later trains with slightly quicker rides fill the list and push out the train leaving now.
* `transitModes` and `additionalTransferTime` now apply to walk-and-transit searches. Both were ignored there, so a rider who excluded buses still got buses, and the transfer padding that discourages one-stop bus hops never ran on the most common search.
* A station served by extended GTFS bus types (700-899) or trolleybuses counts as a bus stop when choosing stations, and a station served by both buses and rail counts as rail.
* When MOTIS is down, transit routing returns a 502 instead of an empty list of itineraries.

### Changed

* `POST /transit/route` uses the same planner as `/transit/intermodal-route`. Its itineraries now start and end with a walk leg, are ordered by arrival time, and list each ride once.

## [0.10.31] - 2026-10-26

### Fixed

* Transit routing has the whole New York City subway timetable again. Since MTA's August 26 subway feed, aligning its trip ids with realtime gave up to nine service variants of one run the same id, and MOTIS drops every trip whose id is shared. That removed about 88% of subway trips, so routes walked to buses instead of a station a few minutes away. The import now never writes a shared trip id. The variant running soonest takes the realtime id and the others keep their published ids.

## [0.10.30] - 2026-10-26

### Changed

* `tunnel_cuts` is served on its own (`/tiles/tunnel_cuts/{z}/{x}/{y}`, a few kilobytes at z14) rather than in the `detail` bundle, so a client asks for it once per 2 km of street and has a view's tunnel entrances before its heavy detail tiles.

### Fixed

* Build Tunnel Cuts and Build Bridge Decks runs longer than about half an hour now exit when they finish, instead of hanging and keeping their console task running.

## [0.10.29] - 2026-10-25

### Added

* Detail tiles carry `tunnel_cuts`: the cut dug down to each tunnel portal, with its floor, retaining walls and headwall solved from OSM and the terrain, so a client draws tunnel entrances as soon as their tile arrives instead of working them out itself. Built by the new "Build Tunnel Cuts" task and kept current by OSM Update.

## [0.10.28] - 2026-10-24

### Added

* Detail tiles asked with `?decks=1` (z14–16) carry the 3D bridge decks drawn over them, cut to the tile, so a client draws decks with the tile instead of fetching each deck's mesh after it. At z14 the pieces leave out paint, rails and parapets.

## [0.10.27] - 2026-10-24

### Added

* `POST /match` snaps a GPS trace to the roads it followed and returns the path with elevation, path details and each input point's snapped position. It takes JSON points or a GPX file, and copes with sparse traces such as photo geotags minutes apart: wide gaps are routed instead of matched, so a three-point trace answers in well under a second where GraphHopper's own matcher could stall. Billed as routing.
* `GRAPHHOPPER_TIMEOUT_MS` (default 30 s) caps each GraphHopper call. The `/graphhopper/*` proxy now answers 504 past it instead of holding the request open, and drops the upstream call when the client disconnects.

### Fixed

* The API reference covers every endpoint again: it had stopped picking up new ones, so isochrones, map matching, the GraphHopper passthrough, accounts and API keys, sign-in, billing, and the newer tile and transit endpoints were missing from docs.barrelman.dev.

## [0.10.26] - 2026-10-24

### Added

* `GET /tiles/bridges/index/14/{x}/{y}` lists the deck meshes a tile meets with their bounds, so clients fetch a view's meshes alongside its map tiles.
* Build Bridge Decks takes `--from w,s` to resume a run at a cell.

### Changed

* Deck meshes carry only the stretches of ground roads that pass under them, cutting dense downtown meshes by up to half.
* Paving laid on decks takes about an eighth of the triangles it did, so deck meshes are about a third smaller and quicker to draw.

### Fixed

* Build Bridge Decks no longer runs out of memory on narrow side-by-side decks, which stopped a US-wide run in Albuquerque.

## [0.10.25] - 2026-10-24

### Added

* Bridge imports now precompute deck and road-marking meshes for clients to download and draw without rebuilding geometry.

### Changed

* Bridge decks stand at the height OSM records for the bridge (`height` on its outline, or its charted clearance), with suspended spans cambered between their towers and no piers under them.
* Each roadway runs as one deck through anchorages and other joints mapped without a layer, without dips; ramps dip under ramps that climb over them, and piers stand clear of roads and decks below.
* Decks under a landmark model of their bridge leave its structure to the model.
* Bridge decks run on smooth vertical curves, without bumps where a suspended span's camber meets its approaches, where decks meet, or where a high deck crosses a shoreline.
* Ramps and approaches read as continuous ribbons: a deck keeps to its own bridge outline where it passes under another, ramps merge into the main line at its height, and stray scraps of footbridge are no longer drawn.
* Bridge mesh downloads are under half their former size.
* A walkway mapped as short footbridges with untagged stretches between them is drawn as one continuous elevated walkway down to the street.
* A bridge's low abutments and piers are no longer extruded as buildings through its deck.
* Cycleways on bridge decks are painted green, as bike lanes are, unbroken to the deck's end where OSM maps stretches as embankment or ends the bridge way early.
* Twin roadways of a bridge approach stay level with each other where a lane splits off one of them; the Brooklyn Bridge's were 3 m apart.
* Lane lines and painted lanes stay on a deck that runs close over bumpy ground instead of sinking into it in patches under exaggerated terrain.

## [0.10.24] - 2026-10-23

### Changed

* **The API keys page has the same key controls as the admin account pane.**
  Each key can be renamed, rescoped, restricted to origins or revoked from one
  edit panel. Administrators also get the rate-limit switch on their own keys.
  Customers see a key's exemption but cannot change it: `PATCH
  /account/keys/:id` now refuses `rateLimitExempt` with a 403 rather than
  ignoring it.

### Fixed

* The create-key dialog no longer offers the `admin` scope to accounts that
  cannot be granted it, which ended in a 403.

## [0.10.23] - 2026-10-23

### Added

* **Rate limits can be turned off for one key.** In the console, an
  administrator can switch off rate limiting for a single API key. It works
  like the `first-party` plan, but only for that key: the per-minute limits
  and concurrency caps no longer apply to it, while credits, scopes, origins
  and suspension still do. The account's other keys stay limited.
* **A Traffic page** at `/console/traffic` shows how many requests were
  rate-limited and by which limit, how many were refused for credits or bad
  keys, server errors, and p50/p95/p99 response times per endpoint group. Data
  is hourly, kept for 90 days by default
  (`BARRELMAN_REQUEST_METRICS_RETENTION_DAYS`). It ranks the accounts and keys
  that hit limits most, with each key's rate-limit switch beside it. Service
  key and anonymous traffic is included.
* **Clicking an account in the console opens a detail pane** with its usage,
  that account's traffic, and its keys. An administrator can rename a key,
  change its scopes or allowed origins, or revoke it from the pane, and every
  change is logged to the account's history.

## [0.10.22] - 2026-10-17

### Fixed

* **Search corrections work on a national import.** 0.10.21's corrections
  picked the nearest spellings first, and a country's data has its own typos
  one edit from every common word, so "warehouse" was corrected to "warhouse"
  instead of "wearhouse". The most used spelling now comes first. Typeahead's
  corrected pass also timed out on a national table and found nothing; it now
  runs in the same stages as the exact pass, about 40-100 ms. A submitted
  search a correction answers no longer waits out the trigram layer: 2.5 s to
  about 100 ms.

## [0.10.21] - 2026-10-17

### Added

* **Search corrects misspellings.** When the words as typed find too little,
  each one is matched against the words the index actually holds, one edit
  away (a letter dropped, added, changed, swapped or moved), and the search
  runs again with those spellings. "men's warehouse flatbush" now finds Men's
  Wearhouse, "prospect prak" Prospect Park and "starbuks" Starbucks, in
  typeahead too. Well-spelled searches never reach this step, so they cost
  what they did. The word list is a new table, `search_lexicon`, built at the
  end of an import, by the API on first start where it is missing, and on
  demand with the **Rebuild Search Lexicon** console task (also a seeded
  weekly schedule, off by default).
* **Search understands everyday words for what a place is.** "store" matches
  shops, "clothing" matches `shop=clothes`, "grocery" supermarkets, "nyc" New
  York, and a word matches its plural and singular ("suit" finds `suits`).
  The `brand`, `clothes`, `sport` and `healthcare:speciality` tags are now
  searchable too, so "suits store nyc" finds a shop tagged `clothes=suits`.
  On upgrade, the API rewrites the search text of the rows carrying those
  tags in the background (about 2% of named places, found in one pass).

* **Car-free roads are paved and painted.** Pedestrian streets, park drives
  and bike paths mapped like roads (with `lanes`, a `cycleway:*=lane|track`
  side, or a bikeway 4 m or wider) get a road surface at their width, the bike
  side's line, a single yellow centre line on two-way bike paths, and bike and
  walker symbols. Their lines stop where a street crosses; the street's own
  lines run on.
* **Golf courses.** A new `golf_features` detail source, also in the `detail`
  bundle, serves tees, fairways, greens, rough, bunkers and driving ranges,
  each hole's line, a point at its tee with the hole number and par, and the
  pins. Disc golf holes and baskets come in the same source.
* **Ski areas.** A new `ski_features` detail source, in the `detail` bundle
  from z13, serves resort outlines, pistes with their type, difficulty,
  grooming, name and the region's signage convention, and lift pylons.
* **Running tracks.** A new `sport_tracks` detail source, in the `detail`
  bundle, serves running and athletics tracks with their shape and lane count.
* **Signals and level crossings beside the road.** `road_glyphs` now carries
  a point for each traffic signal mast, off the far right corner of every
  approach to a signalled junction, and for each railway crossing gate,
  flashing light post and crossbuck, clear of the tracks. Each is read from
  OSM's signal and `crossing:*` tags. These glyphs don't start with `road-`;
  clients that paint glyphs should draw only the `road-` ones.

### Changed

* **Streets are paved out to their kerbs.** Where a street has no `width` but
  its sidewalks are mapped as separate ways, the carriageway now runs to about
  2.25 m inside them (half a tagged sidewalk `width`), so side streets draw at
  their real width rather than one lane wide. Lanes keep their own width; the
  rest is unmarked kerbside. Replication queues the streets beside an edited
  sidewalk.
* **Parallel parking lanes show stall ticks** about a car length apart, unless
  tagged `markings=no`.

### Fixed

* **Median ends are round.** A narrow median's nose takes half its width as
  its kerb radius, so it ends round at the crosswalk instead of drawn to a point
  well short of it.
* **Streets change width at the junction, not across the next block.** A
  street that widens for parking and bike lanes past a crossroads no longer
  funnels to a point, and bike lanes never squeeze the traffic lanes while a
  road tapers.
* **Bike lanes run on straight where the parking beside them starts or
  ends**, and a street's kerbs hold down a block whose lanes are shared out
  differently from way to way, rather than wobbling with each turn lane.
* **Stop lines never cross a crosswalk.** They stand 1.2 m short of the
  crosswalk ahead and parallel to it; past 40° askew, each lane gets its own
  square line, stepped along the crosswalk.
* Scraps of bus or bike lane paint under 5 m long are no longer left inside a
  junction.
* **Centre lines run on unbroken where a two-way road is split into ways.**
  The double yellow no longer jumps sideways where two ways were drawn in
  opposite directions or a ramp joins at the split; it shifts over a taper,
  and where a centre turn lane ends its far edge closes in on the centre line.
* **Give way signs mapped along a two-way road face the right way.** A
  `direction=forward` on a way with no `oneway` tag was read as backward.
* **Bridge decks for structures that carry several ways.** A tram or light
  rail track running in a road bridge's carriageway is carried on the road's
  deck rather than standing inside it as a deck of its own, twin tracks on one
  viaduct are joined at one height and share their piers, and a carriageway is
  no longer chained back onto the slip road it meets at a gore.

## [0.10.20] - 2026-10-16

### Fixed

* **Live times on the L and 7 trains.** Realtime trip ids are matched per
  route, so a line whose live feed shortens its trip ids resolves while the
  rest of the feed keeps the form it already matched. A rewrite that would
  give two trips running the same day one id now holds back just those trips
  instead of skipping the whole feed.
* **Subway realtime follows planned service changes.** Where an operator
  publishes a second static feed for the same routes, the import takes it when
  it matches clearly more live trips; for the subway that is MTA's
  supplemented schedule, which carries the coming week's reroutes.

## [0.10.19] - 2026-10-15

### Fixed

* **Realtime discovery survives Transitland's rate limit.** A full import
  looks up every feed's operator, which outruns Transitland's per-minute
  quota; refused lookups were read as "no realtime feed", so feeds like New
  York's kept schedules only. Lookups now wait out the limit and retry.

## [0.10.18] - 2026-10-15

### Fixed

* **New York transit has realtime again.** The GTFS import now finds realtime
  feeds through each feed's operator, so the subway, buses, LIRR and
  Metro-North get live trip updates instead of schedules only. Realtime feeds
  that serve another agency's routes, or refuse requests without a key, are
  left out rather than polled.

## [0.10.17] - 2026-10-15

### Fixed

* **The nightly GTFS check re-imports updated feeds again.** When a feed in a
  region defined by a bounding box changed upstream (the US region's Alaska
  and Hawaii boxes, for one), Check for GTFS Updates split the box at its
  commas and failed on the first number, so no updated schedule reached
  transit routing. Changed regions are now passed along whole.

## [0.10.16] - 2026-10-15

### Fixed

* **Incremental road markings no longer stall replication.** With
  `ROAD_MARKINGS_INCREMENTAL` on, queueing the roads a diff touched could run
  for days on a large extract, holding the swap transaction open and every
  queued job behind it. Postgres misjudged how many roads carry markings and
  checked each changed road's points against every marked road in the
  database. The lookup now goes through the road-lines index one point at a
  time: a sample that ran past three minutes on the US extract now takes
  about two seconds.

## [0.10.15] - 2026-10-11

### Added

* **Road markings paint more of what the OSM wiki documents.** Hatched
  medians and gores mapped as `road_marking=restriction` areas (or the older
  `area:highway=prohibited` and `traffic_calming=painted_island`) are paved,
  outlined and hatched, yellow between opposing traffic. Centre turn lanes get
  their solid and dashed yellow edges and paired arrows, `change:lanes` makes
  lane lines solid, bike lane buffers are hatched, marked street parking gets
  its stalls, give way signs get yield triangles, speed humps, tables and
  cushions get chevrons, and crosswalks mapped as dashes or dots draw that
  way. New `road_markings` kinds: `restriction`, `hatch`, `parking`, `yield`,
  `hump`. Replication queues edits to all of these. See the Road markings
  page in the self-hosting docs.

## [0.10.14] - 2026-10-11

### Fixed

* **Ramps that gain lanes widen in one smooth flare.** A road that adds lanes
  over several short ways no longer steps its kerbs in and out at each one,
  and each new lane's line starts once its lane has opened.
* **Lane dashes run on across way splits** instead of starting over at each.

## [0.10.13] - 2026-10-10

### Fixed

* **Road markings build at full speed again in dense cities.** 0.10.12's check
  for overlapping crosswalks slowed building a dense city by tens of minutes.

## [0.10.12] - 2026-10-10

### Fixed

* **Lane markings stay continuous where roads split, merge and change lanes.**
  An exit ramp now peels off the mainline's kerb instead of drawing its lines
  across the through lanes, merging ways line up with the road they become, a
  street dividing into one-ways keeps both kerbs, and a lane opening beside a
  driveway or side street tapers in rather than jumping sideways. Lane lines
  end at the crosswalks round a junction instead of running on through it, and
  bike-lane conflict paint is no longer drawn where two ways simply merge.
  Crosswalks mapped over each other no longer stack their bars.

## [0.10.11] - 2026-10-10

### Added

* **Turning circles and loops draw as round bulbs.** A `highway=turning_circle`
  at the end of a street paves a disc sized from its `diameter`, or by the
  road's class, with the kerb flaring smoothly into it and lane lines ending
  before it. A `highway=turning_loop` rings an island left unpaved, served as a
  `road_surfaces` row with `kind=island`. To serve it, add `kind: kind` to the
  `road_surfaces` properties in your `martin-config.yaml` after this release's
  migrations (or a road markings build) have added the column, restart Martin,
  and run "Build Road Markings" again.

### Fixed

* **Road markings build where a sliver of paint crosses itself.** Paint brought
  back from Web Mercator could come out self-crossing, which failed the whole
  cell's build. It is now repaired before being cut to the road.

## [0.10.10] - 2026-10-10

### Changed

* **Road surfaces draw smooth curves and kerbs.** Curved roads mapped as a few
  straight pieces are now rounded between their junctions. Kerb corners and
  traffic island ends are true arcs, and the facets and notches are gone. The
  `road_surfaces`, `road_markings` and `road_glyphs` sources are served at tile
  extent 8192, so the lane geometry stays crisp when drawn past z16. To pick
  this up, set `extent: 8192` and `buffer: 128` on those three entries in your
  deployment's `martin-config.yaml`, restart Martin, and run "Build Road
  Markings" again, then "Build Bridge Decks", which reads the road surfaces.
* **Power lines say when they are substation wiring.** `object_lines` now
  carries a power line's `line` tag, so a client can draw busbars and bays on
  low gantries rather than full-height towers.

### Fixed

* **Long elevated roads no longer ripple.** A deck's height is now one arch
  over the ground and everything it crosses, rising no steeper than a road
  may from the ends that land, so a viaduct over a street grid runs level
  instead of dipping between streets. Twin carriageways stay at one height.
* **Interchanges draw each roadway once.** A road is carried on through a
  junction by its class and ref or name, not by whichever ramp leaves it
  straighter; a deck no longer takes kerbs that belong to the carriageway
  beside it; and a short sidewalk bridge widens its road's deck only where it
  runs beside it. Before, decks could overlap and stand a few metres apart in
  height. Run "Build Bridge Decks" again to rebuild existing decks.
* **Road markings build where a route relation carries a highway tag.** Such a
  relation was read as one road, and its gaps failed the cell's build. Road
  markings now read ways only.

## [0.10.9] - 2026-10-09

### Changed

* **Road bridge decks follow their hand-drawn outlines.** Where a road bridge
  has a `man_made=bridge` area, its deck now widens and narrows with the area
  and ends where the area ends. Before, it kept its widest width all the way
  along and had square ends. Twin carriageways and ramps in one outline split
  it between them. Rail and path decks are unchanged. The `bridge_decks` tile
  layer carries the new shape as `left_edges`, `right_edges` and `caps`, on
  rows with `format` 2. Existing decks stay `format` 1, with none of these,
  until you run "Build Bridge Decks" again. OSM Update only reshapes the decks
  in cells it rebuilds.

* **Road markings line up the way roads are painted.** Through lanes now line up
  across a junction, with turn bays to their side. A road gaining or losing a
  lane widens on that side only. Ways tagged `placement` sit where the tag says.
  Crosswalk bars run with the traffic they cross. A bike lane that carries on
  past a junction is painted across it in green dashes.

## [0.10.8] - 2026-10-09

### Added

* **Bridge decks stay current with OSM.** OSM Update now rebuilds the decks
  of bridges each replication cycle added, moved, retagged or deleted, and of
  decks whose approach roads, crossings or water changed, in about 2.5 km
  cells, writing only inside the cells "Build Bridge Decks" built. It is on by default; turn off
  its "Update bridge decks" switch, or set `BRIDGE_DECKS_INCREMENTAL=0`, to
  leave decks to full builds. "Update Bridge Decks" runs it on its own, at
  most `BRIDGE_DECKS_MAX_CELLS` cells a run. A failure is a warning and the
  rest of the update carries on. Road markings and bridge decks now share one
  rebuild queue, `detail_dirty`; a pending `road_markings_dirty` queue is moved
  into it.

### Fixed

* **Bridge decks no longer go missing between neighbouring cells.** Two decks
  at the same spot were numbered in the order each cell happened to build
  them, so a rebuild of one cell could overwrite a deck owned by its
  neighbour, and a deck right on a cell edge could be written by one cell and
  deleted by none. Decks are now numbered by where they lie, cells are worked
  out in whole units so every part agrees on them, and a rebuild takes in the
  cell holding a clashing id rather than overwrite it. **Run "Build Bridge
  Decks" again after upgrading:** the API drops the decks stored the old way,
  once, on its first start.

## [0.10.7] - 2026-10-09

### Added

* **Road markings can be built one area at a time, and kept current.** "Build
  Road Markings" can be scoped to a box, which is merged into the live tables
  without a seam, so a country can be built in chunks; the first box creates
  the tables. Only one build runs at a time, full or scoped. OSM Update can
  rebuild road markings around the roads each replication cycle touched,
  wherever they have been built, but this is off by default: turn on its
  "Update road markings" switch, or set `ROAD_MARKINGS_INCREMENTAL=1`, once
  the area you serve is built. A cell that fails to build is skipped and
  retried on later runs rather than failing the update, and the update steps
  aside while a full build runs. Service roads are paved only where their
  lanes or width are mapped, which leaves out most alleys and keeps a national
  build to about half the size.

* **Bridge decks with their heights worked out.** A new `bridge_decks` detail
  layer gives each bridge deck as one line with its height every 6 m above
  sea level and where its piers stand, solved from the terrain, the roads it
  lands on, what it passes over and the decks it joins, so a 3D map can stand
  bridges up without working out their profiles itself. Build it with the
  "Build Bridge Decks" console task, which covers the areas `REGIONS` selects
  or one `--bbox`; it will not start a planet-wide run on `REGIONS=global`
  without an area. `BRIDGE_DECKS_DEM_TILES` points it at a terrain mirror.

## [0.10.6] - 2026-10-09

### Fixed

* **Bikeshare feeds with numeric ids import.** The GBFS spec makes ids
  strings, but some feeds send numbers. The importer failed on numeric station
  ids and stored no stations; live availability could never match them; and a
  numeric vehicle type left scooters labelled as bikes. Ids are now read as
  text everywhere. Coordinates sent as strings, and a latitude or longitude of
  exactly 0, are accepted too.
* **The GBFS importer binds feed values instead of pasting them into SQL.**
  Station coordinates and capacity went into the query text unchecked, so a
  malformed or hostile feed could break or alter the statement. One bad
  station now costs only that station, not the rest of its system.

* **Importing a few GTFS feeds no longer computes walking transfers for every
  stop in the database.** The transfer step searched every pair of nearby stops
  across all feeds and routed each through GraphHopper, though it only writes
  transfers between stops of the same feed, into the feeds it just imported.
  On a US instance that is millions of pairs for a handful of new feeds. It now
  searches only within the imported feeds.

## [0.10.5] - 2026-10-08

### Changed

* **A 3D landmark can be raised or sunk without its model being lifted.** The
  landmark tile's `elevation` now carries the value the landmarks release
  sends, in metres: positive for a model standing on something the map
  doesn't draw (the Statue of Liberty on Fort Wood), negative for one whose
  base is below the street (a stadium's field). It was always 0 before,
  because the release baked the lift into the model, and a client that grounds
  a model by its lowest points pulled that lift back down. Releases without
  the field, and every Open Landmarks asset, still import at 0, and an
  elevation beyond ±200 m skips the asset. `height` now includes the
  elevation, so it stays the height the landmark reaches above its ground.

### Fixed

* **Brand logos are no longer lost when a Wikidata request fails.** The logo
  loader recorded every brand in a failed request as having no logo, and never
  asked again, so about 1,000 brands showed a generic icon — Starbucks and
  Walmart among them. The usual cause was a brand tagged with several Wikidata
  IDs (`Q155026;Q7771029`): one such value made Wikidata reject all 50 brands in
  its request. The loader now asks for the first ID, backs off and retries when
  rate-limited, records only the brands Wikidata answered for, and retries
  failed ones a day later. Brands without a logo are re-checked monthly.

## [0.10.4] - 2026-10-08

### Added

* **A region can be made of separate areas.** A new optional `bboxes` field,
  editable in the console as *Separate areas*, lists the boxes a region
  actually covers. GBFS stations, and the bikeshare systems MOTIS polls, are
  filtered by those instead of one box around the whole region. A GTFS region
  also takes several boxes now, separated by `;`.

* **Sport pitches.** A new `sport_pitches` layer, in the `detail` bundle,
  carries every pitch's surface plus regulation markings for tennis,
  pickleball, basketball, volleyball, beach volleyball, soccer and American
  football. Markings are fitted to each pitch, with a block of courts repeated
  across it and half courts recognised. The nets, hoops and goals on them come
  as oriented points. It is a stored view, refreshed after every import and OSM
  update.
* **Fences, walls, hedges, power lines and catenary.** A new `object_lines`
  layer, in the `detail` bundle, carries the barriers, power lines and
  electrified track a client stands up as 3D objects, with any tagged height.
* **Road surfaces and markings.** A "Build Road Markings" console task
  produces `road_surfaces`, `road_markings` and `road_glyphs` in the `detail`
  bundle: true-width carriageways with rounded kerbs, centre, lane, edge and
  bike lines, green bike and red bus lanes, stop lines, kerb-to-kerb
  crosswalks, and turn arrows and bike symbols, with lanes easing across where
  their count changes. Widths count parking lanes, medians between divided
  carriageways stay unpaved, bridges end square at their abutments, and stop
  lines stand only where signals or stop signs control the approach. All paint
  is cut to the kerb.
* **Solar arrays, flower beds, scrub, shrubbery and shrubs.** A new `object_areas` layer
  in the `detail` bundle carries the areas and points a client plants with
  3D objects.

* A `woods` tile source, part of the `detail` bundle, says what grows in a wood: its `leaf_type` and `genus`, keyed by the basemap landcover feature's id.

### Changed

* **Fountains in water.** `street_furniture` marks a fountain standing in a
  pond, lake, reservoir or lagoon, or tagged `fountain=nozzle`, as
  `fountain_jet`, so a client can draw a plume rather than a basin. Drinking
  fountains mapped as `amenity=fountain` come through as `drinking_water`. The
  view rebuilds itself on the next startup.

### Fixed

* **The API starts while an OSM update is running.** On startup it ran
  `ALTER TABLE geo_places ADD COLUMN IF NOT EXISTS …` and three
  `CREATE INDEX IF NOT EXISTS`, which lock the table before checking whether
  there is anything to do. During an update's long write to `geo_places`, a
  restarted API queued behind it, never started listening, and made every other
  query on the table queue behind it too. Startup now reads the catalogs and
  runs only the changes that are missing, and any startup schema change waits at
  most 5 seconds for a lock before it is left for the next start.

* **The `us` GTFS region includes Alaska and Hawaii.** It covered only the
  lower 48, though the US OSM extract has all 50 states, so feeds such as
  Honolulu's TheBus and Anchorage's People Mover were never downloaded. It now
  covers four boxes: the lower 48, mainland Alaska, the Alaska panhandle and
  Hawaii. Run *Download GTFS* and then *Rebuild MOTIS* to pick them up. For
  bikeshare in Hawaii, give a United States region the same four boxes as
  `bboxes`.

* **Brand suggestions no longer match a different word that shares its
  letters.** "charleston" suggested Charles Schwab and "columbus" suggested
  Columbia, because their trigram scores fell in the same range as real typos.
  A fuzzy brand match must now be within one edit of how the brand name starts
  (two for a query longer than 10 characters), so "starbuks", "wallmart" and
  "chik fil a" still find their brands.

## [0.10.3] - 2026-10-08

### Added

* **Place search understands a state after the name.** "charlotte nc",
  "charlotte, north carolina" and "springfield missouri" return that place
  wherever the map is, and the state can be misspelled ("charlotte nohth
  caorinlna") or abbreviated. The name can carry a typo too ("charlote nc"),
  and an airport code stands for its city ("clt nc").

### Fixed

* **"New York" from inside New York City returns the city first.** Population
  stretched a state's reach so far that New York State outranked the city of
  the same name. Population now widens the reach of cities and towns only.

## [0.10.2] - 2026-10-08

### Fixed

* **Typeahead search no longer takes seconds.** On the 218M-row US instance,
  one typeahead search in four took over a second, and one in ten waited out
  the 10s statement timeout. The 90th percentile is now under 200ms and the
  slowest measured search 0.8s. The causes were:
  - The typeahead retry for a place outside the viewport ran the fuzzy
    trigram scan with no time limit ("ocean isle beach" typed from New York).
    It no longer runs in typeahead. Misspelled place names are matched
    against a small trigram index of places instead.
  - A word found everywhere near the viewport ("new york" in Manhattan,
    "coffee") made the text search sort hundreds of thousands of rows. It now
    checks the nearest 2,000 rows first and only uses the index when that
    finds too little.
  - Words common nationwide ("texas", "street", a one- or two-letter last
    word) no longer reach the index in typeahead. Barrelman reads how common
    each word is from Postgres's own column statistics.
  - The place-name layer compared every candidate with every other to merge
    duplicates. "park" took 5.4s and now takes 0.2s.
  - Bounded layers now run under their own statement timeout, so a slow query
    is cancelled in Postgres instead of holding a connection for 10s.
  - A slow Pelias answer for a typed name is cut off after 400ms. Addresses,
    streets and postal codes keep the full wait.
  - A submitted search no longer waits for text search and then the full
    trigram budget on top. Both share one 2.5s budget.

  The place-name layer builds one more small partial index in the background
  on startup, `geo_places_locality_name_trgm_idx`.

* **Searching a city finds the city.** Population now extends how far away a
  city is still offered, so "austin" finds Austin, Texas from anywhere, not
  Austin, Arkansas. A city of at least 50,000 people named exactly what was
  typed is returned even from across the country ("boulder" from Charlotte).
  A shop whose `ref` is its branch name (a Whole Foods tagged
  `branch=Asheville`) is no longer pinned above the city as if it were an
  airport code. Transit routes that only mention the place in a long or
  agency name ("Raleigh - Asheville") now rank with the other text matches
  instead of above them.

## [0.10.1] - 2026-10-08

### Added

* **An uncapped container log is now something you can find before it fills the
  disk.** The 50 MB cap lives in the compose file, but Docker bakes log options
  in at container creation — so a service that has not been recreated since the
  cap landed goes on growing, and the release pipeline only recreates
  `barrelman` and `barrelman-ops`. A MOTIS container four days older than the
  cap reached 27.9 GB exactly that way, taking a dev box to a full disk and
  unrelated services down with `ENOSPC`. `scripts/check-log-rotation.sh` — Check
  Log Rotation in the console — lists every container in the project with its
  cap and current log size, and prints the recreate command for the ones missing
  it. It is read-only, and exits non-zero when anything is uncapped so a cron
  job can gate on it.

* 3D building tiles carry a `group_id` shared by every part of one building, so clients can style a part-mapped building as a whole.

### Changed

* Street trees and tree rows are served from zoom 14, so maps can draw them before zooming all the way in.

### Fixed

* **Bikeshare systems that publish GBFS 3.0 now have stations.** Version 3
  sends station names as a list of translations rather than a string, and the
  importer failed on the first one and recorded the system with no stations
  while still reporting it as imported. Ten US systems were affected, including
  Pittsburgh's POGOH, Honolulu's Biki, Detroit's MoGo, Austin's CapMetro Bike
  Share and Tucson's Tugo. Re-run *GBFS Import* to load them. An importer error
  on a system's stations is now printed instead of swallowed.
* **Live availability reads GBFS 3.0 correctly.** It looked for v2 field names,
  so a v3 station would have shown no bikes, and a v3 timestamp failed to
  parse. E-bikes and scooters are now told apart by the system's declared
  vehicle types, which also fixes free-floating scooters being labelled as
  bikes.
* **`/gbfs/systems` finds a system when any of its stations is in view.** It
  matched only the system's first station, so a viewport over Midtown
  Manhattan returned no Citi Bike. Its `vehicleTypes` are now returned in the
  camelCase shape the rest of the API uses.

* **Landmark models from a command-line import are served without restarting
  the API.** `bun run landmarks:import` runs in its own process, so the API
  kept its old list of model files and answered 404 for every new model until
  `docker restart barrelman`. A request for a model the API does not know now
  reloads the list from the database first, at most once every 10 seconds. A
  404 for a model is also sent with `Cache-Control: no-store`, so a CDN in
  front of the API no longer keeps serving the miss after the model appears.

## [0.10.0] - 2026-10-08

### Added

* **Street furniture faces its street.** `street_furniture` now gives benches,
  picnic tables, bike racks, drinking water, street lamps and billboards a
  `direction`, turning each toward its nearest road or path when OSM has no
  bearing. That was about 1 bench in 30 before. The layer also carries picnic
  tables, bike racks, drinking water, fountains, street lamps, bollards and
  billboards. It is now a stored view, refreshed after every import and OSM
  update. The "Map Detail Indexes" task builds the highway index it needs; run
  it before deploying.

## [0.9.1] - 2026-10-07

### Fixed

* **A failed MOTIS rebuild no longer leaves transit down.** When the
  street-routing import failed, as it always does on a continent-sized extract
  (MOTIS allows at most 16 ways per node), the rebuild aborted before it could
  fall back to a timetable-only build. MOTIS was left stopped, and transit
  directions, departures and vehicles came back empty until someone restarted
  it by hand. The fallback now runs. If the rebuild fails for any reason, it
  restores the previous dataset and starts MOTIS again. A failed import also
  no longer replaces the saved copy of the last good dataset, so the next
  nightly GTFS check can't delete it.

## [0.9.0] - 2026-10-07

### Changed

* **3D landmark models come from their own repository.** Barrelman's own
  models now live in [alexwohlbruck/landmarks](https://github.com/alexwohlbruck/landmarks),
  published in the Open Landmarks release format, and are imported the same
  way as Open Landmarks: at startup and, with the seeded *Import 3D landmarks*
  schedule enabled, hourly. An unchanged release costs one request per
  source, and only new model files are downloaded, each checked against its
  published hash. None ship in the image any more.

  **Upgrading:** the API needs outbound HTTPS at startup to fetch models;
  without it the landmarks layer is empty and the rest of the API is
  unaffected. `BARRELMAN_LANDMARKS_URL` (default: the repository's published
  release) replaces the bundled `landmarks/` catalog and `LANDMARKS_DIR`; set
  it to `off` to serve none, or to a directory holding a release built with
  the repository's `bun run build`. `off` now also removes that source's
  landmarks, as does `OPEN_LANDMARKS_URL=off`. `OPEN_LANDMARKS_CONCURRENCY` is
  renamed `LANDMARKS_CONCURRENCY`. Landmark ids are unchanged; each model gets
  a new file name once, because a placement's bearing and scale are now baked
  into its own copy (sent with `bearing` 0 and `scale` 1). The tile's `source`
  reads `barrelman` where it read `catalog`, and `catalog` in
  `LANDMARK_SOURCE_PRIORITY` is still understood. The console's landmark tasks
  are renamed *Import 3D landmarks (update)* and *(full)*.

## [0.8.5] - 2026-10-07

### Fixed

* **A city named "City of Yonkers" in OSM is listed once.** Its label point
  ("Yonkers") is now recognised as the same place, as is a label point that
  sits just outside its own boundary. US boundaries tagged
  `border_type=city` also rank as cities.

## [0.8.4] - 2026-10-07

### Fixed

* **Place search names the state a place is in, and lists each place once.**
  A place result with no address of its own now carries the state containing
  it, so three Charlottes read as NC, VA and FL rather than one place listed
  three times. US, Canadian and Australian states are given by their postal
  abbreviation, as addresses are; other countries' by name. A county's label point ("Mecklenburg") is
  folded into its boundary ("Mecklenburg County"), and the border lines of a
  country or state are no longer returned as places.

## [0.8.3] - 2026-10-07

### Fixed

* **US cities show up in place search from far away.** A US city's boundary
  is tagged as a town and only its label point says it is a city, so Chicago
  and Charlotte were weighed as towns and dropped from a search made 1,000 km
  away. A search for "New York" also returned the state but not the city,
  because the city was folded into the state's boundary as a duplicate.

## [0.8.2] - 2026-10-07

### Fixed

* **Searching for a place no longer waits 12 seconds.** Once the place itself
  has matched, search waits at most 2.5 seconds for other names containing the
  same words. "New Jersey" and "New York" took 6-18 seconds, because the full
  text search over every name containing those words ran to its 10-second
  timeout first (twice, in typeahead).

## [0.8.1] - 2026-10-07

### Fixed

* **Search finds cities, states, neighbourhoods and postal codes again.** A
  place name is made of common words, so "New Jersey" matched hundreds of
  thousands of rows, the query timed out, and search answered with bus stops.
  When a city did match, nearby cafes sharing its name outranked it. Places
  now have a search layer and index of their own and lead the results, ranked
  by how significant a place they are, with distance counting for less the
  larger the place. A postal-code query such as `11211` returns the postal
  code ahead of house numbers that share its digits. The API builds the two new
  indexes in the background on its first start, which takes several minutes on
  a national import; search works as before until they are ready.

* **Search matches names with accents.** The query was stripped to ASCII
  letters, so "Neukölln" was searched as "Neuk lln" and matched nothing.

### Added

* **Open Landmarks import, from a shell or the console, in two modes.**
  `bun run landmarks:import` (console: *Import Open Landmarks (update)*) does
  what startup does: one request when the release hasn't moved, and only new
  models downloaded. `bun run landmarks:import:full` (console: *Import Open
  Landmarks (full)*) re-reads the release, downloads and re-verifies every
  model against its published hash, and rewrites every row, for a damaged
  model cache or rows that have drifted.

## [0.8.0] - 2026-10-06

### Added

* **3D landmarks (experimental).** Hand-made 3D models that a map draws in
  place of a building's extrusion. `/tiles/landmarks/{z}/{x}/{y}` serves where
  they stand, with each landmark's model, bearing, scale and the OSM buildings
  it replaces. The models are served as immutable GLBs under
  `/tiles/landmarks/models/`. The catalog lives in `landmarks/catalog.json`,
  and the database is updated from it at startup. It ships with a stylised
  Eiffel Tower, placed in Paris and on the Las Vegas Strip, and a Statue of
  Liberty standing on Fort Wood. `LANDMARKS_DIR`
  points the API at a catalog of your own.

  The layer also serves the [Open Landmarks](https://github.com/benjamintd/open-landmarks)
  dataset beside the catalog. It is imported at startup and, once you enable
  the seeded *Import Open Landmarks* schedule, hourly; an unchanged release
  costs one request, and only new model files are downloaded, each checked
  against its published hash. Where both sources model one building, only one
  is served — `LANDMARK_SOURCE_PRIORITY` picks which, Open Landmarks first by
  default. Landmarks can carry a finer model for close zooms (`detail`,
  `detailzoom`) and lit entrances for night maps (`entrances`), and models are
  gzipped for clients that accept it. Imported models are CC BY 4.0 and their
  placements ODbL; each carries its credit. `OPEN_LANDMARKS_URL=off` serves
  only your own catalog.

* **A `coaster_tracks` tile source, in the `detail` bundle.** Roller coaster
  tracks (`roller_coaster=track`, and the older `railway=roller_coaster`) as
  lines, with `name`, `colour` and a numeric `layer`, at z14–16. A closed track
  comes as its ring. `id` is the OSM way, so a map can hide the tracks a 3D
  landmark replaces, and the coaster landmarks in the catalog now list their
  track ways in `replaces`. It is a plain view, created at startup, so it needs
  no re-import.

  To upgrade, append the `coaster_tracks` entry from `martin-config.yaml` to
  your deployment's copy first, then restart Martin once the new API is up.
  `detail` names every member, and Martin fails a composite that names a
  source it does not serve, so until then the whole bundle answers 404.

## [0.7.4] - 2026-10-06

### Fixed

* **Brand suggestions need more than one shared word.** `/brands` accepted any
  trigram match above Postgres's 0.3 default, so "power outlet" suggested Home
  Outlet, Sears Outlet and Grocery Outlet. A match that is not a prefix now
  needs a similarity of 0.45, or 0.6 on word similarity. Misspellings such as
  "starbuks" and "home depo" still find their brand.

## [0.7.3] - 2026-10-06

### Fixed

* **Cabins and hotel rooms are no longer listed as power outlets.** A
  `power_supply=yes` tag on lodging (`building=cabin`, and `tourism` chalet,
  alpine and wilderness huts, hotel, motel, guest house, hostel, apartment)
  describes the outlets in a guest's room, the same way it does on a campsite
  pitch. Searching for outlets near Philadelphia turned up a campground's
  cabins. A dedicated outlet or device charging station at a hotel still
  counts. Run "Backfill Power Outlet Category" to apply this to an existing
  database.

## [0.7.2] - 2026-10-04

### Fixed

* **Browsing a category within a radius is fast.** `/search` with `categories`
  and a `radius` read every place inside the circle and kept the few that
  matched, because the query left out the condition that lets Postgres use the
  categories index. On a Berlin import a 20 km browse took 2–3 seconds whatever
  the category; it now takes 10–30 ms for most categories, and the densest
  (parking) went from 1.8 s to 1.1 s. On the 218M-row US database, outlets
  within 20 km of midtown Manhattan went from 3.5 s, often past the 10-second
  timeout, to 0.23 s. Browsing without a radius was already fast and is
  unchanged.

## [0.7.1] - 2026-10-04

### Fixed

* **"Backfill Power Outlet Category" no longer runs a large database out of
  memory.** It judged every row and then joined the results back to the table,
  and Postgres hashed the whole table for that join. On a 218M-row database one
  backend reached 7.8 GB, the container's memory limit killed it, and Postgres
  restarted in recovery. It is now a single pass over the table that uses
  little memory at any size.

## [0.7.0] - 2026-10-04

### Added

* **OSM Update works on a database without osm2pgsql's middle tables.** Those
  tables are about 13 times the size of the extract (around 155 GB for the
  United States), so a large import usually drops them, and until now that
  ended replication for good. Such a database now replicates through
  `region.osm.pbf`: each run applies the new diffs to the extract, re-imports
  only the objects they touch into a staging database, and swaps those rows
  in. Search columns, intersections and parent context are redone for the
  swapped rows alone, in the same transaction, instead of across the whole
  table. Nothing to set up: the first run starts from the replication header
  in the extract.

* **"Rebuild routing graph" and "Refresh 3D buildings" switches on OSM
  Update**, beside "Rebuild basemap". All three take hours on a country, and
  the routing graph rebuild takes street routing down while it runs. Turn them
  off to keep the nightly update to the database alone. A new **Refresh 3D
  Buildings** script, also seeded as a disabled weekly schedule, covers the view
  separately.

### Fixed

* **Unticking a switch in the console turns it off.** A boolean parameter left
  unticked used to send no value at all, and scripts that default a switch to
  on read that as on. "Rebuild basemap" on OSM Update and on Full OSM Import
  never actually turned off. Switches are now always sent as `1` or `0`.

* **The 3D buildings view stays on the map while it refreshes.** The refresh
  after each OSM update locked `buildings_3d`, so 3D building tiles failed for
  as long as it ran, which is hours on a large import. It now refreshes
  concurrently once the view has been populated.

* **EV chargers are no longer listed as power outlets.** 0.6.0 gave
  `power/outlet` to anything with a `socket:*` tag, and most of those tags are
  car charging connectors. A charger whose `amenity` tag had been removed or
  marked disused slipped past the charger check. Only household and USB plugs
  count now (`socket:schuko`, `typee`, `bs1363`, `nema_5_15`, `nema_5_20`,
  `as3112`, `domestic`, `usb`). If you ran "Backfill Power Outlet Category" on
  0.6.0, run it again: it now removes the category from places that no longer
  qualify. In a Berlin extract this took 8 of 48 places off the list.

## [0.6.0] - 2026-10-03

### Added

* **A `power/outlet` category for public power outlets.** OSM maps them as
  `power=outlet`, `amenity=device_charging_station`, `amenity=power_supply`, or
  as a `power_supply=*` or `socket:*` tag on a venue such as a cafe. Every one
  of these now carries `power/outlet`, so search can browse them with a single
  category filter. Campsite, caravan and marina hookups, vehicle chargers and
  private outlets are left out. Existing databases pick it up by running
  "Backfill Power Outlet Category" from the console.

* **`bicycle_ways` now includes the streets a signed bike route follows.** A
  way in a `route=bicycle` relation with no bike tagging of its own comes back
  as `infra_type=bicycle_route`, so maps can mark the whole route rather than
  only its laned stretches. Routes marked proposed, under construction or
  "(Future)" are skipped.

* **Proposed and under-construction cycleways tagged with a lifecycle prefix.**
  `proposed:highway=cycleway` with no `highway` tag now lands in `bicycle_ways`
  with `state=proposed`, and likewise for `construction:highway`. Existing
  databases pick up both changes with `scripts/backfill-bicycle-ways.sh`.

* **Tile bundles: several map sources in one request.** A map view is thirty to
  sixty tiles *per source*, and a client drawing the detail overlays was asking
  for each of them separately — five requests for every tile of ground. Asking
  for `/tiles/detail/{z}/{x}/{y}` now returns `buildings_3d`, `parking_areas`,
  `bicycle_ways`, `street_trees` and `tree_rows` as one tile, each still its own
  layer under its own name, so a style only needs its `source` changed. Martin's
  comma syntax (`/tiles/buildings_3d,parking_areas/…`) works too, for a set that
  has no name. Measured against the public deployment, a six-tile viewport over
  Manhattan went from 18 requests to 6, and from 2.04 s to 1.14 s warm.

  `street_furniture` is deliberately not in the bundle: it is minzoom 17, so it
  could contribute nothing to a bundle a client reads at z≤16, and including it
  would have taken street furniture off the map. Drop its minzoom to 16 in the
  deployment's `martin-config.yaml` and it joins.

### Changed

* **Tiles are served with `stale-while-revalidate`.** They already carried a
  day's `max-age`; the week of `stale-while-revalidate` behind it means the
  first request after expiry is answered from the edge while the refresh
  happens behind it, instead of making one unlucky user wait out a full origin
  round trip for a byte-identical tile.

### Fixed

* **The OSM import and update jobs no longer print the database password.**
  osm2pgsql quotes its connection string in its errors, and the scripts put the
  password in that string, so any failure wrote it into the job log in the
  console. It is now passed as `PGPASSWORD`. If a job of yours failed this way,
  its log holds the password; rotate it if anyone else can read the console.

* **OSM Update says what's wrong when the middle tables are gone.** On a
  database whose `planet_osm_*` tables were dropped after import, it used to stop
  with osm2pgsql's "Database needs to be imported in --slim mode". It now stops
  before touching anything, says the tables are missing, and lists the ways to
  recover: `UPDATE_MODE=full`, a re-import that keeps the tables, or disabling
  the schedule. `init-replication.sh` does the same check.

## [0.5.0] - 2026-10-01

### Added

* **Build the address index from the console.** "Build Address Index" builds
  the Pelias geocoder from each region's address settings, so street-address
  search no longer needs a hand-run provisioning script as a separate user.

### Fixed

* **A country-sized region now gets its address files.** Adding the United
  States by name used to leave its OpenAddresses files and TIGER states empty,
  so address search had nothing to import; it now lists every state's sources.
* **Typing a street address is fast again.** Queries like "353 5th Ave" took
  about 4 seconds on a large instance; they now answer in a fraction of a second.
* **Street names find the street.** Searching "Elm Street" now leads with the
  street itself instead of roads that merely sit near one.
* **Addresses written with a comma are found.** "3625 Ramos Drive, West
  Sacramento" used to return nothing through `/search`.
* **The address index builds for a whole country.** Street names no longer fail
  on extracts over 1 GB, and a dropped download is retried instead of ending
  the run.

## [0.4.0] - 2026-09-23

### Added

* **A `first-party` plan, for an application the operator runs themselves.**
  Unmetered and unthrottled — every per-minute window and the concurrency caps
  are skipped — and, like `demo`, assigned by an operator rather than chosen,
  so unlimited access is not something an account can grant itself. Usage is
  still recorded at zero credits, so the traffic stays visible in the
  dashboards and to abuse detection. Assign it at `/console/accounts` and give
  the application an ordinary API key.

  This replaces leaning on `BARRELMAN_API_KEY` for the same job. A real account
  key is attributable, revocable on its own, scopeable, and there can be one
  per application; the shared secret is none of those.

### Changed

* **Tile requests are counted in a rate window of their own, at twenty times a
  plan's per-minute limit.** Those limits are shaped for API calls, one request
  and one answer; a map is not that shape — a single viewport is thirty to
  sixty tiles, so a ceiling sized for geocoding was a few seconds of panning,
  after which the basemap arrived in patches as tiles were refused and retried.
  A tile is also the cheapest thing barrelman serves, 1 credit against 12–40,
  so the credit allowance was already the honest budget for it. Free now draws
  6,000 tiles a minute, Developer 18,000, Scale 120,000, and a tile burst
  spends no part of the budget the other endpoints are measured against. Tune
  it with `BARRELMAN_TILE_RATE_MULTIPLIER`.

## [0.3.9] - 2026-09-17

### Fixed

* **Building the map detail indexes no longer holds the API off its port.** They
  shipped inside `create-detail-views.sql`, which the API runs synchronously on
  every startup — and each one scans the whole of `geo_places`, so on a
  continental import the first start after the upgrade sat there for minutes
  with nothing answering. They now live in their own
  `import/create-detail-indexes.sql`, built `CONCURRENTLY` out of band by the
  import or by the new **Build Map Detail Tile Indexes** console task. Missing
  them costs speed, never correctness.

## [0.3.8] - 2026-09-17

### Fixed

* Low-zoom tiles no longer stall the database. Five tile sources read
  `geo_places` with no filter at all, so a tile serialised everything inside it
  rather than the layer's namesake — `parchment_boundaries` at z8 returned
  **83.6 MB in 10.1 seconds**, and z4 and z6 died with a db error after a ten
  second timeout; roads and water at z10 returned 48-69 MB. Because the filter
  was absent they also returned near-identical bytes to one another, so a client
  drawing three of them downloaded the same data three times.

  Those sources are detail overlays, and z14 is where an unfiltered table is
  affordable, so below z14 they now answer `404` instead. Low zoom wants
  generalisation, which a live table query cannot do and which the basemap
  already does. `parchment_boundaries` is the exception: administrative areas
  are few and already indexed for exactly this predicate, so it is served from a
  filtered `admin_boundaries` view and still starts at z4 — z8 went from 83.6 MB
  in 10.1 s to **47 KB in 0.07 s**

* **Rate limiting no longer escalates a busy client into an outage.** Exceeding
  a rate limit returns 429 with a `Retry-After`, which is an instruction: wait,
  then continue. Those 429s were also being counted as abuse strikes, so a
  client that crossed its limit collected 25 of them within seconds and was then
  refused outright for up to half an hour — and because that refusal is *also* a
  429, a client that simply retried kept itself locked out. Rate limiting and
  abuse detection are now separate: only refusals a correct client cannot avoid
  (a bad key, a scope it does not hold, exhausted credits) count towards the
  penalty box.

* **A penalty no longer blacks out an entire account.** Strikes were recorded
  against the account, so one wedged client hammering one endpoint with a
  credential that could not reach it refused every other caller on that account,
  on every endpoint. For a deployment whose busiest consumer is a server-side
  tile proxy, that meant the map went dark because something unrelated asked for
  an admin route. Strikes are now held against the account *at the address that
  earned them* — rotating keys still sheds nothing, which is what the account
  keying was for.

* **`BARRELMAN_IP_RPM` no longer overrides the plan an account is on.** It is a
  backstop against a single abusive host, but at a fixed 3,000 requests a minute
  it sat below what the larger plans sell, and every server-side integration
  presents one address — so it quietly became the real limit. It is now the
  greater of the configured value and the account's own per-minute allowance.
  Anonymous callers are unaffected.

* **Refusals from the penalty box are now recorded.** They return before the
  metering path, so an account being refused every request still showed zero
  rejections in the console — the outage that most needed to be visible was the
  one that left no trace.

* **Tiles are compressed on the way out.** Martin serves them gzipped and
  `fetch()` transparently decompresses, taking the `Content-Encoding` header with
  it, so every tile left the API at roughly twice the size Martin produced — a
  242 KB buildings tile that Martin had already squeezed to 125 KB. A CDN in
  front would re-compress it for the browser and hide the cost on the one hop
  that actually crosses a network: the request filling the edge cache.

* **Parking, tree and street-furniture tiles are no longer a full scan of the
  tile envelope.** These views had no index matching their own predicate, so a
  tile request read every feature in the envelope and discarded what did not
  match: a Tucson z14 parking tile read 18,866 rows to return 436. Partial
  spatial indexes over each view's predicate bring that down to the rows the
  tile actually contains, which matters most on a cold cache, where those
  discarded rows were hundreds of milliseconds of random reads.

## [0.3.7] - 2026-09-16

### Added

* Portolan can now draw **bus** routes, not just rail. Portolan only draws
  buses where a feed names a `streets` extract — the highway layer it snaps bus
  patterns onto — and without one a feed builds rail-only and its buses simply
  never appear. Upstream, that layer comes from Overpass, which takes minutes
  per city and rate-limits bulk callers. The new **Portolan Street Extracts**
  script cuts it straight out of `geo_places` instead: the same OpenStreetMap
  data Barrelman already imported, with OSM way identity preserved one-to-one,
  which is what Portolan's matcher needs. Denver's 134,794 street ways take
  5.8 seconds. Run it for a feed, then a Portolan patch import, and that
  agency's bus network appears on the map. A feed whose window falls outside
  the imported region is reported and skipped rather than drawn onto an empty
  street layer

### Fixed

* Clicking a station on the transit map no longer 404s. A station's identity
  across systems is its transitland stop key — `<feed-onestop-id>:<stop_id>` —
  and that is what the map holds when it opens a station, but
  `/transit/station/:feedId/:stopId` only accepted a `feed_id`, so the map had
  to resolve the station through transit.land's own API instead. That API needs
  a key, and on an instance that gets its transit data from Barrelman there is
  no reason to hold one — so the lookup failed and every station click 404'd.
  The feed segment now accepts either form. A direct `feed_id` match is still
  tried first, so the common path costs no extra query

## [0.3.6] - 2026-09-15

### Changed

* A fresh install no longer arrives with sample regions already configured.
  `north-carolina`, `nyc-metro` and `global` were seeded into the regions store
  on first boot — repo fixtures, not anything an operator chose. On a real
  instance they sit in the console beside the region you actually import, and
  each is a runnable target on the Scripts page, where picking the wrong one
  replaces the entire dataset with one state. Onboarding is now an empty
  Regions page and **Add by name**, which searches the Geofabrik index for the
  region you want. `BARRELMAN_SEED_SAMPLE_REGIONS=1` restores the fixtures for
  development

* A blank `REGIONS` no longer silently means `north-carolina,nyc-metro`. With
  exactly one region configured it resolves to that one; otherwise it fails and
  names the choices, rather than importing two US states nobody asked for

### Fixed

* The global region can now be deleted. The console hid its delete button, and
  for good reason — removing the global row made the store report itself
  unusable, which sent every caller to the baked `config/regions.json` and
  silently resurrected the sample regions. The store is authoritative whenever
  it has rows and `global` is simply optional, so an instance that will never
  import the planet can drop it. `REGIONS=global` without one is now a clear
  error instead of a planet download
## [0.3.5] - 2026-09-14

### Fixed

* A basemap render can no longer take the rest of the stack down with it.
  `PLANETILER_MEMORY` bounds the JVM heap, but the render also holds direct
  buffers and mmaps its sorted features, so the container's real footprint runs
  well above the heap — uncapped, that is charged to the host. A US render on a
  16 GB box drove the machine out of memory and the kernel killed the largest
  resident process, which was MOTIS: transit died for a basemap rebuild, and
  the render died too, two and a half hours in. The new
  `PLANETILER_CONTAINER_MEMORY` sets a hard cgroup cap so an over-large render
  kills only itself. Leave it unset on a dedicated build host

## [0.3.4] - 2026-09-14

### Fixed
* Searching a code or reference no longer returns unnamed features that cannot
  be displayed. The codes layer matches ref-style tags, which unnamed things
  carry freely, and it is the highest-priority source in the result merge — so
  searching "m15" returned three unnamed camp pitches and a parking deck tagged
  `ref=M15`, evicting both the named "M15" and the M15 bus route and leaving
  nothing clickable in the response. Unnamed rows are now excluded from that
  layer, which is the only one that could surface them

## [0.3.3] - 2026-09-14

### Fixed
* Searching for a place no longer returns unrelated bus routes instead of the
  place. GTFS route matching includes a loose trigram branch — the thing that
  lets "harlem line" reach Metro-North's "Harlem" — and across a national feed
  corpus it paired almost any phrase with some route: "Mount Rainier" matched
  "MOUNT ROYAL", "Mountain", "Mountaineer Route" and two more, all scoring
  0.33-0.40. Routes rank above places in the result merge, so those five
  accidents filled an entire five-result response and the mountain never
  appeared. Matches below `BARRELMAN_TRANSIT_ROUTE_MIN_RANK` (default 0.5) are
  now excluded; measured against the live feed corpus, genuine route queries
  score 0.60-1.00 and are unaffected

## [0.3.2] - 2026-09-14

### Fixed

* A misspelled search no longer costs the full statement timeout. Deferring the
  fuzzy trigram layer (0.3.1) fixed well-spelled queries, but a query that
  actually needed it still waited the whole 10 s — the layer's KNN scan reads
  ~215 MB of index, so on an instance whose table dwarfs RAM it is cancelled by
  `statement_timeout` every time, meaning the caller waited 10 s to receive
  nothing extra and got the same hits the precise layers already had. The wait
  is now bounded by `BARRELMAN_SEARCH_TRIGRAM_BUDGET_MS` (default 2500), the
  same treatment the Pelias address wait already had: a warm index still
  supplies typo tolerance, a cold one costs the budget instead of the timeout

## [0.3.1] - 2026-09-14

### Fixed

* Text search no longer stalls for the full statement timeout on a cold query.
  The fuzzy trigram layer — typo tolerance, and the lowest-priority source in
  the result merge — was being issued on *every* search alongside the precise
  layers. Its KNN scan reads roughly 215 MB of trigram index per call, which is
  fast when that index is cached and takes many seconds when it is not; on an
  instance whose table dwarfs RAM that is the usual case, so a cold search spent
  10 s waiting and then silently discarded the trigram result when the timeout
  cancelled it — a slower answer with *fewer* results than not running it at
  all. It now runs only when the precise layers come back short, so a
  well-spelled query never pays for it and a misspelled one still gets it

* A US-scale import built a second GiST trigram index on `geo_places.name` at
  the default signature length, duplicating the `siglen=128` index that
  supersedes it. The planner never once chose it, so it was 5 GB competing for
  page cache against the index that actually serves fuzzy search. It is no
  longer created, and is dropped on existing installs the next time
  `finalize-indexes.sql` runs

## [0.3.0] - 2026-09-14

### Changed

* Street routing no longer caps waypoint spacing at 1,000 km — any two points
  routable over the imported graph now answer (LA to NYC was rejected with
  "Point 1 is too far from Point 0"). Landmark preparation is what makes
  continental queries affordable, and it was already being built

* A full import only overlaps the GraphHopper and basemap builds with the
  database work when the host has the RAM for it (`IMPORT_ENGINE_OVERLAP`,
  default `auto`, threshold 48 GB). On a smaller box the engines build after
  the import instead — GraphHopper's heap running next to Postgres during the
  import otherwise OOM-killed the graph build mid-run

* Computing GTFS walking transfers no longer runs on the API connection pool,
  whose statement timeout cancelled the all-pairs proximity join partway
  through a large import (`canceling statement due to statement timeout` after
  every feed had already imported). It now uses the untimed maintenance
  connection, like the other minutes-long batch queries

* GTFS feed discovery tiles a large region's bounding box before querying
  Transitland, which rejects an oversized bbox with `500 bbox too large` — the
  continental US tripped it, so a country- or continent-scale import fetched no
  feeds at all. State- and metro-sized regions are unaffected (a bbox under the
  area threshold makes one call, as before); feeds straddling a tile edge are
  deduplicated

* A full import overlaps its independent stages instead of running everything
  in sequence. The GraphHopper graph build starts the moment the extract is
  downloaded, and the basemap render runs alongside the post-processing SQL —
  both consume only the PBF, so on a large region the old ordering added their
  entire duration to the wall clock for nothing
* The import's enrichment passes write far fewer row versions: address, hours,
  phone and website extraction collapsed from four table rewrites into one,
  codes and abbreviations from two into one, and parent context and the
  full-text document are computed in the same pass. The query-serving indexes
  are now built once at the end of the import over settled data instead of
  being maintained row-by-row through every enrichment rewrite
* Parent-boundary resolution subdivides admin polygons before the containment
  join, so a place is tested against a small fragment instead of its state's
  full outline. One invalid boundary geometry no longer aborts the pass
* `area_m2` is a generated column computed by Postgres during osm2pgsql's own
  COPY, replacing a post-import statement that at US scale spent ~30 minutes
  computing areas and eleven hours rewriting half the table through live
  indexes. Databases imported before the change are backfilled once, in place
* The import drops the spatial indexes for the enrichment passes and rebuilds
  them with the rest at the end — after the 3D-buildings view, nothing in the
  pipeline reads them, and their per-row maintenance was most of the cost of
  every enrichment rewrite
* The GraphHopper rebuild skips itself when the serving graph was built from
  the extract currently on disk (a port that answers proves the build
  finished), so re-running an import cannot throw away a finished graph.
  `FORCE_REBUILD=1` — also a console toggle — forces the wipe, e.g. after a
  config change. `prepare.lm.threads` guidance documented: landmark
  preparation, not the import, dominates the graph build at continent scale
* The full-text document is built by one SQL function (`build_ts`) instead of
  two hand-synced copies of the same expression, and rebuilds skip rows whose
  document did not change
* The MOTIS extract preparation asks the database whether the extract contains
  any underground platforms before streaming the whole PBF through the repair
  pass — an extract with none gets a verbatim copy in seconds instead of a
  rewrite that grows with extract size
* The OSM import strips provenance and import-bookkeeping tags (`tiger:*`,
  `gnis:*`, `source`, `created_by` and similar — about 16% of all tag bytes on
  the US extract) before storing places. Objects whose only tags were such
  bookkeeping are no longer imported at all
* New database pacing knobs with better defaults: `max_wal_size` rises from
  Postgres's 1GB stock (which forced a checkpoint every couple of minutes for
  the whole of a large import) to 4GB, with `BARRELMAN_DB_MAX_WAL_SIZE`,
  `BARRELMAN_DB_CHECKPOINT_TIMEOUT`, `BARRELMAN_DB_WAL_COMPRESSION`,
  `BARRELMAN_DB_MAINT_WORKERS`, `BARRELMAN_DB_WAL_LEVEL` and
  `BARRELMAN_DB_MAX_WAL_SENDERS` for import-heavy boxes
* The self-hosting docs now describe GraphHopper's memory correctly: heap is
  consumed by the graph build; serving memory-maps the finished graph, so it
  needs free page cache, not `-Xmx`

### Added

* `OSM2PGSQL_FLAT_NODES` puts osm2pgsql's node coordinates in a flat file
  instead of the `planet_osm_nodes` table. Past roughly a country that table no
  longer fits in memory and every way the import assembles costs a disk seek,
  which is what made continent- and planet-sized imports take days. The daily
  diff apply reads the same variable, so replication keeps working. Leave it
  unset for anything smaller — the file is sized by the highest node ID in the
  extract rather than the nodes kept, so a city still produces ~100 GB of it.
  `OSM2PGSQL_CACHE_MB` and `OSM2PGSQL_PROCESSES` are exposed alongside it

### Fixed

* The admin console's tsvector rebuild no longer degrades search. Both console
  paths ("Rebuild tsvectors" and the full migration) carried their own copy of
  the full-text document expression, and it had drifted from the import's: no
  intersection-name expansion, no alias array, no apostrophe stripping. Running
  either after an import silently replaced good tsvectors with worse ones — an
  intersection indexed as "Main Street & Oak Avenue" stopped matching "Main St
  & Oak Ave". Both now call `build_ts()`, the one definition the import uses
* `BARRELMAN_SEARCH_ADDRESS_BUDGET_MS` now actually applies. It was documented
  in `.env.example` but never forwarded to the API container, so setting it did
  nothing
* Transfer prohibitions now cover every platform under a forbidden station.
  A `transfer_type=3` row is declared between the STATIONS a rider recognises
  — the MTA forbids Borough Hall to Jay St-MetroTech as `423` to `A41` — while
  computed walking transfers are between PLATFORMS (`423N` to `A41S`). Matching
  ids exactly let every platform pairing under a forbidden station back in,
  which is precisely the phantom the prohibition exists to stop. Both sides now
  resolve to their parent station, so one row covers all of them. Checked
  against production's own feed: of the 3928 computed rows carried forward,
  every out-of-system Borough Hall/Jay St pairing is dropped and all 613 agency
  transfers survive
* MOTIS runs at `--log-level info` instead of its default `debug`. At debug it
  logged every GTFS-RT entity it could not resolve — `could not resolve
  trip_id`, `unsupported: no "trip_update" field` — once per feed per poll,
  measured at 28 GB/day on a production host. Unresolvable realtime ids are
  normal where a feed's realtime and static halves disagree, and nothing acts
  on the messages
* Container logs are capped at 50 MB per service (three rotations). Docker's
  `json-file` driver is unbounded by default and the engines log forever — a
  timer pair per realtime poll from MOTIS, a line per request from GraphHopper
  — which had grown to 21.5 GB and 1.5 GB on a production host, on the disk
  that also holds the OSM database. Only MOTIS was capped before; every
  long-running service is now. Docker applies log options at container
  creation, so an existing deployment must recreate its containers
  (`docker compose up -d --force-recreate`) for the cap to take effect, and
  should truncate what has already accumulated. `self-hosting/troubleshooting`
  covers both

## [0.2.26] - 2026-09-14

### Added

* Intermodal routing takes `requireBikeTransport`, which keeps only trips that
  allow bike carriage — for BIKE on both ends. The response metadata confirms
  the enforcement, so a caller can tell "no bike-friendly trip exists" apart
  from "the filter was never applied"
* Unstated GTFS `bikes_allowed` now defaults to "allowed" at import time
  (`import/inject-bikes-allowed.ts`). GTFS has three states — no information,
  allowed, not allowed — but MOTIS collapses them to a boolean and reads "no
  information" as no. Most agencies omit the column, so carriage looked
  prohibited everywhere and `requireBikeTransport` returned nothing at all: of
  the feeds we import, only two declared a single bike-carrying trip between
  them. An explicit "not allowed" is left alone, so a feed that really does
  forbid carriage stays the authority on its own services. Buses are left
  unstated — most carry only a folding bike or a two-slot front rack, neither
  of which GTFS can express, and guessing "allowed" routes riders onto a bus
  that will turn them away
* Itineraries now report `farePayments` — how many separate fares a trip
  charges, which is not the same as the number of legs. MOTIS groups legs into
  fare transfers using the feeds' GTFS `fare_transfer_rules`, so a subway change
  inside the gates is one payment across two legs while stepping out to another
  operator is two. Reported only where the feeds actually publish fare data;
  with none, MOTIS still emits one empty group per leg and reading that as "a
  fare per leg" would be inventing a price out of a coverage gap
* Itineraries are ordered preferring fewer fare payments where the time cost is
  small (within ten minutes), rather than on duration alone. The router is
  Pareto-optimal over time and transfers, and fare is neither — MOTIS prices an
  itinerary *after* routing it — so a trip charging two fares could outrank one
  charging one and arriving at the same minute. The ordering only chooses among
  itineraries the router already returned, so it can never surface a slower trip
  than before

### Fixed

* Computed walking transfers are now **merged** into a feed's `transfers.txt`
  instead of replacing it. The file is the only authoritative record of which
  station pairs sit inside fare control: the MTA declares 613 transfers and
  connects Borough Hall to Jay St-MetroTech in none of them, because walking
  between them means leaving the paid area and paying again. Overwriting that
  with "every stop pair within 500m, timed by GraphHopper" asserted the very
  transfer the agency spent the file denying. The agency's rows now win, a pair
  the feed forbids (`transfer_type=3`) is never re-added, and computed rows only
  fill pairs nobody has spoken about. **Re-run the GTFS import** on instances
  that imported before this to restore the agency transfers it discarded
* Walking transfers are no longer computed for pairs a feed forbids. A
  `transfer_type=3` row is a fare gate, and routing the walk anyway burned a
  GraphHopper call per pair to produce a transfer the merge then discarded.
  Prohibitions are declared between parent stations while the pairs are
  platforms, so both sides resolve to their parent — one prohibition covers
  every platform pairing under it

## [0.2.25] - 2026-09-07

### Fixed

* `/transit/trip-stops` searches every TripUpdate feed a GTFS feed publishes.
  MTA New York City Transit lists nine subway line groups plus the bus feed on
  one row, and only the first was read — so a subway trip's stop times came
  back empty

## [0.2.24] - 2026-09-07

### Fixed

* A route's live vehicles are its own trains only. "Related routes" meant
  "same colour", so asking which trains were on the 4 answered with the 5s
  and 6s as well — a whole trunk line's fleet on one line's map. Now only a
  line's express working counts as the same line (the `6X` for the `6`)
* `/transit/trip-stops` names each stop's parent station, so a caller listing
  stations can line a run's times up against a feed that predicts against
  platforms

## [0.2.23] - 2026-09-07

### Fixed

* Departure boards drop the runs a skip alert disowns. A station closed for
  a parade until 9pm listed 2s "in 5 minutes" — the schedule plus realtime
  never removes a planned skip, only the agency's alert says it. Each run is
  judged at its own time, so the trains after the window stay: their times
  are what tell a rider when the station reopens. Applies to every consumer
  of `/transit/departures` — widgets, transfer boards, anything

## [0.2.22] - 2026-09-07

### Fixed

* `/transit/alerts` asked about a platform now matches alerts naming its
  station, and the other way around. Agencies inform stations ("238") while
  boards and pages hold platforms ("238N"); exact-id matching made a "trains
  skip this stop" alert invisible on the very stop page it was about
* `/transit/departures` names each board's GTFS parent station, so a caller
  holding a board can join it to the alerts about its stop

## [0.2.21] - 2026-09-07

### Fixed

* `/transit/route-vehicles` and the map's vehicle layer report the subway
  fleet that is actually running. The MTA prunes passed stops from a
  TripUpdate, so most trips carry nothing to interpolate a position between
  and were dropped outright — 2 of 34 4-trains survived one afternoon. The
  VehiclePosition entities the same feed publishes now anchor the rest,
  placed along the run in from the station before using the route's own
  stop order
* Realtime positions read the time from the FEED's header rather than the
  host clock. A server running ten minutes slow saw every arrival as further
  off and every departure as still to come, which alone cut those 34 trains
  to 8
* `/transit/alerts` no longer answers with another railway's notices.
  Metro-North numbers a route `4`, the LIRR numbers one `4`, the subway's 4
  is the Lexington Av express, and the MTA files all three through one feed
  — so "LIRR trains run on a weekend schedule" landed on the subway's page.
  The agency that owns a feed's stops is now the only one whose ids count

## [0.2.20] - 2026-09-07

### Added

* Each stop on `/transit/route-detail` names its GTFS parent station. GTFS-RT
  alerts inform stations, not platforms — the MTA's "4 runs local" names stop
  `237` while route detail carries `237N` — and the parent is the join between
  the two

## [0.2.19] - 2026-09-07

### Fixed

* `/transit/route-detail` no longer lists stops a route only reaches on a
  reroute. A feed's `stop_times` is the union of everything the route has ever
  been scheduled to do, so the MTA's R arrived carrying seven stations it
  reaches on one trip out of 735 — three on Second Av, three on the West End
  line. `gtfs_trip_patterns` now records how many trips run each pattern, and a
  stop kept by fewer than three of them, and by under 1% of the route's
  busiest, is dropped. Feeds imported before this ship with no counts and are
  left untouched until re-imported or backfilled with
  `import/backfill-trip-patterns.ts`

* `/transit/route-detail` no longer drops a stop whose name is shared with
  another station on the same route. It collapsed its stop list by name, so the
  R lost 36 St and 86 St in Brooklyn to the Queens Blvd 36 St and the Second Av
  86 St, and the 5 lost Gun Hill Rd and Pelham Pkwy on the Dyre Av branch to
  the White Plains Rd stations of the same names. It now collapses by station

### Changed

* A release now deploys itself. The pipeline's last job reaches the host over
  the tailnet, waits for the console's job queue to go idle, recreates
  `barrelman` and `barrelman-ops`, and fails if the health check does not come
  back — so a release lands in minutes instead of whenever the hourly poll
  happens to notice, and never in the middle of an import. It only recreates the
  services it names, so a deploy can no longer bounce the database as a
  dependency. Unconfigured (no deploy secrets) it does nothing and Watchtower
  goes on doing what it did; see `docs/development.md`

* The `barrelman` API carries the same Watchtower pre-update gate the database
  and the worker already had. It was the one container an update could restart
  mid-import: `kind:'internal'` jobs run inside it, and the MOTIS rebuild
  generates its config with `docker exec barrelman` while the job is running

## [0.2.18] - 2026-09-06

### Added

* `GET /transit/resolve-route` turns a bare GTFS `route_id` plus a coordinate
  into the `(feedId, routeId)` pair every other transit endpoint is keyed by.
  A route id is only unique within its feed — "2" is the New York subway's
  Seventh Avenue express here and the Long Island Rail Road's Ronkonkoma
  branch twenty miles east — so callers holding an id off a map tile pick the
  feed whose stops lie nearest the point, with an optional mode class
  (`metro`, `bus`, `ferry`, …) to break the remaining ties

## [0.2.17] - 2026-09-04

### Fixed

* Lines named sideways now match: "M60" finds M60-SBS (a decorated short name),
  "harlem line" finds Metro-North's "Harlem", "east river ferry" the NYC Ferry
  "East River", and "flixbus" a carrier whose route names are all destinations —
  short names match up to a separator, the mode-word-stripped phrase is tried
  against long names, and agencies join the haystack

* A line's own track no longer buries it. Every mapped segment of a railway
  carries the line's name ("Hempstead Branch" ×40), and at full rank they
  crowded out the one result a rider wants; rail infrastructure is now demoted
  like roads, and segments or relations named after a returned line are
  dropped as duplicates. Stations keep full rank

* The same line filed in several feeds appears once — the MTA carries all 307
  bus routes in each borough's feed, so "M60" answered twice

## [0.2.16] - 2026-09-04

### Fixed

* Typing a single character finds a transit line. Autocomplete used to return
  nothing below two characters — a guard against 1-character prefixes scanning
  the whole place table — but one character is exactly how riders name lines.
  A micro-query now runs only an indexed exact short-name lookup on GTFS
  routes, so "7" returns the 7 and "q" the Q in a couple of milliseconds,
  ranked nearest-system first

* Abbreviations match in both directions. Search demanded every query word
  appear verbatim in a name, so "franklin ave medgar" missed Franklin
  Avenue-Medgar Evers College and "82 st jackson heights" missed 82 St-Jackson
  Hts. Each query word now expands to every spelling of itself — ave/av/avenue,
  heights/hts, 42/42nd — using the same table that reconciles station names, so
  the two folds cannot drift apart. Expansion only ever adds matches

## [0.2.15] - 2026-09-04

### Added

* Search now returns transit lines and stops. A text query matches GTFS routes
  by short name ("7 train", "route 40") and long name ("Flushing Local");
  the hits carry `kind: 'transit_route'` and a `transit` object with the
  `feedId`/`routeId` pair every `/transit` endpoint is keyed by, plus mode,
  colours and agency. GTFS stops surface only where OSM doesn't already cover
  them: portolan's stop→OSM index (`stops.json`) is loaded into the new
  `portolan_stop_links` table at startup and after every portolan sync, linked
  stops defer to their OSM place, and a same-name stop within 250 m of an OSM
  station in the same results is dropped too. OSM `type=route` relations that
  duplicate a returned GTFS line are removed the same way. No setup: the
  schema, indexes and route centroids build themselves at startup

## [0.2.14] - 2026-09-03

### Added

* `/tiles/portolan/{feed}/stops.json` — the join from a feed's GTFS stop ids to
  the OSM object each one actually is, keyed `<feed-onestop-id>:<stop_id>`.
  Portolan has written this file next to every pyramid since 0.4.4, but nothing
  served it, so the only way for a client to turn a stop id into a place was to
  search by name and coordinates — which cannot tell New York's three Chambers
  St stations apart, and picks the wrong one. A feed built before the index
  existed has no file and answers 404, which callers already treat as "fall
  back to what you did before"

### Fixed

* The MOTIS rebuild no longer fails on a region the operator has switched off.
  `scripts/rebuild-motis.sh` generates the MOTIS config inside the API
  container, but `REGIONS` was named only for `barrelman-ops`, so the API fell
  back to the built-in dev pair `north-carolina,nyc-metro`. That went unnoticed
  while both were enabled and became a hard failure the moment either was
  disabled — and it struck at the very end, after the portolan sync it follows
  had already spent its hour. The API is given `REGIONS` too

## [0.2.13] - 2026-09-03

### Added

* Each board on `/transit/departures` reports its feed's transit.land onestop
  id as `stop.feedOnestopId`. Barrelman's feed ids are local to its own
  database, and everything the wider world publishes about a feed is keyed the
  way the world keys it — portolan's station index among them, whose keys are
  `<onestop>:<stop_id>`. A caller holding `("5", "M21")` had no way to join to
  any of it. Omitted for a feed with no onestop id, rather than invented

### Fixed

* A station added to a board by `transfers.txt` carries its own name and
  position instead of being left blank for MOTIS to fill in. A connecting
  station with no departures in the window came back nameless and at 0,0 — so
  it could not be labelled in a list, let alone linked to

## [0.2.12] - 2026-09-03

### Fixed

* A search no longer waits half a minute for an embedding service that is not
  there. The query embedding used the same 30-second timeout as the offline
  batch importer, which on the request path is not a timeout but an outage: an
  instance without Ollama running answered every semantic search in exactly 30s
  — the search itself finished in milliseconds and then sat waiting for a vector
  that was never coming, long enough that callers gave up first and the request
  failed outright. A query now waits two seconds, and a refusal is remembered
  for a minute so a burst of searches does not each pay for it. Batch embedding
  keeps the long timeout, which is correct for work that runs offline

## [0.2.11] - 2026-09-03

### Added

* `/transit/departures` takes `transfers=true` and returns a board for every
  station `transfers.txt` joins to this one under a different name, each marked
  `stop.via: 'transfer'`. A connection is more useful with its times than
  without: a rider changing at Chambers St wants to know when the 4 actually
  leaves Brooklyn Bridge–City Hall, not merely that it can be reached. Boards
  for the station itself are unmarked, so the two can never be confused

## [0.2.10] - 2026-09-03

### Fixed

* A station only groups with others of the same name. `complex=true` folded in
  everything `transfers.txt` reached, which is a free walk rather than one
  station: Borough Hall took in Court St and reported the N and R as departing
  from Borough Hall. Same name is what one drawn symbol over one station means
  — the six "Canal St" stations still merge, Court St is a transfer again.
  Names are compared within a feed on case and punctuation only, not the looser
  fold used to reconcile a feed against OSM, so anything not plainly the same
  station stays a transfer

## [0.2.9] - 2026-09-02

### Fixed

* A station only groups with others of the same name. `complex=true` folded in
  everything `transfers.txt` reached, which is a free walk rather than one
  station: Borough Hall took in Court St and reported the N and R as departing
  from Borough Hall. Same name is what one drawn symbol over one station means
  — the six "Canal St" stations still merge, Court St is a transfer again.
  Names are compared within a feed on case and punctuation only, not the looser
  fold used to reconcile a feed against OSM, so anything not plainly the same
  station stays a transfer

### Fixed

* `/transit/routes` caps nearby lines at six, nearest train first, and takes a
  `nearbyLimit` to change that. The radius alone never bounded the list: two
  hundred metres of Lower Manhattan holds twenty-five distinct lines, so Rector
  St answered with the 1 fifty metres away and then every Staten Island express
  bus and commuter coach passing the corner — SIM1, SIM1C, SIM2, SIM4C, SIM15,
  SIM32 and the rest. The cap runs after the sort, which is route type before
  distance, so what survives is the nearest train rather than the nearest bus
  stop
* Removing data no longer triggers a full re-derivation of every search column.
  Startup compares the row count against the one recorded when enrichment last
  completed and re-enriches when they differ by more than 10%, which could not
  tell a prune from a re-import: dropping one region from a two-region instance
  moved 27M rows to 19.4M, and the 28% fall queued a rewrite of `codes`,
  `name_abbrev` and `ts` that nothing needed, since the surviving rows keep the
  values they already had. Worse, it never finished — each backfill is a single
  statement, so a container restart rolled the whole thing back and the next
  boot began again, holding transactions long enough to block index maintenance
  for as long as it ran. Only growth counts as a re-import now
## [0.2.8] - 2026-09-02

### Added

* `/transit/route-detail` reports the other lines available at each stop on the
  route, so a stop row can draw its connections the way the Transit app does —
  Union Square on the N showing Q and R and W beside it, and the 4, 5, 6 and L
  a passageway away. Lines that call at the stop are marked `station` and ones
  transfers.txt reaches from it `transfer`, so a caller can tell a train on this
  platform from a walk across the interchange. The route being viewed is left
  out. One query for the whole route, not one per stop

### Fixed

* `RouteDetailResponse` declares `bikesAllowed`, which it has been returning
  since the field was added without ever saying so in its type

## [0.2.7] - 2026-09-02

### Added

* OSM Update, Check for GTFS Updates and Import GBFS Systems take a Regions
  override, the same one Full OSM Import and Download GTFS Feeds already had.
  Every script that resolves regions can now be pointed at a different set for
  one run, from the console, without editing the server's `.env` and restarting
  ops. That matters most when the two disagree: naming a region in `REGIONS`
  that has been switched off in the console makes the resolver refuse — by
  design, since silently importing a disabled region would be worse — and
  without an override the only way out was a shell on the host
* `/transit/routes` takes `complex=true`, which treats the whole interchange as
  one station: every line in it comes back as `via: 'station'` instead of the
  connecting ones being filed under `transfer`. It is the counterpart to the
  same flag on `/transit/departures` — a tap on the single symbol a map draws
  over an interchange is a question about the interchange, so Brooklyn
  Bridge–City Hall answers 4 5 6 J Z rather than 4 5 6 with the J and Z listed
  as connections. Tapping one station of the group keeps the split
* The three portolan sync scripts take a **Parallel feed builds** setting,
  passed to `portolan sync --jobs`. Portolan otherwise sizes its own
  parallelism from CPU count, with no view of what else the host is running,
  and charts are memory-heavy: on a machine that also serves the API, four
  concurrent charts can take all the RAM. What that looks like is worth
  knowing, because it does not look like a crash — the kernel keeps running,
  so the host still answers pings and still completes TCP handshakes on every
  open port, while nothing in userspace gets scheduled and even SSH hangs at
  the banner. Blank still means portolan's default; set 1 or 2 where memory is
  thin. Also note that stopping the ops worker gracefully *requeues* the
  running job by design, so a job has to be cancelled before the worker comes
  back or it starts over

### Fixed

* Feeds whose realtime trip ids do not match their schedule trip ids now
  resolve. MOTIS matches realtime trips by exact trip_id, so where an agency
  publishes the two in different id spaces nothing resolves and the feed serves
  schedules with no realtime — MTA's subway drops a schedule-version prefix
  (`ASP26GEN-1038-Sunday-00_000600_1..S03R` in the schedule against
  `000600_1..S03R` on the wire), and every subway departure came back
  `realTime: false`. The import now samples each feed's own realtime data,
  tries a set of candidate id transforms against it, and rewrites the schedule
  only where one measurably resolves more trips. There is no list of affected
  agencies to maintain: a feed that already resolves is measured as such and
  left untouched, and a transform that stops working is caught on the next
  import. Against the seven live MTA subway feeds it finds the prefix strip on
  its own and takes 495 of 705 sampled realtime trips from unmatched to
  matched. The rewrite is skipped, with the reason printed, when the sample is
  too small to judge or when it would leave two trips running the same day
  sharing one id
* Re-running the GTFS import no longer empties `gtfs_feeds.rt_urls`, which took
  realtime down for every feed rather than just one. Importing a feed clears its
  row before writing the new one, so anything the importer did not itself carry
  was dropped — and RT URLs come from `import/backfill-rt-urls.ts`, not from the
  import. The next `scripts/rebuild-motis.sh` then baked a config with no `rt:`
  section at all, and nothing along the way reported an error. The importer now
  carries the stored values forward, `--skip-download` included, where the same
  bug also overwrote each feed's onestop id, name and URL
* `generate-motis-config.ts` warns when it writes a config that has feeds but no
  realtime URLs, instead of reporting success. Recovering from one takes a full
  `motis import`; restarting MOTIS keeps serving the config baked into the
  dataset
* Feed ZIPs are written compressed. Every step that rewrote one — the GTFS-Flex
  strip, the transfers injection, the Fares v2 conversion — re-serialized it
  uncompressed, taking the subway feed from 5.6 MB to 43 MB on the volume MOTIS
  imports from
* MOTIS is handed only the GBFS systems inside the regions an instance imports,
  rather than the whole catalog. `gbfs_systems` keeps every system the operator
  directory lists — the stations are filtered by bbox, the systems are not — and
  MOTIS polls every feed it is given for the life of the process. A New York
  instance was polling 1345 live feeds to serve 2, and reporting itself
  unhealthy for the whole time, its health endpoint being an AND over all of
  them. A global instance still gets everything, as does one whose regions
  declare no usable bounding box
* `/health` no longer reports transit as down when MOTIS is merely degraded.
  MOTIS answers its health endpoint with a flag per updater and only returns
  200 when every one is true, so an instance whose GBFS feeds failed to load
  replies `400 {"rt":true,"gbfs":false}` while serving stoptimes queries
  normally. That was read as an outage, which took the whole transit endpoint
  group off `/health` and lit the console red over a working timetable. A
  subsystem report now counts as up and names what is degraded; a status with
  no such report is still unavailable

## [0.2.6] - 2026-09-02

### Added

* `/transit/departures` takes `complex=true` and returns a board for every
  station the agency's transfers.txt joins to the resolved one, rather than
  only that station. This is what a merged station label on a map stands for:
  New York draws four separate GTFS stations named "Canal St" — Q01 (N/Q), M20
  (J/Z), 639 (4/6/6X) and R23 (N/R/W) — as a single symbol, and tapping it asks
  about all four rather than whichever was nearest the tap. One hop, not a
  transitive closure, so it wanders around an interchange and not down a line;
  capped at eight stations
* `/transit/routes` takes `lat`/`lng` (and an optional `radius`, default 200 m)
  and additionally reports `via: 'nearby'` lines — stops within walking
  distance that the feed does not join to this station. This is how a subway
  station's bus connections are found at all: `transfers.txt` is scoped to a
  single feed, so no file in either the subway's or the bus operator's feed can
  reference the other, and proximity is the only signal left. Nearby rows carry
  `distanceM`, are folded to one row per line and agency (several overlapping
  feeds cover the same New York buses, so the M22 otherwise arrives three
  times), and say nothing about whether the connection is free

## [0.2.5] - 2026-09-02

### Fixed

* A departure board never carries a neighbouring station's runs. MOTIS answers
  a stoptimes query with every stop that shares the requested stop's name, so a
  board for the Chambers St J/Z platform arrived with the 1, 2, 3, A and C of
  the unrelated Chambers St 200 m away. Those were already dropped once the
  caller identified the station; now every board is filtered to the stop it
  names, including a plain nearby-stops lookup

## [0.2.4] - 2026-09-02

### Added

* `/transit/departures` takes a `name` parameter — the place's own name — and
  uses it to identify which station a set of coordinates belongs to. A stop
  whose name matches claims the board even when another is nearer, and the
  board is then reported for that station alone
* Every route from `/transit/routes` now carries `via`: `station` for a line
  that calls there, `transfer` for one reachable at a connecting station
  without leaving the paid area — the J and Z at Chambers St, from Brooklyn
  Bridge–City Hall. Station lines are listed first. A transfer a fare rule buys
  rather than a walk between platforms is not in `transfers.txt` and is not
  reported

### Fixed

* A departure board opened on a subway station showed the lines of whichever
  stop happened to be nearest, which is not always the station itself. The
  Brooklyn Bridge–City Hall stop_position sits 37.8 m from the Chambers St
  platforms and 52.2 m from its own, so its board filled with the 1, 2, 3, A
  and C from an unrelated complex 200 m away and listed its own 4, 5 and 6
  last, if at all. Naming the place now settles which station it is
* A station's departures are no longer listed twice. The board was built by
  asking MOTIS about each platform, and MOTIS answers every platform with the
  same station-level list — so each train appeared once per platform ("Now,
  Now"). It is now asked once, at the GTFS parent
* Departures are filtered to runs that actually call at the station. MOTIS
  resolves a stoptimes query to every stop sharing the requested stop's name,
  and New York has two unrelated Chambers St complexes 200 m apart

## [0.2.3] - 2026-08-31

### Fixed

* A slow query no longer kills the ops worker and the job it is running. The
  log-flush, heartbeat and cancel-check timers each talked to Postgres on a
  schedule with their rejections unhandled, which Bun treats as fatal — so
  `canceling statement due to statement timeout` on an *log line insert* took the
  whole worker down. A basemap render lost its parent that way mid-run: the
  planetiler container was left orphaned, and the console reported the job failed
  after forty minutes of work that had in fact succeeded. All three now log and
  continue, none of them being worth a job. A genuinely unreachable database
  still stops the job, through the heartbeat timeout that marks it failed
* A basemap rebuild that is killed rather than exited no longer disables every
  later one. The single-flight lock is released by an `EXIT` trap, which cannot
  run on `SIGKILL` — what a container restart delivers — so the lock directory
  outlived its holder and every subsequent run took the "already running" branch
  and exited 0. The console showed a green job that had rendered nothing. A lock
  older than six hours, well beyond the longest render, is now reclaimed with a
  warning instead of obeyed
* A replication update can leave the OSM extract with ways referencing nodes
  that are no longer in it. MOTIS then fails outright with `unable to import:
  invalid location`, an hour after the update reported success — and GraphHopper
  does something worse, building a graph that silently omits the affected ways,
  so street routing loses roads with nothing in the logs to say why. Geofabrik
  clips its diffs to one region's polygon, so on a
  merged multi-region extract a node deleted in the followed region is dropped
  while a neighbouring region's ways still reference it; patching cannot repair
  that. `update-osm.sh` now verifies the patched extract before the rebuilds
  that consume it, and refuses to run them on a damaged one, naming
  `UPDATE_MODE=full` as the repair. `rebuild-motis.sh` points at the same
  diagnosis when an import dies this way

### Added

* The console sidebar shows the version of the instance it is talking to, below
  the sign-out button. `/admin/config` now reports the version from
  `package.json` — what the release pipeline tags from — rather than a hardcoded
  literal, which had drifted to a 0.4.0 that was never released

## [0.2.2] - 2026-08-31

### Fixed

* Rebuild Basemap now renders successfully. Planetiler reads the archive format
  from the output file's last extension, and the script staged its render as
  `basemap.pmtiles.next` — so every run died during argument parsing with
  "Unsupported format next", before reading a single OSM block. The staging file
  is now `basemap.next.pmtiles`. The existing basemap was never at risk: the
  failure path leaves it in place, so instances have been serving an archive
  that simply stopped following the data
* `rebuild-motis.sh` now checks that the import will actually see the feed ZIPs,
  instead of quietly rebuilding from a stale copy. It locates them by inspecting
  the motis service for a `/data/gtfs` bind mount, and simply omitted the mount
  when there wasn't one — but `/data/gtfs` still resolves inside the gtfs-data
  volume, so on an instance missing that bind the import found whatever old
  feeds lived there, succeeded, and reported fresh schedules. The check counts
  the ZIPs the import container will see, warns and names the missing compose
  line when it falls back to the in-volume copy, and refuses when there are none
  at all. Like the existing feed-count guard it runs before the current dataset
  is moved aside, so a misconfigured instance costs nothing

## [0.2.1] - 2026-08-31

### Added

* A `buildings_3d` tile source, carrying building outlines and `building:part`
  polygons with the `hide_3d` flag that separates them. OpenStreetMap maps a
  detailed building twice — an outline covering the whole footprint and parts
  inside it holding the real heights — and a stock OpenMapTiles basemap carries
  no way to tell one from the other, so a 3D client draws both and every
  part-mapped building comes out doubled and z-fighting. The source also carries
  wall and roof colour, the latter having no field in the OpenMapTiles schema at
  all
* The PMTiles basemap is re-rendered whenever an import or an OSM update moves
  the extract, so it stops being the one output that never followed the data.
  Martin queries every `postgres:` source live, so a replication diff reaches
  those tiles at once, but `basemap` is a static archive — the database and the
  routing graph moved while the map went on showing whatever planetiler last
  rendered by hand. It is always a full re-render: PMTiles is write-once, with
  absolute directory offsets and content-deduplicated tiles, and planetiler has
  no incremental mode. A couple of US states take a few minutes, which is
  cheaper than the machinery incremental tiling would need. Gated on
  `REBUILD_BASEMAP`, and skipped outright on an install that has no basemap
* Scripts that chain into other scripts say so in the console. An OSM update
  also rebuilds the routing graph and the basemap, and a GTFS check rebuilds the
  MOTIS dataset — all of which the Scripts page rendered as a single step, so
  the only way to learn what a run would touch was to read the shell. The card
  now badges its follow-ups and the run dialog lists them with the conditions
  under which each is skipped

## [0.2.0] - 2026-08-30

### Added

* Each account's usage is visible from the console's accounts page — the current
  billing cycle broken down by endpoint group and by key, a lifetime total
  beside it, and the account's API keys and moderation history in the same
  place. An account that was abusive last month reads as spotless through a
  cycle window, which is why the lifetime figure is there
* Accounts can be deleted outright, not only suspended. Deleting erases the
  account's keys, usage, credit ledger, abuse signals and its own moderation
  history, so it is the answer to "remove me" rather than to a troublesome
  customer — suspension remains the reversible option, and the one that keeps a
  record. The console asks for the address typed back and the API checks it;
  your own account and the last remaining administrator are both refused

## [0.1.0] - 2026-08-28

First tagged release. Barrelman has been running in production for some time;
this is the point at which its images stop being "whatever was last pushed to
main" and start carrying a version you can pin to and roll back from.

### Added

* **Search** over an OSM extract — full-text, trigram, abbreviation and optional
  semantic vector matching in one pipeline, with point-radius and
  route-corridor modes
* **Geocoding**, forward and reverse, backed by Pelias where it is deployed
* **Brand search**, resolving chains and franchises against a brand catalog
* **Places** by OSM id, with the spatial relationships around them — which areas
  contain a point, and what an area contains
* **Vector tiles** through Martin, from the same extract everything else reads
* **Routing** for car, bike and foot through GraphHopper, with elevation and
  path detail
* **Transit** — trip planning through MOTIS, plus live GTFS-RT vehicles,
  departures, stops and route detail
* **GBFS** — shared bike and scooter systems, and live station availability
* **Accounts, API keys and metering** — per-key scopes and origin restrictions,
  credit-based quotas, plans, and usage the account holder can see
* **Abuse controls** — six layers of throttling, automated detection that raises
  signals rather than banning anyone, and moderation with an audit trail
* **Admin console** — imports, migrations, a serial job queue with live logs,
  scheduled jobs, region management, data metrics and downstream service health
* **Self-hosting documentation** at [docs.barrelman.dev](https://docs.barrelman.dev),
  covering install, import, configuration and the failure modes operators hit

### Notes

Billing is gated on a signed licence and is not part of a self-hosted
deployment. Everything above is not.
