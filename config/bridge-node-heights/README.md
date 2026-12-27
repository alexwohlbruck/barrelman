# Bridge node heights

Heights of bridge decks measured from public lidar, for bridges whose nodes
have no `ele` in OSM and which the rules get wrong by more than 1 m. "Load
Bridge Node Heights" (`import/load-bridge-node-heights.ts`) puts them in the
table `bridge_node_heights`, and a deck stands on them as on `ele`.

An `ele` in OSM comes before the height here. A height counts only while a
bridge still has a vertex at exactly its `lng`, `lat`: move the node in OSM and
it drops out.

## `us.csv`

| Column | Meaning |
|---|---|
| `node` | The OSM node. |
| `way` | A bridge way it is on. |
| `lng`, `lat` | Where the node lay on 27 December 2026. |
| `ele` | The deck's height there, in metres above EGM96, as OSM defines `ele`. |
| `source` | The lidar survey it was measured from. |

The surveys are all from the USGS 3D Elevation Program, in the public domain
(U.S. Government work), on the vertical datum NAVD88. A height is raised by
GEOID18 − EGM96 at the node, as `config/geoid/` has it.

| `source` | Flown | Where |
|---|---|---|
| `NY_NewYorkCity` | 2017 | New York |
| `USGS_LPC_IL_4County_Cook_2017_LAS_2019` | 2017 | Chicago |
| `USGS_LPC_DE_DelawareValley_HD_2015_LAS_2017` | 2015 | Philadelphia and Camden |
| `OR_OLCMetro_2019` | 2019 | Portland, Oregon |
| `TN_DavidsonCo_1_2022` | 2022 | Nashville |
