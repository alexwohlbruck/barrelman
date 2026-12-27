# Bridge clearances

The room for ships charted under road bridges, read by
`src/lib/bridge-decks/charted.ts` where OSM gives a bridge no height.

## `us.csv`

One row for each US bridge over water that needs a navigation permit:

| Column | Meaning |
|---|---|
| `lng`, `lat` | A point on the bridge. It does not say where along it the channel is. |
| `clearance` | Metres over the water, at the datum of the bridge's permit. The bridge closed, for one that opens. |
| `length` | The bridge's length, in metres. |
| `structure` | State code and structure number. |
| `carries` | The road, as the inventory has it. |

Source: National Bridge Inventory, Federal Highway Administration, from the
National Transportation Atlas Database of the U.S. Bureau of Transportation
Statistics. Public domain (U.S. Government work). Items 38 (navigation
control), 39 (vertical clearance) and 116 (a lift bridge's clearance closed) of
the Recording and Coding Guide (FHWA-PD-96-001).

Left out: records with no clearance (0, or a run of nines), and those no US road
bridge has, over 69.5 m. About one in twelve. Some of the rest are wrong too: a deck
takes no clearance it could not climb to from its ends.

`bun run scripts/build-bridge-clearances.ts` builds the file again. Do so when a
new year's inventory is out.
