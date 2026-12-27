/**
 * Declarative catalog of every runnable script/task in barrelman.
 *
 * This manifest is the single source of truth for the admin console: it drives
 * the "Scripts" UI (what buttons exist, what parameters each takes, which ones
 * are destructive) and the job runner (how to actually execute each task).
 *
 * The whole manifest is serialised to JSON and sent to the browser, so it must
 * stay PURE DATA — no functions. Execution behaviour is expressed declaratively
 * via the `exec` field:
 *   - kind:'process'  → spawn `command args...` (bash / bun / psql), stream logs
 *   - kind:'internal' → call a server-side handler (see job-runner.service.ts),
 *                       used for SQL run in-process via the existing db client
 *
 * User-supplied parameters are applied three ways (`apply`):
 *   - 'flag'       → appended as `--name value` (or bare `--name` for booleans)
 *   - 'positional' → appended as one argv element (or one per item, for `multiple`)
 *
 * Every value is checked against its param's type and `format` first; see
 * `validateParams()` in services/job-invocation.ts.
 *   - 'env'        → merged into the child process environment
 */

export type ScriptCategory =
  | 'osm'
  | 'transit'
  | 'gbfs'
  | 'search'
  | 'routing'
  | 'database'
  | 'config'

export type DangerLevel = 'safe' | 'caution' | 'destructive'
export type ParamApply = 'flag' | 'env' | 'positional'
export type ParamType = 'string' | 'number' | 'boolean' | 'select'

/**
 * What a `string` param may contain. `validateParams()` in
 * services/job-invocation.ts checks every value against it before a job is
 * enqueued or run, so a console field can never smuggle a flag or a path into
 * a script's argv.
 *
 *   - identifier  (the default) letters, digits and `_ . : @ + ~ -`
 *   - identifiers a comma-separated list of identifiers
 *   - region      a region key: lowercase letters, digits, dashes
 *   - regions     comma-separated region keys
 *   - path        a relative path under the working directory: no `..`, not absolute
 *   - bbox        `w,s,e,n` in degrees; negative values allowed
 *   - date        `YYYY-MM-DD`
 *   - text        one line of free text, such as a search term
 *   - decimal     a non-negative number, for a field kept as text so it can hold 0.02
 */
export type ParamFormat =
  | 'identifier'
  | 'identifiers'
  | 'region'
  | 'regions'
  | 'path'
  | 'bbox'
  | 'date'
  | 'text'
  | 'decimal'

export interface ScriptParam {
  name: string
  label: string
  type: ParamType
  apply: ParamApply
  /** For `string` params. Defaults to `identifier`. */
  format?: ParamFormat
  /** For `number` params: accept a fraction. Integers only otherwise. */
  decimal?: boolean
  /**
   * Accept a value starting with `-` (a negative number). Off by default,
   * since such a value is read as an option by most argument parsers. A `bbox`
   * allows it regardless.
   */
  allowDash?: boolean
  /**
   * For `positional` params: a whitespace-separated list, each item its own
   * argv element and each validated on its own. Without it the whole value is
   * one argv element.
   */
  multiple?: boolean
  /** Override the emitted flag (defaults to `--<name>`). Only for apply:'flag'. */
  flag?: string
  /** Environment variable name. Only for apply:'env'. */
  envVar?: string
  default?: string | number | boolean
  options?: { label: string; value: string }[]
  placeholder?: string
  required?: boolean
  /** Mask the value in the UI (API keys, secrets). */
  secret?: boolean
  description?: string
}

export type ScriptExec =
  | { kind: 'process'; command: string; args: string[] }
  | { kind: 'internal'; handler: string }

/**
 * One follow-up script a parent script invokes on its way through.
 *
 * DESCRIPTIVE, NOT EXECUTIVE. The job runner does not read this and will never
 * start a second job from it — `startJob()` takes one script id and runs one
 * command. The chaining is done in bash, by the parent script shelling out to a
 * sibling (`update-osm.sh` → `rebuild-graphhopper.sh`, and so on), which is why
 * a chain is one job with one log stream under one exclusive lock.
 *
 * It exists so the console can say so. Before this, "OSM Update" looked like a
 * single step in the UI while actually rebuilding the routing graph and the
 * basemap too, and the only way to find that out was to read the shell.
 *
 * Keeping it as data means it can drift from the shell it describes, so
 * scripts-manifest.test.ts asserts every id resolves — a dangling one renders
 * as a blank row.
 */
export interface ScriptChainStep {
  /** Manifest id of the script the parent invokes. */
  script: string
  /** Describes when the step is skipped. Omit for steps that always run. */
  when?: string
}

export interface ScriptDef {
  id: string
  name: string
  description: string
  category: ScriptCategory
  danger: DangerLevel
  /** Long jobs stream logs and are expected to run for minutes+. */
  longRunning: boolean
  /** Require an explicit confirmation dialog before running. */
  confirm: boolean
  /** Only one instance of this script may run at a time. */
  exclusive?: boolean
  exec: ScriptExec
  params?: ScriptParam[]
  /**
   * Follow-up scripts this one invokes internally, in the order they run.
   * Surfaced in the console — see ScriptChainStep for why it is not executed.
   */
  postScripts?: ScriptChainStep[]
  /** Static environment additions applied to every run. */
  env?: Record<string, string>
  /** Source file (for the UI "view source" reference). */
  source?: string
  /** Freeform notes surfaced in the UI. */
  notes?: string
}

export const CATEGORY_LABELS: Record<ScriptCategory, string> = {
  osm: 'OSM Import & Updates',
  transit: 'GTFS / Transit',
  gbfs: 'GBFS / Micromobility',
  search: 'Search Enrichment',
  routing: 'Routing Graphs',
  database: 'Database & Migration',
  config: 'Config Generation',
}

export const CATEGORY_ORDER: ScriptCategory[] = [
  'osm',
  'transit',
  'gbfs',
  'search',
  'routing',
  'database',
  'config',
]

const REGIONS_PARAM: ScriptParam = {
  name: 'REGIONS',
  label: 'Regions override',
  type: 'string',
  format: 'regions',
  apply: 'env',
  envVar: 'REGIONS',
  placeholder: 'north-carolina,nyc-metro  (blank = use .env)',
  description: 'Comma-separated region keys, or "global". Leave blank to use the server default.',
}

/**
 * Re-download the extracts instead of reusing whatever `region.osm.pbf` is on
 * disk.
 *
 * `import-osm.sh` keeps an existing PBF by default, which quietly turns a "full
 * import" into a replay of the last download. If that file is older than the
 * data in the database — or covers fewer regions than the current REGIONS —
 * the import silently rolls the database backwards, because osm2pgsql --create
 * drops the tables first and only then discovers it has nothing new to load.
 */
const FORCE_DOWNLOAD_PARAM: ScriptParam = {
  name: 'FORCE_DOWNLOAD',
  label: 'Re-download extracts',
  type: 'boolean',
  apply: 'env',
  envVar: 'FORCE_DOWNLOAD',
  default: true,
  description:
    'Fetch the region extracts again rather than reusing the PBF on disk. Turn this off only to replay an import from the exact file already downloaded.',
}

/**
 * Re-render the PMTiles basemap at the end of an import or update.
 *
 * On by default because the basemap is the one output that has no other way to
 * track the data: martin serves every `parchment_*` source live from PostGIS,
 * but `basemap` is a static archive, so without this an update moves the
 * database and the map keeps showing the last hand-built render.
 *
 * Turning it off is for deployments that would rather rebuild on a slower
 * cadence than pay a planetiler run per update. The script skips itself anyway
 * on installs that have no basemap.pmtiles at all.
 */
const REBUILD_BASEMAP_PARAM: ScriptParam = {
  name: 'REBUILD_BASEMAP',
  label: 'Rebuild basemap',
  type: 'boolean',
  apply: 'env',
  envVar: 'REBUILD_BASEMAP',
  default: true,
  description:
    'Re-render basemap.pmtiles with planetiler once the extract has changed. Adds a few minutes. Turn off to refresh the basemap separately.',
}

export const SCRIPTS: ScriptDef[] = [
  // ── OSM Import & Updates ──────────────────────────────────────────────
  {
    id: 'osm-full-import',
    name: 'Full OSM Import',
    description:
      'Download the configured region PBF(s), run the osm2pgsql flex import, then all post-processing (codes, abbreviations, intersections, parent context, tsvectors) and rebuild the GraphHopper graph. This is a full reload.',
    category: 'osm',
    danger: 'destructive',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/run-import.sh'] },
    params: [REGIONS_PARAM, FORCE_DOWNLOAD_PARAM, REBUILD_BASEMAP_PARAM],
    postScripts: [
      { script: 'routing-graphhopper' },
      { script: 'osm-basemap', when: 'unless "Rebuild basemap" is off, or the install has no basemap' },
    ],
    source: 'scripts/run-import.sh',
    notes:
      'osm2pgsql --create drops and recreates the geo_places tables. Expect 20–40+ minutes for a US state; longer for larger regions. Leave "Re-download extracts" on unless the PBF on disk is known to match the selected regions — a stale file covers fewer regions than expected and the tables are already dropped by the time that shows.',
  },
  {
    id: 'osm-update',
    name: 'OSM Update',
    description:
      'Apply an incremental replication diff (fast) or re-run a full re-import, then re-run incremental post-processing. Diffs are applied to both Postgres and region.osm.pbf, and the routing graph and PMTiles basemap are rebuilt only when the extract actually changed.',
    category: 'osm',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/update-osm.sh'] },
    params: [
      REGIONS_PARAM,
      {
        name: 'UPDATE_MODE',
        label: 'Update mode',
        type: 'select',
        apply: 'env',
        envVar: 'UPDATE_MODE',
        default: 'replication',
        options: [
          { label: 'Replication (incremental diff — fast)', value: 'replication' },
          { label: 'Full (re-download + re-import — destructive)', value: 'full' },
        ],
      },
      REBUILD_BASEMAP_PARAM,
      {
        name: 'REBUILD_GRAPHHOPPER',
        label: 'Rebuild routing graph',
        type: 'boolean',
        apply: 'env',
        envVar: 'REBUILD_GRAPHHOPPER',
        default: true,
        description:
          'Rebuild the GraphHopper graph once the extract has changed. Routing is down for the build (hours for a country) unless GRAPHHOPPER_BUILD_ALONGSIDE is set, and the build needs a second graph’s disk. Turn off to rebuild it separately.',
      },
      {
        name: 'REFRESH_BUILDINGS_3D',
        label: 'Refresh 3D buildings',
        type: 'boolean',
        apply: 'env',
        envVar: 'REFRESH_BUILDINGS_3D',
        default: true,
        description:
          'Refresh the buildings_3d view after the update. Hours on a country-sized import; turn off and schedule "Refresh 3D Buildings" weekly instead.',
      },
      {
        name: 'VIEW_REFRESH_JOBS',
        label: 'Views refreshed at once',
        type: 'number',
        apply: 'env',
        envVar: 'VIEW_REFRESH_JOBS',
        placeholder: 'blank = 3',
        description:
          'How many of the map’s stored views (3D buildings, furniture, pitches, indoor, fixtures, campus labels) refresh side by side after the update. Each is one query on one core; lower it on a small database server.',
      },
      {
        name: 'ROAD_MARKINGS_INCREMENTAL',
        label: 'Update road markings',
        type: 'boolean',
        apply: 'env',
        envVar: 'ROAD_MARKINGS_INCREMENTAL',
        default: false,
        description:
          'Queue the roads each cycle touches, then rebuild road markings around them where they have been built. Off by default; leave it off while a large area is still being built. Only a database without middle tables records which roads changed.',
      },
      {
        name: 'BRIDGE_DECKS_INCREMENTAL',
        label: 'Update bridge decks',
        type: 'boolean',
        apply: 'env',
        envVar: 'BRIDGE_DECKS_INCREMENTAL',
        default: true,
        description:
          'Queue the bridges each cycle touches, then rebuild their decks where Build Bridge Decks has run. Only a database without middle tables records which bridges changed.',
      },
      {
        name: 'TUNNEL_CUTS_INCREMENTAL',
        label: 'Update tunnel cuts',
        type: 'boolean',
        apply: 'env',
        envVar: 'TUNNEL_CUTS_INCREMENTAL',
        default: true,
        description:
          'Queue the tunnels each cycle touches, and the cuts whose roads, buildings or walls changed, then rebuild them once Build Tunnel Cuts has run. Only a database without middle tables records which ways changed.',
      },
      {
        name: 'SIDEWALK_STREET_NAMES_INCREMENTAL',
        label: 'Update sidewalk street names',
        type: 'boolean',
        apply: 'env',
        envVar: 'SIDEWALK_STREET_NAMES_INCREMENTAL',
        default: true,
        description:
          'Queue the box around each highway a cycle touches, then rename the sidewalks there once Build Sidewalk Street Names has run. Only a database without middle tables records which ways changed.',
      },
      {
        name: 'REPLICATION_MAX_DIFFS',
        label: 'Diffs per cycle',
        type: 'number',
        apply: 'env',
        envVar: 'REPLICATION_MAX_DIFFS',
        placeholder: 'blank = 7',
        description:
          'Only for a database without middle tables. How many diffs are merged and applied in one transaction while catching up.',
      },
      {
        name: 'REPLICATION_ALLOW_SHRINK',
        label: 'Allow large deletions',
        type: 'boolean',
        apply: 'env',
        envVar: 'REPLICATION_ALLOW_SHRINK',
        default: false,
        description:
          'Only for a database without middle tables. A cycle that would remove 1,000+ rows and put back fewer than half is rolled back as a likely broken extract. Tick for one run when the diffs really do delete that much.',
      },
    ],
    postScripts: [
      { script: 'routing-graphhopper', when: 'only when the extract changed, and "Rebuild routing graph" is on' },
      { script: 'osm-basemap', when: 'only when the extract changed, and "Rebuild basemap" is on' },
      { script: 'osm-buildings-3d', when: 'unless "Refresh 3D buildings" is off' },
      { script: 'osm-street-furniture', when: 'always' },
      { script: 'osm-sport-pitches', when: 'always' },
      { script: 'osm-road-markings-update', when: 'only when "Update road markings" is on' },
      { script: 'osm-bridge-decks-update', when: 'unless "Update bridge decks" is off' },
    ],
    source: 'scripts/update-osm.sh',
    notes:
      'Full mode is a destructive re-import. Replication works with or without osm2pgsql\'s middle tables: with them it uses osm2pgsql-replication; without them (a large import usually drops them) it patches region.osm.pbf and re-imports only the objects each diff touches (scripts/replicate-extract.sh), starting from the replication header of that extract. Safe to run at any interval, since the cursor is stored in the database, but Geofabrik only retains about four months of diffs, so a database further behind than that needs a full re-import.',
  },
  {
    id: 'osm-buildings-3d',
    name: 'Refresh 3D Buildings',
    description:
      'Rebuild the buildings_3d table that the 3D building tiles read, so building edits since the last refresh reach the map.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'buildings_3d'] },
    params: [
      {
        name: 'STORED_LAYER_SORT',
        label: 'Store in spatial order',
        type: 'boolean',
        apply: 'env',
        envVar: 'STORED_LAYER_SORT',
        default: true,
        description:
          'Sort the rows along a space-filling curve so a tile reads neighbouring pages. The sort spills about one more copy of the table to disk; turn off where that will not fit.',
      },
    ],
    source: 'scripts/refresh-view.sh',
    notes:
      'Builds a new table and swaps it in, so 3D buildings keep serving the old rows until the new ones are ready. Needs free disk for a second copy of the table while it runs, and about a third for the sort. Minutes for a city, hours for a country.',
  },
  {
    id: 'osm-detail-layer',
    name: 'Refresh Detail Layer',
    description:
      'Rebuild one of the detail tile layers stored as its own table: trees, parking, fences and power lines, steps, planting, woods, golf, ski, running tracks or coaster tracks.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh'] },
    params: [
      {
        name: 'layer',
        label: 'Layer',
        type: 'select',
        apply: 'positional',
        required: true,
        default: 'street_trees',
        options: [
          { label: 'Street trees', value: 'street_trees' },
          { label: 'Parking areas', value: 'parking_areas' },
          { label: 'Fences, walls and power lines', value: 'object_lines' },
          { label: 'Steps', value: 'stairs' },
          { label: 'Solar arrays, scrub and planting', value: 'object_areas' },
          { label: 'Playgrounds and outdoor seating', value: 'play_seating' },
          { label: 'Wind turbines and windmills', value: 'wind_turbines' },
          { label: 'Hydrants, post boxes, flagpoles, bike docks, bus shelters, gantries and bleachers', value: 'street_objects' },
          { label: 'Masts, chimneys and water towers', value: 'tall_structures' },
          { label: 'Electrical substations', value: 'substations' },
          { label: 'Tree rows', value: 'tree_rows' },
          { label: 'Woods', value: 'woods' },
          { label: 'Golf courses', value: 'golf_features' },
          { label: 'Ski areas', value: 'ski_features' },
          { label: 'Running tracks', value: 'sport_tracks' },
          { label: 'Airfields', value: 'airfields' },
          { label: 'Racing circuits', value: 'raceways' },
          { label: 'Roller coaster tracks', value: 'coaster_tracks' },
        ],
      },
    ],
    source: 'scripts/refresh-view.sh',
    notes:
      'Builds a new table and swaps it in, so the layer keeps serving the old rows until the new ones are ready. Runs for every layer after each OSM update. On a database upgraded from a release that served these as views, the first run replaces the view.',
  },
  {
    id: 'osm-street-furniture',
    name: 'Refresh Street Furniture',
    description:
      'Rebuild the street_furniture layer: benches, tables, racks, lamps and billboards, each turned to face its nearest road or path unless OSM gives a direction.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'street_furniture'] },
    source: 'scripts/refresh-view.sh',
    notes:
      'Builds a new table and swaps it in, so furniture keeps serving the old rows until the new ones are ready. Runs after every OSM update. Fastest once the "Map Detail Indexes" task has built the highway index it searches.',
  },
  {
    id: 'osm-highway-loops',
    name: 'Backfill Highway Loops',
    description:
      'Turn closed roads and paths (a roundabout, a path circling a lawn, a cul-de-sac bulb) from polygons into lines, as the import now stores them. Until then street furniture beside one faces some other way.',
    category: 'osm',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exec: { kind: 'internal', handler: 'sql:backfill-highway-loops.sql' },
    source: 'import/backfill-highway-loops.sql',
    notes:
      'Run once on a database imported before closed roads were stored as lines, then Refresh Street Furniture. Imports and replication keep it current after that. A polygon does not remember which way its way was drawn, so a loop mapped clockwise comes out anticlockwise until an OSM update or a reimport rewrites it. One full scan of geo_places. Idempotent.',
  },
  {
    id: 'osm-sport-pitches',
    name: 'Refresh Sport Pitches',
    description:
      'Rebuild the sport_pitches view: every pitch surface, plus court and field markings and their nets, hoops and goals, fitted to each pitch.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'sport_pitches'] },
    source: 'scripts/refresh-view.sh',
    notes: 'Refreshes concurrently, so pitches keep serving the old rows until the new ones are ready. Runs after every OSM update.',
  },
  {
    id: 'osm-indoor',
    name: 'Refresh Indoor Maps',
    description:
      'Rebuild the indoor_features view: every indoor venue with its levels, floors, walls with door openings, rooms, stairs and points of interest, one row per level.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'indoor_features'] },
    source: 'scripts/refresh-view.sh',
    notes: 'Refreshes concurrently, so floor plans keep serving the old rows until the new ones are ready. Runs after every OSM update.',
  },
  {
    id: 'osm-fixtures',
    name: 'Refresh Fixtures',
    description: 'Rebuild the fixtures view: building entrances, station entrances and street lifts, drawn as small square signs.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'fixtures'] },
    source: 'scripts/refresh-view.sh',
    notes: 'Runs after every OSM update.',
  },
  {
    id: 'osm-aboriginal-lands',
    name: 'Refresh Indigenous Lands',
    description: 'Rebuild the aboriginal_lands view: reserves, Inuit Owned Lands and other Indigenous lands, one row per parcel with its label point.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'aboriginal_lands'] },
    source: 'scripts/refresh-view.sh',
    notes: 'Runs after every OSM update.',
  },
  {
    id: 'osm-campus-labels',
    name: 'Refresh Campus Labels',
    description: 'Rebuild the campus_labels view: the name of each campus, park, hospital or airport big enough to label as an area, with its label point and the zoom it takes over from the POI.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/refresh-view.sh', 'campus_labels'] },
    source: 'scripts/refresh-view.sh',
    notes: 'Runs after every OSM update.',
  },
  {
    id: 'osm-basemap',
    name: 'Rebuild Basemap',
    description:
      'Re-render basemap.pmtiles from region.osm.pbf with planetiler, swap it in atomically and restart martin so the new archive is served.',
    category: 'osm',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/rebuild-basemap.sh'] },
    params: [
      {
        name: 'BASEMAP_FORCE',
        label: 'Build even if none exists',
        type: 'boolean',
        apply: 'env',
        envVar: 'BASEMAP_FORCE',
        default: false,
        description:
          'By default this only refreshes an existing basemap. Turn on to render the first one — you must also uncomment the pmtiles source in martin-config.yaml for it to be served.',
      },
      {
        name: 'BASEMAP_MAXZOOM',
        label: 'Deepest zoom',
        type: 'select',
        apply: 'env',
        envVar: 'BASEMAP_MAXZOOM',
        default: '14',
        options: [
          { label: '14 — OpenMapTiles default', value: '14' },
          { label: '15 — quicker close-in views, twice the archive', value: '15' },
        ],
        description:
          'Deepest zoom rendered: 14 or 15 (planetiler\'s limit). Clients draw deeper zooms by stretching these tiles, and a stretched tile is laid out again for every deeper tile it covers, so 15 keeps close-in views quick. It doubles the archive and needs far more sort space and memory: a US render passed 46 GB of sort files seven minutes in. Set BASEMAP_TMP_DIR to a roomy disk first.',
      },
      {
        name: 'PLANETILER_MEMORY',
        label: 'Render heap',
        type: 'string',
        apply: 'env',
        envVar: 'PLANETILER_MEMORY',
        default: '4g',
        placeholder: '4g',
        description: 'JVM heap for the planetiler container. Raise for larger extracts.',
      },
      {
        name: 'PLANETILER_CONTAINER_MEMORY',
        label: 'Render memory cap',
        type: 'string',
        apply: 'env',
        envVar: 'PLANETILER_CONTAINER_MEMORY',
        default: '',
        placeholder: 'blank = uncapped',
        description:
          'Hard memory cap for the render container. The heap above does not bound direct buffers or mmapped features, so an uncapped render can push the whole host out of memory — on a 16 GB box that killed MOTIS. Set a little above the heap (heap 4g, cap 5g) on any host that also serves traffic.',
      },
      {
        name: 'expire-prev',
        label: 'Only release the old rollback copy',
        type: 'boolean',
        apply: 'flag',
        flag: '--expire-prev',
        default: false,
        description: 'Render nothing: delete basemap.pmtiles.prev if it is older than BASEMAP_PREV_KEEP_DAYS days and Martin is answering.',
      },
    ],
    source: 'scripts/rebuild-basemap.sh',
    notes:
      'The basemap is a static PMTiles archive, so unlike every parchment_* source it does not follow the database — this is what makes it track an import. PMTiles cannot be patched in place (write-once, absolute offsets, content-deduplicated) and planetiler has no incremental mode, so this is always a full re-render: about four minutes for NC+NY. Runs automatically after a full import and after an OSM update that moved the extract. The previous archive is kept as basemap.pmtiles.prev.',
  },
  {
    id: 'contours',
    name: 'Build Contours',
    description:
      'Draw metre and foot contour lines from Mapterhorn terrain for the areas in config/contours.json, into contours.mbtiles for martin\'s `contours` source.',
    category: 'osm',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/build-contours.sh'] },
    params: [
      {
        name: 'CONTOUR_COVERAGE',
        label: 'Areas',
        type: 'string',
        format: 'regions',
        apply: 'env',
        envVar: 'CONTOUR_COVERAGE',
        default: '',
        placeholder: 'north-america,europe',
        description: 'Keys from config/contours.json, comma-separated. Blank uses CONTOUR_COVERAGE, or North America and Europe.',
      },
      {
        name: 'limit',
        label: 'Stop after this many cells',
        type: 'number',
        apply: 'flag',
        flag: '--limit',
        placeholder: 'blank = all',
        description: 'Build a sample and stop without swapping it in. Run again to carry on from where it stopped.',
      },
      {
        name: 'fresh',
        label: 'Start over',
        type: 'boolean',
        apply: 'flag',
        flag: '--fresh',
        default: false,
        description: 'Discard a half-built contours.next.mbtiles instead of resuming it.',
      },
    ],
    source: 'scripts/build-contours.sh',
    notes:
      'Contours follow the terrain, not OSM, so nothing runs this after an import. Each z10 cell is recorded as it finishes, so a stopped or killed build resumes; the archive is swapped in, and martin restarted, only when every cell is done. Uncomment the mbtiles source in martin-config.yaml after the first build.',
  },
  {
    id: 'osm-roads-file',
    name: 'Build Raw Roads File',
    description:
      'Collect the roads in region.osm.pbf into osm-roads.osmr, which /tiles/osm_roads reads when the database keeps no raw OSM ways and nodes.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'scripts/build-osm-roads.ts'] },
    source: 'scripts/build-osm-roads.ts',
    notes:
      'Only for an import without middle tables. The file is as new as the extract, so run it after a refresh; monthly is enough. It touches no database, and the API picks the new file up within a minute. Illinois takes 90 seconds and 93 MB. The script needs only osmium-tool, so a large region can be built on another machine and copied over.',
  },
  {
    id: 'osm-init-replication',
    name: 'Initialize Replication State',
    description:
      'One-time setup of osm2pgsql replication state after the first full import. Records the current Geofabrik replication sequence so incremental updates can begin.',
    category: 'osm',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/init-replication.sh'] },
    source: 'scripts/init-replication.sh',
  },
  {
    id: 'osm-stop-areas',
    name: 'Import Stop-Area Relations',
    description:
      'Extract public_transport=stop_area relations from the OSM PBF and load stop_area_members (Tier 0 of nearest-entrance search).',
    category: 'osm',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/import-stop-areas.sh'] },
    source: 'scripts/import-stop-areas.sh',
    notes: 'TRUNCATEs stop_area_members then atomically rebuilds it.',
  },

  // ── GTFS / Transit ────────────────────────────────────────────────────
  {
    id: 'gtfs-download',
    name: 'Download & Import GTFS',
    description:
      'For each region: fetch the feed list from Transitland, download GTFS ZIPs, import stops/routes into PostGIS, compute walking transfers via GraphHopper, and generate the MOTIS config.',
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/download-gtfs.sh'] },
    params: [
      {
        name: 'TRANSITLAND_API_KEY',
        label: 'Transitland API key',
        type: 'string',
        apply: 'env',
        envVar: 'TRANSITLAND_API_KEY',
        secret: true,
        placeholder: 'tlk_…  (blank = use server env)',
        description: 'Required unless already set in the server environment.',
      },
      REGIONS_PARAM,
      {
        name: 'GTFS_REGION',
        label: 'Single region override',
        type: 'string',
        apply: 'env',
        envVar: 'GTFS_REGION',
        format: 'region',
        placeholder: 'e.g. nc, nyc, global',
      },
      {
        name: 'GTFS_FEED_IDS',
        label: 'Only these feeds',
        type: 'string',
        apply: 'env',
        envVar: 'GTFS_FEED_IDS',
        placeholder: 'feed or onestop ids, comma-separated (blank = every feed)',
        description: "The other feeds in the region keep what they have.",
      },
    ],
    source: 'scripts/download-gtfs.sh',
  },
  {
    id: 'gtfs-watch',
    name: 'Check for GTFS Updates',
    description:
      "Compare each imported feed's stored version sha against Transitland's current one, re-import only the feeds that changed, then rebuild the MOTIS dataset so the new schedules go live. Exits early and cheaply when nothing has changed. A rebuild that failed is tried again on the next run.",
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/gtfs-watch.sh'] },
    params: [
      REGIONS_PARAM,
      {
        name: 'TRANSITLAND_API_KEY',
        label: 'Transitland API key',
        type: 'string',
        apply: 'env',
        envVar: 'TRANSITLAND_API_KEY',
        secret: true,
        placeholder: 'tlk_…  (blank = use server env)',
        description: 'Required unless already set in the server environment.',
      },
    ],
    postScripts: [{ script: 'routing-motis', when: 'only when a feed actually changed' }],
    source: 'scripts/gtfs-watch.sh',
    notes:
      'The intended nightly job — see the Schedules page. The very first run only records a baseline of current feed versions; it cannot detect drift until it has a prior sha to compare against.',
  },
  {
    id: 'gtfs-import',
    name: 'GTFS Importer (advanced)',
    description:
      'Direct invocation of the core GTFS pipeline with fine-grained flags — download, parse, derive trip patterns, import, compute transfers, inject Fares v2.',
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/import-gtfs.ts'] },
    params: [
      { name: 'region', label: 'Region', type: 'string', format: 'region', apply: 'flag', flag: '--region', default: 'nc' },
      { name: 'api-key', label: 'Transitland API key', type: 'string', apply: 'flag', flag: '--api-key', secret: true, placeholder: 'tlk_…' },
      { name: 'output-dir', label: 'Output dir', type: 'string', format: 'path', apply: 'flag', flag: '--output-dir', default: './data/gtfs' },
      { name: 'max-feeds', label: 'Max feeds', type: 'number', apply: 'flag', flag: '--max-feeds', placeholder: 'blank = all' },
      { name: 'feed-ids', label: 'Only these feeds', type: 'string', apply: 'flag', flag: '--feed-ids', placeholder: 'feed or onestop ids, comma-separated' },
      { name: 'transfer-distance', label: 'Transfer distance (m)', type: 'number', apply: 'flag', flag: '--transfer-distance', default: 500 },
      { name: 'skip-download', label: 'Skip download (use local zips)', type: 'boolean', apply: 'flag', flag: '--skip-download', default: false },
      { name: 'skip-transfers', label: 'Skip transfer computation', type: 'boolean', apply: 'flag', flag: '--skip-transfers', default: false },
    ],
    source: 'import/import-gtfs.ts',
  },
  {
    id: 'gtfs-shapes',
    name: 'Import GTFS Shapes',
    description: 'Re-import shapes.txt geometry for all (or selected) feeds from local ZIPs and link routes to shapes.',
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/import-all-shapes.ts'] },
    params: [
      { name: 'feeds', label: 'Feed IDs (space-separated)', type: 'string', apply: 'positional', multiple: true, placeholder: 'blank = all feeds' },
    ],
    source: 'import/import-all-shapes.ts',
  },
  {
    id: 'gtfs-backfill-rt',
    name: 'Backfill GTFS-RT URLs',
    description: 'Discover GTFS-RT vehicle/trip-update/alert URLs from Transitland for feeds missing them.',
    category: 'transit',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/backfill-rt-urls.ts'] },
    params: [
      { name: 'api-key', label: 'Transitland API key', type: 'string', apply: 'env', envVar: 'TRANSITLAND_API_KEY', secret: true, placeholder: 'tlk_… (blank = server env)' },
      { name: 'feed-id', label: 'Single feed ID', type: 'string', apply: 'flag', flag: '--feed-id', placeholder: 'blank = all feeds' },
      { name: 'dry-run', label: 'Dry run (preview only)', type: 'boolean', apply: 'flag', flag: '--dry-run', default: true },
    ],
    source: 'import/backfill-rt-urls.ts',
  },
  {
    id: 'gtfs-measure-rt-normalize',
    name: 'Measure Realtime Matching',
    description: "Re-decide which GTFS-RT URLs serve each feed, which MOTIS polls through the matcher that pairs trip updates with the timetable by stop times, and which it skips because they match nothing.",
    category: 'transit',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/measure-rt-normalize.ts'] },
    params: [
      { name: 'feed-id', label: 'Single feed ID', type: 'string', apply: 'flag', flag: '--feed-id', placeholder: 'blank = all feeds with realtime' },
      { name: 'dry-run', label: 'Dry run (preview only)', type: 'boolean', apply: 'flag', flag: '--dry-run', default: true },
    ],
    source: 'import/measure-rt-normalize.ts',
    notes: 'The GTFS import already does this for each feed. Regenerate the MOTIS config and restart MOTIS afterwards.',
  },
  {
    id: 'brands-backfill-logo-licences',
    name: 'Backfill Brand Logo Licences',
    description: 'Read the licence, author and trademark status of each brand logo from Wikimedia Commons, for logos resolved before these were recorded.',
    category: 'search',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'brands:backfill-logo-licences' },
    source: 'src/lib/brand-logos.ts',
    notes:
      'New logos get their licence when they are resolved, so this is only needed once after upgrading, or after Commons was unreachable. Asks for 50 files a second at most.',
  },
  {
    id: 'gtfs-refresh-licences',
    name: 'Refresh Feed Licences',
    description: 'Re-read each GTFS feed\'s licence terms (SPDX id, commercial use, redistribution, attribution text) from Transitland.',
    category: 'transit',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'gtfs:refresh-licences' },
    source: 'src/services/gtfs.service.ts',
    notes:
      'Needs TRANSITLAND_API_KEY in the API container. Under GTFS_LICENCE_POLICY=commercial, newly restricted feeds drop out of transit responses at once and out of MOTIS and the database at the next GTFS import.',
  },
  {
    id: 'gtfs-backfill-transfers',
    name: 'Backfill Transfers',
    description: 'Backfill gtfs_transfers from transfers.txt inside local feed ZIPs (for DBs imported before transfers were captured).',
    category: 'transit',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/backfill-transfers.ts'] },
    params: [
      { name: 'dir', label: 'GTFS dir', type: 'string', format: 'path', apply: 'flag', flag: '--dir', default: './data/gtfs' },
    ],
    source: 'import/backfill-transfers.ts',
  },
  {
    id: 'gtfs-backfill-patterns',
    name: 'Backfill Trip Patterns',
    description: 'Rebuild gtfs_trip_patterns for already-imported feeds without a full re-import. Safe to re-run.',
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/backfill-trip-patterns.ts'] },
    params: [
      { name: 'dir', label: 'GTFS dir', type: 'string', format: 'path', apply: 'flag', flag: '--dir', default: './data/gtfs' },
      { name: 'feeds', label: 'Feed IDs (space-separated)', type: 'string', apply: 'positional', multiple: true, placeholder: 'blank = all feeds' },
    ],
    source: 'import/backfill-trip-patterns.ts',
  },
  {
    id: 'gtfs-inject-trip-shapes',
    name: 'Fill Trip Shapes',
    description: 'Give GTFS trips without a shape the shape of a sibling trip on the same route, so MOTIS draws them along the line instead of straight between stops. Rewrites local ZIPs; rebuild MOTIS afterwards.',
    category: 'transit',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/inject-trip-shapes.ts'] },
    params: [
      { name: 'dir', label: 'GTFS dir', type: 'string', format: 'path', apply: 'flag', flag: '--dir', default: './data/gtfs' },
      { name: 'dry-run', label: 'Dry run (preview only)', type: 'boolean', apply: 'flag', flag: '--dry-run', default: true },
    ],
    source: 'import/inject-trip-shapes.ts',
  },
  {
    id: 'gtfs-inject-fares',
    name: 'Inject Fares v2',
    description: 'Convert GTFS Fares v1 → v2 inside feed ZIPs so MOTIS can compute fares. Rewrites local ZIPs.',
    category: 'transit',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/inject-fares-v2.ts'] },
    params: [
      { name: 'dir', label: 'GTFS dir', type: 'string', format: 'path', apply: 'flag', flag: '--dir', default: './data/gtfs' },
      { name: 'dry-run', label: 'Dry run (preview only)', type: 'boolean', apply: 'flag', flag: '--dry-run', default: true },
    ],
    source: 'import/inject-fares-v2.ts',
  },
  {
    id: 'motis-config',
    name: 'Generate MOTIS Config',
    description: 'Regenerate motis/config.yml from the gtfs_feeds table (feeds + GTFS-RT URLs) without re-downloading feeds.',
    category: 'transit',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/generate-motis-config.ts'] },
    params: [
      { name: 'output', label: 'Output path', type: 'string', format: 'path', apply: 'flag', flag: '--output', default: './motis/config.yml' },
      { name: 'rt-update-interval', label: 'RT poll interval (s)', type: 'number', apply: 'flag', flag: '--rt-update-interval', placeholder: 'blank = default 60' },
      { name: 'no-gbfs', label: 'Exclude GBFS', type: 'boolean', apply: 'flag', flag: '--no-gbfs', default: false },
    ],
    source: 'import/generate-motis-config.ts',
  },
  // ── Portolan (corrected transit geometry) ─────────────────────────────
  // Street extracts: what lets portolan draw BUS routes. Cut from geo_places
  // rather than Overpass — see import/portolan-streets.ts for why that is
  // lossless and ~60x faster.
  {
    id: 'portolan-streets',
    name: 'Portolan Street Extracts',
    description:
      "Cut each feed's street network out of PostGIS and register it on the feed entry. Portolan draws bus routes only where a feed names a `streets` extract; without one the feed builds rail-only and its buses never appear. Run this before a patch import for any feed with bus service.",
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    // "All bus feeds" can write tens of GB of extracts, so make it a deliberate act.
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/portolan-streets.ts'] },
    params: [
      {
        name: 'feeds',
        label: 'Feed keys',
        type: 'string',
        format: 'identifiers',
        apply: 'flag',
        flag: '--feeds',
        placeholder: 'rtd,trimet,metrokingcounty',
        description: 'Comma-separated portolan feed keys. Leave blank and tick "All bus feeds" instead.',
      },
      {
        name: 'all-bus',
        label: 'All bus feeds',
        type: 'boolean',
        apply: 'flag',
        flag: '--all-bus',
        default: false,
        description: 'Every registered feed with a window. Feeds outside the imported OSM region are reported and skipped.',
      },
      {
        name: 'min-ways',
        label: 'Minimum ways',
        type: 'number',
        apply: 'flag',
        flag: '--min-ways',
        placeholder: '1000',
        description: 'A feed yielding fewer ways than this is treated as outside the imported region and left unregistered, rather than drawing buses onto an empty street layer.',
      },
      {
        name: 'force',
        label: 'Regenerate existing',
        type: 'boolean',
        apply: 'flag',
        flag: '--force',
        default: false,
      },
    ],
    source: 'import/portolan-streets.ts',
    notes:
      'Reads geo_places, so the OSM import must have run for the regions these feeds cover. A metro-scale extract is 20-115 MB on disk and takes a few seconds; the whole registry is tens of GB, so watch free space when using "All bus feeds". Registering an extract changes the feed entry, which is part of portolan\'s build fingerprint — the next patch import rebuilds those feeds automatically.',
  },
  // All three wrap `portolan sync` via import/portolan-sync.ts: rebuild
  // corrected route geometry + tile pyramids in the portolan workspace, then
  // re-import the corrected GTFS zips and rebuild the MOTIS dataset.
  {
    id: 'portolan-global-import',
    name: 'Portolan Global Import',
    description:
      'Run `portolan sync global`: rebuild corrected geometry for EVERY registered feed, retile all pyramids, re-export corrected GTFS, then re-import the corrected zips into PostGIS and rebuild the MOTIS dataset.',
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/portolan-sync.ts', '--global'] },
    params: [
      {
        name: 'jobs',
        label: 'Parallel feed builds',
        type: 'number',
        apply: 'flag',
        flag: '--jobs',
        placeholder: 'blank = portolan default (min(4, CPUs))',
        description:
          'Charts are memory-heavy, and the default is chosen from CPU count alone — it has no idea what else the host is running. On a box that also serves the API, four concurrent charts can exhaust RAM and wedge it. Set 1 or 2 where memory is tight.',
      },
      {
        name: 'skip-motis',
        label: 'Skip MOTIS rebuild',
        type: 'boolean',
        apply: 'flag',
        flag: '--skip-motis',
        default: false,
        description: 'Leave the MOTIS dataset stale; the corrected schedules go live only after scripts/rebuild-motis.sh runs.',
      },
      {
        name: 'dry-run',
        label: 'Dry run (plan only)',
        type: 'boolean',
        apply: 'flag',
        flag: '--dry-run',
        default: false,
      },
    ],
    source: 'import/portolan-sync.ts',
    notes:
      'A full-fleet rebuild — expect roughly an hour for a global registry. Requires the portolan binary (PORTOLAN_BIN) and workspace (PORTOLAN_WORKSPACE) to be set up; see the Portolan page under Self-hosting docs. Check free memory before starting: portolan sizes its own parallelism from CPU count, so on a host that also serves the API the default can exhaust RAM mid-run — set "Parallel feed builds" to 1 or 2 there.',
  },
  {
    id: 'portolan-patch-import',
    name: 'Portolan Patch Import',
    description:
      'Run `portolan sync patch` for specific feed keys: rebuild exactly the builds whose inputs changed (including interleaved neighbors and group closure — byte-identical to a global run), then re-import the corrected zips and rebuild MOTIS.',
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/portolan-sync.ts'] },
    params: [
      {
        name: 'feeds',
        label: 'Portolan feed keys',
        type: 'string',
        format: 'identifiers',
        apply: 'flag',
        flag: '--patch',
        required: true,
        placeholder: 'mta-subway,marc',
        description: 'Comma-separated portolan feed keys (registry keys in portolan.json, not barrelman feed ids).',
      },
      {
        name: 'jobs',
        label: 'Parallel feed builds',
        type: 'number',
        apply: 'flag',
        flag: '--jobs',
        placeholder: 'blank = portolan default (min(4, CPUs))',
        description:
          'Charts are memory-heavy, and the default is chosen from CPU count alone — it has no idea what else the host is running. On a box that also serves the API, four concurrent charts can exhaust RAM and wedge it. Set 1 or 2 where memory is tight.',
      },
      {
        name: 'skip-motis',
        label: 'Skip MOTIS rebuild',
        type: 'boolean',
        apply: 'flag',
        flag: '--skip-motis',
        default: false,
      },
    ],
    source: 'import/portolan-sync.ts',
    notes:
      'The patch may rebuild more than the named feeds: anything sharing steel with a changed feed rebuilds too, so the tile/export trees stay identical to a global run.',
  },
  {
    id: 'portolan-check-updates',
    name: 'Portolan Check for Updates',
    description:
      "Run `portolan sync check`: diff every registered feed's transitland sha against the sync state, download the changed ones, run the patch flow on them, then re-import + rebuild MOTIS. Exits early and cheaply when nothing moved.",
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/portolan-sync.ts', '--check'] },
    params: [
      {
        name: 'TRANSITLAND_API_KEY',
        label: 'Transitland API key',
        type: 'string',
        apply: 'env',
        envVar: 'TRANSITLAND_API_KEY',
        secret: true,
        placeholder: 'tlk_…  (blank = use server env)',
        description: 'Required unless already set in the server environment.',
      },
      {
        name: 'jobs',
        label: 'Parallel feed builds',
        type: 'number',
        apply: 'flag',
        flag: '--jobs',
        placeholder: 'blank = portolan default (min(4, CPUs))',
        description:
          'Passed to the patch the check runs on what changed. A first check on a workspace with no recorded shas counts every feed as changed, which is a full rebuild — set 1 or 2 on a host that also serves the API.',
      },
      {
        name: 'dry-run',
        label: 'Dry run (diff only, no downloads)',
        type: 'boolean',
        apply: 'flag',
        flag: '--dry-run',
        default: false,
      },
    ],
    source: 'import/portolan-sync.ts',
    notes:
      'The nightly job for portolan-corrected feeds, seeded as a disabled daily schedule — turn it on under Schedules. It is the only job that fetches portolan\'s zips: it re-downloads any registered feed whose zip is missing from the workspace, and fails when a feed with no Transitland onestop has no zip, since nothing can fetch that one. A failure here means a line is off the map.',
  },
  {
    id: 'transit-station-links',
    name: 'Rebuild Station Links',
    description: 'Rebuild materialized views linking GTFS stations to nearby OSM infrastructure (entrances, buildings). Powers /transit/station.',
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exec: { kind: 'internal', handler: 'sql:create-station-links.sql' },
    source: 'import/create-station-links.sql',
    notes: 'DROPs and rebuilds materialized views. Re-run after OSM + GTFS imports.',
  },
  {
    id: 'transit-station-labels',
    name: 'Refresh Station Labels',
    description:
      'Rebuild the direction each platform is signed for ("Uptown & The Bronx") and each station entrance\'s corner label ("Broadway & West 28th Street · NW corner") and entry/exit flags. Directions and trips serve them as directionLabel, cornerLabel, entryAllowed and exitAllowed.',
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/refresh-station-labels.ts'] },
    params: [
      { name: 'feed', label: 'Feed id', type: 'string', apply: 'flag', flag: '--feed', placeholder: 'blank = every feed' },
      { name: 'directionsOnly', label: 'Direction labels only', type: 'boolean', apply: 'flag', flag: '--directions-only', default: false },
    ],
    source: 'import/refresh-station-labels.ts',
    notes:
      'Fetches the agency open data that applies to the feeds on this instance (MTA Subway Stations and Entrances for the NYC subway) and derives everything else from OSM: platform destination tags tied to a stop by gtfs:stop_id, and the streets of the nearest named intersection. A source that cannot be fetched keeps its previous rows. OSM Update, the full import and every feed import run it, so this is only needed to refresh by hand.',
  },
  {
    id: 'transit-station-paths',
    name: 'Build Station Paths',
    description:
      'Build the level-aware walking graph of every rail station complex and a time for every platform-to-platform and platform-to-entrance pair, each tagged with its source (graph, bridged, agency or estimated). GET /transit/stations/{id}/paths serves them, and the GTFS import times transfers.txt from them.',
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/build-station-paths.ts'] },
    params: [],
    source: 'import/build-station-paths.ts',
    notes:
      'Derived from OSM alone, plus pathways.txt times from feeds that publish them. Builds *_next tables and swaps them in, so the previous build serves until the new one is whole. The log lists the tier mix and how many complexes moved up or down a tier since the last build. OSM Update and the full import run it; re-run after a GTFS import only to pick up new pathways.txt times.',
  },
  {
    id: 'transit-views',
    name: 'Rebuild Transit Tile Views',
    description: 'Recreate the transit vector-tile source views (station buildings, etc.) that Martin serves.',
    category: 'transit',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exec: { kind: 'internal', handler: 'sql:create-transit-views.sql' },
    source: 'import/create-transit-views.sql',
    notes: 'Uses DROP VIEW … CASCADE — dependent views are dropped and rebuilt.',
  },
  {
    id: 'landmarks-import',
    name: 'Import 3D landmarks (update)',
    description:
      'Bring the 3D landmarks layer up to date with the current release of every source: Open Landmarks and ' +
      'Barrelman\'s own landmarks. Downloads only new models; an unchanged release is one request per source.',
    category: 'database',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'landmarks:import' },
    source: 'src/services/landmark-import.service.ts',
    notes: 'Also runs at startup. OPEN_LANDMARKS_URL=off or BARRELMAN_LANDMARKS_URL=off switches a source off and removes its landmarks; LANDMARK_SOURCE_PRIORITY sets which source wins a shared building. From a shell: bun run landmarks:import.',
  },
  {
    id: 'landmarks-import-full',
    name: 'Import 3D landmarks (full)',
    description:
      'Re-import every source\'s whole release: download every model again, re-verify each against its ' +
      'published hash, and rewrite every row, even if no release has changed.',
    category: 'database',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exec: { kind: 'internal', handler: 'landmarks:import-full' },
    source: 'src/services/landmark-import.service.ts',
    notes: 'For a damaged model cache or rows that have drifted; the update is enough otherwise. Downloads every dataset (tens of MB). From a shell: bun run landmarks:import:full.',
  },
  {
    id: 'detail-views',
    name: 'Rebuild Map Detail Tile Views',
    description:
      'Recreate the map detail vector-tile source views (parking surfaces, street trees, tree rows, street furniture, coaster tracks) that Martin serves.',
    category: 'osm',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exec: { kind: 'internal', handler: 'sql:create-detail-views.sql' },
    source: 'import/create-detail-views.sql',
    notes: 'Uses DROP VIEW … CASCADE — dependent views are dropped and rebuilt.',
  },
  {
    id: 'detail-indexes',
    name: 'Build Map Detail Tile Indexes',
    description:
      'Create the partial spatial indexes the map detail views read through, so a tile scans only its own features instead of everything in the envelope.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'internal', handler: 'sql:create-detail-indexes.sql' },
    source: 'import/create-detail-indexes.sql',
    notes:
      'Built CONCURRENTLY, so tiles keep serving throughout. Each index scans the whole of geo_places — minutes apiece on a continental import. Safe to re-run; existing indexes are skipped, and one an interrupted build left invalid is rebuilt.',
  },
  {
    id: 'route-hazard-indexes',
    name: 'Build Route Hazard Indexes',
    description:
      'Create the partial spatial indexes POST /route/hazards reads signals, signs, tram rails and hazard-tagged ways through, so a route request scans only those.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'internal', handler: 'sql:create-route-hazard-indexes.sql' },
    source: 'import/create-route-hazard-indexes.sql',
    notes:
      'Built CONCURRENTLY; the endpoint keeps answering, only slower, until they exist. Each index scans the whole of geo_places. Safe to re-run.',
  },
  {
    id: 'route-context-indexes',
    name: 'Build Route Context Indexes',
    description:
      'Create the partial spatial indexes /route reads named roads, bridges, raised ways and parks through, to tell voice guidance which road a crosswalk crosses and which overpasses and parks a route passes.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'internal', handler: 'sql:create-route-context-indexes.sql' },
    source: 'import/create-route-context-indexes.sql',
    notes:
      'Built CONCURRENTLY; routes keep answering throughout. Until they exist, crosswalk names, overpasses and parks may run out of their time budget and be left off. Each index scans the whole of geo_places. Safe to re-run.',
  },
  {
    id: 'route-state-parts',
    name: 'Build Route State Parts',
    description:
      'Cut every state and province boundary into small indexed parts (state_parts), which /route reads to list the states a route runs through.',
    category: 'osm',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'sql:build-state-parts.sql' },
    source: 'import/build-state-parts.sql',
    notes:
      'The API builds it at startup when it is empty, and the OSM import and update rebuild it, so this is only for a boundary edit that should show before the next update. Seconds on a continental import; routes keep their states throughout.',
  },

  // ── GBFS ──────────────────────────────────────────────────────────────
  {
    id: 'gbfs-import',
    name: 'Import GBFS Systems',
    description: "Fetch the MobilityData GBFS systems catalog, resolve the auto-discovery URL of each system in a country your regions reach, and import station locations.",
    category: 'gbfs',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/import-gbfs-systems.ts'] },
    params: [
      REGIONS_PARAM,
      { name: 'country', label: 'Country filter', type: 'string', apply: 'flag', flag: '--country', placeholder: 'e.g. US' },
      { name: 'bbox', label: 'Bounding box', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'w,s,e,n (blank = REGIONS bbox)' },
      { name: 'all-countries', label: 'Fetch systems in every country', type: 'boolean', apply: 'flag', flag: '--all-countries', default: false },
    ],
    source: 'import/import-gbfs-systems.ts',
  },

  // ── Search Enrichment ─────────────────────────────────────────────────
  {
    id: 'reviews-import',
    name: 'Import Mangrove Reviews (update)',
    description:
      'Apply the reviews added, edited or deleted in Mangrove\'s latest daily dump, retry matching the ones no place had yet, and refresh the review words search matches. An already-imported dump costs one download.',
    category: 'search',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/import-mangrove-reviews.ts'] },
    params: [
      { name: 'force', label: 'Re-apply this dump', type: 'boolean', apply: 'flag', flag: '--force', default: false, description: 'Diff against the stored reviews even when this dump was already imported.' },
    ],
    source: 'import/import-mangrove-reviews.ts',
    notes: 'Runs as a full import the first time. MANGROVE_DUMP_URL=off switches it off. Reviews are CC-BY-4.0 unless a review says otherwise.',
  },
  {
    id: 'reviews-import-full',
    name: 'Import Mangrove Reviews (full)',
    description:
      'Rewrite every review from Mangrove\'s latest daily dump, re-match every review that names no OSM element, and rebuild all review search words.',
    category: 'search',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/import-mangrove-reviews.ts', '--full'] },
    source: 'import/import-mangrove-reviews.ts',
    notes: 'For a re-match after a large OSM change; the update is enough otherwise. A few minutes.',
  },

  {
    id: 'search-embed',
    name: 'Generate Embeddings',
    description: 'Generate semantic embeddings for all named POIs via Ollama (nomic-embed-text). Re-runnable — skips already-embedded rows.',
    category: 'search',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/embed-places.ts'] },
    source: 'import/embed-places.ts',
    notes: 'Requires Ollama running. Can take hours on large datasets.',
  },
  {
    id: 'osm-road-markings',
    name: 'Build Road Markings',
    description:
      'Rebuild road_surfaces, road_markings and road_glyphs from the lane tags: true-width carriageways with rounded kerbs, lane, centre and edge lines, stop lines, crosswalks, turn arrows and bike symbols, and the signal masts and crossing gear beside the road.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/build-road-markings.ts'] },
    params: [
      { name: 'bbox', label: 'Area (w,s,e,n)', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'blank = everywhere there are roads' },
      {
        name: 'ROAD_MARKINGS_WORKERS',
        label: 'Blocks at a time',
        type: 'number',
        apply: 'env',
        envVar: 'ROAD_MARKINGS_WORKERS',
        placeholder: 'blank = 4',
        description: 'Builds running side by side, one database connection and about one CPU core each.',
      },
      {
        name: 'ROAD_MARKINGS_BLOCK_WAYS',
        label: 'Roads per block',
        type: 'number',
        apply: 'env',
        envVar: 'ROAD_MARKINGS_BLOCK_WAYS',
        placeholder: 'blank = 4000',
        description: 'The area is cut into blocks of about this many roads: a few cells downtown, a hundred kilometres across in open country.',
      },
      { name: 'replan', label: 'Start over', type: 'boolean', apply: 'flag', flag: '--replan', default: false, description: 'Drop the blocks left from a run that was stopped, instead of carrying on with them.' },
    ],
    source: 'import/build-road-markings.ts',
    notes:
      'Cuts the area into blocks by road count and builds several at a time (import/generate-road-markings.sql, scoped to each), merging each into the live tables as it finishes, so tiles keep serving and the map fills in as it goes. Stopped, it carries on from the blocks left when run again. On 6 workers the whole US (14.5 million roads, about 9,000 blocks) takes about a day. A block that fails is quartered until the one cell that cannot be built is found; that cell keeps what it had and is listed at the end with its error. With "Update road markings" on, OSM Update keeps built areas current; "Update Road Markings" steps aside while this runs. Restart Martin afterwards on an instance that caches tiles.',
  },
  {
    id: 'osm-road-markings-update',
    name: 'Update Road Markings',
    description:
      'Rebuild road markings around the roads recent replication diffs touched, where road markings have been built.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/update-road-markings.sh'] },
    params: [
      {
        name: 'ROAD_MARKINGS_MAX_CELLS',
        label: 'Cells per run',
        type: 'number',
        apply: 'env',
        envVar: 'ROAD_MARKINGS_MAX_CELLS',
        placeholder: 'blank = 500',
        description: 'Cells rebuilt in one run. What is left stays queued for the next.',
      },
      {
        name: 'ROAD_MARKINGS_CELL',
        label: 'Cell size',
        // Text, not number: a number field steps in whole units and flags 0.02.
        type: 'string',
        format: 'decimal',
        apply: 'env',
        envVar: 'ROAD_MARKINGS_CELL',
        placeholder: 'blank = 0.02',
        description: 'Side of a rebuilt cell, in degrees. 0.02 is about 2 km.',
      },
      {
        name: 'ROAD_MARKINGS_WORKERS',
        label: 'Blocks at a time',
        type: 'number',
        apply: 'env',
        envVar: 'ROAD_MARKINGS_WORKERS',
        placeholder: 'blank = 4',
        description: 'Builds running side by side. Neighbouring cells are rebuilt together as one block.',
      },
    ],
    source: 'scripts/update-road-markings.sh',
    notes:
      'OSM Update runs this after each replication cycle when its "Update road markings" switch is on. The queue (detail_dirty) is filled by scripts/replicate-extract.sh under the same switch, so a database updated through osm2pgsql\'s middle tables has nothing to work off. A cell that fails is skipped and its entries retried later, up to three runs. Steps aside while "Build Road Markings" runs.',
  },
  {
    id: 'osm-bridge-decks',
    name: 'Build Bridge Decks',
    description:
      'Rebuild bridge_decks: bridge ways joined into decks, fitted to their man_made=bridge outlines, with a height every 6 m solved from Mapterhorn terrain and what each passes over, pier positions, and precomputed deck and road-marking meshes. Mesh files are written to BRIDGE_MESH_DIR for the tile API.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/generate-bridge-decks.ts'] },
    params: [
      { name: 'bbox', label: 'Area (w,s,e,n)', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'blank = the REGIONS areas' },
      { name: 'cell', label: 'Cell size (degrees)', type: 'number', decimal: true, apply: 'flag', flag: '--cell', default: 0.25 },
    ],
    source: 'import/generate-bridge-decks.ts',
    notes:
      'Rebuilds the decks anchored in each cell in place, so tiles keep serving meanwhile and a run can be stopped and resumed. A blank area covers each area of the regions REGIONS selects; with REGIONS=global it refuses to start, since the planet takes days, so give an area. Fetches Mapterhorn terrain tiles (about 90 KB each, one per 1.5 km² that has bridges) from tiles.mapterhorn.com unless BRIDGE_DECKS_DEM_TILES points elsewhere. Downtown Charlotte, 166 decks, took 7 s; the whole US is estimated at 4–10 hours. Each cell built is recorded, and OSM Update keeps the decks there current (see Update Bridge Decks). Restart Martin afterwards on an instance that caches tiles.',
  },
  {
    id: 'osm-bridge-decks-update',
    name: 'Update Bridge Decks',
    description:
      'Rebuild the bridge decks recent replication diffs touched: bridges added, moved, retagged or deleted, and decks whose approaches, crossings or water changed.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/update-bridge-decks.ts'] },
    params: [
      {
        name: 'BRIDGE_DECKS_MAX_CELLS',
        label: 'Cells per run',
        type: 'number',
        apply: 'env',
        envVar: 'BRIDGE_DECKS_MAX_CELLS',
        placeholder: 'blank = 1000',
        description: 'Cells of 0.025° (about 2.5 km) rebuilt in one run. The newest changes go first; what is left stays queued for the next.',
      },
    ],
    source: 'import/update-bridge-decks.ts',
    notes:
      'OSM Update runs this after each replication cycle unless its "Update bridge decks" switch is off. The queue (detail_dirty) is filled by scripts/replicate-extract.sh under the same switch, so a database updated through osm2pgsql\'s middle tables has nothing to work off. Only writes inside the cells Build Bridge Decks recorded. Does nothing without bridge_decks and bridge_deck_cells, and empties the queue with BRIDGE_DECKS_DEM_TILES=off. A cell that fails is skipped and its entries retried later, up to three runs. Steps aside while "Build Bridge Decks" runs.',
  },
  {
    id: 'osm-bridge-decks-queue-ele',
    name: 'Queue Bridge Decks Tagged ele',
    description:
      'Queue every bridge deck in the conterminous US that OSM gives a height with `ele` (on its nodes, its ways or its man_made=bridge outline), for Update Bridge Decks to rebuild. Run once after upgrading to 0.10.55, which reads `ele` as height above EGM96 and converts it to the terrain\'s NAVD88.',
    category: 'osm',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'sql:queue-bridge-decks-ele.sql' },
    source: 'import/queue-bridge-decks-ele.sql',
    notes:
      'Replication only queues a deck when its OSM data changes, so a deck built before the upgrade keeps its old height, 0.1–1.2 m high, until queued here. Then run Update Bridge Decks, or let the next OSM Update work it off, BRIDGE_DECKS_MAX_CELLS cells a run. Idempotent: a box already waiting is not queued twice. Needs detail_dirty, which exists once Build Bridge Decks has recorded a cell.',
  },
  {
    id: 'osm-bridge-node-heights',
    name: 'Load Bridge Node Heights',
    description:
      'Fill bridge_node_heights with the deck heights in config/bridge-node-heights/, measured from public lidar on bridges that OSM gives no `ele`.',
    category: 'osm',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/load-bridge-node-heights.ts'] },
    source: 'import/load-bridge-node-heights.ts',
    notes:
      'Optional: decks are built without it. Leaves the table with exactly the rows of the file. A deck takes the heights when its area is next built, so run Build Bridge Decks over those areas afterwards. An `ele` in OSM comes before them, and a node moved in OSM loses its height. The API creates the table when it starts.',
  },
  {
    id: 'osm-tunnel-cuts',
    name: 'Build Tunnel Cuts',
    description:
      'Rebuild tunnel_cuts: the cut dug down to every portal where a tunnel comes out of the ground, with its floor, retaining walls and headwall solved from the tunnel, the roads and surfaces it opens onto, the buildings and walls around it, and Mapterhorn terrain. Served in the detail tiles, so a map draws and carves each cut without solving it.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/generate-tunnel-cuts.ts'] },
    params: [
      { name: 'bbox', label: 'Area (w,s,e,n)', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'blank = the REGIONS areas' },
      { name: 'cell', label: 'Cell size (degrees)', type: 'number', decimal: true, apply: 'flag', flag: '--cell', default: 0.05 },
      {
        name: 'GENERATOR_WORKERS',
        label: 'Cells at once',
        type: 'number',
        apply: 'env',
        envVar: 'GENERATOR_WORKERS',
        placeholder: 'blank = 4',
        description: 'Cells worked out at the same time. They are stored one at a time, in order, so the result does not depend on it.',
      },
    ],
    source: 'import/generate-tunnel-cuts.ts',
    notes:
      'Reads the area\'s tunnels once by their tag, then rebuilds in place only the cells a tunnel ends in, so tiles keep serving meanwhile and a run can be stopped and started again. A blank area covers each area of the regions REGIONS selects; with REGIONS=global it refuses to start, so give an area. Fetches Mapterhorn terrain tiles around each portal unless BRIDGE_DECKS_DEM_TILES points elsewhere. OSM Update keeps the cuts current afterwards (see Update Tunnel Cuts). Restart Martin afterwards on an instance that caches tiles.',
  },
  {
    id: 'osm-road-beds',
    name: 'Build Road Beds',
    description:
      'Rebuild road_beds: the stretches of motorways, trunk and primary roads on the ground whose carriageway the terrain does not hold level, its embankment\'s or cutting\'s walls blurred into slopes, with the height the ground is levelled to under them. Served with the tunnel cuts in the detail tiles, so a map fills the ground level under the road and its paint stops leaning and wobbling.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/generate-road-beds.ts'] },
    params: [
      { name: 'bbox', label: 'Area (w,s,e,n)', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'blank = the REGIONS areas' },
      { name: 'cell', label: 'Cell size (degrees)', type: 'number', decimal: true, apply: 'flag', flag: '--cell', default: 0.25 },
      {
        name: 'GENERATOR_WORKERS',
        label: 'Cells at once',
        type: 'number',
        apply: 'env',
        envVar: 'GENERATOR_WORKERS',
        placeholder: 'blank = 4',
        description: 'Cells worked out at the same time. They are stored one at a time, in order, so the result does not depend on it.',
      },
    ],
    source: 'import/generate-road-beds.ts',
    notes:
      'Each cell replaces the beds of every road crossing it, so tiles keep serving meanwhile and a run can be stopped and started again. Cells holding neither such a road nor a bed are passed over. A blank area covers each area of the regions REGIONS selects; with REGIONS=global it refuses to start, so give an area. Fetches Mapterhorn terrain tiles along each road unless BRIDGE_DECKS_DEM_TILES points elsewhere. Not yet kept current by OSM Update: run it again after large road changes. Restart Martin afterwards on an instance that caches tiles.',
  },
  {
    id: 'osm-tunnel-cuts-update',
    name: 'Update Tunnel Cuts',
    description:
      'Rebuild the tunnel cuts recent replication diffs touched: tunnels added, moved, retagged or deleted, and cuts whose roads, surfaces, buildings or walls changed.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/update-tunnel-cuts.ts'] },
    params: [
      {
        name: 'TUNNEL_CUTS_MAX_BOXES',
        label: 'Boxes per run',
        type: 'number',
        apply: 'env',
        envVar: 'TUNNEL_CUTS_MAX_BOXES',
        placeholder: 'blank = 500',
        description: 'Queued boxes rebuilt in one run. What is left stays queued for the next.',
      },
    ],
    source: 'import/update-tunnel-cuts.ts',
    notes:
      'OSM Update runs this after each replication cycle unless its "Update tunnel cuts" switch is off. The queue (detail_dirty) is filled by scripts/replicate-extract.sh under the same switch, and only once Build Tunnel Cuts has stored a cut. Empties the queue with BRIDGE_DECKS_DEM_TILES=off. A box that fails is skipped and retried later, up to three runs. Steps aside while "Build Tunnel Cuts" runs.',
  },
  {
    id: 'osm-sidewalk-street-names',
    name: 'Build Sidewalk Street Names',
    description:
      'Rebuild sidewalk_street_names: the street each unnamed sidewalk, footway, path or cycleway runs beside, along its length, found from the named roads parallel to it. /route names walking stretches from it, so directions say "Continue on W 3rd St" rather than "Continue".',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/generate-sidewalk-street-names.ts'] },
    params: [
      { name: 'bbox', label: 'Area (w,s,e,n)', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'blank = the REGIONS areas' },
      { name: 'cell', label: 'Cell size (degrees)', type: 'number', decimal: true, apply: 'flag', flag: '--cell', default: 0.02 },
      {
        name: 'GENERATOR_WORKERS',
        label: 'Cells at once',
        type: 'number',
        apply: 'env',
        envVar: 'GENERATOR_WORKERS',
        placeholder: 'blank = 4',
        description: 'Cells worked out at the same time. They are stored one at a time, in order, so the result does not depend on it.',
      },
    ],
    source: 'import/generate-sidewalk-street-names.ts',
    notes:
      'Rebuilds the cells that hold a pedestrian way, in place, so routes keep their names meanwhile and a run can be stopped and started again. Costs a little over a second per thousand pedestrian ways. A blank area covers each area of the regions REGIONS selects; with REGIONS=global it refuses to start, so give an area. OSM Update keeps the names current afterwards (see Update Sidewalk Street Names). Street names along routes need the routing graph built with osm_way_id (Rebuild GraphHopper).',
  },
  {
    id: 'osm-sidewalk-street-names-update',
    name: 'Update Sidewalk Street Names',
    description:
      'Rename the sidewalks around the highways recent replication diffs touched: sidewalks added, moved or deleted, and streets beside them renamed, moved or deleted.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/update-sidewalk-street-names.ts'] },
    params: [
      {
        name: 'SIDEWALK_STREET_NAMES_MAX_BOXES',
        label: 'Boxes per run',
        type: 'number',
        apply: 'env',
        envVar: 'SIDEWALK_STREET_NAMES_MAX_BOXES',
        placeholder: 'blank = 2000',
        description: 'Queued boxes renamed in one run. What is left stays queued for the next.',
      },
    ],
    source: 'import/update-sidewalk-street-names.ts',
    notes:
      'OSM Update runs this after each replication cycle unless its "Update sidewalk street names" switch is off. The queue (detail_dirty) is filled by scripts/replicate-extract.sh under the same switch, and only once Build Sidewalk Street Names has stored a row. A box that fails is skipped and retried later, up to three runs. Steps aside while "Build Sidewalk Street Names" runs.',
  },
  {
    id: 'osm-elevate-bicycle-ways',
    name: 'Elevate Bicycle Ways',
    description:
      'Write each cycle way\'s heights along its bridge decks and through its tunnels into bicycle_ways.elevation, which its tiles serve, so a 3D map draws it on the deck or underground.',
    category: 'osm',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/elevate-bicycle-ways.ts'] },
    params: [{ name: 'bbox', label: 'Area (w,s,e,n)', type: 'string', format: 'bbox', apply: 'flag', flag: '--bbox', placeholder: 'blank = everywhere' }],
    source: 'import/elevate-bicycle-ways.ts',
    notes:
      'Run after Build Bridge Decks and Build Tunnel Cuts, and again after either rebuilds. Reads the decks, tunnels and portals around each batch of ways and Mapterhorn terrain, and writes only values that changed. Restart Martin afterwards on an instance that caches tiles.',
  },
  {
    id: 'portolan-elevate',
    name: 'Elevate Transit Tiles',
    description:
      'Write the heights of transit ribbons, stations and stop marks on bridge decks and in tunnels into the portolan tile pyramids. Portolan Sync does this for each pyramid it builds; run this after the decks or tunnels change.',
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/elevate-portolan.ts'] },
    params: [{ name: 'feeds', label: 'Feeds', type: 'string', format: 'identifiers', apply: 'flag', flag: '--feeds', placeholder: 'blank = every pyramid' }],
    source: 'import/elevate-portolan.ts',
    notes: 'Replaces each tile whole, so the map keeps serving throughout. Tiles at zoom 13 and above only. Refreshes the merged pyramid afterwards.',
  },
  {
    id: 'portolan-merge',
    name: 'Merge Transit Tiles',
    description:
      'Bring the merged pyramids, `_local` for city systems and `_intercity` for rail that crosses countries, up to date with the live per-feed pyramids. Portolan Sync and Elevate Transit Tiles run it themselves; run it after editing pyramids or index.json by hand.',
    category: 'transit',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'nice', args: ['-n', '10', 'bun', 'run', 'import/merge-portolan.ts'] },
    params: [
      {
        name: 'if-stale',
        label: 'Only if a pyramid changed',
        type: 'boolean',
        apply: 'flag',
        default: false,
        description: 'Exit at once when no per-feed pyramid or index.json changed since the last merge.',
      },
    ],
    source: 'import/merge-portolan.ts',
    notes: 'Rewrites only tiles whose inputs changed. A feed whose max zoom or mode widths differ from the rest of its tier stays out and draws from its own pyramid; the run lists them.',
  },
  {
    id: 'portolan-stop-names',
    name: 'Apply Portolan Stop Names',
    description:
      "Rename stops in the GTFS zips on disk to portolan's OSM names (\"McDowell St CityLYNX\" → \"McDowell Street\"), and move bus stops onto their poles. The GTFS importer already does this for every feed it downloads; this catches up feeds that haven't changed upstream since.",
    category: 'transit',
    danger: 'caution',
    longRunning: true,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'import/apply-portolan-stop-names.ts'] },
    params: [
      {
        name: 'feed-ids',
        label: 'Feed ids',
        type: 'string',
        apply: 'flag',
        description: 'Comma-separated feed ids or onestop ids. Empty means every feed.',
      },
      {
        name: 'dry-run',
        label: 'Dry run',
        type: 'boolean',
        apply: 'flag',
        default: false,
        description: 'List what would be renamed without writing anything.',
      },
    ],
    source: 'import/apply-portolan-stop-names.ts',
    notes: 'Rewrites only stops.txt and the matching gtfs_stops rows, then marks the feeds motis_pending; the next Check for GTFS Updates (or Rebuild MOTIS) publishes them. A stop the agency has renamed or moved since portolan built keeps the agency\'s version.',
  },
  {
    id: 'search-intersections',
    name: 'Generate Intersections',
    description: 'Find points where differently-named roads cross and insert synthetic intersection rows for search.',
    category: 'search',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exec: { kind: 'internal', handler: 'sql:generate-intersections.sql' },
    source: 'import/generate-intersections.sql',
    notes: 'Deletes stale intersection rows (osm_type=X) then rebuilds.',
  },
  {
    id: 'search-power-outlets',
    name: 'Backfill Power Outlet Category',
    description:
      'Tag places that offer a public power outlet (device charging stations, power supply cabinets, venues with power_supply or household socket:* tags) with the power/outlet category, so they can be browsed with one filter. Also removes it from places that no longer qualify.',
    category: 'search',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'internal', handler: 'sql:backfill-power-outlets.sql' },
    source: 'import/backfill-power-outlets.sql',
    notes:
      'Run once on a database imported before the category existed, and again on one that ran it under 0.6.0, which also tagged EV chargers. Imports and replication keep it current after that. One full scan of geo_places. Idempotent.',
  },
  {
    id: 'search-addresses',
    name: 'Build Address Index',
    description:
      "Build the Pelias geocoder index from each region's address settings: Who's-on-First, OpenAddresses, OSM addresses and street names. Street-address search stays unavailable until this has run.",
    category: 'search',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bun', args: ['run', 'scripts/build-pelias.ts'] },
    params: [
      REGIONS_PARAM,
      {
        name: 'RESET_INDEX',
        label: 'Reset index',
        type: 'boolean',
        apply: 'env',
        envVar: 'RESET_INDEX',
        default: false,
        description:
          'Drop the index and rebuild from scratch. Needed after removing a region or address files, whose documents a re-import leaves in place.',
      },
    ],
    source: 'scripts/build-pelias.ts',
    notes:
      'Needs Elasticsearch created once with `docker compose --profile pelias up -d elasticsearch`. Hours for a state, most of a day for a country; downloads are kept, so a re-run resumes.',
  },

  // ── Routing Graphs ────────────────────────────────────────────────────
  {
    id: 'routing-graphhopper',
    name: 'Rebuild GraphHopper',
    description:
      'Add straight paths across pedestrian areas to the PBF (region-walk.osm.pbf), build a new routing graph from it in a separate container (with the server stopped, unless built alongside), check it, then swap it in and restart GraphHopper. Skips itself when the serving graph is already built from the current extract.',
    category: 'routing',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/rebuild-graphhopper.sh'] },
    params: [
      {
        name: 'FORCE_REBUILD',
        label: 'Force rebuild',
        type: 'boolean',
        apply: 'env',
        envVar: 'FORCE_REBUILD',
        default: false,
        description:
          'Rebuild even when the graph is already built from the current extract. Needed after a graphhopper-config.yml change, which the freshness check cannot see.',
      },
      {
        name: 'verify-route',
        label: 'Trial route before swapping',
        type: 'select',
        apply: 'env',
        envVar: 'GRAPHHOPPER_VERIFY_ROUTE',
        default: 'auto',
        options: [
          { label: 'Auto (only on hosts with enough RAM)', value: 'auto' },
          { label: 'Always', value: '1' },
          { label: 'Never', value: '0' },
        ],
        description:
          'Start a second GraphHopper on the new graph and route through it before the swap. It needs another serving heap plus page cache beside the live server, so auto skips it under GRAPHHOPPER_VERIFY_MIN_RAM_GB (48 GB).',
      },
      {
        name: 'build-alongside',
        label: 'Keep routing up during the build',
        type: 'select',
        apply: 'env',
        envVar: 'GRAPHHOPPER_BUILD_ALONGSIDE',
        default: 'false',
        options: [
          { label: 'No: stop the server for the build', value: 'false' },
          { label: 'Auto (only if the build heap plus 4 GB is free)', value: 'auto' },
          { label: 'Yes: build beside the live server', value: 'true' },
        ],
        description:
          'Building alongside holds two GraphHopper JVMs in memory for the whole build. By default the server is stopped, so routing is down for the build; the new graph is still checked before the swap and the old one kept for rollback.',
      },
      {
        name: 'allow-smaller',
        label: 'Accept a much smaller graph',
        type: 'boolean',
        apply: 'flag',
        flag: '--allow-smaller',
        default: false,
        description: 'Swap in a new graph under half the size of the current one. Only when the region was meant to shrink.',
      },
      {
        name: 'rollback',
        label: 'Roll back instead',
        type: 'boolean',
        apply: 'flag',
        flag: '--rollback',
        default: false,
        description: 'Build nothing: swap the live graph with graph-cache.prev and restart. Run again to undo.',
      },
      {
        name: 'expire-prev',
        label: 'Only release the old rollback copy',
        type: 'boolean',
        apply: 'flag',
        flag: '--expire-prev',
        default: false,
        description: 'Build nothing: delete graph-cache.prev if it is older than GRAPHHOPPER_PREV_KEEP_DAYS days and the live copy is serving.',
      },
    ],
    source: 'scripts/rebuild-graphhopper.sh',
    notes:
      'Needs free space of about 1.2x the current graph on the OSM volume and refuses to start without it. The job lasts as long as the graph import, hours for a country; built alongside, routing is down only for the restart at the end. The previous graph is kept at graph-cache.prev, which costs another full graph on disk.',
  },
  {
    id: 'routing-valhalla',
    name: 'Rebuild Valhalla',
    description: 'Wipe Valhalla tiles, regenerate + patch valhalla.json, and restart the container to rebuild tiles from the PBF.',
    category: 'routing',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/rebuild-valhalla.sh'] },
    source: 'scripts/rebuild-valhalla.sh',
    notes:
      'No Valhalla service ships in docker-compose.yml — this is only useful on a deployment that adds one. GraphHopper is the street router the API actually calls.',
  },
  {
    id: 'routing-graphhopper-osm',
    name: 'Prepare GraphHopper OSM',
    description:
      'Produce region-walk.osm.pbf: the extract plus straight paths across pedestrian areas, so walking routes cross a plaza rather than following its outline. Rebuild GraphHopper runs this first.',
    category: 'routing',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'bash', args: ['scripts/prepare-graphhopper-osm.sh'] },
    source: 'scripts/prepare-graphhopper-osm.sh',
  },
  {
    id: 'routing-motis-osm',
    name: 'Prepare MOTIS OSM',
    description: 'Produce region-transit.osm.pbf by synthesizing platform connector ways so MOTIS can route to underground platforms.',
    category: 'routing',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'process', command: 'bash', args: ['scripts/prepare-motis-osm.sh'] },
    source: 'scripts/prepare-motis-osm.sh',
  },
  {
    id: 'routing-motis',
    name: 'Rebuild MOTIS Dataset',
    description:
      'Regenerate motis config from gtfs_feeds, build a fresh timetable + street graph with `motis import` into data.next (with the server stopped, unless built alongside), check it, then swap it in and restart the server.',
    category: 'routing',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/rebuild-motis.sh'] },
    params: [
      {
        name: 'verify-server',
        label: 'Trial server before swapping',
        type: 'select',
        apply: 'env',
        envVar: 'MOTIS_VERIFY_SERVER',
        default: 'auto',
        options: [
          { label: 'Auto (when the dataset fits in free memory)', value: 'auto' },
          { label: 'Always', value: '1' },
          { label: 'Never', value: '0' },
        ],
        description: 'Load the new dataset in a second MOTIS and query it before the swap.',
      },
      {
        name: 'build-alongside',
        label: 'Keep transit up during the import',
        type: 'select',
        apply: 'env',
        envVar: 'MOTIS_BUILD_ALONGSIDE',
        default: 'false',
        options: [
          { label: 'No: stop the server for the import', value: 'false' },
          { label: 'Auto (only if 12 GB is free)', value: 'auto' },
          { label: 'Yes: import beside the live server', value: 'true' },
        ],
        description:
          'A US import peaks at 5–8 GB beside a live server of about 5 GB. By default the server is stopped, so transit is down for the import; the new dataset is still checked before the swap and the old one kept for rollback.',
      },
      {
        name: 'rollback',
        label: 'Roll back instead',
        type: 'boolean',
        apply: 'flag',
        flag: '--rollback',
        default: false,
        description: 'Build nothing: swap the live dataset with data.prev and restart. Run again to undo.',
      },
      {
        name: 'accept-loss',
        label: 'Accept lost service',
        type: 'boolean',
        apply: 'flag',
        flag: '--accept-loss',
        default: false,
        description: 'Swap the new dataset in even if feeds or many trips are lost. For after removing feeds or a region on purpose.',
      },
      {
        name: 'expire-prev',
        label: 'Only release the old rollback copy',
        type: 'boolean',
        apply: 'flag',
        flag: '--expire-prev',
        default: false,
        description: 'Build nothing: delete data.prev if it is older than MOTIS_PREV_KEEP_DAYS days and the live copy is serving.',
      },
    ],
    source: 'scripts/rebuild-motis.sh',
    notes:
      'REQUIRED after every GTFS import and after any MOTIS version bump — `motis server` only serves the pre-built dataset and never re-imports, so a plain restart keeps serving stale schedules. A dataset that fails its checks (no tt.bin, no trips, or many feeds or trips fewer in the next 14 days than the live one) is discarded and the live one is left alone. The previous dataset is kept at /data/data.prev. Needs free space of about 1.2x the current dataset on the gtfs-data volume.',
  },

  // ── Database & Migration (in-process via existing admin service) ───────
  {
    id: 'db-full-migration',
    name: 'Run Full Migration',
    description: 'Post-import → generate codes → abbreviations → resolve parent context → rebuild tsvectors. Makes the DB search-ready after an import.',
    category: 'database',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'internal', handler: 'admin:full-migration' },
    source: 'src/services/admin.service.ts',
  },
  {
    id: 'db-post-import',
    name: 'Run Post-Import SQL',
    description: 'Add post-import columns, extract structured fields (address, hours, phones…), and build indexes.',
    category: 'database',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'admin:post-import' },
    source: 'import/post-import.sql',
  },
  {
    id: 'db-generate-codes',
    name: 'Generate Codes',
    description: 'Extract IATA, ICAO, ref, short_name, abbreviation, and alt_name codes from OSM tags into the codes column.',
    category: 'database',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'admin:generate-codes' },
    source: 'src/services/admin.service.ts',
  },
  {
    id: 'db-generate-abbreviations',
    name: 'Generate Abbreviations',
    description: 'Generate first-letter abbreviations for multi-word Latin-script names into name_abbrev.',
    category: 'database',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'internal', handler: 'admin:generate-abbreviations' },
    source: 'src/services/admin.service.ts',
  },
  {
    id: 'db-resolve-parent-context',
    name: 'Resolve Parent Context (full)',
    description: 'Spatial join to populate parent_context (admin boundary names + address) for all named places.',
    category: 'database',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exclusive: true,
    exec: { kind: 'internal', handler: 'admin:resolve-parent-context' },
    source: 'import/resolve-parent-context.sql',
    notes: 'A large spatial join — minutes to tens of minutes on large datasets.',
  },
  {
    id: 'db-resolve-parent-context-incremental',
    name: 'Resolve Parent Context (incremental)',
    description: 'Resolve parent_context only for new/changed POIs plus a boundary-change cascade. For daily diff updates.',
    category: 'database',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'internal', handler: 'admin:resolve-parent-context-incremental' },
    source: 'import/resolve-parent-context-incremental.sql',
  },
  {
    id: 'db-rebuild-tsvectors',
    name: 'Rebuild TSVectors',
    description: 'Rebuild full-text search vectors for all named places (includes name_abbrev, categories, parent_context).',
    category: 'database',
    danger: 'caution',
    longRunning: true,
    confirm: true,
    exec: { kind: 'internal', handler: 'admin:rebuild-tsvectors' },
    source: 'src/services/admin.service.ts',
  },
  {
    id: 'db-build-search-lexicon',
    name: 'Rebuild Search Lexicon',
    description:
      'Rebuild the word list search corrects misspellings against ("warehouse" → "Wearhouse"). Imports build it; run this after OSM updates so new names can be corrected towards. One pass over the named places, then an atomic swap, so search keeps working throughout.',
    category: 'database',
    danger: 'safe',
    longRunning: true,
    confirm: false,
    exec: { kind: 'internal', handler: 'admin:build-search-lexicon' },
    source: 'import/build-search-lexicon.sql',
  },

  // ── Config Generation ─────────────────────────────────────────────────
  {
    id: 'config-pelias',
    name: 'Generate Pelias Config',
    description: 'Regenerate the imports block of pelias/pelias.json from the unified REGIONS config.',
    category: 'config',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'scripts/generate-pelias-config.ts'] },
    params: [REGIONS_PARAM],
    source: 'scripts/generate-pelias-config.ts',
  },
  {
    id: 'config-fetch-boundaries',
    name: 'Fetch Boundary Catalog',
    description:
      "Download Geofabrik's extract index (every importable region, with its real boundary geometry and download URLs) into the boundary_catalog table. Run this before defining regions by name in Regions → Add by name. No API key required.",
    category: 'config',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bun', args: ['run', 'scripts/fetch-boundaries.ts'] },
    params: [
      {
        name: 'search',
        label: 'Search after fetching',
        type: 'string',
        format: 'text',
        apply: 'flag',
        flag: '--search',
        placeholder: 'e.g. colorado (blank = just refresh)',
      },
    ],
    source: 'scripts/fetch-boundaries.ts',
    notes:
      'Replaces the cached catalog wholesale, so retired upstream extracts stop being offered. Safe to re-run.',
  },
  {
    id: 'config-check-log-rotation',
    name: 'Check Log Rotation',
    description:
      'Report containers whose Docker log file is uncapped, and how large each has grown. Log options are baked in at container creation, so a service started before the cap was added keeps growing until it is recreated.',
    category: 'config',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exec: { kind: 'process', command: 'bash', args: ['scripts/check-log-rotation.sh'] },
    source: 'scripts/check-log-rotation.sh',
    notes:
      'Read-only: it prints the recreate command rather than running it, because recreating motis after a :latest pull needs a timetable re-import first. Exits non-zero when anything is uncapped, so it can gate a cron job. Sizes only show when run as root.',
  },
  {
    id: 'db-backup',
    name: 'Back Up Database',
    description:
      'Dump the tables an import cannot rebuild (accounts, API keys, credits, usage, schedules, job history, regions, landmark state) to /data/backups, check the dump with pg_restore, and upload it to object storage when BACKUP_S3_BUCKET is set. Old copies are pruned in both places.',
    category: 'database',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/backup-db.sh'] },
    params: [
      {
        name: 'local-only',
        label: 'Skip the upload',
        type: 'boolean',
        apply: 'flag',
        default: false,
        description: 'Keep this dump on the server only, and leave remote backups unpruned.',
      },
      {
        name: 'BACKUP_KEEP_LOCAL_DAYS',
        label: 'Keep local copies (days)',
        type: 'number',
        apply: 'env',
        envVar: 'BACKUP_KEEP_LOCAL_DAYS',
        placeholder: 'blank = server default (7)',
        description: 'The dump just written is always kept.',
      },
      {
        name: 'BACKUP_KEEP_REMOTE_DAYS',
        label: 'Keep remote copies (days)',
        type: 'number',
        apply: 'env',
        envVar: 'BACKUP_KEEP_REMOTE_DAYS',
        placeholder: 'blank = server default (30)',
        description: 'The newest remote dump is always kept.',
      },
    ],
    source: 'scripts/backup-db.sh',
    notes:
      'The table list is src/admin/backup-tables.ts. Fails the job on any error, including a dump that does not list every table, so a scheduled run that stops working shows up in Jobs.',
  },
  {
    id: 'db-restore-drill',
    name: 'Restore Drill',
    description:
      'Restore a backup into a scratch database next to the live one and print each table\'s row count, to prove the backups restore. The live database is not touched.',
    category: 'database',
    danger: 'caution',
    longRunning: false,
    confirm: true,
    exclusive: true,
    exec: { kind: 'process', command: 'bash', args: ['scripts/restore-db.sh'] },
    params: [
      {
        name: 'source',
        label: 'Backup',
        type: 'string',
        format: 'path',
        apply: 'positional',
        placeholder: 'latest, barrelman-20261104T021500Z.dump, or an object key',
        description: 'Blank or "latest" takes the newest local dump, then the newest in the bucket.',
      },
      {
        name: 'target-db',
        label: 'Scratch database',
        type: 'string',
        apply: 'flag',
        placeholder: 'blank = barrelman_restore_<time>',
        description: 'Must start with barrelman_restore. An existing one is dropped only if a previous drill created it.',
      },
      {
        name: 'drop-after',
        label: 'Drop it afterwards',
        type: 'boolean',
        apply: 'flag',
        default: true,
      },
    ],
    source: 'scripts/restore-db.sh',
    notes:
      'Restoring over the live database is a shell-only step with a confirmation variable; see Operations → Backups in the docs.',
  },
  {
    id: 'billing-reconcile',
    name: 'Reconcile Billing',
    description:
      'Re-read every Polar-linked account\'s subscription and correct its plan and billing period, then log any account whose Polar meter disagrees with the overage barrelman has reported this period.',
    category: 'database',
    danger: 'safe',
    longRunning: false,
    confirm: false,
    exclusive: true,
    exec: { kind: 'internal', handler: 'billing:reconcile' },
    source: 'src/services/billing-reconcile.service.ts',
    notes:
      'Does nothing unless billing is enabled. Meter drift is only logged, never corrected; a pass still in flight or a meter that resets on another day both show up as drift.',
  },
]

export function getScript(id: string): ScriptDef | undefined {
  return SCRIPTS.find((s) => s.id === id)
}
