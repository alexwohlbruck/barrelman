-- osm2pgsql flex output configuration
-- Imports ALL OSM objects into a single geo_places table
-- Two geometry columns: centroid (Point) and geom (real shape)

local places = osm2pgsql.define_table({
    name = 'geo_places',
    ids = { type = 'any', id_column = 'osm_id', type_column = 'osm_type' },
    columns = {
        { column = 'id', type = 'text', not_null = true },
        { column = 'name', type = 'text' },
        { column = 'names', sql_type = 'text[]' },
        { column = 'tags', type = 'jsonb', not_null = true },
        { column = 'categories', sql_type = 'text[]' },
        { column = 'centroid', type = 'point', projection = 4326, not_null = true },
        { column = 'geom', type = 'geometry', projection = 4326, not_null = true },
        { column = 'geom_type', type = 'text', not_null = true },
        { column = 'admin_level', type = 'int' },
        -- Generated column, computed by Postgres during osm2pgsql's own COPY:
        -- deriving it post-import was a single 11-hour statement at US scale
        -- (measured — ~30 min of ST_Area math, the rest rewriting half the
        -- table through live indexes). create_only keeps osm2pgsql from
        -- trying to write it, and replication re-inserts recompute it for
        -- free. post-import.sql backfills databases imported before this
        -- column existed (as a plain real column there).
        { column = 'area_m2', sql_type = 'real GENERATED ALWAYS AS ((ST_Area(geom::geography))::real) STORED', create_only = true },
    },
})

-- ============================================================
-- Bicycle infrastructure tables
-- ============================================================

local bicycle_ways = osm2pgsql.define_table({
    name = 'bicycle_ways',
    ids = { type = 'way', id_column = 'osm_id' },
    columns = {
        { column = 'name', type = 'text' },
        { column = 'infra_type', type = 'text', not_null = true },
        { column = 'highway', type = 'text' },
        { column = 'cycleway', type = 'text' },
        { column = 'cycleway_left', type = 'text' },
        { column = 'cycleway_right', type = 'text' },
        { column = 'bicycle', type = 'text' },
        { column = 'surface', type = 'text' },
        { column = 'state', type = 'text' },  -- nil, 'proposed', or 'construction'
        { column = 'oneway', type = 'int' },
        { column = 'bridge', type = 'bool' },
        { column = 'tunnel', type = 'bool' },
        -- Heights on decks and through tunnels, written by import/elevate-bicycle-ways.ts.
        { column = 'elevation', type = 'text' },
        { column = 'geom', type = 'linestring', projection = 4326, not_null = true },
    },
})

local bicycle_routes = osm2pgsql.define_table({
    name = 'bicycle_routes',
    ids = { type = 'relation', id_column = 'osm_id' },
    columns = {
        { column = 'name', type = 'text' },
        { column = 'ref', type = 'text' },
        { column = 'network', type = 'text' },
        { column = 'route_type', type = 'text' },
        { column = 'geom', type = 'multilinestring', projection = 4326, not_null = true },
    },
})

-- The nodes an area relation names for its label: members with the role `label`
-- or `admin_centre`. Where the node stands is read from geo_places.
local area_label_nodes = osm2pgsql.define_table({
    name = 'area_label_nodes',
    ids = { type = 'relation', id_column = 'relation_id' },
    columns = {
        { column = 'role', type = 'text', not_null = true },
        { column = 'node_id', type = 'int8', not_null = true },
    },
})

-- scripts/backfill-area-label-nodes.sh mirrors this for an existing database.
local function insert_area_label_nodes(object)
    for _, member in ipairs(object.members) do
        if member.type == 'n' and (member.role == 'label' or member.role == 'admin_centre') then
            area_label_nodes:insert({ role = member.role, node_id = member.ref })
        end
    end
end

-- One row per from x to way pair of a type=restriction relation with a via node.
local turn_restrictions = osm2pgsql.define_table({
    name = 'turn_restrictions',
    ids = { type = 'relation', id_column = 'relation_id' },
    columns = {
        { column = 'restriction', type = 'text', not_null = true },
        { column = 'from_way', type = 'int8', not_null = true },
        { column = 'via_node', type = 'int8', not_null = true },
        { column = 'to_way', type = 'int8', not_null = true },
    },
})

local function excepts_motorcar(except)
    if not except then return false end
    for value in string.gmatch(except, '[^;]+') do
        if value:match('^%s*(.-)%s*$') == 'motorcar' then return true end
    end
    return false
end

local function insert_turn_restriction(object, tags)
    local restriction = tags['restriction:motorcar'] or tags['restriction']
    if not restriction or excepts_motorcar(tags['except']) then return end
    local from, to, via = {}, {}, {}
    for _, member in ipairs(object.members) do
        if member.role == 'from' and member.type == 'w' then
            from[#from + 1] = member.ref
        elseif member.role == 'to' and member.type == 'w' then
            to[#to + 1] = member.ref
        elseif member.role == 'via' then
            if member.type ~= 'n' then return end
            via[#via + 1] = member.ref
        end
    end
    if #via ~= 1 then return end
    for _, from_way in ipairs(from) do
        for _, to_way in ipairs(to) do
            turn_restrictions:insert({
                restriction = restriction,
                from_way = from_way,
                via_node = via[1],
                to_way = to_way,
            })
        end
    end
end

-- Classify the bicycle infrastructure type from OSM tags.
-- Returns (infra_type, state) where state is nil, 'proposed', or 'construction'.
-- Returns (nil, nil) if the way has no bicycle-relevant infrastructure.
local function derive_bicycle_infra_type(tags)
    local highway = tags['highway']
    local cycleway = tags['cycleway']
    local cycleway_left = tags['cycleway:left'] or tags['cycleway:both']
    local cycleway_right = tags['cycleway:right'] or tags['cycleway:both']
    local bicycle = tags['bicycle']

    -- Detect proposed / under-construction state
    local state = nil

    -- highway=proposed + proposed=cycleway  OR  highway=construction + construction=cycleway
    if highway == 'proposed' then
        if tags['proposed'] == 'cycleway' or tags['proposed:highway'] == 'cycleway'
            or tags['proposed:bicycle'] then
            return 'cycleway', 'proposed'
        end
        return nil, nil
    end
    if highway == 'construction' then
        if tags['construction'] == 'cycleway' or tags['construction:highway'] == 'cycleway' then
            return 'cycleway', 'construction'
        end
        return nil, nil
    end

    -- Lifecycle-prefix tagging drops `highway` altogether: `proposed:highway=cycleway`.
    if not highway then
        if tags['proposed:highway'] == 'cycleway' then return 'cycleway', 'proposed' end
        if tags['construction:highway'] == 'cycleway' then return 'cycleway', 'construction' end
    end

    -- cycleway:*=proposed or cycleway:*=construction on existing roads
    if cycleway == 'proposed' or cycleway_left == 'proposed' or cycleway_right == 'proposed'
        or tags['proposed:cycleway'] then
        state = 'proposed'
    elseif cycleway == 'construction' or cycleway_left == 'construction' or cycleway_right == 'construction'
        or tags['construction:cycleway'] then
        state = 'construction'
    end

    -- Dedicated cycleway (highway=cycleway)
    if highway == 'cycleway' then return 'cycleway', state end

    -- Bicycle road / cycle street
    if tags['bicycle_road'] == 'yes' then return 'bicycle_road', state end
    if tags['cyclestreet'] == 'yes' then return 'cycle_street', state end

    -- Cycle track alongside road (physically separated)
    if cycleway == 'track' or cycleway_left == 'track' or cycleway_right == 'track' then
        return 'cycle_track', state
    end

    -- Cycle lane (painted on road)
    if cycleway == 'lane' or cycleway_left == 'lane' or cycleway_right == 'lane' then
        return 'cycle_lane', state
    end

    -- Shared lane (sharrows)
    if cycleway == 'shared_lane' or cycleway_left == 'shared_lane' or cycleway_right == 'shared_lane' then
        return 'shared_lane', state
    end

    -- Opposite direction cycling allowed
    if cycleway == 'opposite' or cycleway == 'opposite_lane' or cycleway == 'opposite_track' then
        return 'opposite', state
    end

    -- Road shoulder open to bikes
    if cycleway == 'shoulder' or tags['shoulder:bicycle'] == 'yes' then
        return 'shoulder', state
    end

    -- If we detected a proposed/construction state but didn't match an infra type above,
    -- treat it as a generic proposed/construction cycleway
    if state then return 'cycle_lane', state end

    -- Path / footway / bridleway designated for bicycles
    if (highway == 'path' or highway == 'footway' or highway == 'bridleway')
        and bicycle == 'designated' then
        return 'path_bicycle', nil
    end

    -- Steps with bicycle ramp
    if highway == 'steps' and (tags['ramp:bicycle'] == 'yes' or bicycle == 'yes' or bicycle == 'designated') then
        return 'steps_bicycle', nil
    end

    -- Bicycle designated on any road
    if bicycle == 'designated' and highway then return 'bicycle_designated', nil end

    -- Bicycle permitted on road
    if bicycle == 'yes' and highway then return 'bicycle_yes', nil end

    return nil, nil
end

-- Ways carried by a signed bicycle route. Filled from the relations in stage 1
-- and read in stage 2, when osm2pgsql reprocesses exactly these ways.
local bicycle_route_ways = {}

-- Planned routes are often flagged only in the name: "Briar Creek Greenway (Future)".
local function is_unbuilt_route(tags)
    local state = tags['state']
    if state == 'proposed' or state == 'construction' then return true end
    local name = (tags['name'] or ''):lower()
    for _, marker in ipairs({ 'future', 'proposed', 'planned', 'construction' }) do
        if name:find(marker, 1, true) then return true end
    end
    return false
end

local function is_bicycle_route(tags)
    return tags['type'] == 'route' and tags['route'] == 'bicycle' and not is_unbuilt_route(tags)
end

-- A street a signed route rides along, with no bike tagging of its own. Mere
-- permission is outranked; a street that sends bikes to a separate path is not.
local function is_route_street(object, tags, infra_type, state)
    if not bicycle_route_ways[object.id] or not tags['highway'] or state then return false end
    if infra_type ~= nil and infra_type ~= 'bicycle_yes' then return false end
    if tags['bicycle'] == 'no' or tags['bicycle'] == 'use_sidepath' then return false end
    for _, key in ipairs({ 'cycleway', 'cycleway:both', 'cycleway:left', 'cycleway:right' }) do
        if tags[key] == 'separate' then return false end
    end
    return true
end

-- Insert a way into the bicycle_ways table if it has bicycle infrastructure
local function try_insert_bicycle_way(object, tags, linestring)
    local infra_type, state = derive_bicycle_infra_type(tags)
    if is_route_street(object, tags, infra_type, state) then infra_type = 'bicycle_route' end
    if not infra_type then return end

    local oneway_val = 0
    if tags['oneway'] == 'yes' or tags['oneway'] == '1' then oneway_val = 1
    elseif tags['oneway'] == '-1' then oneway_val = -1 end

    bicycle_ways:insert({
        name = tags['name'],
        infra_type = infra_type,
        highway = tags['highway'],
        cycleway = tags['cycleway'],
        cycleway_left = tags['cycleway:left'] or tags['cycleway:both'],
        cycleway_right = tags['cycleway:right'] or tags['cycleway:both'],
        bicycle = tags['bicycle'],
        surface = tags['surface'],
        state = state,  -- nil, 'proposed', or 'construction'
        oneway = oneway_val,
        bridge = (tags['bridge'] and tags['bridge'] ~= 'no') or false,
        tunnel = (tags['tunnel'] and tags['tunnel'] ~= 'no') or false,
        geom = linestring,
    })
end

-- ============================================================

-- POI-relevant tag keys for category derivation
-- These follow @openstreetmap/id-tagging-schema preset format
local POI_KEYS = {
    'amenity', 'shop', 'tourism', 'leisure', 'office', 'craft',
    'healthcare', 'social_facility', 'historic', 'man_made',
    'aeroway', 'public_transport', 'emergency', 'place',
    'building', 'natural', 'landuse', 'waterway', 'power',
    'railway', 'highway', 'barrier', 'entrance', 'playground',
    'club', 'gambling', 'advertising',
}

-- Public power outlets. OSM spreads them over several tags, so anything that
-- offers one also gets the umbrella category `power/outlet` and a client can
-- browse them all with one filter:
--   power=outlet                     an individual socket (gets it via POI_KEYS)
--   amenity=device_charging_station  a designated phone/laptop charging spot
--   amenity=power_supply             a cabinet of sockets (markets, quays)
--   power_supply=* / socket:<plug>   a venue that has outlets, e.g. a cafe
-- Keep this in sync with import/backfill-power-outlets.sql.

-- Venues where power_supply=* means a pitch or berth hookup for paying guests,
-- not an outlet the public can walk up to. These are ~90% of power_supply=yes.
local HOOKUP_VENUES = {
    tourism = { camp_site = true, camp_pitch = true, caravan_site = true },
    leisure = { marina = true },
}

-- Lodging where power_supply=* means the outlets in a guest's room or cabin.
-- A campground's cabins tagged power_supply=yes otherwise showed up as public
-- outlets. A dedicated outlet (power=outlet, a device charging station) at a
-- hotel still counts, since those checks come first.
local LODGING = {
    tourism = { chalet = true, alpine_hut = true, wilderness_hut = true, hotel = true,
                motel = true, guest_house = true, hostel = true, apartment = true },
    building = { cabin = true },
}

-- power_supply values that describe where a device draws power from, not a
-- socket it offers.
local NOT_AN_OUTLET = { no = true, wind = true, solar = true }

-- socket:* types a phone or laptop plugs into. Most socket:* tags worldwide are
-- EV connectors (type2, type2_combo, chademo, nacs, ...), often on a disused or
-- removed charging station whose amenity tag is gone, so this is an allowlist.
-- CEE and NEMA 14-50 are camping and RV hookups.
local DEVICE_SOCKETS = {
    schuko = true, typee = true, domestic = true, bs1363 = true,
    nema_5_15 = true, nema_5_20 = true, as3112 = true, usb = true,
}

local function offers_power_outlet(tags)
    if tags['access'] == 'private' or tags['access'] == 'no' then return false end
    local amenity = tags['amenity']
    if amenity == 'device_charging_station' or amenity == 'power_supply' then return true end
    -- Vehicle chargers carry socket:* tags for their connectors.
    if amenity == 'charging_station' or tags['man_made'] == 'charge_point' then return false end
    for _, venues in ipairs({ HOOKUP_VENUES, LODGING }) do
        for key, values in pairs(venues) do
            if tags[key] and values[tags[key]] then return false end
        end
    end
    local supply = tags['power_supply']
    if supply and not NOT_AN_OUTLET[supply] then return true end
    for key, val in pairs(tags) do
        if key:sub(1, 7) == 'socket:' and DEVICE_SOCKETS[key:sub(8):lower()]
            and val ~= 'no' and val ~= '0' then return true end
    end
    return false
end

-- Derive categories from tags following osm-tagging-schema preset IDs
-- e.g., amenity=restaurant -> "amenity/restaurant"
local function derive_categories(tags)
    local cats = {}
    for _, key in ipairs(POI_KEYS) do
        local val = tags[key]
        if val and val ~= 'yes' and val ~= 'no' then
            cats[#cats + 1] = key .. '/' .. val
        elseif val == 'yes' and (key == 'building' or key == 'natural' or key == 'landuse') then
            -- For generic "building=yes" etc., include as category only if named
            if tags['name'] then
                cats[#cats + 1] = key
            end
        end
    end

    -- Also derive cuisine as a category for filtering
    if tags['cuisine'] then
        for cuisine in string.gmatch(tags['cuisine'], '[^;]+') do
            cuisine = cuisine:match('^%s*(.-)%s*$') -- trim
            cats[#cats + 1] = 'cuisine/' .. cuisine
        end
    end

    -- Appended, never first: clients read categories[1] as the primary type,
    -- and a cafe with outlets is still a cafe.
    if tags['power'] ~= 'outlet' and offers_power_outlet(tags) then
        cats[#cats + 1] = 'power/outlet'
    end

    return cats
end

-- Extract all name variants
local function extract_names(tags)
    local names = {}
    local seen = {}

    local function add(val)
        if val and not seen[val] then
            names[#names + 1] = val
            seen[val] = true
        end
    end

    -- Primary names
    add(tags['name'])
    add(tags['alt_name'])
    add(tags['short_name'])
    add(tags['official_name'])
    add(tags['brand'])
    add(tags['operator'])
    add(tags['old_name'])

    -- Localized names (name:en, name:es, etc.)
    for key, val in pairs(tags) do
        if key:sub(1, 5) == 'name:' then
            add(val)
        end
    end

    return names
end

-- Build the text ID: "node/123456", "way/789", "relation/42"
local function make_id(object)
    return object.type .. '/' .. object.id
end

-- Format a Lua table as a PostgreSQL text[] literal: {"val1","val2"}
local function to_pg_array(tbl)
    if not tbl or #tbl == 0 then return '{}' end
    local escaped = {}
    for _, v in ipairs(tbl) do
        -- Escape backslashes and double quotes, then wrap in quotes
        local s = tostring(v):gsub('\\', '\\\\'):gsub('"', '\\"')
        escaped[#escaped + 1] = '"' .. s .. '"'
    end
    return '{' .. table.concat(escaped, ',') .. '}'
end

-- Get admin_level if this is an admin boundary
local function get_admin_level(tags)
    if tags['boundary'] == 'administrative' and tags['admin_level'] then
        return tonumber(tags['admin_level'])
    end
    return nil
end

-- Strip provenance and import-bookkeeping tags before anything is derived or
-- stored. Nothing in the API surfaces these — they are mapper/import metadata —
-- yet they measured ~16% of all tags bytes on the US extract (tiger:* alone
-- rides on nearly every TIGER-imported way), and every byte here is paid again
-- by the tags GIN index and by each enrichment rewrite downstream.
--
-- The list mirrors osm2pgsql's stock default.style deletions, minus keys that
-- ARE meaningful to this API: note/fixme (mapper-visible, kept), naptan:*
-- (UK transit stop IDs, kept for matching).
--
-- A predecessor of this (tags_to_json) filtered created_by/source but was dead
-- code — the flex jsonb column serializes object.tags directly, so nothing was
-- ever stripped.
local JUNK_TAG_KEYS = {
    source = true, source_ref = true, created_by = true, attribution = true,
    odbl = true, import = true, import_uuid = true,
}
local JUNK_TAG_PREFIXES = {
    'tiger:', 'gnis:', 'nhd:', 'NHD:', 'massgis:', 'canvec:', 'geobase:',
    'KSJ2:', 'yh:', 'osak:', 'kms:', 'ngbe:', 'CLC:', '3dshapes:',
    'source:', 'mvdgis:', 'dcgis:', 'nycdoitt:', 'chicago:', 'lacounty:',
}

local function clean_tags(tags)
    for k in pairs(tags) do
        if JUNK_TAG_KEYS[k] then
            tags[k] = nil
        else
            for _, prefix in ipairs(JUNK_TAG_PREFIXES) do
                if k:sub(1, #prefix) == prefix then
                    tags[k] = nil
                    break
                end
            end
        end
    end
    return tags
end

function osm2pgsql.process_node(object)
    if not next(object.tags) then return end

    -- An object whose only tags were provenance junk says nothing — treat it
    -- exactly like an untagged one.
    local tags = clean_tags(object.tags)
    if not next(tags) then return end
    local geom = object:as_point()

    places:insert({
        id = make_id(object),
        name = tags['name'],
        names = to_pg_array(extract_names(tags)),
        tags = tags,
        categories = to_pg_array(derive_categories(tags)),
        centroid = geom,
        geom = geom,
        geom_type = 'point',
        admin_level = get_admin_level(tags),
    })
end

-- A closed `highway` way is a loop you travel round (a roundabout, a path
-- circling a lawn, a cul-de-sac bulb), not a surface, unless it says `area=yes`.
-- The few highway values that are places rather than ways are areas when
-- closed, and so is a way some other tag makes an area: a room indoors, a
-- building, a car park mapped on its own service road, a square, a platform.
-- import/backfill-highway-loops.sql mirrors this for an existing database.
local HIGHWAY_AREA_VALUES = {
    services = true, rest_area = true, escape = true, elevator = true, platform = true,
}
local AREA_KEYS = {
    'building', 'building:part', 'indoor', 'landuse', 'leisure', 'amenity',
    'natural', 'man_made', 'tourism', 'shop', 'place', 'area:highway', 'aeroway',
}

local function is_highway_loop(tags)
    local highway = tags['highway']
    if not highway or HIGHWAY_AREA_VALUES[highway] or tags['area'] == 'yes' then return false end
    for _, key in ipairs(AREA_KEYS) do
        if tags[key] then return false end
    end
    return tags['railway'] ~= 'platform' and tags['public_transport'] ~= 'platform'
end

function osm2pgsql.process_way(object)
    if not next(object.tags) then return end

    -- An object whose only tags were provenance junk says nothing — treat it
    -- exactly like an untagged one.
    local tags = clean_tags(object.tags)
    if not next(tags) then return end

    if object.is_closed and tags['area'] ~= 'no' and not is_highway_loop(tags) then
        -- Closed way = area (building, park, etc.)
        local polygon = object:as_polygon()
        if polygon:is_null() then return end
        local centroid = polygon:centroid()

        places:insert({
            id = make_id(object),
            name = tags['name'],
            names = to_pg_array(extract_names(tags)),
            tags = tags,
            categories = to_pg_array(derive_categories(tags)),
            centroid = centroid,
            geom = polygon,
            geom_type = 'area',
            admin_level = get_admin_level(tags),
        })
    else
        -- Open way, or a highway loop = line (road, river, path, etc.)
        local linestring = object:as_linestring()
        if linestring:is_null() then return end
        local centroid = linestring:centroid()

        places:insert({
            id = make_id(object),
            name = tags['name'],
            names = to_pg_array(extract_names(tags)),
            tags = tags,
            categories = to_pg_array(derive_categories(tags)),
            centroid = centroid,
            geom = linestring,
            geom_type = 'line',
            admin_level = get_admin_level(tags),
        })

        -- Also insert into bicycle_ways if it has bicycle infrastructure
        try_insert_bicycle_way(object, tags, linestring)
    end
end

function osm2pgsql.select_relation_members(relation)
    if is_bicycle_route(relation.tags) then
        return { ways = osm2pgsql.way_member_ids(relation) }
    end
end

function osm2pgsql.process_relation(object)
    if not next(object.tags) then return end

    -- An object whose only tags were provenance junk says nothing — treat it
    -- exactly like an untagged one.
    local tags = clean_tags(object.tags)
    if not next(tags) then return end
    local rtype = tags['type']

    if rtype == 'multipolygon' or rtype == 'boundary' then
        local polygon = object:as_multipolygon()
        if polygon:is_null() then return end
        local centroid = polygon:centroid()

        places:insert({
            id = make_id(object),
            name = tags['name'],
            names = to_pg_array(extract_names(tags)),
            tags = tags,
            categories = to_pg_array(derive_categories(tags)),
            centroid = centroid,
            geom = polygon,
            geom_type = 'area',
            admin_level = get_admin_level(tags),
        })
        insert_area_label_nodes(object)
    elseif rtype == 'route' then
        local line = object:as_multilinestring()
        if line:is_null() then return end
        local centroid = line:centroid()

        places:insert({
            id = make_id(object),
            name = tags['name'],
            names = to_pg_array(extract_names(tags)),
            tags = tags,
            categories = to_pg_array(derive_categories(tags)),
            centroid = centroid,
            geom = line,
            geom_type = 'line',
            admin_level = get_admin_level(tags),
        })

        if is_bicycle_route(tags) then
            for _, member in ipairs(object.members) do
                if member.type == 'w' then bicycle_route_ways[member.ref] = true end
            end
        end

        -- Insert bicycle/mtb route relations into bicycle_routes
        if tags['route'] == 'bicycle' or tags['route'] == 'mtb' then
            bicycle_routes:insert({
                name = tags['name'],
                ref = tags['ref'],
                network = tags['network'],
                route_type = tags['route'],
                geom = line,
            })
        end
    elseif rtype == 'restriction' then
        insert_turn_restriction(object, tags)
    elseif rtype == 'site' or rtype == 'associatedStreet' or rtype == 'building' then
        -- Site relations (campuses, etc.) - use first member's location as centroid
        local polygon = object:as_multipolygon()
        if polygon:is_null() then return end
        local centroid = polygon:centroid()

        places:insert({
            id = make_id(object),
            name = tags['name'],
            names = to_pg_array(extract_names(tags)),
            tags = tags,
            categories = to_pg_array(derive_categories(tags)),
            centroid = centroid,
            geom = polygon,
            geom_type = 'area',
            admin_level = get_admin_level(tags),
        })
        insert_area_label_nodes(object)
    end
end
