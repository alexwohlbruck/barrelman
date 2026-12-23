/**
 * Runs generate-road-markings.sql over a synthetic junction in a throwaway
 * schema: a divided avenue with a planted median, crossed by a signalled street.
 * Then rebuilds part of it in place, queues it as a replication diff would and
 * plans the rebuild, and builds one box into a database that has no road tables.
 *
 * Point it at a scratch database: the queue test uses the osm_replay schema
 * that replicate-extract.sh uses.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/generate-road-markings.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'road_markings_test'

const SB_X = -74.0
const NB_X = -73.9997
const STREET_Y = 40.71

// Two pieces with a gap between them: (-74.100, 40.713) to (-74.102, 40.716).
const RELATION = 'MULTILINESTRING((-74.100 40.712, -74.100 40.713, -74.1005 40.7135), (-74.102 40.716, -74.102 40.717, -74.1025 40.7175))'

const line = (...pts: [number, number][]) => `LINESTRING(${pts.map(p => p.join(' ')).join(', ')})`
const ways: [number, string, Record<string, string>][] = [
  [1, line([SB_X, 40.711], [SB_X, STREET_Y]), { highway: 'trunk', oneway: 'yes', lanes: '3', 'turn:lanes': 'left|through|through' }],
  [2, line([SB_X, STREET_Y], [SB_X, 40.709]), { highway: 'trunk', oneway: 'yes', lanes: '3' }],
  [3, line([NB_X, 40.709], [NB_X, STREET_Y]), { highway: 'trunk', oneway: 'yes', lanes: '3', 'bus:lanes': '||designated' }],
  [4, line([NB_X, STREET_Y], [NB_X, 40.711]), { highway: 'trunk', oneway: 'yes', lanes: '3', 'bus:lanes': '||designated' }],
  [5, line([-74.001, STREET_Y], [SB_X, STREET_Y]), { highway: 'residential', lanes: '2', 'cycleway:right': 'lane' }],
  [6, line([SB_X, STREET_Y], [NB_X, STREET_Y]), { highway: 'residential', lanes: '2' }],
  [7, line([NB_X, STREET_Y], [-73.999, STREET_Y]), { highway: 'residential', lanes: '2' }],
  [10, line([-74.002, 40.712], [-74.002, 40.714]), { highway: 'tertiary', 'overtaking': 'yes' }],
  [11, line([-74.003, 40.712], [-74.003, 40.714]), { highway: 'service' }],
  [12, line([-74.004, 40.712], [-74.004, 40.714]), { highway: 'service', lanes: '1' }],
  // A one-way that gains a lane, and one drawn along its right kerb.
  [20, line([-74.010, 40.712], [-74.010, 40.7125]), { highway: 'residential', oneway: 'yes', lanes: '2' }],
  [21, line([-74.010, 40.7125], [-74.010, 40.7135]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [22, line([-74.012, 40.712], [-74.012, 40.713]), { highway: 'residential', oneway: 'yes', lanes: '2', placement: 'right_of:2' }],
  [27, line([-74.010, 40.7135], [-74.010, 40.7145]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  // A one-way that gains a lane well south of a cell boundary at 40.718.
  [28, line([-74.020, 40.712], [-74.020, 40.7125]), { highway: 'residential', oneway: 'yes', lanes: '2' }],
  [29, line([-74.020, 40.7125], [-74.020, 40.722]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  // A one-way that gains a lane, then runs on as nine more ways.
  [40, line([-74.040, 40.712], [-74.040, 40.7125]), { highway: 'residential', oneway: 'yes', lanes: '2' }],
  [41, line([-74.040, 40.7125], [-74.040, 40.7134]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [42, line([-74.040, 40.7134], [-74.040, 40.7143]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [43, line([-74.040, 40.7143], [-74.040, 40.7152]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [44, line([-74.040, 40.7152], [-74.040, 40.7161]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [45, line([-74.040, 40.7161], [-74.040, 40.7170]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [46, line([-74.040, 40.7170], [-74.040, 40.7179]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [47, line([-74.040, 40.7179], [-74.040, 40.7188]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [48, line([-74.040, 40.7188], [-74.040, 40.7197]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [49, line([-74.040, 40.7197], [-74.040, 40.7206]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  // The same across a cell boundary at 40.72, its first way changed below.
  [50, line([-74.050, 40.718], [-74.050, 40.7195]), { highway: 'residential', oneway: 'yes', lanes: '2' }],
  [51, line([-74.050, 40.7195], [-74.050, 40.7215]), { highway: 'residential', oneway: 'yes', lanes: '3', maxspeed: '45 mph' }],
  [52, line([-74.050, 40.7215], [-74.050, 40.723]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  // A left-bay approach that runs on as two lanes.
  [60, line([-74.070, 40.712], [-74.070, 40.713]), { highway: 'residential', oneway: 'yes', lanes: '3', 'turn:lanes': 'left|through|through' }],
  [61, line([-74.070, 40.713], [-74.070, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '2' }],
  // One unsplit two-way street with bike lanes, through a crossroads.
  [62, line([-74.080, 40.7145], [-74.079, 40.7145], [-74.078, 40.7145]), { highway: 'residential', lanes: '2', 'cycleway:both': 'lane' }],
  [63, line([-74.079, 40.714], [-74.079, 40.7145], [-74.079, 40.715]), { highway: 'residential', lanes: '2' }],
  // A crossing that only clips the kerb of road 12, at 25° to it.
  [30, line([-74.004 + 0.9 / 84300, 40.7125], [-74.004 + (0.9 + 4.226) / 84300, 40.7125 + 9.063 / 111000]),
    { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // A street with bike lanes on both sides of a crossroads.
  [23, line([-74.008, 40.7145], [-74.007, 40.7145]), { highway: 'residential', lanes: '2', 'cycleway:both': 'lane' }],
  [24, line([-74.007, 40.7145], [-74.006, 40.7145]), { highway: 'residential', lanes: '2', 'cycleway:both': 'lane' }],
  [25, line([-74.007, 40.714], [-74.007, 40.7145]), { highway: 'residential', lanes: '2' }],
  [26, line([-74.007, 40.7145], [-74.007, 40.715]), { highway: 'residential', lanes: '2' }],
  // A street mapped as two straight legs meeting at a right angle.
  [70, line([-74.0907, 40.7140], [-74.0900, 40.7140], [-74.0900, 40.7145]), { highway: 'residential' }],
  // Cul-de-sacs ending in a turning circle, one with a tagged diameter, a
  // turning loop, and one ending on a cell boundary at 40.718.
  [80, line([-74.120, 40.712], [-74.120, 40.713]), { highway: 'residential', lanes: '2' }],
  [81, line([-74.125, 40.712], [-74.125, 40.713]), { highway: 'residential', lanes: '2' }],
  [82, line([-74.130, 40.712], [-74.130, 40.713]), { highway: 'residential' }],
  [84, line([-74.135, 40.712], [-74.135, 40.713]), { highway: 'residential' }],
  [85, line([-74.140, 40.712], [-74.140, 40.713]), { highway: 'residential' }],
  [83, line([-74.026, 40.717], [-74.026, 40.718]), { highway: 'residential' }],
  // West St southbound at Murray St, mirrored north: three lanes into four
  // with a right bay, and a driveway meeting the join.
  [100, line([-74.160, 40.712], [-74.160, 40.7125]), { highway: 'trunk', oneway: 'yes', lanes: '3' }],
  [101, line([-74.160, 40.7125], [-74.160, 40.714]), { highway: 'trunk', oneway: 'yes', lanes: '4', 'turn:lanes': 'through|through|through|right' }],
  [102, line([-74.1605, 40.7125], [-74.160, 40.7125]), { highway: 'service', lanes: '1' }],
  // Bedford Ave and Rogers Ave, one lane and three, merging into four.
  [110, line([-74.1703, 40.7120], [-74.170, 40.713]), { highway: 'secondary', oneway: 'yes', lanes: '1' }],
  [111, line([-74.1697, 40.7120], [-74.170, 40.713]), { highway: 'secondary', oneway: 'yes', lanes: '3', 'turn:lanes': 'through|through|through' }],
  [112, line([-74.170, 40.713], [-74.170, 40.7145]), { highway: 'secondary', oneway: 'yes', lanes: '4' }],
  // The FDR losing a lane to an exit ramp that peels off to the right.
  [120, line([-74.180, 40.7115], [-74.180, 40.713]), { highway: 'motorway', oneway: 'yes', lanes: '4' }],
  [121, line([-74.180, 40.713], [-74.180, 40.715]), { highway: 'motorway', oneway: 'yes', lanes: '3' }],
  [122, line([-74.180, 40.713], [-74.17965, 40.715]), { highway: 'motorway_link', oneway: 'yes', lanes: '1' }],
  // and a street bridge crossing over its gore.
  [123, line([-74.1806, 40.7136], [-74.1792, 40.7136]), { highway: 'tertiary', lanes: '2', bridge: 'yes', layer: '1' }],
  // A two-way street dividing into a pair of one-ways.
  [130, line([-74.190, 40.7115], [-74.190, 40.713]), { highway: 'primary', lanes: '4' }],
  [131, line([-74.190, 40.713], [-74.1898, 40.715]), { highway: 'primary', oneway: 'yes', lanes: '2' }],
  [132, line([-74.1902, 40.715], [-74.190, 40.713]), { highway: 'primary', oneway: 'yes', lanes: '2' }],
  // Grand Army Plaza: four lanes splitting three ways.
  [140, line([-74.200, 40.7115], [-74.200, 40.713]), { highway: 'primary', oneway: 'yes', lanes: '4' }],
  [141, line([-74.200, 40.713], [-74.2004, 40.715]), { highway: 'primary_link', oneway: 'yes', lanes: '1' }],
  [142, line([-74.200, 40.713], [-74.200, 40.715]), { highway: 'primary', oneway: 'yes', lanes: '3' }],
  [143, line([-74.200, 40.713], [-74.1996, 40.715]), { highway: 'secondary_link', oneway: 'yes', lanes: '1' }],
  // West St at Chambers St: a short way between a junction and the crosswalk
  // past it, all inside the junction.
  [150, line([-74.210, 40.714], [-74.210, 40.713]), { highway: 'trunk', oneway: 'yes', lanes: '3' }],
  [151, line([-74.210, 40.713], [-74.210, 40.71285]), { highway: 'trunk', oneway: 'yes', lanes: '3' }],
  [152, line([-74.210, 40.71285], [-74.210, 40.711]), { highway: 'trunk', oneway: 'yes', lanes: '3' }],
  [153, line([-74.2105, 40.713], [-74.210, 40.713], [-74.2095, 40.713]), { highway: 'secondary', lanes: '2' }],
  [154, line([-74.2102, 40.71295], [-74.2098, 40.71295]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  [155, line([-74.2102, 40.71282], [-74.2098, 40.71282]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // A motorway bridge passing over that junction.
  [156, line([-74.2115, 40.7129], [-74.2085, 40.7129]), { highway: 'motorway', oneway: 'yes', lanes: '3', bridge: 'yes', layer: '1' }],
  // A street with a bike lane, carried over a creek on a bridge between two ways on the ground.
  [185, line([-74.2450, 40.713], [-74.2440, 40.713]), { highway: 'tertiary', lanes: '2', 'cycleway:right': 'lane' }],
  [186, line([-74.2440, 40.713], [-74.2430, 40.713]), { highway: 'tertiary', lanes: '2', 'cycleway:right': 'lane', bridge: 'yes', layer: '1' }],
  [187, line([-74.2430, 40.713], [-74.2420, 40.713]), { highway: 'tertiary', lanes: '2', 'cycleway:right': 'lane' }],
  // A side street ending at that bridge's west end; a flyover approach on a layer but untagged as a bridge; a one-way drawn backwards.
  [188, line([-74.2440, 40.7130], [-74.2440, 40.7120]), { highway: 'residential', lanes: '2' }],
  [189, line([-74.2480, 40.713], [-74.2470, 40.713]), { highway: 'tertiary', lanes: '2' }],
  [190, line([-74.2470, 40.713], [-74.2460, 40.713]), { highway: 'tertiary', lanes: '2', layer: '1' }],
  [191, line([-74.2500, 40.713], [-74.2490, 40.713]), { highway: 'tertiary', oneway: 'yes', lanes: '2', bridge: 'yes', layer: '1' }],
  [192, line([-74.2480, 40.7131], [-74.2490, 40.713]), { highway: 'tertiary', oneway: '-1', lanes: '2' }],
  // An exit ramp gaining a lane at each of four ways, three of them short,
  // across a cell boundary at 40.718.
  [170, line([-74.015, 40.7160], [-74.015, 40.7172]), { highway: 'motorway_link', oneway: 'yes', lanes: '1' }],
  [171, line([-74.015, 40.7172], [-74.015, 40.71748]), { highway: 'motorway_link', oneway: 'yes', lanes: '2' }],
  [172, line([-74.015, 40.71748], [-74.015, 40.71780]), { highway: 'motorway_link', oneway: 'yes', lanes: '3', 'turn:lanes': 'none|none|right' }],
  [173, line([-74.015, 40.71780], [-74.015, 40.71803]), { highway: 'motorway_link', oneway: 'yes', lanes: '4' }],
  [174, line([-74.015, 40.71803], [-74.015, 40.7190]), { highway: 'motorway_link', oneway: 'yes', lanes: '5' }],
  // A way whose two nodes were mapped at one spot.
  [175, line([-74.015, 40.7195], [-74.015, 40.7195]), { highway: 'residential', lanes: '2' }],
  // A street crossed twice at one spot, the crossings a few degrees apart.
  [160, line([-74.2205, 40.713], [-74.2195, 40.713]), { highway: 'residential', lanes: '2' }],
  [161, line([-74.2200, 40.71285], [-74.2200, 40.71315]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  [162, line([-74.22003, 40.71285], [-74.21997, 40.71315]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // A crossing drawn well past both kerbs, and askew to the street.
  [9, line([-74.0006, 40.70985], [-74.0004, 40.71015]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // One-ways between sidewalks mapped 7 m (9 m) either side of them: plain,
  // with three lanes, with a tagged width, and with a cycle track between the
  // street and its sidewalk on one side.
  [400, line([-74.400, 40.712], [-74.400, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '1' }],
  [401, line([-74.400 + 7 / 84300, 40.712], [-74.400 + 7 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [402, line([-74.400 - 7 / 84300, 40.712], [-74.400 - 7 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [403, line([-74.403, 40.712], [-74.403, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '3' }],
  [404, line([-74.403 + 9 / 84300, 40.712], [-74.403 + 9 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [405, line([-74.403 - 9 / 84300, 40.712], [-74.403 - 9 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [406, line([-74.406, 40.712], [-74.406, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '1', width: '6' }],
  [407, line([-74.406 + 7 / 84300, 40.712], [-74.406 + 7 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [408, line([-74.406 - 7 / 84300, 40.712], [-74.406 - 7 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [409, line([-74.409, 40.712], [-74.409, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '1' }],
  [410, line([-74.409 - 7 / 84300, 40.712], [-74.409 - 7 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  [411, line([-74.409 + 5 / 84300, 40.712], [-74.409 + 5 / 84300, 40.714]), { highway: 'cycleway' }],
  [412, line([-74.409 + 7 / 84300, 40.712], [-74.409 + 7 / 84300, 40.714]), { highway: 'footway', footway: 'sidewalk' }],
  // A divided avenue with a 4 m median, crossed by a street.
  [420, line([-74.420, 40.713], [-74.420, 40.712]), { highway: 'primary', oneway: 'yes', lanes: '2' }],
  [421, line([-74.420, 40.712], [-74.420, 40.711]), { highway: 'primary', oneway: 'yes', lanes: '2' }],
  [422, line([-74.420 + 10.8 / 84300, 40.711], [-74.420 + 10.8 / 84300, 40.712]), { highway: 'primary', oneway: 'yes', lanes: '2' }],
  [423, line([-74.420 + 10.8 / 84300, 40.712], [-74.420 + 10.8 / 84300, 40.713]), { highway: 'primary', oneway: 'yes', lanes: '2' }],
  [424, line([-74.4207, 40.712], [-74.420, 40.712], [-74.420 + 10.8 / 84300, 40.712], [-74.4192, 40.712]), { highway: 'residential', lanes: '2' }],
  // A signalled approach whose crosswalk runs 30° askew, its south end
  // furthest from the junction.
  [430, line([-74.441, 40.712], [-74.440, 40.712]), { highway: 'residential', lanes: '2' }],
  [431, line([-74.440, 40.712], [-74.439, 40.712]), { highway: 'residential', lanes: '2' }],
  [432, line([-74.440, 40.711], [-74.440, 40.712], [-74.440, 40.713]), { highway: 'residential', lanes: '2' }],
  [434, line([-74.440 - 12.3 / 84300, 40.712 - 4 / 111050], [-74.440 - 7.7 / 84300, 40.712 + 4 / 111050]),
    { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // East Broadway at Catherine St: a plain two-lane way carrying on into one
  // with parallel parking and bike lanes both sides, across a crossroads, and
  // the same with no street crossing at the join.
  [500, line([-74.450, 40.7120], [-74.450, 40.7123]), { highway: 'secondary', lanes: '2' }],
  [501, line([-74.450, 40.7123], [-74.450, 40.7145]), { highway: 'secondary', lanes: '2', 'cycleway:both': 'lane',
    'parking:both': 'lane', 'parking:both:orientation': 'parallel' }],
  [502, line([-74.4505, 40.7123], [-74.450, 40.7123], [-74.4495, 40.7123]), { highway: 'residential', lanes: '2' }],
  [505, line([-74.455, 40.7120], [-74.455, 40.7123]), { highway: 'secondary', lanes: '2' }],
  [506, line([-74.455, 40.7123], [-74.455, 40.7145]), { highway: 'secondary', lanes: '2', 'cycleway:both': 'lane',
    'parking:both': 'lane', 'parking:both:orientation': 'parallel', 'parking:both:markings': 'no' }],
  // Parking on both sides, then on the right only, bike lanes throughout.
  [510, line([-74.460, 40.7120], [-74.460, 40.7130]), { highway: 'secondary', lanes: '2', 'cycleway:both': 'lane',
    'parking:both': 'lane', 'parking:both:orientation': 'parallel' }],
  [511, line([-74.460, 40.7130], [-74.460, 40.7140]), { highway: 'secondary', lanes: '2', 'cycleway:both': 'lane',
    'parking:right': 'lane', 'parking:right:orientation': 'parallel' }],
  // Parking opening on both sides beside bike lanes, mid-block; and a street
  // widening for parking past a T junction, whose one leg leaves it tapering.
  [515, line([-74.470, 40.7120], [-74.470, 40.7123]), { highway: 'secondary', lanes: '2', 'cycleway:both': 'lane' }],
  [516, line([-74.470, 40.7123], [-74.470, 40.7145]), { highway: 'secondary', lanes: '2', 'cycleway:both': 'lane',
    'parking:both': 'lane', 'parking:both:orientation': 'parallel' }],
  [517, line([-74.475, 40.7120], [-74.475, 40.7123]), { highway: 'secondary', lanes: '2' }],
  [518, line([-74.475, 40.7123], [-74.475, 40.7145]), { highway: 'secondary', lanes: '2', 'parking:both': 'lane',
    'parking:both:orientation': 'parallel' }],
  [519, line([-74.4755, 40.7123], [-74.475, 40.7123]), { highway: 'residential', lanes: '2' }],
  // Chrystie St: a block of short ways sharing out four lanes, then three, then
  // four, with left bays, between two crossroads.
  [520, line([-74.465, 40.7115], [-74.465, 40.7120]), { highway: 'secondary', lanes: '2' }],
  [521, line([-74.465, 40.7120], [-74.465, 40.71255]), { highway: 'secondary', lanes: '4', 'lanes:forward': '1', 'lanes:backward': '3',
    'turn:lanes:backward': 'left|left|' }],
  [522, line([-74.465, 40.71255], [-74.465, 40.71295]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2' }],
  [523, line([-74.465, 40.71295], [-74.465, 40.71325]), { highway: 'secondary', lanes: '4', 'lanes:forward': '2', 'lanes:backward': '2',
    'turn:lanes:forward': 'left|' }],
  [524, line([-74.465, 40.71325], [-74.465, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2' }],
  [525, line([-74.4655, 40.7120], [-74.465, 40.7120], [-74.4645, 40.7120]), { highway: 'residential', lanes: '2' }],
  [526, line([-74.4655, 40.71325], [-74.465, 40.71325], [-74.4645, 40.71325]), { highway: 'residential', lanes: '2' }],
  // The same block across the cell boundary at 40.718.
  [530, line([-74.028, 40.7165], [-74.028, 40.7170]), { highway: 'secondary', lanes: '2' }],
  [531, line([-74.028, 40.7170], [-74.028, 40.71755]), { highway: 'secondary', lanes: '4', 'lanes:forward': '1', 'lanes:backward': '3',
    'turn:lanes:backward': 'left|left|' }],
  [532, line([-74.028, 40.71755], [-74.028, 40.71795]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2' }],
  [533, line([-74.028, 40.71795], [-74.028, 40.71825]), { highway: 'secondary', lanes: '4', 'lanes:forward': '2', 'lanes:backward': '2',
    'turn:lanes:forward': 'left|' }],
  [534, line([-74.028, 40.71825], [-74.028, 40.7190]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2' }],
  [535, line([-74.0285, 40.7170], [-74.028, 40.7170], [-74.0275, 40.7170]), { highway: 'residential', lanes: '2' }],
  [536, line([-74.0285, 40.71825], [-74.028, 40.71825], [-74.0275, 40.71825]), { highway: 'residential', lanes: '2' }],
  // Four lanes north into a signalled crossroads over a crosswalk 20° askew,
  // over one 50° askew (solid dividers), and giving way over one 20° askew;
  // and a two-way street, three lanes each way, over one -50° askew.
  ...([[600, -74.600, 20, 12, {}], [610, -74.610, 50, 20, { 'change:lanes': 'no|no|no|no' }], [620, -74.620, 20, 12, {}],
       [630, -74.630, -50, 20, { oneway: 'no', lanes: '6', 'lanes:forward': '3', 'lanes:backward': '3' }]] as const)
    .flatMap(([id, x, skew, back, extra]) => {
    const t = Math.tan((skew * Math.PI) / 180)
    return [
      [id, line([x, 40.711], [x, 40.712]), { highway: 'secondary', oneway: 'yes', lanes: '4', ...extra }],
      [id + 1, line([x, 40.712], [x, 40.713]), { highway: 'secondary', oneway: 'yes', lanes: '4' }],
      [id + 2, line([x - 0.001, 40.712], [x, 40.712], [x + 0.001, 40.712]), { highway: 'residential', lanes: '2' }],
      [id + 3, line([x - 10 / 84300, 40.712 - (back + 10 * t) / 111050], [x + 10 / 84300, 40.712 - (back - 10 * t) / 111050]),
        { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
    ] as [number, string, Record<string, string>][]
  }),
  // A crossing drawn along a signalled approach rather than across it.
  [640, line([-74.640, 40.711], [-74.640, 40.712]), { highway: 'secondary', oneway: 'yes', lanes: '2' }],
  [641, line([-74.6405, 40.712], [-74.640, 40.712], [-74.6395, 40.712]), { highway: 'residential', lanes: '2' }],
  [642, line([-74.640, 40.7114], [-74.640, 40.7117]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // Two-way streets drawn head to head, tail to tail, past ramps joining and
  // leaving at the join, and out of a two-way left-turn lane, each with its lanes shared
  // out differently either side.
  [800, line([-74.480, 40.7140], [-74.480, 40.7120]), { highway: 'secondary', lanes: '2', 'cycleway:right': 'lane' }],
  [801, line([-74.480, 40.7140], [-74.480, 40.7165]), { highway: 'secondary', lanes: '3', 'lanes:forward': '2', 'lanes:backward': '1' }],
  [810, line([-74.485, 40.7120], [-74.485, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2' }],
  [811, line([-74.485, 40.7165], [-74.485, 40.7140]), { highway: 'secondary', lanes: '2' }],
  [820, line([-74.490, 40.7120], [-74.490, 40.7140]), { highway: 'primary', lanes: '4', 'lanes:forward': '1', 'lanes:backward': '3' }],
  [821, line([-74.490, 40.7140], [-74.490, 40.7165]), { highway: 'primary', lanes: '5', 'lanes:forward': '2', 'lanes:backward': '3' }],
  [822, line([-74.4897, 40.7125], [-74.490, 40.7140]), { highway: 'primary_link', oneway: 'yes', lanes: '1' }],
  [823, line([-74.490, 40.7140], [-74.4897, 40.7155]), { highway: 'primary_link', oneway: 'yes', lanes: '1' }],
  [830, line([-74.495, 40.7120], [-74.495, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '1',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left' }],
  [831, line([-74.495, 40.7140], [-74.495, 40.7165]), { highway: 'secondary', lanes: '2' }],
  // A street bending 45° at the join, with nothing else meeting it there.
  [850, line([-74.500, 40.7120], [-74.500, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '2', 'lanes:backward': '1' }],
  [851, line([-74.500, 40.7140], [-74.4985, 40.7151]), { highway: 'secondary', lanes: '2' }],
  // A short way whose lanes are still moving over as it opens into a two-way
  // left-turn lane.
  [860, line([-74.505, 40.7120], [-74.505, 40.7135]), { highway: 'primary', lanes: '4', 'lanes:forward': '1', 'lanes:backward': '3', maxspeed: '45 mph' }],
  [861, line([-74.505, 40.7135], [-74.505, 40.71395]), { highway: 'primary', lanes: '6', 'lanes:forward': '2', 'lanes:backward': '4', maxspeed: '45 mph' }],
  [862, line([-74.505, 40.71395], [-74.505, 40.7165]), { highway: 'primary', lanes: '5', 'lanes:forward': '2', 'lanes:backward': '2',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left', maxspeed: '45 mph' }],
  // A centre turn lane ending into a short way whose taper runs on into the
  // next; one ending into a way drawn tail to tail with it; and a four-lane
  // street with bike lanes meeting a plain two-lane one tail to tail.
  [870, line([-74.510, 40.7120], [-74.510, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '1',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left' }],
  [871, line([-74.510, 40.7140], [-74.510, 40.71418]), { highway: 'secondary', lanes: '2' }],
  [872, line([-74.510, 40.71418], [-74.510, 40.7165]), { highway: 'secondary', lanes: '3', 'lanes:forward': '2', 'lanes:backward': '1' }],
  [880, line([-74.515, 40.7120], [-74.515, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '1',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left' }],
  [881, line([-74.515, 40.7165], [-74.515, 40.7140]), { highway: 'secondary', lanes: '2' }],
  [890, line([-74.520, 40.7120], [-74.520, 40.7140]), { highway: 'secondary', lanes: '2' }],
  [891, line([-74.520, 40.7165], [-74.520, 40.7140]), { highway: 'secondary', lanes: '4', 'cycleway:both': 'lane' }],
  // Tail to tail at a signalled side street.
  [900, line([-74.525, 40.7120], [-74.525, 40.7140]), { highway: 'secondary', lanes: '2' }],
  [901, line([-74.525, 40.7165], [-74.525, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '2', 'lanes:backward': '1' }],
  [902, line([-74.5255, 40.7140], [-74.525, 40.7140]), { highway: 'residential', lanes: '2' }],
  // A two-way left-turn lane that becomes a left-turn bay at the join, and a
  // left-turn bay that opens into one.
  [920, line([-74.530, 40.7120], [-74.530, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '1',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left' }],
  [921, line([-74.530, 40.7140], [-74.530, 40.7165]), { highway: 'secondary', lanes: '3', 'lanes:forward': '2', 'lanes:backward': '1',
    'turn:lanes:forward': 'left|' }],
  [925, line([-74.535, 40.7120], [-74.535, 40.7140]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2',
    'turn:lanes:backward': 'left|' }],
  [926, line([-74.535, 40.7140], [-74.535, 40.7165]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '1',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left' }],
  // The same tail to tail, 22 m short of the cell boundary at 40.718.
  [840, line([-74.012, 40.7155], [-74.012, 40.7178]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '2' }],
  [841, line([-74.012, 40.7205], [-74.012, 40.7178]), { highway: 'secondary', lanes: '2' }],
  // South Mint St: five lanes with a left bay one way, four, then five with
  // the other way's bay, all short.
  [960, line([-74.700, 40.7120], [-74.700, 40.7124]), { highway: 'secondary', lanes: '5', 'lanes:forward': '2', 'lanes:backward': '3',
    'turn:lanes:backward': 'left||' }],
  [961, line([-74.700, 40.7124], [-74.700, 40.7128]), { highway: 'secondary', lanes: '4', 'lanes:forward': '2', 'lanes:backward': '2' }],
  [962, line([-74.700, 40.7128], [-74.700, 40.7132]), { highway: 'secondary', lanes: '5', 'lanes:forward': '3', 'lanes:backward': '2',
    'turn:lanes:forward': 'left||' }],
  // A street with a centre turn lane split round a refuge island: two
  // one-ways 30 m long bowing 6 m out either side.
  [970, line([-74.705, 40.7110], [-74.705, 40.7120]), { highway: 'secondary', lanes: '5', 'lanes:forward': '2', 'lanes:backward': '2',
    'lanes:both_ways': '1' }],
  [971, line([-74.705, 40.7120], [-74.705 + 6 / 84300, 40.71215], [-74.705 + 6 / 84300, 40.71235], [-74.705, 40.7125]),
    { highway: 'secondary', oneway: 'yes', lanes: '2' }],
  [972, line([-74.705, 40.7125], [-74.705 - 6 / 84300, 40.71235], [-74.705 - 6 / 84300, 40.71215], [-74.705, 40.7120]),
    { highway: 'secondary', oneway: 'yes', lanes: '2' }],
  [973, line([-74.705, 40.7125], [-74.705, 40.7135]), { highway: 'secondary', lanes: '5', 'lanes:forward': '2', 'lanes:backward': '2',
    'lanes:both_ways': '1' }],
  // Central Park South leaving Columbus Circle: three lanes carrying on, two
  // with a kerbside bike lane peeling off at a shallow angle.
  [980, line([-74.710, 40.7110], [-74.710, 40.7120]), { highway: 'secondary', oneway: 'yes', lanes: '3' }],
  [981, line([-74.710, 40.7120], [-74.710, 40.7140]), { highway: 'secondary', oneway: 'yes', lanes: '3' }],
  [982, line([-74.710, 40.7120], [-74.710 + 30 / 84300, 40.7140]), { highway: 'secondary', oneway: 'yes', lanes: '2', 'cycleway:right': 'lane' }],
  // The same, the stem with a kerbside bike lane the branch carries on.
  [995, line([-74.720, 40.7110], [-74.720, 40.7120]), { highway: 'secondary', oneway: 'yes', lanes: '3', 'cycleway:right': 'lane' }],
  [996, line([-74.720, 40.7120], [-74.720, 40.7140]), { highway: 'secondary', oneway: 'yes', lanes: '3' }],
  [997, line([-74.720, 40.7120], [-74.720 + 30 / 84300, 40.7140]), { highway: 'secondary', oneway: 'yes', lanes: '2', 'cycleway:right': 'lane' }],
  // A one-way street with two right-turn bays and no room beside its lanes.
  [990, line([-74.715, 40.7120], [-74.715, 40.7129]), { highway: 'secondary', oneway: 'yes', lanes: '3', 'turn:lanes': 'through|right|right' }],
]

// Painted areas, nodes on roads, and the roads they lie on (OSM wiki schemes).
const rect = (x: number, y: number, west: number, east: number, south: number, north: number) => {
  const [x0, x1, y0, y1] = [x + west / 84300, x + east / 84300, y + south / 111050, y + north / 111050]
  return `POLYGON((${x0} ${y0}, ${x1} ${y0}, ${x1} ${y1}, ${x0} ${y1}, ${x0} ${y0}))`
}
const hdWays: [number, string, Record<string, string>][] = [
  // A two-way left-turn lane.
  [200, line([-74.300, 40.712], [-74.300, 40.715]), { highway: 'secondary', lanes: '3', 'lanes:forward': '1', 'lanes:backward': '1',
    'lanes:both_ways': '1', 'turn:lanes:both_ways': 'left' }],
  // Lane changes barred: out of the left lane only, and across the left divider entirely.
  [210, line([-74.305, 40.712], [-74.305, 40.714]), { highway: 'primary', oneway: 'yes', lanes: '3', 'change:lanes': 'not_right|yes|yes' }],
  [211, line([-74.307, 40.712], [-74.307, 40.714]), { highway: 'primary', oneway: 'yes', lanes: '3', 'change:lanes': 'no|no|yes' }],
  // A buffered bike lane.
  [220, line([-74.310, 40.712], [-74.310, 40.714]), { highway: 'residential', lanes: '2', 'cycleway:right': 'lane', 'cycleway:right:buffer': 'yes' }],
  // E 7th St, Charlotte: a painted median down a two-way street.
  [230, line([-74.315, 40.712], [-74.315, 40.715]), { highway: 'secondary', lanes: '2' }],
  // A gore beside a one-way, and a painted island on a two-way street.
  [240, line([-74.320, 40.712], [-74.320, 40.715]), { highway: 'trunk', oneway: 'yes', lanes: '2' }],
  [250, line([-74.325, 40.712], [-74.325, 40.715]), { highway: 'tertiary', lanes: '2' }],
  [252, line([-74.3252, 40.7145], [-74.3248, 40.7145]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'dashes' }],
  // A minor road giving way at a T junction.
  [260, line([-74.330, 40.712], [-74.330, 40.7135]), { highway: 'tertiary', lanes: '2' }],
  [261, line([-74.331, 40.7135], [-74.330, 40.7135], [-74.329, 40.7135]), { highway: 'secondary', lanes: '2' }],
  // A speed hump.
  [270, line([-74.335, 40.712], [-74.335, 40.714]), { highway: 'residential' }],
  // Angled parking on the right, marked parallel parking on the left.
  [290, line([-74.340, 40.712], [-74.340, 40.714]), { highway: 'residential', lanes: '2', 'parking:right': 'lane',
    'parking:right:orientation': 'diagonal', 'parking:left': 'lane', 'parking:left:orientation': 'parallel', 'parking:left:markings': 'yes' }],
  // Barred areas beside left-kerb bike lanes: on a two-way street and in a
  // contraflow lane the traffic is on the rider's left; beside a with-flow lane
  // on a one-way, the rider's left is the kerb.
  [310, line([-74.345, 40.712], [-74.345, 40.714]), { highway: 'residential', lanes: '2', 'cycleway:left': 'lane', 'cycleway:left:marking:left': 'barred_area' }],
  [311, line([-74.347, 40.712], [-74.347, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '1', 'cycleway:left': 'opposite_lane', 'cycleway:left:marking:left': 'barred_area' }],
  [312, line([-74.349, 40.712], [-74.349, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '1', 'cycleway:left': 'lane', 'cycleway:left:marking:left': 'barred_area' }],
  // A two-way buffered bike lane on the left of a one-way street, and a contraflow lane on the right of a two-way one.
  [950, line([-74.540, 40.712], [-74.540, 40.714]), { highway: 'residential', oneway: 'yes', lanes: '1', 'cycleway:left': 'lane',
    'cycleway:left:buffer': 'yes', 'cycleway:left:oneway': 'no', 'oneway:bicycle': 'no' }],
  [951, line([-74.545, 40.712], [-74.545, 40.714]), { highway: 'residential', lanes: '2', 'cycleway:right': 'lane', 'cycleway:right:oneway': '-1' }],
  // A long way with a buffered bike lane and angled parking across the cell
  // boundary at 40.718, crossed far south of it.
  [300, line([-74.0175, 40.705], [-74.0175, 40.728]), { highway: 'residential', lanes: '2', 'cycleway:right': 'lane',
    'cycleway:right:buffer': 'yes', 'parking:left': 'lane', 'parking:left:orientation': 'diagonal' }],
  [301, line([-74.0178, 40.710], [-74.0172, 40.710]), { highway: 'footway', footway: 'crossing', 'crossing:markings': 'zebra' }],
  // A painted median across the boundary of two cells at 40.718.
  [280, line([-74.0225, 40.716], [-74.0225, 40.720]), { highway: 'secondary', lanes: '2' }],
  // Central Park's drive: a one-way car-free road, walkers on the left and a
  // bike lane on the right, crossed by a street.
  [320, line([-74.360, 40.712], [-74.360, 40.713], [-74.360, 40.714]), { highway: 'pedestrian', oneway: 'yes', 'oneway:foot': 'no',
    bicycle: 'designated', segregated: 'yes', 'cycleway:right': 'track', lanes: '1', width: '10', surface: 'asphalt' }],
  [321, line([-74.3605, 40.713], [-74.360, 40.713], [-74.3595, 40.713]), { highway: 'residential', lanes: '2' }],
  // A two-way greenway where passing is barred, a wide bikeway with no
  // lanes, and car-free ways not mapped like roads.
  [322, line([-74.365, 40.712], [-74.365, 40.714]), { highway: 'cycleway', lanes: '2', oneway: 'no', overtaking: 'no' }],
  [323, line([-74.367, 40.712], [-74.367, 40.714]), { highway: 'cycleway', width: '5' }],
  [324, line([-74.369, 40.712], [-74.369, 40.714]), { highway: 'footway', width: '6' }],
  [325, line([-74.371, 40.712], [-74.371, 40.714]), { highway: 'path', lanes: '2', surface: 'gravel' }],
  [326, line([-74.373, 40.712], [-74.373, 40.714]), { highway: 'footway', footway: 'sidewalk', 'cycleway:right': 'lane' }],
  // Prospect Park's drive, no lanes mapped, crossed by a street.
  [327, line([-74.375, 40.712], [-74.375, 40.713], [-74.375, 40.714]), { highway: 'pedestrian', oneway: 'yes', bicycle: 'designated',
    segregated: 'yes', cycleway: 'track' }],
  [328, line([-74.3755, 40.713], [-74.375, 40.713], [-74.3745, 40.713]), { highway: 'residential', lanes: '2' }],
  // A street with foot=designated, and a two-way bikeway one lane wide.
  [329, line([-74.377, 40.712], [-74.377, 40.714]), { highway: 'residential', lanes: '2', 'cycleway:right': 'lane', foot: 'designated' }],
  [330, line([-74.379, 40.712], [-74.379, 40.714]), { highway: 'cycleway', lanes: '1' }],
  // A car-free drive ending on a street, the third leg of a T.
  [331, line([-74.382, 40.7135], [-74.381, 40.7135], [-74.380, 40.7135]), { highway: 'residential', lanes: '2' }],
  [332, line([-74.381, 40.712], [-74.381, 40.7135]), { highway: 'pedestrian', oneway: 'yes', 'cycleway:right': 'track', lanes: '1', width: '8' }],
  // A signalled crossroads, and a signal between junctions for the northbound lane only.
  [1330, line([-74.900, 40.712], [-74.900, 40.713]), { highway: 'secondary', lanes: '2' }],
  [1331, line([-74.900, 40.713], [-74.900, 40.714]), { highway: 'secondary', lanes: '2' }],
  [1332, line([-74.901, 40.713], [-74.900, 40.713]), { highway: 'secondary', lanes: '2' }],
  [1333, line([-74.900, 40.713], [-74.899, 40.713]), { highway: 'secondary', lanes: '2' }],
  [1340, line([-74.905, 40.712], [-74.905, 40.714]), { highway: 'secondary', lanes: '2' }],
  // The same junction on a deck.
  [1335, line([-74.960, 40.712], [-74.960, 40.713]), { highway: 'secondary', lanes: '2', bridge: 'yes', layer: '1' }],
  [1336, line([-74.960, 40.713], [-74.960, 40.714]), { highway: 'secondary', lanes: '2', bridge: 'yes', layer: '1' }],
  [1337, line([-74.961, 40.713], [-74.960, 40.713]), { highway: 'secondary', lanes: '2', bridge: 'yes', layer: '1' }],
  [1338, line([-74.960, 40.713], [-74.959, 40.713]), { highway: 'secondary', lanes: '2', bridge: 'yes', layer: '1' }],
  // A bridge right over a signal between junctions, which is not its own.
  [1339, line([-74.9060, 40.712995], [-74.9040, 40.712995]), { highway: 'secondary', lanes: '2', bridge: 'yes', layer: '1' }],
  // A give way sign mid-way, for the northbound lane.
  [1345, line([-74.9075, 40.712], [-74.9075, 40.714]), { highway: 'secondary', lanes: '2' }],
  // Level crossings: half gates, double gates, a crossbuck alone, an untagged
  // tram crossing, and a road over two tracks whose nodes are tagged apart.
  ...[1350, 1355, 1360, 1365, 1370].map((id, k): [number, string, Record<string, string>] =>
    [id, line([-74.910 - k * 0.005, 40.712], [-74.910 - k * 0.005, 40.714]), { highway: 'secondary', lanes: '2' }]),
  ...[1351, 1356, 1361, 1366, 1371].map((id, k): [number, string, Record<string, string>] =>
    [id, line([-74.9105 - k * 0.005, 40.713], [-74.9095 - k * 0.005, 40.713]), { railway: id === 1366 ? 'tram' : 'rail' }]),
  [1372, line([-74.9305, 40.713 + 4 / 111050], [-74.9295, 40.713 + 4 / 111050]), { railway: 'rail' }],
  // A divided road over a track, its carriageways' nodes 10 m apart and tagged apart.
  [1380, line([-74.935, 40.712], [-74.935, 40.714]), { highway: 'trunk', oneway: 'yes', lanes: '2' }],
  [1381, line([-74.935 + 10 / 84300, 40.714], [-74.935 + 10 / 84300, 40.712]), { highway: 'trunk', oneway: 'yes', lanes: '2' }],
  [1382, line([-74.9355, 40.713], [-74.9345, 40.713]), { railway: 'rail' }],
  // A pedestrian signal 15 m along from a side street's T junction.
  [1390, line([-74.940, 40.712], [-74.940, 40.714]), { highway: 'secondary', lanes: '2' }],
  [1391, line([-74.941, 40.713], [-74.940, 40.713]), { highway: 'residential' }],
  // A crossing on a road whose track is not one drawn (disused).
  [1395, line([-74.950, 40.712], [-74.950, 40.714]), { highway: 'secondary', lanes: '2' }],
  // A signalled divided road with a 12 m median, its link a way of its own.
  [1400, line([-74.955, 40.714], [-74.955, 40.713], [-74.955, 40.712]), { highway: 'trunk', oneway: 'yes', lanes: '2' }],
  [1401, line([-74.955 + 12 / 84300, 40.712], [-74.955 + 12 / 84300, 40.713], [-74.955 + 12 / 84300, 40.714]), { highway: 'trunk', oneway: 'yes', lanes: '2' }],
  [1402, line([-74.956, 40.713], [-74.955, 40.713]), { highway: 'secondary', lanes: '2' }],
  [1403, line([-74.955, 40.713], [-74.955 + 12 / 84300, 40.713]), { highway: 'secondary', lanes: '2' }],
  [1404, line([-74.955 + 12 / 84300, 40.713], [-74.954, 40.713]), { highway: 'secondary', lanes: '2' }],
]
const hdFeatures: [string, string, Record<string, string>, string][] = [
  ['W231', rect(-74.315, 40.7130, -1.5, 1.5, 0, 66), { road_marking: 'restriction' }, 'area'],
  ['W241', rect(-74.320, 40.7130, 4, 9, 0, 66), { road_marking: 'restriction', pattern: 'chevron' }, 'area'],
  ['W251', rect(-74.325, 40.7130, -1.2, 1.2, 0, 40), { traffic_calming: 'painted_island' }, 'area'],
  ['W281', rect(-74.0225, 40.7175, -1.5, 1.5, 0, 111), { road_marking: 'restriction', pattern: 'stripes', colour: 'yellow' }, 'area'],
  ['N262', `POINT(-74.330 ${40.7135 - 15 / 111050})`, { highway: 'give_way', direction: 'forward' }, 'point'],
  ['N271', 'POINT(-74.335 40.713)', { traffic_calming: 'hump' }, 'point'],
  ['N272', 'POINT(-74.335 40.7135)', { highway: 'crossing', crossing: 'marked', 'crossing:markings': 'zebra', traffic_calming: 'table' }, 'point'],
  ['N1334', 'POINT(-74.900 40.713)', { highway: 'traffic_signals' }, 'point'],
  ['N1346', 'POINT(-74.9075 40.713)', { highway: 'give_way', direction: 'forward' }, 'point'],
  ['N1335', 'POINT(-74.960 40.713)', { highway: 'traffic_signals' }, 'point'],
  ['N1341', 'POINT(-74.905 40.713)', { highway: 'traffic_signals', 'traffic_signals:direction': 'forward' }, 'point'],
  ['N1352', 'POINT(-74.910 40.713)', { railway: 'level_crossing', 'crossing:barrier': 'half' }, 'point'],
  ['N1357', 'POINT(-74.915 40.713)', { railway: 'level_crossing', 'crossing:barrier': 'double_half' }, 'point'],
  ['N1362', 'POINT(-74.920 40.713)', { railway: 'level_crossing' }, 'point'],
  ['N1367', 'POINT(-74.925 40.713)', { railway: 'tram_level_crossing' }, 'point'],
  ['N1373', 'POINT(-74.930 40.713)', { railway: 'level_crossing', 'crossing:barrier': 'half' }, 'point'],
  ['N1374', `POINT(-74.930 ${40.713 + 4 / 111050})`, { railway: 'level_crossing' }, 'point'],
  ['N1383', 'POINT(-74.935 40.713)', { railway: 'level_crossing', 'crossing:barrier': 'half' }, 'point'],
  ['N1384', `POINT(${-74.935 + 10 / 84300} 40.713)`, { railway: 'level_crossing' }, 'point'],
  ['N1396', 'POINT(-74.950 40.713)', { railway: 'level_crossing', 'crossing:barrier': 'half' }, 'point'],
  ['N1405', 'POINT(-74.955 40.713)', { highway: 'traffic_signals' }, 'point'],
  ['N1406', `POINT(${-74.955 + 12 / 84300} 40.713)`, { highway: 'traffic_signals' }, 'point'],
  ['N1392', `POINT(-74.940 ${40.713 + 15 / 111050})`, { highway: 'traffic_signals', crossing: 'traffic_signals' }, 'point'],
]

// A full build drops the *_next tables by bare name; a scoped one keeps its own.
const GUARD_NEXT = 'CREATE TABLE road_surfaces_next (); CREATE TABLE road_markings_next (); CREATE TABLE road_glyphs_next ();'

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql

run('generate-road-markings.sql', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {} })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA}; SET search_path TO ${SCHEMA}, public;
      CREATE TABLE geo_places (id text, osm_id bigint, tags jsonb NOT NULL, geom geometry(Geometry, 4326) NOT NULL, geom_type text NOT NULL,
        osm_type char(1) NOT NULL DEFAULT 'W');
      -- The script drops these by bare name; without them here the drop would reach public's.
      CREATE TABLE road_surfaces (); CREATE TABLE road_markings (); CREATE TABLE road_glyphs (); ${GUARD_NEXT}`)
    for (const [id, wkt, tags] of [...ways, ...hdWays]) {
      await sql`INSERT INTO geo_places VALUES (${'W' + id}, ${id}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), 'line')`
    }
    for (const [id, wkt, tags, type] of hdFeatures) {
      await sql`INSERT INTO geo_places VALUES (${id}, ${Number(id.slice(1))}, ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326), ${type}, ${id[0]})`
    }
    await sql`INSERT INTO geo_places VALUES ('N8', 8, ${sql.json({ highway: 'traffic_signals' })}, ST_SetSRID(ST_MakePoint(${SB_X}, ${STREET_Y}), 4326), 'point', 'N')`
    await sql`INSERT INTO geo_places VALUES ('N903', 903, ${sql.json({ highway: 'traffic_signals' })}, ST_SetSRID(ST_MakePoint(-74.525, 40.714), 4326), 'point', 'N')`
    await sql`INSERT INTO geo_places VALUES ('N433', 433, ${sql.json({ highway: 'traffic_signals' })}, ST_SetSRID(ST_MakePoint(-74.440, 40.712), 4326), 'point', 'N')`
    for (const [id, x] of [[604, -74.600], [614, -74.610], [634, -74.630], [644, -74.640]]) {
      await sql`INSERT INTO geo_places VALUES (${'N' + id}, ${id}, ${sql.json({ highway: 'traffic_signals' })}, ST_SetSRID(ST_MakePoint(${x}, 40.712), 4326), 'point', 'N')`
    }
    await sql`INSERT INTO geo_places VALUES ('N624', 624, ${sql.json({ highway: 'give_way', direction: 'forward' })},
      ST_SetSRID(ST_MakePoint(-74.620, ${40.712 - 25 / 111050}), 4326), 'point', 'N')`
    const turns: [string, number, number, Record<string, string>][] = [
      ['N80', -74.120, 40.713, { highway: 'turning_circle' }],
      ['N81', -74.125, 40.713, { highway: 'turning_circle', diameter: '30' }],
      ['N82', -74.130, 40.713, { highway: 'turning_loop' }],
      ['N83', -74.026, 40.718, { highway: 'turning_circle' }],
      ['N84', -74.135, 40.713, { highway: 'turning_loop' }],
      ['N85', -74.140, 40.713, { highway: 'turning_loop' }],
    ]
    for (const [id, x, y, tags] of turns) {
      await sql`INSERT INTO geo_places VALUES (${id}, ${Number(id.slice(1))}, ${sql.json(tags)}, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326), 'point', 'N')`
    }
    // Under N84 a grass strip 3 m wide and 300 m long; under N85 a ring that crosses itself.
    const [sx, sy] = [-74.135, 40.713]
    await sql`INSERT INTO geo_places VALUES ('W86', 86, ${sql.json({ landuse: 'grass' })},
      ST_MakeEnvelope(${sx - 1.5 / 84300}, ${sy - 150 / 111050}, ${sx + 1.5 / 84300}, ${sy + 150 / 111050}, 4326), 'area')`
    const pt = (dx: number, dy: number) => `${east(-74.140, dx)} ${north(40.713, dy)}`
    await sql`INSERT INTO geo_places VALUES ('W87', 87, ${sql.json({ landuse: 'grass' })},
      ST_GeomFromText(${`POLYGON((${[[-6, -6], [6, -6], [6, 6], [-6, 6], [-6, 0], [-3, -9], [-6, -6]].map(([x, y]) => pt(x, y)).join(', ')}))`}, 4326), 'area')`
    // A route relation carrying a highway tag, stored as one line of its members.
    await sql`INSERT INTO geo_places VALUES ('R90', 90, ${sql.json({ type: 'route', route: 'road', highway: 'secondary' })},
      ST_GeomFromText(${RELATION}, 4326), 'line', 'R')`
    await sql.unsafe(readFileSync(join(import.meta.dir, 'road-marking-functions.sql'), 'utf8'))
    await sql.unsafe(readFileSync(join(import.meta.dir, 'generate-road-markings.sql'), 'utf8'))
  }, 60_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; DROP SCHEMA IF EXISTS osm_replay CASCADE`)
    await sql?.end()
  })

  const covered = async (x: number, y: number) =>
    (await sql`SELECT EXISTS (SELECT 1 FROM road_surfaces WHERE kind IS NULL AND ST_Intersects(geom, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326))) as hit`)[0].hit

  test('paves each carriageway but leaves the median between them open', async () => {
    expect(await covered(SB_X, 40.7105)).toBe(true)
    expect(await covered(NB_X, 40.7105)).toBe(true)
    expect(await covered((SB_X + NB_X) / 2, 40.7105)).toBe(false)
  })

  test('paves a service road only where its lanes are mapped', async () => {
    expect(await covered(-74.003, 40.713)).toBe(false)
    expect(await covered(-74.004, 40.713)).toBe(true)
  })

  test('paves the crossing street through the median', async () => {
    expect(await covered((SB_X + NB_X) / 2, STREET_Y)).toBe(true)
  })

  test('puts a stop line on the signalled approach only', async () => {
    const [{ sb, nb }] = await sql`
      SELECT count(*) FILTER (WHERE ST_Y(ST_Centroid(geom)) > ${STREET_Y + 0.00003} AND abs(ST_X(ST_Centroid(geom)) - ${SB_X}) < 0.0001)::int as sb,
             count(*) FILTER (WHERE ST_Y(ST_Centroid(geom)) < ${STREET_Y - 0.00003} AND abs(ST_X(ST_Centroid(geom)) - ${NB_X}) < 0.0001)::int as nb
      FROM road_markings WHERE kind = 'stop'`
    expect(sb).toBe(1)
    expect(nb).toBe(0)
  })

  test('draws the left-turn arrow in the lane on the driver\'s left', async () => {
    const arrows = await sql`SELECT ST_X(geom) as x FROM road_glyphs WHERE glyph = 'road-arrow-left' AND ST_X(geom) > -74.01`
    expect(arrows.length).toBeGreaterThan(0)
    // Southbound, the driver's left is east of the centreline.
    for (const a of arrows) expect(a.x).toBeGreaterThan(SB_X)
  })

  test('paints the tagged bus lane red at the kerb side', async () => {
    const bus = await sql`SELECT ST_X(ST_Centroid(geom)) as x, color FROM road_markings WHERE kind = 'bus_lane'`
    expect(bus.length).toBeGreaterThan(0)
    // Northbound, the third lane from the left is the eastmost.
    for (const b of bus) {
      expect(b.color).toBe('red')
      expect(b.x).toBeGreaterThan(NB_X)
    }
  })

  test('paints the bike lane green', async () => {
    const [{ n }] = await sql`SELECT count(*)::int as n FROM road_markings WHERE kind = 'bike_lane' AND color = 'green'`
    expect(n).toBeGreaterThan(0)
  })

  test('splits two-way streets with a double yellow unless passing is tagged', async () => {
    const rows = await sql`
      SELECT pattern, color, ST_X(ST_Centroid(geom)) < -74.0015 as passing FROM road_markings WHERE kind = 'centre'`
    expect(rows.filter(r => !r.passing).every(r => r.pattern === 'double' && r.color === 'yellow')).toBe(true)
    expect(rows.filter(r => r.passing).map(r => r.pattern)).toContain('dashed')
  })

  test('dashes lanes long on trunk roads and short on streets', async () => {
    const [{ trunk }] = await sql`SELECT count(*) FILTER (WHERE pattern = 'dashed_long')::int as trunk FROM road_markings WHERE kind = 'lane'`
    expect(trunk).toBeGreaterThan(0)
  })

  test('keeps every crosswalk bar and stop line on the carriageway', async () => {
    const [{ n, outside }] = await sql`
      SELECT count(*)::int as n,
             COALESCE(max(ST_Area(ST_Difference(m.geom, (SELECT ST_Union(geom) FROM road_surfaces))::geography)), 0) as outside
      FROM road_markings m WHERE m.kind IN ('crosswalk', 'stop')`
    expect(n).toBeGreaterThan(1)
    expect(outside).toBeLessThan(0.01)
  })

  // Metres east of a longitude near 40.71°N.
  const east = (x: number, m: number) => x + m / 84300

  test('widens a one-way for an added lane by easing both kerbs out from the join', async () => {
    expect(await covered(east(-74.010, -2.5), 40.7122)).toBe(true)
    expect(await covered(east(-74.010, -3.5), 40.7122)).toBe(false)
    // 5 m past the join the kerbs have barely moved; 90 m past, three lanes
    // of 3 m sit either side of the way.
    expect(await covered(east(-74.010, -2.9), 40.71255)).toBe(true)
    expect(await covered(east(-74.010, -3.4), 40.71255)).toBe(false)
    for (const m of [-4.2, 4.2]) expect(await covered(east(-74.010, m), 40.7133)).toBe(true)
    for (const m of [-4.8, 4.8]) expect(await covered(east(-74.010, m), 40.7133)).toBe(false)
  })

  test('runs the way after it down the middle of the road', async () => {
    expect(await covered(east(-74.010, -4), 40.7142)).toBe(true)
    expect(await covered(east(-74.010, -5), 40.7142)).toBe(false)
    expect(await covered(east(-74.010, 4), 40.7142)).toBe(true)
    expect(await covered(east(-74.010, 5), 40.7142)).toBe(false)
  })

  test('runs on without a jog at any join down a long chain', async () => {
    // Where the lane opens the kerbs have yet to move.
    for (const y of [40.71245, 40.71255]) {
      expect(await covered(east(-74.040, -2.5), y)).toBe(true)
      expect(await covered(east(-74.040, -3.5), y)).toBe(false)
    }
    for (let k = 1; k < 8; k++) {
      const join = 40.7125 + (k + 1) * 0.0009
      for (const y of [join - 0.00005, join + 0.00005]) {
        expect(await covered(east(-74.040, -4), y)).toBe(true)
        expect(await covered(east(-74.040, -5), y)).toBe(false)
        expect(await covered(east(-74.040, 4), y)).toBe(true)
        expect(await covered(east(-74.040, 5), y)).toBe(false)
      }
    }
  })

  // Metres north of a latitude.
  const ahead = (y: number, m: number) => y + m / 111050

  // The ramp's kerbs across a probe square to it at `y`, in metres east of its way.
  const RAMP_X = -74.015
  const rampKerbs = async (y: number) => (await sql`
    SELECT (ST_XMin(c) - ${RAMP_X}) * 84300 as l, (ST_XMax(c) - ${RAMP_X}) * 84300 as r
    FROM (SELECT ST_Intersection(ST_SetSRID(ST_MakeLine(ST_MakePoint(${east(RAMP_X, -20)}, ${y}), ST_MakePoint(${east(RAMP_X, 20)}, ${y})), 4326),
                                 ST_Union(geom)) as c
          FROM road_surfaces
          WHERE kind IS NULL AND geom && ST_MakeEnvelope(${east(RAMP_X, -20)}, ${y - 1e-6}, ${east(RAMP_X, 20)}, ${y + 1e-6}, 4326)) s`)[0]
  const rampProfile = async () => {
    const out: { l: number; r: number }[] = []
    for (let m = -10; m <= 180; m++) out.push(await rampKerbs(ahead(40.7172, m)))
    return out
  }

  describe('a ramp gaining a lane at each of several short ways', () => {
    let profile: { l: number; r: number }[] = []
    beforeAll(async () => {
      profile = await rampProfile()
    })

    test('widens all the way to its five lanes, each kerb only ever moving out', async () => {
      for (let i = 1; i < profile.length; i++) {
        expect(profile[i].l).toBeLessThan(profile[i - 1].l + 0.03)
        expect(profile[i].r).toBeGreaterThan(profile[i - 1].r - 0.03)
      }
      expect(profile[0].r - profile[0].l).toBeCloseTo(3.4, 0)
      expect(profile.at(-1)!.r - profile.at(-1)!.l).toBeCloseTo(17, 0)
    })

    test('draws each kerb as one smooth flare, not a step at each way', async () => {
      // A kerb whose lane adds each ease on their own steps out and levels off
      // at every join; as one flare it bends a little at a time.
      for (const side of ['l', 'r'] as const) {
        for (let i = 1; i < profile.length - 1; i++) {
          expect(Math.abs(profile[i + 1][side] - 2 * profile[i][side] + profile[i - 1][side])).toBeLessThan(0.06)
        }
      }
      const [{ sharpest }] = await kerbTurns(RAMP_X, ahead(40.7172, 60), 70)
      expect(sharpest).toBeLessThan(8)
    })

    test('runs its edge lines on unbroken where one way\'s taper carries into the next', async () => {
      const [{ worst, joins }] = await sql`
        WITH e AS (SELECT ST_StartPoint(geom) as s, ST_EndPoint(geom) as e, color FROM road_markings
                   WHERE kind = 'edge' AND geom && ${sql`ST_MakeEnvelope(${east(RAMP_X, -12)}, 40.7170, ${east(RAMP_X, 12)}, 40.7192, 4326)`})
        SELECT max(gap) as worst, count(*)::int as joins
        FROM (SELECT (SELECT min(ST_Distance(a.e::geography, b.s::geography)) FROM e b WHERE b.color = a.color AND b.s <> a.s) as gap
              FROM e a WHERE ST_Y(a.e) BETWEEN 40.7171 AND 40.7181) g`
      expect(joins).toBeGreaterThanOrEqual(6)
      expect(Number(worst)).toBeLessThan(0.05)
    })

    test('starts the line of each lane that opens where its taper ends', async () => {
      const dashes = await sql`
        SELECT ST_YMin(d.geom) as y0, ST_YMax(d.geom) as y1, (ST_X(ST_Centroid(d.geom)) - ${RAMP_X}) * 84300 as x
        FROM road_markings m, ST_Dump(m.geom) d
        WHERE m.kind = 'lane' AND m.geom && ST_MakeEnvelope(${east(RAMP_X, -12)}, 40.7172, ${east(RAMP_X, 12)}, 40.7190, 4326)`
      expect(dashes.length).toBeGreaterThan(20)
      for (const d of dashes) {
        expect((d.y1 - d.y0) * 111050).toBeGreaterThan(2.5)
        expect((d.y1 - d.y0) * 111050).toBeLessThan(3.5)
      }
      // No dash where the second lane is still opening, just past the first add.
      expect(dashes.filter(d => d.y0 < ahead(40.7172, 25)).length).toBe(0)
    })
  })

  test('runs the dashes on across a join without starting over', async () => {
    // The left divider of the chain of three-lane ways, 100 m each, past where it widened.
    const dashes = await sql`
      SELECT ST_YMin(d.geom) as y0, ST_YMax(d.geom) as y1
      FROM road_markings m, ST_Dump(m.geom) d
      WHERE m.kind = 'lane' AND d.geom && ST_MakeEnvelope(${east(-74.040, -2)}, 40.7136, ${east(-74.040, -1)}, 40.7204, 4326)
        AND ST_YMin(d.geom) > 40.7136 AND ST_YMax(d.geom) < 40.7204
      ORDER BY 1`
    expect(dashes.length).toBeGreaterThan(60)
    for (const [i, d] of dashes.entries()) {
      expect((d.y1 - d.y0) * 111050).toBeGreaterThan(2.9)
      expect((d.y1 - d.y0) * 111050).toBeLessThan(3.1)
      if (i > 0) {
        expect((d.y0 - dashes[i - 1].y1) * 111050).toBeGreaterThan(5.5)
        expect((d.y0 - dashes[i - 1].y1) * 111050).toBeLessThan(6.6)
      }
    }
  })
  // The lines of `kinds` crossing a probe from `w` to `e` metres east of `x`, at
  // `y`; or, given `along`, a box that far either side of it, which no dash
  // gap falls through.
  const crossing = async (x: number, y: number, w: number, e: number, kinds: string[], color?: string, along = 0) =>
    (await sql`SELECT count(*)::int as n FROM road_markings
      WHERE kind = ANY (${kinds}) AND (${color ?? null}::text IS NULL OR color = ${color ?? null})
        AND ST_Intersects(geom, CASE WHEN ${along}::float8 > 0 THEN ST_MakeEnvelope(${east(x, w)}, ${ahead(y, -along)}, ${east(x, e)}, ${ahead(y, along)}, 4326)
                                ELSE ST_SetSRID(ST_MakeLine(ST_MakePoint(${east(x, w)}, ${y}), ST_MakePoint(${east(x, e)}, ${y})), 4326) END)`)[0].n

  test('opens a bay with a taper even where a driveway meets the join', async () => {
    // Three lanes of 3.6 m end 5.4 m right of the way; four with a right bay end at 9.
    expect(await covered(east(-74.160, 7), ahead(40.7125, 3))).toBe(false)
    expect(await covered(east(-74.160, 8.5), ahead(40.7125, 120))).toBe(true)
  })

  test('lines two merging ways up with the kerbs of the road they become', async () => {
    // The four lanes run 6.6 m either side; 3 m short of the merge the one-lane
    // way holds the left kerb and the three-lane way the right.
    expect(await covered(east(-74.170, -6), ahead(40.713, -3))).toBe(true)
    expect(await covered(east(-74.170, 6.2), ahead(40.713, -3))).toBe(true)
    // Nothing paints green across a merge, as it would across a junction.
    const [{ g }] = await sql`SELECT count(*)::int as g FROM road_markings WHERE kind = 'bike_lane'
      AND ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(-74.170, 40.713), 4326)::geography, 20)`
    expect(g).toBe(0)
  })

  test('peels an exit ramp off the right kerb, not across the through lanes', async () => {
    // Just past the split the ramp's yellow left edge stays out of the middle of the road.
    expect(await crossing(-74.180, ahead(40.713, 5), -3, 3, ['edge'], 'yellow')).toBe(0)
    // and the through lanes keep the left kerb: no yellow edge jumps inward.
    expect(await crossing(-74.180, ahead(40.713, 5), -7.4, -6.4, ['edge'], 'yellow')).toBe(1)
  })

  test('divides a two-way street into one-ways that each keep their own kerb', async () => {
    // Four lanes of 3.4 m: 6.8 m either side of the way at the split.
    expect(await covered(east(-74.190, -6.3), ahead(40.713, 4))).toBe(true)
    expect(await covered(east(-74.190, 6.3), ahead(40.713, 4))).toBe(true)
  })

  test('spreads a three-way split across the road it leaves', async () => {
    // Four lanes of 3.4 m, 6.8 m either side: the outer links take the kerbs.
    expect(await covered(east(-74.200, -6.4), ahead(40.713, 3))).toBe(true)
    expect(await covered(east(-74.200, 6.4), ahead(40.713, 3))).toBe(true)
  })

  test('ends lane lines at the crosswalks round a junction', async () => {
    // Between the crossing street and the crosswalk past it, inside the junction.
    const [{ n }] = await sql`SELECT count(*)::int as n FROM road_markings WHERE kind = 'lane' AND NOT bridge
      AND ST_Intersects(geom, ST_MakeEnvelope(${east(-74.210, -5)}, ${ahead(40.713, -14.6)}, ${east(-74.210, 5)}, ${ahead(40.713, -5.4)}, 4326))`
    expect(n).toBe(0)
    // and past the crosswalk they run again.
    expect(await crossing(-74.210, ahead(40.713, -35), -5, 5, ['lane'], undefined, 4.6)).toBe(2)
  })

  test('runs a bridge\'s lines on over a junction below it', async () => {
    const [{ n }] = await sql`SELECT count(*)::int as n FROM road_markings WHERE kind = 'lane' AND bridge
      AND ST_Intersects(geom, ST_MakeEnvelope(-74.2102, 40.7128, -74.2100, 40.7130, 4326))`
    expect(n).toBe(2)
  })

  test('gives a street\'s paint within 15 m of a bridge\'s end to the bridge, and the rest to the ground', async () => {
    const owner = async (from: number, to: number) => (await sql<{ bridge: boolean; kind: string }[]>`
      SELECT DISTINCT bridge, kind FROM road_markings WHERE kind IN ('centre', 'bike_lane')
        AND ST_Intersects(geom, ST_MakeEnvelope(${east(-74.2440, from)}, 40.7129, ${east(-74.2440, to)}, 40.7131, 4326))`)
    const kinds = (rows: { bridge: boolean; kind: string }[], bridge: boolean) => rows.filter(r => r.bridge === bridge).map(r => r.kind).sort()
    const near = await owner(-13, -3)
    expect(kinds(near, true)).toEqual(['bike_lane', 'centre'])
    expect(kinds(near, false)).toEqual([])
    const far = await owner(-40, -20)
    expect(kinds(far, false)).toEqual(['bike_lane', 'centre'])
    expect(kinds(far, true)).toEqual([])
    const [{ gap }] = await sql<{ gap: number }[]>`
      SELECT ST_Distance(ST_Union(geom) FILTER (WHERE bridge)::geography, ST_Union(geom) FILTER (WHERE NOT bridge)::geography) as gap
      FROM road_markings WHERE kind = 'centre' AND geom && ST_MakeEnvelope(-74.2460, 40.7125, -74.2440, 40.7135, 4326)`
    expect(gap).toBeLessThan(0.05)
  })

  test('leaves the paint of a side street, a street off an untagged flyover, and gives a backwards one-way\'s', async () => {
    const owned = async (w: number, s: number, e: number, n: number) => (await sql<{ bridge: boolean }[]>`
      SELECT DISTINCT bridge FROM road_markings WHERE kind IN ('centre', 'lane', 'edge')
        AND ST_Intersects(geom, ST_MakeEnvelope(${w}, ${s}, ${e}, ${n}, 4326))`).map(r => r.bridge)
    expect(await owned(-74.24405, ahead(40.713, -13), -74.24395, ahead(40.713, -6))).toEqual([false])
    expect(await owned(east(-74.2470, -12), 40.7129, east(-74.2470, -4), 40.7131)).toEqual([false])
    expect(await owned(east(-74.2490, 4), 40.71295, east(-74.2490, 12), 40.71315)).toEqual([true])
  })

  test('keeps the arrows of a merging way in its lanes as they ease over', async () => {
    const arrows = await sql`
      SELECT (SELECT min(ST_Distance(g.geom::geography, m.geom::geography)) FROM road_markings m
              WHERE m.kind = 'lane' AND m.geom && ST_Expand(g.geom, 0.0002)) as gap
      FROM road_glyphs g WHERE g.glyph LIKE 'road-arrow%' AND g.geom && ST_MakeEnvelope(-74.1705, 40.7115, -74.1695, 40.713, 4326)`
    expect(arrows.length).toBe(6)
    for (const a of arrows) expect(Number(a.gap)).toBeGreaterThan(1)
  })

  test('ends lane lines at the stop line where the approach has no crosswalk', async () => {
    // The widest street crossing the southbound avenue is 7.6 m: its stop line
    // stands 5.3 m back, past the crossing carriageway's own 4.8 m.
    expect(await crossing(SB_X, ahead(STREET_Y, 5), -6, 6, ['lane'])).toBe(0)
    expect(await crossing(SB_X, ahead(STREET_Y, 12), -6, 6, ['lane'], undefined, 4.6)).toBeGreaterThan(0)
  })

  test('does not stack two crosswalks mapped over each other', async () => {
    const [{ overlap }] = await sql`
      SELECT COALESCE(sum(ST_Area(ST_Intersection(a.geom, b.geom)::geography)), 0) as overlap
      FROM road_markings a JOIN road_markings b ON a.fid < b.fid AND a.geom && b.geom
      WHERE a.kind = 'crosswalk' AND b.kind = 'crosswalk'
        AND ST_DWithin(a.geom::geography, ST_SetSRID(ST_MakePoint(-74.220, 40.713), 4326)::geography, 15)`
    expect(Number(overlap)).toBeLessThan(0.05)
  })

  test('builds with a skewed crossing too short for one bar', async () => {
    const [{ n }] = await sql`SELECT count(*)::int as n FROM road_surfaces`
    expect(n).toBeGreaterThan(0)
  })

  test('gives back no band, rather than failing, for a line it cannot taper', async () => {
    const [{ band }] = await sql`SELECT road_profile_band('POINT(0 0)'::geometry, 1, 10, 1, 0, 3, 2, 10, 0, 0, 0, 0, 1, 1, 5) as band`
    expect(band).toBeNull()
  })

  test('lines a way up with the through lanes of a left-bay approach before it', async () => {
    for (const [m, hit] of [[2.5, true], [3.5, false], [-2.5, true], [-3.5, false]] as const) {
      expect(await covered(east(-74.070, m), 40.7135)).toBe(hit)
    }
  })

  test('paints bike lanes across a crossroads in both directions of one street', async () => {
    for (const side of [1, -1]) {
      const [{ n }] = await sql`
        SELECT count(*)::int as n FROM road_markings
        WHERE kind IN ('bike_lane', 'bike') AND ST_DWithin(geom::geography,
          ST_SetSRID(ST_MakePoint(-74.079, ${40.7145 + (side * 3.8) / 111000}), 4326)::geography, 3)`
      expect(n).toBeGreaterThan(0)
    }
  })

  test('lays a way tagged placement=right_of:2 along its right kerb', async () => {
    expect(await covered(east(-74.012, -5), 40.7125)).toBe(true)
    expect(await covered(east(-74.012, 1), 40.7125)).toBe(false)
  })

  test('carries a bike lane across a junction to the lane beyond it', async () => {
    // Eastbound, the lane centre is 3.8 m right of the way.
    const [{ fill, edges }] = await sql`
      SELECT count(*) FILTER (WHERE kind = 'bike_lane')::int as fill,
             count(*) FILTER (WHERE kind = 'bike' AND pattern = 'dashed')::int as edges
      FROM road_markings
      WHERE ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(-74.007, 40.7145 - 3.8 / 111000), 4326)::geography, 3)`
    expect(fill).toBeGreaterThan(0)
    expect(edges).toBeGreaterThan(0)
  })

  test('runs crosswalk bars with the traffic on the road they cross', async () => {
    const bars = await sql`
      SELECT (ST_XMax(b.geom) - ST_XMin(b.geom)) * 84300 as dx, (ST_YMax(b.geom) - ST_YMin(b.geom)) * 111000 as dy
      FROM road_markings m, ST_Dump(m.geom) b
      WHERE m.kind = 'crosswalk' AND ST_DWithin(m.geom::geography, ST_SetSRID(ST_MakePoint(-74.0005, ${STREET_Y}), 4326)::geography, 8)`
    expect(bars.length).toBeGreaterThan(3)
    // The street runs east-west and the crossing is drawn askew across it.
    for (const b of bars) expect(b.dx).toBeGreaterThan(2 * b.dy)
  })

  test('runs a street out to the kerbs its mapped sidewalks stand back from', async () => {
    // Sidewalks 7 m out, their middles 2.25 m from the kerb.
    for (const m of [-4.5, 4.5]) expect(await covered(east(-74.400, m), 40.713)).toBe(true)
    for (const m of [-5.0, 5.0]) expect(await covered(east(-74.400, m), 40.713)).toBe(false)
    // A tagged width wins, and a cycle track between street and sidewalk
    // leaves that side unread, so the lane keeps its own width.
    expect(await covered(east(-74.406, 3.3), 40.713)).toBe(false)
    expect(await covered(east(-74.409, 2), 40.713)).toBe(false)
    expect(await covered(east(-74.409, -2), 40.713)).toBe(false)
  })

  test('keeps its lanes their width in a street widened to its kerbs', async () => {
    // Three 3 m lanes down the middle of 13.5 m: dividers 1.5 m either side.
    const lines = await sql`
      SELECT (ST_X(ST_Centroid(geom)) - -74.403) * 84300 as dx FROM road_markings
      WHERE kind = 'lane' AND ST_Intersects(geom, ST_MakeEnvelope(-74.4032, 40.7125, -74.4028, 40.7135, 4326))`
    expect(lines.length).toBeGreaterThan(1)
    for (const l of lines) expect(Math.abs(Math.abs(l.dx) - 1.5)).toBeLessThan(0.2)
  })

  // A road's kerbs across a probe at `y`, in metres east of its way at `x`.
  const kerbsAt = async (x: number, y: number) => (await sql`
    SELECT (ST_XMin(c) - ${x}) * 84300 as l, (ST_XMax(c) - ${x}) * 84300 as r
    FROM (SELECT ST_Intersection(ST_SetSRID(ST_MakeLine(ST_MakePoint(${east(x, -20)}, ${y}), ST_MakePoint(${east(x, 20)}, ${y})), 4326),
                                 ST_Union(geom)) as c
          FROM road_surfaces
          WHERE kind IS NULL AND geom && ST_MakeEnvelope(${east(x, -20)}, ${y - 1e-6}, ${east(x, 20)}, ${y + 1e-6}, 4326)) s`)[0]
  // How far the green of a bike lane comes in toward the way at `x`, at `y`.
  const bikeInner = async (x: number, y: number, side: -1 | 1) => (await sql`
    SELECT min(abs(ST_X(p) - ${x})) * 84300 as m
    FROM (SELECT (ST_DumpPoints(ST_Intersection(geom, ST_SetSRID(ST_MakeLine(ST_MakePoint(${east(x, side * 0.01)}, ${y}),
                                                                             ST_MakePoint(${east(x, side * 12)}, ${y})), 4326)))).geom as p
          FROM road_markings WHERE kind = 'bike_lane' AND geom && ST_MakeEnvelope(${east(x, -12)}, ${y - 1e-6}, ${east(x, 12)}, ${y + 1e-6}, 4326)) t`)[0].m

  test('changes width inside a crossroads rather than tapering across the block beyond it', async () => {
    // Two 3.3 m lanes, 1.6 m bike lanes and 2.4 m of parking each side, all of
    // it from the crosswalk on.
    const k = await kerbsAt(-74.450, north(40.7123, 12))
    expect(k.l).toBeCloseTo(-7.3, 0)
    expect(k.r).toBeCloseTo(7.3, 0)
    for (const side of [-1, 1] as const) expect(await bikeInner(-74.450, north(40.7123, 12), side)).toBeGreaterThan(3.2)
  })

  test('opens bike lanes beside the traffic lanes, never across them', async () => {
    // The join has no street crossing it, so the kerbs ease out; the bike
    // lanes widen out of the kerbs as they do, and the two traffic lanes keep
    // their 3.3 m.
    for (let m = 0; m <= 60; m += 5) {
      for (const side of [-1, 1] as const) {
        const inner = await bikeInner(-74.455, north(40.7123, m), side)
        if (inner != null) expect(inner).toBeGreaterThan(3.2)
      }
    }
    expect((await kerbsAt(-74.455, north(40.7123, 5))).r).toBeLessThan(6)
  })

  test('paints a parking lane that opens beside a bike lane only once it has opened', async () => {
    const [{ n, into_lanes, on_green }] = await sql`
      WITH p AS (SELECT (ST_Dump(geom)).geom as g FROM road_markings WHERE kind = 'parking'
                 AND geom && ST_MakeEnvelope(${east(-74.470, -12)}, 40.7123, ${east(-74.470, 12)}, 40.7145, 4326))
      SELECT count(*)::int as n,
             count(*) FILTER (WHERE ST_DWithin(p.g::geography, ST_SetSRID(ST_MakeLine(ST_MakePoint(-74.470, 40.7123), ST_MakePoint(-74.470, 40.7145)), 4326)::geography, 3.3))::int as into_lanes,
             count(*) FILTER (WHERE EXISTS (SELECT 1 FROM road_markings b WHERE b.kind = 'bike_lane' AND b.geom && p.g
                                                    AND ST_Length(ST_Intersection(b.geom, p.g)::geography) > 0.05))::int as on_green
      FROM p`
    expect(n).toBeGreaterThan(20)
    expect(into_lanes).toBe(0)
    expect(on_green).toBe(0)
  })

  test('still tapers a street widening past a T junction', async () => {
    const k = await kerbsAt(-74.475, north(40.7123, 12))
    expect(k.r).toBeLessThan(5)
    expect(k.r).toBeGreaterThan(3.2)
  })

  test('keeps a bike lane beside the traffic where the parking outside it ends', async () => {
    for (const side of [-1, 1] as const) {
      const before = await bikeInner(-74.460, north(40.7130, -1), side)
      const after = await bikeInner(-74.460, north(40.7130, 1), side)
      expect(Math.abs(after - before)).toBeLessThan(0.15)
    }
  })

  // Centre paint crossing a probe square across a north-south street at `y`,
  // in metres east of its way.
  const centreAt = async (x: number, y: number) => (await sql`
    SELECT array_agg((ST_X(p.geom) - ${x}) * 84300 ORDER BY ST_X(p.geom)) as at
    FROM road_markings m,
         LATERAL ST_Dump(ST_Intersection(m.geom, ST_SetSRID(ST_MakeLine(ST_MakePoint(${east(x, -10)}, ${y}), ST_MakePoint(${east(x, 10)}, ${y})), 4326))) p
    WHERE m.kind = 'centre' AND GeometryType(p.geom) = 'POINT'`)[0].at as number[] | null ?? []
  // Every centre line a metre on has one within `step` of it a metre back, and
  // the other way round: none jumps across, starts or stops along the way.
  const centreRunsOn = async (x: number, y0: number, y1: number, step = 0.3) => {
    let before = await centreAt(x, y0)
    expect(before.length).toBeGreaterThan(0)
    for (let m = 1; north(y0, m) <= y1; m++) {
      const here = await centreAt(x, north(y0, m))
      for (const o of here) expect(Math.min(...before.map(b => Math.abs(b - o)))).toBeLessThan(step)
      for (const b of before) expect(Math.min(...here.map(o => Math.abs(b - o)))).toBeLessThan(step)
      before = here
    }
  }

  describe('a centre line across a join', () => {
    test('runs on where two two-way ways are drawn head to head', async () => {
      await centreRunsOn(-74.480, north(40.7140, -40), north(40.7140, 100))
    })

    test('runs on where two two-way ways are drawn tail to tail', async () => {
      await centreRunsOn(-74.485, north(40.7140, -100), north(40.7140, 40))
    })

    test('runs on past ramps joining and leaving at the join', async () => {
      await centreRunsOn(-74.490, north(40.7140, -20), north(40.7140, 100))
    })

    test('closes the far side of a two-way left-turn lane in on it where the lane ends', async () => {
      await centreRunsOn(-74.495, north(40.7140, -40), north(40.7140, 100), 0.4)
      expect((await centreAt(-74.495, north(40.7140, 100))).length).toBe(1)
    })

    test('opens a left-turn lane\'s edges either side of the centre line, as the lanes beside move over', async () => {
      await centreRunsOn(-74.505, north(40.71395, -10), north(40.71395, 10), 0.25)
      // Its edges' solid and dashed lines stand either side of where the double was.
      const [double] = await centreAt(-74.505, north(40.71395, -0.5))
      const edges = await centreAt(-74.505, north(40.71395, 0.5))
      expect(Math.abs(Math.min(...edges) - (double - 0.14))).toBeLessThan(0.03)
      expect(Math.abs(Math.max(...edges) - (double + 0.14))).toBeLessThan(0.03)
    })

    test('closes a centre turn lane\'s far side in on the centre line through a short way and on', async () => {
      await centreRunsOn(-74.510, north(40.7140, -40), north(40.7140, 100), 0.4)
      expect((await centreAt(-74.510, north(40.7140, 100))).length).toBe(1)
    })

    test('closes a centre turn lane\'s far side in on the centre line of a way drawn tail to tail', async () => {
      await centreRunsOn(-74.515, north(40.7140, -40), north(40.7140, 100), 0.4)
      expect((await centreAt(-74.515, north(40.7140, 100))).length).toBe(1)
    })

    test('ends the lanes and bike lanes of a way drawn tail to tail where they have closed', async () => {
      await centreRunsOn(-74.520, north(40.7140, -40), north(40.7140, 100))
      const lanes = (m0: number, m1: number) => sql`
        SELECT count(*)::int as n FROM road_markings
        WHERE kind = 'lane' AND ST_Intersects(geom, ST_MakeEnvelope(${east(-74.520, -12)}, ${north(40.7140, m0)}, ${east(-74.520, 12)}, ${north(40.7140, m1)}, 4326))`
      expect((await lanes(80, 110))[0].n).toBeGreaterThan(0)
      expect((await lanes(0, 15))[0].n).toBe(0)
      // The bike lanes narrow to nothing at the kerbs of the way they meet.
      const [{ w }] = await sql`
        SELECT coalesce(max(ST_Length(ST_Intersection(geom, ST_SetSRID(ST_MakeLine(ST_MakePoint(${east(-74.520, -12)}, ${north(40.7140, 1)}),
                                                                           ST_MakePoint(${east(-74.520, 12)}, ${north(40.7140, 1)})), 4326))) * 84300), 0) as w
        FROM road_markings WHERE kind = 'bike_lane'`
      expect(w).toBeLessThan(0.3)
      // and halfway along their taper they stand halfway in.
      for (const side of [-1, 1] as const) {
        const inner = await bikeInner(-74.520, north(40.7140, 17), side)
        expect(inner).toBeGreaterThan(3.6)
        expect(inner).toBeLessThan(6.3)
      }
      const k = await kerbsAt(-74.520, north(40.7140, 1))
      expect(Math.abs(k.l + 3.3)).toBeLessThan(0.3)
      expect(Math.abs(k.r - 3.3)).toBeLessThan(0.3)
    })

    test('stands a stop line across the lanes where a taper at the way\'s end has them', async () => {
      const [stop] = await sql`
        SELECT (ST_XMin(geom) - ${-74.525}) * 84300 as l, (ST_XMax(geom) - ${-74.525}) * 84300 as r, ST_Y(ST_Centroid(geom)) as y
        FROM road_markings WHERE kind = 'stop' AND geom && ST_MakeEnvelope(${east(-74.525, -10)}, ${north(40.7140, 2)}, ${east(-74.525, 10)}, ${north(40.7140, 30)}, 4326)`
      expect(stop).toBeDefined()
      const [centre] = await centreAt(-74.525, north(stop.y, 0.6))
      expect(Math.min(Math.abs(stop.l - centre), Math.abs(stop.r - centre))).toBeLessThan(0.4)
    })

    test('runs on round a bend at the join', async () => {
      // Each end there meets another piece's end.
      const ends = await sql`
        WITH p AS (SELECT row_number() OVER () as id, d.geom FROM road_markings m, ST_Dump(m.geom) d
                   WHERE m.kind = 'centre' AND ST_DWithin(m.geom, ST_SetSRID(ST_MakePoint(-74.500, 40.7140), 4326), 0.0003)),
             e AS (SELECT id, pt FROM p, LATERAL (VALUES (ST_StartPoint(geom)), (ST_EndPoint(geom))) v(pt)
                   WHERE ST_DWithin(pt, ST_SetSRID(ST_MakePoint(-74.500, 40.7140), 4326), 0.00005))
        SELECT a.id, min(ST_Distance(a.pt::geography, b.pt::geography)) as gap FROM e a JOIN e b ON b.id <> a.id GROUP BY a.id`
      expect(ends.length).toBe(2)
      for (const e of ends) expect(e.gap).toBeLessThan(0.05)
    })

    test('ends the far side of a centre turn lane that becomes a left-turn bay, rather than sweeping it across the bay', async () => {
      // The bay's divider takes over where that line stood: only the centre line runs on.
      for (const m of [5, 15, 25]) expect((await centreAt(-74.530, north(40.7140, m))).length).toBe(1)
    })

    test('opens a centre turn lane out of a left-turn bay from the bay\'s divider, not across the bay', async () => {
      // Every line near the join stands where one stands well along the way; probed a few times over so dashes count too.
      const along = async (m0: number) => (await Promise.all([0, 2, 4, 6, 8].map(d => centreAt(-74.535, north(40.7140, m0 + d))))).flat()
      const near = [...await along(2), ...await along(12)], far = await along(55)
      expect(new Set(near.map(o => Math.round(o * 10))).size).toBeGreaterThanOrEqual(4)
      for (const o of near) expect(Math.min(...far.map(f => Math.abs(f - o)))).toBeLessThan(0.3)
    })

    test('shifts over a taper, not at once', async () => {
      // 1.65 m across: a 25 mph taper, at least 30 m
      const at = async (m: number) => (await centreAt(-74.480, north(40.7140, m)))[0]
      expect(Math.abs((await at(-1)) - (await at(1)))).toBeLessThan(0.15)
      expect(Math.abs((await at(60)) - (await at(1)))).toBeGreaterThan(1.5)
      for (let m = 1; m < 40; m += 5) expect(Math.abs((await at(m + 5)) - (await at(m)))).toBeLessThan(0.5)
    })
  })

  describe('road_pull', () => {
    // A line bowing 10 m off a straight spine between the same two ends.
    const bow = `LINESTRING(0 0, 20 10, 40 10, 60 0)`
    const spine = `LINESTRING(0 0, 60 0)`

    test('draws a line in to within reach of its spine, and keeps its ends', async () => {
      const [{ far, a, b }] = await sql.unsafe(`
        WITH p AS (SELECT road_pull('${bow}'::geometry, '${spine}'::geometry, 4, 1) as g)
        SELECT (SELECT max(ST_Y(d.geom)) FROM ST_DumpPoints(g) d) as far,
               ST_Distance(ST_StartPoint(g), 'POINT(0 0)'::geometry) as a, ST_Distance(ST_EndPoint(g), 'POINT(60 0)'::geometry) as b
        FROM p`)
      expect(far).toBeLessThan(4.3)
      expect(far).toBeGreaterThan(3.5)
      expect(a).toBe(0)
      expect(b).toBe(0)
    })
  })

  describe('road_fair_ring', () => {
    // A 300 m by 20 m kerb with a bump 1 m out and 8 m long halfway along its north side.
    const ring = `LINESTRING(0 0, 300 0, 300 20, 154 20, 153 21, 147 21, 146 20, 0 20, 0 0)`

    test('irons out a bump a few metres long', async () => {
      const [{ out }] = await sql.unsafe(`SELECT max(ST_Y(p.geom)) as out FROM ST_DumpPoints(road_fair_ring('${ring}'::geometry, 1)) p
                                          WHERE ST_X(p.geom) BETWEEN 60 AND 240`)
      expect(out - 20).toBeLessThan(0.6)
    })

    test('joins shapes GEOS cannot node as they are, snapped, instead of failing', async () => {
      // A bow tie: ST_Union raises a TopologyException on it.
      const bow = `'POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))'::geometry`
      const sliver = `'POLYGON((0 0, 10 0, 10 1e-17, 0 0))'::geometry`
      const square = `'POLYGON((5 0, 6 0, 6 1, 5 1, 5 0))'::geometry`
      const plainUnion = await sql.unsafe(`SELECT ST_Union(${bow}, ${sliver})`).then(() => 'ok', (err: Error) => err.message)
      expect(plainUnion).toContain('TopologyException')
      const [{ pair, many, plain, same }] = await sql.unsafe(`
        SELECT ST_Area(road_union(${bow}, ${sliver})) as pair, ST_Area(road_union(ARRAY[${bow}, ${sliver}, ${square}])) as many,
               ST_AsBinary(road_union(${square}, ${sliver})) = ST_AsBinary(ST_Union(${square}, ${sliver})) as plain,
               ST_AsBinary(road_union(ARRAY[${square}, ${sliver}])) = ST_AsBinary(ST_Union(ARRAY[${square}, ${sliver}])) as same`)
      expect(pair).toBeCloseTo(2, 6)
      expect(many).toBeCloseTo(3, 6)
      expect(plain).toBe(true)
      expect(same).toBe(true)
    })

    test('keeps every piece of a surface, with holes or without', async () => {
      const [{ n }] = await sql.unsafe(`SELECT ST_NumGeometries(road_fair('MULTIPOLYGON(((0 0, 300 0, 300 20, 0 20, 0 0), (100 5, 200 5, 200 15, 100 15, 100 5)),
                                                                          ((0 100, 300 100, 300 120, 0 120, 0 100)))'::geometry, 1)) as n`)
      expect(n).toBe(2)
    })

    test('leaves the corners where they are', async () => {
      for (const [x, y] of [[0, 0], [300, 0], [300, 20], [0, 20]]) {
        const [{ d }] = await sql.unsafe(`SELECT ST_Distance(road_fair_ring('${ring}'::geometry, 1), ST_MakePoint(${x}, ${y})) as d`)
        expect(d).toBeLessThan(0.01)
      }
    })
  })

  test('leaves no stub of a lane, centre, edge or bike line under 1.5 m', async () => {
    const [{ n }] = await sql`
      SELECT count(*)::int as n FROM road_markings m, ST_Dump(m.geom) d
      WHERE m.kind IN ('lane', 'centre', 'edge', 'bike') AND GeometryType(d.geom) = 'LINESTRING' AND ST_Length(d.geom::geography) < 1.5`
    expect(n).toBe(0)
  })

  test('runs only the through branch\'s lanes where a one-way divides, until the branches part', async () => {
    const node = 'ST_SetSRID(ST_MakePoint(-74.710, 40.7120), 4326)'
    const [{ through, branch, bike }] = await sql.unsafe(`
      SELECT count(*) FILTER (WHERE way = 981 AND kind = 'lane' AND ST_DWithin(geom::geography, ${node}::geography, 20))::int as through,
             count(*) FILTER (WHERE way = 982 AND kind IN ('lane', 'edge') AND ST_DWithin(geom::geography, ${node}::geography, 20))::int as branch,
             min(ST_Distance(geom::geography, ${node}::geography)) FILTER (WHERE way = 982 AND kind IN ('bike', 'bike_lane')) as bike
      FROM road_markings`)
    expect(through).toBeGreaterThan(0)
    expect(branch).toBe(0)
    expect(bike).toBeGreaterThan(14.5)
  })

  test('carries a stem\'s kerbside bike lane on along the kerb of the branch that keeps it', async () => {
    const node = 'ST_SetSRID(ST_MakePoint(-74.720, 40.7120), 4326)'
    const [{ near, gap }] = await sql.unsafe(`
      SELECT min(ST_Distance(geom::geography, ${node}::geography)) as near,
             ST_Distance((SELECT ST_Union(geom) FROM road_markings WHERE way = 995 AND kind = 'bike_lane')::geography,
                         (SELECT ST_Union(geom) FROM road_markings WHERE way = 997 AND kind = 'bike_lane')::geography) as gap
      FROM road_markings WHERE way = 997 AND kind = 'bike_lane'`)
    expect(near).toBeLessThan(8)
    expect(gap).toBeLessThan(1)
  })

  test('moves a one-way street\'s lanes with its kerbs when turn bays shift them', async () => {
    const y = north(40.7120, 50)
    const k = await kerbsAt(-74.715, y)
    const [{ l, r }] = await sql`
      SELECT (min(ST_X(p)) - ${-74.715}) * 84300 as l, (max(ST_X(p)) - ${-74.715}) * 84300 as r
      FROM road_markings m, LATERAL (SELECT ST_ClosestPoint(m.geom, ST_SetSRID(ST_MakePoint(${-74.715}, ${y}), 4326)) as p) c
      WHERE m.way = 990 AND m.kind = 'lane' AND ST_DWithin(m.geom, ST_SetSRID(ST_MakePoint(${-74.715}, ${y}), 4326), ${10 / 84300})`
    expect(Math.abs((l + r) / 2 - (k.l + k.r) / 2)).toBeLessThan(0.2)
  })

  test('points one-way arrows down the middle of a one-way\'s lanes, and none on a two-way street', async () => {
    const [{ arrows, dir, off, twoWay }] = await sql`
      SELECT count(*) FILTER (WHERE ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-74.010, 40.713), 4326), 0.0004))::int as arrows,
             max(direction) FILTER (WHERE ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-74.010, 40.713), 4326), 0.0004)) as dir,
             max(abs(ST_X(geom) + 74.010) * 84300) FILTER (WHERE ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-74.010, 40.713), 4326), 0.0004)) as off,
             count(*) FILTER (WHERE ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-74.0795, 40.7145), 4326), 0.0004))::int as "twoWay"
      FROM road_glyphs WHERE glyph = 'oneway'`
    expect(arrows).toBe(1)
    expect(dir).toBe(0)
    expect(off).toBeLessThan(0.5)
    expect(twoWay).toBe(0)
  })

  test('runs a block\'s kerbs straight past turn bays on either side, as wide as its widest stretch', async () => {
    const ref = await kerbsAt(-74.700, north(40.7120, 22))
    expect(ref.r - ref.l).toBeGreaterThan(16)
    for (const y of [north(40.7124, 22), north(40.7128, 22)]) {
      const k = await kerbsAt(-74.700, y)
      expect(Math.abs(k.l - ref.l)).toBeLessThan(0.1)
      expect(Math.abs(k.r - ref.r)).toBeLessThan(0.1)
    }
  })

  test('keeps a split street\'s kerbs round its refuge island, and leaves the island unpaved', async () => {
    const stem = await kerbsAt(-74.705, 40.7115)
    const split = await kerbsAt(-74.705, 40.71225)
    expect(Math.abs(split.l - stem.l)).toBeLessThan(0.3)
    expect(Math.abs(split.r - stem.r)).toBeLessThan(0.3)
    expect(await covered(-74.705, 40.71225)).toBe(false)
    const [{ island }] = await sql`
      SELECT EXISTS (SELECT 1 FROM road_surfaces WHERE kind = 'island' AND ST_Intersects(geom, ST_SetSRID(ST_MakePoint(-74.705, 40.71225), 4326))) as island`
    expect(island).toBe(true)
  })

  test('leaves the lanes round a refuge island unpainted', async () => {
    const [{ n }] = await sql`
      SELECT count(*)::int as n FROM road_markings
      WHERE kind IN ('lane', 'centre') AND way IN (971, 972)`
    expect(n).toBe(0)
  })

  test('keeps a street\'s kerbs down a block whose lanes are shared out differently from way to way', async () => {
    const ref = await kerbsAt(-74.465, north(40.7120, 30))
    for (const y of [north(40.7120, 15), north(40.71255, 20), north(40.71295, 15), north(40.71295, 25)]) {
      const k = await kerbsAt(-74.465, y)
      expect(Math.abs(k.l - ref.l)).toBeLessThan(0.1)
      expect(Math.abs(k.r - ref.r)).toBeLessThan(0.1)
    }
    // Centred on the way, though the left bays move the lanes across.
    expect(Math.abs(ref.l + ref.r)).toBeLessThan(0.1)
  })

  test('marks a parallel parking lane with Ts a car length apart, unless tagged unmarked', async () => {
    // The way runs north, so stems run east-west and crossbars north-south.
    const pieces = await sql`
      SELECT ST_Length(g::geography) as m, ST_Y(ST_Centroid(g)) as y, ST_X(ST_Centroid(g)) as x,
             abs(ST_X(ST_EndPoint(g)) - ST_X(ST_StartPoint(g))) * 84300 > 0.5 as stem
      FROM (SELECT (ST_Dump(geom)).geom as g FROM road_markings WHERE kind = 'parking'
            AND geom && ST_MakeEnvelope(${east(-74.475, -8)}, 40.7130, ${east(-74.475, -2)}, 40.7140, 4326)) t ORDER BY y`
    const stems = pieces.filter(p => p.stem), bars = pieces.filter(p => !p.stem)
    expect(stems.length).toBeGreaterThan(12)
    for (const t of stems) expect(Math.abs(t.m - 1)).toBeLessThan(0.15)
    const gaps = stems.slice(1).map((t, i) => (t.y - stems[i].y) * 111050)
    for (const g of gaps) expect(Math.abs(g - 6.1)).toBeLessThan(0.3)
    // Each stem is crossed on the traffic side, nearer the way than its middle.
    for (const t of stems) {
      const crossing = bars.filter(b => Math.abs(b.y - t.y) * 111050 < 0.7)
      expect(Math.abs(crossing.reduce((m, b) => m + b.m, 0) - 1.2)).toBeLessThan(0.15)
      for (const b of crossing) expect(Math.abs(b.x - -74.475)).toBeLessThan(Math.abs(t.x - -74.475))
    }
    const [{ n }] = await sql`SELECT count(*)::int as n FROM road_markings WHERE kind = 'parking'
      AND geom && ST_MakeEnvelope(${east(-74.455, -8)}, 40.7130, ${east(-74.455, 8)}, 40.7140, 4326)`
    expect(n).toBe(0)
  })

  test('rounds the nose of a narrow median rather than drawing it to a point', async () => {
    // Cross street kerb 3 m north of its line; the median runs 3.4 to 7.4 m
    // east of the southbound way.
    const x = (m: number) => east(-74.420, m)
    expect(await covered(x(5.4), north(40.712, 3.3))).toBe(false)
    expect(await covered(x(3.9), north(40.712, 4.0))).toBe(false)
    expect(await covered(x(6.9), north(40.712, 4.0))).toBe(false)
    expect(await covered(x(5.4), north(40.712, 10))).toBe(false)
    // The corners on the far kerbs keep their full radius.
    expect(await covered(x(-3.9), north(40.712, 3.4))).toBe(true)
  })

  test('stands a stop line clear of an askew crosswalk across all its lanes', async () => {
    const [{ stops, gap }] = await sql`
      SELECT count(*)::int as stops, min(ST_Distance(s.geom::geography, c.geom::geography)) as gap
      FROM road_markings s, road_markings c
      WHERE s.kind = 'stop' AND c.kind = 'crosswalk'
        AND ST_Intersects(s.geom, ST_MakeEnvelope(-74.4405, 40.7118, -74.4400, 40.7122, 4326))
        AND ST_Intersects(c.geom, ST_MakeEnvelope(-74.4405, 40.7118, -74.4400, 40.7122, 4326))`
    expect(stops).toBeGreaterThan(0)
    expect(gap).toBeGreaterThan(0.3)
  })

  // The stop line south of the crossroads at `x`, its parts, the crosswalk
  // past it, and what lies between the two.
  const skewedStop = async (x: number) => (await sql`
    WITH box AS (SELECT ST_MakeEnvelope(${east(x, -12)}, ${north(40.712, -45)}, ${east(x, 12)}, ${north(40.712, -4)}, 4326) as b),
    stop AS (SELECT geom FROM road_markings, box WHERE kind = 'stop' AND ST_Intersects(geom, box.b)),
    walk AS (SELECT ST_Union(geom) as geom FROM road_markings, box WHERE kind = 'crosswalk' AND ST_Intersects(geom, box.b))
    SELECT (SELECT count(*)::int FROM stop) as stops,
           (SELECT ST_NumGeometries(geom) FROM stop LIMIT 1) as parts,
           (SELECT bool_or(ST_Intersects(s.geom, w.geom)) FROM stop s, walk w) as overlaps,
           (SELECT min(ST_Distance(p.geom::geography, w.geom::geography)) FROM stop s, walk w, ST_Dump(s.geom) p) as gap,
           (SELECT max(ST_Distance(p.geom::geography, w.geom::geography)) FROM stop s, walk w, ST_Dump(s.geom) p) as widest,
           -- Each part's long side, in degrees east of north.
           (SELECT array_agg(degrees(ST_Azimuth(ST_PointN(r, 1), ST_PointN(r, 2)))::numeric(6, 1) ORDER BY p.path)
            FROM stop s, ST_Dump(s.geom) p,
                 LATERAL (SELECT ST_ExteriorRing(ST_OrientedEnvelope(ST_Transform(p.geom, 3857))) as e) o,
                 LATERAL (SELECT CASE WHEN ST_Length(ST_MakeLine(ST_PointN(o.e, 1), ST_PointN(o.e, 2))) > ST_Length(ST_MakeLine(ST_PointN(o.e, 2), ST_PointN(o.e, 3)))
                                      THEN ST_MakeLine(ST_PointN(o.e, 1), ST_PointN(o.e, 2)) ELSE ST_MakeLine(ST_PointN(o.e, 2), ST_PointN(o.e, 3)) END as r) l) as sides,
           (SELECT count(*)::int FROM road_markings m, stop s, walk w
            WHERE m.kind IN ('lane', 'centre', 'edge') AND m.geom && ST_Expand(w.geom, 0.0003)
              AND ST_Intersects(m.geom, ST_Difference(ST_ConvexHull(ST_Collect(s.geom, w.geom)), ST_Buffer(s.geom::geography, 0.05)::geometry))) as lines_past,
           (SELECT min(ST_Distance(m.geom::geography, w.geom::geography)) FROM road_markings m, walk w
            WHERE m.kind IN ('lane', 'centre', 'edge') AND m.geom && ST_Expand(w.geom, 0.0003)) as lines_gap
  `)[0]
  // Azimuth of a line, folded into 0..180.
  const fold = (deg: number) => ((deg % 180) + 180) % 180

  test('slants a stop line parallel to a crosswalk 20° askew, 1.2 m short of it', async () => {
    const r = await skewedStop(-74.600)
    expect(r.stops).toBe(1)
    expect(r.parts).toBe(1)
    expect(r.overlaps).toBe(false)
    expect(r.gap).toBeGreaterThan(1.0)
    expect(r.gap).toBeLessThan(1.4)
    // Parallel to the crosswalk all the way across: as close at both ends.
    expect(r.widest - r.gap).toBeLessThan(0.3)
    // The crosswalk runs 20° north of east.
    expect(Math.abs(fold(Number(r.sides[0])) - 70)).toBeLessThan(2)
    expect(r.lines_past).toBe(0)
  })

  test('steps square stop lines lane by lane along a crosswalk 50° askew', async () => {
    const r = await skewedStop(-74.610)
    expect(r.stops).toBe(1)
    expect(r.parts).toBe(4)
    expect(r.overlaps).toBe(false)
    expect(r.gap).toBeGreaterThan(1.0)
    expect(r.gap).toBeLessThan(1.4)
    for (const side of r.sides) expect(Math.abs(fold(Number(side)) - 90)).toBeLessThan(2)
    expect(r.lines_gap).toBeGreaterThan(1.0)
    // Each line between two lanes runs on to the forward one's stop line, the
    // one to its east here.
    const ends = await Promise.all([-3.3, 0, 3.3].map(async m => (await sql`
      SELECT (SELECT max(ST_YMax(geom)) FROM road_markings
              WHERE kind = 'lane' AND geom && ST_MakeEnvelope(${east(-74.610, m - 0.2)}, 40.7115, ${east(-74.610, m + 0.2)}, 40.712, 4326)) as line_end,
             (SELECT ST_Y(ST_Centroid(p.geom)) FROM road_markings s, ST_Dump(s.geom) p
              WHERE s.kind = 'stop' AND ST_Intersects(p.geom, ST_MakeEnvelope(${east(-74.610, m + 1)}, 40.7115, ${east(-74.610, m + 1.01)}, 40.712, 4326))) as bar`)[0]))
    expect(ends.length).toBe(3)
    for (const e of ends) expect(Math.abs(e.line_end - e.bar) * 111050).toBeLessThan(0.3)
  })

  test('builds with a crossing drawn along a signalled approach', async () => {
    const [{ n }] = await sql`SELECT count(*)::int as n FROM road_markings WHERE kind = 'stop' AND geom && ST_MakeEnvelope(-74.6402, 40.711, -74.6398, 40.712, 4326)`
    expect(n).toBeLessThanOrEqual(1)
  })

  test('runs the departing lanes on to a crosswalk 50° askew past a stepped stop line', async () => {
    // Southbound lanes are left of the way; the crosswalk is furthest north on that side.
    const [{ gap, parts }] = await sql`
      SELECT (SELECT min(ST_Distance(m.geom::geography, w.geom::geography)) FROM road_markings m,
                (SELECT ST_Union(geom) as geom FROM road_markings WHERE kind = 'crosswalk' AND geom && ST_MakeEnvelope(${east(-74.630, -12)}, 40.7115, ${east(-74.630, 12)}, 40.7119, 4326)) w
              WHERE m.kind = 'lane' AND m.geom && ST_MakeEnvelope(${east(-74.630, -12)}, 40.7115, ${east(-74.630, -0.5)}, 40.7119, 4326)) as gap,
             (SELECT ST_NumGeometries(geom) FROM road_markings WHERE kind = 'stop' AND geom && ST_MakeEnvelope(${east(-74.630, 0)}, 40.7115, ${east(-74.630, 12)}, 40.7119, 4326)) as parts`
    expect(parts).toBe(3)
    expect(gap).toBeLessThan(3)
  })

  test('lines yield triangles up along a crosswalk 20° askew, clear of it', async () => {
    const [r] = await sql`
      WITH t AS (SELECT p.geom FROM road_markings m, ST_Dump(m.geom) p
                 WHERE m.kind = 'yield' AND m.geom && ST_MakeEnvelope(${east(-74.620, -12)}, 40.7116, ${east(-74.620, 12)}, 40.7120, 4326)),
      walk AS (SELECT ST_Union(geom) as geom FROM road_markings WHERE kind = 'crosswalk' AND geom && ST_MakeEnvelope(${east(-74.620, -12)}, 40.7116, ${east(-74.620, 12)}, 40.7120, 4326))
      SELECT count(*)::int as n, bool_or(ST_Intersects(t.geom, w.geom)) as overlaps, min(ST_Distance(t.geom::geography, w.geom::geography)) as gap,
             max(ST_Distance(t.geom::geography, w.geom::geography)) as widest
      FROM t, walk w`
    expect(r.n).toBeGreaterThanOrEqual(12)
    expect(r.overlaps).toBe(false)
    expect(r.gap).toBeGreaterThan(1.0)
    expect(r.widest - r.gap).toBeLessThan(0.5)
  })

  test('keeps lane lines out of the crossing carriageway', async () => {
    const [{ n }] = await sql`
      SELECT count(*)::int as n FROM road_markings
      WHERE kind IN ('lane', 'centre') AND ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(${SB_X}, ${STREET_Y}), 4326)::geography, 3)`
    expect(n).toBe(0)
  })

  test('rounds a bend mapped as a sharp corner', async () => {
    // Just outside the corner the two legs make, and inside it.
    expect(await covered(east(-74.0900, 1.5), 40.7140 - 1.5 / 111000)).toBe(false)
    expect(await covered(east(-74.0900, -4), 40.7140 + 4 / 111000)).toBe(true)
  })

  test('smooths a way between the vertices it is pinned at, and keeps those', async () => {
    const [{ ends, pinned, corner, bend }] = await sql`
      WITH l AS (SELECT 'LINESTRING(0 0, 100 0, 100 100, 200 100)'::geometry as g),
           s AS (SELECT road_smooth(g, 'MULTIPOINT((100 100))'::geometry, 20) as g FROM l)
      SELECT ST_Equals(ST_StartPoint(s.g), 'POINT(0 0)') AND ST_Equals(ST_EndPoint(s.g), 'POINT(200 100)') as ends,
             ST_Intersects(s.g, 'POINT(100 100)'::geometry) as pinned,
             ST_Distance(s.g, 'POINT(100 0)'::geometry) as corner,
             ST_Distance(s.g, 'POINT(50 0)'::geometry) as bend
      FROM s`
    expect(ends).toBe(true)
    expect(pinned).toBe(true)
    expect(corner).toBeGreaterThan(2)
    expect(corner).toBeLessThan(5)
    expect(bend).toBeLessThan(0.01)
  })

  test('leaves a smoothed line as it is unless it is one line with room to bend', async () => {
    const [{ multi, tiny }] = await sql`
      SELECT ST_Equals(road_smooth(${RELATION}::geometry, NULL, 20), ${RELATION}::geometry) as multi,
             ST_NPoints(road_smooth('LINESTRING(0 0, 0.001 0, 0 0)'::geometry, NULL, 20)) >= 2 as tiny`
    expect(multi).toBe(true)
    expect(tiny).toBe(true)
  })

  describe('signals and level crossings', () => {
    const near = (x: number, y: number) =>
      sql`SELECT glyph, direction, ST_X(geom) as x, ST_Y(geom) as y FROM road_glyphs
          WHERE glyph NOT LIKE 'road-%' AND glyph NOT IN ('traffic-signals', 'oneway') AND ST_DWithin(geom, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326), 0.0003)
          ORDER BY glyph, direction`

    test('stands a mast on the far right corner of each approach to a signalled junction', async () => {
      const masts = await near(-74.900, 40.713)
      expect(masts.map(m => m.glyph)).toEqual(['signal-1', 'signal-1', 'signal-1', 'signal-1'])
      // Northbound traffic finds its mast past the junction, on its right.
      const north = masts.find(m => m.direction === 0)!
      expect(north.x).toBeGreaterThan(-74.900)
      expect(north.y).toBeGreaterThan(40.713)
      // Eastbound traffic finds it past the junction on the south side.
      const east = masts.find(m => m.direction === 90)!
      expect(east.x).toBeGreaterThan(-74.900)
      expect(east.y).toBeLessThan(40.713)
    })

    test('names the masts of a junction on a bridge apart', async () => {
      const masts = await near(-74.960, 40.713)
      expect(masts.map(m => [m.glyph, m.direction])).toEqual([0, 90, 180, 270].map(d => ['bridge-signal-1', d]))
      const [{ n }] = await sql`SELECT count(*)::int as n FROM road_glyphs WHERE glyph LIKE 'bridge-signal-%' AND NOT bridge`
      expect(n).toBe(0)
    })

    test('marks the signal itself for the map', async () => {
      const [{ n }] = await sql`SELECT count(*)::int as n FROM road_glyphs WHERE glyph = 'traffic-signals'
        AND ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-74.900, 40.713), 4326), 0.00001)`
      expect(n).toBe(1)
    })

    test('stands a signal between junctions for the way it faces only', async () => {
      const masts = await near(-74.905, 40.713)
      expect(masts.map(m => [m.glyph, m.direction])).toEqual([['signal-1', 0]])
      expect(masts[0].y).toBeGreaterThan(40.713)
    })

    test('reads a direction on a two-way way as along it, for a give way sign too', async () => {
      const [yieldLine] = await sql`SELECT ST_X(ST_Centroid(geom)) as x FROM road_markings
        WHERE kind = 'yield' AND ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-74.9075, 40.713), 4326), 0.0001)`
      expect(yieldLine.x).toBeGreaterThan(-74.9075)
    })

    test('puts a half gate on each approach, on its right and clear of the track', async () => {
      const gates = await near(-74.910, 40.713)
      expect(gates.map(g => g.glyph)).toEqual(['crossing-gate-1', 'crossing-gate-1'])
      for (const g of gates) {
        expect(Math.abs(g.y - 40.713) * 111050).toBeGreaterThan(4.1)
        // Right of the traffic: east of the road going north, west going south.
        expect(Math.sign(g.x + 74.910)).toBe(g.direction === 0 ? 1 : -1)
      }
    })

    test('closes the lanes leaving a crossing too where its gates are doubled', async () => {
      expect((await near(-74.915, 40.713)).length).toBe(4)
    })

    test('gives an untagged crossing a crossbuck, and an untagged tram crossing nothing', async () => {
      expect((await near(-74.920, 40.713)).map(g => g.glyph)).toEqual(['crossbuck', 'crossbuck'])
      expect(await near(-74.925, 40.713)).toEqual([])
    })

    test('gives each carriageway of a divided road its gate, tagged on either', async () => {
      const gates = await near(-74.935 + 5 / 84300, 40.713)
      expect(gates.map(g => [g.glyph, g.direction])).toEqual([['crossing-gate-2', 0], ['crossing-gate-2', 180]])
    })

    test('leaves the median of a divided road without a mast', async () => {
      const [{ n }] = await sql`SELECT count(*)::int as n FROM road_glyphs WHERE glyph LIKE 'signal-%'
        AND ST_X(geom) BETWEEN ${SB_X + 3 / 84300} AND ${NB_X - 3 / 84300} AND abs(ST_Y(geom) - ${STREET_Y}) < ${15 / 111050}`
      expect(n).toBe(0)
    })

    test('lets a pedestrian signal stop its own crossing, not the junction beside it', async () => {
      const masts = await near(-74.940, 40.713)
      expect(masts.length).toBe(2)
      expect(masts.every(m => m.y > 40.713 + 10 / 111050)).toBe(true)
    })

    test('builds through a crossing with no track drawn near it', async () => {
      const gates = await near(-74.950, 40.713)
      expect(gates.map(g => g.glyph)).toEqual(['crossing-gate-1', 'crossing-gate-1'])
    })

    test('gives traffic over a short median link its mast past the far carriageway', async () => {
      const east = (await near(-74.955 + 6 / 84300, 40.713)).filter(m => m.direction === 90)
      expect(east.length).toBe(1)
      expect(east[0].x).toBeGreaterThan(-74.955 + 12 / 84300)
    })

    test('treats a road over two tracks as one crossing, clear of both', async () => {
      const gates = await near(-74.930, 40.713)
      expect(gates.map(g => g.glyph)).toEqual(['crossing-gate-1', 'crossing-gate-1'])
      const north = gates.find(g => g.direction === 0)!
      const south = gates.find(g => g.direction === 180)!
      expect((south.y - 40.713) * 111050).toBeGreaterThan(4 + 4.1)
      expect((40.713 - north.y) * 111050).toBeGreaterThan(4.1)
    })
  })

  test('draws ways only, not a route relation over them', async () => {
    expect(await covered(-74.100, 40.7125)).toBe(false)
    expect(await covered(-74.101, 40.7145)).toBe(false)
  })

  test('draws kerb corners as arcs, not a few facets', async () => {
    // Turning angles along the kerbs within 12 m of a crossroads.
    const [{ sharpest }] = await sql`
      WITH ring AS (
        SELECT fid, d.geom as p, d.path
        FROM road_surfaces s, ST_DumpPoints(ST_Boundary(ST_Transform(s.geom, 3857))) d
        WHERE ST_DWithin(s.geom::geography, ST_SetSRID(ST_MakePoint(-74.079, 40.7145), 4326)::geography, 40)
      ), turns AS (
        SELECT p, degrees(abs(atan2(sin(a2 - a1), cos(a2 - a1)))) as turn
        FROM (SELECT p, ST_Azimuth(lag(p) OVER w, p) as a1, ST_Azimuth(p, lead(p) OVER w) as a2 FROM ring
              WINDOW w AS (PARTITION BY fid, path[1:array_length(path, 1) - 1] ORDER BY path[array_length(path, 1)])) t
        WHERE a1 IS NOT NULL AND a2 IS NOT NULL
      )
      SELECT max(turn) as sharpest FROM turns
      WHERE ST_DWithin(ST_Transform(p, 4326)::geography, ST_SetSRID(ST_MakePoint(-74.079, 40.7145), 4326)::geography, 12)`
    expect(sharpest).toBeLessThan(18)
  })

  // Metres north of a latitude near 40.71°N.
  const north = (y: number, m: number) => y + m / 111050
  const kerbTurns = (x: number, y: number, within: number) => sql`
    WITH ring AS (
      SELECT d.geom as p, d.path
      FROM (SELECT ST_Union(ST_Transform(geom, 3857)) as g FROM road_surfaces
            WHERE ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326)::geography, ${within + 20})) s,
           ST_DumpPoints(ST_Boundary(s.g)) d
    ), turns AS (
      SELECT p, degrees(abs(atan2(sin(a2 - a1), cos(a2 - a1)))) as turn
      FROM (SELECT p, ST_Azimuth(lag(p) OVER w, p) as a1, ST_Azimuth(p, lead(p) OVER w) as a2 FROM ring
            WINDOW w AS (PARTITION BY path[1:array_length(path, 1) - 1] ORDER BY path[array_length(path, 1)])) t
      WHERE a1 IS NOT NULL AND a2 IS NOT NULL
    )
    SELECT max(turn) as sharpest, count(*)::int as n FROM turns
    WHERE ST_DWithin(ST_Transform(p, 4326)::geography, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326)::geography, ${within})`

  describe('a turning circle', () => {
    const [X, Y] = [-74.120, 40.713]

    test('paves a round bulb 11 m across the end of the street', async () => {
      for (const [dx, dy] of [[10.5, 0], [-10.5, 0], [0, 10.5], [7.3, 7.3], [-7.3, 7.3]]) {
        expect(await covered(east(X, dx), north(Y, dy))).toBe(true)
      }
      for (const [dx, dy] of [[11.6, 0], [-11.6, 0], [0, 11.6], [8.3, 8.3]]) {
        expect(await covered(east(X, dx), north(Y, dy))).toBe(false)
      }
    })

    test('draws its kerb as one smooth curve, flaring into the street without a notch', async () => {
      // Where the street's kerb meets the circle, and just outside both.
      expect(await covered(east(X, 3.5), north(Y, -11))).toBe(true)
      expect(await covered(east(X, -3.5), north(Y, -11))).toBe(true)
      expect(await covered(east(X, 3.5), north(Y, -30))).toBe(false)
      const [{ sharpest, n }] = await kerbTurns(X, Y, 25)
      expect(n).toBeGreaterThan(40)
      expect(sharpest).toBeLessThan(12)
    })

    test('takes its size from a tagged diameter', async () => {
      expect(await covered(east(-74.125, 14.5), 40.713)).toBe(true)
      expect(await covered(east(-74.125, 15.5), 40.713)).toBe(false)
    })

    test('ends the lane lines before it, and puts no stop line or arrow in it', async () => {
      const [{ inside, before }] = await sql`
        SELECT count(*) FILTER (WHERE ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(${X}, ${Y}), 4326)::geography, 12))::int as inside,
               count(*) FILTER (WHERE kind = 'centre' AND ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(${X}, ${north(Y, -40)}), 4326)::geography, 1))::int as before
        FROM road_markings WHERE ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(${X}, ${Y}), 4326)::geography, 60)`
      expect(before).toBe(1)
      expect(inside).toBe(0)
      const [{ glyphs }] = await sql`
        SELECT count(*)::int as glyphs FROM road_glyphs
        WHERE ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(${X}, ${Y}), 4326)::geography, 12)`
      expect(glyphs).toBe(0)
    })

    test('leaves a turning loop\'s island unpaved, and marks it to be drawn over the road running into it', async () => {
      const [{ island }] = await sql`
        SELECT ST_Area(geom::geography) as island FROM road_surfaces
        WHERE kind = 'island' AND ST_Intersects(geom, ST_SetSRID(ST_MakePoint(-74.130, 40.713), 4326))`
      expect(island).toBeGreaterThan(Math.PI * 8 * 8)
      expect(island).toBeLessThan(Math.PI * 9 * 9)
      expect(await covered(-74.130, 40.713)).toBe(false)
      expect(await covered(east(-74.130, 6), 40.713)).toBe(false)
      expect(await covered(east(-74.130, 11), 40.713)).toBe(true)
      expect(await covered(-74.130, north(40.713, 11))).toBe(true)
      expect(await covered(east(-74.130, 15), 40.713)).toBe(false)
    })
  })

  test('reads a long strip under a turning loop as no island, rather than paving round it', async () => {
    const [{ island }] = await sql`
      SELECT ST_Area(geom::geography) as island FROM road_surfaces
      WHERE kind = 'island' AND ST_Intersects(geom, ST_SetSRID(ST_MakePoint(-74.135, 40.713), 4326))`
    expect(island).toBeLessThan(Math.PI * 9 * 9)
    expect(await covered(-74.135, north(40.713, 40))).toBe(false)
  })

  test('builds round an island mapped as an invalid polygon', async () => {
    expect(await covered(east(-74.140, 11), 40.713)).toBe(true)
  })

  describe('paint from the OSM wiki\'s lane and marking tags', () => {
    // Rows within `m` metres of a point.
    const by = (x: number, y: number, m: number) => sql`ST_Expand(ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326), ${m / 84300})`

    test('edges a two-way left-turn lane with solid yellow outside and dashed yellow inside', async () => {
      const rows = await sql`
        SELECT pattern, color, abs(ST_X(ST_Centroid(geom)) + 74.300) * 84300 as off
        FROM road_markings WHERE kind = 'centre' AND geom && ${by(-74.300, 40.7135, 50)}`
      expect(rows.every(r => r.color === 'yellow')).toBe(true)
      expect(rows.some(r => r.pattern === 'double')).toBe(false)
      const solid = rows.filter(r => r.pattern === 'solid').map(r => r.off)
      const dashed = rows.filter(r => r.pattern === 'dashed').map(r => r.off)
      expect(solid.length).toBeGreaterThanOrEqual(2)
      expect(dashed.length).toBeGreaterThanOrEqual(2)
      expect(Math.min(...solid)).toBeGreaterThan(Math.max(...dashed))
    })

    test('puts left arrows for both directions down its middle', async () => {
      const arrows = await sql`
        SELECT direction FROM road_glyphs WHERE glyph = 'road-arrow-left'
          AND geom && ST_MakeEnvelope(${-74.300 - 1 / 84300}, 40.712, ${-74.300 + 1 / 84300}, 40.715, 4326)`
      expect(arrows.map(a => a.direction)).toContain(0)
      expect(arrows.map(a => a.direction)).toContain(180)
    })

    const lanes = (x: number) => sql`
      SELECT pattern, (ST_X(ST_Centroid(geom)) - ${x}) * 84300 as off
      FROM road_markings WHERE kind = 'lane' AND geom && ${by(x, 40.713, 20)} ORDER BY off`

    test('draws a solid line beside the dashed one where only the left lane may not change', async () => {
      const rows = await lanes(-74.305)
      expect(rows.map(r => r.pattern)).toEqual(['solid', 'dashed', 'dashed'])
      // Northbound, the left lane is west: its solid line lies west of the dashed one beside it.
      expect(rows[1].off - rows[0].off).toBeCloseTo(0.2, 1)
    })

    test('makes a lane line solid where neither lane may change across it', async () => {
      expect((await lanes(-74.307)).map(r => r.pattern)).toEqual(['solid', 'solid', 'dashed'])
    })

    test('hatches a bike lane\'s buffer', async () => {
      const [{ n, x }] = await sql`
        SELECT sum(ST_NumGeometries(geom))::int as n, avg(ST_X(ST_Centroid(geom))) as x
        FROM road_markings WHERE kind = 'hatch' AND geom && ${by(-74.310, 40.713, 20)}`
      expect(n).toBeGreaterThan(30)
      expect(x).toBeGreaterThan(-74.310)
    })

    test('hatches a painted median on a two-way street in yellow, and ends the centre line at it', async () => {
      const [{ hatch, outline }] = await sql`
        SELECT count(*) FILTER (WHERE kind = 'hatch' AND color = 'yellow')::int as hatch,
               count(*) FILTER (WHERE kind = 'restriction' AND color = 'yellow' AND pattern = 'solid')::int as outline
        FROM road_markings WHERE geom && ${by(-74.315, 40.7133, 40)}`
      expect(hatch).toBeGreaterThan(0)
      expect(outline).toBeGreaterThan(0)
      const [{ inside }] = await sql`
        SELECT COALESCE(sum(ST_Length(ST_Intersection(m.geom, ST_Buffer(a.geom, -0.00001))::geography)), 0) as inside
        FROM road_markings m, geo_places a WHERE a.id = 'W231' AND m.kind = 'centre' AND m.geom && a.geom`
      expect(inside).toBeLessThan(0.5)
    })

    test('paves a gore beside a one-way and fills it with white chevrons pointing at the traffic', async () => {
      expect(await covered(-74.320 + 7 / 84300, 40.7133)).toBe(true)
      const bars = await sql`
        SELECT color, (d).geom as g FROM (SELECT color, ST_Dump(geom) as d FROM road_markings
          WHERE kind = 'hatch' AND geom && ${by(-74.320 + 6.5 / 84300, 40.7133, 10)}) t`
      expect(bars.length).toBeGreaterThan(0)
      expect(bars.every(b => b.color === 'white')).toBe(true)
      // A whole chevron is a V: its middle vertex is its southernmost, toward the northbound traffic.
      const [{ apex }] = await sql`
        SELECT count(*) FILTER (WHERE ST_NPoints(g) = 3 AND ST_Y(ST_PointN(g, 2)) < least(ST_Y(ST_PointN(g, 1)), ST_Y(ST_PointN(g, 3))))::int as apex
        FROM (SELECT (ST_Dump(geom)).geom as g FROM road_markings WHERE kind = 'hatch' AND geom && ${by(-74.320 + 6.5 / 84300, 40.7133, 10)}) t`
      expect(apex).toBeGreaterThan(0)
    })

    test('hatches the gore an exit ramp leaves as it peels off a motorway, out to its nose', async () => {
      const bars = await sql`
        SELECT color, ST_Y(ST_Centroid(geom)) as y FROM road_markings
        WHERE kind = 'hatch' AND NOT bridge AND geom && ST_MakeEnvelope(-74.1802, 40.7131, -74.1796, 40.7145, 4326)`
      expect(bars.length).toBeGreaterThan(0)
      expect(bars.every(b => b.color === 'white')).toBe(true)
      // Not where the two carriageways still share the stem, nor past the nose.
      expect(bars.every(b => b.y > 40.7133 && b.y < 40.7145)).toBe(true)
      // The bridge over it keeps its centre line unbroken across the gore below.
      const [{ over, span }] = await sql`
        WITH gore AS (SELECT ST_Envelope(ST_Collect(geom)) as g FROM road_markings
                      WHERE kind = 'hatch' AND NOT bridge AND geom && ST_MakeEnvelope(-74.1802, 40.7131, -74.1796, 40.7145, 4326))
        SELECT COALESCE((SELECT sum(ST_Length(ST_Intersection(m.geom, gore.g)::geography)) FROM road_markings m
                         WHERE m.kind = 'centre' AND m.bridge AND m.geom && gore.g), 0) as over,
               ST_Length(ST_Intersection(ST_GeomFromText('LINESTRING(-74.1806 40.7136, -74.1792 40.7136)', 4326), gore.g)::geography) as span
        FROM gore`
      expect(span).toBeGreaterThan(1)
      expect(over).toBeGreaterThan(span - 0.5)
    })

    test('reads a traffic_calming=painted_island area as a painted median', async () => {
      const [{ n }] = await sql`
        SELECT count(*)::int as n FROM road_markings WHERE kind = 'hatch' AND color = 'yellow' AND geom && ${by(-74.325, 40.7132, 25)}`
      expect(n).toBeGreaterThan(0)
    })

    test('paints a yield line of triangles, not a stop line, where the minor road gives way', async () => {
      const rows = await sql`
        SELECT kind, ST_NumGeometries(geom) as n FROM road_markings
        WHERE kind IN ('yield', 'stop') AND geom && ${by(-74.330, 40.7134, 15)}`
      expect(rows.map(r => r.kind)).toEqual(['yield'])
      expect(rows[0].n).toBeGreaterThanOrEqual(4)
    })

    test('reads a barred area as a buffer only on the side of the rider\'s traffic', async () => {
      const hatched = async (x: number) => (await sql`
        SELECT count(*)::int as n FROM road_markings WHERE kind = 'hatch' AND geom && ${by(x, 40.713, 8)}`)[0].n > 0
      expect(await hatched(-74.345)).toBe(true)
      expect(await hatched(-74.347)).toBe(true)
      expect(await hatched(-74.349)).toBe(false)
    })

    test('angles parking stalls so a car pulls in forward', async () => {
      const bars = await sql`
        SELECT ST_X(ST_StartPoint(g)) as x0, ST_Y(ST_StartPoint(g)) as y0, ST_X(ST_EndPoint(g)) as x1, ST_Y(ST_EndPoint(g)) as y1
        FROM (SELECT (ST_Dump(geom)).geom as g FROM road_markings WHERE kind = 'parking' AND geom && ${by(-74.340, 40.713, 20)}) t
        WHERE ST_X(ST_Centroid(g)) > -74.340`
      expect(bars.length).toBeGreaterThan(30)
      // Northbound on the right: each stall's traffic end (west) lies south of its kerb end.
      for (const b of bars) expect(b.x0 < b.x1 ? b.y0 < b.y1 : b.y1 < b.y0).toBe(true)
    })

    test('lines a marked parallel parking lane along the traffic side', async () => {
      const [{ longest }] = await sql`
        SELECT max(ST_Length(g::geography)) as longest
        FROM (SELECT (ST_Dump(geom)).geom as g FROM road_markings WHERE kind = 'parking' AND geom && ${by(-74.340, 40.713, 20)}) t
        WHERE ST_X(ST_Centroid(g)) < -74.340`
      expect(longest).toBeGreaterThan(100)
    })

    test('breaks the edge lines of a crossing:markings=dashes crosswalk into dashes', async () => {
      const rows = await sql`
        SELECT style, ST_NumGeometries(geom) as n FROM road_markings WHERE kind = 'crosswalk' AND geom && ${by(-74.325, 40.7145, 6)}`
      expect(rows.map(r => r.style)).toEqual(['dashes'])
      // Two edges of a 7 m road, a 0.6 m dash every 1.2 m.
      expect(rows[0].n).toBeGreaterThanOrEqual(8)
    })

    test('leaves a raised crosswalk its crosswalk, without hump chevrons', async () => {
      const kinds = (await sql`SELECT DISTINCT kind FROM road_markings WHERE geom && ${by(-74.335, 40.7135, 4)}`).map(r => r.kind)
      expect(kinds).toContain('crosswalk')
      expect(kinds).not.toContain('hump')
    })

    test('marks a speed hump with a chevron in each lane, on the carriageway', async () => {
      const rows = await sql`
        SELECT ST_NumGeometries(geom) as n,
               ST_Area(ST_Difference(geom, (SELECT ST_Union(geom) FROM road_surfaces WHERE geom && ${by(-74.335, 40.713, 20)}))::geography) as outside
        FROM road_markings WHERE kind = 'hump' AND geom && ${by(-74.335, 40.713, 5)}`
      expect(rows).toHaveLength(1)
      expect(rows[0].n).toBe(2)
      expect(rows[0].outside).toBeLessThan(0.01)
    })
  })

  describe('a car-free drive', () => {
    // Metres of road surface across a line east-west through y.
    const across = async (x: number, y: number) => (await sql`
      SELECT ST_Length(ST_Intersection(ST_Union(geom), ST_SetSRID(ST_MakeLine(ST_MakePoint(${x - 20 / 84300}, ${y}), ST_MakePoint(${x + 20 / 84300}, ${y})), 4326))::geography) as m
      FROM road_surfaces WHERE kind IS NULL AND geom && ST_MakeEnvelope(${x - 20 / 84300}, ${y - 0.0001}, ${x + 20 / 84300}, ${y + 0.0001}, 4326)`)[0].m ?? 0
    const marks = (x: number, y0: number, y1: number) => sql`
      SELECT kind, pattern, color, (ST_X(ST_Centroid(geom)) - ${x}) * 84300 as off
      FROM road_markings WHERE ST_Intersects(geom, ST_MakeEnvelope(${x - 8 / 84300}, ${y0}, ${x + 8 / 84300}, ${y1}, 4326))`

    test('is paved at its tagged width', async () => {
      expect(await across(-74.360, 40.7125)).toBeCloseTo(10, 0)
    })

    test('sets the bike lane off with a line on its right, unpainted and unbuffered', async () => {
      const rows = await marks(-74.360, 40.7121, 40.7124)
      expect(rows.map(r => `${r.kind} ${r.pattern}`)).toEqual(['bike solid'])
      expect(rows[0].off).toBeCloseTo(5 - 1.8, 0)
    })

    test('puts a walker on the left and a bike on the right, both heading along it', async () => {
      const rows = await sql`
        SELECT glyph, direction, (ST_X(geom) + 74.360) * 84300 as off FROM road_glyphs
        WHERE geom && ST_MakeEnvelope(-74.3601, 40.712, -74.3599, 40.714, 4326) AND glyph IN ('road-walk', 'road-bike')`
      const walk = rows.filter(r => r.glyph === 'road-walk')
      const bike = rows.filter(r => r.glyph === 'road-bike')
      expect(walk.length).toBeGreaterThan(0)
      expect(bike.length).toBeGreaterThan(0)
      expect(walk.every(r => r.off < 0 && r.direction === 0)).toBe(true)
      expect(bike.every(r => r.off > 3.2 && r.direction === 0)).toBe(true)
    })

    test('breaks its line where a street crosses, and leaves the street\'s lines whole', async () => {
      expect(await marks(-74.360, 40.713 - 3 / 111050, 40.713 + 3 / 111050)
        .then(rows => rows.filter(r => r.kind === 'bike'))).toHaveLength(0)
      const [{ hit }] = await sql`
        SELECT EXISTS (SELECT 1 FROM road_markings WHERE kind = 'centre'
          AND ST_Intersects(geom, ST_MakeLine(ST_SetSRID(ST_MakePoint(-74.360, 40.71295), 4326), ST_SetSRID(ST_MakePoint(-74.360, 40.71305), 4326)))) as hit`
      expect(hit).toBe(true)
    })

    test('breaks the bike line of a drive with no lanes mapped where a street crosses', async () => {
      expect(await marks(-74.375, 40.7121, 40.7124).then(rows => rows.filter(r => r.kind === 'bike'))).toHaveLength(1)
      expect(await marks(-74.375, 40.713 - 3 / 111050, 40.713 + 3 / 111050)
        .then(rows => rows.filter(r => r.kind === 'bike'))).toHaveLength(0)
    })

    test('paves a pedestrian street with no width as a street with its bike lane', async () => {
      expect(await across(-74.375, 40.7125)).toBeCloseTo(7.8, 0)
    })

    const glyphs = (x: number) => sql`
      SELECT glyph, direction, (ST_X(geom) - ${x}) * 84300 as off FROM road_glyphs
      WHERE geom && ST_MakeEnvelope(${x - 10 / 84300}, 40.712, ${x + 10 / 84300}, 40.714, 4326)`

    test('puts no walkers on a street, whatever its foot tag', async () => {
      expect((await glyphs(-74.377)).filter(r => r.glyph === 'road-walk')).toHaveLength(0)
    })

    test('puts a bike symbol each way on a two-way lane, each in the half its riders keep to', async () => {
      const rows = (await glyphs(-74.540)).filter(r => r.glyph === 'road-bike')
      const north = rows.filter(r => r.direction === 0)
      const south = rows.filter(r => r.direction === 180)
      expect(north.length).toBeGreaterThan(0)
      expect(south.length).toBe(north.length)
      // The lane is on the street's west side; northbound riders keep to its east half.
      expect(Math.min(...north.map(r => r.off))).toBeGreaterThan(Math.max(...south.map(r => r.off)))
      expect(rows.every(r => r.off < 0)).toBe(true)
    })

    test('turns a lane tagged to run against its way', async () => {
      const rows = (await glyphs(-74.545)).filter(r => r.glyph === 'road-bike')
      expect(rows.length).toBeGreaterThan(0)
      expect(rows.every(r => r.direction === 180 && r.off > 0)).toBe(true)
    })

    test('puts one bike symbol down the middle of a two-way bikeway one lane wide', async () => {
      const rows = (await glyphs(-74.379)).filter(r => r.glyph === 'road-bike')
      expect(rows.length).toBeGreaterThan(0)
      expect(rows.every(r => Math.abs(r.off) < 0.1)).toBe(true)
      expect(new Set(rows.map(r => r.direction)).size).toBe(1)
    })

    test('is no junction where it ends on a street: the street\'s lines run on and nothing stops', async () => {
      const [{ hit }] = await sql`
        SELECT EXISTS (SELECT 1 FROM road_markings WHERE kind = 'centre'
          AND ST_Intersects(geom, ST_MakeLine(ST_SetSRID(ST_MakePoint(-74.381, 40.71345), 4326), ST_SetSRID(ST_MakePoint(-74.381, 40.71355), 4326)))) as hit`
      expect(hit).toBe(true)
      expect(await sql`SELECT 1 FROM road_markings WHERE kind = 'stop' AND geom && ST_MakeEnvelope(-74.3812, 40.7130, -74.3808, 40.7137, 4326)`).toHaveLength(0)
    })

    test('gives a greenway one solid yellow centre line where passing is barred', async () => {
      const rows = await marks(-74.365, 40.7125, 40.7135)
      expect(rows.map(r => `${r.kind} ${r.pattern} ${r.color}`)).toEqual(['centre solid yellow'])
      expect(await across(-74.365, 40.713)).toBeCloseTo(3, 0)
    })

    test('paves a wide bikeway without paint, and leaves footways, gravel and sidewalks to the basemap', async () => {
      expect(await across(-74.367, 40.713)).toBeCloseTo(5, 0)
      expect(await marks(-74.367, 40.7125, 40.7135)).toHaveLength(0)
      for (const x of [-74.369, -74.371, -74.373]) expect(await across(x, 40.713)).toBe(0)
    })
  })

  describe('rebuilding one box', () => {
    const BOX = (sql: postgres.Sql) => sql`ST_MakeEnvelope(-74.0003, 40.7095, -73.9985, 40.7105, 4326)`
    const footprint = async () => (await sql`
      SELECT ST_Area(ST_Union(geom)::geography) as union_m2, sum(ST_Area(geom::geography)) as sum_m2 FROM road_surfaces`)[0]
    let before: any

    beforeAll(async () => {
      before = await footprint()
      // As on a database last built before islands.
      await sql`ALTER TABLE road_surfaces DROP COLUMN kind`
      await sql`TRUNCATE _rm_scope`
      await sql`INSERT INTO _rm_scope VALUES (${BOX(sql)})`
      await sql.unsafe(readFileSync(join(import.meta.dir, 'generate-road-markings.sql'), 'utf8'))
    }, 60_000)

    test('leaves the road surface whole, with nothing doubled at the box edge', async () => {
      const after = await footprint()
      expect(Math.abs(after.union_m2 - before.union_m2) / before.union_m2).toBeLessThan(0.01)
      expect(Math.abs(after.sum_m2 - after.union_m2) / after.union_m2).toBeLessThan(0.01)
    })

    test('gives live tables built before islands their column', async () => {
      const [{ ok }] = await sql`SELECT to_regclass('road_surfaces') IS NOT NULL AND EXISTS (
        SELECT 1 FROM pg_attribute WHERE attrelid = 'road_surfaces'::regclass AND attname = 'kind') as ok`
      expect(ok).toBe(true)
    })

    test('keeps the paint inside and outside the box', async () => {
      const [{ inside, outside }] = await sql`
        SELECT count(*) FILTER (WHERE ST_CoveredBy(geom, ${BOX(sql)}))::int as inside,
               count(*) FILTER (WHERE NOT ST_Intersects(geom, ${BOX(sql)}))::int as outside
        FROM road_markings`
      expect(inside).toBeGreaterThan(0)
      expect(outside).toBeGreaterThan(0)
    })
  })

  describe('a diff upstream of a cell boundary', () => {
    let queued = 0
    beforeAll(async () => {
      await sql`UPDATE geo_places SET tags = tags || '{"lanes": "1"}' WHERE id = 'W50'`
      await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
        CREATE TABLE osm_replay.old_places AS
          SELECT id, 'W'::char(1) as osm_type, osm_id, NULL::text as name, '{highway/residential}'::text[] as categories, geom, geom_type, NULL::int as admin_level
          FROM geo_places WHERE id = 'W50';
        CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id = 'W50';`)
      await sql.unsafe(readFileSync(join(import.meta.dir, 'detail-queue-table.sql'), 'utf8'))
      await sql`DELETE FROM detail_dirty`
      await sql.unsafe(readFileSync(join(import.meta.dir, 'queue-road-markings.sql'), 'utf8'))
      queued = (await sql`SELECT count(*)::int as n FROM detail_dirty`)[0].n
      const out = await sql.unsafe(readFileSync(join(import.meta.dir, 'road-markings-dirty-cells.sql'), 'utf8')
        .replaceAll(':max_cells', '100').replaceAll(':max_attempts', '3').replaceAll(':cell', '0.02'))
      const rows = (Array.isArray(out.at(-1)) ? out.at(-1) : out) as { kind: string; a: string; b: string }[]
      for (const c of rows.filter(r => r.kind === 'cell')) {
        const [cx, cy] = [Number(c.a), Number(c.b)]
        await sql`TRUNCATE _rm_scope`
        await sql`INSERT INTO _rm_scope VALUES (ST_MakeEnvelope(${cx * 0.02}, ${cy * 0.02}, ${(cx + 1) * 0.02}, ${(cy + 1) * 0.02}, 4326))`
        await sql.unsafe(readFileSync(join(import.meta.dir, 'generate-road-markings.sql'), 'utf8'))
      }
    }, 180_000)

    afterAll(async () => {
      await sql`DELETE FROM detail_dirty`
    })

    test('queues the way, its old outline, and the ways carrying on from it', async () => {
      expect(queued).toBe(4)
    })

    test('rebuilds the ways downstream as well, on both sides of the boundary', async () => {
      // One lane before, not two: the next way's long taper is still 2.6 m
      // either side at the boundary, and both cells draw it so.
      for (const y of [40.71995, 40.72005]) {
        for (const m of [-2.3, 2.3]) expect(await covered(east(-74.050, m), y)).toBe(true)
        for (const m of [-3, 3]) expect(await covered(east(-74.050, m), y)).toBe(false)
      }
      for (const m of [-4.2, 4.2]) expect(await covered(east(-74.050, m), 40.7212)).toBe(true)
    })
  })

  describe('two neighbouring cells', () => {
    const cell = (y0: number, y1: number) => sql`ST_MakeEnvelope(-74.03, ${y0}, -74.01, ${y1}, 4326)`
    const median = () => sql`
      SELECT ST_Length(ST_Union(geom)::geography) as union_m, sum(ST_Length(geom::geography)) as sum_m
      FROM road_markings WHERE kind = 'hatch' AND geom && ST_MakeEnvelope(-74.0227, 40.7174, -74.0223, 40.7186, 4326)`
    let medianBefore: any
    // Bars along the long bike lane and parking near the boundary.
    const bars = () => sql`
      SELECT ST_AsText(ST_SnapToGrid(ST_Union(geom), 0.0000001)) as g, ST_Length(ST_Union(geom)::geography) as m
      FROM road_markings WHERE kind IN ('hatch', 'parking') AND geom && ST_MakeEnvelope(-74.0180, 40.7176, -74.0170, 40.7184, 4326)`
    let barsBefore: any
    const RAMP_BOX = (sql: postgres.Sql) => sql`ST_MakeEnvelope(${east(RAMP_X, -12)}, 40.7170, ${east(RAMP_X, 12)}, 40.7192, 4326)`
    let rampRef: { l: number; r: number }[] = []
    const blockProfile = async () => {
      const out: { l: number; r: number }[] = []
      for (let m = 12; m <= 128; m += 4) out.push(await kerbsAt(-74.028, north(40.7170, m)))
      return out
    }
    let blockRef: { l: number; r: number }[] = []
    const centreRef: number[][] = []
    beforeAll(async () => {
      blockRef = await blockProfile()
      for (let m = -60; m <= 40; m += 4) centreRef.push(await centreAt(-74.012, north(40.7178, m)))
      ;[medianBefore] = await median()
      ;[barsBefore] = await bars()
      // The ramp as the full build drew it.
      rampRef = await rampProfile()
      await sql`CREATE TABLE ramp_paint_ref AS SELECT geom FROM road_markings WHERE kind = 'lane' AND geom && ${RAMP_BOX(sql)}`
      for (const [y0, y1] of [[40.70, 40.718], [40.718, 40.73]]) {
        await sql`TRUNCATE _rm_scope`
        await sql`INSERT INTO _rm_scope VALUES (${cell(y0, y1)})`
        await sql.unsafe(readFileSync(join(import.meta.dir, 'generate-road-markings.sql'), 'utf8'))
      }
    }, 120_000)

    test('place a way the same on both sides of the boundary, far from where it widened', async () => {
      for (const y of [40.7179, 40.7181, 40.720]) {
        expect(await covered(east(-74.020, -4.2), y)).toBe(true)
        expect(await covered(east(-74.020, -4.8), y)).toBe(false)
        expect(await covered(east(-74.020, 4.2), y)).toBe(true)
      }
    })

    test('flare a ramp across their boundary as one build does', async () => {
      const after = await rampProfile()
      for (const [i, k] of after.entries()) {
        expect(Math.abs(k.l - rampRef[i].l)).toBeLessThan(0.05)
        expect(Math.abs(k.r - rampRef[i].r)).toBeLessThan(0.05)
      }
      const [{ moved, n, ref }] = await sql`
        SELECT ST_HausdorffDistance(ST_Union(m.geom), (SELECT ST_Union(geom) FROM ramp_paint_ref)) * 111050 as moved,
               sum(ST_NumGeometries(m.geom))::int as n, (SELECT sum(ST_NumGeometries(geom))::int FROM ramp_paint_ref) as ref
        FROM road_markings m WHERE m.kind = 'lane' AND m.geom && ${RAMP_BOX(sql)}`
      expect(Number(moved)).toBeLessThan(0.05)
      // A dash on the boundary is cut in two there, and nowhere else.
      expect(n - ref).toBeGreaterThanOrEqual(0)
      expect(n - ref).toBeLessThanOrEqual(4)
    })

    test('hold a street\'s kerbs down a block across their boundary as one build does', async () => {
      const after = await blockProfile()
      for (const [i, k] of after.entries()) {
        expect(Math.abs(k.l - blockRef[i].l)).toBeLessThan(0.05)
        expect(Math.abs(k.r - blockRef[i].r)).toBeLessThan(0.05)
      }
      expect(Math.max(...blockRef.map(k => k.r)) - Math.min(...blockRef.map(k => k.r))).toBeLessThan(0.1)
    })

    test('build a turning circle on their boundary whole, once', async () => {
      for (const [dx, dy] of [[10.5, 0], [-10.5, 0], [0, 10.5], [0, -5]]) {
        expect(await covered(east(-74.026, dx), north(40.718, dy))).toBe(true)
      }
      const [{ union_m2, sum_m2 }] = await sql`
        SELECT ST_Area(ST_Union(geom)::geography) as union_m2, sum(ST_Area(geom::geography)) as sum_m2
        FROM road_surfaces WHERE geom && ST_MakeEnvelope(-74.0265, 40.7175, -74.0255, 40.7185, 4326)`
      expect(Math.abs(sum_m2 - union_m2) / union_m2).toBeLessThan(0.01)
      const [{ sharpest }] = await kerbTurns(-74.026, 40.718, 25)
      expect(sharpest).toBeLessThan(12)
    })

    test('hatch a painted area across their boundary as one build would', async () => {
      const [after] = await median()
      expect(medianBefore.union_m).toBeGreaterThan(20)
      expect(Math.abs(after.union_m - medianBefore.union_m)).toBeLessThan(0.05)
      expect(Math.abs(after.sum_m - after.union_m)).toBeLessThan(0.05)
    })

    test('space a long way\'s hatching and stalls as one build would, whatever each box cuts', async () => {
      const [after] = await bars()
      expect(barsBefore.m).toBeGreaterThan(20)
      expect(Math.abs(after.m - barsBefore.m)).toBeLessThan(0.05)
      const [{ moved }] = await sql`SELECT ST_HausdorffDistance(${after.g}::geometry, ${barsBefore.g}::geometry) * 84300 as moved`
      expect(moved).toBeLessThan(0.05)
    })

    test('ease a centre line into a way drawn tail to tail across their boundary as one build does', async () => {
      const after: number[][] = []
      for (let m = -60; m <= 40; m += 4) after.push(await centreAt(-74.012, north(40.7178, m)))
      for (const [i, a] of after.entries()) {
        expect(a.length).toBe(centreRef[i].length)
        for (const [k, o] of a.entries()) expect(Math.abs(o - centreRef[i][k])).toBeLessThan(0.05)
      }
      await centreRunsOn(-74.012, north(40.7178, -60), north(40.7178, 40))
    })

    test('meet without a gap or an overlap', async () => {
      const [{ union_m2, sum_m2 }] = await sql`
        SELECT ST_Area(ST_Union(geom)::geography) as union_m2, sum(ST_Area(geom::geography)) as sum_m2
        FROM road_surfaces WHERE geom && ST_MakeEnvelope(-74.021, 40.717, -74.019, 40.719, 4326)`
      expect(Math.abs(sum_m2 - union_m2) / union_m2).toBeLessThan(0.01)
      expect(union_m2).toBeGreaterThan(9 * 200)
    })
  })

  describe('queueing a replication diff', () => {
    const plan = async (maxCells: number) =>
      sql.unsafe(readFileSync(join(import.meta.dir, 'road-markings-dirty-cells.sql'), 'utf8')
        .replaceAll(':max_cells', String(maxCells)).replaceAll(':max_attempts', '3').replaceAll(':cell', '0.02'))
    const rows = (result: any) => (Array.isArray(result.at(-1)) ? result.at(-1) : result) as { kind: string; a: string; b: string }[]

    beforeAll(async () => {
      await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
        CREATE TABLE osm_replay.old_places AS
          SELECT id, 'W'::char(1) as osm_type, osm_id, NULL::text as name, NULL::text[] as categories, ST_Translate(geom, 0.05, 0) as geom, geom_type, NULL::int as admin_level
          FROM geo_places WHERE id = 'W5';
        -- A crossing deleted where its crosswalk is painted, a sidewalk away
        -- from any, and a building: only the first matters to road markings.
        INSERT INTO osm_replay.old_places (id, osm_type, osm_id, categories, geom, geom_type) VALUES
          ('W98', 'W', 98, '{highway/footway}', ST_GeomFromText('LINESTRING(-74.0006 40.70985, -74.0004 40.71015)', 4326), 'line'),
          ('W99', 'W', 99, '{highway/footway}', ST_GeomFromText('LINESTRING(-74.0035 40.7125, -74.0035 40.7135)', 4326), 'line'),
          ('W97', 'W', 97, '{building/house}', ST_GeomFromText('POLYGON((-74.0005 40.7101, -74.0004 40.7101, -74.0004 40.7102, -74.0005 40.7101))', 4326), 'area');
        CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id IN ('W5', 'N8');`)
      await sql.unsafe(readFileSync(join(import.meta.dir, 'detail-queue-table.sql'), 'utf8'))
      await sql.unsafe(readFileSync(join(import.meta.dir, 'queue-road-markings.sql'), 'utf8'))
    })

    test('queues the old and new outlines of what road markings are drawn from, and nothing else', async () => {
      // W5 old and new, the signal N8, and the crossing W98; then the ways
      // meeting W5's end (W1, W2, W6) and those meeting theirs (W3, W4, W7).
      const [{ n }] = await sql`SELECT count(*)::int as n FROM detail_dirty WHERE layer = 'road_markings'`
      expect(n).toBe(10)
    })

    test('drops what lies where nothing was built, and plans the cells of the rest', async () => {
      const out = rows(await plan(100))
      const dropped = out.find(r => r.kind === 'dropped')!
      // The old outline lies 0.05° east, where nothing was built.
      expect(dropped.a).toBe('1')
      expect(out.find(r => r.kind === 'entries')!.a.split(',')).toHaveLength(9)
      const cells = out.filter(r => r.kind === 'cell')
      expect(cells.length).toBeGreaterThan(0)
      for (const c of cells) expect(Number(c.a) * 0.02).toBeLessThan(-73.98)
      const [{ n }] = await sql`SELECT count(*)::int as n FROM detail_dirty WHERE layer = 'road_markings'`
      expect(n).toBe(9)
    })

    test('always takes the oldest entry, however many cells it spans', async () => {
      const entries = rows(await plan(1)).find(r => r.kind === 'entries')!.a.split(',')
      const [{ oldest }] = await sql`SELECT min(id)::text as oldest FROM detail_dirty WHERE layer = 'road_markings'`
      expect(entries).toContain(oldest)
    })

    test('takes a failed entry last', async () => {
      const [{ oldest }] = await sql`SELECT min(id)::text as oldest FROM detail_dirty WHERE layer = 'road_markings'`
      await sql`UPDATE detail_dirty SET attempts = 1 WHERE id = ${oldest}`
      const [{ next }] = await sql`SELECT min(id)::text as next FROM detail_dirty WHERE layer = 'road_markings' AND attempts = 0`
      const entries = rows(await plan(1)).find(r => r.kind === 'entries')!.a.split(',')
      expect(entries).toContain(next)
      await sql`UPDATE detail_dirty SET attempts = 3 WHERE id = ${oldest}`
      expect(rows(await plan(100)).find(r => r.kind === 'dropped')!.b).toBe('1')
    })
  })

  describe('a turning circle moved', () => {
    beforeAll(async () => {
      await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
        CREATE TABLE osm_replay.old_places AS
          SELECT id, 'N'::char(1) as osm_type, osm_id, NULL::text as name, '{highway/turning_circle}'::text[] as categories,
                 ST_Translate(geom, 0.004, 0) as geom, geom_type, NULL::int as admin_level
          FROM geo_places WHERE id = 'N80';
        CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id = 'N80';`)
      await sql`DELETE FROM detail_dirty`
      await sql.unsafe(readFileSync(join(import.meta.dir, 'queue-road-markings.sql'), 'utf8'))
    })

    afterAll(async () => {
      await sql`DELETE FROM detail_dirty`
    })

    test('queues where it was and where it is', async () => {
      const [{ was, is }] = await sql`
        SELECT count(*) FILTER (WHERE ST_Intersects(box, ST_SetSRID(ST_MakePoint(-74.116, 40.713), 4326)))::int as was,
               count(*) FILTER (WHERE ST_Intersects(box, ST_SetSRID(ST_MakePoint(-74.120, 40.713), 4326)))::int as is
        FROM detail_dirty WHERE layer = 'road_markings'`
      expect(was).toBe(1)
      expect(is).toBe(1)
    })
  })

  describe('a painted area deleted, and one added', () => {
    beforeAll(async () => {
      await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
        CREATE TABLE osm_replay.old_places AS
          SELECT id, 'W'::char(1) as osm_type, osm_id, NULL::text as name, '{}'::text[] as categories, geom, geom_type, NULL::int as admin_level
          FROM geo_places WHERE id = 'W231';
        -- An untagged area nowhere near paint.
        INSERT INTO osm_replay.old_places (id, osm_type, osm_id, categories, geom, geom_type) VALUES
          ('W96', 'W', 96, '{}', ST_GeomFromText('POLYGON((-74.36 40.712, -74.3599 40.712, -74.3599 40.7121, -74.36 40.712))', 4326), 'area');
        CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id = 'W251';`)
      await sql`DELETE FROM detail_dirty`
      await sql.unsafe(readFileSync(join(import.meta.dir, 'queue-road-markings.sql'), 'utf8'))
    })

    afterAll(async () => {
      await sql`DELETE FROM detail_dirty`
    })

    test('queues where each lies', async () => {
      const at = async (x: number, y: number) => (await sql`
        SELECT count(*)::int as n FROM detail_dirty WHERE layer = 'road_markings' AND ST_Intersects(box, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326))`)[0].n
      expect(await at(-74.315, 40.7133)).toBe(1)
      expect(await at(-74.325, 40.7132)).toBe(1)
      expect(await at(-74.36, 40.712)).toBe(0)
    })
  })

  describe('a sidewalk moved, and footways deleted', () => {
    beforeAll(async () => {
      await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
        CREATE TABLE osm_replay.old_places AS
          SELECT id, 'W'::char(1) as osm_type, osm_id, NULL::text as name, '{highway/footway}'::text[] as categories,
                 ST_Translate(geom, 0.00004, 0) as geom, geom_type, NULL::int as admin_level
          FROM geo_places WHERE id = 'W401';
        -- Deleted: one beside a paved street, one nowhere near a street.
        INSERT INTO osm_replay.old_places (id, osm_type, osm_id, categories, geom, geom_type) VALUES
          ('W497', 'W', 497, '{highway/footway}', ST_GeomFromText('LINESTRING(-74.40310 40.712, -74.40310 40.714)', 4326), 'line'),
          ('W498', 'W', 498, '{highway/footway}', ST_GeomFromText('LINESTRING(-74.39 40.712, -74.39 40.714)', 4326), 'line');
        CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id = 'W401';`)
      await sql`DELETE FROM detail_dirty`
      await sql.unsafe(readFileSync(join(import.meta.dir, 'queue-road-markings.sql'), 'utf8'))
    })

    afterAll(async () => {
      await sql`DELETE FROM detail_dirty`
    })

    test('queues the streets beside them', async () => {
      const at = async (x: number, y: number) => (await sql`
        SELECT count(*)::int as n FROM detail_dirty WHERE layer = 'road_markings' AND ST_Intersects(box, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326))`)[0].n
      expect(await at(-74.400, 40.7139)).toBeGreaterThan(0)
      expect(await at(-74.403, 40.7139)).toBeGreaterThan(0)
      expect(await at(-74.39, 40.713)).toBe(0)
    })
  })

  describe('a level crossing retagged, and its track moved', () => {
    beforeAll(async () => {
      await sql.unsafe(`DROP SCHEMA IF EXISTS osm_replay CASCADE; CREATE SCHEMA osm_replay;
        CREATE TABLE osm_replay.old_places AS
          SELECT id, 'W'::char(1) as osm_type, osm_id, NULL::text as name, ARRAY['railway/rail'] as categories, geom, geom_type, NULL::int as admin_level
          FROM geo_places WHERE id = 'W1351';
        -- Track far from any crossing gear.
        INSERT INTO osm_replay.old_places (id, osm_type, osm_id, categories, geom, geom_type) VALUES
          ('W1097', 'W', 1097, ARRAY['railway/rail'], ST_GeomFromText('LINESTRING(-74.86 40.712, -74.8599 40.7121)', 4326), 'line');
        CREATE TABLE osm_replay.changed AS SELECT id FROM geo_places WHERE id = 'N1362';`)
      await sql`DELETE FROM detail_dirty`
      await sql.unsafe(readFileSync(join(import.meta.dir, 'queue-road-markings.sql'), 'utf8'))
    })

    afterAll(async () => {
      await sql`DELETE FROM detail_dirty`
    })

    test('queues the crossing and the track by its gear, not track elsewhere', async () => {
      const at = async (x: number, y: number) => (await sql`
        SELECT count(*)::int as n FROM detail_dirty WHERE layer = 'road_markings' AND ST_Intersects(box, ST_SetSRID(ST_MakePoint(${x}, ${y}), 4326))`)[0].n
      expect(await at(-74.920, 40.713)).toBe(1)
      expect(await at(-74.910, 40.713)).toBe(1)
      expect(await at(-74.86, 40.712)).toBe(0)
    })
  })

  describe('a first scoped build', () => {
    const BOX = 'ST_MakeEnvelope(-74.0003, 40.7095, -73.9985, 40.7105, 4326)'

    beforeAll(async () => {
      await sql.unsafe(`DROP TABLE road_surfaces, road_markings, road_glyphs;
        TRUNCATE _rm_scope; INSERT INTO _rm_scope VALUES (${BOX});`)
      await sql.unsafe(readFileSync(join(import.meta.dir, 'generate-road-markings.sql'), 'utf8'))
    }, 60_000)

    test('creates the live tables and fills only the box', async () => {
      const [{ inside, outside }] = await sql.unsafe(`
        SELECT count(*) FILTER (WHERE ST_CoveredBy(geom, ${BOX}))::int as inside,
               count(*) FILTER (WHERE NOT ST_CoveredBy(geom, ${BOX}))::int as outside
        FROM road_surfaces`)
      expect(inside).toBeGreaterThan(0)
      expect(outside).toBe(0)
      const [{ n }] = await sql`SELECT count(*)::int as n FROM road_markings`
      expect(n).toBeGreaterThan(0)
    })
  })
})
