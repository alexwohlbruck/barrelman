/**
 * Builds the stored tile layers over synthetic features in a throwaway schema
 * and checks each table against the view that defines it.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/stored-layers.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'stored_layers_test'

// Each layer, and what served it before it was stored.
const LAYERS: Record<string, 'VIEW' | 'MATERIALIZED VIEW'> = {
  buildings_3d: 'MATERIALIZED VIEW',
  coaster_tracks: 'VIEW',
  parking_areas: 'VIEW',
  street_trees: 'VIEW',
  tree_rows: 'VIEW',
  woods: 'VIEW',
  object_lines: 'VIEW',
  stairs: 'VIEW',
  object_areas: 'VIEW',
  golf_features: 'VIEW',
  ski_features: 'VIEW',
  sport_tracks: 'VIEW',
  street_furniture: 'MATERIALIZED VIEW',
  airfields: 'VIEW',
  play_seating: 'VIEW',
  wind_turbines: 'VIEW',
  street_objects: 'VIEW',
  tall_structures: 'VIEW',
  substations: 'VIEW',
  raceways: 'VIEW',
}

type Tags = Record<string, string>
type Feature = { type: 'N' | 'W' | 'R'; wkt: string; tags: Tags; name?: string }

const point = (x: number, y: number, tags: Tags): Feature => ({ type: 'N', wkt: `POINT(${x} ${y})`, tags })
const line = (x: number, y: number, tags: Tags, name?: string): Feature =>
  ({ type: 'W', wkt: `LINESTRING(${x} ${y}, ${x + 0.001} ${y + 0.0005}, ${x + 0.002} ${y})`, tags, name })
const path = (points: string, tags: Tags): Feature => ({ type: 'W', wkt: `LINESTRING(${points})`, tags })
const area = (x: number, y: number, size: number, tags: Tags, type: 'W' | 'R' = 'W', name?: string): Feature =>
  ({ type, wkt: `POLYGON((${x} ${y}, ${x + size} ${y}, ${x + size} ${y + size}, ${x} ${y + size}, ${x} ${y}))`, tags, name })
const ring = (x: number, y: number, size: number, tags: Tags): Feature => {
  const [a, b] = [size / 4, (3 * size) / 4]
  return { type: 'R', tags, wkt: `POLYGON((${x} ${y}, ${x + size} ${y}, ${x + size} ${y + size}, ${x} ${y + size}, ${x} ${y}),
    (${x + a} ${y + a}, ${x + a} ${y + b}, ${x + b} ${y + b}, ${x + b} ${y + a}, ${x + a} ${y + a}))` }
}

// Scattered, so that insertion order is not already spatial order.
const features: Feature[] = [
  line(-73.98, 40.57, { roller_coaster: 'track', layer: '1', colour: 'red' }, 'Cyclone'),
  area(2.35, 48.85, 0.002, { roller_coaster: 'track', color: 'blue', layer: '1;2' }),
  line(139.7, 35.6, { railway: 'roller_coaster', layer: ' -1 ' }),
  point(-73.98, 40.57, { roller_coaster: 'track' }),
  line(-118.6, 34.42, { roller_coaster: 'support' }),

  area(-74.0, 40.7, 0.001, { building: 'office', height: '40 m', 'roof:colour': 'grey' }),
  area(-74.0, 40.7, 0.001, { 'building:part': 'yes', 'building:levels': '3', 'building:colour': '#aa8866' }),
  area(-74.0, 40.7, 0.0004, { 'building:part': 'yes', height: '40' }),
  area(13.4, 52.5, 0.0005, { building: 'yes' }),
  area(151.2, -33.9, 0.0005, { building: 'yes', location: 'underground' }),
  area(-0.1, 51.5, 0.0005, { building: 'bridge', 'bridge:support': 'pier', height: '8' }),

  area(-80.84, 35.22, 0.001, { amenity: 'parking', parking: 'multi-storey' }),
  area(8.54, 47.37, 0.001, { amenity: 'parking' }),
  point(8.54, 47.37, { amenity: 'parking' }),

  point(-122.4, 37.77, { natural: 'tree', leaf_type: 'broadleaved', genus: 'Platanus', height: '12 m', denotation: 'avenue' }),
  point(4.9, 52.37, { natural: 'tree' }),
  point(-46.6, -23.5, { natural: 'tree', species: 'Tipuana tipu', circumference: '1.4' }),
  line(4.9, 52.37, { natural: 'tree_row', taxon: 'Tilia', est_height: '9' }),
  line(-122.4, 37.77, { natural: 'tree_row' }),

  area(-123.1, 49.3, 0.01, { natural: 'wood', leaf_type: 'needleleaved' }),
  area(10.7, 59.9, 0.01, { landuse: 'forest', wood: 'deciduous', species: 'Quercus robur' }, 'R'),
  area(24.9, 60.2, 0.01, { natural: 'wood', leaf_type: 'unknown', taxon: 'Betula pendula' }),
  area(-3.2, 55.9, 0.01, { natural: 'wood' }),

  line(-80.84, 35.22, { barrier: 'fence', height: '1.8 m' }),
  area(2.29, 48.86, 0.0005, { barrier: 'hedge', height: 'tall' }),
  line(-80.83, 35.21, { highway: 'steps', step_count: '24', width: '2.5 m', 'handrail:left': 'yes' }),
  line(-73.96, 40.78, { highway: 'steps', step_count: 'many', width: "8'", 'ramp:stroller': 'yes', ramp: 'yes', conveying: 'no' }),
  area(-77.05, 38.889, 0.0005, { highway: 'steps', area: 'yes', layer: '1' }),
  area(-77.04, 38.889, 0.0005, { 'area:highway': 'steps' }),
  line(-73.98, 40.75, { highway: 'steps', tunnel: 'yes' }),
  line(-73.97, 40.75, { highway: 'steps', indoor: 'yes' }),
  line(-95.4, 29.7, { power: 'line', line: 'busbar' }),
  line(-95.5, 29.8, { power: 'minor_line' }),
  area(-95.6, 29.9, 0.001, { power: 'line' }),
  line(6.14, 46.2, { railway: 'tram', electrified: 'contact_line', line: 'main' }),
  line(6.15, 46.21, { railway: 'subway', electrified: 'contact_line', tunnel: 'yes' }),
  line(6.16, 46.22, { railway: 'rail', electrified: 'rail' }),

  line(-73.9, 40.71, { barrier: 'fence', fence_type: 'chain_link', height: "6'6\"", color: 'black', railway: 'rail', electrified: 'contact_line' }),
  line(-73.91, 40.71, { barrier: 'fence', fence_type: 'railing', height: '4 ft', layer: '1', colour: 'black' }),
  area(-73.92, 40.71, 0.0002, { barrier: 'wall', wall: 'dry_stone', material: 'stone', area: 'yes', width: '0.6 m', min_height: '3' }),
  line(-73.93, 40.71, { barrier: 'kerb', kerb: 'raised', height: '0.15' }),
  line(-73.94, 40.71, { barrier: 'jersey_barrier', railway: 'rail' }),
  point(-73.91, 40.71, { barrier: 'gate', railway: 'crossing' }),
  point(-73.91, 40.71, { barrier: 'bollard' }),
  line(-73.95, 40.71, { highway: 'steps', 'handrail:left': 'yes' }),
  line(-73.96, 40.71, { highway: 'steps', handrail: 'no' }),

  area(-115.1, 36.1, 0.002, { power: 'generator', 'generator:source': 'solar' }),
  area(-115.2, 36.2, 0.002, { power: 'generator', 'generator:source': 'solar', location: 'roof' }),
  area(-115.3, 36.3, 0.002, { power: 'plant', 'plant:source': 'solar', 'generator:place': 'roof' }),
  area(-115.4, 36.4, 0.002, { power: 'plant', 'plant:source': 'solar' }),
  area(-0.15, 51.51, 0.0002, { landuse: 'flowerbed' }),
  area(-111.9, 33.4, 0.003, { natural: 'scrub' }),
  area(-0.16, 51.52, 0.0002, { natural: 'shrubbery', 'shrubbery:shape': 'box' }),
  point(-0.17, 51.53, { natural: 'shrub' }),
  area(-0.18, 51.54, 0.0002, { natural: 'shrub' }),

  area(-81.0, 35.0, 0.001, { golf: 'green' }),
  area(-81.01, 35.0, 0.001, { golf: 'heavy_rough' }),
  area(-81.02, 35.0, 0.001, { golf: 'clubhouse' }),
  line(-81.0, 35.01, { golf: 'hole', ref: '3', par: '4' }),
  line(-81.0, 35.02, { golf: 'hole' }),
  point(-81.0, 35.03, { golf: 'pin' }),
  line(-81.1, 35.01, { disc_golf: 'hole', ref: '5', par: '' }),
  line(-81.1, 35.02, { disc_golf: 'hole' }),
  point(-81.1, 35.03, { disc_golf: 'basket' }),
  point(-81.1, 35.04, { disc_golf: 'tee' }),

  line(-106.8, 39.2, { 'piste:type': 'downhill', 'piste:difficulty': 'Easy', 'piste:name': 'Ruthie', name: 'Way' }),
  { ...line(-106.8, 39.2, { 'piste:type': 'downhill', type: 'route', route: 'piste' }), type: 'R' },
  { ...line(-106.9, 39.3, { 'piste:type': 'nordic;hike', type: 'route', route: 'piste', 'piste:grooming': 'Classic;Skating' }), type: 'R' },
  { ...line(-106.7, 39.4, { 'piste:type': 'nordic', type: 'route', route: 'ski' }), type: 'R' },
  area(140.8, 42.8, 0.002, { 'piste:type': 'nordic', 'piste:grooming': ' Backcountry ' }),
  area(138.5, 36.7, 0.002, { 'piste:type': 'downhill', area: 'yes', 'piste:difficulty': 'insane' }),
  area(11.0, 47.4, 0.002, { 'piste:type': 'yes' }, 'R'),
  area(-106.8, 39.2, 0.02, { landuse: 'winter_sports' }),
  area(-106.5, 39.1, 0.02, { landuse: 'winter_sports', 'piste:type': 'downhill' }),
  point(-106.8, 39.21, { aerialway: 'pylon' }),

  area(-71.1, 42.37, 0.001, { leisure: 'track', sport: 'athletics', lanes: '8' }),
  area(-71.2, 42.38, 0.0002, { leisure: 'track' }),
  ring(-71.3, 42.39, 0.001, { leisure: 'track', sport: 'running;athletics', lanes: 'eight' }),
  line(-71.4, 42.4, { leisure: 'track', lanes: '4' }),
  area(-71.5, 42.41, 0.001, { leisure: 'track', sport: 'horse_racing' }),

  ring(-71.6, 42.42, 0.001, { leisure: 'track', sport: 'cycling', surface: 'wood', width: '7.5 m' }),
  line(-71.7, 42.43, { highway: 'path', 'mtb:scale': '2+', 'mtb:scale:imba': '3', oneway: '-1', width: 'narrow' }, 'Rocky'),
  line(-71.8, 42.44, { highway: 'path', 'mtb:scale': '1', bicycle: 'no' }),
  line(-71.9, 42.45, { highway: 'cycleway', bicycle: 'yes' }),
  line(-72.0, 42.46, { 'skatepark:feature': 'rail', surface: 'metal' }),
  area(-72.1, 42.47, 0.001, { sport: 'skateboard', man_made: 'bowl', surface: 'concrete' }),

  // Racing circuits on the equator, where 0.00001 is 1.1 m: a kart track whose
  // two straights lie 5.6 m apart, one with room, closed by a bridge, and others.
  path('20 0, 20.0006 0, 20.0006 0.00005, 20 0.00005', { highway: 'raceway', sport: 'karting', name: 'tight' }),
  path('21 0, 21.001 0, 21.001 0.0005, 21 0.0005', { highway: 'raceway', sport: 'karting', name: 'short' }),
  path('21 0.0005, 21 0', { highway: 'raceway', sport: 'karting', name: 'over', bridge: 'yes' }),
  area(22, 0, 0.003, { highway: 'raceway', sport: 'karting', name: 'long' }),
  area(23, 0, 0.01, { highway: 'raceway', sport: 'motor;karting', name: 'motor', surface: 'asphalt' }),
  path('24 0, 24.01 0', { highway: 'raceway', sport: 'motor', name: 'tagged', width: '15.5 m', layer: '-1', oneway: '-1' }),
  path('25 0, 25.01 0', { highway: 'raceway', name: 'below', tunnel: 'yes' }),
  area(26, 0, 0.001, { highway: 'raceway', name: 'tarmac', area: 'yes' }),
  path('37 0, 37.001 0', { highway: 'raceway', sport: 'motor;karting', name: 'Speedway Karting Track' }),
  path('38 0, 38.01 0', { highway: 'raceway', sport: 'motor', name: 'Pit Lane' }),
  path('39 0, 39.01 0', { highway: 'raceway', sport: 'motor', name: 'lane by its tag', raceway: 'pit_lane', width: '12' }),
  path('40 0, 40.001 0', { barrier: 'tyres', name: 'wall' }),
  area(31, 0, 0.001, { barrier: 'tyres', name: 'round wall' }),

  point(24, 0, { raceway: 'start-finish' }),
  line(27, 0, { highway: 'raceway' }, 'Pit Lane'),
  line(28, 0, { highway: 'raceway' }, 'Pit Lane;1/4 Mile track'),
  line(29, 0, { highway: 'raceway', oneway: 'alternating' }, 'Pit Lane'),
  line(30, 0, { highway: 'raceway', raceway: 'pit_entry' }),
  line(32, 0, { highway: 'raceway', service: 'pit' }),
  line(33, 0, { highway: 'raceway', raceway: 'pitlane' }),
  line(34, 0, { highway: 'raceway' }, 'Pit Road'),

  point(-73.95, 40.7, { amenity: 'bench' }),
  point(2.3, 48.87, { highway: 'street_lamp', direction: '90' }),
  point(139.71, 35.61, { amenity: 'waste_basket' }),
  line(13.41, 52.51, { amenity: 'bench' }),

  // An airfield: a runway in two pieces with a displaced threshold and a blast
  // pad south of it, a taxiway with a holding position, and a stand.
  path('-73.78 40.60, -73.78 40.61', { aeroway: 'runway', ref: '04L/22R', width: '150', surface: 'concrete' }),
  path('-73.78 40.62, -73.78 40.61', { aeroway: 'runway', ref: '04L/22R', surface: 'concrete' }),
  path('-73.78 40.60, -73.78 40.598', { aeroway: 'runway', runway: 'displaced_threshold', ref: '04L/22R' }),
  path('-73.78 40.598, -73.78 40.597', { aeroway: 'stopway' }),
  path('-73.78 40.61, -73.777 40.61', { aeroway: 'taxiway', ref: 'K', width: '23' }),
  point(-73.779, 40.61, { aeroway: 'holding_position' }),
  path('-73.7785 40.6099, -73.7785 40.6101', { aeroway: 'holding_position', 'holding_position:type': 'ILS' }),
  path('-73.776 40.6099, -73.776 40.6101', { aeroway: 'holding_position', 'holding_position:type': 'movement' }),
  path('-73.776 40.612, -73.7755 40.612', { aeroway: 'parking_position', ref: '7' }),
  area(-73.776, 40.612, 0.002, { aeroway: 'apron', surface: 'concrete' }),
  // Mapped as an area, 40 m wide; Canada keeps the zero.
  path('-79.6 43.60, -79.6 43.62', { aeroway: 'runway', ref: '18/36' }),
  { type: 'W', wkt: 'POLYGON((-79.60025 43.60, -79.59975 43.60, -79.59975 43.62, -79.60025 43.62, -79.60025 43.60))', tags: { aeroway: 'runway' } },
  path('-79.7 43.60, -79.68 43.60', { aeroway: 'runway', ref: '09/27', surface: 'grass', width: '30 m' }),
  // Across each other: the longer goes through; grass is none of their business.
  path('-79.9 43.60, -79.9 43.62', { aeroway: 'runway', ref: '18/36', surface: 'asphalt', width: '45' }),
  path('-79.91 43.61, -79.89 43.61', { aeroway: 'runway', ref: '09/27', surface: 'asphalt', width: '30' }),
  path('-79.91 43.605, -79.89 43.605', { aeroway: 'runway', ref: '08/26', surface: 'grass', width: '30' }),
  // Bent, and without a direction.
  path('-79.8 43.60, -79.79 43.60, -79.79 43.61', { aeroway: 'runway', ref: 'H1' }),
  area(-73.97, 40.77, 0.0004, { leisure: 'playground', playground: 'swing;slide', surface: 'Woodchips' }),
  point(-73.97, 40.77, { playground: 'Swing; slide', direction: 'SW' }),
  line(-73.96, 40.77, { playground: 'slide', direction: 'down' }),
  point(-73.95, 40.77, { playground: 'hopscotch' }),
  point(-73.94, 40.77, { leisure: 'playground', indoor: 'yes' }),
  area(-73.93, 40.77, 0.0002, { leisure: 'outdoor_seating', covered: 'yes', outdoor_seating: 'yes' }),
  point(-73.92, 40.77, { amenity: 'cafe', outdoor_seating: 'sidewalk;street' }),
  area(-73.91, 40.77, 0.0002, { amenity: 'restaurant', building: 'yes', outdoor_seating: 'yes' }),
  point(-73.9, 40.77, { amenity: 'cafe', outdoor_seating: 'no' }),
  point(-73.89, 40.77, { amenity: 'cafe', outdoor_seating: 'separate' }),
  point(-73.88, 40.77, { amenity: 'bar', outdoor_seating: 'roof' }),

  point(-101.1, 32.4, { power: 'generator', 'generator:source': 'wind', 'generator:output:electricity': '1.5 MW' }),
  point(-101.2, 32.4, { power: 'generator', 'generator:source': 'wind', height: '150', 'height:hub': '95 m', 'rotor:diameter': '110,5 m' }),
  point(-101.3, 32.4, { power: 'generator', 'generator:source': 'wind', 'generator:type': 'vertical_axis', 'generator:output:electricity': '225kW' }),
  point(-101.4, 32.4, { power: 'generator', 'generator:source': 'wind', 'generator:output:electricity': 'yes', location: 'roof' }),
  point(-101.5, 32.4, { power: 'generator', 'generator:source': 'solar' }),
  area(4.64, 51.88, 0.0002, { man_made: 'windmill', building: 'yes', 'generator:output:electricity': 'small' }),

  point(-102.1, 32.4, { emergency: 'fire_hydrant', 'fire_hydrant:type': 'pillar' }),
  point(-102.2, 32.4, { emergency: 'fire_hydrant', 'fire_hydrant:type': 'underground' }),
  point(-102.3, 32.4, { amenity: 'post_box' }),
  { type: 'W', wkt: 'LINESTRING(-102.301 32.4001, -102.299 32.4001)', tags: { highway: 'residential' } },
  point(-102.4, 32.4, { amenity: 'post_box', direction: 'W' }),
  point(-102.5, 32.4, { amenity: 'bicycle_rental', capacity: '19' }),
  point(-102.6, 32.4, { amenity: 'bicycle_rental', bicycle_rental: 'shop' }),
  point(-102.7, 32.4, { man_made: 'flagpole', height: '12 m' }),

  area(-104.1, 32.4, 0.0001, { amenity: 'fountain', fountain: 'splash_pad', lit: 'yes', height: '2 m', material: 'granite' }),
  point(-104.09995, 32.40005, { amenity: 'fountain', fountain: 'nozzle' }),
  point(-104.2, 32.4, { amenity: 'fountain', lit: 'no' }),
  area(-104.25, 32.4, 0.0003, { amenity: 'fountain', level: '1' }),
  area(-104.2499, 32.4001, 0.0001, { amenity: 'fountain', level: '2' }),
  area(-104.3, 32.4, 0.0001, { amenity: 'fountain', fountain: 'drinking' }),
  area(-104.4, 32.4, 0.0001, { amenity: 'fountain', building: 'yes' }),

  { type: 'W', wkt: 'LINESTRING(-102.81 32.4001, -102.79 32.4001)', tags: { highway: 'secondary' } },
  point(-102.8, 32.4, { highway: 'bus_stop', shelter: 'yes', direction: 'W' }),
  point(-102.80005, 32.4, { highway: 'bus_stop', shelter: 'yes' }),
  point(-102.801, 32.4, { highway: 'bus_stop' }),
  point(-102.802, 32.4001, { highway: 'bus_stop', shelter: 'yes' }),
  point(-102.803, 32.4002, { amenity: 'shelter', shelter_type: 'public_transport' }),
  point(-102.80305, 32.4002, { highway: 'bus_stop', shelter: 'yes' }),
  point(-102.804, 32.4, { amenity: 'shelter', shelter_type: 'picnic_shelter' }),
  point(-102.85, 32.4, { highway: 'bus_stop', shelter: 'yes' }),

  path('-102.91 32.4, -102.89 32.4', { highway: 'motorway', oneway: 'yes' }),
  path('-102.9 32.3999, -102.9 32.4001', { man_made: 'gantry' }),
  path('-102.95 32.3999, -102.95 32.4001', { man_made: 'gantry' }),

  area(-102.97, 32.4, 0.0005, { leisure: 'pitch' }),
  { type: 'W', wkt: 'POLYGON((-102.9699 32.39995, -102.9696 32.39995, -102.9696 32.39998, -102.9699 32.39998, -102.9699 32.39995))', tags: { leisure: 'bleachers' } },
  area(-102.98, 32.4, 0.0001, { leisure: 'bleachers' }),

  point(-103.1, 32.4, { man_made: 'mast', 'tower:type': 'communication', 'tower:construction': 'guyed_lattice', height: '175' }),
  point(-103.2, 32.4, { man_made: 'mast', 'tower:type': 'lighting' }),
  point(-103.3, 32.4, { man_made: 'tower', 'tower:type': 'communication', 'tower:construction': 'lattice' }),
  point(-103.4, 32.4, { man_made: 'chimney', height: '60 m' }),
  point(-103.5, 32.4, { man_made: 'water_tower' }),
  area(-103.6, 32.4, 0.0001, { man_made: 'water_tower', building: 'yes' }),

  area(-104.1, 32.4, 0.002, { power: 'substation', substation: 'transmission', voltage: '230000; 100000', barrier: 'fence' }),
  point(-104.099, 32.401, { power: 'transformer', voltage: '230000' }),
  line(-104.0995, 32.4005, { power: 'portal' }),
  line(-104.102, 32.401, { highway: 'service' }),
  point(-104.2, 32.4, { power: 'transformer' }),
  area(-104.3, 32.4, 0.0001, { power: 'substation', building: 'yes' }),
  area(-104.4, 32.4, 0.0001, { power: 'substation', location: 'underground' }),
  point(-104.5, 32.4, { power: 'substation', substation: 'minor_distribution' }),
  point(-104.6, 32.4, { power: 'substation' }),
]

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql
const ddl = readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8')

const relkind = async (name: string) =>
  (await sql`SELECT relkind FROM pg_class WHERE oid = to_regclass(${name})`)[0]?.relkind as string | undefined
const columns = async (name: string) =>
  sql`SELECT attname, format_type(atttypid, atttypmod) AS type FROM pg_attribute
      WHERE attrelid = to_regclass(${name}) AND attnum > 0 AND NOT attisdropped ORDER BY attnum`
const difference = async (a: string, b: string) =>
  Number((await sql.unsafe(`SELECT count(*) AS n FROM (
    (TABLE ${a} EXCEPT ALL TABLE ${b}) UNION ALL (TABLE ${b} EXCEPT ALL TABLE ${a})) d`))[0].n)
// The query itself: a view from before these layers does not read `<layer>_live`.
const definition = async (name: string) =>
  ((await sql`SELECT pg_get_viewdef(to_regclass(${name})) AS def`)[0].def as string).replace(/;\s*$/, '')
const count = async (name: string) => Number((await sql.unsafe(`SELECT count(*) AS n FROM ${name}`))[0].n)

// The layer as Martin's configuration names it, and the fields of it that were
// served before the roof fields.
const buildings = (Bun.YAML.parse(readFileSync(join(import.meta.dir, '../martin-config.yaml'), 'utf8')) as any).postgres.tables.buildings_3d
const ALL = Object.keys(buildings.properties)
const TODAY = ['id', 'render_height', 'render_min_height', 'colour', 'roof_colour', 'hide_3d', 'group_id', 'kind']
const ROOF = ALL.filter(p => !TODAY.includes(p))

// Every tile with a building in it, by Martin's own query: its bytes, and its
// features without the empty fields, which a tile leaves out.
const tiles = async (properties: string[], db = sql) => {
  const rows = await db.unsafe(`
    WITH zooms AS (SELECT generate_series(${buildings.minzoom}, ${buildings.maxzoom}) AS z),
    places AS (SELECT DISTINCT z, floor((ST_X(c) + 180) / 360 * 2 ^ z)::int AS x,
        floor((1 - ln(tan(radians(ST_Y(c))) + 1 / cos(radians(ST_Y(c)))) / pi()) / 2 * 2 ^ z)::int AS y
      FROM zooms, (SELECT ST_Centroid(geom) AS c FROM geo_places WHERE geom_type = 'area') g)
    SELECT z || '/' || x || '/' || y AS tile, t.* FROM places, LATERAL (
      SELECT encode(ST_AsMVT(f, 'buildings_3d', 4096, 'geom', 'fid' ORDER BY fid), 'hex') AS bytes,
             jsonb_agg(jsonb_strip_nulls(to_jsonb(f) || jsonb_build_object('geom', ST_AsText(f.geom))) ORDER BY fid) AS features
      FROM (SELECT ST_AsMVTGeom(ST_Transform(ST_CurveToLine(geom::geometry), 3857), ST_TileEnvelope(z, x, y), 4096, ${buildings.buffer}, ${buildings.clip_geom}) AS geom,
                   fid, ${properties.join(', ')}
            FROM buildings_3d
            WHERE geom && ST_Transform(ST_TileEnvelope(z, x, y, margin => ${buildings.buffer} / 4096.0), 4326)) f) t
    WHERE t.features IS NOT NULL ORDER BY 1`)
  return rows as unknown as { tile: string; bytes: string; features: Record<string, unknown>[] }[]
}
const bytes = async (properties: string[], db = sql) => (await tiles(properties, db)).map(t => [t.tile, t.bytes])

// Buildings with roofs to say, a tile apart and on more than one page of geo_places.
const ROOFS = 12
const addRoofs = async () => {
  await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
    SELECT 'W/' || (9100 + i), 'W', 9100 + i,
           jsonb_build_object('building', 'house', 'height', '9', 'roof:shape', 'gabled', 'roof:height', '3', 'note', repeat(md5(i::text), 40)),
           ST_MakeEnvelope(10 + i * 0.03, 10, 10.0005 + i * 0.03, 10.0005, 4326), 'area' FROM generate_series(1, ${ROOFS}) i`
  const [{ from, pages }] = await sql`SELECT min((ctid::text::point)[0])::int AS from,
    (pg_relation_size('geo_places') / current_setting('block_size')::int)::int AS pages FROM geo_places WHERE osm_id > 9100`
  expect(pages - from).toBeGreaterThan(2)
  return { half: from + Math.floor((pages - from) / 2), pages }
}
// What a database from an earlier release serves.
const serveOld = async (kind: 'TABLE' | 'MATERIALIZED VIEW', properties: string[]) => {
  await sql.unsafe(`DROP ${(await relkind('buildings_3d')) === 'v' ? 'VIEW' : 'TABLE'} IF EXISTS buildings_3d;
    DROP MATERIALIZED VIEW IF EXISTS buildings_3d_before; DROP TABLE IF EXISTS buildings_3d_added;
    CREATE ${kind} buildings_3d AS SELECT fid, geom, ${properties.join(', ')} FROM (${await definition('buildings_3d_live')}) l;
    CREATE UNIQUE INDEX buildings_3d_fid_idx ON buildings_3d (fid);
    CREATE INDEX buildings_3d_geom_idx ON buildings_3d USING GIST (geom);
    COMMENT ON ${kind} buildings_3d IS 'old'`)
}
const next = async () => Number((await sql`SELECT buildings_3d_added_next() AS n`)[0].n)

run('stored tile layers', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public`, jit: 'off' } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, tags jsonb,
        centroid geometry(Point, 4326), geom geometry(Geometry, 4326), geom_type text,
        admin_level int, area_m2 real);`)
    for (const [i, f] of features.entries()) {
      const kind = f.wkt.startsWith('POINT') ? 'point' : f.wkt.startsWith('LINESTRING') ? 'line' : 'area'
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, name, tags, geom, geom_type, centroid, area_m2)
        SELECT ${`${f.type}/${i + 1}`}, ${f.type}, ${i + 1}, ${f.name ?? null}, ${sql.json(f.tags)}, g, ${kind},
               ST_Centroid(g), CASE WHEN ${kind} = 'area' THEN ST_Area(g::geography) END
        FROM (SELECT ST_GeomFromText(${f.wkt}, 4326) AS g) s`
    }
    await sql.unsafe(ddl)
    // What a database from before these layers were stored holds: the view itself.
    for (const [layer, kind] of Object.entries(LAYERS)) {
      const [{ def }] = await sql`SELECT pg_get_viewdef(to_regclass(${layer + '_live'})) AS def`
      await sql.unsafe(`DROP TABLE ${layer}; CREATE ${kind} ${layer} AS ${def}`)
    }
    await sql.unsafe(`CREATE UNIQUE INDEX buildings_3d_fid_idx ON buildings_3d (fid);
      CREATE INDEX buildings_3d_geom_idx ON buildings_3d USING GIST (geom);
      COMMENT ON MATERIALIZED VIEW buildings_3d IS 'v3';`)
    await sql.unsafe(ddl)
  }, 120_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  for (const [layer, kind] of Object.entries(LAYERS)) {
    test(`${layer} is stored with the columns and rows of the view it replaces`, async () => {
      expect(await relkind(layer)).toBe(kind === 'VIEW' ? 'v' : 'm')
      const before = await columns(layer)
      await sql.unsafe(`CREATE TEMP TABLE was AS TABLE ${layer}`)

      await sql`SELECT refresh_stored_layer(${layer})`

      expect(await relkind(layer)).toBe('r')
      expect(await columns(layer)).toEqual(before)
      expect(await count(layer)).toBeGreaterThan(0)
      expect(await difference(layer, 'was')).toBe(0)
      await sql`DROP TABLE was`
    })

    test(`${layer} lies in spatial order behind a spatial index`, async () => {
      const [{ key }] = await sql`SELECT attname AS key FROM pg_attribute
        WHERE attrelid = to_regclass(${layer}) AND atttypid = 'geometry'::regtype`
      const [{ ordered }] = await sql.unsafe(`SELECT bool_and(prev IS NULL OR prev <= g) AS ordered
        FROM (SELECT ${key} AS g, lag(${key}) OVER (ORDER BY ctid) AS prev FROM ${layer}) s`)
      expect(ordered).toBe(true)
      const indexes = await sql`SELECT indexdef FROM pg_indexes WHERE schemaname = ${SCHEMA} AND tablename = ${layer}`
      expect(indexes.map(i => i.indexdef)).toEqual([expect.stringContaining(`USING gist (${key})`)])
    })
  }

  test('sport tracks preserve the mapped surface, trail direction and grading system', async () => {
    const rows = await sql`SELECT kind, sport, name, width, obstacle, surface, imba, mtb_scale, oneway,
      GeometryType(geom) AS shape, ST_NRings(geom) AS rings FROM sport_tracks_live`
    expect(rows.filter(r => ['line', 'surface', 'oval'].includes(r.kind))).toHaveLength(4)
    expect(rows.filter(r => r.kind === 'mtb')).toMatchObject([
      { name: 'Rocky', width: null, imba: '3', mtb_scale: '2+', oneway: -1, shape: 'LINESTRING' },
    ])
    expect(rows.find(r => r.sport === 'horse_racing')).toMatchObject({ kind: 'course', shape: 'LINESTRING' })
    expect(rows.find(r => r.sport === 'cycling')).toMatchObject({ kind: 'course_area', rings: 2, width: 7.5 })
    expect(rows.find(r => r.obstacle === 'rail')).toMatchObject({ kind: 'skate_feature', shape: 'LINESTRING' })
    expect(rows.find(r => r.obstacle === 'bowl')).toMatchObject({ kind: 'skate_feature', shape: 'POLYGON' })
  })

  test('racing circuits are as wide as their sport and their room', async () => {
    const rows = await sql`SELECT p.tags->>'name' AS name, l.kind, l.sport, l.width, l.bridge, l.layer, l.pit, ST_AsText(l.geom) AS wkt
      FROM raceways_live l JOIN geo_places p USING (id) WHERE p.tags ? 'name'`
    const all = Object.fromEntries(rows.map(r => [r.name, r]))
    expect(Object.keys(all).sort()).toEqual(['Pit Lane', 'Speedway Karting Track', 'lane by its tag', 'long', 'motor', 'over', 'round wall', 'short', 'tagged', 'tarmac', 'tight', 'wall'])
    expect(all.tight).toMatchObject({ kind: 'line', sport: 'karting', width: 4.5, bridge: false, layer: 0 })
    // Its bridge is a part of it.
    expect(all.short.width).toBe(5)
    expect(all.over).toMatchObject({ width: 5, bridge: true, layer: 1 })
    expect(all.long).toMatchObject({ kind: 'line', width: 8 })
    expect(all.long.wkt).toStartWith('LINESTRING')
    expect(all.motor).toMatchObject({ sport: 'motor', width: 11 })
    expect(all.tagged).toMatchObject({ width: 15.5, layer: -1, wkt: 'LINESTRING(24.01 0,24 0)' })
    expect(all.tarmac).toMatchObject({ kind: 'area', width: null })
    expect(all['Speedway Karting Track']).toMatchObject({ sport: 'karting', width: 5, pit: null })
    expect(all['Pit Lane']).toMatchObject({ sport: 'motor', width: 8, pit: true })
    expect(all['lane by its tag']).toMatchObject({ width: 12, pit: true })
    expect(all.wall).toMatchObject({ kind: 'tyres', sport: null, width: null, pit: null })
    expect(all['round wall'].wkt).toStartWith('LINESTRING')
  })

  test('raceways carry marked starts and dedicated pit lanes only', async () => {
    const rows = await sql`SELECT kind, pit, ST_X(ST_StartPoint(geom)) AS x, GeometryType(geom) AS shape FROM raceways_live`
    expect(rows.find(r => r.kind === 'start_finish')).toMatchObject({ shape: 'POINT', pit: null })
    expect(rows.filter(r => r.pit).map(r => r.x).sort()).toEqual([27, 30, 32, 33, 34, 38, 39])
    for (const x of [28, 29]) expect(rows.find(r => r.x === x)).toMatchObject({ kind: 'line', pit: null })
  })

  test('airfields are laid out from their thresholds', async () => {
    const rows = await sql`SELECT kind, ref, surface, round(width::numeric)::int AS width, hold, a_ref, b_ref, a_lat, b_lat,
      round(length)::int AS length, ST_AsText(geom, 4) AS wkt, ST_Length(geom::geography) AS metres FROM airfields_live`
    const of = (kind: string, ref?: string) => rows.filter(r => r.kind === kind && (!ref || r.ref === ref) && r.wkt.startsWith('LINE'))

    // Joined from both pieces, its width from feet; the lower number is read going north.
    const [main, ...rest] = of('runway', '04L/22R')
    expect(rest).toEqual([])
    expect(main).toMatchObject({ width: 46, surface: 'concrete', length: 2221 })
    expect(main.a_lat < main.b_lat ? [main.a_ref, main.b_ref] : [main.b_ref, main.a_ref]).toEqual(['4L', '22R'])

    // Both run toward the threshold, as wide as the runway where they touch it.
    expect(of('displaced')).toMatchObject([{ width: 46, wkt: 'LINESTRING(-73.78 40.598,-73.78 40.6)' }])
    expect(of('stopway')).toHaveLength(1)

    // Two fixtures share this ref. Adding courses changes generated ids
    // and may put the 45 m crossing runway first in an unordered query.
    const area = of('runway', '18/36').find(r => r.wkt.includes('-79.6 '))!
    expect(area.width).toBeGreaterThan(38)
    expect(area.width).toBeLessThan(42)
    expect([of('runway', '09/27')[0].a_ref, of('runway', '09/27')[0].b_ref].sort()).toEqual(['09', '27'])
    expect(of('runway', 'H1')[0]).toMatchObject({ length: null, a_ref: null, a_lat: null })

    // Seen from the south end, the other crosses from left to right, half way.
    const crossings = await sql`SELECT a_ref, a_lat, length, crossings FROM airfields_live WHERE crossings IS NOT NULL ORDER BY length`
    expect(crossings).toHaveLength(2)
    const [shorter, longer] = crossings.map(r => r.crossings.split(' ').map(Number))
    expect(longer).toHaveLength(6)
    expect(longer.slice(4)).toEqual([30, 0])
    expect(shorter.slice(4)).toEqual([45, 1])
    const { length } = crossings[1]
    for (const s of [longer[0], longer[2]]) expect(Math.abs(s - length / 2)).toBeLessThan(2)
    expect(longer[1]).toBeLessThan(-800)
    expect(longer[3]).toBeGreaterThan(800)

    // Across the taxiway with the runway, west of both, on the left.
    const holds = of('hold')
    expect(holds.map(h => h.hold).sort()).toEqual(['ils', 'runway'])
    for (const h of holds) {
      const [y0, y1] = h.wkt.match(/\d+\.\d+(?=[,)])/g).map(Number)
      expect(y1).toBeGreaterThan(y0)
    }
    expect(Math.round(holds.find(h => h.hold === 'runway')!.metres)).toBe(23)
    expect(of('stand')).toMatchObject([{ ref: '7' }])
  })

  test('play_seating tells places, equipment and venues apart', async () => {
    const rows = await sql`SELECT kind, item, place, covered, direction, surface FROM play_seating_live ORDER BY fid`
    const row = (kind: string, more = {}) =>
      ({ kind, item: null, place: null, covered: null, direction: null, surface: null, ...more })
    expect(rows.map(r => ({ ...r }))).toEqual([
      row('playground', { surface: 'woodchips' }),
      row('equipment', { item: 'swing', direction: 225 }),
      row('equipment', { item: 'slide' }),
      row('seating', { covered: true }),
      row('venue', { place: 'sidewalk' }),
      row('venue'),
    ])
  })

  test('wind_turbines are points with their sizes in metres and kilowatts', async () => {
    const rows = await sql`SELECT GeometryType(geom) AS type, kind, axis, height, hub, rotor, output
      FROM wind_turbines_live ORDER BY fid`
    const row = (kind: string, more = {}) =>
      ({ type: 'POINT', kind, axis: null, height: null, hub: null, rotor: null, output: null, ...more })
    expect(rows.map(r => ({ ...r }))).toEqual([
      row('turbine', { output: 1500 }),
      row('turbine', { height: 150, hub: 95, rotor: 110.5 }),
      row('turbine', { axis: 'vertical', output: 225 }),
      row('windmill'),
    ])
  })

  test('street_objects face the road where they have a front', async () => {
    const rows = await sql`SELECT kind, round(direction)::int AS direction, height, capacity, round(width)::int AS width, round(depth)::int AS depth
      FROM street_objects_live ORDER BY fid`
    const row = (kind: string, more = {}) => ({ kind, direction: null, height: null, capacity: null, width: null, depth: null, ...more })
    expect(rows.map(r => ({ ...r }))).toEqual([
      row('hydrant'),
      row('post_box', { direction: 0 }),
      row('post_box', { direction: 270 }),
      row('bike_share', { capacity: 19 }),
      row('flagpole', { height: 12 }),
      // The second stop shares the first one's; the third has none; the next is
      // on the road; then one mapped itself, for its stop too; no road is near
      // the last.
      row('bus_shelter', { direction: 0 }),
      row('bus_shelter', { direction: 180 }),
      // Its traffic goes east, so it faces west. The other spans no road.
      row('gantry', { direction: 270, width: 22 }),
      // The pitch is north of them. The others have nothing to look at.
      row('bleachers', { direction: 0, width: 28, depth: 3 }),
    ])
  })

  test('fountains mapped as an area come as a point with their outline', async () => {
    const rows = await sql`SELECT kind, outline, part, tier, fountain, lit, height, material
      FROM street_furniture_live WHERE kind LIKE 'fountain%' AND ST_X(centroid) BETWEEN -105 AND -104 ORDER BY fid`
    const row = (kind: string, more = {}) =>
      ({ kind, outline: null, part: null, tier: null, fountain: null, lit: null, height: null, material: null, ...more })
    expect(rows.map(r => ({ ...r, outline: r.outline && r.outline.split(' ').length }))).toEqual([
      row('fountain_basin', { outline: 4, fountain: 'splash_pad', lit: 'yes', height: 2, material: 'granite' }),
      row('fountain_jet', { part: 'yes', fountain: 'nozzle' }),
      row('fountain', { lit: 'no' }),
      row('fountain_basin', { outline: 4, part: 'holds' }),
      row('fountain_basin', { outline: 4, tier: 2 }),
    ])
    // 0.0001 degrees are 9.4 m east and 11.1 m north there.
    const corners = rows[0].outline.split(' ').map((c: string) => c.split(',').map(Number))
    expect(corners.every(([x, y]: number[]) => Math.abs(Math.abs(x) - 47) <= 1 && Math.abs(Math.abs(y) - 56) <= 1)).toBe(true)
  })

  test('tall_structures leave out buildings and lamp posts', async () => {
    const rows = await sql`SELECT kind, height, width, construction FROM tall_structures_live ORDER BY fid`
    const row = (kind: string, more = {}) => ({ kind, height: null, width: null, construction: null, ...more })
    expect(rows.map(r => ({ ...r }))).toEqual([
      row('mast', { height: 175, construction: 'guyed' }),
      row('mast', { construction: 'lattice' }),
      row('chimney', { height: 60 }),
      row('water_tower'),
    ])
  })

  test('substations carry whole yards, what stands in them and their gate', async () => {
    const rows = await sql`
      SELECT kind, type, voltage, barrier, ST_GeometryType(geom) as shape FROM substations_live ORDER BY kind`
    const row = (kind: string, shape: string, more = {}) =>
      ({ kind, type: null, voltage: null, barrier: null, shape, ...more })
    expect(rows.map(r => ({ ...r }))).toEqual([
      row('cabinet', 'ST_Point', { type: 'minor_distribution' }),
      row('entry', 'ST_Point'),
      row('portal', 'ST_LineString'),
      row('transformer', 'ST_Point', { voltage: '230000' }),
      row('yard', 'ST_Polygon', { type: 'transmission', voltage: '230000;100000', barrier: 'fence' }),
    ])
  })

  test('barriers keep what is mapped, and what was served before is as it was', async () => {
    const rows = await sql`SELECT kind, height, metres, fence_type, wall, colour, kerb, width, area, sides, layer, min_height
      FROM object_lines_live WHERE ST_X(ST_PointOnSurface(geom)) BETWEEN -73.97 AND -73.89 ORDER BY fid`
    const kept = rows.map(r => Object.fromEntries(Object.entries(r).filter(([, v]) => v !== null)))
    expect(kept).toEqual([
      { kind: 'catenary', height: 6, metres: expect.closeTo(1.9812, 3), fence_type: 'chain_link', colour: 'black' },
      { kind: 'fence', height: 4, metres: expect.closeTo(1.2192, 3), fence_type: 'railing', colour: 'black', layer: 1 },
      { kind: 'wall', wall: 'dry_stone', width: expect.closeTo(0.6, 3), area: 'yes', min_height: 3 },
      { kind: 'kerb', kerb: 'raised', height: expect.closeTo(0.15, 3), metres: expect.closeTo(0.15, 3) },
      { kind: 'jersey_barrier' },
      { kind: 'gate' },
      { kind: 'handrail', sides: 'left' },
    ])
  })

  test('a rebuild picks up edits, and startup DDL leaves a built table alone', async () => {
    const colour = async () => (await sql`SELECT colour FROM coaster_tracks WHERE name = 'Cyclone'`)[0].colour
    await sql`UPDATE geo_places SET tags = tags || '{"colour": "green"}' WHERE name = 'Cyclone'`
    await sql.unsafe(ddl)
    expect(await colour()).toBe('red')
    await sql`SELECT refresh_stored_layer('coaster_tracks')`
    expect(await colour()).toBe('green')
    expect(await difference('coaster_tracks', 'coaster_tracks_live')).toBe(0)
  })

  test('a new definition keeps the built rows readable and marks them stale', async () => {
    const version = async (name: string) =>
      (await sql`SELECT obj_description(to_regclass(${name}), 'pg_class') AS v`)[0].v
    const rows = await count('coaster_tracks')
    await sql`SELECT ensure_stored_layer('coaster_tracks', 'next')`
    expect(await count('coaster_tracks')).toBe(rows)
    expect(await version('coaster_tracks')).not.toBe('next')
    await sql`SELECT refresh_stored_layer('coaster_tracks', sorted => false)`
    expect(await version('coaster_tracks')).toBe('next')
    expect(await count('coaster_tracks')).toBe(rows)
  })

  test('whole buildings are the same source, only not cut at the edges of tiles', () => {
    const config = readFileSync(join(import.meta.dir, '../martin-config.yaml'), 'utf8')
    const { buildings_3d, buildings_3d_whole } = (Bun.YAML.parse(config) as any).postgres.tables
    expect(buildings_3d.clip_geom).toBe(true)
    expect(buildings_3d_whole).toEqual({ ...buildings_3d, layer_id: 'buildings_3d', clip_geom: false })
  })

  // Martin leaves out a source whose relation lacks a property its configuration
  // names, so what is served must have them all at every step of an upgrade.
  test('a materialized view from before new columns serves them empty until it is replaced', async () => {
    const config = readFileSync(join(import.meta.dir, '../martin-config.yaml'), 'utf8')
    const source = (Bun.YAML.parse(config) as any).postgres.tables.buildings_3d
    const named = [source.geometry_column, source.id_column, ...Object.keys(source.properties)]
    const missing = async () => {
      const have = new Set((await columns('buildings_3d')).map(c => c.attname))
      return named.filter(n => !have.has(n))
    }
    const old = 'fid, id, geom, render_height, render_min_height, colour, roof_colour, hide_3d, group_id'
    await sql.unsafe(`DROP TABLE buildings_3d;
      CREATE MATERIALIZED VIEW buildings_3d AS SELECT ${old} FROM (${await definition('buildings_3d_live')}) l;
      CREATE UNIQUE INDEX buildings_3d_fid_idx ON buildings_3d (fid);
      CREATE INDEX buildings_3d_geom_idx ON buildings_3d USING GIST (geom);
      COMMENT ON MATERIALIZED VIEW buildings_3d IS 'v3';
      CREATE TEMP TABLE was AS TABLE buildings_3d`)
    const rows = await count('was')
    expect(rows).toBeGreaterThan(0)
    expect(await missing()).toContain('kind')
    const changed = async () => {
      await sql.unsafe(`CREATE TEMP TABLE now AS SELECT ${old} FROM buildings_3d`)
      const n = await difference('now', 'was')
      await sql`DROP TABLE now`
      return n
    }

    // Every start runs the DDL again.
    for (let start = 0; start < 2; start++) {
      await sql.unsafe(ddl)
      expect(await missing()).toEqual([])
      expect(await relkind('buildings_3d')).toBe('v')
      expect(await relkind('buildings_3d_before')).toBe('m')
      expect(await changed()).toBe(0)
    }
    // A tile still finds its rows through the old view's index.
    await sql`SET enable_seqscan = off`
    const plan = await sql`EXPLAIN SELECT * FROM buildings_3d WHERE geom && ST_MakeEnvelope(13.3, 52.4, 13.5, 52.6, 4326)`
    await sql`RESET enable_seqscan`
    expect(plan.map(r => r['QUERY PLAN']).join('\n')).toContain('buildings_3d_geom_idx')

    // During the rebuild another connection reads the old rows.
    const other = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public`, jit: 'off' } })
    try {
      await sql`SELECT ensure_stored_layer('buildings_3d', 'next')`
      await sql`BEGIN`
      await sql.unsafe(`CREATE TABLE buildings_3d_next AS TABLE buildings_3d_live`)
      expect(Number((await other`SELECT count(*) AS n FROM buildings_3d`)[0].n)).toBe(rows)
      await sql`ROLLBACK`
    } finally {
      await other.end()
    }

    await sql`SELECT refresh_stored_layer('buildings_3d')`
    expect(await relkind('buildings_3d')).toBe('r')
    expect(await relkind('buildings_3d_before')).toBeUndefined()
    expect(await missing()).toEqual([])
    expect(await difference('buildings_3d', 'buildings_3d_live')).toBe(0)
    await sql`DROP TABLE was`
  })

  test('the roof fields fill a small table beside a materialized view too large to rebuild', async () => {
    // Roofs, materials, feet, and a part whose height only its outline says.
    const roofs: [number, number, Tags][] = [
      [9001, 0, { building: 'house', 'building:levels': '2', 'roof:shape': 'gabled', 'roof:height': '3' }],
      [9002, 0.01, { building: 'yes', height: '9', 'building:material': 'brick' }],
      [9003, 0.02, { building: 'yes', height: "30'" }],
      [9004, 0.03, { building: 'office', height: '40' }],
      [9005, 0.03, { 'building:part': 'yes' }],
      [9006, 0.04, { building: 'yes', height: '9 m' }],
    ]
    for (const [id, x, tags] of roofs)
      await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
        VALUES (${'W/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_MakeEnvelope(${10 + x}, 10, ${10.0005 + x}, 10.0005, 4326), 'area')`
    const old = 'fid, id, geom, render_height, render_min_height, colour, roof_colour, hide_3d, group_id, kind'
    const drop = (await relkind('buildings_3d')) === 'r' ? 'TABLE' : 'VIEW'
    await sql.unsafe(`DROP ${drop} buildings_3d; DROP MATERIALIZED VIEW IF EXISTS buildings_3d_before;
      CREATE MATERIALIZED VIEW buildings_3d AS SELECT ${old} FROM (${await definition('buildings_3d_live')}) l;
      CREATE UNIQUE INDEX buildings_3d_fid_idx ON buildings_3d (fid);
      CREATE INDEX buildings_3d_geom_idx ON buildings_3d USING GIST (geom)`)
    await sql.unsafe(ddl)
    const names = (await columns('buildings_3d_live')).map(c => c.attname).join(', ')
    const wrong = async () => Number((await sql.unsafe(`SELECT count(*) AS n FROM (
      (SELECT ${names} FROM buildings_3d EXCEPT ALL SELECT ${names} FROM buildings_3d_live) UNION ALL
      (SELECT ${names} FROM buildings_3d_live EXCEPT ALL SELECT ${names} FROM buildings_3d)) d`))[0].n)
    expect(await wrong()).toBeGreaterThan(0)

    // In pieces, one of them twice, and past the end of the table.
    for (const start of [0, 1, 0, 2, 50]) await sql`SELECT fill_buildings_3d_added(${start}, ${start === 2 ? 48 : 1})`
    expect(await wrong()).toBe(0)
    const added = await sql`SELECT fid / 4 AS id FROM buildings_3d_added WHERE fid > 36000 ORDER BY fid`
    expect(added.map(r => Number(r.id))).toEqual([9001, 9002, 9003, 9005])

    // A restart of the API keeps them, and a rebuild takes them in.
    await sql.unsafe(ddl)
    expect(await wrong()).toBe(0)
    await sql`SELECT refresh_stored_layer('buildings_3d')`
    expect(await relkind('buildings_3d')).toBe('r')
    expect((await sql`SELECT to_regclass('buildings_3d_added') AS t`)[0].t).toBeNull()
    expect(await wrong()).toBe(0)
    await expect(sql`SELECT fill_buildings_3d_added(0, 1)`.execute()).rejects.toThrow('table already')
    await sql`DELETE FROM geo_places WHERE osm_id > 9000`
  })

  test('tiles stay as they are while the small table is missing, empty and half filled', async () => {
    const { half, pages } = await addRoofs()
    const properties = TODAY.filter(p => p !== 'kind') // which came later than the materialized view
    await serveOld('MATERIALIZED VIEW', properties)
    const today = await tiles(properties)
    expect(today.length).toBeGreaterThan(3 * ROOFS)
    // Byte for byte with the configuration of today. With the new one, every
    // feature is the same but for roof fields on `roofs` of the added buildings.
    const check = async (roofs: number) => {
      expect(await bytes(properties)).toEqual(today.map(t => [t.tile, t.bytes]))
      const now = await tiles(ALL)
      const without = (f: Record<string, unknown>) => Object.fromEntries(Object.entries(f).filter(([k]) => !ROOF.includes(k)))
      expect(now.map(t => [t.tile, t.features.map(without)])).toEqual(today.map(t => [t.tile, t.features]))
      const having = new Set(now.flatMap(t => t.features).filter(f => ROOF.some(k => k in f)).map(f => Number(f.fid)))
      expect([...having].filter(fid => fid > 9100 * 4)).toHaveLength(roofs)
      if (roofs === 0) expect(having.size).toBe(0)
    }
    // Each state as the filling leaves it, and after a start of the API.
    const checkTwice = async (roofs: number) => {
      await check(roofs)
      await sql.unsafe(ddl)
      await check(roofs)
    }

    await sql.unsafe(ddl)
    expect((await sql`SELECT to_regclass('buildings_3d_added') AS t`)[0].t).toBeNull()
    await checkTwice(0)

    await sql`SELECT fill_buildings_3d_added(0, 0)`
    expect(await count('buildings_3d_added')).toBe(0)
    await checkTwice(0)

    await sql`SELECT fill_buildings_3d_added(0, ${half})`
    const some = Number((await sql`SELECT count(*) AS n FROM buildings_3d_added WHERE fid > 36400`)[0].n)
    expect(some).toBeGreaterThan(0)
    expect(some).toBeLessThan(ROOFS)
    await checkTwice(some)

    await sql`SELECT fill_buildings_3d_added(${half}, ${pages - half})`
    await checkTwice(ROOFS)

    // The way back, and the small table lost with the view that joins it.
    await sql`TRUNCATE buildings_3d_added`
    await checkTwice(0)
    await expect(sql`DROP TABLE buildings_3d_added`.execute()).rejects.toThrow('depend')
    await sql`DROP TABLE buildings_3d_added CASCADE`
    expect(await relkind('buildings_3d')).toBeUndefined()
    await sql.unsafe(ddl)
    await checkTwice(0)

    // A rebuild, which also brings `kind`.
    await sql`SELECT refresh_stored_layer('buildings_3d')`
    expect(await bytes(properties)).toEqual(today.map(t => [t.tile, t.bytes]))
    await sql`DELETE FROM geo_places WHERE osm_id > 9000`
  }, 60_000)

  // PREVIOUS_DDL: create-detail-views.sql of the release to go back to, if at hand.
  test('the way back leaves the layer as it was', async () => {
    await addRoofs()
    await serveOld('MATERIALIZED VIEW', TODAY)
    const today = await bytes(TODAY)
    const oid = async () => (await sql`SELECT to_regclass('buildings_3d')::oid::int AS oid`)[0].oid
    const was = await oid()
    const previous = process.env.PREVIOUS_DDL ? readFileSync(process.env.PREVIOUS_DDL, 'utf8') : undefined
    await sql.unsafe(ddl)
    await sql`SELECT fill_buildings_3d_added(0, 10000)`
    // The old release over the new layer, before anything is undone.
    if (previous) {
      await sql.unsafe(previous)
      expect(await bytes(TODAY)).toEqual(today)
      await sql.unsafe(ddl)
    }
    await sql.unsafe(`BEGIN; DROP VIEW buildings_3d; ALTER MATERIALIZED VIEW buildings_3d_before RENAME TO buildings_3d;
      DROP TABLE IF EXISTS buildings_3d_added; COMMIT`)
    expect(await relkind('buildings_3d')).toBe('m')
    expect(await oid()).toBe(was)
    expect(await bytes(TODAY)).toEqual(today)
    if (previous) {
      await sql.unsafe(previous)
      expect(await relkind('buildings_3d')).toBe('m')
      expect(await bytes(TODAY)).toEqual(today)
      await sql`SELECT refresh_stored_layer('buildings_3d')`
      expect(await bytes(TODAY)).toEqual(today)
      await serveOld('MATERIALIZED VIEW', TODAY)
    }
    // And on again with the new release.
    await sql.unsafe(ddl)
    expect(await relkind('buildings_3d')).toBe('v')
    expect(await bytes(TODAY)).toEqual(today)
    await sql`SELECT refresh_stored_layer('buildings_3d')`
    await sql`DELETE FROM geo_places WHERE osm_id > 9000`
  }, 60_000)

  test('tiles stay as they are where the layer is a table already', async () => {
    await addRoofs()
    await serveOld('TABLE', TODAY)
    const today = await bytes(TODAY)
    expect(today.length).toBeGreaterThan(3 * ROOFS)
    await sql.unsafe(ddl)
    expect(await relkind('buildings_3d')).toBe('r')
    expect(await bytes(TODAY)).toEqual(today)
    expect((await tiles(ALL)).map(t => t.features)).toEqual((await tiles(TODAY)).map(t => t.features))

    // The rebuild the API starts by itself, as the table is of an older
    // definition: held at the swap by a tile being read, the new table is built
    // in full and the old one still serves. Broken off there, it leaves nothing.
    const reader = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public`, jit: 'off' } })
    try {
      await reader`BEGIN`
      expect(await bytes(TODAY, reader)).toEqual(today)
      const [{ pid }] = await sql`SELECT pg_backend_pid() AS pid`
      const rebuild = sql`SELECT refresh_stored_layer('buildings_3d')`.execute().then(() => 'done', e => e.message as string)
      const waits = async () => (await reader`SELECT 1 FROM pg_locks WHERE pid = ${pid} AND NOT granted`).length > 0
      while (!(await waits())) await Bun.sleep(20)
      expect(await bytes(TODAY, reader)).toEqual(today)
      await reader`SELECT pg_cancel_backend(${pid})`
      expect(await rebuild).toContain('canceling')
      await reader`COMMIT`
    } finally {
      await reader.end()
    }
    expect(await relkind('buildings_3d_next')).toBeUndefined()
    expect(await bytes(TODAY)).toEqual(today)

    await sql`SELECT refresh_stored_layer('buildings_3d')`
    expect(await bytes(TODAY)).toEqual(today)
    expect(await difference('buildings_3d', 'buildings_3d_live')).toBe(0)
    await sql`DELETE FROM geo_places WHERE osm_id > 9000`
  }, 60_000)

  test('the small table fills in pieces that can be broken off and gone on with', async () => {
    // A part whose height only its outline says, mapped after the layer was built.
    const add = (id: number, size: number, tags: Tags) => sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type)
      VALUES (${'W/' + id}, 'W', ${id}, ${sql.json(tags)}, ST_MakeEnvelope(11, 11, ${11 + size}, ${11 + size}, 4326), 'area')`
    await add(9001, 0.0002, { 'building:part': 'yes' })
    const { half } = await addRoofs()
    await serveOld('MATERIALIZED VIEW', TODAY)
    await add(9002, 0.0005, { building: 'yes', height: '30' })
    const pages = Number((await sql`SELECT pg_relation_size('geo_places') / current_setting('block_size')::int AS n`)[0].n)
    await sql.unsafe(ddl)
    expect(await next()).toBe(0)
    await sql`SELECT fill_buildings_3d_added(0, ${pages})`
    expect(await next()).toBe(pages)
    await sql`CREATE TEMP TABLE whole AS TABLE buildings_3d_added`
    expect(await count('whole')).toBeGreaterThan(ROOFS)
    expect((await sql`SELECT top_height FROM whole WHERE fid = ${9001 * 4 + 1}`)[0].top_height).toBe(30)

    // Emptied, it starts from the beginning.
    await sql`TRUNCATE buildings_3d_added`
    expect(await next()).toBe(0)
    await sql`SELECT fill_buildings_3d_added(0, ${half})`
    expect(await next()).toBe(half)
    const kept = await count('buildings_3d_added')

    // A piece cancelled at its very end leaves nothing, on the table or in the note.
    await sql`BEGIN`
    await sql`SELECT fill_buildings_3d_added(${half}, ${pages})`
    expect(await count('buildings_3d_added')).toBeGreaterThan(kept)
    await sql`ROLLBACK`
    expect(await count('buildings_3d_added')).toBe(kept)
    expect(await next()).toBe(half)

    // Neither a start of the API, a piece again, nor one further on moves the note.
    await sql.unsafe(ddl)
    await sql`SELECT fill_buildings_3d_added(0, 1)`
    await sql`SELECT fill_buildings_3d_added(${half + 1}, 1)`
    expect(await next()).toBe(half)

    while ((await next()) < pages) await sql`SELECT fill_buildings_3d_added(${await next()}, 1)`
    expect(await difference('buildings_3d_added', 'whole')).toBe(0)

    // Pages of a geo_places written anew say nothing about the old ones.
    await sql`VACUUM FULL geo_places`
    expect(await next()).toBe(0)
    await sql`DROP TABLE whole`
    await sql`SELECT refresh_stored_layer('buildings_3d')`
    await sql`DELETE FROM geo_places WHERE osm_id > 9000`
  }, 60_000)

  test('a table being served takes new columns at once and keeps its rows', async () => {
    const rows = await count('coaster_tracks')
    expect(rows).toBeGreaterThan(0)
    const def = await definition('coaster_tracks_live')
    await sql.unsafe(`CREATE OR REPLACE VIEW coaster_tracks_live AS SELECT l.*, 'x'::text AS extra FROM (${def}) l`)
    await sql`SELECT ensure_stored_layer('coaster_tracks', 'wider')`
    expect(await relkind('coaster_tracks')).toBe('r')
    expect(Number((await sql`SELECT count(*) AS n FROM coaster_tracks WHERE extra IS NULL`)[0].n)).toBe(rows)
    await sql`SELECT refresh_stored_layer('coaster_tracks')`
    expect(Number((await sql`SELECT count(*) AS n FROM coaster_tracks WHERE extra = 'x'`)[0].n)).toBe(rows)
    await sql`DROP VIEW coaster_tracks_live CASCADE`
    await sql.unsafe(ddl)
    await sql`SELECT refresh_stored_layer('coaster_tracks')`
  })

  test('columns added twice before the first rebuild are all there', async () => {
    await sql.unsafe(`DROP TABLE woods; DROP VIEW woods_live;
      CREATE VIEW woods AS SELECT 1::bigint AS fid, ST_SetSRID(ST_Point(0, 0), 4326) AS geom;
      CREATE VIEW woods_live AS SELECT fid, 'a'::text AS first, geom FROM woods`)
    await sql`SELECT ensure_stored_layer('woods', 'one')`
    await sql.unsafe(`DROP VIEW woods_live;
      CREATE VIEW woods_live AS SELECT 2::bigint AS fid, 1.5::real AS second, 'a'::text AS first, ST_SetSRID(ST_Point(0, 0), 4326) AS geom`)
    await sql`SELECT ensure_stored_layer('woods', 'two')`
    expect(await sql`SELECT fid::int, first, second FROM woods`).toEqual([{ fid: 1, first: null, second: null }] as any)
    await sql`SELECT refresh_stored_layer('woods')`
    expect(await sql`SELECT fid::int, first, second FROM woods`).toEqual([{ fid: 2, first: 'a', second: 1.5 }] as any)
    expect(await relkind('woods_before')).toBeUndefined()
  })

  test('a materialized view never filled gives way to an empty table', async () => {
    await sql.unsafe(`DROP TABLE buildings_3d;
      CREATE MATERIALIZED VIEW buildings_3d AS SELECT fid, geom FROM (${await definition('buildings_3d_live')}) l WITH NO DATA`)
    await sql.unsafe(ddl)
    expect(await relkind('buildings_3d')).toBe('r')
    expect(await count('buildings_3d')).toBe(0)
  })

  test('a database with no layer yet gets an empty table to serve', async () => {
    await sql.unsafe(`DROP TABLE coaster_tracks`)
    await sql.unsafe(ddl)
    expect(await relkind('coaster_tracks')).toBe('r')
    expect(await count('coaster_tracks')).toBe(0)
  })
})
