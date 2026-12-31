/**
 * Places benches among made-up surroundings in a throwaway schema and checks
 * which way `street_furniture` turns them, and what it says of each object.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \\
 *      bun test import/street-furniture.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'street_furniture_test'
const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql

type Tags = Record<string, string>
type P = [number, number]
type Feature = { tags: Tags; at: P[]; area?: boolean }

// Metres east and north of a corner in the middle of nowhere.
const [LON, LAT] = [-100, 40]
const degrees = ([x, y]: P) => `${LON + x / (111320 * Math.cos((LAT * Math.PI) / 180))} ${LAT + y / 111320}`
const wkt = ({ at, area }: Feature) => {
  const points = at.map(degrees).join(', ')
  if (area) return `POLYGON((${points}, ${degrees(at[0])}))`
  return at.length > 1 ? `LINESTRING(${points})` : `POINT(${points})`
}
const box = (x: number, y: number, w: number, h: number, tags: Tags): Feature =>
  ({ tags, area: true, at: [[x, y], [x + w, y], [x + w, y + h], [x, y + h]] })
const line = (tags: Tags, ...at: P[]): Feature => ({ tags, at })
const bench = (tags: Tags = {}, ...at: P[]): Feature => ({ tags: { amenity: 'bench', ...tags }, at: at.length ? at : [[0, 0]] })
// Runs east, five metres to the south.
const path = line({ highway: 'footway' }, [-30, -5], [30, -5])

/** The directions of the given benches, in order. */
async function directions(...features: Feature[]) {
  return directionsOf('bench', ...features)
}

async function directionsOf(kind: string, ...features: Feature[]) {
  await sql`TRUNCATE geo_places`
  for (const [i, f] of features.entries()) {
    await sql`INSERT INTO geo_places (id, osm_type, osm_id, tags, geom, geom_type, centroid)
      SELECT ${`X/${i}`}, ${f.at.length > 1 ? 'W' : 'N'}, ${i + 1}, ${sql.json(f.tags)}, g,
             ${f.area ? 'area' : f.at.length > 1 ? 'line' : 'point'}, ST_Centroid(g)
      FROM (SELECT ST_GeomFromText(${wkt(f)}, 4326) AS g) s`
  }
  const rows = await sql`SELECT direction FROM street_furniture_live WHERE kind = ${kind} ORDER BY fid / 4`
  return rows.map((r) => r.direction as string)
}

run('street_furniture benches', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE geo_places (id text, osm_type char(1), osm_id bigint, name text, tags jsonb,
        centroid geometry(Point, 4326), geom geometry(Geometry, 4326), geom_type text,
        admin_level int, area_m2 real);`)
    await sql.unsafe(readFileSync(join(import.meta.dir, 'create-detail-views.sql'), 'utf8'))
  }, 120_000)

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('one faces its path, and a mapped direction wins over everything', async () => {
    const pond = box(-5, 2, 10, 10, { natural: 'water' })
    expect(await directions(bench(), path)).toEqual(['180'])
    expect(await directions(bench({ direction: 'NE' }), path, pond)).toEqual(['NE'])
    expect(await directions(bench())).toEqual([''])
  })

  // Each lies north of the bench, on the side away from the path.
  for (const [what, thing, near, far] of [
    ['a building', { building: 'yes' }, 2.5, 3.5],
    ['a lawn', { landuse: 'grass' }, 1, 2],
    ['a garden', { leisure: 'garden' }, 1, 2],
  ] as [string, Tags, number, number][]) {
    test(`one has its back to ${what} right behind it`, async () => {
      // The path is north too, across it, so that alone it would turn the bench round.
      const beyond = line({ highway: 'footway' }, [-30, 9], [30, 9])
      expect(await directions(bench(), box(-5, near, 10, 3, thing), beyond)).toEqual(['180'])
      expect(await directions(bench(), box(-5, far, 10, 3, thing), beyond)).toEqual(['0'])
    })
  }

  test('one has its back to a wall or fence, and none to a roof', async () => {
    const north = line({ highway: 'footway' }, [-30, 5], [30, 5])
    for (const barrier of ['wall', 'retaining_wall', 'fence']) {
      expect(await directions(bench(), line({ barrier }, [-9, 1.5], [9, 1.5]), north)).toEqual(['180'])
      expect(await directions(bench(), line({ barrier }, [-9, 2.5], [9, 2.5]), north)).toEqual(['0'])
    }
    expect(await directions(bench(), box(-5, 1, 10, 3, { building: 'roof' }), north)).toEqual(['0'])
    expect(await directions(bench(), box(-5, -5, 10, 10, { building: 'yes' }), north)).toEqual(['0'])
  })

  test('one looks over water or a playground in front, away from its path', async () => {
    expect(await directions(bench(), path, box(-5, 4, 10, 9, { natural: 'water' }))).toEqual(['0'])
    expect(await directions(bench(), path, box(-5, 6, 10, 9, { natural: 'water' }))).toEqual(['180'])
    expect(await directions(bench(), path, box(-5, 2, 10, 9, { leisure: 'playground' }))).toEqual(['0'])
  })

  test('those standing on one path face the same side of it', async () => {
    const on = line({ highway: 'footway' }, [-30, 0], [30, 0])
    const [a, b, c] = await directions(bench({}, [-4, 0]), bench({}, [0, 0]), bench({}, [4, 0]), on)
    expect(['0', '180']).toContain(a)
    expect([b, c]).toEqual([a, a])
  })

  test('one mapped as a line or an area faces across its length, to the side of its path', async () => {
    // Turned a little from the path: 10 degrees off east.
    const tilt = Math.tan((10 * Math.PI) / 180)
    expect(await directions(bench({}, [-2, 2 * tilt], [2, -2 * tilt]), path)).toEqual(['190'])
    const seat = { ...box(-2, -0.25, 4, 0.5, { amenity: 'bench' }) }
    expect(await directions(seat, path)).toEqual(['180'])
    // A square seat has no length to face across.
    expect(await directions(box(-1, -1, 2, 2, { amenity: 'bench' }), path)).toEqual(['180'])
    // A round one has no middle outside its line, and is served all the same.
    expect(await directions(line({ amenity: 'bench' }, [-3, 0], [0, 3], [3, 0]), path)).toHaveLength(1)
  })

  /** The one row the given tags make, without what has nothing to say. */
  async function fields(tags: Tags, view = 'street_furniture_live') {
    await directions({ tags, at: [[0, 0]] })
    const [row] = await sql`SELECT * FROM ${sql(view)}`
    const { fid, id, centroid, geom, direction, ...rest } = row
    return Object.fromEntries(Object.entries(rest).filter(([, v]) => v !== null))
  }

  test('one that is only a kind says nothing more', async () => {
    for (const amenity of ['bench', 'waste_basket', 'bicycle_parking']) {
      expect(await fields({ amenity, seats: 'many', material: 'yes', colour: 'nice', backrest: 'unknown' })).toEqual({ kind: amenity })
    }
    expect(await fields({ emergency: 'fire_hydrant' }, 'street_objects_live')).toEqual({ kind: 'hydrant' })
  })

  test('material and colour are cleaned, and the first of several counts', async () => {
    const of = async (tags: Tags) => {
      const { material, colour } = await fields({ amenity: 'bench', ...tags })
      return [material, colour]
    }
    expect(await of({ material: 'Wood; metal', colour: '#0A5' })).toEqual(['wood', '#00aa55'])
    expect(await of({ material: 'stainless steel', color: 'Dark Green' })).toEqual(['metal', '#0b5d1e'])
    expect(await of({ material: 'granite', colour: 'darkgreen;white' })).toEqual(['stone', '#0b5d1e'])
    expect(await of({ material: 'recycled_plastic', colour: '#AABBCC' })).toEqual(['plastic', '#aabbcc'])
    expect(await of({ material: 'metal,wood', colour: 'saddlebrown/black' })).toEqual(['metal', '#8b4513'])
    // A bad British spelling leaves the American one.
    expect(await of({ colour: 'multi', color: 'brown' })).toEqual([undefined, '#8b5a2b'])
    expect(await of({ material: 'cheese', colour: '#12345' })).toEqual([undefined, undefined])
  })

  test('each kind has the fields that shape it, and no other', async () => {
    expect(await fields({ amenity: 'bench', backrest: 'no', armrest: 'yes', seats: '6', covered: 'no', height: '1' }))
      .toEqual({ kind: 'bench', backrest: false, armrest: true, seats: 6 })
    expect(await fields({ leisure: 'picnic_table', covered: 'yes', seats: '8' })).toEqual({ kind: 'picnic_table', covered: true })
    expect(await fields({ barrier: 'bollard', bollard: 'rising', height: '0.9 m' })).toEqual({ kind: 'bollard', form: 'rising', height: expect.closeTo(0.9) })
    expect(await fields({ barrier: 'bollard', bollard: 'fixed' })).toEqual({ kind: 'bollard' })
    expect(await fields({ amenity: 'bicycle_parking', bicycle_parking: 'two-tier', covered: 'yes' }))
      .toEqual({ kind: 'bicycle_parking', form: 'two_tier', covered: true })
    expect(await fields({ amenity: 'bench', capacity: '4' })).toEqual({ kind: 'bench' })
    const lamp = { highway: 'street_lamp' }
    expect(await fields({ ...lamp, lamp_mount: 'bent_mast', 'light:count': '2', height: "30'" })).toEqual({ kind: 'street_lamp', form: 'bent', lights: 2 })
    expect(await fields({ ...lamp, support: 'wall_mounted', 'light:count': '1' })).toEqual({ kind: 'street_lamp', form: 'wall' })
    for (const [lamp_mount, form] of [['straight_truss_arm', 'bent'], ['high_mast', 'high'], ['lamppost', 'straight']]) {
      expect((await fields({ ...lamp, lamp_mount })).form).toBe(form)
    }
    expect(await fields({ emergency: 'fire_hydrant', colour: 'yellow', 'bonnet:colour': 'blue' }, 'street_objects_live'))
      .toEqual({ kind: 'hydrant', colour: '#f2c500', cap: '#2255cc' })
  })

  /** What each of these poles flies, all worked out in one go. */
  async function flown(...poles: Tags[]) {
    await directions(...poles.map((tags, i): Feature => ({ tags: { man_made: 'flagpole', ...tags }, at: [[i * 5, 0]] })))
    return (await sql`SELECT flag FROM street_objects_live ORDER BY fid`).map((r) => r.flag as string | null)
  }

  /** Tags and what a pole with them flies, checked together. */
  async function flies(cases: [Tags, string | null][]) {
    const got = await flown(...cases.map(([tags]) => tags))
    expect(got.map((flag, i) => [cases[i][0], flag])).toEqual(cases)
  }
  const type = (kind: string, more: Tags = {}): Tags => ({ 'flag:type': kind, ...more })

  test('a flagpole flies what an id names, whatever else is said', async () => {
    await flies([
      [type('national', { 'flag:wikidata': 'Q42537', country: 'US' }), 'US'],
      [{ 'flag:wikidata': 'Q19379' }, 'US-NC'],
      // A city has no code of its own.
      [type('municipal', { 'flag:wikidata': 'Q1402799' }), 'Q1402799'],
      // Old and disputed flags have only this way.
      [{ 'flag:wikidata': 'Q463964' }, 'GB-NIR'],
      [{ 'flag:wikidata': 'Q1740429' }, 'Q1740429'],
      // One flag under two ids, and one id for two entries.
      [{ 'flag:wikidata': 'Q122482' }, 'EU'],
      [{ 'flag:wikidata': 'Q98055852' }, 'EU'],
      [{ 'flag:wikidata': 'Q79198' }, 'VA'],
      // Several, the topmost first, without those nobody knows, and spaces around them.
      [{ 'flag:wikidata': ' Q42537 ; Q1;Q1463762;Q42537' }, 'US;Q1463762'],
      [{ 'flag:wikidata': 'Q42537;Q19379;Q1402799;Q43192' }, 'US;US-NC;Q1402799'],
      // An id nobody knows is another flag than what the rest says.
      [type('national', { 'flag:wikidata': 'Q3979151', 'flag:name': 'United States', country: 'US' }), null],
      // What is no id says nothing by itself, and leaves the name.
      [{ 'flag:wikidata': 'france' }, null],
      [{ 'flag:wikidata': 'france', 'flag:name': 'France' }, 'FR'],
    ])
  })

  test('a flag is found by name only where the tags leave no other', async () => {
    await flies([
      [{ 'flag:name': 'Netherlands' }, 'NL'],
      [{ 'flag:name': 'Flag of the Netherlands' }, 'NL'],
      [type('national', { subject: 'Germany' }), 'DE'],
      [{ 'subject:wikidata': ' Q30 ' }, 'US'],
      // Known in one country, so that country has to be said.
      [type('military', { subject: 'Army', country: 'US' }), 'Q5456898'],
      [type('military', { subject: 'Army', country: 'FR' }), null],
      [type('military', { subject: 'Army' }), null],
      [type('state', { 'flag:name': 'North Carolina state flag', country: 'US' }), 'US-NC'],
      [type('regional', { 'flag:name': 'North Carolina' }), null],
      // The type tells the state from the city and the state from the country.
      [type('municipal', { 'flag:name': 'New York', country: 'US' }), null],
      [type('regional', { 'flag:name': 'New York', country: 'US' }), 'US-NY'],
      [{ 'flag:name': 'Georgia' }, null],
      [type('national', { 'flag:name': 'Georgia' }), 'GE'],
      [type('regional', { 'flag:name': 'Georgia', country: 'US' }), 'US-GA'],
      // Each of several by its own type.
      [type('national;regional', { 'flag:name': 'United States; Texas', country: 'US' }), 'US;US-TX'],
      // Lists as long as each other go by place; one with a gap keeps its places.
      [type('military;national', { 'flag:name': 'Army;United States', country: 'FR;US' }), 'US'],
      [type('military;national', { 'flag:name': 'Army;United States', country: 'US;US' }), 'Q5456898;US'],
      [type('national;;military', { 'flag:name': 'France;;Army', country: 'FR;;US' }), 'FR;Q5456898'],
      // Of others a scoped name needs the only country there is.
      [type('military', { 'flag:name': 'Army', country: 'FR;US' }), null],
      [type('military;national', { 'flag:name': 'Army;United States', country: 'US' }), 'Q5456898;US'],
      // Another country than the name's.
      [type('national', { 'flag:name': 'France', country: 'BE' }), null],
    ])
  })

  test('an old, disputed or unlike flag is not found by name, subject or country', async () => {
    await flies([
      [{ 'flag:name': 'Northern Ireland' }, null],
      [type('national', { 'flag:name': 'Northern Ireland', country: 'GB' }), null],
      [type('national', { 'flag:name': 'South Vietnam' }), null],
      [type('national', { subject: 'Soviet Union', 'subject:wikidata': 'Q15180' }), null],
      [type('national', { country: 'AF' }), null],
      [type('historic', { subject: 'Germany' }), null],
      [{ 'flag:name': 'Betsy Ross flag', subject: 'United States', 'subject:wikidata': 'Q30', country: 'US' }, null],
      // Its own flag is not known, only that of the country it belongs to.
      [type('national', { country: 'CC' }), null],
    ])
  })

  test('a country alone is its national flag and no other', async () => {
    await flies([
      [{}, null],
      [type('national'), null],
      [type('national', { country: ' fr ' }), 'FR'],
      [{ country: 'US' }, 'US'],
      [{ country: 'DE-BB' }, null],
      [type('regional', { country: 'DE-BB' }), 'DE-BB'],
      [type('regional', { country: 'US' }), null],
      [type('advertising', { country: 'US' }), null],
      [type('advertising', { 'flag:wikidata': 'Q64300176', 'flag:name': "McDonald's" }), null],
      [type('national', { country: 'US', 'not:flag:wikidata': ' Q1 ; Q42537 ' }), null],
      [type('national', { country: 'VA', 'not:flag:wikidata': 'Q79198' }), null],
    ])
  })

  test('only what is served as a flagpole has a flag', async () => {
    const both = { man_made: 'flagpole', country: 'US' }
    expect(await fields({ ...both, emergency: 'fire_hydrant' }, 'street_objects_live')).toEqual({ kind: 'hydrant' })
    expect(await fields({ ...both, amenity: 'post_box' }, 'street_objects_live')).toEqual({ kind: 'post_box' })
    expect(await fields(both, 'street_objects_live')).toEqual({ kind: 'flagpole', flag: 'US' })
  })

  test('bike parking says how many it holds, and lockers and sheds are not racks', async () => {
    const of = (tags: Tags) => fields({ amenity: 'bicycle_parking', ...tags })
    expect(await of({ capacity: '12', bicycle_parking: 'stands' })).toEqual({ kind: 'bicycle_parking', form: 'stands', capacity: 12 })
    expect(await of({ capacity: '6', bicycle_parking: 'wide-stands' })).toEqual({ kind: 'bicycle_parking', form: 'wide_stands', capacity: 6 })
    for (const bicycle_parking of ['staple', 'inverted_u', 'hoop']) expect((await of({ bicycle_parking })).form).toBe('stands')
    for (const capacity of ['0', '1000', '10-20', 'many', '2.5']) expect(await of({ capacity })).toEqual({ kind: 'bicycle_parking' })
    expect(await of({ bicycle_parking: 'lockers', capacity: '8' })).toEqual({ kind: 'bicycle_lockers', capacity: 8 })
    expect(await of({ bicycle_parking: 'shed', capacity: '20', covered: 'yes' })).toEqual({ kind: 'bicycle_shed', capacity: 20 })
    for (const bicycle_parking of ['building', 'floor']) {
      await directions({ tags: { amenity: 'bicycle_parking', bicycle_parking }, at: [[0, 0]] })
      expect(await sql`SELECT kind FROM street_furniture_live`).toHaveLength(0)
    }
    // Both are turned to their path as a rack is.
    await directions({ tags: { amenity: 'bicycle_parking', bicycle_parking: 'lockers' }, at: [[0, 0]] }, path)
    expect((await sql`SELECT direction FROM street_furniture_live WHERE kind = 'bicycle_lockers'`)[0].direction).toBe('180')
  })

  test('a rack says how far a row of it may reach, and has its back to the wall it hangs on', async () => {
    const rack = (tags: Tags = {}): Feature => ({ tags: { amenity: 'bicycle_parking', ...tags }, at: [[0, 0]] })
    const of = async (...features: Feature[]) => {
      await directions(...features)
      return (await sql`SELECT direction, room FROM street_furniture_live WHERE kind LIKE 'bicycle%'`)[0]
    }
    expect((await of(rack(), path)).room).toBeNull()
    // It faces south, so its row runs east and west.
    expect((await of(rack(), path, box(3, -4, 10, 10, { building: 'yes' }))).room).toBeCloseTo(3)
    expect((await of(rack({ direction: 'E' }), path, line({ barrier: 'fence' }, [-9, 4], [9, 4]))).room).toBeCloseTo(4)
    for (const beside of [
      box(-5, 1, 10, 10, { building: 'yes' }),
      box(3, -4, 10, 10, { building: 'roof' }),
      box(8, -4, 10, 10, { building: 'yes' }),
      line({ barrier: 'kerb' }, [2, -4], [2, 4]),
    ]) expect((await of(rack(), path, beside)).room).toBeNull()
    // Of a wall north of it and a path to the east, loops take the wall.
    const way = line({ highway: 'footway' }, [4, -30], [4, 30])
    const wall = box(-5, 1, 10, 10, { building: 'yes' })
    expect((await of(rack({ bicycle_parking: 'wall_loops' }), way, wall)).direction).toBe('180')
    expect((await of(rack({ bicycle_parking: 'stands' }), way, wall)).direction).toBe('90')
  })

  test('rack clearance can use the obstacle index even for a hedge', async () => {
    await directions(bench({ amenity: 'bicycle_parking', direction: 'N' }),
      line({ barrier: 'hedge' }, [3, -4], [3, 4]))
    const indexes = readFileSync(join(import.meta.dir, 'create-detail-indexes.sql'), 'utf8')
    const name = 'geo_places_rack_obstacles_geom_idx'
    const ddl = indexes.split(';').find(statement => statement.includes(name))
    expect(ddl).toBeDefined()
    await sql.unsafe(ddl!)
    await sql.begin(async tx => {
      // A tiny fixture normally prefers a sequential scan. Check that Postgres
      // can prove the view implies the partial index predicate.
      await tx`SET LOCAL enable_seqscan = off`
      await tx`SET LOCAL jit = off`
      const plan = await tx`EXPLAIN SELECT room FROM street_furniture_live`
      expect(plan.some(row => row['QUERY PLAN'].includes(name))).toBe(true)
      const [rack] = await tx`SELECT room FROM street_furniture_live`
      expect(rack.room).toBeCloseTo(3)
    })
  })

  test('fountains keep their own tags as mapped, and gain a colour', async () => {
    const tags = { amenity: 'fountain', material: 'Carrara marble', height: '12 ft', lit: 'yes', colour: 'White' }
    expect(await fields(tags)).toEqual({ kind: 'fountain', material: 'Carrara marble', height: expect.closeTo(3.66), lit: 'yes', colour: '#ffffff' })
    const [row] = await (async () => { await directions(box(0, 0, 8, 8, tags)); await sql`UPDATE geo_places SET area_m2 = 64`; return sql`SELECT * FROM street_furniture_live` })()
    expect([row.kind, row.material, row.colour, row.form]).toEqual(['fountain_basin', 'Carrara marble', '#ffffff', null])
  })

  test('a dumpster has its back to a wall, else its front to where the truck comes', async () => {
    const bin = (tags: Tags = {}): Feature => ({ tags: { amenity: 'waste_disposal', ...tags }, at: [[0, 0]] })
    const alley = line({ highway: 'service' }, [-30, -20], [30, -20])
    const of = (...f: Feature[]) => directionsOf('waste_disposal', ...f)
    expect(await of(bin(), alley)).toEqual(['180'])
    // A carriageway goes before a nearer path, and a wall behind before both.
    expect(await of(bin(), alley, line({ highway: 'footway' }, [-30, 4], [30, 4]))).toEqual(['180'])
    for (const tags of [{ barrier: 'wall' }, { barrier: 'fence' }]) {
      expect(await of(bin(), alley, line(tags, [1.2, -9], [1.2, 9]))).toEqual(['270'])
    }
    expect(await of(bin(), alley, box(-9, 1.5, 18, 9, { building: 'yes' }))).toEqual(['180'])
    // Grass behind says nothing, as it does for a bench.
    expect(await of(bin(), line({ highway: 'service' }, [-30, 8], [30, 8]), box(-9, 1, 18, 9, { landuse: 'grass' }))).toEqual(['0'])
    expect(await of(bin({ direction: 'W' }), alley)).toEqual(['W'])
    expect(await of(bin())).toEqual([''])
    // One mapped as an area faces across its length; a shed for them is a building.
    const pen = (tags: Tags = {}) => box(-3, -1, 6, 2, { amenity: 'waste_disposal', ...tags })
    expect(await of(pen(), alley)).toEqual(['180'])
    expect(await of(pen({ building: 'shed' }), alley)).toEqual([])
    expect(await of(box(-30, -9, 60, 18, { amenity: 'waste_disposal' }), alley)).toEqual([])
  })

  test('nothing but benches turns its back on what is behind it', async () => {
    await directions(bench(), path, box(-5, 1, 10, 3, { natural: 'water' }))
    await sql`UPDATE geo_places SET tags = '{"amenity": "bicycle_parking"}' WHERE tags->>'amenity' = 'bench'`
    const [row] = await sql`SELECT direction FROM street_furniture_live`
    expect(row.direction).toBe('180')
  })
})
