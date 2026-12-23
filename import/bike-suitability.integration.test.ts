/**
 * Scores synthetic ways with the bike suitability functions.
 *
 * Run: BARRELMAN_INTEGRATION_TESTS=1 DATABASE_URL=postgresql://barrelman:barrelman@localhost:5434/scratch \
 *      bun test import/bike-suitability.integration.test.ts
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import postgres from 'postgres'
import { readFileSync } from 'fs'
import { join } from 'path'

const DATABASE_URL = process.env.BARRELMAN_INTEGRATION_TESTS ? process.env.DATABASE_URL : undefined
const SCHEMA = 'bike_suitability_test'

const run = DATABASE_URL ? describe : describe.skip
let sql: postgres.Sql

type Tags = Record<string, string>

const score = async (tags: Tags) =>
  (await sql`SELECT bike_suitability_score(${sql.json(tags)}::jsonb, bike_facility(${sql.json(tags)}::jsonb)) AS s`)[0].s as number
const facility = async (tags: Tags) =>
  (await sql`SELECT bike_facility(${sql.json(tags)}::jsonb) AS f`)[0].f as string
const rideable = async (tags: Tags) =>
  (await sql`SELECT bike_rideable(${sql.json(tags)}::jsonb) AS r`)[0].r as boolean

const arterial = { highway: 'primary', lanes: '4', maxspeed: '35 mph' }

run('bike suitability', () => {
  beforeAll(async () => {
    sql = postgres(DATABASE_URL!, { max: 1, onnotice: () => {}, connection: { search_path: `${SCHEMA}, public` } })
    const ddl = readFileSync(join(import.meta.dir, 'create-bike-suitability.sql'), 'utf8')
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};
      CREATE TABLE ${SCHEMA}.geo_places (osm_id bigint, name text, geom_type text, tags jsonb, geom geometry(Geometry, 4326));
      ${ddl.slice(0, ddl.indexOf('DROP VIEW'))}`)
  })

  afterAll(async () => {
    await sql?.unsafe(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await sql?.end()
  })

  test('separation from traffic ranks the same arterial', async () => {
    const track = await score({ ...arterial, 'cycleway:right': 'track' })
    const buffered = await score({ ...arterial, 'cycleway:right': 'lane', 'cycleway:right:buffer': 'yes' })
    const lane = await score({ ...arterial, 'cycleway:both': 'lane' })
    const sharrow = await score({ ...arterial, cycleway: 'shared_lane' })
    const none = await score(arterial)
    expect(track).toBeGreaterThan(buffered)
    expect(buffered).toBeGreaterThan(lane)
    expect(lane).toBeGreaterThan(sharrow)
    expect(sharrow).toBeGreaterThan(none)
    expect(none).toBeLessThan(35)
    expect(track).toBeGreaterThanOrEqual(85)
  })

  test('a kerb or posts make a painted lane protected', async () => {
    expect(await facility({ ...arterial, 'cycleway:left': 'lane', 'cycleway:left:separation': 'flex_post' })).toBe('track')
  })

  test('speed and lanes raise stress', async () => {
    const quiet = await score({ highway: 'residential', maxspeed: '20 mph' })
    const fast = await score({ highway: 'residential', maxspeed: '35 mph' })
    const wide = await score({ highway: 'residential', maxspeed: '35 mph', lanes: '4' })
    expect(quiet).toBeGreaterThan(fast)
    expect(fast).toBeGreaterThan(wide)
    expect(quiet).toBeGreaterThanOrEqual(80)
  })

  test('an untagged limit falls back to the class', async () => {
    expect(await score({ highway: 'residential' })).toBeGreaterThan(await score({ highway: 'secondary' }))
  })

  test('a rough surface costs points on a car-free path', async () => {
    const paved = await score({ highway: 'cycleway', surface: 'asphalt' })
    const gravel = await score({ highway: 'cycleway', surface: 'gravel' })
    const rutted = await score({ highway: 'cycleway', surface: 'gravel', smoothness: 'very_bad' })
    expect(paved).toBe(100)
    expect(paved).toBeGreaterThan(gravel)
    expect(gravel).toBeGreaterThan(rutted)
  })

  test('sharing with pedestrians costs less when segregated', async () => {
    const shared = await score({ highway: 'footway', bicycle: 'yes' })
    const segregated = await score({ highway: 'path', bicycle: 'designated', segregated: 'yes' })
    expect(segregated).toBeGreaterThan(shared)
  })

  test('parked cars beside a painted lane cost points', async () => {
    const lane = { highway: 'secondary', maxspeed: '25 mph', 'cycleway:right': 'lane' }
    expect(await score({ ...lane, 'parking:right': 'lane' })).toBeLessThan(await score(lane))
  })

  test('a steep grade costs points', async () => {
    expect(await score({ highway: 'residential', incline: '12%' })).toBeLessThan(await score({ highway: 'residential' }))
  })

  test('ways bikes cannot ride are left off', async () => {
    expect(await rideable({ highway: 'motorway' })).toBe(false)
    expect(await rideable({ highway: 'primary', bicycle: 'no' })).toBe(false)
    expect(await rideable({ highway: 'footway', footway: 'sidewalk' })).toBe(false)
    expect(await rideable({ highway: 'service', service: 'driveway' })).toBe(false)
    expect(await rideable({ highway: 'residential', access: 'private' })).toBe(false)
    expect(await rideable({ highway: 'footway', bicycle: 'yes' })).toBe(true)
    expect(await rideable({ highway: 'residential' })).toBe(true)
  })

  test('scores stay within 0-100', async () => {
    expect(await score({ highway: 'trunk', lanes: '8', maxspeed: '65 mph', hgv: 'designated' })).toBe(0)
    expect(await score({ highway: 'cycleway', lit: 'yes' })).toBe(100)
  })

  describe('crossing a busier street', () => {
    const side = { highway: 'residential' }
    const node = [-80.84, 35.25]
    const line = (...pts: number[][]) =>
      `LINESTRING(${pts.map(([dx, dy]) => `${node[0] + dx} ${node[1] + dy}`).join(',')})`
    const across = line([-0.001, 0], [0, 0], [0.001, 0])
    const along = line([0, -0.001], [0, 0], [0, 0.001])

    /** The score where way 1 crosses, or undefined where it crosses nothing busier. */
    const crossing = async (ways: [Tags, string][], control?: Tags, metresAway = 0) => {
      await sql`TRUNCATE geo_places`
      for (const [i, [tags, wkt]] of ways.entries()) {
        await sql`INSERT INTO geo_places VALUES (${i + 1}, ${tags.name ?? null}, 'line', ${sql.json(tags)}, ST_GeomFromText(${wkt}, 4326))`
      }
      if (control) {
        const point = `POINT(${node[0]} ${node[1] + metresAway / 111320})`
        await sql`INSERT INTO geo_places VALUES (100, NULL, 'point', ${sql.json(control)}, ST_GeomFromText(${point}, 4326))`
      }
      const rows = await sql`SELECT score FROM bike_crossings(ST_MakeEnvelope(-80.85, 35.24, -80.83, 35.26, 4326)) WHERE osm_id = 1`
      return rows[0]?.score as number | undefined
    }

    test('scores below the quiet street, and worse the busier the road', async () => {
      const tertiary = await crossing([[side, across], [{ highway: 'tertiary', maxspeed: '35 mph', cycleway: 'lane' }, along]])
      const primary = await crossing([[side, across], [arterial, along]])
      expect(tertiary!).toBeLessThan(await score(side) - 15)
      expect(primary!).toBeLessThan(tertiary!)
    })

    test('signals protect more than an all-way stop, which protects more than nothing', async () => {
      const ways: [Tags, string][] = [[side, across], [arterial, along]]
      const open = await crossing(ways)
      const stop = await crossing(ways, { highway: 'stop', stop: 'all' }, 10)
      const signals = await crossing(ways, { highway: 'traffic_signals' }, 20)
      expect(stop!).toBeGreaterThan(open!)
      expect(signals!).toBeGreaterThan(stop!)
      expect(signals!).toBeLessThan(await score(side))
    })

    test('a side-street stop or a far signal protects nothing', async () => {
      const ways: [Tags, string][] = [[side, across], [arterial, along]]
      const open = await crossing(ways)
      expect(await crossing(ways, { highway: 'stop', direction: 'backward' }, 10)).toBe(open)
      expect(await crossing(ways, { highway: 'traffic_signals' }, 60)).toBe(open)
    })

    test('counts where both streets are split at the junction', async () => {
      const halves = (tags: Tags, a: number[], b: number[]): [Tags, string][] =>
        [[tags, line(a, [0, 0])], [tags, line([0, 0], b)]]
      expect(await crossing([
        ...halves(side, [-0.001, 0], [0.001, 0]), ...halves(arterial, [0, -0.001], [0, 0.001]),
      ])).toBeDefined()
    })

    test('leaves out a side street that ends where the busier one divides', async () => {
      const main = { ...arterial, name: 'Main Street' }
      const carriageway = { ...main, lanes: '2', oneway: 'yes' }
      expect(await crossing([
        [side, line([-0.001, 0], [0, 0])], [main, line([0, -0.001], [0, 0])],
        [carriageway, line([0, 0], [0, 0.001])], [{ ...carriageway, lanes: '1' }, line([0.0001, 0.001], [0, 0])],
      ])).toBeUndefined()
    })

    test('leaves out a side street that ends there, the busier street and a bridge over it', async () => {
      expect(await crossing([[side, line([-0.001, 0], [0, 0])], [arterial, along]])).toBeUndefined()
      expect(await crossing([[arterial, along], [side, across]])).toBeUndefined()
      expect(await crossing([[side, line([-0.001, 0], [0.001, 0])], [arterial, along]])).toBeUndefined()
    })
  })
})
