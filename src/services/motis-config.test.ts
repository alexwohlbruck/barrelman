/**
 * Tests for the MOTIS config generator's GBFS scoping.
 *
 * `gbfs_systems` is a worldwide catalog and MOTIS polls every feed it is
 * handed, so handing it the catalog makes a single-metro instance pay for a
 * thousand feeds it can never answer a question about — and report itself
 * unhealthy forever, since its health endpoint is an AND over all of them.
 * What is pinned here is which systems the query is allowed to return.
 */
import { describe, test, expect, mock, beforeEach } from 'bun:test'

/** SQL the generator issued, in order. */
let statements: any[] = []
/** What the gtfs_feeds query answers. */
let feedRows: any[] = []

/**
 * Replace only `db`, keeping every other export.
 *
 * Bun's module registry is shared across the whole test process, so a
 * `mock.module` that returns a bare object deletes the module's other exports
 * for every file that loads afterwards — `connection`, which `region-store`
 * imports, among them. That surfaces as `SyntaxError: Export named 'connection'
 * not found` in unrelated suites, and only when the file order puts this one
 * first, which is why it passed locally and took the 0.2.7 release build down.
 */
const actualDb = await import('../db')

mock.module('../db', () => ({
  ...actualDb,
  db: {
    execute: async (query: any) => {
      statements.push(query)
      return sqlText(query).includes('FROM gtfs_feeds') ? feedRows : []
    },
  },
}))

const actualRegions = await import('../config/regions')
let resolved: any

mock.module('../config/regions', () => ({
  ...actualRegions,
  resolveRegions: async () => resolved,
}))

const { generateMotisConfig, getGbfsStreetArea } = await import('./gtfs.service')

/**
 * Split a drizzle statement into its literal SQL and its bound values.
 *
 * The scope clause is built as a nested `sql` fragment and joined, so the
 * chunks arrive as a tree: a StringChunk holds an array of literal SQL, a
 * nested statement holds its own `queryChunks`, and anything else is a value
 * on its way to a parameter.
 */
function split(node: any, out = { text: [] as string[], values: [] as any[] }) {
  if (node == null) return out
  if (Array.isArray(node.value)) out.text.push(...node.value)
  else if (Array.isArray(node.queryChunks)) for (const c of node.queryChunks) split(c, out)
  else out.values.push(node)
  return out
}

const bound = (stmt: any) => split(stmt).values
const sqlText = (stmt: any) => split(stmt).text.join(' ')

const gbfsQuery = () => statements.find((s) => sqlText(s).includes('gbfs_systems'))

describe('GBFS feeds in the MOTIS config', () => {
  beforeEach(() => {
    statements = []
  })

  test('is scoped to each imported region, not their union', async () => {
    // The union of two distant regions is mostly the gap between them, so the
    // boxes go in one at a time.
    resolved = {
      isGlobal: false,
      boxes: [
        [-84.33, 33.83, -75.4, 36.59],
        [-74.6, 40.3, -73.3, 41.4],
      ],
    }

    await generateMotisConfig({ includeGbfs: true })

    const query = gbfsQuery()
    expect(sqlText(query)).toContain('BETWEEN')
    // Every edge of both boxes is bound, and neither is widened into the other.
    expect(bound(query)).toEqual([-84.33, -75.4, 33.83, 36.59, -74.6, -73.3, 40.3, 41.4])
  })

  test('takes the separate areas of a multi-area region, not its outer box', async () => {
    // What resolveRegions hands over for a US region with Hawaii: the areas,
    // never the box around them that also covers Mexico.
    resolved = {
      isGlobal: false,
      boxes: [
        [-125, 24, -66, 50],
        [-161, 18.5, -154, 22.5],
      ],
    }

    await generateMotisConfig({ includeGbfs: true })

    expect(bound(gbfsQuery())).toEqual([-125, -66, 24, 50, -161, -154, 18.5, 22.5])
  })

  test('asks for every system on a global instance', async () => {
    resolved = { isGlobal: true, boxes: [[-180, -90, 180, 90]] }

    await generateMotisConfig({ includeGbfs: true })

    expect(sqlText(gbfsQuery())).not.toContain('BETWEEN')
  })

  test('asks for every system when no region declares a usable box', async () => {
    // Serving no shared mobility at all is the worse failure of the two.
    resolved = { isGlobal: false, boxes: [undefined, []] }

    await generateMotisConfig({ includeGbfs: true })

    expect(sqlText(gbfsQuery())).not.toContain('BETWEEN')
  })

  test('asks for nothing at all when GBFS is off', async () => {
    resolved = { isGlobal: false, boxes: [[-74.6, 40.3, -73.3, 41.4]] }

    await generateMotisConfig({ includeGbfs: false })

    expect(gbfsQuery()).toBeUndefined()
  })
})

describe('the GBFS street area', () => {
  beforeEach(() => {
    statements = []
  })

  test('covers the same systems MOTIS polls, and only their docks inside the region', async () => {
    // A street graph around a system MOTIS never polls is memory spent on
    // nothing; one missing around a system it does poll answers no rental.
    // A stray dock geocoded to another continent would stretch the box over it.
    resolved = { isGlobal: false, boxes: [[-74.6, 40.3, -73.3, 41.4]] }

    await getGbfsStreetArea()

    const box = [-74.6, -73.3, 40.3, 41.4]
    expect(sqlText(statements[0])).toContain('enabled = TRUE')
    // Systems, then the docks margin, then docks, then the free-floating margin.
    expect(bound(statements[0])).toEqual([...box, 0.02, ...box, 0.1])
  })

  test('is null when no system qualifies, so the rebuild builds no street graph', async () => {
    resolved = { isGlobal: false, boxes: [[-74.6, 40.3, -73.3, 41.4]] }

    expect(await getGbfsStreetArea()).toBeNull()
  })
})

describe('GTFS-RT feeds in the MOTIS config', () => {
  test('polls a URL serving several realtime types once', async () => {
    resolved = { isGlobal: true, boxes: [] }
    feedRows = [{
      feed_id: '5',
      rt_urls: [
        { url: 'https://mta.example/bdfm', type: 'tripUpdates' },
        { url: 'https://mta.example/bdfm', type: 'vehiclePositions' },
        { url: 'https://mta.example/alerts', type: 'alerts' },
      ],
    }]

    const yaml = await generateMotisConfig()

    expect(yaml.match(/- url: "https:\/\/mta\.example\/bdfm"/g)).toHaveLength(1)
    expect(yaml).toContain('- url: "https://mta.example/alerts"')
    feedRows = []
  })

  test('gives up on one realtime URL after 15 s, or MOTIS_RT_HTTP_TIMEOUT', async () => {
    resolved = { isGlobal: true, boxes: [] }
    feedRows = [{ feed_id: '5', rt_urls: [{ url: 'https://mta.example/alerts', type: 'alerts' }] }]
    expect(await generateMotisConfig()).toContain('  update_interval: 60\n  http_timeout: 15\n')
    expect(await generateMotisConfig({ rtHttpTimeout: 8 })).toContain('  http_timeout: 8\n')
    feedRows = []
  })

  test('omits rt: when every realtime URL is filtered out', async () => {
    // An empty `rt:` is YAML null, and MOTIS refuses the whole config over it,
    // so one feed like this took transit rebuilds down for every feed.
    resolved = { isGlobal: true, boxes: [] }
    feedRows = [{
      feed_id: '4260',
      rt_urls: [
        { url: 'http://peak.example/TripUpdate.pb', type: 'tripUpdates', unmatched: true },
        { url: 'http://peak.example/VehiclePosition.pb', type: 'vehiclePositions' },
      ],
    }]

    const yaml = await generateMotisConfig()

    expect(yaml).toContain('    "4260":\n')
    expect(yaml).not.toContain('rt:')
    feedRows = []
  })
})

describe('MOTIS memory in the config', () => {
  test('leaves geocoding to Pelias', async () => {
    expect(await generateMotisConfig({ enableStreetRouting: true })).toContain('\ngeocoding: false\n')
  })

  test('caps request threads only when asked', async () => {
    expect(await generateMotisConfig({ threads: 8 })).toContain('server:\n  n_threads: 8\n')
    expect(await generateMotisConfig()).not.toContain('n_threads')
  })

  test('defaults to 60 days and 7-minute transfer footpaths', async () => {
    resolved = { isGlobal: true, boxes: [] }
    feedRows = [{ feed_id: '5', rt_urls: [] }]
    const yaml = await generateMotisConfig()
    expect(yaml).toContain('  num_days: 60\n')
    expect(yaml).toContain('  max_footpath_length: 7\n')
    feedRows = []
  })
})

describe('the licence policy in the MOTIS config', () => {
  const feedQuery = () => statements.find((s) => sqlText(s).includes('FROM gtfs_feeds'))
  const saved = process.env.GTFS_LICENCE_POLICY

  beforeEach(() => {
    statements = []
    resolved = { isGlobal: true, boxes: [] }
  })

  test('reads every feed when the policy is off', async () => {
    delete process.env.GTFS_LICENCE_POLICY
    await generateMotisConfig()
    expect(sqlText(feedQuery())).not.toContain('license_commercial_use_allowed')
  })

  test('leaves out feeds that forbid commercial use or redistribution under `commercial`', async () => {
    process.env.GTFS_LICENCE_POLICY = 'commercial'
    try {
      await generateMotisConfig()
      const text = sqlText(feedQuery())
      expect(text).toContain("license_commercial_use_allowed IS DISTINCT FROM 'no'")
      expect(text).toContain("license_redistribution_allowed IS DISTINCT FROM 'no'")
    } finally {
      if (saved === undefined) delete process.env.GTFS_LICENCE_POLICY
      else process.env.GTFS_LICENCE_POLICY = saved
    }
  })
})
