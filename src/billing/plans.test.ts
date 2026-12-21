/**
 * Tests for credit pricing, plan lookup and path→group classification.
 *
 * `groupForPath` decides what every request costs, so a path falling into the
 * wrong group is a billing error. The overlapping-prefix cases are the ones
 * that actually bite.
 */
import { describe, test, expect } from 'bun:test'
import {
  ADMIN_SCOPE,
  ALL_SCOPES,
  allPlans,
  CREDIT_COSTS,
  creditCost,
  DEFAULT_PLAN,
  getPlan,
  groupForPath,
  isPlanId,
  isValidScope,
  includedPricePerThousand,
  listPlans,
  overagePerThousand,
  PLANS,
  planForProductId,
  publicPlan,
  purchasablePlans,
  scopeAllows,
  scopeAllowsAdmin,
  tileRequestsPerMinute,
  type EndpointGroup,
} from './plans'

describe('credit costs', () => {
  test('every endpoint group has a positive integer cost', () => {
    for (const [group, cost] of Object.entries(CREDIT_COSTS)) {
      expect(Number.isInteger(cost)).toBe(true)
      expect(cost).toBeGreaterThan(0)
      expect(creditCost(group as EndpointGroup)).toBe(cost)
    }
  })

  test('prices expensive engines above cheap reads', () => {
    // A tile is one indexed read; an isochrone fans out to hundreds of routing
    // calls. If this ordering ever inverts, the pricing is wrong.
    expect(CREDIT_COSTS.tiles).toBeLessThan(CREDIT_COSTS.geocode)
    expect(CREDIT_COSTS.geocode).toBeLessThan(CREDIT_COSTS.search)
    expect(CREDIT_COSTS.search).toBeLessThan(CREDIT_COSTS.routing)
    expect(CREDIT_COSTS.routing).toBeLessThan(CREDIT_COSTS.transit)
    expect(CREDIT_COSTS.transit).toBeLessThan(CREDIT_COSTS.isochrone)
  })

  test('the geocode-to-tile ratio sits inside the market range', () => {
    // Mapbox prices geocoding at roughly 3x a vector tile, Stadia at 20x.
    // Landing outside that band means either giving geocoding away or
    // charging more than the incumbents for it.
    const ratio = CREDIT_COSTS.geocode / CREDIT_COSTS.tiles
    expect(ratio).toBeGreaterThanOrEqual(3)
    expect(ratio).toBeLessThanOrEqual(20)
  })
})

describe('groupForPath', () => {
  test.each([
    ['/search', 'search'],
    ['/autocomplete?q=x', 'search'],
    ['/place/node/123', 'places'],
    ['/brands?q=star', 'places'],
    ['/contains?lat=1&lng=2', 'spatial'],
    ['/building?lat=1&lng=2', 'spatial'],
    ['/children?id=node/1', 'spatial'],
    ['/geocode/reverse', 'geocode'],
    ['/tiles/pois/12/1/2', 'tiles'],
    ['/route?from=a&to=b', 'routing'],
    ['/graphhopper/route', 'routing'],
    ['/isochrone?lat=1', 'isochrone'],
    ['/transit/departures', 'transit'],
    ['/gbfs/stations', 'transit'],
  ])('%s → %s', (path, expected) => {
    expect(groupForPath(path)).toBe(expected as EndpointGroup)
  })

  test('is case-insensitive', () => {
    expect(groupForPath('/Search')).toBe('search')
    expect(groupForPath('/TILES/x/1/2/3')).toBe('tiles')
  })

  test('leaves unmetered paths unclassified', () => {
    for (const path of ['/health', '/docs', '/console/keys', '/auth/session', '/account/keys', '/admin/jobs']) {
      expect(groupForPath(path)).toBeNull()
    }
  })

  test('classifies /route without capturing /routes-like siblings into transit', () => {
    // `/route` and `/transit` both plausibly match a naive rule; ordering in
    // the classifier is what keeps them apart.
    expect(groupForPath('/route')).toBe('routing')
    expect(groupForPath('/transit/route')).toBe('transit')
  })
})

describe('getPlan', () => {
  test('returns the named plan', () => {
    expect(getPlan('developer').id).toBe('developer')
    expect(getPlan('scale').id).toBe('scale')
  })

  test('falls back to free for unknown, null and undefined', () => {
    expect(getPlan('nonsense').id).toBe(DEFAULT_PLAN)
    expect(getPlan(null).id).toBe(DEFAULT_PLAN)
    expect(getPlan(undefined).id).toBe(DEFAULT_PLAN)
  })
})

describe('plan definitions', () => {
  test('free never incurs overage', () => {
    // Nobody should be able to run up a bill on a plan they did not pay for:
    // the free tier stops dead at its allowance.
    expect(PLANS.free!.overageAllowed).toBe(false)
    expect(PLANS.free!.overageMicrosPerCredit).toBe(0)
    expect(PLANS.free!.priceCents).toBe(0)
  })

  test('free is evaluation-only, and every paid plan permits commercial use', () => {
    expect(PLANS.free!.commercialUse).toBe(false)
    for (const plan of listPlans().filter((p) => p.priceCents > 0 || p.contactOnly)) {
      expect(plan.commercialUse).toBe(true)
    }
  })

  test('paid plans allow overage and price it', () => {
    for (const plan of listPlans().filter((p) => p.id !== 'free')) {
      expect(plan.overageAllowed).toBe(true)
      expect(plan.overageMicrosPerCredit).toBeGreaterThan(0)
    }
  })

  test('allowances and rate limits move monotonically with rank', () => {
    const ordered = listPlans()
    for (let i = 1; i < ordered.length; i += 1) {
      expect(ordered[i]!.monthlyCredits).toBeGreaterThan(ordered[i - 1]!.monthlyCredits)
      expect(ordered[i]!.requestsPerMinute).toBeGreaterThan(ordered[i - 1]!.requestsPerMinute)
    }
  })

  test('a bigger plan is never more expensive per credit', () => {
    // Both for included credits and for overage. A pricing edit that inverts
    // either would mean upgrading raises someone's unit cost.
    const paid = listPlans().filter((p) => p.priceCents > 0)
    for (let i = 1; i < paid.length; i += 1) {
      expect(includedPricePerThousand(paid[i]!)).toBeLessThan(includedPricePerThousand(paid[i - 1]!))
    }

    const metered = listPlans().filter((p) => p.overageAllowed)
    for (let i = 1; i < metered.length; i += 1) {
      expect(metered[i]!.overageMicrosPerCredit).toBeLessThanOrEqual(metered[i - 1]!.overageMicrosPerCredit)
    }
  })

  test('overage is close to the included rate, not punitive', () => {
    // An earlier draft charged ten times the included rate, which penalises
    // exactly the customer growing into the next plan. Keep it within 2x.
    for (const plan of listPlans().filter((p) => p.priceCents > 0)) {
      const included = includedPricePerThousand(plan)
      expect(overagePerThousand(plan)).toBeLessThanOrEqual(included * 2)
      expect(overagePerThousand(plan)).toBeGreaterThan(0)
    }
  })

  test('enterprise is not purchasable without talking to anyone', () => {
    expect(PLANS.enterprise!.contactOnly).toBe(true)
    expect(purchasablePlans().map((p) => p.id)).toEqual(['developer', 'business', 'scale'])
  })

  test('the free allowance is competitive with the market', () => {
    // Stadia gives 200k credits free, MapTiler 100k requests. A free tier well
    // below that reads as a demo rather than something to build against.
    expect(PLANS.free!.monthlyCredits).toBeGreaterThanOrEqual(100_000)
  })

  test('listPlans is sorted by rank', () => {
    const ranks = listPlans().map((p) => p.rank)
    expect(ranks).toEqual([...ranks].sort((a, b) => a - b))
  })
})

/**
 * The demo plan is the one place the API is served without charging for it, so
 * the tests here are about containment: who can end up on it, where it can be
 * seen, and what still bounds it once billing does not.
 */
describe('the demo plan', () => {
  test('is unmetered, and so is the only other internal plan', () => {
    const unmetered = allPlans().filter((plan) => !plan.metered)
    expect(unmetered.map((p) => p.id)).toEqual(['first-party', 'demo'])
    // Both are operator-assigned. Nothing a customer can reach is unmetered.
    expect(unmetered.every((plan) => plan.internal)).toBe(true)
  })

  test('is invisible to every customer-facing surface', () => {
    // listPlans backs the pricing page, the plan picker and the product sync.
    // Excluding it there rather than at each call site is what makes "cannot be
    // bought" a property of the plan rather than of three separate callers.
    expect(listPlans().map((p) => p.id)).not.toContain('demo')
    expect(purchasablePlans().map((p) => p.id)).not.toContain('demo')
    expect(allPlans().map((p) => p.id)).toContain('demo')
  })

  test('has no billing product, so no subscription can land on it', () => {
    for (const plan of allPlans().filter((p) => p.internal)) {
      expect(plan.polarProductEnv).toBeUndefined()
    }
  })

  test('bounds each visitor separately, and everybody together', () => {
    const demo = PLANS.demo!
    expect(demo.requestsPerMinutePerIp).toBeGreaterThan(0)
    // One visitor must not be able to consume the account's whole budget: that
    // is the failure this layer exists to prevent.
    expect(demo.requestsPerMinutePerIp!).toBeLessThan(demo.requestsPerMinute)
  })

  test('leaves one visitor room for real use of a map', () => {
    // A MapLibre view is thirty to sixty tile requests. A limit below that
    // would break the demo it exists to protect.
    expect(PLANS.demo!.requestsPerMinutePerIp!).toBeGreaterThanOrEqual(120)
  })

  test('cannot start billing by accident', () => {
    // Unmetered, so the allowance is never read. Zero rather than a plausible
    // number, so flipping `metered` on would fail loudly instead of granting a
    // silent allowance nobody chose.
    expect(PLANS.demo!.monthlyCredits).toBe(0)
    expect(PLANS.demo!.overageAllowed).toBe(false)
  })

  test('is not commercial-use, and is not the fallback for an unknown plan', () => {
    expect(PLANS.demo!.commercialUse).toBe(false)
    expect(getPlan('nonexistent').id).toBe('free')
  })
})

/**
 * The plan an operator's own application sits on. The tests are about the same
 * thing the demo's are: containment — who can end up here, and what it means.
 */
describe('the first-party plan', () => {
  const firstParty = PLANS['first-party']!

  test('is the only unthrottled plan', () => {
    expect(allPlans().filter((p) => p.unthrottled).map((p) => p.id)).toEqual(['first-party'])
  })

  test('cannot be bought, chosen, or landed on by a subscription', () => {
    expect(firstParty.internal).toBe(true)
    expect(listPlans().map((p) => p.id)).not.toContain('first-party')
    expect(purchasablePlans().map((p) => p.id)).not.toContain('first-party')
    expect(firstParty.polarProductEnv).toBeUndefined()
  })

  test('is not the fallback for an unknown plan', () => {
    // Ranked below free, so nothing drifts onto unlimited access by default.
    expect(firstParty.rank).toBeLessThan(PLANS.free!.rank)
    expect(getPlan('nonexistent').id).toBe('free')
    expect(getPlan(undefined).unthrottled).toBeUndefined()
  })

  test('cannot start billing by accident', () => {
    expect(firstParty.monthlyCredits).toBe(0)
    expect(firstParty.overageAllowed).toBe(false)
  })

  test('keeps a plausible rate limit behind the flag', () => {
    // Clearing `unthrottled` must fall back to a sane ceiling, not to none.
    expect(firstParty.requestsPerMinute).toBeGreaterThan(0)
  })
})

describe('the tile limit', () => {
  /**
   * One map view is thirty to sixty tiles, so a ceiling shaped for API calls is
   * a few seconds of panning. A tile is also the cheapest thing on the list, so
   * the credit allowance — not the rate ceiling — is the real budget for it.
   */
  test('is a generous multiple of the plan\'s own rate limit', () => {
    for (const plan of listPlans()) {
      expect(tileRequestsPerMinute(plan)).toBeGreaterThanOrEqual(plan.requestsPerMinute * 10)
    }
  })

  test('is published alongside the plan, so no client recomputes it', () => {
    const free = publicPlan(getPlan('free'))

    expect(free.tileRequestsPerMinute).toBe(tileRequestsPerMinute(getPlan('free')))
    expect(free.overagePerThousand).toBe(0)
  })
})

describe('isPlanId', () => {
  test('accepts real plans including internal ones, and rejects anything else', () => {
    expect(isPlanId('free')).toBe(true)
    expect(isPlanId('demo')).toBe(true)
    expect(isPlanId('platinum')).toBe(false)
    // Guards the admin endpoint against prototype keys reaching setPlan.
    expect(isPlanId('constructor')).toBe(false)
    expect(isPlanId('toString')).toBe(false)
  })
})

describe('planForProductId', () => {
  test('returns null when no product ids are configured', () => {
    expect(planForProductId('prod_not_configured')).toBeNull()
  })

  test('maps a configured product id back to its plan', () => {
    const saved = process.env.POLAR_DEVELOPER_PRODUCT_ID
    process.env.POLAR_DEVELOPER_PRODUCT_ID = 'prod_dev_123'
    try {
      expect(planForProductId('prod_dev_123')?.id).toBe('developer')
      expect(planForProductId('prod_other')).toBeNull()
    } finally {
      if (saved === undefined) delete process.env.POLAR_DEVELOPER_PRODUCT_ID
      else process.env.POLAR_DEVELOPER_PRODUCT_ID = saved
    }
  })
})

describe('scopes', () => {
  test('a wildcard key may call every group', () => {
    for (const group of Object.keys(CREDIT_COSTS) as EndpointGroup[]) {
      expect(scopeAllows(['*'], group)).toBe(true)
    }
  })

  test('a narrow key may call only its groups', () => {
    expect(scopeAllows(['tiles', 'search'], 'tiles')).toBe(true)
    expect(scopeAllows(['tiles', 'search'], 'search')).toBe(true)
    // The point of a narrow key: a tile key embedded in a web map cannot be
    // used to run up an isochrone bill.
    expect(scopeAllows(['tiles', 'search'], 'isochrone')).toBe(false)
    expect(scopeAllows(['tiles'], 'routing')).toBe(false)
  })

  test('an empty scope list allows nothing', () => {
    expect(scopeAllows([], 'search')).toBe(false)
  })

  test('isValidScope accepts the wildcard, every group and admin, and nothing else', () => {
    expect(isValidScope('*')).toBe(true)
    for (const group of Object.keys(CREDIT_COSTS)) expect(isValidScope(group)).toBe(true)
    expect(isValidScope(ADMIN_SCOPE)).toBe(true)
    expect(isValidScope('nonsense')).toBe(false)
    expect(isValidScope('')).toBe(false)
  })

  test('ALL_SCOPES covers the wildcard, each group and admin, exactly once', () => {
    expect(new Set(ALL_SCOPES).size).toBe(ALL_SCOPES.length)
    expect(ALL_SCOPES).toContain('*')
    expect(ALL_SCOPES).toContain(ADMIN_SCOPE)
    expect(ALL_SCOPES.length).toBe(Object.keys(CREDIT_COSTS).length + 2)
  })

  // The whole point of retiring BARRELMAN_ADMIN_KEY was to stop a data
  // credential being an administrative one. `*` is the DEFAULT for a key
  // created with no scopes, so if it ever granted admin every existing key
  // would silently become an administrator.
  test('the wildcard never grants admin', () => {
    expect(scopeAllowsAdmin(['*'])).toBe(false)
    expect(scopeAllowsAdmin([])).toBe(false)
    expect(scopeAllowsAdmin(['search', 'tiles'])).toBe(false)
    expect(scopeAllowsAdmin([ADMIN_SCOPE])).toBe(true)
    expect(scopeAllowsAdmin(['*', ADMIN_SCOPE])).toBe(true)
  })

  test('admin is not a billing group, so it grants no data access', () => {
    for (const group of Object.keys(CREDIT_COSTS)) {
      expect(scopeAllows([ADMIN_SCOPE], group as never)).toBe(false)
    }
  })
})

describe('overage spend caps', () => {
  test('every plan that allows overage either caps it or is contractual', () => {
    for (const plan of listPlans().filter((p) => p.overageAllowed)) {
      // 0 means uncapped, which is only defensible when the volume is
      // negotiated rather than discovered at runtime.
      if (plan.overageCapMultiple === 0) expect(plan.contactOnly).toBe(true)
      else expect(plan.overageCapMultiple).toBeGreaterThan(0)
    }
  })

  test('free has no cap because it has no overage', () => {
    expect(PLANS.free!.overageAllowed).toBe(false)
    expect(PLANS.free!.overageCapMultiple).toBe(0)
  })

  test('a capped plan bounds the worst-case bill to something explicable', () => {
    // The cap exists so a compromised key cannot run an unbounded bill. Express
    // that as a number: the ceiling on a cycle, in dollars.
    for (const plan of listPlans().filter((p) => p.overageAllowed && p.overageCapMultiple > 0)) {
      const capCredits = plan.overageCapMultiple * plan.monthlyCredits
      const worstCaseDollars = (capCredits * plan.overageMicrosPerCredit) / 1_000_000
      expect(worstCaseDollars).toBeGreaterThan(0)
      // Sanity: the worst case should be a multiple of the subscription, not
      // hundreds of times it.
      expect(worstCaseDollars).toBeLessThan((plan.priceCents / 100) * 20)
    }
  })
})
