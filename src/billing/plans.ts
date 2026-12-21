/**
 * What each endpoint costs and what each plan includes.
 *
 * Usage is billed in credits rather than requests because barrelman's endpoints
 * are wildly unequal: a vector tile is a single indexed read, while an
 * isochrone fans out to hundreds of GraphHopper calls and a transit search
 * wakes MOTIS. Charging both as "one request" would either give tiles away at a
 * loss or price routing as if it were free.
 *
 * Costs are integers with the cheapest operation as the unit, so a balance is
 * always exact — no floating-point drift across millions of small charges.
 *
 * The ratios are calibrated against the market rather than invented. Taking a
 * vector tile as 1, Mapbox prices geocoding at ~3× a tile and directions at ~8×;
 * Stadia Maps prices both geocoding and routing at 20×. Barrelman sits between
 * them, which is roughly where the real cost sits too: a geocode is more than a
 * tile read but nowhere near a routing solve.
 */

import { envNumber } from '../config/env'

/**
 * Billing groups. Deliberately coarser than the route list: callers should be
 * able to reason about cost without memorising every path, and a new endpoint
 * in an existing group needs no pricing decision.
 */
export type EndpointGroup =
  | 'tiles'
  | 'places'
  | 'search'
  | 'geocode'
  | 'spatial'
  | 'routing'
  | 'isochrone'
  | 'transit'

/**
 * Unit price per group. Most requests are one unit. Three scale with what they
 * ask for, through the `units` option of `apiAuth()`: a tile per source it
 * reads (a bundle per member), an isochrone per contour, and /match per
 * started hundred points. /isochrone/modes is zero units.
 */
export const CREDIT_COSTS: Record<EndpointGroup, number> = {
  /** One indexed read from PostGIS via Martin, per source. The unit everything else is priced against. */
  tiles: 1,
  /** Point lookups and brand/catalog reads. */
  places: 3,
  /** Containment and children queries — PostGIS spatial joins. */
  spatial: 3,
  /** Forward and reverse geocoding. */
  geocode: 5,
  /** Multi-layer search: full-text, trigram, abbreviation, semantic. */
  search: 6,
  /** Street routing through GraphHopper: /route, /route/*, /graphhopper/route, and /match per 100 points. */
  routing: 12,
  /** Transit routing through MOTIS, including realtime. */
  transit: 20,
  /** Reachability polygons, per contour — one contour fans out to hundreds of routing calls. */
  isochrone: 40,
}

/**
 * Credits for one tile of a named bundle (see config/tile-bundles.ts), where
 * a bundle should not cost its member count. A bundle absent here costs
 * `tiles` × the number of sources it reads, the same as fetching each alone.
 * Empty for now; whether bundles should be discounted is open for review.
 * Tune a bundle's price here and nowhere else.
 */
export const TILE_BUNDLE_CREDITS: Readonly<Record<string, number>> = {}

/** Credits for one tile reading `sourceCount` sources, or the named bundle's own price. */
export function tileCredits(source: string, sourceCount: number): number {
  return TILE_BUNDLE_CREDITS[source] ?? CREDIT_COSTS.tiles * sourceCount
}

export interface Plan {
  id: string
  name: string
  description: string
  /** Credits granted at the start of each calendar month (UTC). */
  monthlyCredits: number
  /** Ceiling on burst traffic, independent of the credit balance. */
  requestsPerMinute: number
  /**
   * Whether requests spend credits.
   *
   * False on the demo plan alone, and the distinction is narrower than it
   * looks: an unmetered plan still authenticates, still checks scopes, still
   * passes every throttle layer, and its usage is still recorded — at zero
   * credits — so it appears in the dashboards and in abuse detection like
   * anyone else's. The only thing it skips is the balance check.
   *
   * This replaces the old `brm_test_…` keys, which any account could mint from
   * the key-creation form. The difference that matters is not the mechanism but
   * who decides: a plan is assigned by an operator, so unmetered access cannot
   * be granted to oneself.
   */
  metered: boolean
  /**
   * Whether requests skip the throttle entirely — every per-minute window and
   * the concurrency caps.
   *
   * Beside `metered` rather than folded into it, because the demo plan is the
   * standing proof that they are different questions: it is unmetered and very
   * much limited. A flag rather than `requestsPerMinute: 0`, because 0 reads
   * as "none" everywhere else in this file and would fail in the dangerous
   * direction if it were ever misread.
   *
   * True only on `first-party`, and that plan is operator-assigned, so this
   * cannot be granted to oneself.
   */
  unthrottled?: boolean
  /**
   * Per-minute ceiling applied to each *source address* using the account,
   * rather than to the account as a whole.
   *
   * For a normal customer the account is the unit of abuse: their traffic comes
   * from their servers and one limit is the right shape. A public demo is the
   * opposite — one account, thousands of unrelated visitors — and an
   * account-wide limit there means the first scraper to arrive denies the hero
   * to everybody else. Bounding each visitor separately is what keeps one bad
   * client from being everyone's problem.
   *
   * `requestsPerMinute` still applies on top, as the ceiling on the account's
   * total spend across all addresses.
   */
  requestsPerMinutePerIp?: number
  /**
   * Assigned by an operator rather than bought. Hidden from the pricing table,
   * the plan picker and the billing provider's product list, so it cannot be
   * selected, checked out, or matched to a subscription by accident.
   */
  internal?: boolean
  /**
   * List price in cents per month. Polar is the source of truth once
   * configured; this is what the pricing page shows when it is not, so a
   * self-hosted or pre-launch instance still renders a sensible table.
   */
  priceCents: number
  /**
   * Whether requests continue past the included allowance, billed as metered
   * overage. Free accounts stop instead, so nobody can run up a bill they did
   * not agree to.
   */
  overageAllowed: boolean
  /**
   * Overage price in micro-dollars per credit — millionths of a dollar, as an
   * integer. Cents per thousand cannot express the rates the market actually
   * charges at the top of the ladder (1.2¢ per 1,000), and money in floats is
   * a bug waiting to happen.
   */
  overageMicrosPerCredit: number
  /**
   * Whether the licence permits commercial use. Free tiers at MapTiler and
   * Stadia are evaluation-only; ours matches, and the pricing table has to say
   * so where someone will actually read it.
   */
  commercialUse: boolean
  /** No self-serve checkout — the plan is negotiated. */
  contactOnly?: boolean
  /** Env var naming the Polar product for this plan; free and enterprise have none. */
  polarProductEnv?: string
  /**
   * Hard ceiling on overage credits per cycle, beyond which requests are
   * refused with a 402 rather than billed.
   *
   * Without one, a leaked key on a plan with overage accrues charges with no
   * upper bound — a Developer key driven at its own rate limit against
   * /isochrone is roughly $1/minute, and the burn-rate detector only runs on
   * the hourly sweep. This is the same "spend limit" control Mapbox and Google
   * expose; a customer who genuinely wants more raises it or moves up a plan.
   *
   * Expressed as a multiple of the included allowance so it scales with the
   * plan. 0 disables the cap.
   */
  overageCapMultiple: number
  /** Ordering for display, and for deciding which plan outranks which. */
  rank: number
}

/**
 * The ladder.
 *
 * Benchmarked against the providers a developer choosing barrelman would
 * otherwise pick. Stadia Maps is the closest comparison — OSM data, weighted
 * credits, the same hard-stop free tier — at $20 for 1M credits, $80 for 7.5M
 * and $250 for 25M, with overage from 3¢ down to 1.5¢ per 1,000. MapTiler is
 * $30 for 500k requests. Mapbox and Google are an order of magnitude dearer.
 *
 * Two properties are deliberate:
 *
 *   - **Overage stays close to the included rate.** Developer includes credits
 *     at 1.9¢ per 1,000 and charges 3¢ over. An earlier draft charged 20¢ —
 *     ten times the included rate — which punishes exactly the customer who is
 *     growing into the next plan.
 *   - **Every paid step is cheaper per credit than the one below it.** Buying a
 *     bigger plan should never raise anyone's unit price.
 */
export const PLANS: Record<string, Plan> = {
  free: {
    id: 'free',
    name: 'Free',
    description: 'Evaluation, prototypes and local development. No card required.',
    monthlyCredits: 100_000,
    requestsPerMinute: 300,
    priceCents: 0,
    metered: true,
    // Hard stop rather than overage: a free account must never be able to
    // generate a bill nobody agreed to pay.
    overageAllowed: false,
    overageMicrosPerCredit: 0,
    commercialUse: false,
    // No overage at all, so nothing to cap.
    overageCapMultiple: 0,
    rank: 0,
  },
  developer: {
    id: 'developer',
    name: 'Developer',
    description: 'Production applications with moderate traffic. Commercial use included.',
    monthlyCredits: 1_000_000,
    requestsPerMinute: 900,
    priceCents: 1_900,
    metered: true,
    overageAllowed: true,
    // 3¢ per 1,000 credits.
    overageMicrosPerCredit: 30,
    commercialUse: true,
    polarProductEnv: 'POLAR_DEVELOPER_PRODUCT_ID',
    overageCapMultiple: 3,
    rank: 1,
  },
  business: {
    id: 'business',
    name: 'Business',
    description: 'Growing products that need headroom and a lower unit price.',
    monthlyCredits: 10_000_000,
    requestsPerMinute: 1_800,
    priceCents: 9_900,
    metered: true,
    overageAllowed: true,
    // 1.8¢ per 1,000 credits — 1.8x the included rate, matching where Stadia's
    // equivalent step lands.
    overageMicrosPerCredit: 18,
    commercialUse: true,
    polarProductEnv: 'POLAR_BUSINESS_PRODUCT_ID',
    overageCapMultiple: 3,
    rank: 2,
  },
  scale: {
    id: 'scale',
    name: 'Scale',
    description: 'High-volume applications with priority capacity.',
    monthlyCredits: 40_000_000,
    requestsPerMinute: 6_000,
    priceCents: 29_900,
    metered: true,
    overageAllowed: true,
    // 1.2¢ per 1,000 credits.
    overageMicrosPerCredit: 12,
    commercialUse: true,
    polarProductEnv: 'POLAR_SCALE_PRODUCT_ID',
    overageCapMultiple: 2,
    rank: 3,
  },
  enterprise: {
    id: 'enterprise',
    name: 'Enterprise',
    description: 'Custom volume, an SLA, and a dedicated or self-hosted deployment.',
    // Nominal — an enterprise account is provisioned by an operator, not by
    // checkout, and its real allowance is whatever the contract says.
    monthlyCredits: 250_000_000,
    requestsPerMinute: 30_000,
    priceCents: 0,
    metered: true,
    overageAllowed: true,
    overageMicrosPerCredit: 8,
    commercialUse: true,
    contactOnly: true,
    // Uncapped: the volume is contractual, not discovered at runtime.
    overageCapMultiple: 0,
    rank: 4,
  },

  /**
   * An application the operator runs themselves — Parchment, here.
   *
   * Not a customer and not a demo: it is the product this instance exists to
   * serve, so metering it means billing yourself, and throttling it means
   * rationing your own users. It is unmetered and unthrottled, and assigned by
   * an operator like `demo` is, which is the property that matters — unlimited
   * access nobody can grant themselves.
   *
   * The alternative was to keep leaning on `BARRELMAN_API_KEY`, the shared
   * service secret, and exempt that instead. An ordinary account key is better
   * in every way that shows up when something goes wrong: it is attributable
   * in the dashboards rather than anonymous, revocable on its own without
   * breaking every other holder of one shared string, scopeable, and there can
   * be one per first-party app. Usage is still recorded at zero credits, so
   * this traffic stays visible to the dashboards and to abuse detection —
   * "we cannot see it" being strictly worse than "we do not charge for it".
   *
   * Recognising the caller by `Origin` was considered and is not sound: the
   * header is written by the caller (see `lib/origins.ts`, which uses origins
   * only to *narrow* a key, never to grant), and the traffic this is for
   * carries none — a server-side proxy is not a browser.
   */
  'first-party': {
    id: 'first-party',
    name: 'First-party',
    description: 'An application the operator runs themselves. Unmetered and unthrottled.',
    // Unmetered, so never read. Zero for the same reason as demo: flipping
    // `metered` on should fail loudly, not grant a silent allowance.
    monthlyCredits: 0,
    // Never consulted while `unthrottled` holds. Kept plausible rather than 0
    // so that clearing the flag falls back to a sane limit instead of none.
    requestsPerMinute: 30_000,
    unthrottled: true,
    priceCents: 0,
    metered: false,
    overageAllowed: false,
    overageMicrosPerCredit: 0,
    commercialUse: true,
    overageCapMultiple: 0,
    internal: true,
    // Below demo, which is below free — neither is a rung on the ladder, and
    // ranking either above one would make it a fallback for an unknown plan.
    rank: -2,
  },

  /**
   * The public demo — the hero on barrelman.dev, and anything else we run
   * ourselves to show the API working. Not for sale and not self-assignable:
   * an operator moves an account onto it, which is the whole point.
   *
   * Unmetered, because a demo that bills is a demo that stops working. The
   * previous answer to this was a hard-stop free account, which fails in the
   * least useful way possible: it works right up until the month someone finds
   * the page, and then the front door is broken until the cycle rolls over.
   *
   * What replaces the credit ceiling is the per-address limit. On every other
   * plan the account is the unit of abuse; here the account is a stage and the
   * visitors are strangers, so the limit that matters is the one bounding each
   * of them separately. 240/min is roughly four to eight map views a minute for
   * one visitor — far more than reading a landing page takes, and far less than
   * scraping the planet needs. `requestsPerMinute` is then the ceiling on
   * everybody at once, sized so the demo cannot crowd out paying traffic.
   */
  demo: {
    id: 'demo',
    name: 'Demo',
    description: 'Public demonstrations run by the operator. Unmetered, limited per visitor.',
    // Unmetered, so the allowance is never consulted. Zero rather than a large
    // number, so a plan that starts billing does not silently inherit one.
    monthlyCredits: 0,
    requestsPerMinute: 3_000,
    requestsPerMinutePerIp: 240,
    priceCents: 0,
    metered: false,
    overageAllowed: false,
    overageMicrosPerCredit: 0,
    commercialUse: false,
    overageCapMultiple: 0,
    internal: true,
    // Below free: it is not a rung on the ladder, and ranking it above one
    // would make it the plan `planForSubscription` falls back to.
    rank: -1,
  },
}

export const DEFAULT_PLAN = 'free'

/**
 * Multiple of a plan's per-minute limit that tile requests get, counted in a
 * window of their own (see `throttle.service.ts`).
 *
 * `requestsPerMinute` is shaped for API calls — one request, one answer — and
 * a map is not that shape: a single viewport is thirty to sixty tiles, so a
 * limit sized for geocoding is a few seconds of panning, and the basemap
 * arrives in patches as tiles are refused and retried.
 *
 * The multiple is affordable because a tile is the cheapest thing we serve, 1
 * credit against 12–40, so the credit allowance is already the honest budget
 * for tile traffic. This ceiling only has to stop a scraper, not a map.
 */
export const TILE_RATE_MULTIPLIER = envNumber('BARRELMAN_TILE_RATE_MULTIPLIER', 20)

/** What a plan allows in the tile window. */
export function tileRequestsPerMinute(plan: Plan): number {
  return Math.max(1, Math.round(plan.requestsPerMinute * TILE_RATE_MULTIPLIER))
}

export function getPlan(id: string | null | undefined): Plan {
  return PLANS[id ?? ''] ?? PLANS[DEFAULT_PLAN]!
}

/**
 * The ladder as a customer sees it. Internal plans are excluded here rather
 * than at each call site, so a plan that should never appear in a pricing
 * table, a plan picker or a product lookup is invisible to all three by
 * default. Anything that genuinely needs every plan asks for `allPlans()`.
 */
export function listPlans(): Plan[] {
  return allPlans().filter((plan) => !plan.internal)
}

/** Every plan, including operator-assigned ones. For admin surfaces. */
export function allPlans(): Plan[] {
  return Object.values(PLANS).sort((a, b) => a.rank - b.rank)
}

/** Whether a plan id names a real plan, for validating operator input. */
export function isPlanId(id: string): boolean {
  return Object.hasOwn(PLANS, id)
}

/** Polar product id configured for a plan, if any. */
export function planProductId(plan: Plan): string | null {
  if (!plan.polarProductEnv) return null
  return process.env[plan.polarProductEnv] || null
}

/** Reverse lookup: which plan a Polar product id corresponds to. */
export function planForProductId(productId: string): Plan | null {
  for (const plan of Object.values(PLANS)) {
    const configured = planProductId(plan)
    if (configured && configured === productId) return plan
  }
  return null
}

/**
 * A plan as a client renders it: the stored fields plus the figures every
 * surface would otherwise recompute — the micro-dollar arithmetic, and the
 * tile limit, which is not a stored field at all.
 */
export function publicPlan(plan: Plan) {
  return {
    ...plan,
    tileRequestsPerMinute: tileRequestsPerMinute(plan),
    overagePerThousand: overagePerThousand(plan),
    includedPricePerThousand: includedPricePerThousand(plan),
  }
}

export function creditCost(group: EndpointGroup): number {
  return CREDIT_COSTS[group]
}

/** Overage price in dollars per 1,000 credits, for display. */
export function overagePerThousand(plan: Plan): number {
  return (plan.overageMicrosPerCredit * 1_000) / 1_000_000
}

/**
 * Effective price of the included credits, in dollars per 1,000. Useful for
 * showing that a bigger plan really is cheaper per unit — and for asserting it
 * in tests, so a future pricing edit cannot quietly invert the ladder.
 */
export function includedPricePerThousand(plan: Plan): number {
  if (plan.monthlyCredits === 0) return 0
  return (plan.priceCents / 100 / plan.monthlyCredits) * 1_000
}

/** Plans a customer can buy without talking to anyone. */
export function purchasablePlans(): Plan[] {
  return listPlans().filter((plan) => plan.priceCents > 0 && !plan.contactOnly)
}

/**
 * Path prefixes owned by each billing group, in match order.
 *
 * Data rather than a chain of ifs because two things need it: `groupForPath`
 * below, which decides what a request costs, and `/health`, which reports which
 * paths each group serves. Deriving both from one table means a new endpoint
 * can't end up metered as one group and reported as another.
 *
 * ORDER MATTERS where prefixes overlap. `/transit/...` must be tested before
 * any broader rule that would also match it — this array is scanned top to
 * bottom and the first prefix hit wins, exactly as the if-chain did.
 */
export const GROUP_PREFIXES: ReadonlyArray<{ group: EndpointGroup; prefixes: readonly string[] }> = [
  { group: 'tiles', prefixes: ['/tiles', '/styles'] },
  { group: 'search', prefixes: ['/search', '/autocomplete'] },
  { group: 'geocode', prefixes: ['/geocode'] },
  { group: 'isochrone', prefixes: ['/isochrone'] },
  { group: 'transit', prefixes: ['/transit', '/gbfs'] },
  { group: 'routing', prefixes: ['/route', '/graphhopper', '/directions', '/match'] },
  { group: 'spatial', prefixes: ['/contains', '/building', '/children'] },
  { group: 'places', prefixes: ['/place', '/brands'] },
]

/**
 * The billing group a path belongs to, or null when the path is not metered
 * (health checks, the console, auth, docs).
 */
export function groupForPath(pathname: string): EndpointGroup | null {
  const path = pathname.toLowerCase()

  for (const { group, prefixes } of GROUP_PREFIXES) {
    if (prefixes.some((prefix) => path.startsWith(prefix))) return group
  }
  return null
}

/**
 * Scopes are the billing groups plus `*`, and the separate `admin` scope. A
 * key's scopes decide which groups it may call, so a key embedded in a web map
 * can be limited to tiles and search and is then worthless for driving up a
 * routing bill.
 */
export type Scope = EndpointGroup | '*' | typeof ADMIN_SCOPE

/**
 * Grants `/admin/*` — full re-imports, DROP/TRUNCATE, moderation.
 *
 * Deliberately OUTSIDE the `*` wildcard. `*` means "every billing group", and
 * it is the default for a key created with no scopes, so folding admin into it
 * would silently promote every existing key to an administrative credential —
 * exactly the escalation that retiring BARRELMAN_ADMIN_KEY was meant to end.
 * Admin is only ever granted by naming it, and only to a key whose owner
 * already holds the admin role.
 */
export const ADMIN_SCOPE = 'admin' as const

export const ALL_SCOPES: Scope[] = [
  '*',
  ...(Object.keys(CREDIT_COSTS) as EndpointGroup[]),
  ADMIN_SCOPE,
]

export function scopeAllows(scopes: readonly string[], group: EndpointGroup): boolean {
  return scopes.includes('*') || scopes.includes(group)
}

/** Whether a key may reach `/admin/*`. Never satisfied by `*` — see ADMIN_SCOPE. */
export function scopeAllowsAdmin(scopes: readonly string[]): boolean {
  return scopes.includes(ADMIN_SCOPE)
}

export function isValidScope(scope: string): scope is Scope {
  return (ALL_SCOPES as string[]).includes(scope)
}
