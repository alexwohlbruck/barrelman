import { Elysia } from 'elysia'
import { cors } from '@elysiajs/cors'
import { swagger } from '@elysiajs/swagger'
import swaggerConfig from './config/swagger'
import { healthRoutes } from './routes/health'
import { searchRoutes } from './routes/search'
import { brandsRoutes, brandLogoRoutes } from './routes/brands'
import { mapAssetRoutes } from './routes/map-assets'
import { containsRoutes } from './routes/contains'
import { buildingRoutes } from './routes/building'
import { childrenRoutes } from './routes/children'
import { placeRoutes } from './routes/place'
import { placeMatchRoutes } from './routes/place-matches'
import { geocodeRoutes } from './routes/geocode'
import { authRoutes } from './routes/auth'
import { passkeyRoutes } from './routes/auth-passkeys'
import { oauthRoutes } from './routes/auth-oauth'
import { accountRoutes } from './routes/account'
import { billingRoutes } from './routes/billing'
import { adminRoutes } from './routes/admin'
import { adminUserRoutes } from './routes/admin-users'
import { adminConsoleRoutes, adminConsoleConfigRoutes } from './routes/admin-console'
import { consoleUiRoutes } from './lib/console-ui'
import { tileRoutes } from './routes/tiles'
import { styleRoutes } from './routes/styles'
import { bridgeMeshRoutes } from './routes/bridge-meshes'
import { landmarkRoutes } from './routes/landmarks'
import { objectFlagRoutes } from './routes/object-flags'
import { objectModelRoutes } from './routes/object-models'
import { osmRoadRoutes } from './routes/osm-roads'
import { graphhopperRoutes } from './routes/graphhopper'
import { routeRoutes } from './routes/route'
import { matchRoutes } from './routes/match'
import { isochroneRoutes } from './routes/isochrone'
import { transitRoutes } from './routes/transit'
import { transitAttributionRoutes } from './routes/transit-attribution'
import { speechRoutes } from './routes/speech'
import { gbfsRoutes } from './routes/gbfs'
import { gtfsRtRoutes } from './routes/gtfs-rt'
import { offlineRoutes } from './routes/offline'
import { ensureSchema, ensureGtfsSchema, ensureGbfsSchema, ensureStationLabelSchema, ensureStatStatements } from './db'
import { ensureAccountsSchema } from './services/accounts.service'
import { passkeyPolicy } from './services/admin-access.service'
import { flushPenalties, startPenaltySync } from './services/penalty-sync.service'
import { startCacheBus } from './services/cache-bus.service'
import { ensureOpsJobsSchema } from './services/ops-job-store'
import { ensureRegionsSchema } from './services/region-store.service'
import { ensureLandmarksSchema } from './services/landmarks.service'
import { ensureProviderMatchesSchema } from './services/provider-matches.service'
import { ensurePlaceReviewsSchema } from './services/place-reviews.service'
import { importLandmarks } from './services/landmark-import.service'
import { initJobHistory } from './services/job-history.service'
import { ensureSearchEnrichment } from './lib/search-enrichment'
import { ensureLocalityIndexes } from './services/locality-search.service'
import { ensureLargeAreaIndex } from './services/large-area-search.service'
import { ensureNeighbourhoodIndex } from './services/spatial.service'
import { ensureBrandLogos } from './lib/brand-logos'
import { updateRouteCentroids } from './services/gtfs.service'
import { syncPortolanStopLinks } from './services/portolan-links.service'
import { startTransitWarmup } from './lib/warmup'
import { flushUsage, startUsageFlush } from './services/usage.service'
import { flushRequestMetrics, startRequestMetricsFlush } from './services/request-metrics.service'
import { requestMetrics } from './middleware/request-metrics'
import { requestContext } from './middleware/request-context'
import { startOverageReporting } from './services/overage.service'
import { startAccountSweep } from './services/account-maintenance.service'
import { startScheduler } from './services/scheduler.service'
import { assertSecretsConfigured } from './config/secrets'
import { setPeerAddressResolver } from './lib/rate-limit'
import { initErrorTracking, captureError, flushErrorTracking } from './lib/error-tracking'
import { errorTracking } from './middleware/error-tracking'
import { CORS_OPTIONS } from './lib/cors'
import { startDependencyAlerts } from './services/health-alerts.service'

const port = Number(process.env.PORT) || 5001

// Safety net: a stray unhandled rejection (a fire-and-forget task that forgot to
// .catch, a background poll hitting a transient upstream error) must not take the
// whole server down — that would drop search/geocoding/tiles for every client.
// This matters more now that the query pool carries a statement timeout: a query
// that used to be merely slow now rejects, and several of those run detached
// from any request (warm-up passes, GBFS/pricing refreshes, the enrichment
// backfill). Log loudly and keep serving; individual request handlers still
// surface their own errors normally.
process.on('unhandledRejection', (reason) => {
  console.error('[unhandledRejection]', reason)
  captureError(reason, { tags: { handler: 'unhandledRejection' } })
})
process.on('uncaughtException', (err) => {
  console.error('[uncaughtException]', err)
  captureError(err, { tags: { handler: 'uncaughtException' } })
})

// Before the schema checks below, so a failure there is reported too.
// A no-op unless SENTRY_DSN is set.
await initErrorTracking('api')

// Before any schema work or listener, so a misconfigured production instance never comes up.
assertSecretsConfigured()

// Ensure post-import columns exist before accepting requests
await ensureSchema()
await ensureGtfsSchema()
await ensureGbfsSchema()
await ensureStationLabelSchema()
await ensureStatStatements()
// Console job queue (shared with the barrelman-ops worker).
await ensureOpsJobsSchema()
// Import-region store (seeded from config/regions.json; editable in the console).
await ensureRegionsSchema()
// User accounts, API keys, usage and credits for the public API.
await ensureAccountsSchema()
// External listings matched to OSM places (Google, Foursquare), written by Parchment.
await ensureProviderMatchesSchema()
await ensurePlaceReviewsSchema()
// Logs whether BARRELMAN_ADMIN_REQUIRE_PASSKEY is enforced, and warns when it
// is set but no administrator has a passkey yet (it then waits; see the module).
await passkeyPolicy.startupCheck()
// Penalty-box state from before this start (and from other replicas), then
// kept in sync on a timer. See services/penalty-sync.service.ts.
await startPenaltySync()
// Key, suspension and plan changes made on another replica evict our caches
// too. See services/cache-bus.service.ts.
await startCacheBus()
// Script run history, for job runtime estimates and progress bars.
await initJobHistory()
// 3D landmark models and placements, from every source (Open Landmarks and
// our own dataset; one request each when a release hasn't moved). It also
// loads the served-model lookup, so it runs on every start. Failures are
// logged rather than fatal: they cost the landmarks layer, which is no reason
// to take search and tiles down with it; the scheduled import retries later,
// and a source that failed keeps serving its last good import.
await ensureLandmarksSchema()
void importLandmarks({ log: (line) => console.log(`[landmarks] ${line}`) })
  .then((r) => {
    for (const s of r.sources) for (const skip of s.skipped) console.warn(`[landmarks] ${s.source} skipped ${skip}`)
  })
  .catch((err) => console.error('[landmarks] import failed:', err))

// Backfill derived search columns (codes/name_abbrev/parent_context/ts) if a
// prior import left them empty. Fire-and-forget so it never blocks startup —
// it self-skips once the data is enriched. Then resolve brand logos from
// Wikidata (needs the geo_brands catalog to exist first).
// The locality and large-area indexes cover `ts`, so they are built once
// enrichment has filled it — one after the other, as each scans the table.
void ensureSearchEnrichment().then(() => {
  void ensureLocalityIndexes().then(ensureLargeAreaIndex).then(ensureNeighbourhoodIndex)
  return ensureBrandLogos()
})

// Transit search inputs, both self-skipping/cheap once populated: route
// centroids for proximity ranking, and portolan's stop→OSM links so search
// can drop GTFS stops that OSM already covers.
void updateRouteCentroids().catch((err) => console.warn('[startup] route centroids:', err))
void syncPortolanStopLinks().catch((err) => console.warn('[startup] portolan links:', err))

/**
 * CORS.
 *
 * The data API is meant to be called from a browser on any origin — a tile key
 * in a customer's map, the landing page demo — so the origin stays open. What
 * is NOT open is credentials: the plugin's default is `credentials: true`
 * alongside a reflected origin, which is the combination that lets any page
 * read a credentialed response.
 *
 * Nothing needs it. The console authenticates with `credentials: 'same-origin'`
 * and is reached same-origin in every layout: the API serves it at /console,
 * and the split deployment proxies /admin, /auth, /account and /billing through
 * the console's own origin (which is also why the Vite dev proxy sets
 * changeOrigin: false). So cookies never legitimately cross an origin here.
 *
 * SameSite=lax on the session cookie already stopped a cross-site fetch from
 * carrying it, and `middleware/session.ts` origin-checks cookie-authenticated
 * mutations. This removes the reliance on those being the only line of defence
 * — flipping the cookie to SameSite=none for some future embed should not
 * silently become an account-takeover bug.
 */
const app = new Elysia()
  // First, so its onRequest timestamp is taken before anything else runs.
  .use(requestMetrics)
  // Before requestContext: Elysia stops at the first onError hook that returns
  // a value, and requestContext answers with the generic 5xx body. This one
  // only reports and returns nothing, so both run.
  .use(errorTracking)
  // Request id and the generic 5xx body, for every route. See the module.
  .use(requestContext)
  .use(cors(CORS_OPTIONS))
  .use(swagger(swaggerConfig))
  .use(healthRoutes)
  .use(searchRoutes)
  .use(brandsRoutes)
  .use(brandLogoRoutes)
  .use(containsRoutes)
  .use(buildingRoutes)
  .use(childrenRoutes)
  .use(placeRoutes)
  .use(placeMatchRoutes)
  .use(geocodeRoutes)
  .use(authRoutes)
  .use(passkeyRoutes)
  .use(oauthRoutes)
  .use(accountRoutes)
  .use(billingRoutes)
  .use(adminRoutes)
  .use(adminUserRoutes)
  .use(adminConsoleConfigRoutes)
  .use(adminConsoleRoutes)
  .use(consoleUiRoutes)
  .use(bridgeMeshRoutes)
  .use(landmarkRoutes)
  .use(objectFlagRoutes)
  .use(objectModelRoutes)
  .use(osmRoadRoutes)
  .use(tileRoutes)
  .use(styleRoutes)
  .use(mapAssetRoutes)
  .use(graphhopperRoutes)
  .use(routeRoutes)
  .use(matchRoutes)
  .use(isochroneRoutes)
  .use(transitRoutes)
  .use(transitAttributionRoutes)
  .use(gbfsRoutes)
  .use(gtfsRtRoutes)
  .use(offlineRoutes)
  .use(speechRoutes)
  .listen(port)

// Give the rate limiters a real peer address to fall back on when no proxy has
// written one. Bun exposes it only through the server object, which does not
// exist until `listen()` has run.
setPeerAddressResolver((request) => app.server?.requestIP(request)?.address ?? null)

// Keep MOTIS (and rental pricing) hot so the first trip request after an idle
// gap doesn't eat MOTIS's multi-second cold-start. Engine warming, not result
// caching — every real request still runs a fresh search. Fire-and-forget.
startTransitWarmup()

// Metered usage is buffered in memory and written periodically — see
// services/usage.service.ts for why a write per request is not viable here.
startUsageFlush()
startRequestMetricsFlush()

// Metered overage is batched to the billing provider on a timer — see
// services/overage.service.ts. No-op unless Polar is configured.
startOverageReporting()

// Expired sessions and spent one-time codes are swept periodically; Lucia
// validates expiry on read but never deletes, so the rows would otherwise
// accumulate for the life of the instance.
startAccountSweep()

// Cron-driven refreshes (OSM replication, GTFS drift, GBFS). These enqueue
// ordinary jobs the ops worker executes, so a nightly import is visible and
// cancelable in the console instead of being a host crontab nobody can see.
void startScheduler()

// Webhook alerts when a required dependency stays down. A no-op unless
// ALERT_WEBHOOK_URL is set.
startDependencyAlerts()


// Flush whatever is buffered before the process goes away, so a rolling deploy
// doesn't discard the last few seconds of billing counters.
for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.on(signal, () => {
    void Promise.allSettled([flushUsage(), flushRequestMetrics(), flushPenalties(), flushErrorTracking()]).finally(
      () => process.exit(0),
    )
  })
}

console.log(`Barrelman running at http://localhost:${port}`)
console.log(`API docs at http://localhost:${port}/docs`)
console.log(`Admin console at http://localhost:${port}/console`)
