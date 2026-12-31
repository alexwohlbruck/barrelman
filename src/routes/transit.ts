import Elysia, { t } from 'elysia'
import { clampInt, clampNumber, LIMITS } from '../lib/params'
import { serverError, upstreamError } from '../lib/errors'
import { apiAuth, apiAuthAfter, waiveCharge, type ApiAuthDeps } from '../middleware/api-auth'
import {
  getTransitRoute as _getTransitRoute,
  getIntermodalRoute as _getIntermodalRoute,
  getNearbyStops as _getNearbyStops,
  getRoutesForStop as _getRoutesForStop,
  markTransitActivity,
  MotisError,
  type TransitRouteRequest,
  type TransitRouteResponse,
  type IntermodalRouteRequest,
  type TransitMode,
  type MotisStreetMode,
  type RentalFormFactor,
  type FetchFn,
} from '../services/transit.service'
import {
  getDepartures as _getDepartures,
  type DepartureRequest,
} from '../services/departures.service'
import {
  getVehiclePositions as _getVehiclePositions,
  getVehiclesForRoute as _getVehiclesForRoute,
  getTripStopTimes as _getTripStopTimes,
  type VehiclePositionsRequest,
} from '../services/vehicles.service'
import {
  getRouteShape as _getRouteShape,
} from '../services/shapes.service'
import {
  getServiceAlerts as _getServiceAlerts,
} from '../services/alerts.service'
import {
} from '../services/gtfs.service'
import {
  getRouteDetail as _getRouteDetail,
  resolveRoute as _resolveRoute,
} from '../services/route-detail.service'
import { isGtfsModeClass } from '../lib/gtfs-modes'
import {
  getStationDetail as _getStationDetail,
  getNearestEntrance as _getNearestEntrance,
  findEntrances as _findEntrances,
  type EntrancePurpose,
} from '../services/station.service'
import { getStationPaths as _getStationPaths } from '../services/station-paths.service'
import {
  itineraryResponses,
  departureResponses,
  routeDetailResponses,
  feedRowResponses,
} from './transit-schemas'

/**
 * A plan with no itinerary is not charged. On a timetable-only instance every
 * bike, car and rental plan comes back empty, and the caller can't avoid that
 * by asking differently. The response's `warnings` say why it is empty.
 */
function unbilledIfEmpty(request: Request, result: TransitRouteResponse): TransitRouteResponse {
  if (!result.itineraries?.length) waiveCharge(request)
  return result
}

export function createTransitRoutes(deps: {
  getTransitRoute?: typeof _getTransitRoute
  getIntermodalRoute?: typeof _getIntermodalRoute
  getNearbyStops?: typeof _getNearbyStops
  getRoutesForStop?: typeof _getRoutesForStop
  getDepartures?: typeof _getDepartures
  getVehiclePositions?: typeof _getVehiclePositions
  getRouteShape?: typeof _getRouteShape
  getServiceAlerts?: typeof _getServiceAlerts
  getRouteDetail?: typeof _getRouteDetail
  resolveRoute?: typeof _resolveRoute
  getVehiclesForRoute?: typeof _getVehiclesForRoute
  getTripStopTimes?: typeof _getTripStopTimes
  fetchFn?: FetchFn
  getStationDetail?: typeof _getStationDetail
  getNearestEntrance?: typeof _getNearestEntrance
  findEntrances?: typeof _findEntrances
  getStationPaths?: typeof _getStationPaths
  /** The metering guard's collaborators, for tests. */
  auth?: Partial<ApiAuthDeps>
} = {}) {
  const getTransitRoute = deps.getTransitRoute || _getTransitRoute
  const getIntermodalRoute = deps.getIntermodalRoute || _getIntermodalRoute
  const getNearbyStops = deps.getNearbyStops || _getNearbyStops
  const getRoutesForStop = deps.getRoutesForStop || _getRoutesForStop
  const getDepartures = deps.getDepartures || _getDepartures
  const getVehiclePositions = deps.getVehiclePositions || _getVehiclePositions
  const getRouteShape = deps.getRouteShape || _getRouteShape
  const getServiceAlerts = deps.getServiceAlerts || _getServiceAlerts
  const getRouteDetail = deps.getRouteDetail || _getRouteDetail
  const resolveRoute = deps.resolveRoute || _resolveRoute
  const getVehiclesForRoute = deps.getVehiclesForRoute || _getVehiclesForRoute
  const getTripStopTimes = deps.getTripStopTimes || _getTripStopTimes
  const fetchFn = deps.fetchFn || undefined
  const getStationDetail = deps.getStationDetail || _getStationDetail
  const getNearestEntrance = deps.getNearestEntrance || _getNearestEntrance
  const findEntrances = deps.findEntrances || _findEntrances
  const getStationPaths = deps.getStationPaths || _getStationPaths
  const purposeOf = (value?: string): EntrancePurpose | undefined =>
    value === 'enter' || value === 'exit' ? value : undefined

  return new Elysia({ prefix: '/transit' })
    .onBeforeHandle(apiAuth('transit', deps.auth))
    .onAfterHandle(apiAuthAfter)

    // ── POST /transit/route ─────────────────────────────────────────
    .post('/route', async ({ body, set, request }) => {
      // Real traffic keeps MOTIS hot; tell the warm-up loop to stand down.
      markTransitActivity()
      try {
        const plan: TransitRouteRequest = {
          from: { lat: body.from.lat, lng: body.from.lng },
          to: { lat: body.to.lat, lng: body.to.lng },
          time: body.time,
          arriveBy: body.arriveBy,
          numItineraries: body.numItineraries,
          searchWindow: body.searchWindow,
          transitModes: body.transitModes as TransitMode[] | undefined,
          maxWalkDistance: body.maxWalkDistance,
          maxTransfers: body.maxTransfers,
          wheelchair: body.wheelchair,
        }
        return unbilledIfEmpty(request, await getTransitRoute(plan, fetchFn))
      } catch (err) {
        if (err instanceof MotisError) return upstreamError(request, set, err, 'Transit routing service unavailable')
        return serverError(request, set, err, 'Transit routing service unavailable', 502)
      }
    }, {
      body: t.Object({
        from: t.Object({
          lat: t.Number({ minimum: -90, maximum: 90 }),
          lng: t.Number({ minimum: -180, maximum: 180 }),
        }),
        to: t.Object({
          lat: t.Number({ minimum: -90, maximum: 90 }),
          lng: t.Number({ minimum: -180, maximum: 180 }),
        }),
        time: t.Optional(t.String()),
        arriveBy: t.Optional(t.Boolean()),
        numItineraries: t.Optional(t.Number({ minimum: 1, maximum: 10 })),
        searchWindow: t.Optional(t.Number({ minimum: 1 })),
        transitModes: t.Optional(t.Array(t.String())),
        maxWalkDistance: t.Optional(t.Number({ minimum: 0 })),
        maxTransfers: t.Optional(t.Number({ minimum: 0 })),
        wheelchair: t.Optional(t.Boolean()),
      }),
      detail: {
        summary: 'Get transit route between two points',
        responses: itineraryResponses,
        description:
          'Walk-and-transit itineraries between two coordinates, reaching stations ' +
          'within `maxWalkDistance` (default 1000 m). Each itinerary starts and ends ' +
          'with a walk leg; walking legs are straight-line estimates. Itineraries are ' +
          'ordered by arrival time (latest departure for `arriveBy`), list each ride ' +
          'once, and carry `fare` and `farePayments` where the feeds publish fare ' +
          'data. An extra fare payment counts as ten minutes in the ordering. ' +
          'A plan with no itinerary is not charged, and carries `warnings` saying so.',
        tags: ['Transit'],
      },
    })

    // ── POST /transit/intermodal-route ───────────────────────────────
    .post('/intermodal-route', async ({ body, set, request }) => {
      // Real traffic keeps MOTIS hot; tell the warm-up loop to stand down.
      markTransitActivity()
      try {
        const plan: IntermodalRouteRequest = {
          from: { lat: body.from.lat, lng: body.from.lng },
          to: { lat: body.to.lat, lng: body.to.lng },
          time: body.time,
          arriveBy: body.arriveBy,
          numItineraries: body.numItineraries,
          searchWindow: body.searchWindow,
          transitModes: body.transitModes as TransitMode[] | undefined,
          maxWalkDistance: body.maxWalkDistance,
          maxTransfers: body.maxTransfers,
          wheelchair: body.wheelchair,
          preTransitModes: body.preTransitModes as MotisStreetMode[] | undefined,
          postTransitModes: body.postTransitModes as MotisStreetMode[] | undefined,
          directModes: body.directModes as MotisStreetMode[] | undefined,
          maxDirectTime: body.maxDirectTime,
          maxPreTransitTime: body.maxPreTransitTime,
          maxPostTransitTime: body.maxPostTransitTime,
          preTransitRentalFormFactors: body.preTransitRentalFormFactors as RentalFormFactor[] | undefined,
          postTransitRentalFormFactors: body.postTransitRentalFormFactors as RentalFormFactor[] | undefined,
          additionalTransferTime: body.additionalTransferTime,
          requireBikeTransport: body.requireBikeTransport,
        }
        return unbilledIfEmpty(request, await getIntermodalRoute(plan, fetchFn))
      } catch (err) {
        if (err instanceof MotisError) return upstreamError(request, set, err, 'Intermodal routing service unavailable')
        return serverError(request, set, err, 'Intermodal routing service unavailable', 502)
      }
    }, {
      body: t.Object({
        from: t.Object({
          lat: t.Number({ minimum: -90, maximum: 90 }),
          lng: t.Number({ minimum: -180, maximum: 180 }),
        }),
        to: t.Object({
          lat: t.Number({ minimum: -90, maximum: 90 }),
          lng: t.Number({ minimum: -180, maximum: 180 }),
        }),
        time: t.Optional(t.String()),
        arriveBy: t.Optional(t.Boolean()),
        numItineraries: t.Optional(t.Number({ minimum: 1, maximum: 10 })),
        searchWindow: t.Optional(t.Number({ minimum: 1 })),
        transitModes: t.Optional(t.Array(t.String())),
        maxWalkDistance: t.Optional(t.Number({ minimum: 0 })),
        maxTransfers: t.Optional(t.Number({ minimum: 0 })),
        wheelchair: t.Optional(t.Boolean()),
        preTransitModes: t.Optional(t.Array(t.String())),
        postTransitModes: t.Optional(t.Array(t.String())),
        directModes: t.Optional(t.Array(t.String())),
        maxDirectTime: t.Optional(t.Number({ minimum: 0 })),
        maxPreTransitTime: t.Optional(t.Number({ minimum: 0 })),
        maxPostTransitTime: t.Optional(t.Number({ minimum: 0 })),
        preTransitRentalFormFactors: t.Optional(t.Array(t.String())),
        postTransitRentalFormFactors: t.Optional(t.Array(t.String())),
        additionalTransferTime: t.Optional(t.Number({ minimum: 0, description: 'Minutes reserved per interchange (default 3). Raise it to favour trips with fewer transfers.' })),
        requireBikeTransport: t.Optional(t.Boolean()),
      }),
      detail: {
        summary: 'Intermodal routing with mode selection',
        responses: itineraryResponses,
        description:
          'Transit routing with access mode selection. Walking at both ends is ' +
          'routed between nearby stations, with straight-line walk legs. CAR_PARKING ' +
          '(or CAR) access with walking at the far end is park-and-ride: a GraphHopper ' +
          'drive to a rail or ferry station, preferring one with a park_ride lot, five ' +
          'minutes to park, then a walk to the platform; the first vehicle boarded is ' +
          'always a train, tram or ferry. BIKE, RENTAL and direct modes need MOTIS to ' +
          'have OSM street data loaded, and return real OSM geometry for those legs. Set requireBikeTransport ' +
          'to keep only trips that allow bike carriage, for BIKE on both ends; it ' +
          'reads GTFS bikes_allowed, and feeds that omit it return no results. ' +
          'Itineraries carry `fare` and `farePayments` where the feeds publish fare ' +
          'data. Itineraries are ordered by arrival time (latest departure for ' +
          '`arriveBy`) and list each ride once; an extra fare payment counts as ' +
          'ten minutes in the ordering. A plan with no itinerary is not charged. ' +
          'Its `warnings` say no itinerary was found and, on an instance whose ' +
          'MOTIS has no street graph, that access beyond walking is not available there. ' +
          'A transit leg carries `directionLabel` ' +
          'where its boarding platform\'s signed direction is known ("Uptown & ' +
          'The Bronx"); `headsign` still names the terminal. Where the station ' +
          'paths build covers a station, a transit leg also carries `entrance` ' +
          '(first ride) and `exit` (last ride), chosen to minimise street walk ' +
          'plus station path; `transfer`, the class of change from the previous ' +
          'ride with its walk; and `boardingPosition`, where to stand on the train. ' +
          'Walks on the mapped station come with a drawn line and written steps. ' +
          'A leg by road or rail carries `structures`, the bridges and tunnels it runs ' +
          'over and through with their heights, as described under POST /route.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/stops ──────────────────────────────────────────
    .get('/stops', async ({ query, set, request }) => {
      try {
        const lat = Number(query.lat)
        const lng = Number(query.lng)
        const radius = clampNumber(query.radius, { min: 1, max: LIMITS.maxNearbyRadiusM, fallback: 1000 })!
        const limit = clampInt(query.limit, { min: 1, max: LIMITS.maxRows, fallback: 20 })!

        if (isNaN(lat) || isNaN(lng)) {
          set.status = 400
          return { error: 'lat and lng must be valid numbers' }
        }

        if (lat < -90 || lat > 90 || lng < -180 || lng > 180) {
          set.status = 400
          return { error: 'lat must be [-90,90], lng must be [-180,180]' }
        }

        return await getNearbyStops({ lat, lng, radius, limit })
      } catch (err) {
        return serverError(request, set, err, 'Failed to query nearby stops')
      }
    }, {
      query: t.Object({
        lat: t.String(),
        lng: t.String(),
        radius: t.Optional(t.String()),
        limit: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Find nearby transit stops',
        responses: feedRowResponses('Stops ordered by distance'),
        description:
          'Returns transit stops within a radius of the given coordinates, ' +
          'ordered by distance. Uses PostGIS spatial index for efficient ' +
          'radius queries. Only returns stops (location_type=0), not ' +
          'stations or entrances.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/routes ─────────────────────────────────────────
    .get('/routes', async ({ query, set, request }) => {
      try {
        if (!query.feedId || !query.stopId) {
          set.status = 400
          return { error: 'feedId and stopId are required' }
        }

        // Nearby lines need a point: `transfers.txt` is scoped to one feed, so
        // a stop id alone cannot reach another agency's bus outside the door.
        const lat = Number(query.lat)
        const lng = Number(query.lng)
        const nearby =
          Number.isFinite(lat) && Number.isFinite(lng)
            ? {
                lat,
                lng,
                radius: clampNumber(query.radius, { min: 1, max: LIMITS.maxNearbyRadiusM }),
                limit: clampInt(query.nearbyLimit, { min: 0, max: LIMITS.maxRows }),
              }
            : undefined

        // A tap on the map's merged interchange label asks about the whole
        // group, so the group's lines are the place's own.
        const complex = query.complex === 'true' || query.complex === '1'

        return await getRoutesForStop(query.feedId, query.stopId, nearby, { complex })
      } catch (err) {
        return serverError(request, set, err, 'Failed to query routes for stop')
      }
    }, {
      query: t.Object({
        feedId: t.String(),
        stopId: t.String(),
        lat: t.Optional(t.String()),
        lng: t.Optional(t.String()),
        radius: t.Optional(t.String()),
        nearbyLimit: t.Optional(t.String()),
        complex: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Get routes serving a stop',
        responses: feedRowResponses('Routes reachable at the stop'),
        description:
          'Returns the transit routes reachable at the specified stop, with ' +
          'route name, color, type and agency. Each route carries `via`: ' +
          '`station` for a line that calls here, `transfer` for one that calls ' +
          "at a station the agency's transfers.txt connects to this one, " +
          'reachable without leaving the paid area — the J and Z at Chambers ' +
          'St from Brooklyn Bridge–City Hall. Station lines are listed first. ' +
          'Nearby lines are capped at six, nearest train first — two hundred ' +
          'metres of a dense downtown holds twenty-five lines, which is not a ' +
          'list anyone reads. Raise or lower it with `nearbyLimit`. ' +
          'Set `complex=true` to treat the whole interchange as one station, ' +
          'for a caller asking about a merged label rather than one platform ' +
          'group: every line in it comes back as `station`. ' +
          'A free transfer bought by a fare rule rather than a walk between ' +
          'platforms is not published in transfers.txt and is not reported. ' +
          'Pass `lat`/`lng` (and optionally `radius`, default 200 m) to also ' +
          'get `nearby` lines: stops within walking distance that the feed ' +
          "does not join to this station — typically another agency's buses, " +
          'which no transfers.txt can reference because it is scoped to a ' +
          'single feed. Those rows carry `distanceM`, are folded to one per ' +
          'line and agency, and imply nothing about fare.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/departures ─────────────────────────────────────
    .get('/departures', async ({ query, set, request }) => {
      try {
        const lat = Number(query.lat)
        const lng = Number(query.lng)

        if (isNaN(lat) || isNaN(lng)) {
          // If no coordinates, feedId + stopId are required
          if (!query.feedId || !query.stopId) {
            set.status = 400
            return { error: 'Either lat/lng or feedId/stopId are required' }
          }
        }

        const departureRequest: DepartureRequest = {
          lat: isNaN(lat) ? 0 : lat,
          lng: isNaN(lng) ? 0 : lng,
          radius: clampNumber(query.radius, { min: 1, max: LIMITS.maxNearbyRadiusM }),
          time: query.time || undefined,
          n: clampInt(query.n, { min: 1, max: LIMITS.maxDepartures }),
          feedId: query.feedId || undefined,
          stopId: query.stopId || undefined,
          routeShortNames: query.routeShortNames
            ? query.routeShortNames.split(',').map((s) => s.trim()).filter(Boolean)
            : undefined,
          directionId: query.directionId || undefined,
          name: query.name || undefined,
          complex: query.complex === 'true' || query.complex === '1',
          transfers: query.transfers === 'true' || query.transfers === '1',
          routeTypes: query.routeTypes
            ? query.routeTypes
                .split(',')
                .map((t) => Number(t.trim()))
                .filter((t) => Number.isFinite(t))
            : undefined,
          windowMinutes: clampNumber(query.windowMinutes, { min: 1, max: LIMITS.maxWindowMinutes }),
        }

        return await getDepartures(departureRequest, fetchFn)
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch departures')
      }
    }, {
      query: t.Object({
        lat: t.Optional(t.String()),
        lng: t.Optional(t.String()),
        radius: t.Optional(t.String()),
        time: t.Optional(t.String()),
        n: t.Optional(t.String()),
        feedId: t.Optional(t.String()),
        stopId: t.Optional(t.String()),
        routeShortNames: t.Optional(t.String()),
        directionId: t.Optional(t.String()),
        name: t.Optional(t.String()),
        complex: t.Optional(t.String()),
        transfers: t.Optional(t.String()),
        routeTypes: t.Optional(t.String()),
        windowMinutes: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Get upcoming departures at nearby stops',
        responses: departureResponses,
        description:
          'Returns upcoming departures from transit stops near the given ' +
          'coordinates. Queries the MOTIS timetable and enriches results ' +
          'with route colors from the GTFS database. Supports direct stop ' +
          'queries via feedId/stopId, or spatial search via lat/lng/radius. ' +
          'Pass `routeTypes` (comma-separated GTFS route_type values) to rank ' +
          'stops of that mode first and reach further for them — a ferry ' +
          'terminal or aerial tramway station otherwise matches the bus stop ' +
          'on the street outside. Pass `name` (the place\'s own name) to ' +
          'identify the station outright: a stop whose name matches claims the ' +
          'board even when another is nearer, and the board is then reported ' +
          'for that station alone — asked once at its GTFS parent, so its ' +
          'platforms are not listed twice, and filtered to runs that call ' +
          'there. Without it the board merges whatever is nearby. Pass ' +
          'Set `transfers=true` to additionally get a board for every station ' +
          'transfers.txt joins to this one under a DIFFERENT name — the ' +
          'connections, with their own times. Those boards carry ' +
          '`stop.via: "transfer"`. ' +
          '`complex=true` to get a board for every station the agency joins ' +
          'to this one in transfers.txt rather than only the station itself — ' +
          'what a merged station label stands for, where four "Canal St" ' +
          'stations are drawn as one. Pass ' +
          '`windowMinutes` to bound the board by time rather than by event ' +
          'count; each stop then reports `hasMore` when runs exist past what ' +
          'was returned. A departure carries `directionLabel` where its ' +
          'platform\'s signed direction is known ("Uptown & The Bronx"), from ' +
          'agency open data or the platform\'s OSM `destination`; `headsign` ' +
          'still names the terminal.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/vehicles ──────────────────────────────────────────
    .get('/vehicles', async ({ query, set, request }) => {
      try {
        const north = Number(query.north)
        const south = Number(query.south)
        const east = Number(query.east)
        const west = Number(query.west)

        if ([north, south, east, west].some(isNaN)) {
          set.status = 400
          return { error: 'north, south, east, west must be valid numbers' }
        }

        if (north < south) {
          set.status = 400
          return { error: 'north must be >= south' }
        }

        const request: VehiclePositionsRequest = {
          north,
          south,
          east,
          west,
          feedId: query.feedId || undefined,
          routeId: query.routeId || undefined,
        }

        return await getVehiclePositions(request, fetchFn)
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch vehicle positions')
      }
    }, {
      query: t.Object({
        north: t.String(),
        south: t.String(),
        east: t.String(),
        west: t.String(),
        feedId: t.Optional(t.String()),
        routeId: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Get live vehicle positions within a bounding box',
        description:
          'Fetches GTFS-RT VehiclePosition data from all configured feeds ' +
          'and returns vehicles within the specified bounding box. Results ' +
          'are enriched with route colors and short names. Responses are ' +
          'cached for 10 seconds per feed.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/shapes ───────────────────────────────────────────
    .get('/shapes', async ({ query, set, request }) => {
      try {
        if (!query.feedId || !query.routeId) {
          set.status = 400
          return { error: 'feedId and routeId are required' }
        }

        const result = await getRouteShape(query.feedId, query.routeId)
        if (!result) {
          set.status = 404
          return { error: 'Shape not found for this route' }
        }

        // Shapes are static GTFS data — cache aggressively
        set.headers['Cache-Control'] = 'public, max-age=86400'

        return result
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch route shape')
      }
    }, {
      query: t.Object({
        feedId: t.String(),
        routeId: t.String(),
      }),
      detail: {
        summary: 'Get route shape geometry',
        description:
          'Returns the GTFS shape coordinates for a specific route, ' +
          'used for snapping live vehicle positions to the actual route ' +
          'geometry on the map. Coordinates are in [lng, lat] order. ' +
          'Responses are cached for 24 hours (shapes are static GTFS data).',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/route-detail ─────────────────────────────────────
    .get('/route-detail', async ({ query, set, request }) => {
      try {
        if (!query.feedId || !query.routeId) {
          set.status = 400
          return { error: 'feedId and routeId are required' }
        }

        const result = await getRouteDetail(query.feedId, query.routeId)
        if (!result) {
          set.status = 404
          return { error: 'Route not found' }
        }

        set.headers['Cache-Control'] = 'public, max-age=3600'
        return result
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch route detail')
      }
    }, {
      query: t.Object({
        feedId: t.String(),
        routeId: t.String(),
      }),
      detail: {
        summary: 'Get route detail with ordered stops and shape',
        responses: routeDetailResponses,
        description:
          'Returns route metadata, geographically ordered stops, shape ' +
          'geometry, and related route IDs (same trunk line) for rendering ' +
          'an isolated route detail view.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/resolve-route ────────────────────────────────────
    .get('/resolve-route', async ({ query, set, request }) => {
      try {
        const lat = Number(query.lat)
        const lng = Number(query.lng)
        if (!query.routeId || isNaN(lat) || isNaN(lng)) {
          set.status = 400
          return { error: 'routeId, lat and lng are required' }
        }
        if (lat < -90 || lat > 90 || lng < -180 || lng > 180) {
          set.status = 400
          return { error: 'lat must be [-90,90], lng must be [-180,180]' }
        }
        const mode = isGtfsModeClass(query.mode) ? query.mode : null

        const result = await resolveRoute({
          routeId: query.routeId,
          lat,
          lng,
          mode,
          radius: clampNumber(query.radius, { min: 1, max: LIMITS.maxNearbyRadiusM }),
        })
        if (!result) {
          set.status = 404
          return { error: 'Route not found' }
        }

        set.headers['Cache-Control'] = 'public, max-age=3600'
        return result
      } catch (err) {
        return serverError(request, set, err, 'Failed to resolve route')
      }
    }, {
      query: t.Object({
        routeId: t.String(),
        lat: t.String(),
        lng: t.String(),
        mode: t.Optional(t.String()),
        radius: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Resolve a bare GTFS route id to its feed at a location',
        description:
          'A GTFS route_id is only unique within its feed, so a consumer ' +
          'holding one from a map tile cannot key route detail with it. ' +
          'Returns the (feedId, routeId) pair whose stops lie nearest the ' +
          'given point, preferring — but not requiring — a route of the ' +
          'given mode class (metro, tram, regional, bus, ferry, …).',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/route-vehicles ──────────────────────────────────
    .get('/route-vehicles', async ({ query, set, request }) => {
      try {
        if (!query.routeIds) {
          set.status = 400
          return { error: 'routeIds is required (comma-separated)' }
        }

        const routeIds = query.routeIds.split(',').map(s => s.trim()).filter(Boolean).slice(0, LIMITS.maxListItems)
        if (routeIds.length === 0) {
          set.status = 400
          return { error: 'routeIds must contain at least one route ID' }
        }

        return await getVehiclesForRoute(routeIds, query.feedId || undefined, fetchFn)
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch route vehicles')
      }
    }, {
      query: t.Object({
        routeIds: t.String(),
        feedId: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Get all vehicles on specific routes (no bounding box)',
        description:
          'Each vehicle carries `stopId` (`{feedId}_{stopId}`) and `stopStatus` (`STOPPED_AT`, `INCOMING_AT` or '
          + '`IN_TRANSIT_TO`) when the feed places it by stop. `estimated: true` marks a position worked out from that '
          + 'stop and the trip\'s predicted times rather than measured, as for the NYC subway, whose feed has no coordinates.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/trip-stops ──────────────────────────────────────
    .get('/trip-stops', async ({ query, set, request }) => {
      try {
        if (!query.feedId || !query.tripId) {
          set.status = 400
          return { error: 'feedId and tripId are required' }
        }
        const stops = await getTripStopTimes(query.feedId, query.tripId, fetchFn)
        return { stops }
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch trip stops')
      }
    }, {
      query: t.Object({ feedId: t.String(), tripId: t.String() }),
      detail: { summary: 'Get real-time stop times for a specific trip', tags: ['Transit'] },
    })

    // ── GET /transit/alerts ───────────────────────────────────────────
    .get('/alerts', async ({ query, set, request }) => {
      try {
        const ids = (value?: string) =>
          value ? value.split(',').map(s => s.trim()).filter(Boolean) : undefined

        return await getServiceAlerts({
          feedId: query.feedId || undefined,
          routeIds: ids(query.routeIds),
          stopIds: ids(query.stopIds),
          tripIds: ids(query.tripIds),
          includeUpcoming: query.includeUpcoming === 'true',
        }, fetchFn)
      } catch (err) {
        return serverError(request, set, err, 'Failed to fetch service alerts')
      }
    }, {
      query: t.Object({
        feedId: t.Optional(t.String()),
        routeIds: t.Optional(t.String()),
        stopIds: t.Optional(t.String()),
        tripIds: t.Optional(t.String()),
        includeUpcoming: t.Optional(t.String()),
      }),
      detail: {
        summary: 'Get GTFS-RT service alerts',
        description:
          'Fetches GTFS-RT ServiceAlert entities from configured feeds and ' +
          'returns those currently in effect, filtered to the routes, stops ' +
          'and trips the caller names (comma-separated, feed-local ids — pass ' +
          'feedId alongside them). Alerts informing only an agency match every ' +
          'filter. Pass includeUpcoming=true to also get alerts whose active ' +
          'period is still in the future. Sorted worst-first. Cached 60s per feed.',
        tags: ['Transit'],
      },
    })

    // ── GET /transit/bikes-allowed ────────────────────────────────────
    .get('/bikes-allowed', async ({ query, set, request }) => {
      try {
        if (!query.routes) {
          set.status = 400
          return { error: 'routes is required (comma-separated feedId_routeId pairs)' }
        }
        const pairs = query.routes.split(',').map(s => s.trim()).filter(Boolean).slice(0, LIMITS.maxListItems)
        const routes = pairs.map(pair => {
          const idx = pair.indexOf('_')
          if (idx === -1) return null
          return { feedId: pair.slice(0, idx), routeId: pair.slice(idx + 1) }
        }).filter(Boolean) as Array<{ feedId: string; routeId: string }>

        if (routes.length === 0) {
          set.status = 400
          return { error: 'No valid feedId_routeId pairs found' }
        }

        const { getBikesAllowed } = await import('../services/gtfs.service')
        return await getBikesAllowed(routes)
      } catch (err) {
        return serverError(request, set, err, 'Failed to check bikes allowed')
      }
    }, {
      query: t.Object({ routes: t.String() }),
      detail: { summary: 'Batch check bikes_allowed for routes', tags: ['Transit'] },
    })

    // ── Station infrastructure ────────────────────────────────────

    // Station detail: geometry, entrances, buildings
    .get('/station/:feedId/:stopId', async ({ params, set, request }) => {
      try {
        const result = await getStationDetail(params.feedId, params.stopId)
        if (!result) {
          set.status = 404
          return { error: 'Station not found' }
        }
        return result
      } catch (err) {
        return serverError(request, set, err, 'Failed to get station detail')
      }
    }, {
      params: t.Object({
        feedId: t.String({
          description:
            "Either the feed's `feed_id` or its transitland onestop id " +
            '(`f-dr5r-nyctsubway`). The onestop form lets a client holding a ' +
            'transitland stop key resolve a station without a second call.',
        }),
        stopId: t.String(),
      }),
      detail: {
        summary: 'Get station detail with entrances and building geometry',
        description:
          'Returns a GTFS station with its OSM-linked entrances (subway/train station ' +
          'entrances within 200m) and building polygon geometry. Entrances include ' +
          'descriptions, wheelchair accessibility, and level information. The feed may ' +
          "be given as a `feed_id` or as the feed's transitland onestop id, so a " +
          'transitland stop key `<feed-onestop-id>:<stop_id>` maps straight onto this route.',
        tags: ['Transit'],
      },
    })

    // Nearest entrance to a coordinate
    .get('/nearest-entrance', async ({ query, set, request }) => {
      try {
        const lat = parseFloat(query.lat)
        const lon = parseFloat(query.lon)
        const maxDistance = query.maxDistance ? parseFloat(query.maxDistance) : 500

        if (isNaN(lat) || isNaN(lon)) {
          set.status = 400
          return { error: 'Invalid lat/lon' }
        }

        const result = await getNearestEntrance(
          lat, lon, maxDistance, query.wheelchair === 'true', purposeOf(query.purpose),
        )
        if (!result) {
          set.status = 404
          return { error: 'No entrance found nearby' }
        }
        return result
      } catch (err) {
        return serverError(request, set, err, 'Failed to find nearest entrance')
      }
    }, {
      query: t.Object({
        lat: t.String(),
        lon: t.String(),
        maxDistance: t.Optional(t.String()),
        wheelchair: t.Optional(t.String()),
        purpose: t.Optional(t.Union([t.Literal('enter'), t.Literal('exit')], {
          description: 'What the entrance is for. `enter` skips exit-only entrances, `exit` skips entry-only ones.',
        })),
      }),
      detail: {
        summary: 'Find nearest station entrance to a coordinate',
        description:
          'Returns the closest subway or train station entrance to the given ' +
          'coordinate, within maxDistance meters (default 500m). Pass ' +
          'wheelchair=true for accessible access points only: entrances ' +
          'tagged wheelchair=no are excluded, vertical access requires ' +
          'elevators instead of stairs, and confirmed-accessible entrances ' +
          'are preferred. Pass `purpose` to skip entrances that only let you ' +
          'in or only let you out. Each entrance carries `cornerLabel`, where ' +
          'it is from the streets around it ("Broadway & West 28th Street · ' +
          'NW corner"), and `entryAllowed`/`exitAllowed`, from OSM ' +
          '`entrance=exit|entry` and agency open data; null means unknown.',
        tags: ['Transit'],
      },
    })

    // Precomputed in-station paths of a complex
    .get('/stations/:id/paths', async ({ params, query, set, request }) => {
      try {
        const result = await getStationPaths(osmId(params.id), {
          from: query.from ? osmId(query.from) : undefined,
          to: query.to ? osmId(query.to) : undefined,
          profile: query.profile,
        })
        if (!result) {
          set.status = 404
          return { error: 'Station not found' }
        }
        return result
      } catch (err) {
        return serverError(request, set, err, 'Failed to get station paths')
      }
    }, {
      params: t.Object({
        id: t.String({
          description:
            'The complex id, or the OSM id of any station or platform in it: `node/123` (URL-encoded as ' +
            '`node%2F123`) or the short form `n123`, `w123`, `r123`.',
        }),
      }),
      query: t.Object({
        from: t.Optional(t.String({ description: 'Only paths from this platform or entrance (OSM id).' })),
        to: t.Optional(t.String({ description: 'Only paths to this platform or entrance (OSM id).' })),
        profile: t.Optional(t.Union([t.Literal('foot'), t.Literal('wheelchair')], {
          description: '`foot` (default) or `wheelchair`, which avoids stairs and escalators.',
        })),
      }),
      detail: {
        summary: 'Walking paths inside a station complex',
        description:
          'Every platform-to-platform and platform-to-entrance time in a station complex, built from OSM ' +
          'at import. Each path says how it was made: `graph` (walked on the mapped station), `bridged` ' +
          '(a gap of up to 30 m in the map was bridged; `bridge` steps mark where), `agency` (the ' +
          "feed's pathways.txt) or `estimated` (from platform geometry where the map has no path). " +
          '`confidence` (0–1) and `uncertaintyS` (the p90 error of that source) say how far to trust it. ' +
          '`seconds` is from the platform centre; `bestSeconds` and `bestPosition` (0–1 along the ' +
          "platform's axis, see `axisBearing`) are from the best place to stand on the row's platform end. " +
          'Only `graph` and `bridged` paths carry a line (`geometry`, with `vertexLevels`) and `steps`; the ' +
          'others are times only and should not be drawn or narrated. The wheelchair profile has graph ' +
          'and bridged paths only.',
        tags: ['Transit'],
      },
    })

    // Every entrance near a coordinate, for choosing between them
    .get('/entrances', async ({ query, set, request }) => {
      try {
        const lat = parseFloat(query.lat)
        const lon = parseFloat(query.lon)
        if (isNaN(lat) || isNaN(lon)) {
          set.status = 400
          return { error: 'Invalid lat/lon' }
        }
        return await findEntrances(lat, lon, {
          maxDistanceM: clampNumber(query.maxDistance, { min: 1, max: 1000 }) ?? 500,
          wheelchair: query.wheelchair === 'true',
          purpose: purposeOf(query.purpose),
          limit: clampInt(query.limit, { min: 1, max: 50 }) ?? 20,
        })
      } catch (err) {
        return serverError(request, set, err, 'Failed to list entrances')
      }
    }, {
      query: t.Object({
        lat: t.String(),
        lon: t.String(),
        maxDistance: t.Optional(t.String({ description: 'Search radius in meters (default 500, max 1000).' })),
        wheelchair: t.Optional(t.String()),
        purpose: t.Optional(t.Union([t.Literal('enter'), t.Literal('exit')], {
          description: 'What the entrance is for. `enter` skips exit-only entrances, `exit` skips entry-only ones.',
        })),
        limit: t.Optional(t.String({ description: 'Most entrances to return (default 20, max 50).' })),
      }),
      detail: {
        summary: 'List station entrances near a coordinate',
        description:
          'The candidates `/transit/nearest-entrance` chooses from, nearest ' +
          'first: every access point of the best tier within maxDistance, with ' +
          'the same fields. Lets a router weigh each entrance against the walk ' +
          'to it rather than taking the one nearest the platform.',
        tags: ['Transit'],
      },
    })
}

/** `w123` → `way/123`; anything else passes through. */
function osmId(id: string): string {
  const short = id.match(/^([nwr])(\d+)$/)
  if (!short) return decodeURIComponent(id)
  return `${{ n: 'node', w: 'way', r: 'relation' }[short[1] as 'n' | 'w' | 'r']}/${short[2]}`
}

export const transitRoutes = createTransitRoutes()
