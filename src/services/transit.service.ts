/**
 * Transit Routing Service (MOTIS)
 *
 * Plans trips on the MOTIS transit router and adapts its responses into
 * Barrelman's itinerary format. Walking legs are straight-line estimates;
 * the Parchment server replaces them with GraphHopper walking routes during
 * trip composition. See the Planning section for how a trip is searched.
 */

import type { PathStructure } from '../lib/route-structures/profile'
import { addLegStructures } from './transit-structures.service'
import { exactCall, fits, refineTime, staticTripId, type LiveFeed } from '../lib/rt-normalize/exact-times'
import { runStart } from '../lib/rt-normalize/untracked-runs'
import { liveCalls } from './rt-normalize.service'
import { db } from '../db'
import { interchangeableRoutesCache } from '../lib/cache'
import { haversine } from './route.service'
import { sql, type SQL } from 'drizzle-orm'
import {
  PARK_SEC,
  isRailOrFerryMode,
  parkAndRideStations,
  routeDrive,
} from './park-and-ride'
import {
  ensurePricing,
  pricingForLeg,
  type RentalPricing,
} from './rental-pricing.service'
import { attributionFor, excludedFeedIds, servableOnly } from './feed-license.service'
import { directionLabelsFor, stopKey } from './station-labels.service'
import { findMovedStops, withoutMovedStops, type PlacedStop } from './motis-stop-places'
import { settleTransferWalks } from '../lib/transfer-walks'
import { GATED_MODES, relocateTransfer, type Trip } from '../lib/transfer-relocation'
import { EXTRA_FARE_S } from '../lib/station-graph/guidance'
import { enrichStationGuidance, type BoardingPosition, type StationAccessChoice, type TransitTransfer } from './station-guidance.service'
import type { FeedAttribution } from '../lib/feed-license'

// ── Types ───────────────────────────────────────────────────────────

export interface TransitRouteRequest {
  from: { lat: number; lng: number }
  to: { lat: number; lng: number }
  /** ISO 8601 datetime for departure or arrival */
  time?: string
  /** If true, `time` is interpreted as desired arrival time */
  arriveBy?: boolean
  /** Number of itinerary alternatives to return */
  numItineraries?: number
  /** Search window in seconds (MOTIS default when omitted) */
  searchWindow?: number
  /** Transit modes to include */
  transitModes?: TransitMode[]
  /** Maximum walking distance in meters (for MOTIS's internal access/egress) */
  maxWalkDistance?: number
  /** Maximum number of transfers */
  maxTransfers?: number
  /** Require wheelchair-accessible vehicles and stops */
  wheelchair?: boolean
}

export type TransitMode = 'BUS' | 'RAIL' | 'TRAM' | 'SUBWAY' | 'FERRY' | 'CABLE_CAR' | 'GONDOLA' | 'FUNICULAR'

export const ALL_TRANSIT_MODES: TransitMode[] = [
  'BUS', 'RAIL', 'TRAM', 'SUBWAY', 'FERRY',
]

export interface TransitRouteResponse {
  itineraries: TransitItinerary[]
  /** One credit line per GTFS feed whose trips appear in the itineraries. */
  attribution?: FeedAttribution[]
  /** Why the plan came back empty, when it did. Absent on a plan with itineraries. */
  warnings?: string[]
  metadata?: {
    searchWindow: number
    nextPageCursor?: string
    prevPageCursor?: string
    /**
     * Echoes that bike carriage was actually enforced on this search.
     *
     * A caller cannot tell "no carriage data, so no results" from "this
     * server is too old to know the flag and ignored it" — the second would
     * hand back rides the bike may not be allowed on. Echoing lets the
     * caller require the confirmation and fail safe without it.
     */
    requireBikeTransport?: boolean
  }
}

export interface TransitItinerary {
  /** Total duration in seconds */
  duration: number
  /** ISO 8601 start time */
  startTime: string
  /** ISO 8601 end time */
  endTime: string
  /** Total walking time in seconds */
  walkTime: number
  /** Total transit time in seconds */
  transitTime: number
  /** Total waiting time in seconds */
  waitingTime: number
  /** Total walking distance in meters */
  walkDistance: number
  /** Number of transfers */
  transfers: number
  /** Ordered legs of this itinerary */
  legs: TransitLeg[]
  /** Total fare from GTFS fare data (via MOTIS). Undefined if no fare data available. */
  fare?: {
    currency: string
    amount: number
  }
  /**
   * How many separate fares this trip charges — how many times a rider
   * reaches for their card, which is not the same as the number of legs.
   *
   * MOTIS groups an itinerary's legs into FARE TRANSFERS: consecutive legs
   * joined by a matching GTFS fare_transfer_rule become one payment, legs
   * with no rule between them become two. So a subway change inside the
   * gates is one payment across two legs, while stepping out to another
   * operator is two. Undefined when the feeds carry no fare data and there
   * is nothing to group by.
   */
  farePayments?: number
}

/** MOTIS street modes for intermodal routing */
export type MotisStreetMode = 'WALK' | 'BIKE' | 'CAR' | 'CAR_PARKING' | 'RENTAL'

/** MOTIS transit modes */
export type MotisTransitMode = 'TRANSIT' | 'BUS' | 'RAIL' | 'TRAM' | 'SUBWAY' | 'FERRY' | 'COACH' | 'REGIONAL_RAIL' | 'SUBURBAN' | 'HIGHSPEED_RAIL' | 'LONG_DISTANCE' | 'FUNICULAR' | 'AERIAL_LIFT'

/** GBFS rental vehicle form factors */
export type RentalFormFactor = 'BICYCLE' | 'CARGO_BICYCLE' | 'CAR' | 'MOPED' | 'SCOOTER_STANDING' | 'SCOOTER_SEATED' | 'OTHER'

export interface IntermodalRouteRequest extends TransitRouteRequest {
  /** Modes for first mile (coordinate → first transit stop). Default: ['WALK'] */
  preTransitModes?: MotisStreetMode[]
  /** Modes for last mile (last transit stop → coordinate). Default: ['WALK'] */
  postTransitModes?: MotisStreetMode[]
  /** Direct (non-transit) modes to also compute. Default: ['WALK'] */
  directModes?: MotisStreetMode[]
  /** Max duration (s) for direct (non-transit) connections. MOTIS defaults
   *  to 1800, which silently drops e.g. a 31-minute shared-bike ride. */
  maxDirectTime?: number
  /** Max first-mile time in seconds (default 900 = 15 min) */
  maxPreTransitTime?: number
  /** Max last-mile time in seconds (default 900 = 15 min) */
  maxPostTransitTime?: number
  /** Filter rental vehicles to specific form factors */
  preTransitRentalFormFactors?: RentalFormFactor[]
  postTransitRentalFormFactors?: RentalFormFactor[]
  /**
   * Minutes reserved per interchange (MOTIS additionalTransferTime).
   * Default 3 — discourages marginal-gain transfer chains. Callers can
   * raise it (e.g. 15) to sweep for least-transfer itineraries that pure
   * time-optimal search would Pareto-dominate away.
   */
  additionalTransferTime?: number
  /**
   * Restrict to trips that allow bike carriage, for riding a bike onto
   * transit and off again at the far end.
   *
   * Answered from GTFS `bikes_allowed`, where "no information" counts as no —
   * so a feed that omits it yields nothing rather than a guess.
   */
  requireBikeTransport?: boolean
}

export interface TransitLeg {
  /** WALK, BIKE, CAR, CAR_PARKING, RENTAL, BUS, RAIL, TRAM, SUBWAY, FERRY, etc. */
  mode: string
  /** Start location */
  from: TransitLegPlace
  /** End location */
  to: TransitLegPlace
  /** ISO 8601 departure time */
  startTime: string
  /** ISO 8601 arrival time */
  endTime: string
  /** Duration in seconds */
  duration: number
  /** Distance in meters */
  distance: number
  /** GeoJSON LineString geometry */
  geometry?: {
    type: 'LineString'
    coordinates: [number, number][]
  }
  /** Bridges and tunnels the vehicle runs over and through, as on /route; absent where they were not looked up. */
  structures?: PathStructure[]
  /** True for transit legs, false for walking/cycling/rental/car */
  transitLeg: boolean

  // Transit-only fields (undefined for walking legs)
  /** GTFS route short name (e.g. "9", "Blue Line") */
  routeShortName?: string
  /** GTFS route long name */
  routeLongName?: string
  /** Route color hex (without #) */
  routeColor?: string
  /** Route text color hex (without #) */
  routeTextColor?: string
  /** Agency name */
  agencyName?: string
  /** Agency ID */
  agencyId?: string
  /** GTFS trip ID */
  tripId?: string
  /** Trip headsign */
  headsign?: string
  /** Name of the trip's final stop, which can differ from the headsign. */
  lastStopName?: string
  /** GTFS stop ID of the trip's final stop. */
  lastStopId?: string
  /** What the boarding platform's signs call this direction ("Uptown & The
   *  Bronx"), where agency data or OSM says. The headsign names the terminal. */
  directionLabel?: string
  /** GTFS route ID */
  routeId?: string
  /** GTFS direction_id ("0"/"1") — which way the trip runs; used to filter the
   *  merged departure board to the rider's direction. */
  directionId?: string
  /** Intermediate stops (between boarding and alighting) */
  intermediateStops?: TransitLegPlace[]
  /** Every route that runs this exact board→…→alight station sequence directly
   *  (interchangeable lines — the 4 and the 5, the N and the Q), derived from
   *  GTFS trip patterns rather than from what MOTIS returned. Includes this
   *  leg's own route. Present (length ≥ 2) only when a true alternate exists. */
  interchangeableRoutes?: InterchangeableRoute[]

  // Realtime fields (present when MOTIS has GTFS-RT data)
  /** True if this leg has realtime data */
  realTime?: boolean
  /** Departure delay in seconds (positive = late, negative = early) */
  departureDelay?: number
  /** Arrival delay in seconds */
  arrivalDelay?: number

  // Rental/shared mobility fields (present for RENTAL legs from GBFS)
  /** GBFS rental provider name */
  rentalProvider?: string
  /** GBFS station name (for docked rentals) */
  rentalStationName?: string
  /** Vehicle form factor (BICYCLE, SCOOTER_STANDING, etc.) */
  rentalFormFactor?: string
  /** GBFS station ID */
  rentalStationId?: string
  /** Deep link URI for unlocking the rental vehicle */
  rentalUri?: string
  /** Propulsion type (HUMAN, ELECTRIC_ASSIST, ELECTRIC) */
  rentalPropulsionType?: string
  /** Destination station name (for docked returns) */
  rentalToStationName?: string
  /** GBFS system_id (joins the leg to its operator's pricing). */
  rentalSystemId?: string
  /** Estimated fare from the operator's GBFS pricing feed, when published. */
  rentalPricing?: RentalPricing

  // Station guidance, from the station paths build (transit legs only)
  /** The entrance to use for the first ride: shortest street walk plus station path. */
  entrance?: StationAccessChoice
  /** The exit to use after the last ride. */
  exit?: StationAccessChoice
  /** How the rider gets here from the previous ride. */
  transfer?: TransitTransfer
  /** Where to stand so the train stops next to the exit or transfer. */
  boardingPosition?: BoardingPosition
}

/** A route that serves a leg's exact station sequence directly. */
export interface InterchangeableRoute {
  routeId: string
  shortName?: string
  longName?: string
  routeType?: number
  color?: string
  textColor?: string
}

export interface TransitLegPlace {
  name: string
  lat: number
  lng: number
  /** GTFS stop ID (only for transit stops) */
  stopId?: string
  /** ISO 8601 arrival time at this place */
  arrival?: string
  /** ISO 8601 departure time from this place */
  departure?: string
  /** Platform/track code */
  platformCode?: string
}

export interface NearbyStopsRequest {
  lat: number
  lng: number
  /** Search radius in meters (default 1000) */
  radius?: number
  /** Maximum number of stops to return (default 20) */
  limit?: number
}

export interface NearbyStop {
  stopId: string
  feedId: string
  stopName: string
  stopCode: string | null
  lat: number
  lng: number
  distance: number
  locationType: number
  parentStation: string | null
  wheelchairBoarding: number
  platformCode: string | null
}

export interface StopRoutesResult {
  routeId: string
  feedId: string
  routeShortName: string | null
  routeLongName: string | null
  routeType: number
  routeColor: string | null
  routeTextColor: string | null
  agencyName: string | null
  /**
   * How a rider reaches this line from the stop asked about.
   *
   * `station` — it calls at this station; a board here shows it departing.
   * `transfer` — it calls at another station the agency's `transfers.txt`
   * connects to this one, so it is reachable without leaving the paid area:
   * the J and Z at Chambers St from Brooklyn Bridge–City Hall. Useful to
   * offer, wrong to list as departing from here.
   * `nearby` — it calls at a stop within walking distance that the feed does
   * not join to this station. Usually another agency's: the M22 outside
   * Brooklyn Bridge–City Hall. Carries no promise about fare.
   */
  via: 'station' | 'transfer' | 'nearby'
  /** Metres to the nearest stop serving this line, on `nearby` rows only. */
  distanceM?: number
}

export type FetchFn = (url: string, init?: RequestInit) => Promise<Response>

// ── Activity tracking (for warm-up idle-gating) ─────────────────────

// When MOTIS last served a *real*, HTTP-driven transit query. The warm-up
// loop reads this so it can stand down while live traffic is already keeping
// MOTIS hot — warm-up only needs to fill genuine idle gaps, and firing it
// alongside real requests would just add MOTIS contention. Set by the route
// handlers (not by getIntermodalRoute itself, which the in-process warm-up
// calls directly and must not count as activity).
let lastTransitActivityAt = 0

/** Record a real transit query — call from HTTP route handlers only. */
export function markTransitActivity(): void {
  lastTransitActivityAt = Date.now()
}

/** Milliseconds since the last real transit query (huge before the first). */
export function transitIdleMs(): number {
  return Date.now() - lastTransitActivityAt
}

// ── MOTIS client ────────────────────────────────────────────────────

function getMotisUrl(): string {
  return process.env.MOTIS_URL || 'http://barrelman-motis:8080'
}

/**
 * Decode a Google Encoded Polyline into [lng, lat] coordinate pairs.
 * MOTIS v2 returns geometry in the OTPAPI `legGeometry.points` format
 * using precision 7 (1e7), not the Google Maps standard precision 5.
 */
function decodePolyline(encoded: string, precision = 7): [number, number][] {
  const factor = 10 ** precision
  const coords: [number, number][] = []
  let index = 0
  let lat = 0
  let lng = 0

  while (index < encoded.length) {
    let shift = 0
    let result = 0
    let byte: number

    do {
      byte = encoded.charCodeAt(index++) - 63
      result |= (byte & 0x1f) << shift
      shift += 5
    } while (byte >= 0x20)

    lat += result & 1 ? ~(result >> 1) : result >> 1

    shift = 0
    result = 0

    do {
      byte = encoded.charCodeAt(index++) - 63
      result |= (byte & 0x1f) << shift
      shift += 5
    } while (byte >= 0x20)

    lng += result & 1 ? ~(result >> 1) : result >> 1

    coords.push([lng / factor, lat / factor])
  }

  return coords
}

/** Convert epoch milliseconds to ISO 8601 string */
function epochToIso(epoch: number): string {
  return new Date(epoch).toISOString()
}

const STREET_MODES = new Set(['WALK', 'BIKE', 'BICYCLE', 'CAR', 'CAR_PARKING', 'CAR_DROPOFF', 'RENTAL'])

/** Adapt a single MOTIS/OTPAPI leg into our format */
/** Each leg's timezone, from MOTIS, for reading the run start inside its trip id. */
const legTimezones = new WeakMap<TransitLeg, string>()

function adaptLeg(leg: any): TransitLeg {
  const isTransit = !STREET_MODES.has(leg.mode)

  let geometry: TransitLeg['geometry'] | undefined
  if (leg.legGeometry?.points) {
    geometry = {
      type: 'LineString',
      coordinates: decodePolyline(leg.legGeometry.points, leg.legGeometry.precision ?? 7),
    }
  }

  const adapted: TransitLeg = {
    mode: leg.mode,
    from: {
      name: leg.from?.name || '',
      lat: leg.from?.lat,
      lng: leg.from?.lon,
      stopId: leg.from?.stopId || undefined,
      arrival: leg.from?.arrival != null ? epochToIso(leg.from.arrival) : undefined,
      departure: leg.from?.departure != null ? epochToIso(leg.from.departure) : undefined,
      platformCode: leg.from?.platformCode || undefined,
    },
    to: {
      name: leg.to?.name || '',
      lat: leg.to?.lat,
      lng: leg.to?.lon,
      stopId: leg.to?.stopId || undefined,
      arrival: leg.to?.arrival != null ? epochToIso(leg.to.arrival) : undefined,
      departure: leg.to?.departure != null ? epochToIso(leg.to.departure) : undefined,
      platformCode: leg.to?.platformCode || undefined,
    },
    startTime: epochToIso(leg.startTime),
    endTime: epochToIso(leg.endTime),
    duration: leg.duration ?? Math.round((leg.endTime - leg.startTime) / 1000),
    distance: leg.distance ?? 0,
    geometry,
    transitLeg: isTransit,
  }

  if (isTransit) {
    adapted.routeShortName = leg.routeShortName || undefined
    adapted.routeLongName = leg.routeLongName || undefined
    adapted.routeColor = leg.routeColor || undefined
    adapted.routeTextColor = leg.routeTextColor || undefined
    adapted.agencyName = leg.agencyName || undefined
    adapted.agencyId = leg.agencyId || undefined
    adapted.tripId = leg.tripId || undefined
    adapted.headsign = leg.headsign || undefined
    adapted.lastStopName = leg.tripTo?.name || undefined
    adapted.lastStopId = leg.tripTo?.stopId || undefined
    adapted.routeId = leg.routeId || undefined
    adapted.directionId = leg.directionId != null ? String(leg.directionId) : undefined

    if (Array.isArray(leg.intermediateStops)) {
      adapted.intermediateStops = leg.intermediateStops.map((s: any) => ({
        name: s.name || '',
        lat: s.lat,
        lng: s.lon,
        stopId: s.stopId || undefined,
        arrival: s.arrival != null ? epochToIso(s.arrival) : undefined,
        departure: s.departure != null ? epochToIso(s.departure) : undefined,
        platformCode: s.platformCode || undefined,
      }))
    }

    if (leg.from?.tz) legTimezones.set(adapted, leg.from.tz)

    // Pass through GTFS-RT realtime fields when available
    if (leg.realTime != null) adapted.realTime = leg.realTime
    if (leg.departureDelay != null) adapted.departureDelay = leg.departureDelay
    if (leg.arrivalDelay != null) adapted.arrivalDelay = leg.arrivalDelay
  }

  // Rental/shared mobility fields (GBFS legs from intermodal routing)
  if (leg.mode === 'RENTAL' && leg.rental) {
    adapted.rentalProvider = leg.rental.systemName || leg.rental.providerGroupId || undefined
    adapted.rentalStationName = leg.rental.fromStationName || leg.from?.name || undefined
    adapted.rentalFormFactor = leg.rental.formFactor || undefined
    adapted.rentalStationId = leg.from?.stopId || undefined
    adapted.rentalUri = leg.rental.rentalUriIOS || leg.rental.rentalUriAndroid || leg.rental.rentalUriWeb || undefined
    adapted.rentalPropulsionType = leg.rental.propulsionType || undefined
    adapted.rentalToStationName = leg.rental.toStationName || leg.to?.name || undefined
    adapted.rentalSystemId = leg.rental.systemId || leg.rental.providerId || undefined
    // Pricing is read from a cache pre-warmed by the caller (ensurePricing);
    // absent until then, and absent for systems with no published fares.
    adapted.rentalPricing = pricingForLeg(
      adapted.rentalSystemId,
      adapted.duration,
      adapted.distance,
    )
  }

  return adapted
}

/** Which MOTIS fare payment a leg falls in, where the feeds publish fares. */
const fareGroupOf = new WeakMap<TransitLeg, number>()

/** Whether one payment covers both legs; null without fare data. */
function oneFare(a: TransitLeg, b: TransitLeg): boolean | null {
  const x = fareGroupOf.get(a), y = fareGroupOf.get(b)
  return x === undefined || y === undefined ? null : x === y
}

/** Adapt a MOTIS/OTPAPI itinerary into our format */
function adaptItinerary(itin: any): TransitItinerary {
  const adapted: TransitItinerary = {
    duration: itin.duration,
    startTime: epochToIso(itin.startTime),
    endTime: epochToIso(itin.endTime),
    walkTime: itin.walkTime ?? 0,
    transitTime: itin.transitTime ?? 0,
    waitingTime: itin.waitingTime ?? 0,
    walkDistance: itin.walkDistance ?? 0,
    transfers: itin.transfers ?? 0,
    legs: (itin.legs || []).map(adaptLeg),
  }

  const fare = extractFare(itin)
  if (fare) adapted.fare = fare
  const payments = countFarePayments(itin)
  if (payments != null) {
    adapted.farePayments = payments
    ;(itin.legs || []).forEach((leg: any, i: number) => {
      if (leg.fareTransferIndex != null) fareGroupOf.set(adapted.legs[i], leg.fareTransferIndex)
    })
  }

  return adapted
}

/**
 * How many separate fares an itinerary charges, per MOTIS's own grouping.
 *
 * `fareTransfers` IS the answer: MOTIS emits one entry per fare payment,
 * having already applied the feeds' fare_transfer_rules. We only have to
 * refuse to report it when it means nothing — with no fare data at all
 * MOTIS still emits one empty entry per leg, which would read as "every
 * leg costs a fare" when the truth is that nobody knows.
 */
export function countFarePayments(itin: any): number | undefined {
  if (!Array.isArray(itin?.fareTransfers) || itin.fareTransfers.length === 0) {
    return undefined
  }
  const priced = itin.fareTransfers.some((ft: any) =>
    (ft?.effectiveFareLegProducts ?? []).some((alts: any[]) => alts?.length) ||
    (ft?.transferProducts ?? []).length > 0,
  )
  return priced ? itin.fareTransfers.length : undefined
}

/** Extract the total fare from a MOTIS itinerary's GTFS Fares v2 data. */
export function extractFare(itin: any): { currency: string; amount: number } | undefined {
  // GTFS Fares v2 (MOTIS withFares=true): fareTransfers[] groups the
  // itinerary's fare legs. Per fare leg, effectiveFareLegProducts lists
  // alternatives (rider categories); each alternative is a product set to
  // combine. Take the default rider category (else the first alternative)
  // and sum across legs, plus any explicit transfer products. If ANY fare
  // leg has no products (its agency publishes no fares — e.g. the MTA),
  // the itinerary's true cost is unknown: report nothing rather than a
  // misleading partial sum.
  if (Array.isArray(itin.fareTransfers) && itin.fareTransfers.length > 0) {
    let total = 0
    let currency: string | undefined
    let found = false
    const addProduct = (p: any) => {
      if (p?.amount == null) return
      total += p.amount
      currency ||= p.currency
      found = true
    }
    for (const ft of itin.fareTransfers) {
      for (const alternatives of ft.effectiveFareLegProducts ?? []) {
        if (!alternatives?.length) return undefined // unpriced fare leg
        const pick =
          alternatives.find((products: any[]) =>
            products?.some((p) => p?.riderCategory?.isDefaultFareCategory),
          ) ?? alternatives[0]
        for (const p of pick ?? []) addProduct(p)
      }
      for (const p of ft.transferProducts ?? []) addProduct(p)
    }
    if (found) {
      return { currency: currency || 'USD', amount: Math.round(total * 100) / 100 }
    }
  }

  return undefined
}

// ── Planning ────────────────────────────────────────────────────────
//
// Every query, whatever its shape, goes through `planParams` (what a
// MOTIS plan search means) and `motisPlan` (sending it and reading the
// answer). Two front doors sit on top:
//
// - `planWalkTransit` for the ordinary case, walking at both ends. We hand
//   MOTIS every stop within walking range of each end, with its walk time, in
//   one search. MOTIS's own access walks need its street graph, which a large
//   network can't have (the US breaks its 16-ways-per-node limit and the build
//   falls back to timetable-only), and even with one they strand platforms
//   whose entrances OSM doesn't join to the sidewalk. The walk legs we add are
//   straight lines; Parchment re-routes them on GraphHopper.
// - `planParkAndRide` for driving to the train: a GraphHopper drive to a rail
//   or ferry station, then a search from that station.
// - `planFromCoordinates` for bike and rental access, which need MOTIS's
//   street graph and return nothing on a timetable-only build.
//
// All hand their itineraries to `rankItineraries`.

/** Walking speed (m/s) for station reach and straight-line access times.
 *  Real geometry and timing come from GraphHopper downstream. */
const WALK_MPS = 1.25
/** Minutes MOTIS reserves per interchange unless the caller says otherwise. */
const DEFAULT_TRANSFER_PAD_MIN = 3

/** Search radius bounds (m) at each end, whatever walk time is asked for. */
const MIN_STATION_RADIUS = 500
const MAX_STATION_RADIUS = 2500

/** Bounds one search's offsets in a dense core at the widest radius. */
const MAX_END_STOPS = 1500

/** How much heavier walking counts in the less-walking search. */
const WALK_AVERSION = 2

/** The parameters every MOTIS plan search shares, whatever its places are. */
function planParams(request: IntermodalRouteRequest, fromPlace: string, toPlace: string): URLSearchParams {
  const params = new URLSearchParams({
    fromPlace,
    toPlace,
    time: (request.time ? new Date(request.time) : new Date()).toISOString(),
    arriveBy: String(request.arriveBy ?? false),
    numItineraries: String(request.numItineraries ?? 5),
    // Fare computation from GTFS Fares v2 (native or synthesized from v1
    // by import/inject-fares-v2.ts). Cheap when a feed has no fare data.
    withFares: 'true',
    // Pad each interchange (default 3 min) so RAPTOR stops surfacing
    // marginal-gain transfer chains: a one-block bus hop that saves 90
    // seconds, three-vehicle relays. Genuinely faster transfers survive,
    // and itineraries tolerate a late connection better.
    additionalTransferTime: String(request.additionalTransferTime ?? DEFAULT_TRANSFER_PAD_MIN),
  })
  if (request.searchWindow != null) params.set('searchWindow', String(request.searchWindow))
  if (request.maxTransfers != null) params.set('maxTransfers', String(request.maxTransfers))
  if (request.transitModes?.length) params.set('transitModes', request.transitModes.join(','))
  if (request.wheelchair) params.set('wheelchair', 'true')
  if (request.requireBikeTransport) params.set('requireBikeTransport', 'true')
  return params
}

/** A stop a search may start or end at, and the seconds between it and the query point. */
interface StopOffset extends PlacedStop {
  duration: number
}

interface PlanOffsets {
  fromOffsets: StopOffset[]
  toOffsets: StopOffset[]
}

/**
 * Run one MOTIS plan search and adapt what comes back. With `offsets`, MOTIS
 * starts and ends at exactly those stops (only its v6 POST endpoint takes them).
 */
async function motisPlan(
  params: URLSearchParams,
  request: IntermodalRouteRequest,
  fetchFn: FetchFn,
  offsets?: PlanOffsets,
): Promise<TransitRouteResponse> {
  const response = offsets
    ? await fetchFn(`${getMotisUrl()}/api/v6/plan?${params}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          fromOffsets: offsets.fromOffsets.map(({ stopId, duration }) => ({ stopId, duration })),
          toOffsets: offsets.toOffsets.map(({ stopId, duration }) => ({ stopId, duration })),
        }),
        signal: AbortSignal.timeout(20_000),
      })
    : await fetchFn(`${getMotisUrl()}/api/v1/plan?${params}`, {
        signal: AbortSignal.timeout(20_000),
      })
  if (!response.ok) throw new MotisError(response.status, await response.text())

  const data = await response.json() as any
  const raw: any[] = [...(data.itineraries ?? []), ...(data.direct ?? [])]

  // Fire-and-forget rental pricing warm-up — don't block the response.
  // pricingForLeg() returns nothing on a cache miss; the next request has it.
  const rentalSystemIds = raw.flatMap((it: any) =>
    (it.legs ?? [])
      .filter((l: any) => l.mode === 'RENTAL' && l.rental)
      .map((l: any) => l.rental.systemId || l.rental.providerId)
      .filter(Boolean),
  )
  if (rentalSystemIds.length) ensurePricing(rentalSystemIds).catch(() => {})

  return {
    itineraries: raw.map(adaptItinerary),
    metadata: {
      searchWindow: data.searchWindowUsed ?? 0,
      nextPageCursor: data.nextPageCursor || undefined,
      prevPageCursor: data.previousPageCursor || undefined,
      ...(request.requireBikeTransport && { requireBikeTransport: true }),
    },
  }
}

const feedOf = (motisStopId?: string) => motisStopId?.slice(0, motisStopId.indexOf('_'))
const stopOf = (motisStopId: string) => motisStopId.slice(motisStopId.indexOf('_') + 1)

/**
 * A timetable leg on a run that should have started, which the agency
 * reports other trains of its route but not this one: it isn't running.
 */
function untrackedLeg(leg: TransitLeg, live: LiveFeed | undefined, now: number): boolean {
  const tz = legTimezones.get(leg)
  if (leg.realTime || !leg.tripId || !tz || !live?.trips.size) return false
  const route = leg.routeId?.slice(leg.routeId.indexOf('_') + 1)
  const start = runStart(leg.tripId, tz)
  return !!route && live.routes.has(route) && !live.trips.has(staticTripId(leg.tripId)) && start != null && start <= now - 5 * 60
}

/** Transit legs' times to the agency's second, without plans riding runs the agency says aren't running. */
async function refineLiveLegs(result: TransitRouteResponse) {
  const itineraries = result.itineraries
  const legs = itineraries.flatMap((it) => it.legs).filter((l) => l.transitLeg && l.tripId)
  const feedIds = [...new Set(legs.map((l) => feedOf(l.from.stopId)).filter((f): f is string => !!f))]
  const calls = new Map<string, LiveFeed>()
  await Promise.race([
    Promise.allSettled(feedIds.map(async (id) => calls.set(id, await liveCalls(id)))),
    Bun.sleep(1500),
  ])
  const at = (place: TransitLegPlace, tripId: string) =>
    place.stopId ? exactCall(calls.get(feedOf(place.stopId)!), tripId, stopOf(place.stopId)) : undefined
  for (const leg of legs) {
    for (const place of [leg.from, ...(leg.intermediateStops ?? []), leg.to]) {
      const exact = at(place, leg.tripId!)
      if (place === leg.from && fits(place.departure, exact?.departure ?? exact?.arrival)) leg.realTime = true
      place.arrival = refineTime(place.arrival, exact?.arrival ?? exact?.departure)
      place.departure = refineTime(place.departure, exact?.departure ?? exact?.arrival)
    }
    const moved = (from: string, to: string) => (Date.parse(to) - Date.parse(from)) / 1000
    if (leg.from.departure && leg.from.departure !== leg.startTime) {
      leg.departureDelay = (leg.departureDelay ?? 0) + moved(leg.startTime, leg.from.departure)
      leg.startTime = leg.from.departure
    }
    if (leg.to.arrival && leg.to.arrival !== leg.endTime) {
      leg.arrivalDelay = (leg.arrivalDelay ?? 0) + moved(leg.endTime, leg.to.arrival)
      leg.endTime = leg.to.arrival
    }
    leg.duration = Math.round((Date.parse(leg.endTime) - Date.parse(leg.startTime)) / 1000)
  }
  const now = Date.now() / 1000
  const running = itineraries.filter((it) => !it.legs.some((l) => l.transitLeg && untrackedLeg(l, calls.get(feedOf(l.from.stopId) ?? ''), now)))
  if (running.length) result.itineraries = running
}

/** Bike and rental access: MOTIS routes the street legs itself. */
function planFromCoordinates(request: IntermodalRouteRequest, fetchFn: FetchFn): Promise<TransitRouteResponse> {
  const params = planParams(
    request,
    `${request.from.lat},${request.from.lng}`,
    `${request.to.lat},${request.to.lng}`,
  )
  const pre = request.preTransitModes ?? []
  const post = request.postTransitModes ?? []
  if (pre.length) params.set('preTransitModes', pre.join(','))
  if (post.length) params.set('postTransitModes', post.join(','))

  // MOTIS defaults to 25m for matching coordinates/stops to the street
  // network, which strands off-street platforms (e.g. NYC subway stops
  // under Union Square Park): they become unreachable for access/egress,
  // so riders get bus-first detours instead of boarding the subway. 250m
  // keeps every platform reachable; the walk is still street-routed.
  // RENTAL queries keep the default — the wider radius multiplies GBFS
  // candidate links and blows those queries from ~2s to 20s+, and rental
  // stations are curbside anyway.
  if (![...pre, ...post].includes('RENTAL')) params.set('maxMatchingDistance', '250')

  // MOTIS computes a direct walk unless told otherwise, which is slow.
  // Its 1800s cap on direct rides truncates legitimate ones (a 31-minute
  // shared bike across Brooklyn vanishes), so default to an hour.
  if (request.directModes?.length) {
    params.set('directModes', request.directModes.join(','))
    params.set('maxDirectTime', String(request.maxDirectTime ?? 3600))
  } else {
    params.set('maxDirectTime', '0')
  }

  if (request.maxPreTransitTime != null) params.set('maxPreTransitTime', String(request.maxPreTransitTime))
  if (request.maxPostTransitTime != null) params.set('maxPostTransitTime', String(request.maxPostTransitTime))
  if (request.preTransitRentalFormFactors?.length) {
    params.set('preTransitRentalFormFactors', request.preTransitRentalFormFactors.join(','))
  }
  if (request.postTransitRentalFormFactors?.length) {
    params.set('postTransitRentalFormFactors', request.postTransitRentalFormFactors.join(','))
  }

  return motisPlan(params, request, fetchFn)
}

interface Station {
  feedId: string
  stationId: string
  lat: number
  lng: number
}

/** Stops within `radiusM` of a point, nearest first. */
async function stopsWithin(at: { lat: number; lng: number }, radiusM: number): Promise<Station[]> {
  const point = sql`ST_SetSRID(ST_MakePoint(${at.lng}, ${at.lat}), 4326)::geography`
  const rows = (await db.execute(sql`
    SELECT feed_id, stop_id, stop_lat, stop_lon
    FROM gtfs_stops
    WHERE ST_DWithin(geom::geography, ${point}, ${radiusM})
      AND (location_type = 0 OR location_type IS NULL)
    ORDER BY ST_Distance(geom::geography, ${point})
    LIMIT ${MAX_END_STOPS}
  `)) as any[]
  return rows.map((r) => ({ feedId: r.feed_id, stationId: r.stop_id, lat: r.stop_lat, lng: r.stop_lon }))
}

/** Straight-line walking time between two points, in whole seconds. */
function walkSeconds(a: { lat: number; lng: number }, b: { lat: number; lng: number }): number {
  return Math.max(1, Math.round(haversine(a.lat, a.lng, b.lat, b.lng) / WALK_MPS))
}

/** A street leg between two places, ending at `endsAt`. */
function streetLeg(
  mode: 'WALK' | 'CAR',
  a: TransitLegPlace,
  b: TransitLegPlace,
  endsAt: number,
  seconds: number,
  coordinates: [number, number][] = [[a.lng, a.lat], [b.lng, b.lat]],
  distance = Math.round(haversine(a.lat, a.lng, b.lat, b.lng)),
): TransitLeg {
  return {
    mode,
    transitLeg: false,
    from: a,
    to: b,
    startTime: new Date(endsAt - seconds * 1000).toISOString(),
    endTime: new Date(endsAt).toISOString(),
    duration: seconds,
    distance,
    geometry: { type: 'LineString', coordinates },
  }
}

/** How a trip reaches one boarding station from its origin. */
interface StationAccess {
  station: Station
  /** Seconds from leaving the origin to standing at the station. */
  seconds: number
  /** The street legs to `boardAt`, the platform MOTIS boards at, ending at `boardMs`. */
  legs: (boardAt: TransitLegPlace, boardMs: number) => TransitLeg[]
}

const originPlace = (at: { lat: number; lng: number }): TransitLegPlace => ({ name: 'Origin', ...at })

/** Walking from the origin, straight line; Parchment re-routes it. */
const walkAccess = (from: { lat: number; lng: number }): StationAccess['legs'] =>
  (boardAt, boardMs) => [streetLeg('WALK', originPlace(from), boardAt, boardMs, walkSeconds(from, boardAt))]

/**
 * Wrap an itinerary's rides in its access legs and a straight-line walk to
 * the destination, replacing the street legs MOTIS drew from its offsets.
 */
function withStreetLegs(
  it: TransitItinerary,
  access: StationAccess['legs'],
  to: { lat: number; lng: number },
): TransitItinerary {
  const rides = rideIndexes(it.legs)
  if (!rides.length) return it
  const core = it.legs.slice(rides[0], rides[rides.length - 1] + 1)
  const first = core[0]
  const last = core[core.length - 1]

  const boardAt = placeOf(first.from)
  const alightAt = placeOf(last.to)
  const before = access(boardAt, new Date(first.startTime).getTime())
  const egressSec = walkSeconds(alightAt, to)
  const egress = streetLeg(
    'WALK',
    alightAt,
    { name: 'Destination', ...to },
    new Date(last.endTime).getTime() + egressSec * 1000,
    egressSec,
  )
  return withLegs(it, [...before, ...core, egress])
}

/**
 * Walks between rides at their real length, from a search that weighed them
 * `factor` times. MOTIS times a transfer as `padSeconds + footpath × factor`.
 */
function unweighWalks(it: TransitItinerary, factor: number, padSeconds: number): TransitItinerary {
  if (factor === 1) return it
  const rides = rideIndexes(it.legs)
  const legs = it.legs.map((l, i) => {
    if (l.mode !== 'WALK' || i < rides[0] || i > rides[rides.length - 1]) return l
    const duration = Math.round(padSeconds + Math.max(0, l.duration - padSeconds) / factor)
    return { ...l, duration, endTime: new Date(new Date(l.startTime).getTime() + duration * 1000).toISOString() }
  })
  return withLegs(it, legs)
}

/** Street walks run longer than the straight line; a skipped ride must still make its connection. */
const WALK_DETOUR = 1.3

const placeOf = (p: TransitLegPlace): TransitLegPlace =>
  ({ name: p.name, lat: p.lat, lng: p.lng, stopId: p.stopId })

const rideIndexes = (legs: TransitLeg[]) =>
  legs.flatMap((l, i) => (l.transitLeg ? [i] : []))

function withLegs(it: TransitItinerary, legs: TransitLeg[]): TransitItinerary {
  const ms = (t: string) => new Date(t).getTime()
  const walks = legs.filter((l) => l.mode === 'WALK')
  const rides = legs.filter((l) => l.transitLeg)
  const duration = Math.round((ms(legs[legs.length - 1].endTime) - ms(legs[0].startTime)) / 1000)
  const walkTime = walks.reduce((t, l) => t + l.duration, 0)
  const transitTime = rides.reduce((t, l) => t + l.duration, 0)
  return {
    ...it,
    legs,
    startTime: legs[0].startTime,
    endTime: legs[legs.length - 1].endTime,
    duration,
    walkTime,
    walkDistance: walks.reduce((d, l) => d + l.distance, 0),
    transitTime,
    waitingTime: Math.max(0, duration - walkTime - transitTime),
    transfers: Math.max(0, rides.length - 1),
  }
}

/**
 * Replace a first ride the rider could have walked past, catching the same
 * second vehicle, and a last ride they could have walked instead of, arriving
 * no later. Starting at a station, MOTIS reaches a stop it didn't start from
 * by riding one stop away and taking that stop's footpath back.
 */
export function skipDetourRides(
  it: TransitItinerary,
  ends: { from?: { lat: number; lng: number }; to: { lat: number; lng: number } },
  maxSeconds: { pre: number; post: number },
): TransitItinerary {
  let legs = it.legs
  const ms = (t: string) => new Date(t).getTime()
  const walk = (a: { lat: number; lng: number }, b: { lat: number; lng: number }) =>
    Math.round(walkSeconds(a, b) * WALK_DETOUR)

  for (let rides = rideIndexes(legs); ends.from && rides.length > 1; rides = rideIndexes(legs)) {
    const next = legs[rides[1]]
    const seconds = walk(ends.from, next.from)
    const boardMs = ms(next.startTime)
    if (seconds > maxSeconds.pre || boardMs - seconds * 1000 < ms(legs[0].startTime)) break
    legs = [streetLeg('WALK', originPlace(ends.from), placeOf(next.from), boardMs, seconds), ...legs.slice(rides[1])]
  }

  for (let rides = rideIndexes(legs); rides.length > 1; rides = rideIndexes(legs)) {
    const prev = legs[rides[rides.length - 2]]
    const seconds = walk(prev.to, ends.to)
    const arriveMs = ms(prev.endTime) + seconds * 1000
    if (seconds > maxSeconds.post || arriveMs > ms(legs[legs.length - 1].endTime)) break
    legs = [
      ...legs.slice(0, rides[rides.length - 2] + 1),
      streetLeg('WALK', placeOf(prev.to), { name: 'Destination', ...ends.to }, arriveMs, seconds),
    ]
  }

  return legs === it.legs ? it : withLegs(it, legs)
}

/** Stop ids GTFS has but the MOTIS bake doesn't, learned from its 404s. */
const unbakedStops = new Set<string>()
const UNBAKED_STOP = /timetable location \\?"([^"\\]+)/
/**
 * How long one search goes on dropping stops. MOTIS refuses within
 * milliseconds, before it searches, so this is room for thousands.
 */
const DROP_BUDGET_MS = 10_000

/** Station search radius for a walk of up to `seconds`. */
const walkRadius = (seconds = 900) =>
  Math.min(Math.max(seconds * WALK_MPS, MIN_STATION_RADIUS), MAX_STATION_RADIUS)

const motisStopId = (s: Station) => `${s.feedId}_${s.stationId}`

/** Each stop with its walk to or from `at`, weighed `factor` times. */
const walkOffsets = (stops: Station[], at: { lat: number; lng: number }, factor = 1): StopOffset[] =>
  stops.map((s) => ({ stopId: motisStopId(s), lat: s.lat, lng: s.lng, duration: Math.round(walkSeconds(at, s) * factor) }))

/**
 * One MOTIS search between the request's coordinates, starting and ending at
 * the given stops. A stop the bake lacks 404s the whole search, so it is
 * remembered, dropped and the search retried, for as many as there are:
 * nothing is remembered after a restart, and MOTIS names one at a time.
 *
 * A stop the bake has elsewhere is dropped the same way: a trip that starts or
 * ends there is impossible, and may have pushed the real ones out.
 */
async function searchBetween(
  request: IntermodalRouteRequest,
  fetchFn: FetchFn,
  offsets: PlanOffsets,
  extraParams: Record<string, string> = {},
): Promise<TransitItinerary[]> {
  const params = planParams(
    request,
    `${request.from.lat},${request.from.lng}`,
    `${request.to.lat},${request.to.lng}`,
  )
  params.set('maxDirectTime', '0')
  for (const [key, value] of Object.entries(extraParams)) params.set(key, value)

  const baked = (list: StopOffset[]) => withoutMovedStops(list).filter((o) => !unbakedStops.has(o.stopId))
  const giveUpAt = Date.now() + DROP_BUDGET_MS
  for (;;) {
    const known = { fromOffsets: baked(offsets.fromOffsets), toOffsets: baked(offsets.toOffsets) }
    // An empty list asks MOTIS to compute that side itself.
    if (!known.fromOffsets.length || !known.toOffsets.length) return []
    try {
      const { itineraries } = await motisPlan(params, request, fetchFn, known)
      const sent = [...known.fromOffsets, ...known.toOffsets]
      const { found, sound } = await findMovedStops(itineraries, sent, getMotisUrl(), fetchFn)
      if (!found || Date.now() > giveUpAt) return sound
    } catch (err) {
      const stop = err instanceof MotisError && err.statusCode === 404 ? UNBAKED_STOP.exec(err.body)?.[1] : undefined
      // Only a stop that was sent can be dropped; for any other the next answer would be the same.
      const sent = stop && [...known.fromOffsets, ...known.toOffsets].some((o) => o.stopId === stop)
      if (!sent || Date.now() > giveUpAt) throw err
      // A search running alongside may have learned it first.
      if (unbakedStops.has(stop)) continue
      unbakedStops.add(stop)
      console.warn(`[transit] MOTIS has no timetable location for ${stop} — GTFS DB is ahead of the MOTIS bake`)
    }
  }
}

/**
 * Gather the searches' trips, dropping any the rider can't make: a walk that
 * would have to start before the asked time or, arriving by, end after it.
 */
async function settleSearches(
  request: IntermodalRouteRequest,
  searches: Promise<TransitItinerary[]>[],
  walkFrom?: { lat: number; lng: number },
): Promise<TransitRouteResponse> {
  const settled = await Promise.allSettled(searches)
  // One failed search must not sink the rest. But if none answered, MOTIS is
  // down, and an empty 200 would pass that off as "no route".
  const answered = settled.flatMap((s) => (s.status === 'fulfilled' ? [s.value] : []))
  const failures = settled.filter((s): s is PromiseRejectedResult => s.status === 'rejected')
  if (failures.length) {
    if (!answered.length) throw failures[0].reason
    console.warn(`[transit] ${failures.length}/${settled.length} searches failed: ${failures[0].reason}`)
  }

  const baseMs = request.time ? new Date(request.time).getTime() : Date.now()
  const maxSeconds = { pre: request.maxPreTransitTime ?? 900, post: request.maxPostTransitTime ?? 900 }
  return {
    itineraries: answered
      .flat()
      .filter((it) => it.legs.some((l) => l.transitLeg))
      .map((it) => skipDetourRides(it, { from: walkFrom, to: request.to }, maxSeconds))
      .filter((it) => request.arriveBy
        ? new Date(it.endTime).getTime() <= baseMs
        : new Date(it.startTime).getTime() >= baseMs),
    metadata: {
      searchWindow: 0,
      ...(request.requireBikeTransport && { requireBikeTransport: true }),
    },
  }
}

/**
 * Walking at both ends: every stop within walking range of each end, in one
 * search. A second search weighs walking double, so the bus at the door
 * survives next to a faster train a long walk away. MOTIS ranks on time and
 * transfers alone, and would otherwise drop it.
 */
async function planWalkTransit(request: IntermodalRouteRequest, fetchFn: FetchFn): Promise<TransitRouteResponse> {
  const [origins, dests] = await Promise.all([
    stopsWithin(request.from, walkRadius(request.maxPreTransitTime)),
    stopsWithin(request.to, walkRadius(request.maxPostTransitTime)),
  ])
  const access = walkAccess(request.from)
  const padSeconds = (request.additionalTransferTime ?? DEFAULT_TRANSFER_PAD_MIN) * 60
  const searches = [1, WALK_AVERSION].map(async (factor) => {
    const offsets = {
      fromOffsets: walkOffsets(origins, request.from, factor),
      toOffsets: walkOffsets(dests, request.to, factor),
    }
    const weighed: Record<string, string> = factor === 1 ? {} : { transferTimeFactor: String(factor) }
    const itineraries = await searchBetween(request, fetchFn, offsets, weighed)
    return itineraries.map((it) => withStreetLegs(unweighWalks(it, factor, padSeconds), access, request.to))
  })
  return settleSearches(request, searches, request.from)
}

/** The first vehicle boarded is a train, tram or ferry: nobody parks for a bus. */
export function boardsRailOrFerry(it: TransitItinerary): boolean {
  const first = it.legs.find((l) => l.transitLeg)
  return first != null && isRailOrFerryMode(first.mode)
}

/**
 * Drive to a rail or ferry station, park, walk to the platform.
 *
 * The drive is routed on GraphHopper to the station's park_ride lot, or to
 * the station itself; a station GraphHopper can't reach, or whose drive
 * overruns `maxPreTransitTime`, is dropped.
 */
async function parkAndRideAccess(request: IntermodalRouteRequest, fetchFn: FetchFn): Promise<StationAccess[]> {
  const maxSec = request.maxPreTransitTime ?? 1800
  const stations = await parkAndRideStations(request.from, request.to, maxSec)
  const options = await Promise.all(
    stations.map(async (station): Promise<StationAccess | null> => {
      const drive = await routeDrive(request.from, station.lot ?? station, fetchFn)
      if (!drive) return null
      const [lng, lat] = drive.coordinates[drive.coordinates.length - 1]
      const parkedAt: TransitLegPlace = { name: station.lot?.name ?? 'Parking', lat, lng }
      const seconds = drive.duration + PARK_SEC + walkSeconds(parkedAt, station)
      if (seconds > maxSec) return null
      return {
        station,
        seconds,
        legs: (boardAt, boardMs) => {
          const walkSec = walkSeconds(parkedAt, boardAt)
          const walk = streetLeg('WALK', parkedAt, boardAt, boardMs, walkSec)
          const parkedMs = boardMs - (walkSec + PARK_SEC) * 1000
          const car = streetLeg(
            'CAR', originPlace(request.from), parkedAt, parkedMs, drive.duration, drive.coordinates, drive.distance,
          )
          return [car, walk]
        },
      }
    }),
  )
  return options.filter((o): o is StationAccess => o != null)
}

/** Park-and-ride: drive to a rail or ferry station, then ride from there. */
async function planParkAndRide(request: IntermodalRouteRequest, fetchFn: FetchFn): Promise<TransitRouteResponse> {
  const [origins, dests] = await Promise.all([
    parkAndRideAccess(request, fetchFn),
    stopsWithin(request.to, walkRadius(request.maxPostTransitTime)),
  ])
  if (!origins.length) return { itineraries: [], metadata: { searchWindow: 0 } }
  const toOffsets = walkOffsets(dests, request.to)
  const searches = origins.map(async (o) => {
    const fromOffsets = [{ stopId: motisStopId(o.station), lat: o.station.lat, lng: o.station.lng, duration: o.seconds }]
    const itineraries = await searchBetween(request, fetchFn, { fromOffsets, toOffsets })
    return itineraries.filter(boardsRailOrFerry).map((it) => withStreetLegs(it, o.legs, request.to))
  })
  return settleSearches(request, searches)
}

/**
 * What a rider sees as "the same trip": the vehicles boarded and where, and
 * the rental picked up, if any. Walks don't count, so the same train reached
 * from two stations is one trip; a different dock or operator is not.
 */
function rideSignature(it: TransitItinerary): string {
  const parts = it.legs.flatMap((l) => {
    if (l.transitLeg) return [`${l.tripId ?? l.routeId}:${l.from.stopId}>${l.to.stopId}`]
    if (l.mode === 'RENTAL') return [`rental:${l.rentalSystemId}:${l.rentalStationId}>${l.to.name}`]
    return []
  })
  if (!it.legs.some((l) => l.transitLeg)) parts.push(it.startTime, String(it.duration))
  return parts.join('|')
}

/** Changes an itinerary makes by walking between gated stations, and how many of them its fare leaves out. */
export interface OutOfSystem {
  changes: number
  fares: number
}

/** Seconds on foot, transfers included: `walkTime` counts only the walks to and from the trip. */
const walking = (it: TransitItinerary) =>
  it.legs.reduce((s, l) => s + (l.mode === 'WALK' ? l.duration : 0), 0)

/**
 * Order itineraries for the rider, drop repeats of the same ride, and keep
 * the best `limit`.
 *
 * Depart-at searches rank by arrival time, arrive-by searches by latest
 * departure. Ranking by duration instead let later trains with slightly
 * quicker rides fill the list and push out the first train.
 *
 * Each extra fare payment counts as EXTRA_FARE_S, so a one-fare
 * trip beats a two-fare one that is less than ten minutes better. MOTIS is
 * Pareto over time and transfers, and an out-of-system walk is fewer
 * transfers, so without this it ranks a two-fare walk-between-stations trip
 * ahead of the one-fare trip arriving at the same minute. Unknown payment
 * counts as one payment: a gap in fare coverage is not evidence of a
 * price, and a fixed value keeps the ordering consistent, which comparing
 * fares only when both are known did not.
 *
 * A change made by walking between gated stations the agency doesn't
 * connect counts as another payment too, unless the feed's fares say one
 * payment covers both trains: MOTIS prices it as an in-system transfer.
 *
 * Trips that arrive together rank by changes made outside the gates, then
 * by walking, then by time on board.
 *
 * A trip another one beats outright (leaves no earlier, arrives no later,
 * with no more transfers, walking or fares) is dropped: riding one stop away
 * to walk back to a bus the rider could have walked to directly. A rental
 * pickup is kept, as the fallback when the better dock is empty.
 *
 * The same ride reached from different stations (the station fan-out finds
 * it once per pair) is kept once, in its best-ranked form.
 */
export function rankItineraries(
  itineraries: TransitItinerary[],
  limit: number,
  arriveBy = false,
  outOfSystem: ReadonlyMap<TransitItinerary, OutOfSystem> = new Map(),
): TransitItinerary[] {
  const outside = (it: TransitItinerary) => outOfSystem.get(it)?.changes ?? 0
  const extraFares = (it: TransitItinerary) =>
    Math.max(0, (it.farePayments ?? 1) - 1) + (outOfSystem.get(it)?.fares ?? 0)
  const cost = (it: TransitItinerary) => {
    const anchor = arriveBy
      ? -new Date(it.startTime).getTime()
      : new Date(it.endTime).getTime()
    return anchor / 1000 + extraFares(it) * EXTRA_FARE_S
  }
  const ranked = itineraries
    .map((it) => ({ it, cost: cost(it) }))
    .sort((a, b) => a.cost - b.cost || outside(a.it) - outside(b.it) || walking(a.it) - walking(b.it) || a.it.duration - b.it.duration)

  const profile = (it: TransitItinerary) => [
    -new Date(it.startTime).getTime(),
    new Date(it.endTime).getTime(),
    it.transfers,
    walking(it),
    extraFares(it),
  ]
  // Lower is better on every axis; a dominating trip always ranks first.
  const dominates = (a: number[], b: number[]) =>
    a.every((v, i) => v <= b[i]) && a.some((v, i) => v < b[i])
  const profiles = ranked.map(({ it }) => profile(it))

  const seen = new Set<string>()
  const kept: TransitItinerary[] = []
  for (const [i, { it }] of ranked.entries()) {
    const rents = it.legs.some((l) => l.mode === 'RENTAL')
    if (!rents && profiles.slice(0, i).some((p) => dominates(p, profiles[i]))) continue
    const key = rideSignature(it)
    if (seen.has(key)) continue
    seen.add(key)
    kept.push(it)
    if (kept.length === limit) break
  }
  return kept
}

/**
 * Plan a transit trip between two coordinates.
 *
 * Walking at both ends, or driving to the train and walking at the far end,
 * goes station to station; bike and rental access need MOTIS's street graph
 * (`planFromCoordinates`).
 */
export async function getIntermodalRoute(
  request: IntermodalRouteRequest,
  fetchFn: FetchFn = globalThis.fetch,
): Promise<TransitRouteResponse> {
  const pre = request.preTransitModes ?? ['WALK']
  const walkEgress =
    !request.directModes?.length &&
    (request.postTransitModes ?? ['WALK']).every((m) => m === 'WALK')
  const plan =
    walkEgress && pre.every((m) => m === 'WALK') ? planWalkTransit
    : walkEgress && pre.every((m) => m === 'CAR' || m === 'CAR_PARKING') ? planParkAndRide
    : planFromCoordinates

  const result = await plan(request, fetchFn)
  const padSeconds = (request.additionalTransferTime ?? DEFAULT_TRANSFER_PAD_MIN) * 60
  // Drop excluded feeds before transfer relocation so we don't fetch trips or
  // transfers for itineraries that will be discarded anyway.
  const servable = await withoutExcludedFeeds(result.itineraries)
  const outOfSystem = await relocateOutOfSystemTransfers(servable, padSeconds, fetchFn)
    .catch((err) => {
      console.warn(`[transit] transfer relocation: ${(err as Error).message}`)
      return new Map<TransitItinerary, OutOfSystem>()
    })
  result.itineraries = rankItineraries(
    servable,
    request.numItineraries ?? 5,
    request.arriveBy,
    outOfSystem,
  )

  await refineLiveLegs(result).catch((err) => console.warn(`[transit] exact live times: ${(err as Error).message}`))

  // Attribution only depends on which feeds survived; run it alongside the
  // enrichment stages. Station guidance reads interchangeableRoutes and
  // directionLabel, so those two run in parallel before guidance.
  const attribution = itineraryAttribution(result.itineraries)
  // Caught here, so that a failure in an earlier step leaves no unhandled rejection behind.
  const structures = addLegStructures(result.itineraries).catch((err) => console.warn(`[transit] heights on rides: ${(err as Error).message}`))
  await Promise.all([
    enrichInterchangeableRoutes(result.itineraries),
    enrichDirectionLabels(result.itineraries).catch(() => {}),
  ])
  await enrichStationGuidance(result.itineraries, {
    profile: request.wheelchair ? 'wheelchair' : 'foot',
    walkMps: WALK_MPS,
    inSystemRoutes,
    oneFare: (a, b) => oneFare(a as TransitLeg, b as TransitLeg),
  }).catch((err) => console.warn(`[transit] station guidance: ${(err as Error).message}`))
  for (const it of result.itineraries) settleTransferWalks(it, padSeconds)

  result.attribution = await attribution
  await structures
  if (!result.itineraries.length) {
    result.warnings = noItineraryWarnings(plan !== planFromCoordinates, await motisStreetRouting())
  }
  return result
}

/**
 * What to tell a caller whose plan found nothing.
 *
 * Bike, car and rental access go through MOTIS's own street graph. On an
 * instance built timetable-only those searches can never answer, which looks
 * the same as "no service at this hour" unless we say so. `streetRouting` is
 * undefined when the build mode is unknown, and then nothing is claimed.
 */
export function noItineraryWarnings(walkOnly: boolean, streetRouting: boolean | undefined): string[] {
  const warnings = ['No itinerary was found for this trip. Empty plans are not charged.']
  if (!walkOnly && streetRouting === false) {
    warnings.push(
      'This instance builds transit routing without a street graph, so bike ' +
        'and bike-share access are not available here. Only walking to and ' +
        'from stations is.',
    )
  }
  return warnings
}

/**
 * The MOTIS config that rebuild-motis.sh writes for the dataset it builds. The
 * API mounts the same volume. When a street build falls back to timetable-only,
 * the script rewrites this file before importing, so it tracks the mode of the
 * dataset MOTIS serves (it can lead by one import while a rebuild runs).
 */
const MOTIS_CONFIG_PATH = '/gtfs-data/config.yml'
const STREET_ROUTING_TTL_MS = 60_000
let streetRoutingCache: { at: number; value: boolean | undefined } | undefined

/**
 * Whether the MOTIS dataset was built with street routing, read from its
 * config. Undefined when the config can't be read (local development outside
 * Compose). MOTIS_STREET_ROUTING can't answer this: it lives in ops and only
 * states what was asked for, and a street build that fails falls back.
 */
export async function motisStreetRouting(path = MOTIS_CONFIG_PATH): Promise<boolean | undefined> {
  const now = Date.now()
  if (path === MOTIS_CONFIG_PATH && streetRoutingCache && now - streetRoutingCache.at < STREET_ROUTING_TTL_MS) {
    return streetRoutingCache.value
  }
  let value: boolean | undefined
  try {
    const match = /^street_routing:\s*(true|false)\s*$/m.exec(await Bun.file(path).text())
    value = match ? match[1] === 'true' : undefined
  } catch {
    value = undefined
  }
  if (path === MOTIS_CONFIG_PATH) streetRoutingCache = { at: now, value }
  return value
}

/** The feed a transit leg rode, from its MOTIS-qualified boarding stop. */
function legFeedId(leg: TransitLeg): string | undefined {
  if (!leg.transitLeg || !leg.from.stopId) return undefined
  return splitMotisStopId(leg.from.stopId).feedId || undefined
}

/**
 * Drop itineraries that ride a feed the licence policy excludes. MOTIS is
 * built without such feeds, so this only matters between a licence refresh
 * and the next rebuild.
 */
async function withoutExcludedFeeds(itineraries: TransitItinerary[]): Promise<TransitItinerary[]> {
  const excluded = await excludedFeedIds()
  if (!excluded.size) return itineraries
  return itineraries.filter((it) =>
    it.legs.every((leg) => {
      const feedId = legFeedId(leg)
      return !feedId || !excluded.has(feedId)
    }),
  )
}

function itineraryAttribution(itineraries: TransitItinerary[]): Promise<FeedAttribution[]> {
  const agencies = new Map<string, string>()
  const feedIds: string[] = []
  for (const it of itineraries) {
    for (const leg of it.legs) {
      const feedId = legFeedId(leg)
      if (!feedId) continue
      feedIds.push(feedId)
      if (leg.agencyName && !agencies.has(feedId)) agencies.set(feedId, leg.agencyName)
    }
  }
  return attributionFor(feedIds, agencies)
}

/**
 * Lightweight MOTIS-only warm-up query: exercises MOTIS's timetable and RAPTOR
 * search structures without running live GTFS-RT refinement, transfer
 * relocation, station guidance, or Postgres enrichment that would be discarded.
 */
export async function warmTransitSearch(
  request: IntermodalRouteRequest,
  fetchFn: FetchFn = globalThis.fetch,
): Promise<void> {
  const walkOnly =
    !request.directModes?.length &&
    (request.preTransitModes ?? ['WALK']).every((m) => m === 'WALK') &&
    (request.postTransitModes ?? ['WALK']).every((m) => m === 'WALK')

  if (walkOnly) {
    const [origins, dests] = await Promise.all([
      stopsWithin(request.from, walkRadius(request.maxPreTransitTime)),
      stopsWithin(request.to, walkRadius(request.maxPostTransitTime)),
    ])
    if (!origins.length || !dests.length) return
    await searchBetween(request, fetchFn, {
      fromOffsets: walkOffsets(origins, request.from),
      toOffsets: walkOffsets(dests, request.to),
    })
  } else {
    await planFromCoordinates(request, fetchFn)
  }
}

/**
 * Plan a walk-and-transit trip: `getIntermodalRoute` with walking at both
 * ends, reaching stations within `maxWalkDistance` (default 1000 m).
 */
export function getTransitRoute(
  request: TransitRouteRequest,
  fetchFn: FetchFn = globalThis.fetch,
): Promise<TransitRouteResponse> {
  const walkSec = (request.maxWalkDistance ?? 1000) / WALK_MPS
  return getIntermodalRoute(
    { ...request, maxPreTransitTime: walkSec, maxPostTransitTime: walkSec },
    fetchFn,
  )
}

// ── Spatial stop queries ────────────────────────────────────────────

/**
 * Find transit stops near a given point.
 *
 * Uses the PostGIS spatial index on gtfs_stops.geom for efficient
 * radius queries. Returns stops ordered by distance.
 */
export async function getNearbyStops(
  request: NearbyStopsRequest,
): Promise<NearbyStop[]> {
  const { lat, lng, radius = 1000, limit = 20 } = request

  const result = await db.execute(sql`
    SELECT
      stop_id,
      feed_id,
      stop_name,
      stop_code,
      stop_lat,
      stop_lon,
      location_type,
      parent_station,
      wheelchair_boarding,
      platform_code,
      ST_Distance(
        geom::geography,
        ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)::geography
      ) AS distance
    FROM gtfs_stops
    WHERE ST_DWithin(
      geom::geography,
      ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)::geography,
      ${radius}
    )
    AND (location_type = 0 OR location_type IS NULL)
    ORDER BY distance
    LIMIT ${limit}
  `)

  const stops = (result as any[]).map((row: any) => ({
    stopId: row.stop_id,
    feedId: row.feed_id,
    stopName: row.stop_name || '',
    stopCode: row.stop_code,
    lat: row.stop_lat,
    lng: row.stop_lon,
    distance: Math.round(row.distance * 10) / 10,
    locationType: row.location_type ?? 0,
    parentStation: row.parent_station,
    wheelchairBoarding: row.wheelchair_boarding ?? 0,
    platformCode: row.platform_code,
  }))
  return servableOnly(stops, (s) => s.feedId)
}

/**
 * Get routes reachable at a given stop, each marked with how.
 *
 * A station and its transfer complex are not the same list, and conflating
 * them is what puts the A and C on a Brooklyn Bridge–City Hall board. So the
 * answer separates them:
 *
 *   `via: 'station'`  — the line calls here. Its trains depart from this
 *     station's own platforms, which for a GTFS parent means every child
 *     stop_times references (640N/640S, not 640).
 *   `via: 'transfer'` — the line calls at a station the agency's
 *     transfers.txt joins to this one, so a rider reaches it without leaving
 *     the paid area. At Brooklyn Bridge–City Hall that is the J and Z, which
 *     stop at Chambers St one connection away.
 *
 * Both are worth showing and they mean different things, so the caller gets to
 * decide. Station lines sort first.
 *
 * `complex` collapses that distinction on purpose. A rider who taps the merged
 * label the map draws over an interchange has asked about the interchange, not
 * about whichever platform group happens to carry the stop id — so every line
 * in it is one the place they tapped runs, and Brooklyn Bridge–City Hall
 * answers 4 5 6 J Z rather than 4 5 6 with the J and Z filed under transfers.
 * Tapping one station of the group keeps the split.
 *
 * Only what the agency published counts as a transfer. A free bus-to-subway
 * ride bought by a fare rule rather than a walk between platforms is not in
 * transfers.txt and does not appear here.
 */
/**
 * Fold a station name for comparison inside one feed.
 *
 * Case and punctuation only — deliberately not the full `normalizeStationName`
 * fold, which also maps "street" to "st" and expands ordinals. That one exists
 * to reconcile names across sources (a GTFS feed against OSM), and its synonyms
 * are what let it match loosely. Here both names come from the SAME feed's
 * stops.txt, where an operator spells its own stations consistently, so the
 * loose half buys nothing and could only merge two stations that are not one.
 *
 * Erring conservative is the right direction: a name this misses is reported
 * as a transfer, which is the honest answer for anything that is not plainly
 * the same station.
 */
const nameFold = (expr: SQL) => sql`btrim(regexp_replace(lower(${expr}), '[^a-z0-9]+', ' ', 'g'))`

export async function getRoutesForStop(
  feedId: string,
  stopId: string,
  nearby?: { lat: number; lng: number; radius?: number; limit?: number },
  opts?: { complex?: boolean },
): Promise<StopRoutesResult[]> {
  // Whether a line reached across the interchange counts as one of this
  // place's own. Bound as a parameter, so it rides the same prepared plan.
  const complexIsStation = opts?.complex === true
  const result = await db.execute(sql`
    WITH seed AS (
      -- the stop itself, plus its parent station when it's a platform
      SELECT ${stopId}::text AS sid
      UNION
      SELECT parent_station FROM gtfs_stops
      WHERE feed_id = ${feedId} AND stop_id = ${stopId}
        AND parent_station IS NOT NULL AND parent_station <> ''
    ),
    station AS (
      -- this station alone: the seed and the platforms filed under it
      SELECT sid FROM seed
      UNION
      SELECT s.stop_id FROM gtfs_stops s JOIN seed ON s.parent_station = seed.sid
      WHERE s.feed_id = ${feedId}
    ),
    -- What the seed station is called, for the same-name test below.
    seed_name AS (
      SELECT DISTINCT s.stop_name AS nm
      FROM gtfs_stops s JOIN seed ON s.stop_id = seed.sid
      WHERE s.feed_id = ${feedId} AND s.stop_name IS NOT NULL
    ),
    complex AS (
      SELECT sid, TRUE AS same_name FROM seed
      UNION
      SELECT t.to_stop_id, EXISTS (
        SELECT 1 FROM seed_name n WHERE ${nameFold(sql`n.nm`)} = ${nameFold(sql`d.stop_name`)}
      )
      FROM gtfs_transfers t
      JOIN seed ON t.from_stop_id = seed.sid
      JOIN gtfs_stops d ON d.feed_id = ${feedId} AND d.stop_id = t.to_stop_id
      WHERE t.feed_id = ${feedId} AND t.to_stop_id <> t.from_stop_id
      UNION
      SELECT t.from_stop_id, EXISTS (
        SELECT 1 FROM seed_name n WHERE ${nameFold(sql`n.nm`)} = ${nameFold(sql`d.stop_name`)}
      )
      FROM gtfs_transfers t
      JOIN seed ON t.to_stop_id = seed.sid
      JOIN gtfs_stops d ON d.feed_id = ${feedId} AND d.stop_id = t.from_stop_id
      WHERE t.feed_id = ${feedId} AND t.to_stop_id <> t.from_stop_id
    ),
    members AS (
      SELECT sid, bool_or(at_station) AS at_station FROM (
        SELECT sid, TRUE AS at_station FROM station
        UNION ALL
        SELECT sid, ${complexIsStation} AND same_name FROM complex
        UNION ALL
        SELECT s.stop_id, ${complexIsStation} AND c.same_name
        FROM gtfs_stops s JOIN complex c ON s.parent_station = c.sid
        WHERE s.feed_id = ${feedId}
      ) reachable
      GROUP BY sid
    )
    SELECT
      r.route_id,
      r.feed_id,
      r.route_short_name,
      r.route_long_name,
      r.route_type,
      r.route_color,
      r.route_text_color,
      r.agency_name,
      -- a line calling anywhere in this station is served by it, even when it
      -- also calls across the complex
      bool_or(m.at_station) AS at_station
    FROM gtfs_stop_routes sr
    JOIN members m ON sr.stop_id = m.sid
    JOIN gtfs_routes r ON r.feed_id = sr.feed_id AND r.route_id = sr.route_id
    WHERE sr.feed_id = ${feedId}
    GROUP BY
      r.route_id, r.feed_id, r.route_short_name, r.route_long_name,
      r.route_type, r.route_color, r.route_text_color, r.agency_name
    ORDER BY bool_or(m.at_station) DESC, r.route_type, r.route_short_name
  `)

  const inSystem: StopRoutesResult[] = (result as any[]).map((row: any) => ({
    routeId: row.route_id,
    feedId: row.feed_id,
    routeShortName: row.route_short_name,
    routeLongName: row.route_long_name,
    routeType: row.route_type,
    routeColor: row.route_color,
    routeTextColor: row.route_text_color,
    agencyName: row.agency_name,
    via: row.at_station ? 'station' : 'transfer',
  }))

  const routes = nearby ? [...inSystem, ...(await routesNearby(nearby, inSystem))] : inSystem
  return servableOnly(routes, (r) => r.feedId)
}

/**
 * How far a "nearby" line may be. Short on purpose: this list is meant to be
 * the stops a rider can see from the station door, and the radius is the only
 * thing standing between that and a page of every bus in the district. Two
 * hundred metres around Brooklyn Bridge–City Hall finds the M22 across the
 * street and nothing else; four hundred finds sixty stops across ten feeds.
 *
 * It is a judgement, not a fact, and a suburban park-and-ride would want more
 * — hence the caller's override.
 */
const NEARBY_RADIUS = 200

/**
 * How many nearby lines to report at most.
 *
 * The radius alone does not bound this. Two hundred metres of Lower Manhattan
 * holds twenty-five distinct lines — Rector St has the 1 fifty metres away and
 * then a wall of Staten Island express buses (SIM1, SIM1C, SIM2, SIM4C, SIM15,
 * SIM32…) and commuter coaches, none of which a rider standing on the N/R/W
 * platform is looking for. A list that long is not information.
 *
 * The cap applies after the sort, which is route type before distance, so what
 * survives is the nearest train rather than the nearest bus stop.
 */
const NEARBY_LIMIT = 6

/**
 * Lines calling at stops near the station that the feed does not connect to it.
 *
 * Deliberately cross-feed, which is the whole point: a subway station's bus
 * connections live in another agency's feed and no `transfers.txt` can reach
 * them. That also means the same service can arrive several times over — New
 * York is covered by a handful of overlapping bus feeds, so the M22 appears
 * under three different feed ids — so rows are folded to one per line, keeping
 * the closest, and anything already reported as `station` or `transfer` is
 * dropped rather than repeated.
 */
async function routesNearby(
  {
    lat,
    lng,
    radius = NEARBY_RADIUS,
    limit = NEARBY_LIMIT,
  }: { lat: number; lng: number; radius?: number; limit?: number },
  inSystem: StopRoutesResult[],
): Promise<StopRoutesResult[]> {
  const rows = (await db.execute(sql`
    SELECT DISTINCT ON (r.route_id, r.feed_id)
      r.route_id, r.feed_id, r.route_short_name, r.route_long_name,
      r.route_type, r.route_color, r.route_text_color, r.agency_name,
      ST_Distance(
        s.geom::geography,
        ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)::geography
      ) AS distance
    FROM gtfs_stops s
    JOIN gtfs_stop_routes sr ON sr.feed_id = s.feed_id AND sr.stop_id = s.stop_id
    JOIN gtfs_routes r ON r.feed_id = sr.feed_id AND r.route_id = sr.route_id
    WHERE ST_DWithin(
      s.geom::geography,
      ST_SetSRID(ST_MakePoint(${lng}, ${lat}), 4326)::geography,
      ${radius}
    )
    AND (s.location_type = 0 OR s.location_type IS NULL)
    ORDER BY r.route_id, r.feed_id, distance
  `)) as any[]

  // One row per line as a rider names it. Agency is part of the key because
  // two operators may both run a "1"; the feed id is not, because one operator
  // arriving twice from two feeds is the duplication being removed.
  const seen = new Set(
    inSystem.map((r) => lineKey(r.routeShortName, r.routeLongName, r.agencyName)),
  )
  const nearby: StopRoutesResult[] = []

  for (const row of rows.sort((a, b) => a.distance - b.distance)) {
    const key = lineKey(row.route_short_name, row.route_long_name, row.agency_name)
    if (seen.has(key)) continue
    seen.add(key)
    nearby.push({
      routeId: row.route_id,
      feedId: row.feed_id,
      routeShortName: row.route_short_name,
      routeLongName: row.route_long_name,
      routeType: row.route_type,
      routeColor: row.route_color,
      routeTextColor: row.route_text_color,
      agencyName: row.agency_name,
      via: 'nearby',
      distanceM: Math.round(row.distance),
    })
  }

  return nearby
    .sort(
      (a, b) =>
        a.routeType - b.routeType ||
        (a.distanceM ?? 0) - (b.distanceM ?? 0) ||
        (a.routeShortName ?? '').localeCompare(b.routeShortName ?? ''),
    )
    .slice(0, Math.max(0, limit))
}

/** What makes two rows the same line to a rider: its name and who runs it. */
function lineKey(
  shortName: string | null,
  longName: string | null,
  agencyName: string | null,
): string {
  return [
    (shortName || longName || '').trim().toLowerCase(),
    (agencyName || '').trim().toLowerCase(),
  ].join('\u0000')
}

/** Split a MOTIS stop id ("feedId_stopId") into parts. The feed tag has no
 *  underscore, so split on the first one and keep the rest (the raw GTFS
 *  stop_id, which may itself contain underscores) intact. */
function splitMotisStopId(motisId: string): { feedId: string; stopId: string } {
  const sep = motisId.indexOf('_')
  if (sep === -1) return { feedId: '', stopId: motisId }
  return { feedId: motisId.slice(0, sep), stopId: motisId.slice(sep + 1) }
}

/**
 * Every route that runs a given board→…→alight station sequence directly.
 *
 * `rawStopIds` is the leg's ordered GTFS stop ids (feed prefix stripped). They
 * are normalised to parent stations (matching how patterns are stored), then
 * any route whose stored pattern contains that contiguous normalised run is
 * returned — the interchangeable lines (4/5, N/Q), including the leg's own
 * route. The contiguous match is inherently direction-correct, and an express
 * that skips either endpoint (or a route that branches away mid-segment) simply
 * has no pattern containing the run, so it is excluded.
 */
/** Normalise a sequence of raw stop ids using a stop→parent map, dropping consecutive duplicates. */
function normaliseStopSequence(rawStopIds: string[], normMap: Map<string, string>): string | null {
  const seq: string[] = []
  for (const id of rawStopIds) {
    const n = normMap.get(id) ?? id
    if (seq[seq.length - 1] !== n) seq.push(n)
  }
  // A comma in an id would make the delimiter ambiguous (it can't, for sane
  // GTFS, but guard symmetrically with the pattern derivation).
  if (seq.length < 2 || seq.some((n) => n.includes(','))) return null
  return `,${seq.join(',')},`
}

function mapInterchangeableRow(row: any): InterchangeableRoute {
  return {
    routeId: row.route_id,
    shortName: row.route_short_name ?? undefined,
    longName: row.route_long_name ?? undefined,
    routeType: row.route_type ?? undefined,
    color: row.route_color ?? undefined,
    textColor: row.route_text_color ?? undefined,
  }
}

/**
 * Batch-resolve interchangeable routes for many stop sequences within one feed
 * in at most two DB queries (one parent-station lookup + one pattern scan),
 * instead of two queries per leg.
 */
async function getRoutesForStopSequencesBatch(
  feedId: string,
  entries: Array<{ key: string; rawIds: string[] }>,
): Promise<Map<string, InterchangeableRoute[]>> {
  const out = new Map<string, InterchangeableRoute[]>()
  if (!entries.length) return out

  const uniqStops = [...new Set(entries.flatMap((e) => e.rawIds))]
  const inList = sql.join(uniqStops.map((s) => sql`${s}`), sql`, `)
  const normRows = await db.execute(sql`
    SELECT stop_id, COALESCE(NULLIF(parent_station, ''), stop_id) AS norm
    FROM gtfs_stops
    WHERE feed_id = ${feedId} AND stop_id IN (${inList})
  `)
  const normMap = new Map<string, string>()
  for (const r of normRows as any[]) normMap.set(r.stop_id, r.norm)

  const needleToKeys = new Map<string, string[]>()
  for (const { key, rawIds } of entries) {
    const needle = normaliseStopSequence(rawIds, normMap)
    if (!needle) {
      out.set(key, [])
      continue
    }
    const list = needleToKeys.get(needle)
    if (list) list.push(key)
    else needleToKeys.set(needle, [key])
  }

  const needles = [...needleToKeys.keys()]
  if (!needles.length) return out

  const needleValues = sql.join(needles.map((n) => sql`(${n}::text)`), sql`, `)
  const rows = await db.execute(sql`
    SELECT DISTINCT
      q.needle,
      r.route_id, r.route_short_name, r.route_long_name,
      r.route_type, r.route_color, r.route_text_color
    FROM (VALUES ${needleValues}) AS q(needle)
    JOIN gtfs_trip_patterns p
      ON p.feed_id = ${feedId} AND strpos(p.stop_seq, q.needle) > 0
    JOIN gtfs_routes r
      ON r.feed_id = p.feed_id AND r.route_id = p.route_id
    ORDER BY q.needle, r.route_type, r.route_short_name
  `)

  const byNeedle = new Map<string, InterchangeableRoute[]>()
  for (const row of rows as any[]) {
    const list = byNeedle.get(row.needle)
    const mapped = mapInterchangeableRow(row)
    if (list) list.push(mapped)
    else byNeedle.set(row.needle, [mapped])
  }

  for (const [needle, keys] of needleToKeys) {
    const routes = byNeedle.get(needle) ?? []
    for (const key of keys) out.set(key, routes)
  }
  return out
}

export async function getRoutesForStopSequence(
  feedId: string,
  rawStopIds: string[],
): Promise<InterchangeableRoute[]> {
  if (rawStopIds.length < 2) return []
  const key = `${feedId}|${rawStopIds.join(',')}`
  const cached = interchangeableRoutesCache.get(key) as InterchangeableRoute[] | undefined
  if (cached) return cached
  const map = await getRoutesForStopSequencesBatch(feedId, [{ key, rawIds: rawStopIds }])
  const routes = map.get(key) ?? []
  interchangeableRoutesCache.set(key, routes)
  return routes
}

/** Ensure the leg's own (planned) route is in its interchangeable set. The GTFS
 *  pattern query should already include it, but feed-version skew between MOTIS's
 *  baked timetable and the patterns table could omit it — and the departure board
 *  filters strictly to this set, so a missing planned line would hide the actual
 *  planned departure. */
function withSelfRoute(routes: InterchangeableRoute[], leg: TransitLeg): InterchangeableRoute[] {
  // Match on shortName, not routeId: the GTFS set carries raw route ids ("4")
  // while a MOTIS leg's routeId is feed-prefixed ("5_4"), and the board both
  // filters and renders by shortName. Comparing ids would duplicate the line.
  const sn = leg.routeShortName
  if (!sn || routes.some((r) => r.shortName === sn)) return routes
  return [
    {
      routeId: leg.routeId ?? sn,
      shortName: sn,
      longName: leg.routeLongName,
      color: leg.routeColor,
      textColor: leg.routeTextColor,
    },
    ...routes,
  ]
}

/**
 * Annotate each transit leg with the full set of interchangeable routes that
 * run its board→…→alight sequence directly. Mutates the legs in place;
 * checks the process LRU cache first, batches remaining sequences per feed so
 * each feed hits the DB at most twice regardless of itinerary count, and stays
 * resilient — any failure leaves the leg unenriched.
 */
async function enrichInterchangeableRoutes(itineraries: TransitItinerary[]): Promise<void> {
  const legsByKey = new Map<string, { feedId: string; rawIds: string[]; legs: TransitLeg[] }>()

  for (const it of itineraries) {
    for (const leg of it.legs) {
      if (!leg.transitLeg) continue
      const ids = [leg.from, ...(leg.intermediateStops ?? []), leg.to]
        .map((p) => p.stopId)
        .filter((s): s is string => !!s)
      if (ids.length < 2) continue
      const parsed = ids.map(splitMotisStopId)
      const feedId = parsed[0].feedId
      // A transit leg shouldn't span feeds; skip if its stops disagree.
      if (!feedId || parsed.some((p) => p.feedId !== feedId)) continue
      const rawIds = parsed.map((p) => p.stopId)
      const key = `${feedId}|${rawIds.join(',')}`
      const existing = legsByKey.get(key)
      if (existing) existing.legs.push(leg)
      else legsByKey.set(key, { feedId, rawIds, legs: [leg] })
    }
  }

  const apply = (legs: TransitLeg[], routes: InterchangeableRoute[]) => {
    for (const leg of legs) {
      const merged = withSelfRoute(routes, leg)
      if (merged.length >= 2) leg.interchangeableRoutes = merged
    }
  }

  const uncachedByFeed = new Map<string, Array<{ key: string; rawIds: string[]; legs: TransitLeg[] }>>()
  for (const [key, entry] of legsByKey) {
    const cached = interchangeableRoutesCache.get(key) as InterchangeableRoute[] | undefined
    if (cached) {
      apply(entry.legs, cached)
      continue
    }
    const list = uncachedByFeed.get(entry.feedId)
    const item = { key, ...entry }
    if (list) list.push(item)
    else uncachedByFeed.set(entry.feedId, [item])
  }

  if (!uncachedByFeed.size) return

  await Promise.all(
    [...uncachedByFeed.entries()].map(async ([feedId, items]) => {
      try {
        const resolved = await getRoutesForStopSequencesBatch(feedId, items)
        for (const item of items) {
          const routes = resolved.get(item.key) ?? []
          interchangeableRoutesCache.set(item.key, routes)
          apply(item.legs, routes)
        }
      } catch {
        // Leave legs unenriched on transient DB failure; do not cache failures.
      }
    }),
  )
}

/** A MOTIS trip's every stop and its whole shape; null when MOTIS can't say. */
async function fetchTrip(tripId: string, fetchFn: FetchFn): Promise<Trip | null> {
  try {
    const response = await fetchFn(`${getMotisUrl()}/api/v1/trip?${new URLSearchParams({ tripId })}`, {
      signal: AbortSignal.timeout(5000),
    })
    if (!response.ok) return null
    const body = await response.json() as { legs?: any[] }
    const raw = body.legs?.find((l) => l.tripId === tripId) ?? body.legs?.[0]
    if (!raw) return null
    const leg = adaptLeg(raw)
    return { stops: [leg.from, ...(leg.intermediateStops ?? []), leg.to], shape: leg.geometry?.coordinates }
  } catch {
    return null
  }
}

/**
 * The transfers a feed files inside fare control among some of its stops,
 * matched through their stations either way round, and each stop's station.
 */
async function filedTransfers(feedId: string, stopIds: string[]) {
  const rows = (await db.execute(sql`
    WITH s AS (
      SELECT stop_id, COALESCE(NULLIF(parent_station, ''), stop_id) AS station
      FROM gtfs_stops
      WHERE feed_id = ${feedId} AND stop_id IN (${sql.join(stopIds.map((id) => sql`${id}`), sql`, `)})
    ),
    t AS (
      SELECT from_stop_id, to_stop_id, COALESCE(min_transfer_time, 0) AS seconds
      FROM gtfs_transfers
      WHERE feed_id = ${feedId} AND COALESCE(transfer_type, 0) IN (0, 2)
    )
    SELECT a.stop_id AS a, a.station, b.stop_id AS b, MIN(t.seconds) AS seconds
    FROM s a
    LEFT JOIN s b ON b.stop_id <> a.stop_id
    LEFT JOIN t ON (t.from_stop_id IN (a.stop_id, a.station) AND t.to_stop_id IN (b.stop_id, b.station))
      OR (t.from_stop_id IN (b.stop_id, b.station) AND t.to_stop_id IN (a.stop_id, a.station))
    GROUP BY a.stop_id, a.station, b.stop_id
  `)) as Array<{ a: string; station: string; b: string | null; seconds: number | null }>
  const station = new Map<string, string>()
  const seconds = new Map<string, number>()
  for (const r of rows) {
    station.set(r.a, r.station)
    if (r.b && r.seconds !== null) seconds.set(`${r.a}\u0000${r.b}`, Number(r.seconds))
  }
  return {
    station: (id: string) => station.get(id) ?? id,
    link: (a: string, b: string) => seconds.get(`${a}\u0000${b}`) ?? null,
  }
}

/**
 * Move each change made by walking between two gated stations the agency
 * doesn't connect onto an in-system change the same two trains make, where
 * one exists. See relocateTransfer. Returns the changes each itinerary still
 * makes outside the gates, and how many of them MOTIS hasn't priced.
 */
async function relocateOutOfSystemTransfers(
  itineraries: TransitItinerary[],
  padSeconds: number,
  fetchFn: FetchFn,
): Promise<Map<TransitItinerary, OutOfSystem>> {
  const left = new Map<TransitItinerary, OutOfSystem>()
  const tally = (it: TransitItinerary, changes: number, fares: number) => {
    const t = left.get(it) ?? { changes: 0, fares: 0 }
    left.set(it, { changes: t.changes + changes, fares: t.fares + fares })
  }
  const unpriced = (c: { first: TransitLeg; second: TransitLeg }) => (oneFare(c.first, c.second) === null ? 1 : 0)
  const raw = (id?: string) => (id ? splitMotisStopId(id).stopId : '')
  const changes = itineraries.flatMap((it) => it.legs.flatMap((first, i) => {
    const k = it.legs.findIndex((l, n) => n > i && l.transitLeg)
    const second = it.legs[k]
    if (!first.transitLeg || !second || !it.legs.slice(i + 1, k).every((l) => l.mode === 'WALK')) return []
    if (!GATED_MODES.has(first.mode) || !GATED_MODES.has(second.mode)) return []
    if (!first.tripId || !second.tripId || !first.to.stopId || !second.from.stopId) return []
    const feedId = splitMotisStopId(first.to.stopId).feedId
    if (!feedId || splitMotisStopId(second.from.stopId).feedId !== feedId) return []
    return [{ it, first, second, feedId, from: raw(first.to.stopId), to: raw(second.from.stopId) }]
  }))
  if (!changes.length) return left

  const byFeed = <T extends { feedId: string }>(xs: T[]) => {
    const groups = new Map<string, T[]>()
    for (const x of xs) groups.set(x.feedId, [...(groups.get(x.feedId) ?? []), x])
    return groups
  }
  const outside = (await Promise.all([...byFeed(changes)].map(async ([feedId, cs]) => {
    const filed = await filedTransfers(feedId, [...new Set(cs.flatMap((c) => [c.from, c.to]))])
    return cs.filter((c) => filed.station(c.from) !== filed.station(c.to) && filed.link(c.from, c.to) === null)
  }))).flat()
  for (const c of outside) tally(c.it, 1, unpriced(c))
  if (!outside.length) return left

  const trips = new Map<string, Promise<Trip | null>>()
  const trip = (id: string) => {
    if (!trips.has(id)) trips.set(id, fetchTrip(id, fetchFn))
    return trips.get(id)!
  }
  const fetched = await Promise.all(outside.map(async (c) => ({ ...c, a: await trip(c.first.tripId!), b: await trip(c.second.tripId!) })))
  const ready = fetched.filter((c): c is typeof c & { a: Trip; b: Trip } => !!c.a && !!c.b)

  await Promise.all([...byFeed(ready)].map(async ([feedId, cs]) => {
    const stops = new Set(cs.flatMap((c) => [...c.a.stops, ...c.b.stops].map((s) => raw(s.stopId)).filter(Boolean)))
    const filed = await filedTransfers(feedId, [...stops])
    for (const c of cs) {
      const legs = relocateTransfer(c.first, c.second, c.a, c.b, (x, y) => filed.link(raw(x), raw(y)), padSeconds)
      if (!legs) continue
      const [before, walk, after] = legs
      for (const [old, now] of [[c.first, before], [c.second, after]] as const) {
        const group = fareGroupOf.get(old)
        if (group !== undefined) fareGroupOf.set(now, group)
      }
      const start = c.it.legs.indexOf(c.first)
      // MOTIS reports no walk or ride totals, so nothing here was ever counted in them.
      c.it.legs.splice(start, c.it.legs.indexOf(c.second) - start + 1, before, walk as TransitLeg, after)
      tally(c.it, -1, -unpriced(c))
    }
  }))
  return left
}

/** Lines reachable from a stop inside fare control, as MOTIS route ids. */
async function inSystemRoutes(feedId: string, stopId: string): Promise<Set<string> | null> {
  const routes = await getRoutesForStop(feedId, stopId)
  const inside = routes.filter((r) => r.via !== 'nearby')
  return inside.length ? new Set(inside.map((r) => `${r.feedId}_${r.routeId}`)) : null
}

/** Label each transit leg with what its boarding platform is signed for. */
async function enrichDirectionLabels(itineraries: TransitItinerary[]): Promise<void> {
  const boarding = itineraries.flatMap((it) => it.legs)
    .filter((leg) => leg.transitLeg && leg.from.stopId)
    .map((leg) => ({ leg, ...splitMotisStopId(leg.from.stopId!) }))
    .filter((b) => b.feedId)
  const labels = await directionLabelsFor(boarding)
  for (const { leg, feedId, stopId } of boarding) {
    const label = labels.get(stopKey(feedId, stopId))
    if (label) leg.directionLabel = label
  }
}

/**
 * The subsystems a MOTIS health response reports as unhealthy, or null when the
 * body is not a subsystem report at all.
 *
 * MOTIS answers `/api/v1/health` with a flag per subsystem — `{"rt":true,
 * "gbfs":false}` — and only 200 when every one of them is true. The shape is
 * checked rather than assumed: an all-boolean object is a report, anything
 * else is some other error that happens to have a body.
 */
async function motisSubsystemsDown(response: Response): Promise<string[] | null> {
  try {
    const body: unknown = await response.json()
    if (!body || typeof body !== 'object' || Array.isArray(body)) return null
    const flags = Object.entries(body as Record<string, unknown>)
    if (!flags.length || flags.some(([, value]) => typeof value !== 'boolean')) return null
    return flags.filter(([, value]) => value === false).map(([name]) => name)
  } catch {
    return null
  }
}

/**
 * Check if MOTIS is healthy and accepting requests.
 *
 * A subsystem report is not an outage. MOTIS returns 400 the moment any one of
 * its updaters is unhealthy, so an instance whose GBFS feeds failed to load
 * answers `{"rt":true,"gbfs":false}` with a 400 while serving stoptimes
 * queries perfectly well. Reading that as "MOTIS is down" took the whole
 * transit endpoint group off `/health` — the API reporting an outage it did
 * not have. A partial answer therefore counts as up, and names what is
 * degraded. Anything that is not a subsystem report — another status, an
 * unparseable body, no answer at all — is still unavailable.
 */
export async function checkMotisHealth(
  fetchFn: FetchFn = globalThis.fetch,
): Promise<{ status: 'ok' | 'unavailable'; message?: string }> {
  try {
    const motisUrl = getMotisUrl()
    const response = await fetchFn(`${motisUrl}/api/v1/health`, { signal: AbortSignal.timeout(3000) })
    if (response.ok) {
      return { status: 'ok' }
    }

    const down = await motisSubsystemsDown(response)
    if (down) {
      return down.length
        ? { status: 'ok', message: `degraded: ${down.join(', ')}` }
        : { status: 'ok' }
    }

    return { status: 'unavailable', message: `MOTIS returned ${response.status}` }
  } catch (err) {
    return {
      status: 'unavailable',
      message: err instanceof Error ? err.message : 'Connection failed',
    }
  }
}

// ── Errors ──────────────────────────────────────────────────────────

export class MotisError extends Error {
  constructor(
    public readonly statusCode: number,
    public readonly body: string,
  ) {
    super(`MOTIS returned ${statusCode}`)
    this.name = 'MotisError'
  }
}
