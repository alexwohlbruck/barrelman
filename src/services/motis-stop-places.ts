/**
 * Stops MOTIS has somewhere else than gtfs_stops does.
 *
 * A search tells MOTIS how far each nearby stop is, by id. When an agency
 * renumbers its stops and the timetable was baked from another edition of the
 * feed than the database holds, an id names two places. MOTIS then starts
 * riders at a stop across town for the price of a short walk, and those trips
 * beat every real one.
 *
 * Both sides copy their coordinates from the feed, so for the same edition
 * they are equal. A trip that boards or alights far from where the database
 * has the stop gives the mismatch away; the agency's other stops in the search
 * are then looked up in one go, so one search settles it.
 */
import { haversine } from './route.service'
import { datasetStamp } from '../lib/rt-normalize/motis-dataset'
import type { TransitItinerary } from './transit.service'

/**
 * How far apart the two places may be. Platforms lie up to about 200 m from
 * their station's own point, and agencies do nudge stops along a street.
 */
export const MOVED_STOP_M = 500

/** Lookups in flight, and how long they may take. MOTIS answers one in a few milliseconds. */
const LOOKUPS_AT_ONCE = 8
const LOOKUP_BUDGET_MS = 5_000

type FetchFn = (url: string, init?: RequestInit) => Promise<Response>

interface Place {
  lat: number
  lng: number
}

/** A stop as MOTIS names it (`feed_stop`), at the database's coordinates. */
export interface PlacedStop extends Place {
  stopId: string
}

/** Verdicts, each with the database's place it was reached for: a new import may move the stop. */
const verdicts = new Map<string, Place & { moved: boolean }>()
let dataset: string | null = null

const apart = (a: Place, b: Place) => haversine(a.lat, a.lng, b.lat, b.lng) > MOVED_STOP_M
const feedOf = (stopId: string) => stopId.slice(0, stopId.indexOf('_'))

function verdictOn(stop: PlacedStop) {
  const verdict = verdicts.get(stop.stopId)
  return verdict && !apart(verdict, stop) ? verdict : undefined
}

/** The stops not known to be elsewhere in the timetable MOTIS serves now. */
export function withoutMovedStops<T extends PlacedStop>(stops: T[]): T[] {
  const current = datasetStamp()
  if (current !== dataset) {
    verdicts.clear()
    dataset = current
  }
  return stops.filter((s) => !verdictOn(s)?.moved)
}

/** The stops a trip starts or ends at far from where they were sent, with the agency riding there. */
function straysOf(it: TransitItinerary, sent: ReadonlyMap<string, PlacedStop>): { stop: PlacedStop; agency?: string }[] {
  const rides = it.legs.flatMap((l, i) => (l.transitLeg ? [i] : []))
  if (!rides.length) return []
  const first = rides[0]
  const last = rides[rides.length - 1]
  const ends = [
    ...it.legs.slice(0, first).map((l) => ({ place: l.to, agency: it.legs[first].agencyName })),
    { place: it.legs[first].from, agency: it.legs[first].agencyName },
    { place: it.legs[last].to, agency: it.legs[last].agencyName },
    ...it.legs.slice(last + 1).map((l) => ({ place: l.from, agency: it.legs[last].agencyName })),
  ]
  return ends.flatMap(({ place, agency }) => {
    const stop = place.stopId ? sent.get(place.stopId) : undefined
    return stop && apart(stop, place) ? [{ stop, agency }] : []
  })
}

/** Where MOTIS has a stop, or null if it doesn't say. */
async function placeInMotis(stopId: string, motisUrl: string, fetchFn: FetchFn, signal: AbortSignal): Promise<Place | null> {
  try {
    const res = await fetchFn(`${motisUrl}/api/v1/stoptimes?${new URLSearchParams({ stopId, n: '0' })}`, { signal })
    if (!res.ok) return null
    const { place } = (await res.json()) as any
    return Number.isFinite(place?.lat) && Number.isFinite(place?.lon) ? { lat: place.lat, lng: place.lon } : null
  } catch {
    // Left undecided. If the stop matters, a trip will give it away.
    return null
  }
}

let settling: Promise<void> = Promise.resolve()

/** Remember the strays and any other moved stops of their feeds among `sent`, and log each feed once. */
async function settle(
  sent: PlacedStop[],
  strays: ReadonlyMap<string, PlacedStop>,
  agencies: ReadonlyMap<string, string | undefined>,
  motisUrl: string,
  fetchFn: FetchFn,
): Promise<void> {
  const fresh = [...strays.values()].filter((s) => !verdictOn(s)?.moved)
  if (!fresh.length) return
  const decide = (stop: PlacedStop, moved: boolean) => {
    verdicts.set(stop.stopId, { lat: stop.lat, lng: stop.lng, moved })
  }
  for (const stop of fresh) decide(stop, true)

  const feeds = new Set(fresh.map((s) => feedOf(s.stopId)))
  const queue = sent.filter((s) => feeds.has(feedOf(s.stopId)) && !verdictOn(s))
  const signal = AbortSignal.timeout(LOOKUP_BUDGET_MS)
  await Promise.all(Array.from({ length: LOOKUPS_AT_ONCE }, async () => {
    for (let stop = queue.pop(); stop && !signal.aborted; stop = queue.pop()) {
      const place = await placeInMotis(stop.stopId, motisUrl, fetchFn, signal)
      if (place) decide(stop, apart(stop, place))
    }
  }))

  for (const feedId of feeds) {
    const ofFeed = sent.filter((s) => feedOf(s.stopId) === feedId)
    const moved = ofFeed.filter((s) => verdictOn(s)?.moved)
    console.warn(
      `[transit] ${agencies.get(feedId) ?? 'unknown agency'} (feed ${feedId}): MOTIS has ${moved.length} of ${ofFeed.length} ` +
        `stops near this trip over ${MOVED_STOP_M} m from where gtfs_stops has them, such as ${moved[0]?.stopId}. ` +
        'Searching without them; rebuild MOTIS from the feeds the database holds.',
    )
  }
}

/**
 * Split off the trips that start or end at a stop MOTIS has elsewhere, and
 * remember those stops along with any others of the same feeds among `sent`.
 * `found` says whether there were any, so whether to search again.
 */
export async function findMovedStops(
  itineraries: TransitItinerary[],
  sentStops: PlacedStop[],
  motisUrl: string,
  fetchFn: FetchFn,
): Promise<{ found: boolean; sound: TransitItinerary[] }> {
  const sent = new Map(sentStops.map((s) => [s.stopId, s]))
  const agencies = new Map<string, string | undefined>()
  const strays = new Map<string, PlacedStop>()
  const sound = itineraries.filter((it) => {
    const own = straysOf(it, sent)
    for (const { stop, agency } of own) {
      strays.set(stop.stopId, stop)
      agencies.set(feedOf(stop.stopId), agencies.get(feedOf(stop.stopId)) ?? agency)
    }
    return !own.length
  })
  if (!strays.size) return { found: false, sound }

  // One at a time: a request runs two searches, which would look up and log the same stops.
  const turn = settling.then(() => settle([...sent.values()], strays, agencies, motisUrl, fetchFn))
  settling = turn.catch(() => {})
  await turn
  return { found: true, sound }
}
