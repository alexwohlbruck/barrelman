/**
 * Mangrove (mangrove.reviews) publishes every signed review as a daily dump.
 * This turns that dump into the current review of each place: edits replace
 * the review they point at, deletes remove it, and only place reviews remain.
 */

export type OsmType = 'node' | 'way' | 'relation'

export interface OsmRef {
  osmType: OsmType
  osmId: string
}

export interface ReviewImage {
  src: string
  label: string | null
}

export interface DumpReview {
  signature: string
  kid: string
  scheme?: string
  payload: {
    sub: string
    iat: number
    rating?: number | null
    opinion?: string | null
    images?: Array<{ src?: string; label?: string | null }> | null
    action?: string
    metadata?: Record<string, unknown> | null
  }
}

export interface GeoSubject {
  lat: number
  lng: number
  /** Metres the reviewer said the point may be off by. */
  uncertainty: number | null
  name: string | null
}

export interface PlaceReview {
  /** Signature of the review as first written; stays the same across edits. */
  signature: string
  /** Signature of the version that is current, which changes on every edit. */
  versionSignature: string
  subject: string
  geo: GeoSubject | null
  osm: OsmRef | null
  /** 0–100, or null for a review without one. */
  rating: number | null
  opinion: string | null
  images: ReviewImage[]
  nickname: string | null
  language: string | null
  license: string
  authorKey: string
  createdAt: number
  updatedAt: number
}

export const DEFAULT_LICENSE = 'CC-BY-4.0'
const EDIT_TARGET = 'urn:maresi:'

export function parseGeoSubject(sub: string): GeoSubject | null {
  const match = /^geo:(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)(?:\?(.*))?$/.exec(sub)
  if (!match) return null
  const lat = Number(match[1])
  const lng = Number(match[2])
  if (Math.abs(lat) > 90 || Math.abs(lng) > 180) return null
  const params = new URLSearchParams(match[3] ?? '')
  const u = Number(params.get('u'))
  return {
    lat,
    lng,
    uncertainty: params.has('u') && Number.isFinite(u) && u >= 0 ? u : null,
    name: params.get('q')?.trim() || null,
  }
}

export function parseOsmRef(value: unknown): OsmRef | null {
  if (typeof value !== 'string') return null
  const match = /^(node|way|relation)\/(\d+)(?:\/\d+)?$/.exec(value.trim())
  return match ? { osmType: match[1] as OsmType, osmId: match[2] } : null
}

const text = (value: unknown) => (typeof value === 'string' && value.trim() ? value.trim() : null)

function imagesOf(images: DumpReview['payload']['images']): ReviewImage[] {
  if (!Array.isArray(images)) return []
  return images.flatMap((image) => {
    const src = text(image?.src)
    return src?.startsWith('https://') ? [{ src, label: text(image.label) }] : []
  })
}

function rootOf(review: DumpReview): PlaceReview | null {
  const { payload } = review
  if (payload.action || payload.metadata?.is_generated === true) return null
  const geo = parseGeoSubject(payload.sub)
  const osm = parseOsmRef(payload.metadata?.osm_id)
  if (!geo && !osm) return null
  return {
    signature: review.signature,
    versionSignature: review.signature,
    subject: payload.sub,
    geo,
    osm,
    ...contentOf(review),
    authorKey: review.kid,
    createdAt: payload.iat,
    updatedAt: payload.iat,
  }
}

function contentOf({ payload }: DumpReview) {
  const meta = payload.metadata ?? {}
  const rating = typeof payload.rating === 'number' && payload.rating >= 0 && payload.rating <= 100
    ? payload.rating
    : null
  return {
    rating,
    opinion: text(payload.opinion),
    images: imagesOf(payload.images),
    nickname: text(meta.nickname),
    language: text(meta.language),
    license: text(meta.license) ?? DEFAULT_LICENSE,
  }
}

/**
 * The current state of every place review in a dump. An edit or delete only
 * counts when signed by the review's own author, and an edit of an edit
 * belongs to the same review; the newest surviving version wins.
 */
export function resolvePlaceReviews(dump: Iterable<DumpReview>): PlaceReview[] {
  const roots = new Map<string, PlaceReview>()
  const changes: DumpReview[] = []
  for (const review of dump) {
    if (!review?.payload?.sub || !review.signature) continue
    const action = review.payload.action
    if (action === 'edit' || action === 'delete') changes.push(review)
    else {
      const root = rootOf(review)
      if (root) roots.set(root.signature, root)
    }
  }

  const rootOfSignature = new Map<string, string>([...roots.keys()].map((s) => [s, s]))
  const edits = changes
    .filter((c) => c.payload.action === 'edit')
    .sort((a, b) => a.payload.iat - b.payload.iat)
  // Edits arrive in time order, so an edit's target is always known by the time it is seen.
  for (const edit of edits) {
    const root = roots.get(rootOfSignature.get(targetOf(edit)) ?? '')
    if (!root || root.authorKey !== edit.kid) continue
    rootOfSignature.set(edit.signature, root.signature)
    if (edit.payload.iat >= root.updatedAt) {
      Object.assign(root, contentOf(edit), {
        versionSignature: edit.signature,
        updatedAt: edit.payload.iat,
        osm: parseOsmRef(edit.payload.metadata?.osm_id) ?? root.osm,
      })
    }
  }

  for (const del of changes.filter((c) => c.payload.action === 'delete')) {
    const rootSignature = rootOfSignature.get(targetOf(del))
    const root = rootSignature ? roots.get(rootSignature) : undefined
    if (root && root.authorKey === del.kid) roots.delete(root.signature)
  }
  return [...roots.values()]
}

function targetOf(change: DumpReview): string {
  const sub = change.payload.sub
  return sub.startsWith(EDIT_TARGET) ? sub.slice(EDIT_TARGET.length) : ''
}

