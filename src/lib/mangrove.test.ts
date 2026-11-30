import { describe, expect, it } from 'bun:test'
import { parseGeoSubject, parseOsmRef, resolvePlaceReviews, type DumpReview } from './mangrove'

let seq = 0
const review = (payload: Partial<DumpReview['payload']>, over: Partial<DumpReview> = {}): DumpReview => ({
  signature: `sig${++seq}`,
  kid: 'alice',
  payload: { sub: 'geo:40.7,-74?q=Joe%27s%20Pizza&u=30', iat: 1000 + seq, ...payload },
  ...over,
})
const edit = (target: DumpReview, payload: Partial<DumpReview['payload']>, over: Partial<DumpReview> = {}) =>
  review({ sub: `urn:maresi:${target.signature}`, action: 'edit', ...payload }, over)
const del = (target: DumpReview, over: Partial<DumpReview> = {}) =>
  review({ sub: `urn:maresi:${target.signature}`, action: 'delete' }, over)

describe('parseGeoSubject', () => {
  it('reads the point, uncertainty and name', () => {
    expect(parseGeoSubject('geo:52.4499,16.9478?q=Marhaba%20Grill&u=30')).toEqual({
      lat: 52.4499,
      lng: 16.9478,
      uncertainty: 30,
      name: 'Marhaba Grill',
    })
  })

  it('rejects other schemes and impossible coordinates', () => {
    expect(parseGeoSubject('https://example.com')).toBeNull()
    expect(parseGeoSubject('geo:91,0?q=x')).toBeNull()
  })
})

describe('parseOsmRef', () => {
  it('accepts a type and id, with or without a version', () => {
    expect(parseOsmRef('way/98242440')).toEqual({ osmType: 'way', osmId: '98242440' })
    expect(parseOsmRef('node/123/4')).toEqual({ osmType: 'node', osmId: '123' })
  })

  it('rejects anything else', () => {
    expect(parseOsmRef('n123')).toBeNull()
    expect(parseOsmRef(42)).toBeNull()
  })
})

describe('resolvePlaceReviews', () => {
  it('keeps place reviews and drops other subjects and generated summaries', () => {
    const place = review({ rating: 80, opinion: 'Great crust', metadata: { osm_id: 'node/1' } })
    const site = review({ sub: 'https://example.com' })
    const summary = review({ metadata: { is_generated: true } })
    const [only, ...rest] = resolvePlaceReviews([place, site, summary])
    expect(rest).toEqual([])
    expect(only).toMatchObject({
      signature: place.signature,
      osm: { osmType: 'node', osmId: '1' },
      geo: { name: "Joe's Pizza" },
      rating: 80,
      opinion: 'Great crust',
      license: 'CC-BY-4.0',
    })
  })

  it('applies the newest edit, including an edit of an edit', () => {
    const original = review({ rating: 40, opinion: 'Meh' })
    const first = edit(original, { rating: 60, opinion: 'Better' })
    const second = edit(first, { rating: 100, opinion: 'Best in town' })
    const [r] = resolvePlaceReviews([second, original, first])
    expect(r).toMatchObject({
      signature: original.signature,
      versionSignature: second.signature,
      rating: 100,
      opinion: 'Best in town',
      createdAt: original.payload.iat,
      updatedAt: second.payload.iat,
    })
  })

  it('removes a review deleted through any of its versions', () => {
    const original = review({ rating: 40 })
    const changed = edit(original, { rating: 60 })
    expect(resolvePlaceReviews([original, changed, del(changed)])).toEqual([])
  })

  it('ignores edits and deletes signed by someone else', () => {
    const original = review({ rating: 40 })
    const [r] = resolvePlaceReviews([
      original,
      edit(original, { rating: 0 }, { kid: 'mallory' }),
      del(original, { kid: 'mallory' }),
    ])
    expect(r.rating).toBe(40)
  })

  it('keeps only https images', () => {
    const [r] = resolvePlaceReviews([
      review({ images: [{ src: 'https://files.mangrove.reviews/a', label: 'Patio' }, { src: 'http://x/b' }] }),
    ])
    expect(r.images).toEqual([{ src: 'https://files.mangrove.reviews/a', label: 'Patio' }])
  })
})
