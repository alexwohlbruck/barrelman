import { describe, test, expect } from 'bun:test'
import {
  acceptsEncoding,
  acceptsGzip,
  compressBytes,
  decompressBytes,
  etagMatches,
  negotiateEncoding,
  weakEtag,
} from './http-encoding'

describe('negotiateEncoding', () => {
  test('prefers br over gzip when both are accepted equally', () => {
    expect(negotiateEncoding('gzip, deflate, br')).toBe('br')
    expect(negotiateEncoding('br, gzip')).toBe('br')
  })

  test('respects q-values and q=0 refusals', () => {
    expect(negotiateEncoding('gzip;q=1.0, br;q=0.5')).toBe('gzip')
    expect(negotiateEncoding('br;q=0, gzip')).toBe('gzip')
    expect(negotiateEncoding('gzip;q=0, br;q=0')).toBeNull()
    expect(negotiateEncoding('gzip;q=0')).toBeNull()
  })

  test('honours wildcard while respecting explicit refusal', () => {
    expect(negotiateEncoding('*')).toBe('br')
    expect(negotiateEncoding('br;q=0, *')).toBe('gzip')
    expect(negotiateEncoding('*;q=0')).toBeNull()
  })

  test('returns null when header is absent or unsupported', () => {
    expect(negotiateEncoding(undefined)).toBeNull()
    expect(negotiateEncoding('')).toBeNull()
    expect(negotiateEncoding('deflate')).toBeNull()
  })

  test('acceptsEncoding and acceptsGzip check individual encodings', () => {
    expect(acceptsEncoding('gzip, br', 'gzip')).toBe(true)
    expect(acceptsEncoding('gzip, br', 'br')).toBe(true)
    expect(acceptsGzip('gzip;q=0, br')).toBe(false)
    expect(acceptsGzip('br, gzip')).toBe(true)
  })
})

describe('compressBytes / decompressBytes', () => {
  const sample = new TextEncoder().encode('barrelman-mvt-payload-'.repeat(200))

  test('round-trips both br and gzip', () => {
    for (const enc of ['br', 'gzip'] as const) {
      const compressed = compressBytes(sample, enc)
      expect(compressed.byteLength).toBeLessThan(sample.byteLength)
      expect(decompressBytes(compressed, enc)).toEqual(sample)
    }
  })
})

describe('weakEtag / etagMatches', () => {
  test('matches weak and strong forms, comma lists, and wildcard', () => {
    const tag = weakEtag(new Uint8Array([1, 2, 3]))
    expect(tag).toMatch(/^W\/"[0-9a-z]+"$/)
    expect(etagMatches(tag, tag)).toBe(true)
    expect(etagMatches(tag.replace(/^W\//, ''), tag)).toBe(true)
    expect(etagMatches(`"other", ${tag}`, tag)).toBe(true)
    expect(etagMatches('*', tag)).toBe(true)
    expect(etagMatches('"other"', tag)).toBe(false)
    expect(etagMatches(undefined, tag)).toBe(false)
  })
})
