import { brotliCompressSync, brotliDecompressSync, constants } from 'node:zlib'

export type ContentEncoding = 'br' | 'gzip'

/**
 * Pick the caller's preferred supported Content-Encoding from an Accept-Encoding
 * header, honouring RFC 9110 q-values (`q=0` refuses an encoding; `*` matches
 * any supported encoding not explicitly refused). Ties break in `supported`
 * order, so `['br', 'gzip']` prefers Brotli when browsers send `gzip, deflate, br`.
 */
export function negotiateEncoding(
  header: string | undefined,
  supported: readonly ContentEncoding[] = ['br', 'gzip'],
): ContentEncoding | null {
  if (!header) return null

  const explicit = new Map<string, number>()
  let wildcard: number | undefined

  for (const rawToken of header.split(',')) {
    const token = rawToken.trim().toLowerCase()
    if (!token) continue
    const [name, ...params] = token.split(';').map((part) => part.trim())
    if (!name) continue

    let q = 1
    for (const param of params) {
      const match = /^q\s*=\s*([0-9]+(?:\.[0-9]+)?)$/.exec(param)
      if (match) {
        q = Number(match[1])
        break
      }
    }
    if (Number.isNaN(q) || q < 0) continue

    if (name === '*') {
      wildcard = q
    } else {
      explicit.set(name, q)
    }
  }

  let best: ContentEncoding | null = null
  let bestQ = 0
  for (const enc of supported) {
    const q = explicit.has(enc) ? explicit.get(enc)! : (wildcard ?? 0)
    if (q > bestQ) {
      bestQ = q
      best = enc
    }
  }
  return best
}

/** Whether the caller accepts a given encoding at all (even if another ranks higher). */
export function acceptsEncoding(header: string | undefined, encoding: ContentEncoding): boolean {
  return negotiateEncoding(header, [encoding]) === encoding
}

/** Whether the caller can read a gzipped response. */
export function acceptsGzip(header: string | undefined): boolean {
  return acceptsEncoding(header, 'gzip')
}

/**
 * Compress bytes with Brotli or gzip. Dynamic tiles default to Brotli quality 4
 * (measured faster AND smaller than gzip level 6 on dense MVT payloads);
 * cached/static assets pass higher quality (e.g. 9).
 */
export function compressBytes(
  bytes: Uint8Array,
  encoding: ContentEncoding,
  opts: { brQuality?: number; gzipLevel?: number } = {},
): Uint8Array<ArrayBuffer> {
  if (encoding === 'br') {
    const quality = opts.brQuality ?? 4
    const out = brotliCompressSync(bytes, {
      params: { [constants.BROTLI_PARAM_QUALITY]: quality },
    })
    return new Uint8Array(out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength))
  }
  const level = (opts.gzipLevel ?? 6) as 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9
  return Bun.gzipSync(bytes as Uint8Array<ArrayBuffer>, { level })
}

/** Decompress a gzip or Brotli buffer back to raw bytes. */
export function decompressBytes(bytes: Uint8Array, encoding: ContentEncoding): Uint8Array<ArrayBuffer> {
  if (encoding === 'br') {
    const out = brotliDecompressSync(bytes)
    return new Uint8Array(out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength))
  }
  return new Uint8Array(Bun.gunzipSync(bytes as Uint8Array<ArrayBuffer>))
}

/** Weak ETag over the encoded wire bytes. */
export function weakEtag(bytes: Uint8Array): string {
  return `W/"${Bun.hash(bytes).toString(36)}"`
}

/** Whether an If-None-Match header names this ETag (or `*`), compared weakly. */
export function etagMatches(ifNoneMatch: string | undefined, etag: string): boolean {
  if (!ifNoneMatch) return false
  const bare = etag.replace(/^W\//, '')
  return ifNoneMatch
    .split(',')
    .map((tag) => tag.trim())
    .some((tag) => tag === '*' || tag.replace(/^W\//, '') === bare)
}
