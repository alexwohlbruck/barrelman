/**
 * CORS for the whole API: any origin, no cookies.
 *
 * A browser asks permission before every cross-origin request that carries a
 * key, and the plugin's default lets it remember the answer for five seconds,
 * so a map paid an extra round trip per tile. The answer never changes, so it
 * may be kept for a day (browsers apply their own, shorter, limits).
 */
export const CORS_OPTIONS = { credentials: false, maxAge: 86400 } as const
