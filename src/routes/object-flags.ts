import Elysia, { t } from 'elysia'
import { readFileSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { apiAuthAfter } from '../middleware/api-auth'
import { tileAuthHandler } from './tiles'

const DIRECTORY = join(import.meta.dir, '../../assets/objects/flags')
const PICTURE_RE = /^([A-Z0-9-]{2,12})\.png$/

/** The keys there is a picture for. */
export function flagKeys(directory = DIRECTORY): Set<string> {
  try {
    return new Set(readdirSync(directory).flatMap((name) => PICTURE_RE.exec(name)?.[1] ?? []))
  } catch {
    return new Set()
  }
}

/** Whom to credit for the picture of a flag, for those whose licence asks for it. */
export interface FlagCredit {
  key: string
  title: string
  author: string
  license: string
  licenseUrl: string
  source: string
  changes: string
}

/** The credits in the index that tools/flags/build.py writes, by title. */
export function flagCredits(directory = DIRECTORY): FlagCredit[] {
  try {
    const index: Record<string, Record<string, string>> = JSON.parse(readFileSync(join(directory, 'index.json'), 'utf8'))
    return Object.entries(index)
      .filter(([, flag]) => flag.author)
      .map(([key, { title, author, licence, licenceUrl, page, changes }]) => ({
        key, title, author, license: licence, licenseUrl: licenceUrl, source: page, changes,
      }))
      .sort((a, b) => a.title.localeCompare(b.title, 'en'))
  } catch {
    return []
  }
}

/**
 * Pictures of the flags `street_objects` names in `flag`, one file each: a view
 * has a pole or two, so a client fetches only what flies there. Written by
 * tools/flags/build.py.
 *
 * Under /tiles and metered as tiles, like the object models.
 */
export function createObjectFlagRoutes(directory = DIRECTORY) {
  const keys = flagKeys(directory)
  const credits = flagCredits(directory)

  return new Elysia({ prefix: '/tiles/objects/flags' })
    .onBeforeHandle(tileAuthHandler)
    .onAfterHandle(apiAuthAfter)
    .get(
      '/credits',
      ({ set }) => {
        Object.assign(set.headers, { 'cache-control': 'public, max-age=86400, stale-while-revalidate=604800', 'access-control-allow-origin': '*' })
        return { credits }
      },
      {
        detail: {
          tags: ['Tiles'],
          summary: 'Flag picture credits',
          description:
            'Whom to credit for the flag pictures whose licence asks for it (CC BY, CC BY-SA): title, author, licence with ' +
            'its version and link, the page of the original, and what was changed. A map that shows the pictures has to ' +
            'show these. Pictures not listed are in the public domain or free for any use.',
        },
      },
    )
    .get(
      '/:key',
      ({ params, set }) => {
        // Only a key in the list becomes a path.
        if (!keys.has(params.key)) {
          set.status = 404
          Object.assign(set.headers, { 'cache-control': 'no-store', 'access-control-allow-origin': '*' })
          return { error: 'Flag not found' }
        }
        return new Response(Bun.file(join(directory, `${params.key}.png`)), {
          headers: {
            // Flags change now and then, and keep their key.
            'cache-control': 'public, max-age=604800',
            'access-control-allow-origin': '*',
            'content-type': 'image/png',
          },
        })
      },
      {
        params: t.Object({ key: t.String({ description: 'One key from `flag` of a `street_objects` feature' }) }),
        detail: {
          tags: ['Tiles'],
          summary: 'Flag picture',
          description:
            'A flag as a PNG in its own proportions, hoist to the left. `key` is an ISO 3166 code (`US`, `US-NC`) or a ' +
            'Wikidata id, as given by `flag` in the `street_objects` tiles.',
        },
      },
    )
}

export const objectFlagRoutes = createObjectFlagRoutes()
