import Elysia, { t } from 'elysia'
import { apiAuth, apiAuthAfter } from '../middleware/api-auth'
import { getPlace as _getPlace } from '../services/place.service'
import { getPlaceReviews as _getPlaceReviews } from '../services/place-reviews.service'
import { OSM_TYPES, type OsmType } from '../services/provider-matches.service'

const isOsmType = (value: string): value is OsmType => (OSM_TYPES as readonly string[]).includes(value)

export function createPlaceRoutes(deps = { getPlace: _getPlace, getPlaceReviews: _getPlaceReviews }) {
  return new Elysia()
    .onBeforeHandle(apiAuth('places'))
    .onAfterHandle(apiAuthAfter)
    .get(
      '/place/:osmType/:osmId',
      async ({ params, set }) => {
        const { osmType, osmId } = params
        const [place, reviews] = await Promise.all([
          deps.getPlace(osmType, osmId),
          isOsmType(osmType) && /^\d+$/.test(osmId) ? deps.getPlaceReviews(osmType, osmId).catch(() => null) : null,
        ])
        if (!place) {
          set.status = 404
          return { error: 'Place not found' }
        }
        return { ...place, reviews }
      },
      {
        params: t.Object({
          osmType: t.String({
            description: 'OSM element type: `node`, `way`, or `relation`.',
            examples: ['node', 'way', 'relation'],
          }),
          osmId: t.String({
            description: 'Numeric OSM element ID.',
            examples: ['5718230659', '123456'],
          }),
        }),
        detail: {
          summary: 'Get place by OSM ID',
          description: `Fetches a single place by its OSM element type and ID (e.g. \`/place/node/5718230659\`).

Returns the full place record including:
- All raw OSM tags
- Structured address, contact info, opening hours
- All name variants (\`names\` array — multilingual / alt names)
- Abbreviated name for autocomplete (\`name_abbrev\`)
- Centroid geometry (always present)
- Full polygon/linestring geometry for ways and relations (\`full_geometry\`)
- Administrative level and area in m² for area features
- Open reviews of the place (\`reviews\`), or null when it has none: the mean \`rating\` (0–100) of the rated ones, \`count\`, \`ratedCount\`, and the newest 50 as \`items\`, written ones first. Each item has \`id\`, \`source\` (\`mangrove\`), \`rating\` (0–100 or null), \`text\`, \`author\`, \`language\`, \`license\` (an SPDX id, CC-BY-4.0 unless the reviewer chose another; attribute the author), \`images\` (\`src\`, \`label\`), \`createdAt\` and \`updatedAt\`.

Returns **404** if the place is not found in the database (either it doesn't exist in OSM or was filtered during import).`,
          tags: ['Places'],
        },
      },
    )
}

export const placeRoutes = createPlaceRoutes()
