import Elysia, { t } from 'elysia'
import { apiAuth, apiAuthAfter } from '../middleware/api-auth'
import { findBuildingAt as _findBuildingAt } from '../services/spatial.service'

export function createBuildingRoutes(deps = { findBuildingAt: _findBuildingAt }) {
  return new Elysia()
    .onBeforeHandle(apiAuth('spatial'))
    .onAfterHandle(apiAuthAfter)
    .get(
      '/building',
      async ({ query: q }) => deps.findBuildingAt({
        lat: Number(q.lat),
        lng: Number(q.lng),
        ...(q.radius ? { radiusM: Math.min(Math.max(Number(q.radius), 1), 100) } : {}),
      }),
      {
        query: t.Object({
          lat: t.String({ description: 'Latitude (WGS 84).', examples: ['35.002609'] }),
          lng: t.String({ description: 'Longitude (WGS 84).', examples: ['-80.652327'] }),
          radius: t.Optional(t.String({
            description: 'How far from the point a building may be, in metres (1–100). Defaults to 15, enough for an address point set in a front yard.',
            examples: ['15'],
          })),
        }),
        detail: {
          summary: 'Find the building at a point',
          description: `Returns the building whose outline is nearest the point, if one is within \`radius\`, or \`null\`.

Unlike \`/contains\`, unnamed buildings are included: most houses have no name. The response carries the building's raw OSM \`tags\`, its footprint \`area_m2\`, \`distance_m\` from the point (0 inside it), and \`detached\`: true when no other building, outbuildings aside (sheds, garages, carports), stands within 1 m of it. A row house or an attached block is not detached.`,
          tags: ['Search'],
        },
      },
    )
}

export const buildingRoutes = createBuildingRoutes()
