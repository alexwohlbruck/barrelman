import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from 'bun:test'
import { fillMapLayers, type Query } from './map-layer-fill'

/** A database with these layers; `breaks` says how often each refresh fails first. */
function database(stale: string[], breaks: Record<string, number> = {}) {
  const old = new Set(stale)
  const ran: string[] = []
  const query: Query = async (text) => {
    const name = /'(\w+?)'\)(?: AS done)?$|VIEW (\w+)$/.exec(text)
    if (text.startsWith('SELECT c.') || text.startsWith('SELECT NOT')) {
      const asked = /oid = to_regclass\('(\w+)'\)/.exec(text)![1]
      return asked === 'missing' ? [] : [{ current: !old.has(asked) }]
    }
    const layer = (name?.[1] ?? name?.[2])!
    if (text.includes('finish_view')) return [{ done: false }]
    ran.push(layer)
    if ((breaks[layer] ?? 0) > 0) {
      breaks[layer]--
      throw new Error('out of disk')
    }
    old.delete(layer)
    return []
  }
  return { query, ran }
}

let errors: ReturnType<typeof spyOn>
beforeEach(() => void (errors = spyOn(console, 'error').mockImplementation(() => {})))
afterEach(() => errors.mockRestore())

describe('fillMapLayers', () => {
  const sleep = mock(async () => {})

  test('builds only what is not current, and passes over what does not exist', async () => {
    const db = database(['campus_labels', 'street_objects'])
    expect(await fillMapLayers(db.query, { views: ['fixtures', 'campus_labels'], layers: ['missing', 'street_objects'], sleep })).toEqual([])
    expect(db.ran).toEqual(['campus_labels', 'street_objects'])
  })

  test('tries what failed again after the others', async () => {
    const db = database(['campus_labels', 'street_objects'], { campus_labels: 2 })
    expect(await fillMapLayers(db.query, { views: ['campus_labels'], layers: ['street_objects'], pauses: [1, 1], sleep })).toEqual([])
    expect(db.ran).toEqual(['campus_labels', 'street_objects', 'campus_labels', 'campus_labels'])
  })

  test('gives back what never came, and does not call it done', async () => {
    const db = database(['campus_labels', 'street_objects'], { campus_labels: 99 })
    expect(await fillMapLayers(db.query, { views: ['campus_labels'], layers: ['street_objects'], pauses: [1], sleep })).toEqual(['campus_labels'])
  })
})
