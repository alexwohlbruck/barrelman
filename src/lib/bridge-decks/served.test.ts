import { expect, it } from 'bun:test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const file = (name: string) => readFileSync(join(import.meta.dir, '../../..', name), 'utf8')

// Martin sends only the properties its configuration names, so a column added to the view alone never leaves the server.
it('the tile server sends every column of the bridge deck view', () => {
  const sql = file('import/create-detail-views.sql')
  const view = sql.slice(sql.indexOf('CREATE OR REPLACE VIEW bridge_deck_tiles'))
  const body = view.slice(view.indexOf('SELECT') + 6, view.indexOf('\nFROM bridge_decks;')).replace(/--.*$/gm, '')
  const parts: string[] = ['']
  let depth = 0
  for (const c of body) {
    if (c === '(') depth++
    if (c === ')') depth--
    if (c === ',' && !depth) parts.push('')
    else parts[parts.length - 1] += c
  }
  const columns = parts.map(p => p.trim().match(/(\w+)$/)![1]).filter(c => c !== 'geom')
  const { properties } = (Bun.YAML.parse(file('martin-config.yaml')) as any).postgres.tables.bridge_decks
  expect(columns.length).toBeGreaterThan(15)
  expect(Object.keys(properties).sort()).toEqual(columns.sort())
})
