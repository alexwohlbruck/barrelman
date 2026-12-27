import { expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { readNodeHeights } from './load-bridge-node-heights'

test('each height is a node of its own, in the US, from a survey the README names', () => {
  const rows = readNodeHeights()
  const readme = readFileSync(new URL('../config/bridge-node-heights/README.md', import.meta.url), 'utf8')
  expect(rows.length).toBeGreaterThan(0)
  expect(new Set(rows.map(r => r.node)).size).toBe(rows.length)
  expect(new Set(rows.map(r => `${r.lng},${r.lat}`)).size).toBe(rows.length)
  for (const r of rows) {
    expect(r.node).toMatch(/^\d+$/)
    expect(r.lng > -125 && r.lng < -66 && r.lat > 24 && r.lat < 50).toBe(true)
    expect(r.ele > -10 && r.ele < 300).toBe(true)
    expect(readme).toContain(`\`${r.source}\``)
  }
})
