import { afterAll, beforeEach, describe, expect, mock, test } from 'bun:test'

const actualDb = await import('../db')

const poolQueries: unknown[] = []
const maintenance = { statements: [] as string[], opened: 0, ended: 0 }

mock.module('../db', () => ({
  ...actualDb,
  db: { execute: async (query: unknown) => (poolQueries.push(query), []) },
  maintenanceConnection: () => {
    maintenance.opened++
    return {
      unsafe: async (statement: string) => (maintenance.statements.push(statement), []),
      end: async () => void maintenance.ended++,
    }
  },
}))

const admin = await import('./admin.service')

afterAll(() => {
  mock.module('../db', () => actualDb)
})

beforeEach(() => {
  poolQueries.length = 0
  Object.assign(maintenance, { statements: [], opened: 0, ended: 0 })
})

describe('whole-table admin tasks', () => {
  const tasks: [name: string, run: () => Promise<unknown>, sends: RegExp][] = [
    ['post-import', admin.runPostImport, /CREATE OR REPLACE FUNCTION build_ts/],
    ['generate-codes', admin.runGenerateCodes, /SET codes = sub\.codes/],
    ['generate-abbreviations', admin.runGenerateAbbreviations, /SET name_abbrev = sub\.abbrev/],
    ['resolve-parent-context', admin.runResolveParentContext, /SET parent_context/],
    ['rebuild-tsvectors', admin.runRebuildTsvectors, /ts IS DISTINCT FROM build_ts/],
  ]

  for (const [name, run, sends] of tasks) {
    test(`${name} runs on a maintenance connection and closes it`, async () => {
      await run()
      expect(maintenance.statements).toHaveLength(1)
      expect(maintenance.statements[0]).toMatch(sends)
      expect(maintenance.ended).toBe(maintenance.opened)
      expect(poolQueries).toHaveLength(0)
    })
  }

  test('the full migration keeps every step off the API pool', async () => {
    const result = await admin.runFullMigration()
    expect(result.steps).toHaveLength(5)
    expect(maintenance.statements).toHaveLength(5)
    expect(maintenance.ended).toBe(5)
    expect(poolQueries).toHaveLength(0)
  })
})
