import { describe, expect, test } from 'bun:test'
import { concurrentIndexName, readImportSql, splitStatements } from './maintenance-sql'

describe('splitStatements', () => {
  test('gives each statement of an index file on its own, without the comments', () => {
    const statements = splitStatements(`
      -- Why this index exists; it has a semicolon;
      CREATE INDEX CONCURRENTLY IF NOT EXISTS a_idx
        ON geo_places USING gist (geom)
        -- the view's predicate
        WHERE geom_type = 'area';

      DROP INDEX CONCURRENTLY IF EXISTS old_idx;
    `)
    expect(statements).toHaveLength(2)
    expect(statements[0]).toStartWith('CREATE INDEX CONCURRENTLY IF NOT EXISTS a_idx')
    expect(statements[0]).not.toContain('--')
    expect(statements[1]).toBe('DROP INDEX CONCURRENTLY IF EXISTS old_idx')
  })
})

describe('concurrentIndexName', () => {
  test('names the index a concurrent build creates', () => {
    expect(concurrentIndexName('CREATE INDEX CONCURRENTLY IF NOT EXISTS a_idx ON t (x)')).toBe('a_idx')
    expect(concurrentIndexName('create unique index concurrently if not exists\n  b_idx on t (x)')).toBe('b_idx')
  })

  test('is nothing for a statement that leaves no invalid index behind', () => {
    expect(concurrentIndexName('CREATE INDEX IF NOT EXISTS a_idx ON t (x)')).toBeUndefined()
    expect(concurrentIndexName('DROP INDEX CONCURRENTLY IF EXISTS a_idx')).toBeUndefined()
  })

  test('finds one in every build of the index files the console runs', () => {
    for (const file of ['create-detail-indexes.sql', 'create-route-hazard-indexes.sql', 'create-route-context-indexes.sql']) {
      const builds = splitStatements(readImportSql(file)).filter((s) => /^CREATE/i.test(s))
      expect(builds.length).toBeGreaterThan(0)
      for (const statement of builds) expect(concurrentIndexName(statement)).toMatch(/^geo_places_\w+_idx$/)
    }
  })
})
