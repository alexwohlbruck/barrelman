/**
 * Import open place reviews from Mangrove's daily dump.
 *
 *   bun run import/import-mangrove-reviews.ts          apply what changed since the last dump
 *   bun run import/import-mangrove-reviews.ts --full   rewrite and re-match every review
 *
 * See src/services/review-import.service.ts.
 */
import { importMangroveReviews } from '../src/services/review-import.service'
import { connection } from '../src/db'

const args = process.argv.slice(2)
const unknown = args.filter((a) => a !== '--full' && a !== '--force')
if (unknown.length) {
  console.error(`Unknown argument: ${unknown.join(' ')}\nUsage: bun run import/import-mangrove-reviews.ts [--full] [--force]`)
  process.exit(2)
}

try {
  await importMangroveReviews({
    full: args.includes('--full'),
    force: args.includes('--force'),
    log: (line) => console.log(line),
  })
} catch (err) {
  console.error('Mangrove review import failed:', err)
  process.exitCode = 1
} finally {
  await connection.end({ timeout: 5 })
}
