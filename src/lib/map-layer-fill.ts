/** Runs one statement and gives its rows. */
export type Query = (text: string) => Promise<Record<string, unknown>[]>

export interface FillOptions {
  views: readonly string[]
  layers: readonly string[]
  /** Pauses before each further attempt at what failed, in milliseconds. */
  pauses?: readonly number[]
  sleep?: (ms: number) => Promise<void>
}

const PAUSES = [15_000, 120_000, 600_000]

/** Whether a view or layer is filled from the definition it has now. */
export const VIEW_CURRENT = (view: string) =>
  `SELECT c.relispopulated AND to_regclass('${view}_next') IS NULL AS current FROM pg_class c WHERE c.oid = to_regclass('${view}') AND c.relkind = 'm'`
export const LAYER_CURRENT = (layer: string) =>
  `SELECT NOT (c.relkind = 'r' AND obj_description(c.oid, 'pg_class') IS DISTINCT FROM obj_description(to_regclass('${layer}_live'), 'pg_class')
          OR c.relkind = 'm' AND NOT c.relispopulated) AS current
   FROM pg_class c WHERE c.oid = to_regclass('${layer}')`

/**
 * Fills the materialized views and stored layers that have nothing current to
 * serve, one after the other. What fails is tried again after the others, so one
 * layer costs only itself; what still fails is given back and is not done.
 */
export async function fillMapLayers(query: Query, { views, layers, pauses = PAUSES, sleep = (ms) => Bun.sleep(ms) }: FillOptions): Promise<string[]> {
  const fill = async (name: string): Promise<void> => {
    const isView = views.includes(name)
    const check = isView ? VIEW_CURRENT(name) : LAYER_CURRENT(name)
    const [found] = await query(check)
    if (!found || found.current) return
    if (!isView) await query(`SELECT refresh_stored_layer('${name}')`)
    else if (!(await query(`SELECT finish_view('${name}') AS done`))[0]?.done) await query(`REFRESH MATERIALIZED VIEW ${name}`)
    if (!(await query(check))[0]?.current) throw new Error('still not current after its refresh')
  }
  let due = [...views, ...layers]
  for (let attempt = 0; ; attempt++) {
    const failed: string[] = []
    for (const name of due) {
      try {
        await fill(name)
      } catch (err) {
        failed.push(name)
        console.error(`[schema] could not fill ${name} (attempt ${attempt + 1}):`, err)
      }
    }
    if (failed.length === 0 || attempt >= pauses.length) return failed
    await sleep(pauses[attempt])
    due = failed
  }
}
