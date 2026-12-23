/**
 * Least squares with limits, for unknowns that hang together like roads do:
 * each with a few others, in long chains. Minimises the sum of w (a·z - c)²
 * under a·z >= c, exactly enough for heights in centimetres.
 *
 * The system is solved by elimination in minimum-degree order, which fills in
 * hardly at all on a road network. Limits are held by an augmented Lagrangian:
 * a limit that is broken becomes a term, and how hard it had to pull is kept
 * from round to round.
 */
export type Row = readonly (readonly [unknown: number, factor: number])[]
export interface Term { of: Row; to: number; weight: number }
export interface Limit { of: Row; least: number }

/** Pull of a broken limit, against weights of about 1. */
const PULL = 30
/** A limit may stay broken by this much. */
const SLACK = 0.03
/** Holds an unknown nothing else holds. */
const LOOSE = 1e-9

function eliminate(rows: Map<number, number>[], right: Float64Array): Float64Array {
  const n = rows.length
  const order: number[] = []
  const saved: [number, number][][] = new Array(n)
  const pivot = new Float64Array(n)
  const gone = new Uint8Array(n)
  const byDegree: number[][] = []
  const file = (i: number) => { (byDegree[rows[i].size] ??= []).push(i) }
  for (let i = 0; i < n; i++) file(i)
  while (order.length < n) {
    let degree = 0
    while (!byDegree[degree]?.length) degree++
    const i = byDegree[degree].pop()!
    if (gone[i] || rows[i].size !== degree) continue
    gone[i] = 1
    order.push(i)
    pivot[i] = rows[i].get(i)!
    const others = [...rows[i]].filter(([j]) => j !== i)
    saved[i] = others
    for (const [j, v] of others) {
      const row = rows[j]
      const share = v / pivot[i]
      row.delete(i)
      for (const [k, u] of others) row.set(k, (row.get(k) ?? 0) - share * u)
      right[j] -= share * right[i]
    }
    for (const [j] of others) file(j)
  }
  for (let o = n - 1; o >= 0; o--) {
    const i = order[o]
    let sum = right[i]
    for (const [j, v] of saved[i]) sum -= v * right[j]
    right[i] = sum / pivot[i]
  }
  return right
}

export function solve(count: number, terms: readonly Term[], limits: readonly Limit[], rounds = 40): { z: Float64Array; rounds: number; settled: boolean } {
  const fit = (extra: Term[]) => {
    const rows = Array.from({ length: count }, (_, i) => new Map([[i, LOOSE]]))
    const right = new Float64Array(count)
    for (const list of [terms, extra])
      for (const { of, to, weight } of list)
        for (const [i, u] of of) {
          right[i] += weight * u * to
          for (const [j, v] of of) rows[i].set(j, (rows[i].get(j) ?? 0) + weight * u * v)
        }
    return eliminate(rows, right)
  }
  let z = fit([])
  const held = new Float64Array(limits.length)
  for (let round = 0; ; round++) {
    const pulls: Term[] = []
    let worst = 0
    limits.forEach(({ of, least }, k) => {
      let room = -least
      for (const [i, u] of of) room += u * z[i]
      worst = Math.max(worst, -room)
      if (round) held[k] = Math.max(0, held[k] - PULL * room)
      if (held[k] > 0 || room < 0) pulls.push({ of, to: least + held[k] / PULL, weight: PULL })
    })
    const settled = worst < SLACK
    if (settled || round === rounds) return { z, rounds: round, settled }
    z = fit(pulls)
  }
}
