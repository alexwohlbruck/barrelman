import { expect, test } from 'bun:test'
import { buildDecks, type DeckInput } from './build'
import { pinLidar, readLidar as read, sealLidar, type Member } from './lidar'
import { lngLat, mercator, type Point } from './profile'

const readLidar = (rows: string) => read(sealLidar(rows))
const a = mercator(-74, 40)
const b = mercator(-73.999, 40)
const way = { edges: [3, 3] as [number, number], id: 1, kind: 'road' as const, layer: 1, points: [a, b], width: 7 }
const context = { grounded: [true, true] as [boolean, boolean], g: [2, 2] }
const ground = { async load() {}, at: () => 2 }
const base: DeckInput = { ways: [way], onGround: new Set(), outlines: [], kerbs: [], water: [], crossed: [], wikidata: new Map() }
const member: Member = { id: '1', dates: [null, '1990'], covered: null }
const reading = (id: string, points: Point[]) => JSON.stringify({
  id, ways: [1], kind: 'road', layer: 1, datum: 'NAVD88', year: 2020, survey: 'test', seen: 25,
  line: points.map(p => [...lngLat(p).map(n => +n.toFixed(7)), 7]),
})

test('build pins the exact chain, then honours new cover, reconstruction and geometry changes', async () => {
  const [before] = await buildDecks(base, ground)
  // Up from the ground at one end and down to it at the other, as the deck must land there.
  const arch = before.points.map((_, i) => Math.round((2 + 1.5 * Math.sin((Math.PI * i) / (before.points.length - 1))) * 100) / 100)
  const row = JSON.parse(reading(before.id, before.points))
  for (const [i, p] of row.line.entries()) p[2] = arch[i]
  const profiles = readLidar(JSON.stringify(row))
  const build = async (m: Member) => (await buildDecks({ ...base, lidar: { profiles, members: new Map([[1, m]]) } }, ground))[0]
  expect(before.heights).not.toEqual(arch)
  expect((await build(member)).heights).toEqual(arch)
  for (const changes of [{ covered: 'arcade' }, { dates: ['2020'] }, { dates: ['2023-10-12'] }, { dates: ['unknown'] }])
    expect(await build({ ...member, ...changes })).toEqual(before)
  profiles.get(before.id)!.line[1][0] += 0.00001
  expect(await build(member)).toEqual(before)
})

test('a model survey wins and a new step onto an unmeasured deck drops the proposal', () => {
  const profiles = readLidar(reading('d', way.points))
  const lidar = { profiles, members: new Map([[1, member]]) }
  const next = { ...context, chain: { ...way, ways: [2] }, z: [3, 3], pins: [], on: [] }
  const own = { ...context, chain: { ...way, ways: [1] }, z: [3, 3], pins: [], on: [{ deck: next, at: b }] }
  pinLidar([own, next], ['d', 'n'], lidar)
  expect(own.z).toEqual([3, 3])
  expect(next.z).toEqual([3, 3])
  const model = { ...own, pins: [{ surveyed: true }], on: [] }
  pinLidar([model], ['d'], lidar)
  expect(model.z).toEqual([3, 3])
})

test('rejects an empty, duplicate, invalid or unconverted artifact', () => {
  const row = reading('d', way.points)
  for (const bad of ['', row + '\n' + row, row.replace('NAVD88', 'EGM96'), row.replace('2020', 'null')])
    expect(() => readLidar(bad)).toThrow()
})

test('keeps a shared endpoint without moving the adjacent deck or losing the far end', () => {
  const points = Array.from({ length: 16 }, (_, i) => mercator(-74 + i / 15000, 40))
  const profiles = readLidar(reading('d', points))
  const next = { ...context, chain: { ...way, ways: [2], points: [mercator(-74.001, 40), a] }, z: [5, 5], pins: [], on: [] }
  const own = { ...context, chain: { ...way, ways: [1], points }, z: points.map(() => 5), pins: [], on: [{ deck: next, at: a }] }
  pinLidar([own, next], ['d', 'n'], { profiles, members: new Map([[1, member]]) })
  expect(next.z).toEqual([5, 5])
  expect(own.z[0]).toBe(5)
  expect(own.z[1]).toBeGreaterThan(5)
  expect(own.z[1]).toBeLessThan(5.1)
  for (let i = 1; i < own.z.length; i++) expect(own.z[i] - own.z[i - 1]).toBeLessThan(0.35)
  expect(own.z.at(-1)).toBe(7)
})

test('keeps the ordinary profile when a measured line has a sharp vertical bend', () => {
  const points = Array.from({ length: 11 }, (_, i) => mercator(-74 + i / 15000, 40))
  const profiles = readLidar(reading('d', points))
  // A 5% climb and descent both look plausible station by station.
  profiles.get('d')!.line.forEach((p, i) => { p[2] -= 0.28 * Math.abs(i - 5) })
  const ordinary = points.map(() => 5)
  const own = { ...context, chain: { ...way, ways: [1], points }, z: ordinary, pins: [], on: [] }
  pinLidar([own], ['d'], { profiles, members: new Map([[1, member]]) })
  expect(own.z).toEqual(ordinary)
})

test('a new overlap with a separate parallel deck cancels the reading', () => {
  const points = Array.from({ length: 16 }, (_, i) => mercator(-74 + i / 15000, 40))
  const profiles = readLidar(reading('d', points))
  const ordinary = points.map(() => 12)
  const own = { ...context, chain: { ...way, ways: [1], points }, z: ordinary, pins: [], on: [] }
  const under = { ...context, chain: { ...way, ways: [2], points }, z: points.map(() => 6), pins: [], on: [] }
  pinLidar([own, under], ['d', 'under'], { profiles, members: new Map([[1, member]]) })
  expect(own.z).toEqual(ordinary)
})

test('a covered way needs a verified lower line on that exact part of the chain', () => {
  const row = { ...JSON.parse(reading('d', way.points)), ways: [1, 2], lower: { ways: [2], open: 6, paired: 19 } }
  const profiles = readLidar(JSON.stringify(row))
  const members = new Map([[1, member], [2, { ...member, id: '2', covered: 'yes' }]])
  const own = { ...context, chain: { ...way, ways: row.ways }, z: [5, 5], pins: [], on: [] }
  pinLidar([own], ['d'], { profiles, members })
  expect(own.z).toEqual([7, 7])
  own.z = [5, 5]
  members.set(1, { ...member, covered: 'yes' })
  pinLidar([own], ['d'], { profiles, members })
  expect(own.z).toEqual([5, 5])
  row.lower.paired = 1
  expect(() => readLidar(JSON.stringify(row))).toThrow()
})

test('chooses the continuous measured level through a split tunnel, without pinning its roof', () => {
  const end = mercator(-73.998, 40)
  const middle = mercator(-73.9985, 40)
  const far = mercator(-73.997, 40)
  const first = { ...JSON.parse(reading('a', [a, b])), alternate: [13.2, 13.3] }
  const last = { ...JSON.parse(reading('b', [end, far])), ways: [2] }
  for (const p of last.line) p[2] = 14
  const profiles = readLidar([first, last].map(r => JSON.stringify(r)).join('\n'))
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const left = { ...context, chain: { ...way, ways: [1] }, z: [4, 4], pins: [], on: [] }
  const right = { ...context, chain: { ...way, ways: [2], points: [end, far] }, z: [8, 8], pins: [], on: [] }
  const tunnels = [{ a: b, b: middle, length: 43 }, { a: end, b: middle, length: 43 }]
  pinLidar([left, right], ['a', 'b'], { profiles, members, tunnels })
  expect(left.z).toEqual(first.alternate)
  expect(right.z).toEqual([14, 14])
  pinLidar([left, right], ['a', 'b'], { profiles, members, tunnels: [tunnels[0]] })
  expect(left.z).toEqual([7, 7])
})

test('two surveyed ways share their joint without losing either measured line', () => {
  const points = Array.from({ length: 31 }, (_, i) => mercator(-74 + i / 15000, 40))
  const left = points.slice(0, 16), right = points.slice(15)
  const row = { ...JSON.parse(reading('right', right)), ways: [2] }
  for (const p of row.line) p[2] = 7.36
  const profiles = readLidar(reading('left', left) + '\n' + JSON.stringify(row))
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const next = { ...context, chain: { ...way, ways: [2], points: right }, z: right.map(() => 5), pins: [], on: [] }
  const own = { ...context, chain: { ...way, ways: [1], points: left }, z: left.map(() => 5), pins: [], on: [{ deck: next, at: right[0] }] }
  pinLidar([own, next], ['left', 'right'], { profiles, members })
  expect(own.z.at(-1)).toBeCloseTo(next.z[0], 2)
  expect(own.z[0]).toBeCloseTo(7, 2)
  expect(next.z.at(-1)).toBeCloseTo(7.36, 2)
})

test('an entirely covered line loses its permission when its open witness disappears', () => {
  const row = { ...JSON.parse(reading('d', way.points)), lower: { ways: [1], open: 0, paired: 18, peer: 'open' } }
  const next = [b, mercator(-73.998, 40)]
  const open = { ...JSON.parse(reading('open', next)), ways: [2] }
  const members = new Map([[1, { ...member, covered: 'yes' }], [2, { ...member, id: '2' }]])
  const profiles = readLidar([row, open].map(r => JSON.stringify(r)).join('\n'))
  const own = { ...context, chain: { ...way, ways: [1] }, z: [4, 4], pins: [], on: [] }
  const peer = { ...context, chain: { ...way, ways: [2], points: next }, z: [4, 4], pins: [], on: [] }
  pinLidar([own], ['d'], { profiles, members })
  expect(own.z).toEqual([4, 4])
  pinLidar([own, peer], ['d', 'open'], { profiles, members })
  expect(own.z).toEqual([7, 7])
})

test('an unresolved crossing does not cancel a distant run of good measurements', () => {
  const points = Array.from({ length: 101 }, (_, i) => mercator(-74 + i / 15000, 40))
  const profiles = readLidar(reading('d', points))
  const own = { ...context, chain: { ...way, ways: [1], points }, z: points.map(() => 10), pins: [], on: [] }
  const cross = { ...context, chain: { ...way, ways: [2], points: [mercator(-73.997, 39.999), mercator(-73.997, 40.001)] }, z: [4, 4], pins: [], on: [] }
  pinLidar([own, cross], ['d', 'under'], { profiles, members: new Map([[1, member]]) })
  expect(own.z[0]).toBeCloseTo(7, 2)
  expect(own.z[45]).toBeCloseTo(10, 2)
  expect(own.z.at(-1)).toBeCloseTo(7, 2)
  expect(cross.z).toEqual([4, 4])
})

test('a measured railway grade that improves every existing grade warning is kept', () => {
  const points = Array.from({ length: 12 }, (_, i) => mercator(-74 + i / 15000, 40))
  const row = { ...JSON.parse(reading('track', points)), kind: 'rail' }
  for (const [i, p] of row.line.entries()) p[2] += 0.25 * i
  const profiles = readLidar(JSON.stringify(row))
  const track = { ...context, chain: { ...way, kind: 'rail' as const, ways: [1], points }, z: points.map((_, i) => 4 + i * 0.35), pins: [], on: [] }
  pinLidar([track], ['track'], { profiles, members: new Map([[1, member]]) })
  expect(track.z[0]).toBeCloseTo(7, 2)
  expect(track.z.at(-1)).toBeCloseTo(9.75, 2)
})

test('a long railway still reaches its survey after easing out of an ordinary abutment', () => {
  const points = Array.from({ length: 100 }, (_, i) => mercator(-74 + i / 15000, 40))
  const row = { ...JSON.parse(reading('rail', points)), kind: 'rail' }
  const profiles = readLidar(JSON.stringify(row))
  const next = { ...context, chain: { ...way, kind: 'rail' as const, ways: [2], points: [mercator(-74.001, 40), a] }, z: [3, 3], pins: [], on: [] }
  const own = { ...context, chain: { ...way, kind: 'rail' as const, ways: [1], points }, z: points.map(() => 3), pins: [], on: [{ deck: next, at: a }] }
  pinLidar([own, next], ['rail', 'next'], { profiles, members: new Map([[1, member]]) })
  expect(own.z[0]).toBeCloseTo(3, 2)
  expect(own.z.at(-1)).toBeCloseTo(7, 2)
  for (let i = 1; i < own.z.length; i++) expect(own.z[i] - own.z[i - 1]).toBeLessThan(0.23)
})

test('a second conflict far from a repaired joint keeps the measured road between them', () => {
  const points = Array.from({ length: 151 }, (_, i) => mercator(-74 + i / 15000, 40))
  const earlier = Array.from({ length: 60 }, (_, i) => mercator(-74 + (i - 59) / 15000, 40))
  const other = { ...JSON.parse(reading('earlier', earlier)), ways: [2] }
  for (const p of other.line) p[2] = 10
  const profiles = readLidar(reading('d', points) + '\n' + JSON.stringify(other))
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const prev = { ...context, chain: { ...way, ways: [2], points: earlier }, z: earlier.map(() => 10), pins: [], on: [] }
  const own = { ...context, chain: { ...way, ways: [1], points }, z: points.map(() => 10), pins: [], on: [{ deck: prev, at: a }] }
  const cross = { ...context, chain: { ...way, ways: [3], points: [mercator(-73.994, 39.999), mercator(-73.994, 40.001)] }, z: [4, 4], pins: [], on: [] }
  pinLidar([prev, own, cross], ['earlier', 'd', 'under'], { profiles, members })
  expect(own.z[0]).toBeCloseTo(10, 2)
  expect(own.z[45]).toBeCloseTo(7, 2)
  expect(own.z[90]).toBeCloseTo(10, 2)
  expect(own.z.at(-1)).toBeCloseTo(7, 2)
})

test('paths with one agreeing end still meet the raised landing at the other', () => {
  const points = Array.from({ length: 70 }, (_, i) => mercator(-74 + i / 15000, 40))
  const row = { ...JSON.parse(reading('path', points)), kind: 'path' }
  const path = { ...context, chain: { ...way, kind: 'path' as const, ways: [1], points },
    g: points.map(() => 2), z: points.map((_, i) => 5 + 2 * i / (points.length - 1)), pins: [], on: [] }
  pinLidar([path], ['path'], { profiles: readLidar(JSON.stringify(row)), members: new Map([[1, member]]) })
  expect(path.z[0]).toBeCloseTo(5, 2)
  expect(path.z[35]).toBeCloseTo(7, 2)
  expect(path.z.at(-1)).toBeCloseTo(7, 2)
})

test('one existing overlap cannot excuse two separate new overlaps', () => {
  const points = Array.from({ length: 101 }, (_, i) => mercator(-74 + i / 15000, 40))
  const row = JSON.parse(reading('d', points))
  for (const [i, p] of row.line.entries()) p[2] = 9 - 0.7 * Math.cos(i * Math.PI / 100) ** 2
  const own = { ...context, chain: { ...way, ways: [1], points }, z: points.map(() => 11.2), pins: [], on: [] }
  const under = { ...context, chain: { ...way, ways: [2], points }, z: points.map(() => 9), pins: [], on: [] }
  pinLidar([own, under], ['d', 'under'], { profiles: readLidar(JSON.stringify(row)), members: new Map([[1, member]]) })
  expect(own.z).toEqual(points.map(() => 11.2))
})


test('an entire elevated path above the terrain is not pulled down at both ends', () => {
  const points = Array.from({ length: 10 }, (_, i) => mercator(-74 + i / 15000, 40))
  const row = { ...JSON.parse(reading('path', points)), kind: 'path' }
  const path = { ...context, chain: { ...way, kind: 'path' as const, ways: [1], points },
    g: points.map(() => 2), z: points.map(() => 4), pins: [], on: [] }
  pinLidar([path], ['path'], { profiles: readLidar(JSON.stringify(row)), members: new Map([[1, member]]) })
  expect(path.z).toEqual(points.map(() => 7))
})

test('a deck with a height mapped in OSM keeps it, and its neighbour comes to it', () => {
  const points = Array.from({ length: 31 }, (_, i) => mercator(-74 + i / 15000, 40))
  const left = points.slice(0, 16), right = points.slice(15)
  const row = { ...JSON.parse(reading('right', right)), ways: [2] }
  const profiles = readLidar(reading('left', left) + '\n' + JSON.stringify(row))
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const mapped = { ...context, chain: { ...way, ways: [2], points: right }, z: right.map(() => 6.4), pins: [{}], on: [] }
  const own = { ...context, chain: { ...way, ways: [1], points: left }, z: left.map((_, i) => 5 + 1.4 * (i / 15) ** 2), pins: [], on: [{ deck: mapped, at: right[0] }] }
  pinLidar([own, mapped], ['left', 'right'], { profiles, members })
  expect(mapped.z).toEqual(right.map(() => 6.4))
  expect(own.z.at(-1)).toBeCloseTo(6.4, 2)
  expect(own.z[0]).toBeCloseTo(7, 2)
})

test('a lower roadway does not take the height of the roadway over it', () => {
  const points = Array.from({ length: 60 }, (_, i) => mercator(-74 + i / 15000, 40))
  const lower = { ...context, chain: { ...way, ways: [1], points }, z: points.map(() => 1), pins: [], on: [] }
  const upper = { ...context, chain: { ...way, ways: [2], layer: 2, points }, z: points.map(() => 8.5), pins: [], on: [] }
  const top = { ...JSON.parse(reading('upper', points)), ways: [2], layer: 2 }
  const profiles = readLidar(reading('lower', points) + '\n' + JSON.stringify(top))
  pinLidar([lower, upper], ['lower', 'upper'], { profiles, members: new Map([[1, member], [2, { ...member, id: '2' }]]) })
  expect(upper.z).toEqual(points.map(() => 7))
  expect(lower.z).toEqual(points.map(() => 1))
})

test('of two roadways side by side, one read a storey higher saw what stands over it', () => {
  const line = (north: number) => Array.from({ length: 30 }, (_, i) => mercator(-74 + i / 15000, 40 + north))
  const [near, far] = [line(0), line(0.0001)]
  const high = { ...JSON.parse(reading('far', far)), ways: [2] }
  for (const p of high.line) p[2] = 12.7
  const profiles = readLidar(reading('near', near) + '\n' + JSON.stringify(high))
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const own = { ...context, chain: { ...way, ways: [1], points: near }, z: near.map(() => 6.5), pins: [], on: [] }
  const twin = { ...context, chain: { ...way, ways: [2], points: far }, z: far.map(() => 6.5), pins: [], on: [] }
  pinLidar([own, twin], ['near', 'far'], { profiles, members })
  expect(own.z).toEqual(near.map(() => 7))
  expect(twin.z).toEqual(far.map(() => 6.5))
})

test('all decks that end at one node keep meeting there', () => {
  const line = (from: number, slope: number) => Array.from({ length: 31 }, (_, i) => mercator(-74 + (from + i) / 15000, 40 + slope * i))
  const [into, left, right] = [line(-30, 0), line(0, 0.00002), line(0, -0.00002)]
  into[30] = left[0] = right[0] = a
  const rows = [reading('into', into), JSON.stringify({ ...JSON.parse(reading('left', left)), ways: [2] }), JSON.stringify({ ...JSON.parse(reading('right', right)), ways: [3] })]
  const deck = (ways: number[], points: Point[]) => ({ ...context, chain: { ...way, ways, points }, z: points.map(() => 5), pins: [], on: [] as { deck: any; at: Point }[] })
  const build = (read: string[]) => {
    const decks = [deck([1], into), deck([2], left), deck([3], right)]
    decks[1].on = [{ deck: decks[2], at: a }]
    pinLidar(decks, ['into', 'left', 'right'], { profiles: readLidar(read.join('\n')), members: new Map([1, 2, 3].map(n => [n, { ...member, id: String(n) }])) })
    return decks.map(d => d.z)
  }
  const [stays, second, third] = build(rows.slice(1))
  expect(stays).toEqual(into.map(() => 5))
  expect(second[0]).toBeCloseTo(5, 2)
  expect(third[0]).toBeCloseTo(5, 2)
  expect(second.at(-1)).toBeCloseTo(7, 2)
  for (const z of build(rows)) expect(z).toEqual(z.map(() => 7))
})

test('two measured ramps that meet are eased together where their readings differ by less than a storey', () => {
  const points = Array.from({ length: 61 }, (_, i) => mercator(-74 + i / 15000, 40))
  const [left, right] = [points.slice(0, 31), points.slice(30)]
  const row = { ...JSON.parse(reading('right', right)), ways: [2] }
  for (const p of row.line) p[2] = 8.6
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const next = { ...context, chain: { ...way, ways: [2], points: right }, z: right.map(() => 5), pins: [], on: [] }
  const own = { ...context, chain: { ...way, ways: [1], points: left }, z: left.map(() => 5), pins: [], on: [{ deck: next, at: right[0] }] }
  pinLidar([own, next], ['left', 'right'], { profiles: readLidar(reading('left', left) + '\n' + JSON.stringify(row)), members })
  expect(own.z.at(-1)).toBeCloseTo(7.8, 2)
  expect(next.z[0]).toBeCloseTo(7.8, 2)
  expect(own.z[0]).toBeCloseTo(7, 2)
  expect(next.z.at(-1)).toBeCloseTo(8.6, 2)
})

test('two ramps that end along the middle of a road follow it, not each other', () => {
  const road = Array.from({ length: 61 }, (_, i) => mercator(-74 + (i - 30) / 15000, 40))
  const ramp = (slope: number) => Array.from({ length: 31 }, (_, i) => mercator(-74 + i / 15000, 40 + slope * i))
  const [left, right] = [ramp(0.00002), ramp(-0.00002)]
  const rows = [JSON.stringify({ ...JSON.parse(reading('left', left)), ways: [2] }), JSON.stringify({ ...JSON.parse(reading('right', right)), ways: [3] })]
  for (const [k, r] of rows.entries()) { const row = JSON.parse(r); for (const p of row.line) p[2] = 11; rows[k] = JSON.stringify(row) }
  const through = { ...context, chain: { ...way, ways: [1], points: road }, z: road.map(() => 5), pins: [], on: [] }
  const one = { ...context, chain: { ...way, ways: [2], points: left }, z: left.map(() => 5), pins: [], on: [] as any[] }
  const two = { ...context, chain: { ...way, ways: [3], points: right }, z: right.map(() => 5), pins: [], on: [{ deck: one, at: right[0] }] }
  one.on.push({ deck: two, at: left[0] })
  pinLidar([through, one, two], ['through', 'left', 'right'], { profiles: readLidar(rows.join('\n')), members: new Map([2, 3].map(n => [n, { ...member, id: String(n) }])) })
  expect(through.z).toEqual(road.map(() => 5))
  expect(one.z[0]).toBeCloseTo(5, 2)
  expect(two.z[0]).toBeCloseTo(5, 2)
  expect(one.z.at(-1)).toBeCloseTo(11, 2)
})

test('a measured ramp lies in the road it leaves for as long as it runs within it', () => {
  const road = Array.from({ length: 81 }, (_, i) => mercator(-74 + (i - 20) / 15000, 40))
  // Leaves by one metre in thirty: within the road for most of its first hundred metres.
  const ramp = Array.from({ length: 51 }, (_, i) => mercator(-74 + i / 15000, 40 + i * 0.0000018))
  const other = { ...JSON.parse(reading('ramp', ramp)), ways: [2] }
  for (const p of other.line) p[2] = 7.4
  const members = new Map([[1, member], [2, { ...member, id: '2' }]])
  const main = { ...context, chain: { ...way, ways: [1], points: road }, z: road.map(() => 5), pins: [], on: [] }
  const own = { ...context, chain: { ...way, ways: [2], points: ramp }, z: ramp.map(() => 5), pins: [], on: [{ deck: main, at: ramp[0] }] }
  pinLidar([main, own], ['road', 'ramp'], { profiles: readLidar(reading('road', road) + '\n' + JSON.stringify(other)), members })
  expect(main.z).toEqual(road.map(() => 7))
  for (const z of own.z.slice(0, 10)) expect(z).toBeCloseTo(7, 2)
  expect(own.z.at(-1)).toBeCloseTo(7.4, 2)
})

test('levels that end at one point of the map are joined each for itself', () => {
  const line = (from: number, slope: number) => Array.from({ length: 31 }, (_, i) => mercator(-74 + (from + i) / 15000, 40 + slope * i))
  const [below, into, out] = [line(-30, 0), line(-30, 0), line(0, 0.00002)]
  below[30] = into[30] = out[0] = a
  const rows = [reading('into', into), JSON.stringify({ ...JSON.parse(reading('out', out)), ways: [2] })].map(r => { const row = JSON.parse(r); for (const p of row.line) p[2] = row.id === 'into' ? 14 : 15.4; return JSON.stringify(row) })
  const deck = (ways: number[], points: Point[], z: number, layer = 1) => ({ ...context, chain: { ...way, ways, points, layer }, z: points.map(() => z), pins: [], on: [] })
  const decks = [deck([3], below, 4), deck([1], into, 12), deck([2], out, 12)]
  pinLidar(decks, ['below', 'into', 'out'], { profiles: readLidar(rows.join('\n')), members: new Map([1, 2].map(n => [n, { ...member, id: String(n) }])) })
  expect(decks[0].z).toEqual(below.map(() => 4))
  expect(decks[1].z.at(-1)).toBeCloseTo(decks[2].z[0], 2)
  expect(decks[1].z[0]).toBeCloseTo(14, 2)
  expect(decks[2].z.at(-1)).toBeCloseTo(15.4, 2)
})

test('a street under an elevated track does not take a height at or over it, though the track stands wrong itself', () => {
  const points = Array.from({ length: 40 }, (_, i) => mercator(-74 + i / 15000, 40))
  const row = JSON.parse(reading('street', points))
  for (const p of row.line) p[2] = 23.6
  const street = { ...context, chain: { ...way, ways: [1], points }, z: points.map(() => 8.4), pins: [], on: [] }
  const track = { ...context, chain: { ...way, kind: 'rail' as const, ways: [2], layer: 2, points }, z: points.map(() => 17), pins: [], on: [] }
  pinLidar([street, track], ['street', 'track'], { profiles: readLidar(JSON.stringify(row)), members: new Map([[1, member]]) })
  expect(street.z).toEqual(points.map(() => 8.4))
})

/** A deck and a reading of it at one height, for the crossings below. */
const flatDeck = (id: number, points: Point[], z: number, over: Record<string, unknown> = {}) =>
  ({ ...context, grounded: [false, false] as [boolean, boolean], chain: { ...way, ways: [id], points, ...over } as any, z: points.map(() => z), pins: [], on: [] as any[] })
const readAt = (id: number, points: Point[], z: number, over: Record<string, unknown> = {}) => {
  const row = { ...JSON.parse(reading(String(id), points)), ways: [id], ...over }
  for (const p of row.line) p[2] = z
  return JSON.stringify(row)
}
const members = new Map([1, 2, 3].map(n => [n, { ...member, id: String(n) }]))
const east = (n: number) => Array.from({ length: n }, (_, i) => mercator(-74 + i / 15000, 40))
const north = (n: number) => Array.from({ length: n }, (_, i) => mercator(-73.99, 39.99 + (i * 0.02) / (n - 1)))
const pin = (decks: any[], rows: string[], site = {}) => {
  pinLidar(decks, decks.map(d => String(d.chain.ways[0])), { profiles: readLidar(rows.join('\n')), members }, site)
  return decks.map(d => d.z)
}

test.each(['path', 'road', 'rail'] as const)('no reading takes a %s over what it passes under, or brings it too near', kind => {
  const [low, high] = [east(301), north(301)]
  for (const [read, stays] of [[12, false], [7.4, false], [4.6, true]] as const) {
    const [street, bridge] = pin([flatDeck(1, low, 4, { kind }), flatDeck(2, high, 10)], [readAt(1, low, read, { kind })])
    expect(bridge).toEqual(high.map(() => 10))
    // Held at the crossing, measured where it is well away from it.
    expect(street[150]).toBeCloseTo(stays ? read : 4, 1)
    expect(street[0]).toBeCloseTo(read, 1)
  }
})

test('two readings that swap or level a crossing are both held there', () => {
  const [low, high] = [east(301), north(301)]
  for (const [a, b] of [[10, 4], [7, 7]]) {
    const [street, bridge] = pin([flatDeck(1, low, 4), flatDeck(2, high, 10)], [readAt(1, low, a), readAt(2, high, b)])
    expect(bridge[150] - street[150]).toBeGreaterThan(5.8)
  }
})

test.each([3, 4])('a lower deck of %d samples does not rise onto the one over it', n => {
  const points = east(n)
  const [lower, upper] = pin([flatDeck(1, points, 4), flatDeck(2, points, 11, { layer: 2 })], [readAt(1, points, 11)])
  expect(lower).toEqual(points.map(() => 4))
  expect(upper).toEqual(points.map(() => 11))
})

test('a reading is not taken down onto a way on the ground', () => {
  const points = east(61)
  const site = { under: () => [{ at: 170, level: 2, kind: 'road' as const }] }
  const [deck] = pin([flatDeck(1, points, 9)], [readAt(1, points, 5)], site)
  expect(deck[30]).toBeCloseTo(9, 1)
  expect(deck[0]).toBeCloseTo(5, 1)
})

test('a reading that leaves a step at a landing keeps the old height there', () => {
  const points = east(61)
  const deck = () => ({ ...flatDeck(1, points, 3), grounded: [true, false] as [boolean, boolean] })
  const steps = (limit: number) => ({ steps: (s: any, _: 0 | 1, heights: (s: any) => number[]) => [Math.max(0, heights(s)[0] - limit)] })
  const [held] = pin([deck()], [readAt(1, points, 7)], steps(3.2))
  expect(held[0]).toBeCloseTo(3, 1)
  expect(held.at(-1)).toBeCloseTo(7, 1)
  expect(pin([deck()], [readAt(1, points, 7)], steps(6.8))[0]).toEqual(points.map(() => 7))
})

test('a road is as wide as its own side where a ramp ends beside it', () => {
  // Three metres on one side, twenty on the other: a ramp ending ten metres off ends on it on one side alone.
  const road = east(61)
  const ramp = Array.from({ length: 31 }, (_, i) => mercator(-73.998 + i / 15000, 40 - 0.00009 - i * 0.00001))
  for (const [edges, met] of [[[3, 20], false], [[20, 3], true]] as const) {
    const [, z] = pin([flatDeck(1, road, 5, { edges }), flatDeck(2, ramp, 5)], [readAt(2, ramp, 9)])
    expect(Math.abs(z[0] - 5) < 0.5).toBe(met)
  }
})

test('heights in OSM hold, on a node, a way or the bridge itself', async () => {
  const far = mercator(-73.99, 40)
  const long = { ...way, points: [a, far] }
  const [before] = await buildDecks({ ...base, ways: [long] }, ground)
  const row = JSON.parse(reading(before.id, before.points))
  for (const [i, p] of row.line.entries()) p[2] = before.heights[i] + 1.5 * Math.sin((Math.PI * i) / (row.line.length - 1))
  const lidar = { profiles: readLidar(JSON.stringify(row)), members: new Map([[1, member]]) }
  expect((await buildDecks({ ...base, ways: [long], lidar }, ground))[0].heights).not.toEqual(before.heights)
  const middle = before.points[before.points.length >> 1]
  const ring = [mercator(-74.0001, 39.9999), mercator(-73.9899, 39.9999), mercator(-73.9899, 40.0001), mercator(-74.0001, 40.0001), mercator(-74.0001, 39.9999)]
  const forms: Partial<DeckInput>[] = [
    { ways: [{ ...long, ele: 12 }] },
    { ways: [{ ...long, points: [a, middle, far], pins: [{ vertex: 1, height: 12 }] }] },
    { ways: [long], outlines: [{ id: 'way/9', rings: [ring], top: 12 } as any] },
  ]
  for (const form of forms) {
    const [plain] = await buildDecks({ ...base, ...form }, ground)
    const [read] = await buildDecks({ ...base, ...form, lidar }, ground)
    expect(plain.heights[plain.heights.length >> 1]).toBeGreaterThan(11)
    expect(read.heights).toEqual(plain.heights)
  }
})

test('a file cut off, changed, unsealed or short of its count is refused', () => {
  const whole = sealLidar([reading('a', way.points), reading('b', way.points)].join('\n'))
  expect(read(whole).size).toBe(2)
  const [seal, one, two] = whole.split('\n')
  for (const broken of ['', seal, [seal, one, ''].join('\n'), whole.slice(0, -40), whole.replace(',7]', ',8]'), [one, two].join('\n'), '{"decks":2}\n' + one])
    expect(() => read(broken)).toThrow()
  const short = sealLidar(one).replace('"decks":1', '"decks":720')
  expect(() => read(short)).toThrow('says 720 decks and holds 1')
})

test('one roadway of two side by side is not taken a storey away from the other alone', () => {
  const line = (north: number) => Array.from({ length: 61 }, (_, i) => mercator(-74 + i / 15000, 40 + north))
  const pair = () => [flatDeck(1, line(0), 13), flatDeck(2, line(0.0001), 13)]
  const [one, two] = [readAt(1, line(0), 3.4), readAt(2, line(0.0001), 3.4)]
  expect(pin(pair(), [one])).toEqual(pair().map(d => d.z))
  // Nor a roadway from its walkway, but from a track beside it.
  const beside = (kind: string) => pin([flatDeck(1, line(0), 13), flatDeck(2, line(0.0001), 13, { kind })], [one])[0][30]
  expect(['path', 'rail'].map(beside)).toEqual([13, 3.4])
  // Both read, they go down together; and a small correction of one alone stays.
  for (const z of pin(pair(), [one, two])) expect(z).toEqual(z.map(() => 3.4))
  expect(pin(pair(), [readAt(1, line(0), 12)])[0]).toEqual(line(0).map(() => 12))
  // Its reading refused at a crossing for most of its length, the other keeps the pair up.
  const under = { under: (s: any) => (s.chain.ways[0] === 2 ? [80, 170, 260].map(at => ({ at, level: 7, kind: 'road' as const })) : []) }
  const [left, right] = pin(pair(), [one, two], under)
  expect(Math.max(...left.map((z: number, i: number) => Math.abs(z - right[i])))).toBeLessThan(2.5)
  // Of a long roadway and a short one beside a part of it, each held elsewhere, neither goes alone.
  const [long, short] = [line(0), line(0.0001).slice(20, 45)]
  const held = { under: (s: any) => (s.chain.ways[0] === 2 ? [40, 100].map(at => ({ at, level: 7, kind: 'road' as const })) : []) }
  const [far, near] = pin([flatDeck(1, long, 13), flatDeck(2, short, 13)], [readAt(1, long, 3.4), readAt(2, short, 3.4)], held)
  expect(Math.max(...near.map((z: number, i: number) => Math.abs(z - far[i + 20])))).toBeLessThan(2.5)
})
