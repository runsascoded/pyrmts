// `listShardsForPlan` lists the rows `planQueryFromInventory` can consult,
// and plans from them must equal plans from the whole inventory
// (`specs/bounded-list-shards.md`).

import { describe, expect, test } from 'vitest'
import { addSpan, floorToSpan, parseDuration } from './axis.js'
import {
  listShardsForPlan,
  planQueryFromIndex,
  planQueryFromInventory,
  type ListShardsForPlanOptions,
  type PlanQueryInput,
  type QueryPlan,
} from './planner.js'
import { encodeWatermarkKey, matchesListShardsFilter, type ListShardsFilter, type RecordedShard, type ShardIndex } from './shard-index.js'
import type { Duration, Pyramid, Shard, Storage, Tier } from './types.js'

const MIN = 60_000
const HOUR = 60 * MIN
const DAY = 24 * HOUR

const mockStorage: Storage = {
  head: async () => null,
  getRange: async () => new Uint8Array(),
  get: async () => null,
  put: async () => {},
  list: async function* () {},
}

function pyramidOf(tiers: Tier[]): Pyramid {
  return {
    storage: mockStorage,
    keyTemplate: '{tier}/{shard}/{period}.parquet',
    axis: 'time',
    binCol: 'ts',
    dims: [],
    metrics: [{ name: 'n', monoid: 'sum' }],
    tiers,
  }
}

interface ListCall {
  // Sequential round the call was issued in: calls issued before any
  // earlier call settled share one.
  round: number
  tier: string | null
  from: string | null
  to: string | null
  maxPeriodDays: number | null
}

// A `ShardIndex` over an array, recording each `listShards` call. `scanned`
// models D1's rows read: the index range a call's WHERE clause can seek
// (`(pyramid, tier, period_end)` when the tier is pinned, else
// `(pyramid, period_end)`), before residual filters.
function arrayIndex(rows: RecordedShard[]): {
  index: ShardIndex
  calls: ListCall[]
  totals: () => { returned: number; scanned: number }
} {
  const calls: ListCall[] = []
  let returned = 0
  let scanned = 0
  let settled = 0
  const rounds: number[] = []
  const index: ShardIndex = {
    getWatermarks: async () => new Map(),
    recordShard: async () => { throw new Error('arrayIndex is read-only') },
    listShards: async (_name: string, filter?: ListShardsFilter) => {
      if (rounds[rounds.length - 1] !== settled) rounds.push(settled)
      calls.push({
        round: rounds.length,
        tier: filter?.tier ?? null,
        from: filter?.range?.from.toISOString() ?? null,
        to: filter?.range?.to.toISOString() ?? null,
        maxPeriodDays: filter?.maxPeriodMs === undefined ? null : filter.maxPeriodMs / DAY,
      })
      await Promise.resolve()
      settled++
      const out = rows.filter(r => matchesListShardsFilter(
        { tier: r.tier, periodStart: r.periodStart.getTime(), periodEnd: r.periodEnd.getTime() },
        filter,
      ))
      returned += out.length
      scanned += rows.filter(r => {
        if (filter?.tier !== undefined && r.tier !== filter.tier) return false
        const range = filter?.range
        if (range === undefined) return true
        const end = r.periodEnd.getTime()
        if (end <= range.from.getTime()) return false
        return filter?.maxPeriodMs === undefined || end < range.to.getTime() + filter.maxPeriodMs
      }).length
      return out
    },
  }
  return { index, calls, totals: () => ({ returned, scanned }) }
}

type Outcome = { plan: QueryPlan } | { error: string }

function outcome(f: () => QueryPlan): Outcome {
  try {
    return { plan: f() }
  } catch (err) {
    return { error: (err as Error).message }
  }
}

async function listedOutcome(
  pyramid: Pyramid,
  input: PlanQueryInput,
  rows: RecordedShard[],
  opts: ListShardsForPlanOptions,
): Promise<Outcome> {
  try {
    return { plan: await planQueryFromIndex(pyramid, input, arrayIndex(rows).index, 'p', opts) }
  } catch (err) {
    return { error: (err as Error).message }
  }
}

// Every tile of every rung, from the tile containing `genesis` through each
// tier's coverage end: ctbk's `avail-v6` with GC off. A tier's coverage
// ends at its finer neighbor's end, floored to its own smallest rung, so
// coarser tiers lag and the finer ones fill the tail.
function everyRungKept(tiers: Tier[], genesis: number, now: number): RecordedShard[] {
  const rows: RecordedShard[] = []
  let end = now
  for (const tier of tiers) {
    end = floorMs(end, tier.shards[0]!)
    for (const shardDur of tier.shards) {
      const span = parseDuration(shardDur)
      for (let s = floorMs(genesis, shardDur); ; ) {
        const e = addSpan(new Date(s), span).getTime()
        if (e > end) break
        rows.push(row(tier.name, shardDur, s, e))
        s = e
      }
    }
  }
  return rows
}

function floorMs(t: number, shard: Shard): number {
  return floorToSpan(new Date(t), parseDuration(shard)).getTime()
}

function row(tier: string, shardDur: Shard, start: number, end: number): RecordedShard {
  return {
    tier,
    shardDur,
    periodStart: new Date(start),
    periodEnd: new Date(end),
    key: `${tier}/${shardDur}/${new Date(start).toISOString()}.parquet`,
  }
}

function watermarksOf(rows: RecordedShard[]): Record<string, Date> {
  const out: Record<string, Date> = {}
  for (const r of rows) {
    const k = encodeWatermarkKey(r.tier, r.shardDur)
    if (out[k] === undefined || out[k]! < r.periodEnd) out[k] = r.periodEnd
  }
  return out
}

// ctbk `gbfs/api/src/avail_geo.ts`, `avail-v6`.
const AVAIL_V6 = pyramidOf([
  { name: '1m',  bin: '1min',  shards: ['5min', '10min', '30min', '1h', '3h', '6h', '12h', '1d', '2d'] },
  { name: '2m',  bin: '2min',  shards: ['10min', '30min', '1h', '3h', '6h', '12h', '1d', '2d', '4d'] },
  { name: '3m',  bin: '3min',  shards: ['15min', '30min', '1h', '3h', '6h', '12h', '1d', '2d', '4d', '8d'] },
  { name: '5m',  bin: '5min',  shards: ['15min', '30min', '1h', '3h', '6h', '12h', '1d', '2d', '4d', '8d'] },
  { name: '10m', bin: '10min', shards: ['30min', '1h', '3h', '6h', '12h', '1d', '2d', '4d', '8d', '16d'] },
  { name: '15m', bin: '15min', shards: ['1h', '3h', '6h', '12h', '1d', '2d', '4d', '8d', '16d', '32d'] },
  { name: '30m', bin: '30min', shards: ['2h', '6h', '12h', '1d', '2d', '4d', '8d', '16d', '32d', '64d'] },
  { name: '1h',  bin: '1h',    shards: ['3h', '6h', '12h', '1d', '2d', '4d', '8d', '16d', '32d', '64d', '128d'] },
  { name: '2h',  bin: '2h',    shards: ['6h', '12h', '1d', '2d', '4d', '8d', '16d', '32d', '64d', '128d', '256d'] },
  { name: '3h',  bin: '3h',    shards: ['12h', '1d', '2d', '4d', '8d', '16d', '32d', '64d', '128d', '256d', '512d'] },
  { name: '6h',  bin: '6h',    shards: ['1d', '2d', '4d', '8d', '16d', '32d', '64d', '128d', '256d', '512d', '1024d'] },
  { name: '12h', bin: '12h',   shards: ['2d', '4d', '8d', '16d', '32d', '64d', '128d', '256d', '512d', '1024d', '2048d'] },
  { name: '1d',  bin: '1d',    shards: ['4d', '8d', '16d', '32d', '64d', '128d', '256d', '512d', '1024d', '2048d'] },
  { name: '3d',  bin: '3d',    shards: ['12d', '24d', '48d', '96d', '192d', '384d', '768d', '1536d', '3072d'] },
  { name: '7d',  bin: '7d',    shards: ['28d', '56d', '112d', '224d', '448d', '896d', '1792d', '3584d', '7168d'] },
])

describe('listShardsForPlan: ctbk avail-v6, every rung kept', () => {
  // Genesis 40 days before a 512d boundary, "now" 20 days after it: the
  // `1d@512d` tile ending at that boundary starts well before a 1-year
  // window does, so the window's start is served by a pre-genesis tile.
  const boundary = 40 * 512 * DAY  // 2026-01-27
  const genesis = boundary - 40 * DAY
  const now = boundary + 20 * DAY + 13 * HOUR + 37 * MIN
  const rows = everyRungKept(AVAIL_V6.tiers, genesis, now)
  const input: PlanQueryInput = {
    range: { from: new Date(now - 365 * DAY), to: new Date(now) },
    binBudget: 400,
    watermarks: watermarksOf(rows),
  }

  const plan = planQueryFromInventory(AVAIL_V6, input, rows)

  test('the inventory and the plan', () => {
    expect(rows.length).toBe(78_639)
    expect(plan.outputTier?.name).toBe('1d')
    expect(plan.segments.map(s => [s.shardTier.name, s.shardDur, s.from.toISOString(), s.to.toISOString()])).toEqual([
      ['1d', '2048d', '2025-02-16T13:37:00.000Z', '2026-01-27T00:00:00.000Z'],
      ['1d', '16d', '2026-01-27T00:00:00.000Z', '2026-02-12T00:00:00.000Z'],
      ['1d', '4d', '2026-02-12T00:00:00.000Z', '2026-02-16T00:00:00.000Z'],
      ['3h', '12h', '2026-02-16T00:00:00.000Z', '2026-02-16T12:00:00.000Z'],
      ['15m', '1h', '2026-02-16T12:00:00.000Z', '2026-02-16T13:00:00.000Z'],
      ['10m', '30min', '2026-02-16T13:00:00.000Z', '2026-02-16T13:30:00.000Z'],
      ['1m', '5min', '2026-02-16T13:30:00.000Z', '2026-02-16T13:35:00.000Z'],
    ])
  })

  test('the old windowed listing reads every row', async () => {
    const { index, totals } = arrayIndex(rows)
    await index.listShards('p', { range: input.range })
    expect(totals()).toEqual({ returned: rows.length, scanned: rows.length })
  })

  test('one tier per round: each tier listed over the gaps the coarser ones leave', async () => {
    const { index, calls, totals } = arrayIndex(rows)
    const listed = await listShardsForPlan(index, 'p', AVAIL_V6, input)
    expect(planQueryFromInventory(AVAIL_V6, input, listed)).toEqual(plan)
    const day = '2026-02-16T'
    expect(calls.map(c => [c.round, c.tier, c.from, c.to, c.maxPeriodDays])).toEqual([
      [1, '1d', '2025-02-16T13:37:00.000Z', `${day}13:37:00.000Z`, 2048],
      [2, '12h', `${day}00:00:00.000Z`, `${day}13:37:00.000Z`, 2048],
      [3, '6h', `${day}00:00:00.000Z`, `${day}13:37:00.000Z`, 1024],
      [4, '3h', `${day}00:00:00.000Z`, `${day}13:37:00.000Z`, 512],
      [5, '2h', `${day}12:00:00.000Z`, `${day}13:37:00.000Z`, 256],
      [6, '1h', `${day}12:00:00.000Z`, `${day}13:37:00.000Z`, 128],
      [7, '30m', `${day}12:00:00.000Z`, `${day}13:37:00.000Z`, 64],
      [8, '15m', `${day}12:00:00.000Z`, `${day}13:37:00.000Z`, 32],
      [9, '10m', `${day}13:00:00.000Z`, `${day}13:37:00.000Z`, 16],
      [10, '5m', `${day}13:30:00.000Z`, `${day}13:37:00.000Z`, 8],
      [11, '3m', `${day}13:30:00.000Z`, `${day}13:37:00.000Z`, 8],
      [12, '2m', `${day}13:30:00.000Z`, `${day}13:37:00.000Z`, 4],
      [13, '1m', `${day}13:30:00.000Z`, `${day}13:37:00.000Z`, 2],
    ])
    expect(totals()).toEqual({ returned: 38, scanned: 38 })
  })

  test('every finer tier in one round: two round trips, more rows', async () => {
    const { index, calls, totals } = arrayIndex(rows)
    const listed = await listShardsForPlan(index, 'p', AVAIL_V6, input, { tiersPerRound: 12 })
    expect(planQueryFromInventory(AVAIL_V6, input, listed)).toEqual(plan)
    expect(calls.map(c => [c.round, c.tier, c.from, c.to])).toEqual([
      [1, '1d', '2025-02-16T13:37:00.000Z', '2026-02-16T13:37:00.000Z'],
      ...['12h', '6h', '3h', '2h', '1h', '30m', '15m', '10m', '5m', '3m', '2m', '1m'].map(tier =>
        [2, tier, '2026-02-16T00:00:00.000Z', '2026-02-16T13:37:00.000Z']),
    ])
    expect(totals()).toEqual({ returned: 742, scanned: 742 })
  })
})

// Deterministic PRNG (mulberry32), so failures reproduce from the seed.
function rng(seed: number): () => number {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6D2B79F5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const LADDERS: Tier[][] = [
  [
    { name: '15m', bin: '15min', shards: ['1h', '3h', '1d'] },
    { name: '1h', bin: '1h', shards: ['1d', '4d'] },
    { name: '6h', bin: '6h', shards: ['1d', '4d', '16d'] },
    { name: '1d', bin: '1d', shards: ['4d', '16d', '64d'] },
  ],
  [
    { name: 'raw', bin: '1h', shards: ['1d', '1mo'] },
    { name: 'd1', bin: '1d', shards: ['1mo', '1y'] },
    { name: 'mo1', bin: '1mo', shards: ['1y'] },
  ],
]

// Stale rungs: rows whose `shardDur` the ladder no longer lists, recorded
// (so their watermark key exists) before a ladder change.
const RETIRED: Record<string, Shard> = { '15m': '2d', '1h': '2d', '6h': '8d', '1d': '32d', raw: '7d', d1: '1mo' }

function randomCase(r: () => number, ladder: Tier[]): { pyramid: Pyramid; input: PlanQueryInput; rows: RecordedShard[] } {
  const pick = <T>(xs: readonly T[]): T => xs[Math.floor(r() * xs.length)]!
  const origin = Date.UTC(2026, 0, 1)
  const span = 40 * DAY
  const rows: RecordedShard[] = []
  const watermarks: Record<string, Date> = {}
  const earliestPerShard: Record<string, Date> = {}
  for (const tier of ladder) {
    const shards: Shard[] = [...tier.shards]
    const retired = RETIRED[tier.name]
    if (retired !== undefined && !tier.shards.includes(retired) && r() < 0.3) shards.push(retired)
    for (const shardDur of shards) {
      const p = parseDuration(shardDur)
      const lo = origin + Math.floor(r() * span)
      const hi = lo + Math.floor(r() * span)
      const keep = 0.4 + 0.6 * r()
      for (let s = floorMs(lo, shardDur); s < hi; ) {
        const e = addSpan(new Date(s), p).getTime()
        if (r() < keep) rows.push(row(tier.name, shardDur, s, e))
        s = e
      }
      watermarks[encodeWatermarkKey(tier.name, shardDur)] = new Date(hi)
      if (r() < 0.15) earliestPerShard[encodeWatermarkKey(tier.name, shardDur)] = new Date(lo + Math.floor(r() * span / 2))
    }
  }
  const from = origin - 20 * DAY + Math.floor(r() * (span + 40 * DAY))
  const to = from + Math.floor(r() * pick([2 * DAY, 20 * DAY, 80 * DAY])) + HOUR
  const input: PlanQueryInput = {
    range: { from: new Date(from), to: new Date(to) },
    binBudget: pick([24, 100, 400, 2000]),
    watermarks,
    earliestPerShard,
  }
  if (r() < 0.2) input.earliestWatermarks = { [ladder[0]!.name]: new Date(origin + Math.floor(r() * span)) }
  if (r() < 0.2) input.smoothing = pick<Duration>(['3h', '1d', '4d'])
  if (r() < 0.1) input.smoothMode = 'trailing'
  if (r() < 0.3) input.targetBin = pick<Duration>(['1h', '6h', '1d', '2d', '1mo'])
  return { pyramid: pyramidOf(ladder), input, rows }
}

const TALLIES = [
  { segments: 224, empty: 151, error: 25 },
  { segments: 221, empty: 154, error: 25 },
]

describe('listShardsForPlan: plans equal those from the whole inventory', () => {
  for (const [li, ladder] of LADDERS.entries()) {
    test(`ladder ${li}: 400 random inventories and queries`, async () => {
      const r = rng(1000 + li)
      const tally = { segments: 0, empty: 0, error: 0 }
      for (let i = 0; i < 400; i++) {
        const { pyramid, input, rows } = randomCase(r, ladder)
        const tiersPerRound = 1 + Math.floor(r() * ladder.length)
        const full = outcome(() => planQueryFromInventory(pyramid, input, rows))
        const listed = await listedOutcome(pyramid, input, rows, { tiersPerRound })
        expect({ case: i, ...listed }).toEqual({ case: i, ...full })
        tally['error' in full ? 'error' : full.plan.segments.length === 0 ? 'empty' : 'segments']++
      }
      // Most cases plan real segments, so the equality above isn't vacuous.
      expect(tally).toEqual(TALLIES[li])
    })
  }
})
