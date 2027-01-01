# Cut a Worker read's CPU and round trips

## Context

ctbk's api worker serves `/api/rides` station charts through `planGeoQueryFromInventory` + `D1RowGroupIndex` + `fetchShardData` (index hits). An uncached whole-history station request (2013-06 → 2027-02, `binBudget` ~200, one `c:` cell, 14 single-key segments) measured on 2027-01-01:

- Cloudflare tail, six requests: **CPU 202–333 ms**, wall 514–721 ms; client first byte 650–880 ms.
- Per-request I/O (ctbk's `Server-Timing`): D1 15 calls (1 `listShards` + 14 segment lookups, 13–25 ms of SQL in total) with 100–200 ms of wait; R2 28–30 range reads (~1 MB) with 115–270 ms of wait. On a fresh isolate, add up to 13 schema loads (38 `pyramid_rg_schemas` reads across those six requests).
- Each Worker invocation gets **six simultaneous connections, shared by D1 and R2 calls**; a seventh call waits until one of the six gets its response headers ([limits](https://developers.cloudflare.com/workers/platform/limits/), [D1 FAQ](https://developers.cloudflare.com/d1/reference/faq/), [2026-04 changelog](https://developers.cloudflare.com/changelog/post/2026-04-09-relaxed-connection-limiting/)). So ~45 calls run in ~8 waves: the wait is round trips, not SQL or bytes.
- Node CPU profile of the same request path (ctbk `serveRides` in Node, R2 over HTTP, D1 over REST): JS self time ≈ `binsInRange` + `addSpan` 28%, hyparquet decode 30%, GC 20% (much of it `Date`s from `binsInRange`), `normalizeRow`/`readRows` 13%, planner 3%.

## Requirements

### 1. O(1) `binsInRange` / `bins_in_range`

`pickTier` tries tiers finest-first and counts each tier's bins over the whole range by stepping `addSpan` one bin at a time: for ctbk's rides tiers over 2013–2027 that is 197,464 steps and as many `Date` allocations, ~16 ms per tier walk in warm Node (~25 ms without JIT), once per plan. Count in closed form instead (`js/packages/pyrmts/src/axis.ts`, twin `python/pyrmts/src/pyrmts/axis.py`):

```ts
export function binsInRange(from: Date, to: Date, bin: string): number {
  if (to <= from) return 0
  const span = parseDuration(bin)
  const start = floorToSpan(from, span)
  if (span.unit in MS) return Math.ceil((to.getTime() - start.getTime()) / (span.count * MS[span.unit]))
  // Calendar bins: month indices (year-0 anchored, as in `floorToSpan`).
  const width = span.unit === 'y' ? 12 * span.count : span.count
  const monthIdx = (t: Date) => 12 * t.getUTCFullYear() + t.getUTCMonth()
  const toM = monthIdx(to)
  const last = to.getTime() > Date.UTC(to.getUTCFullYear(), to.getUTCMonth()) ? toM : toM - 1  // last month starting before `to`
  return Math.floor((last - monthIdx(start)) / width) + 1
}
```

(`MS` = the fixed-unit ms table `floorToSpan` already uses; adjust to its real name.) Checked in ctbk against the current loop: 68,180 random cases (random / day-aligned / month-aligned bounds, ranges from minutes to ~13 years, bins `1min 15min 1h 3h 6h 12h 1d 3d 7d 14d 1mo 2mo 3mo 5mo 6mo 1y 2y 4y`), 0 mismatches; the rides tier walk drops from ~16 ms to ~2 µs. In ctbk's Node harness, swapping only this function cut request CPU from ~145 to ~109 ms (warm) and ~380 to ~315 ms (first request in a fresh process).

- Keep the stepping loop as a test oracle and property-test the closed form against it (both languages), including bins that don't divide a year (`5mo`) and `to` exactly on a bin or month boundary.
- Check other callers of `addSpan` loops on the plan path (`shardPeriodsCovering` is per shard, so small; `visibleBins` at planner line ~714 of dist also counts bins) and convert any that step per bin.

### 2. Load each schema once per isolate, even under concurrency

`D1RowGroupIndex.loadSchemas` checks `SCHEMAS` and then queries, so a request's concurrent segment lookups on a fresh isolate all miss and each issue the same `SELECT fp, schema …` (up to 13 extra D1 calls per request, two more waves). Keep in-flight loads in a `Map<fp, Promise>` and have later callers await the pending load. Drop failed loads from the map, so they don't get cached.

### 3. Look up many segments in one round trip

Add `D1RowGroupIndex.lookupMany(requests: { keys: string[]; query: RowGroupQuery }[]): Promise<Map<string, IndexedFile>[]>`, which runs every request's lookup statement in one `db.batch` (one connection, one round trip) and then loads any missing schemas once. ctbk will call it once per request instead of one `lookup` per segment (14 concurrent calls → 1). Same results as calling `lookup` per request; test that.

### 4. One range read per row-group run on index hits

On a hit, `selectRowGroupRuns` coalesces adjacent candidate row groups into runs, but hyparquet still reads each row group's column chunks separately, so a two-row-group run costs two R2 reads. The index row already carries each row group's chunk byte offsets, so read the run's whole byte span in one `getRange` (with `If-Match`, as now) and serve hyparquet's `slice`s from that buffer. Bound the merged span (e.g. skip merging across a gap larger than some bytes option) so a sparse run doesn't over-read. Expected: ~28 R2 reads → ~14 for the request above.

## Acceptance

- 1 and 2: released in a dist, with tests as above.
- 3 and 4: API + tests; ctbk adopts them (its `gbfs/api/src/rg_index.ts` `fetchSegmentIndexed`) and re-measures with `ctbk gbfs perf` / `Server-Timing` (D1 and R2 call counts and waits) and Cloudflare tail CPU.
- Tell the ctbk session the dist sha when each part lands.

## Status

- **1** (`binsInRange` / `bins_in_range` closed form): done. Both languages keep the stepping loop as a test oracle: JS checks 20,000 seeded cases, Python 4,000, plus explicit boundary cases. Catches mutations of the month-start and ceil/floor boundaries. The tier walk for 1h/1d/1mo over 2013-06 → 2027-02 (124,989 bins) went from 11 ms to 0.35 µs in Node. The planner's other `addSpan` loops (`binIntervals`, the per-bin planners) emit one entry per output bin, bounded by `checkBins`, which is now O(1) too.
- **2**, **3**: in progress.
- **4**: dropped. With the pinned hyparquet (runsascoded#0fc2270), one `parquetReadObjects` call plans its row groups together and merges their ranges (up to 2 MB per fetch), and a D1 hit's synthetic footer holds only the candidate row groups, so a hit is one read per key. ctbk's trace confirmed it: 14 hits, one ranged `get` each; the "28–30" was its timing wrapper counting each body read as a second call.
