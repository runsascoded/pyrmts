# `pyrmts`

> Multi-scale timeseries pyramids — planner, types, stitcher, frontend hook.

`pyrmts` pre-computes (shard × bin)-tier aggregates of time-series data once,
then serves any range × bin-budget query in O(log) bins from edge. Storage
is parquet (R2 / S3) or D1; the row-level `StorageBackend` abstraction lets
consumers swap byte-store + table-store interchangeably without changing the
planner or stitcher.

Spatial extension: see [`pyrmts-geo`](../pyrmts-geo).
CFW serving helpers: see [`pyrmts-cfw`](../pyrmts-cfw).

## Quick usage

```ts
import {
  parquetBackend,
  planQuery,
  stitch,
  type Pyramid,
} from 'pyrmts'
import { r2Storage } from 'pyrmts-cfw'
```

### Declaring a pyramid

```ts
const awair: Pyramid = {
  storage: parquetBackend(r2Storage(env.PYRAMID_BUCKET), 'awair-{device_id}/{tier}/{period}.parquet'),
  keyTemplate: 'awair-{device_id}/{tier}/{period}.parquet',
  axis: 'time',
  binCol: 'ts',
  dims: [{ name: 'device_id', type: 'int' }],
  metrics: [
    { name: 'temp',  monoid: 'sum' },
    { name: 'co2',   monoid: 'sum' },
    { name: 'pm25',  monoid: 'sum' },
  ],
  tiers: [
    { name: 'raw', bin: '1min', shards: ['1mo'] },   // finest first
    { name: 'h1',  bin: '1h',   shards: ['1mo'] },
    { name: 'd1',  bin: '1d',   shards: ['1y']  },
    { name: 'mo1', bin: '1mo',  shards: ['1y']  },
  ],
}
```

### Bin-budget query

```ts
const plan = planQuery(awair, {
  range: { from: new Date('2026-05-01'), to: new Date('2026-06-01') },
  binBudget: 256,
  filter: { device_id: 17617 },
})
// → planner picks the finest tier whose `binsInRange ≤ binBudget`,
//   emits one segment per tier (walking down from the chosen tier to raw,
//   covering each tier's pre-watermark range)
const rows = await Promise.all(plan.segments.map(s => awair.storage.fetchSegment(s)))
const records = stitch({ pyramid: awair, plan, shardRows: rows })
```

### Caller-specified bin width (ragged decomposition)

When the caller wants an exact output bin width that doesn't match any
stored tier (e.g. `/5min` against a `{1min, 1h, ...}` pyramid), pass
`targetBin`:

```ts
const plan = planQuery(awair, {
  range: { from: new Date('2026-05-01'), to: new Date('2026-05-02') },
  binBudget: 1024,
  targetBin: '5min',                  // not in tiers — DP packs each /5min from finer atoms
  filter: { device_id: 17617 },
})
```

Each output bin is packed with a minimum-item set of finer-tier atoms via
DP (shortest-path on tier-bin-aligned positions, strict-equality alignment);
adjacent same-tier atoms coalesce into segments. See
[`specs/done/multi-tier-bin-packing.md`](../../../specs/done/multi-tier-bin-packing.md)
for the design + 8 deviations from the originally-proposed spec.

Throws if `targetBin` is calendar-variable (`mo`/`y`) or if no integer
linear combination of fixed-width tier bins equals `targetBin`.

### Multi-shard-size ladders for fresh-data tails

For pyramids needing interactive "Latest · N" UX, declare a per-tier
**shard-duration ladder** — every entry is a real shard size, smallest to
largest. The compactor writes at `shards[0]` (e.g. 10-min cadence) and
promotes up the ladder at each boundary (10min → 30min → 1h → … → 15d).
At any moment, the timeline is tiled by shards of varying sizes:
smaller-near-present, larger-further-back (subject to retention).

```ts
const avail: Pyramid = {
  storage: parquetBackend(r2Storage(env.BUCKET), 'avail/{tier}/{shard}/{period}.parquet'),
  keyTemplate: 'avail/{tier}/{shard}/{period}.parquet',
  axis: 'time',
  binCol: 'ts',
  dims: [{ name: 'station_id', type: 'int' }],
  metrics: [{ name: 'n_bikes', monoid: 'sum' }],
  tiers: [
    { name: '15m', bin: '15min', shards: ['10min', '30min', '1h', '3h', '12h', '1d', '3d', '15d'] },
    { name: '1h',  bin: '1h',    shards: ['1h', '3h', '12h', '1d', '3d', '1mo'] },
  ],
}
```

Pass watermarks keyed by `${tier}@${shardDur}` to `planQuery`. The planner
walks the output tier's ladder LARGEST-first at each cursor position;
where the largest isn't sealed for the containing period, it falls to the
next smaller; if no shard at the output tier covers, it falls to the next
finer tier (`reaggregate: true`). Adjacent same-`(tier, shardDur)`
segments coalesce post-walk:

```ts
const plan = planQuery(avail, {
  range: { from, to },
  binBudget: 256,
  watermarks: {
    '15m@15d':  last15mShard15dEnd,
    '15m@1d':   last15mShard1dEnd,
    '15m@1h':   last15mShard1hEnd,
    '15m@10min': last15mShard10minEnd,
  },
})
// → segments: [
//     { tier: '15m', shardDur: '15d', ... },   // largest shard for backfilled history
//     { tier: '15m', shardDur: '1d',  ... },   // falls to /1d where /15d not sealed
//     { tier: '15m', shardDur: '1h',  ... },   // ... and to /1h closer to present
//     { tier: '15m', shardDur: '10min', ... }, // smallest for live tail
//   ]
```

Use a `ShardIndex` impl to source watermarks at query time:

```ts
import { CachedShardIndex } from 'pyrmts'
import { D1ShardIndex } from 'pyrmts-cfw'

const shardIndex = new CachedShardIndex(new D1ShardIndex(env.DB), { ttlMs: 60_000 })
const watermarks = Object.fromEntries(await shardIndex.getWatermarks('avail'))
const plan = planQuery(avail, { range, binBudget, watermarks })
```

`D1ShardIndex` is the recommended impl for CFW consumers (concurrent writers,
atomic upserts). `ManifestShardIndex` (JSON blob over any `Storage`) is a
fallback for single-writer / non-CF deploys. See
[`specs/done/unified-shard-ladder.md`](../../../specs/done/unified-shard-ladder.md) for
the design (cursor-aware-largest-first planner walk; per-tier shard
ladders; promotion-aware watermark propagation).

### Server-side rolling-window smoothing

```ts
const plan = planQuery(awair, {
  range: { from, to },
  binBudget: 256,
  smoothing: '4h',                    // or { auto: true, multiplier: 50 }
  smoothMode: 'centered',             // or 'trailing'
})
```

Plan extends the query window outward by the smoothing buffer so the rolling
pass has full context at the visible edges; the stitcher trims back to
`visibleRange` after smoothing. See
[`specs/done/server-side-smoothing.md`](../../../specs/done/server-side-smoothing.md).

### CFW serve handler

```ts
import { serveQuery } from 'pyrmts-cfw'

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    return serveQuery({ pyramid: awair, request: req })
  },
}
```

The handler parses `?from=&to=&bin_budget=&smooth=&smooth_mode=&<filter>=…`,
runs the planner + fetch + stitcher, returns
`{ records, plan: { outputTier?, outputBin, segments, smoothing, … } }`.

### Row-group index (skip footer reads)

Each parquet read otherwise pays a `head`, a footer range read and a footer
decode per shard. A `RowGroupIndex` keeps one row per row group (span, byte
offsets, min/max stats) outside the shards; a hit reads only the row groups
the request could match, with `If-Match` on the etag recorded at fill time.
Misses, rewritten shards and any index failure fall back to the footer path,
which refills the index.

```ts
import { parquetBackend } from 'pyrmts'
import { D1RowGroupIndex, r2Storage, serveQuery } from 'pyrmts-cfw'

const rowGroupIndex = new D1RowGroupIndex(env.DB, {
  statsCols: ['ts', 'station_id'],                     // default: every column
  shouldFill: (key, md) => md.row_groups.length >= 4,  // e.g. skip churned tip shards
})
const pyramid = { ...avail, storage: parquetBackend(r2Storage(env.BUCKET), undefined, { rowGroupIndex }) }
return serveQuery({ pyramid, request: req, waitUntil: p => ctx.waitUntil(p) })
```

Provision with `D1RowGroupIndex.schemaSql()`; backfill with
`fillFromStorage(index, storage, key)`; run `index.pruneOrphans()` from a
cron when shard keys are content-addressed. See
[`specs/done/d1-row-group-index.md`](../../../specs/done/d1-row-group-index.md).

#### Large footers: indexed when written, refused when served

A Worker parsing a footer builds an object graph ~10× its size, so a few
concurrent multi-MB footers can exhaust a 128 MB isolate. Large footers are
therefore indexed when their shards are written, and serving refuses to parse
one that isn't:

| setting | side | meaning |
|---|---|---|
| `indexMinFooterBytes` | write (Python) | a shard whose footer is at least this long is indexed before it is registered (default 1 MiB) |
| `alwaysIndexShards` | write (Python) | a Duration: shards in rungs at least this wide (nominal width) are indexed at any footer size (default: none) |
| `maxFooterBytes` | serve (TS) | an unindexed footer longer than this throws `FooterTooLarge` instead of being parsed (default: no cap) |
| `statsCols` | both | columns whose min/max the index stores |
| `fillChunkBytes` | both | max length of each bound JSON value in a fill (D1 caps values at 2 MB) |

**Invariant: `indexMinFooterBytes ≤ maxFooterBytes`.** Then every footer
serving refuses was required to be indexed when written. Declare both in the
pyramid config's optional `rowGroupIndex` block, and both YAML parsers check
the invariant:

```yaml
rowGroupIndex:
  indexMinFooterBytes: 1048576
  maxFooterBytes: 2097152
  alwaysIndexShards: 1d
  statsCols: [dt, s2_cell]
```

`alwaysIndexShards` is for small shards worth indexing anyway: stable, hot
tiles a reader would otherwise parse on every cold request. A key's rung is
its `{shard}` under the config's `keyTemplate` (or its tier's only rung, for a
template without `{shard}`); `alwaysIndexed(cfg, key)` (TS) and
`always_indexed(cfg, key)` (Python) answer for a key, e.g. for a reader's
lazy-fill policy. To index every shard, set `indexMinFooterBytes: 0`.

If write and serve config live apart (e.g. a Python writer and a TS Worker
with separate settings), check them with `checkFooterThresholds` (TS) or
`check_footer_thresholds` (Python).

Serve: pass `maxFooterBytes` to `fetchShardData` / `parquetBackend`. The cold
path reads the 64 KiB tail either way, and the footer length is in its last 8
bytes, so the check costs no extra round trip. `pyrmts-cfw`'s `serveQuery`
maps `FooterTooLarge` to a 503 with `Retry-After` (`footerRetryAfterSeconds`,
default 60), and reports it to the index's `onError` as phase
`'footer-too-large'`, for alerting. Footers within the cap parse as before,
concurrently.

Write: wrap the writer's storage in Python's `IndexingStorage`. Every put of
a parquet object whose footer is over the threshold (or whose rung
`alwaysIndexShards` covers, or that `should_index` picks) builds the same fill
`D1RowGroupIndex` would, and sends it to a sink:

```python
from pyrmts import IndexingStorage, PostRowGroupIndexSink, row_group_indexer

indexer = row_group_indexer(
    cfg,  # its `rowGroupIndex` block: thresholds, `alwaysIndexShards`, `statsCols`, `fillChunkBytes`
    PostRowGroupIndexSink(post),  # or D1RowGroupIndexSink(database_id), MemRowGroupIndexSink()
    should_index=lambda key, footer_bytes: ...,  # optional: more small shards
)
pyramid = pyramid_from_config(cfg, IndexingStorage(storage, indexer))
```

(`RowGroupIndexer(sink, stats_cols=…, index_min_footer_bytes=…,
should_index=…)` builds one without a config.)

The fill is structured data (`RowGroupFill`); a proxy that receives one
writes it with `D1RowGroupIndex.put(fill)`. The `put_shard` protocol, gc's
adoption and the extension fill's reconciliation all index before they
register. `pyrmts-engine` does this for its writing commands with
`--rgi-sink` (or env `PYRMTS_RGI_SINK`), and requires it when the config has
a `rowGroupIndex` block. The Python and TS fills are held to the same golden
tables (`fixtures/row-group-index/golden.json`). See
[`specs/done/write-time-row-group-index.md`](../../../specs/done/write-time-row-group-index.md).

A fill writes only the rows that differ from what's indexed: refilling an
unchanged file writes nothing, a refill that adds fences writes only the
fences, and one with other `statsCols` rewrites only the row groups (and
deletes the dropped columns' fences). `put` returns the rows it wrote, per
table; `diffCounts(fill)` counts them without writing, e.g. to price a
backfill. Python's `D1RowGroupIndexSink` sends the same statements through
D1's REST API, whose batches aren't documented as transactions, so it also
deletes the files row first and writes it back last (2 rows per fill). See
[`specs/done/d1-rg-index-diff-put.md`](../../../specs/done/d1-rg-index-diff-put.md).

A request reading several segments can look them all up in one round trip:
`lookupMany([{ keys, query }, …])` returns each one's `lookup` hits, running
their statements as one `db.batch`. (A Worker request gets six connections,
shared by D1 and R2; a seventh call waits for one of them to answer.) Hits'
schemas are memoized per isolate and each is loaded once, however many
lookups need it at once; on an isolate that has loaded none yet, the batch
reads them too. See
[`specs/done/worker-request-cost.md`](../../../specs/done/worker-request-cost.md).

#### Sorted shards: seek row groups instead of scanning them

A lookup reads every row group row of the shards it covers, and D1 bills
rows read. When a shard is sorted by a filtered column (e.g. `s2_cell`), its
row groups' mins ascend, and a lookup can seek to the few row groups that can
hold its values instead:

```ts
const rowGroupIndex = new D1RowGroupIndex(env.DB, { fences: true })
```

A fill records **fences** (`[col, rg, min]`) for each column whose row
groups' ranges ascend without overlapping (`min₀ ≤ max₀ ≤ min₁ ≤ …`, in
SQLite's order: strings by UTF-8 bytes), when the shard has at least
`MIN_FENCE_RGS` (8) row groups. With `fences: true`, `put` writes them to a
fourth table (`pyramid_rg_fences`, in `schemaSql()`), and `lookup` seeks the
first filter's column (or, with no filters, the bin column). Each value
range costs two primary-key seeks, then reads the row groups between them.
Results equal a scan's: the scan's predicates still apply to the seeked row
groups.

A shard is seeked only when it has more row groups than 6 × the filter's
distinct values (else it is scanned, at about 4 extra rows), and when its
fences match the filter's type. Fences are keyed by the shard's etag, so
fences from an earlier version of a shard are never seeked. Rows read in
Miniflare, for a sorted shard of 382 row groups (a scan reads 386):

| filter | rows read |
|---|---:|
| 1 value | 13 |
| 3 values | 25 |
| 11 values | 78 |
| 60 clustered values | 111 |
| 60 spread-out values | 388 |
| 100+ values | 390 (scanned) |

Python writers write fences with `D1RowGroupIndexSink(fences=True)` (or
`pyrmts-engine --rgi-sink 'd1://<db>?fences'`); fills posted to a proxy carry
them (`fill['fences']`), and the proxy's `D1RowGroupIndex({ fences: true
}).put(fill)` writes them. Without `fences: true`, fills' fences are ignored
and lookups scan, as before. See
[`specs/done/row-group-fences.md`](../../../specs/done/row-group-fences.md).

## API surface

### Types

- `Pyramid` — `{ storage, keyTemplate, axis, binCol, dims, metrics, tiers, geo? }`.
- `Tier` — `{ name, bin, shards }`. `shards` is the ascending shard-duration
  ladder (smallest to largest; smallest ≥ `bin`; each divides the next).
- `Dim` — `{ name, type: 'int' | 'string' | 'h3' | 'geohash' }`.
- `Metric` — `{ name, monoid, config? }`.
- `Bin` — `Duration | StepCount` (time-axis or step-axis units).
- `Duration` — `${number}${'min' | 'h' | 'd' | 'mo' | 'y'}`.
- `PlanQueryInput`, `QueryPlan`, `PlanSegment` — planner I/O.
- `Row` — `Record<string, unknown>`.

### Planner

- `planQuery(pyramid, input): QueryPlan` — pure planner; emits segment list +
  output tier (when one matches) + smoothing resolution.
  - `input.binBudget` (required) — max output bins; planner picks finest
    tier whose `binsInRange ≤ binBudget`.
  - `input.targetBin?` — caller-specified output width; ragged decomposition
    via per-bin DP when no tier matches exactly.
  - `input.range`, `input.watermarks`, `input.earliestWatermarks`,
    `input.earliestPerShard`, `input.filter`, `input.smoothing`,
    `input.smoothMode`.
  - `earliestPerShard` — per-`(tier, shardDur)` earliest-available-bin
    gate keyed uniformly `${tier}@${shardDur}`. Per-entry only, no
    propagation up the tier ladder; complements `earliestWatermarks`
    (which propagates). Use for shard durations with forward-only
    coverage from a cron deploy date. See
    [`specs/done/unified-shard-ladder.md`](../../../specs/done/unified-shard-ladder.md).
- `binsInRange(from, to, bin): number`, `parseDuration`, `floorToSpan`,
  `addSpan`, `shardPeriodsCovering`, `formatPeriod` — duration helpers.

### Stitcher

- `stitch({ pyramid, plan, shardRows }): Row[]` — groups rows by output bin
  via `floorToSpan(row[binCol], plan.outputBin)`, monoid-combines across
  segments, applies smoothing if `plan.smoothing` is set, trims to
  `plan.visibleRange`.
- `pivotTallToHistogram(rows, opts): Row[]` — for histogram monoids,
  pivot one-row-per-(key, value) into one-row-per-key with a
  `value → count` map.

### Storage backends

- `StorageBackend` — row-level abstraction: `fetchSegment(segment, opts?)`.
- `parquetBackend(byteStorage, keyTemplate, defaults?)` — fetch parquet over
  an underlying byte-level `Storage`, row-group-prune by `binCol` / `filters`,
  decode rows. `defaults` carries deployment-wide options (`rowGroupIndex`,
  `metadataCache`).
- `RowGroupIndex` — per-row-group footer index: `memRowGroupIndex()` here,
  `D1RowGroupIndex` in `pyrmts-cfw`.
- `d1Backend(db, tableTemplate)` (in `pyrmts-cfw`) — Cloudflare D1 / SQLite.
- `r2Storage(bucket)` (in `pyrmts-cfw`) — R2 byte-store implementing the
  byte-level `Storage` interface, wraps with `parquetBackend`.
- `memStorage()` — in-memory; dev / tests.

### Monoids

- `getMonoid(name): Monoid` — `'sum' | 'count' | 'histogram' | 'topk' | 'botk' | 'hll' | 'tdigest'`.
- `stateColumns(monoid, name): string[]` — per-monoid state column names
  (e.g. `sum` → `[name_n, name_sum, name_sumSq]`).

### YAML

- `parsePyramidYaml(yaml): PyramidConfig` — parse a YAML doc into a config.
- `pyramidFromConfig(config, storage): Pyramid` — build a `Pyramid` from a
  parsed config + supplied storage. YAML configs are one constructor; apps
  with runtime-dynamic pyramids build `Pyramid` directly.

### `ShardIndex` (watermark grid backend)

- `ShardIndex` — `{ getWatermarks(name) → Map<key, Date>, recordShard(input) }`.
  Key encoding: uniformly `${tier}@${shardDur}` for every entry on the
  per-tier shard ladder.
- `CachedShardIndex` — TTL wrapper around any `ShardIndex` (default 60s);
  dedupes concurrent in-flight reads; `recordShard` invalidates the pyramid.
- `ManifestShardIndex` — JSON-blob impl over `Storage` (R2, memStorage, fs).
  Single-writer per pyramid; defensive parser (missing / bad blob → empty Map).
- `D1ShardIndex` (in `pyrmts-cfw`) — Cloudflare D1 impl; atomic upsert per
  shard; static `schemaSql()` for wrangler migrations. Recommended for
  cascading-cron workloads.
- `assertShardIndexConformance(factory)` — shared vitest suite that pins both
  impls to identical observable semantics. Import from `pyrmts/test-utils`.
- `encodeWatermarkKey(tier, shardDur)` / `decodeWatermarkKey(key)` — codec
  helpers, mirror the `Map<key, Date>` shape.

### FE hook

- `usePyramid({ pyramidUrl, filter, range, binBudget, … }): { records, isLoading, error, plan }` — React hook around `fetchPyramidQuery`.
- `fetchPyramidQuery(input): Promise<PyramidQueryResult>` — plain async; no React.
- `buildQueryUrl(input): string` — URL builder shared by the hook and direct callers.

## Consumers

awair, ctbk, nj-crashes and disky: see [`USERS.md`](../../../USERS.md) for what each uses, with links to the code.

## See also

- [`pyrmts-geo`](../pyrmts-geo) — spatial extension (H3 + S2 backends, joint time × space planner).
- [`pyrmts-cfw`](../pyrmts-cfw) — Cloudflare Worker serving helpers + D1 / R2 storage.
- [`SPEC.md`](../../../SPEC.md) — design rationale + decision history.
- [`specs/done/`](../../../specs/done/) — architectural specs (per-feature). Notable:
  - `pluggable-spatial-backend.md` — `SpatialIndex` interface + S2 / H3 / H13 / T4 analysis
  - `multi-tier-bin-packing.md` — `targetBin` + ragged decomposition DP
  - `partial-shards.md` — multi-cadence sub-shards, `ShardIndex`, planner grid walk
  - `server-side-smoothing.md` — planner-driven rolling-window smoothing
  - `plan-geo-query-precomputed-cover.md` — `outputCells` short-circuit to skip `pickResolution`
