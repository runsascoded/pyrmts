# Tick discovery without a full-prefix LIST

From the ctbk session, 2026-12-24, while cutting ctbk's Cloudflare R2 operations (ctbk `specs/cron-r2-d1-ops.md`) and its AWS Lambda bill.

Status: done (2026-12-24). See [Implementation](#implementation) for what landed and how ctbk adopts it.

## Context

ctbk's `avail-v6` cascade Lambda (`ctbk-avail-cascade-v5`, EventBridge `cron(4/5 * * * ? *)`) runs `pyrmts_ops.lambda_entry` → `run_extension_fill` every 5 minutes, with `fill_all`, `reconcile=True`, and `shard_index=None` (since ctbk's 2026-07-28 D1 split, the Lambda has no D1 client; ctbk's api worker cron registers its tiles from R2). Its GC is off (`GC_ENABLED=0`), for the same reason.

Each tick, `discover_gaps` → `list_existing_with_mtime` LISTs the whole `avail-v6/` prefix:
- **~102k keys, ~102 LIST pages a tick.** The current cover is 376 shards; the rest are superseded tiles the GC would have deleted.
- **~29k Class A operations a day**, more than half of ctbk's R2 Class A (the 1M/month free tier is ~33k/day).
- **Most of each tick's duration.** CloudWatch, 14 days to 2026-12-24: 4,032 ticks, p50 29.6 s, p99 45 s, 1.23M GB-s billed at 10 GB. A tick that fills 1–2 shards logs `expected: 376 shards`, `fillable gaps: 2 of 2`, `Duration: 31756 ms`. Memory can't come down instead: peak use is 8.3 GB (p99 5.4 GB) on the ticks that do heavy fills.

The hashed-template path has a smaller version of the same waste: `discover_gaps` LISTs, then replaces `existing_mtimes` with the registry's view, discarding the listing.

## Requirements

1. **Per-tick discovery costs O(what can have changed), not O(prefix).**
   - What's new each tick: shards whose periods ended (or became buildable, `buildable_at`) since the last tick, and their sources.
   - Options, for this repo to choose:
     - HEAD the deterministic keys of expected shards in a trailing window.
     - Per-rung LISTs with `StartAfter` at the window's start.
     - Look up the sources of actual gaps lazily, when materializing.
   - Whatever the window is, it has to cover a gap's sources (a coarse shard's period can span 8 days of finer tiles).
2. **The full-prefix fsck moves to a slower slot.** It finds older gaps, stranded keys and the reconcile set. Run it on the hour's first tick, like `gc_sweep`'s `now.minute < 5`, or daily, and make that configurable.
3. **No per-tick D1 read proportional to the pyramid.** ctbk's Lambda has no D1 client. For hashed templates, read the registry only for the window (`pyramid_shards` has an index on `(pyramid, period_end)`).
4. **Hashed path:** skip the LIST when the registry supplies existence and there's no `stale_before`.
5. **Same fills.** Over a simulated day of ticks, windowed discovery fills the same gaps, in the same order, as full discovery, apart from gaps outside the window, which the fsck slot picks up.
6. **A counting test.** Use a `Storage` fake that records `list` / `head` / `get` / `put` calls and pin the per-tick counts, at the fsck slot and off it (ctbk's `gbfs/api/src/cron_ops.test.ts` does this for its worker cron).

## Acceptance

- ctbk's `avail-v6` tick, once it adopts the release: at most a handful of LIST calls on non-fsck ticks, against ~102 today.
- p50 tick duration down from ~30 s to a few seconds; fills unchanged.
- ctbk then measures R2 Class A with its `r2OperationsAdaptiveGroups` query (tk `tmp/cf-spend/scripts/r2-ops-daily.graphql`).

## Related

- ctbk's GC (deleting the ~100k superseded tiles) would also shrink the LIST. It stays off until its registry reads go through ctbk's worker binding instead of D1 REST (the 2026-07-28 split; ctbk `docs/incidents/2026-07-28-d1-rest-split-brain.md`), which is ctbk-side work.

## Implementation

Landed 2026-12-24. Of the requirement's options, a tick HEADs the keys of the shards that became buildable in a trailing window, and looks up a gap's sources lazily, one HEAD per source slot, when it materializes. No per-rung LISTs: ctbk's merged `avail-v6` ladder has 151 rungs, so even one LIST per rung would be more Class A operations than the spec's "handful". HEADs are Class B.

- **`run_extension_fill(window=…)`** (`pyrmts_engine.consolidate`): with a window, discovery is `discover_window_gaps` (`pyrmts_engine.discovery`):
  - The candidates are the expected shards with `buildable_at` in `(now - window, now]`, after the `fill_all` rung filter. The expected cover itself is computed in memory, with no I/O.
  - Their keys are HEADed in parallel (`probe_workers`, default 8).
  - The key set is a `ProbeKeySet`: a slot it hasn't seen is HEADed once and the answer cached, whether present or absent. So `tile_from_existing` / `overlap_cover` find a coarse shard's sources however old they are; the window bounds only which gaps a tick looks for, not where their sources are.
  - `reconcile` is skipped: it needs the full listing.
  - A tick with `stale_before` or invalidation-journal entries discovers in full, because both rebuild shards of any age.
- **The fsck slot** (`pyrmts_ops.lambda_entry`): `LambdaApp.discovery_window` turns this on; the default, None, keeps full discovery on every tick. A tick in the first `fsck_slot` (default 5 min) of every `fsck_every` (default `1h`; `1d` for daily) discovers in full: LIST, reconcile, and older gaps. `in_fsck_slot(now, every, slot)` decides. `fsck_slot` must be at least the schedule's interval, so a tick always lands in it.
- **Hashed templates:**
  - Full discovery no longer LISTs at all. The registry rows already supplied existence and write times, and the LIST's result was always discarded, with or without `stale_before`.
  - A windowed tick reads the registry once, for rows ending at or after the earliest candidate's end: `current_records(pyramid, period_end_from_ms=…)`, which every shard index takes now, with D1 using `WHERE pyramid = ? AND period_end >= ?`. Sources resolve through `lookup` (`registry_probe`), which parses the slot's period with the new core `pyrmts.parse_period`.

**Tests:**
- `pyrmts_ops/tests/test_tick_discovery.py` simulates 146 five-minute ticks, run once with full discovery and once windowed (30 min window, hourly fsck slot), over a raw feed with a 7-minute finality lag and an outage.
  - Both runs write the same 49 shards with the same bytes, in the same order.
  - The one difference: the shard the outage held up (`m@1h 02:00`) is written at 03:44 with full discovery, and at the 04:04 fsck slot with the window.
  - The windowed run LISTs only on the 13 slot ticks; per-tick storage calls are pinned (requirement 6).
  - With the fsck slot disabled, the held shard is never written, and the test fails.
- `pyrmts_engine` tests cover:
  - the window's HEADs and fill;
  - the fallbacks (`stale_before`, journal entries);
  - the hashed window's single registry read;
  - `ProbeKeySet`.

**At ctbk's scale** (its merged `avail-v6` ladder, genesis 2026-04-07, a simulated day of ticks from 2026-12-24): the 392-shard expected cover yields this many candidates per tick:

| window | p50 | max | mean |
|---|---|---|---|
| 15 min | 6 | 13 | 6.2 |
| 30 min | 10 | 18 | 9.6 |
| 1 h | 13 | 23 | 13.1 |

These are modelled, not measured. Each filled gap adds its key's HEAD, plus a HEAD per source slot it probes: a few for a same-tier concat, and about one per source rung for a cross-tier hole. With an hourly slot, the tick's LISTs drop from about 288 a day (about 102 pages each, about 29k Class A) to 24 a day (about 2.4k Class A); with `fsck_every='1d'`, to about 100 Class A a day.

**ctbk adopts it** by bumping pyrmts and setting, in `build_lambda_app`, `discovery_window=timedelta(hours=1)`. The default `fsck_every='1h'` and `fsck_slot=5min` fit its `cron(4/5 …)` (the :04 tick is the slot). It then checks the acceptance: LISTs on non-slot ticks (zero expected), p50 duration, and Class A via its `r2OperationsAdaptiveGroups` query.

**Not changed:**
- `run_single_gap` (the fan-out rebuild branch) still LISTs the whole prefix on every invocation. A `ProbeKeySet` would fit it too, but its `stale_before` handling needs per-source mtimes, which a HEAD doesn't return today.
- `materialize_extension_shard` passes `raw_fill` the wall clock, not `run_extension_fill`'s `now`. That's harmless in production, but a simulation has to keep its own clock, as the test does.
- The GC's cadence keeps its own rule (`not fill_all or now.minute < 5`).

