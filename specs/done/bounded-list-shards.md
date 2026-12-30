# Bound `listShards` on the serving path: read only the tiers and periods a plan can use

From the ctbk session, 2026-12-29. Implemented in pyrmts the same day; ctbk deployed it for `/api/avail-v3` and measured it in prod on 2026-12-30 (see Acceptance).

## Context

ctbk's station page is slow on a cold 1-year availability window: 6.5–8.7 s to the chart in a Pixel-7 emulation. Most of the API worker's time goes to listing shards, not reading them.

`serveGeoQuery` and `serveQuery` called `shardIndex.listShards(pyramidName, { range: { from, to } })`, then `planGeoQueryFromInventory` picked the segments; ctbk's `avail_geo.ts` and `rides_v1.ts` do the same. `D1ShardIndex` (`pyrmts-cfw/src/shard-index.ts`) turns the range into `WHERE pyramid = ? AND period_end > ? AND period_start < ?`. Its only index was `pyramid_shards_period (pyramid, period_end)`, which bounds one side:

- A window starting at or before genesis matches every registered row. On ctbk's `avail-v6` that's 90,382 rows. Over D1 REST that's 405 ms of SQL and a 15.0 MB result; it's ~0.9 s of the worker's 1.37 s for the request.
- The plan then reads **6 shards** (3 at `1d`, one each at `6h`, `10m`, `5m`) and returns 268 rows.
- For comparison, 1-month windows list 18k rows (71 ms), 7-day windows 4.6k (12 ms), and `smg-v1`'s 1-year window 1,577 rows (3.8 ms).
- D1 meter numbers: up to ~36k rows read per call in production; 92 minutes in two days went over the 10k-a-minute budget because of it.

ctbk's inventory is inflated: its GC has been off since 2026-07-28, so `avail-v6` holds ~60× its min cover. ctbk is fixing that separately. But even a min-cover inventory makes this query return every tier's shards over the whole range, and any lapse in GC makes cold requests slower every day. The listing should cost what the plan needs, not what the inventory holds.

## Requirements (as built)

- On the serving path, list only rows the planner can consult. `listShardsForPlan` lists in rounds, each tier only over the gaps the rows already listed leave:
  - Walk (no `targetBin`): the output tier over the planned range first, then each finer tier over what the coarser ones leave uncovered (after the `earliestPerShard` gate). The walk consults a finer tier only at those cursors.
  - Ragged (`targetBin`, fixed or calendar): the exact-width tier over the target bins, then the other eligible tiers only inside bins it doesn't fill. A filled bin packs as that one atom whatever the other tiers hold.
  - Deviation from the original ask ("derive the set before listing, from the pyramid config, the query and the watermarks"): watermarks can't say where the output tier has gaps mid-range, or which rows the `earliestPerShard` gate drops, so a set derived up front could change plans. Listing over the gaps the listed rows actually leave makes plans identical by construction.
- Bound both ends of each tier's scan in SQL: `ListShardsFilter.maxPeriodMs` adds `period_end < to + maxPeriodMs`, with `period_start < to` as the residual filter. `listShardsForPlan` takes the bound per tier from its ladder plus every `shardDur` recorded for it (the watermark keys), so rows of a rung since dropped from the ladder stay inside it. Calendar shards bound at 31 d per month and 366 d per year (`maxShardSpanMs`).
- New index `pyramid_shards_tier_period (pyramid, tier, period_end)`, in `D1ShardIndex.schemaObjects()` and its Python twin `pyrmts.d1.schema_objects()`, so `pyrmts-ops d1 schema` emits it and `d1 verify` / `D1ShardIndex.verifySchema` report it missing. Each index costs one more row write per `recordShard`.
- `listShards(pyramid)` with no filter, and the range-only form, are unchanged (gap discovery, audits); the range-only form still uses `pyramid_shards_period`.
- Plans are identical to planning from the whole inventory.

## API

- `listShardsForPlan(shardIndex, pyramidName, pyramid, input, { tiersPerRound? })`: the rows `planQueryFromInventory(pyramid, input, …)` can consult.
- `planQueryFromIndex(pyramid, input, shardIndex, pyramidName, opts?)` and `planGeoQueryFromIndex(pyramid, input, shardIndex, pyramidName, opts?)`: list, then plan. The geo variant checks its geo inputs before listing.
- `ListShardsFilter.maxPeriodMs`, and `matchesListShardsFilter` (the predicate, shared by `ManifestShardIndex` and test fakes).
- `serveQuery` and `serveGeoQuery` plan through `planQueryFromIndex` / `planGeoQueryFromIndex` when given a `shardIndex`.

## Implementation notes

- Rounds are sequential `listShards` calls; calls within a round run concurrently. Ragged plans take two rounds. The walk lists the output tier alone, then one round per finer tier it descends through. `tiersPerRound: n` lists `n` finer tiers per round, each over the gaps the coarsest of them sees: fewer round trips, more rows. Default 1.
- A tier's gaps become at most 8 `listShards` calls, merged across their smallest separations past that. Merging only adds rows.
- The planner's setup was factored into `walkFrame`, `raggedFixedFrame` and `raggedCalendarFrame` (plus `passesEarliestPerShard` and `calendarBinExact`), shared by the planner and the lister so the two can't drift.
- Found on the way: `serveQuery` / `serveGeoQuery` listed only the visible `{from, to}`, but with `smooth` the planner walks from a lead-in before `from`. A tile ending exactly at `from` was never listed, and the walk stops at its first uncovered cursor, so the plan came back empty. The lister uses the planner's own range, which fixes it. ctbk doesn't pass smoothing on these paths.
- `CachedShardIndex.listShards` and ctbk's `shardIndex(db)` pass the filter through unchanged, so `maxPeriodMs` reaches D1. (The `serveQuery` doc claimed `CachedShardIndex` memoizes `listShards`; it doesn't, and the doc no longer says so.)
- Without the new index, SQLite answers the bounded per-tier query from `pyramid_shards_period` (`pyramid=? AND period_end>? AND period_end<?`), across all tiers: the output tier's first call, bounded at `to` plus its longest rung (2048 d on `avail-v6`), reads about what the old listing did. Apply the DDL before deploying code that uses `listShardsForPlan`.

## Tests

- `shard-index-conformance.ts`: `listShards { tier, range, maxPeriodMs }` drops rows reaching past `to + maxPeriodMs`. The suite now also runs against `D1ShardIndex` on real SQLite (`node:sqlite`), besides the mock D1 and the manifest index.
- `shard-index.sqlite.test.ts`: `EXPLAIN QUERY PLAN` for a tier-pinned window with `maxPeriodMs` is `SEARCH pyramid_shards USING INDEX pyramid_shards_tier_period (pyramid=? AND tier=? AND period_end>? AND period_end<?)`; `verifySchema` reports a deployment without the tier index.
- `list-for-plan.test.ts`, on ctbk's `avail-v6` ladder (15 tiers) with every rung kept over 60 days of history (78,639 rows) and a pre-genesis 1-year window, whose plan is 3 segments at `1d`, then `3h`, `15m`, `10m`, `1m`:
  - The old windowed listing reads all 78,639 rows.
  - `listShardsForPlan` lists 38 rows in 13 rounds (the call list is pinned: tier, range, bound), and the plan is identical.
  - With `tiersPerRound: 12`, 742 rows in 2 rounds, same plan.
  - Rows read are modelled as D1's index range (rows with `period_end` between the bounds, before the residual filter), not measured.
- `list-for-plan.test.ts`, randomized (seeded): 400 cases on each of two ladders, one fixed-width and one with calendar tiers. Each case has random tiles per rung with holes, retired rungs, `earliestPerShard` and `earliestWatermarks` gates, smoothing, `targetBin` (fixed and calendar) and `tiersPerRound`. The plan or the error from `planQueryFromIndex` equals the one from the whole inventory. 445 of the 800 cases plan segments, 305 plan none, 50 throw.
  - Mutations caught: no `earliestPerShard` gate on gaps; visible range instead of planned; bound from the ladder only; skipping the ragged second round; ignoring the calendar watermark seal; clipping ragged gaps at `plannedTo`.
- `serve.test.ts`: the smoothing lead-in case above (red before, green after).
- `pyrmts-geo` `planner.test.ts`: `planGeoQueryFromIndex` equals `planGeoQueryFromInventory` over all rows, listing only the output tier when it covers the window; bad geo input throws before any listing.
- Python `test_d1.py` / `test_d1_cli.py`: the index DDL, `verify` calls, and a deployment missing only the tier index.
- ctbk, on real data (its commit `9f6f3186`): `planGeoQueryFromIndex` equals `planGeoQueryFromInventory` over the whole prod `avail-v6` snapshot (90,425 rows, 2026-12-30) in all 84 cases it tried: station and bbox covers, windows of 1 d to 2 y ending now or two weeks ahead, budgets 300 / 1124 / 6431, `tiersPerRound` 1 and 12. At most 4k rows listed. `pyramid_watermarks` holds no `avail-v6` rows, so the bound there is the ladder's alone; equality held anyway.

## Acceptance criteria

- [x] Conformance tests in `shard-index-conformance.ts` cover the tier/period filter against D1 (`node:sqlite`) and the manifest index.
- [x] A planner test pins that a pre-genesis 1-year window on an inventory like ctbk's `avail-v6` (every rung kept) lists only the tiers and periods the plan reads, and yields the same plan as listing everything.
- [x] `EXPLAIN QUERY PLAN` for the new query shows the index seek on both bounds.
- [x] Release a dist that ctbk can pin: `1e65849` (from `41b9ce1`, CI green); ctbk messaged with the adoption steps.
- [x] ctbk: apply the `pyramid_shards_tier_period` DDL to `ctbk-gbfs` (~11:03Z 2026-12-30) and switch to `planGeoQueryFromIndex`: `/api/avail-v3` with `tiersPerRound: 12` (ctbk `9f6f3186`, deployed). `rides_v1.ts` stays on the windowed listing by choice (no `watermarks`, not over budget).
- [x] ctbk measures `X-D1-Rows-Read` on a cold 1-year `/api/avail-v3` request for one station (`cells=s:3617.02`, `bin_budget=1124`). Before: 90,393; target: under 2k with today's inventory. Measured, in the order things landed:
  - Bounded listing, no tier index, 90k-row inventory: 88,359. The output tier's first query read 85,436 through `pyramid_shards_period`, as predicted under Implementation notes.
  - After `avail-v6`'s min-cover GC drained (90,164 superseded rows deleted, 351 left), still no tier index: ~2,740.
  - With the tier index: ~2,370. About 1.5k of that is row-group-index lookups (the 256 d tile), not the listing.
  - So the request total misses the 2k target, but the listing is no longer the main cost. The index-plus-90k-inventory case was never measured, since the drain landed first. Closed-history records and plan segments are the same before and after.
