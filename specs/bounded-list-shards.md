# Bound `listShards` on the serving path: read only the tiers and periods a plan can use

From the ctbk session, 2026-12-29.

## Context

ctbk's station page is slow on a cold 1-year availability window: 6.5–8.7 s to the chart in a Pixel-7 emulation. Most of the API worker's time goes to listing shards, not reading them.

`serveGeoQuery` and `serveQuery` call `shardIndex.listShards(pyramidName, { range: { from, to } })`, then `planGeoQueryFromInventory` picks the segments. `D1ShardIndex` (`pyrmts-cfw/src/shard-index.ts`) turns the range into `WHERE pyramid = ? AND period_end > ? AND period_start < ?`. Its only index is `pyramid_shards_period (pyramid, period_end)`, which bounds one side:

- A window starting at or before genesis matches every registered row. On ctbk's `avail-v6` that's 90,382 rows. Over D1 REST that's 405 ms of SQL and a 15.0 MB result; it's ~0.9 s of the worker's 1.37 s for the request.
- The plan then reads **6 shards** (3 at `1d`, one each at `6h`, `10m`, `5m`) and returns 268 rows.
- For comparison, 1-month windows list 18k rows (71 ms), 7-day windows 4.6k (12 ms), and `smg-v1`'s 1-year window 1,577 rows (3.8 ms).
- D1 meter numbers: up to ~36k rows read per call in production; 92 minutes in two days went over the 10k-a-minute budget because of it.

ctbk's inventory is inflated: its GC has been off since 2026-07-28, so `avail-v6` holds ~60× its min cover. ctbk is fixing that separately. But even a min-cover inventory makes this query return every tier's shards over the whole range, and any lapse in GC makes cold requests slower every day. The listing should cost what the plan needs, not what the inventory holds.

## Requirements

- On the serving path, list only shards of the tiers the planner can use for this query: the output tier, plus the finer tiers it may stitch for a tail past a coarser tier's watermark. Derive the set before listing, from the pyramid config, the query and the watermarks the planner already has.
- Bound both ends of each tier's scan in SQL. For a tier whose shards are at most `maxDur` long, `period_end > from AND period_end < to + maxDur` is seekable, with `period_start < to` as the residual filter.
- Add the index this needs (e.g. `(pyramid, tier, period_end)`) to `pyrmts-ops d1 schema`, and have `d1 verify` check for it. ctbk's CI runs `verify` (`gbfs.yml`'s `d1-schema` job), and ctbk applies DDL by hand or through its registry proxy.
- Keep `listShards(pyramid)` with no filter, and the range-only form, for gap discovery and audits.
- Plans must be identical to today's: same segments, same output, for every pyramid ctbk serves (`avail-v6`, `smg-v1`, `rides-start`, `rides-end`).

## Implementation notes

- `ListShardsFilter` already has `tier?: string`; a `tiers?: string[]` or one call per tier both work. Each call should use the index.
- `CachedShardIndex` and ctbk's `shardIndex(db)` (`gbfs/api/src/shard_index.ts`, which caches across requests with a 60 s watermark TTL) wrap this; keep them correct.
- The `rides` anchors are content-hashed; the hashed key doesn't change `period_start` / `period_end`, so nothing special is needed there.

## Acceptance criteria

- Conformance tests in `shard-index-conformance.ts` cover the tier/period filter against D1 (`node:sqlite`) and the manifest index.
- A planner test pins that a pre-genesis 1-year window on an inventory like ctbk's `avail-v6` (every rung kept, ~90k rows) lists only the tiers and periods the plan reads, and yields the same plan as listing everything.
- `EXPLAIN QUERY PLAN` for the new query shows the index seek on both bounds.
- Release a dist that ctbk can pin. ctbk will measure `X-D1-Rows-Read` on a cold 1-year `/api/avail-v3` request for one station (`?_cb=` busts the edge cache). Today it's 90,393; the target is under 2k with today's inventory.
