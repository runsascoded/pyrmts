# Tick discovery without a full-prefix LIST

From the ctbk session, 2026-12-24, while cutting ctbk's Cloudflare R2 operations (ctbk `specs/cron-r2-d1-ops.md`) and its AWS Lambda bill.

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
