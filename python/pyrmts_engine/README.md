# `pyrmts-engine`

Fused long-form pyramid build engine. See [`specs/pyramid-build-engine.md`](../../specs/pyramid-build-engine.md).

- **Long form** `(*dims, bin, metric, state, count)` is the canonical build-internal representation; wide hist-JSON is materialized exactly once per output shard.
- **Windowed streaming local executor**: one pass over the base tier's source, every other tier piggybacks via divisibility-predecessor re-binning; per-tier WIP buffers flush shards as their periods close (no scaffold shards, single PUT per shard).
- Outputs are exactly `pyrmts.list_expected_shards` (min-cover, genesis-clipped).
- `ShardIndex` protocol records each shard right after its PUT (no-op / JSONL manifest / D1 REST impls).
- Row-group index at write time: when the config has a `rowGroupIndex` block, writing commands (`build`, `canonicalize`, `adopt`) index every shard whose footer is at least `indexMinFooterBytes`, or whose rung is at least `alwaysIndexShards` wide, before registering it. Pass the sink with `--rgi-sink` (env `PYRMTS_RGI_SINK`): `d1://<database-id>[/<scope>][?fences]` (`?fences` also writes sorted columns' fences, which readers with `fences: true` seek), a `module:attr` zero-arg sink factory (e.g. a registry-proxy sink), or `none` to write unindexed deliberately. See the `pyrmts` README's "Large footers" section.
