# `rowGroupIndex.alwaysIndexShards`: index wide rungs at any footer size

## Why

Writers index a shard's row groups when its footer is at least `indexMinFooterBytes` (`specs/done/write-time-row-group-index.md`). Some smaller shards are worth indexing too: stable, hot tiles a reader would otherwise parse on every cold request. ctbk does that today with a key regex in its own `should_index` (`^avail-v6/[^/]+/\d+d/`: every day-or-longer rung), mirrored in its api's lazy-fill exemption and kept in sync through a shared JSON fixture.

A key regex is tied to the key prefix. ctbk is about to rename `avail-v6` to `avail`, and the regex would silently stop matching: day-or-longer shards would stop being indexed below the footer threshold, and nothing would fail. What ctbk means is a property of the pyramid ("rungs a day or wider"), so it belongs in the pyramid's config, next to the thresholds it adds to.

## Design

New optional key in the `rowGroupIndex` block:

```yaml
rowGroupIndex:
  indexMinFooterBytes: 262144
  maxFooterBytes: 1048576
  alwaysIndexShards: 1d   # shards in rungs at least this wide are indexed at any footer size
  statsCols: [dt, s2_cell]
```

- The value is a Duration (`1d`, `12h`, `1mo`, …). A shard is "always indexed" when its rung's nominal width (`nominal_delta_ms` / `nominalMs`: `mo` = 30d, `y` = 365d) is at least the value's.
- A key's rung comes from the config's `keyTemplate`: its `{shard}` value, or, when the template has no `{shard}`, the only rung of the key's tier (a template without `{shard}` only allows single-rung tiers). A key that doesn't match the template, or whose rung isn't a Duration (`1run`), isn't always indexed; it still goes by footer size.
- The footer thresholds are unchanged: a shard is indexed when its footer is at least `indexMinFooterBytes` **or** it's always indexed (**or** a caller's `should_index` says so).

To index every shard of a pyramid (ctbk's rides), set `indexMinFooterBytes: 0`; no new key needed.

### Python (`pyrmts`)

- `RowGroupIndexConfig.alwaysIndexShards: str | None`, parsed and validated (a Duration string) by `_parse_row_group_index`.
- `shard_rung(cfg, key) -> str | None`: the rung a key was written at, per the config's `keyTemplate` and tiers.
- `always_indexed(cfg, key) -> bool`.
- `row_group_indexer(cfg, sink, *, should_index=None, now=None) -> RowGroupIndexer`: the indexer a config describes (thresholds, `statsCols`, `fillChunkBytes`, and `alwaysIndexShards` composed with any `should_index`). Raises if the config has no `rowGroupIndex` block.

### Engine CLI (`pyrmts_engine`)

Writing commands build their indexer with `row_group_indexer(cfg, sink)`, so `alwaysIndexShards` applies to engine builds with no consumer code.

### TS (`pyrmts`)

- `RowGroupIndexConfig.alwaysIndexShards?: Duration`, same parsing and messages as Python (`fixtures/row-group-index/config-cases.json`).
- `shardRung(cfg, key)`, `alwaysIndexed(cfg, key)`: for a reader's lazy-fill policy (ctbk's api exempts always-indexed keys from its row-group-count threshold until its backfill is done).

### Shared fixture

`fixtures/row-group-index/always-indexed-cases.json`: configs (a `{shard}` template, a single-rung `{tier}`-only template, a hashed template) with keys and the expected rung and verdict, checked by both languages.

## ctbk's adoption

1. Rides configs: `indexMinFooterBytes: 0`; drop the `rides/` rule.
2. `avail-v6.yaml`: `alwaysIndexShards: 1d`.
3. Writers: build the indexer with `row_group_indexer(cfg, sink)`; delete `should_index` / `AVAIL_DAY_RUNG` and `rgi-policy-cases.json`. The api's `minIndexRgs(key)` uses `alwaysIndexed(cfg, key)`.
4. Backfill the day-or-longer shards that aren't indexed yet (`index_keys`), then drop the api's read-side exemption.

## Implementation (final state)

As designed, plus:

- `is_duration` (Python `pyrmts.axis`) / `isDuration` (TS `axis.ts`): the Duration check `alwaysIndexShards` parsing and the rung comparison use (`1run` isn't one).
- `shard_rung` / `shardRung` resolve keys under the config's current `keyTemplate` only. A legacy hashless key of a now-hashed template (`slot_of_any`'s migration shape) has no rung, so it goes by footer size; the fixture's "hashed keys" case records this.
- TS configs carry no `lambda_shards`; `shardRung` doesn't need them, since a template without `{shard}` only allows single-rung tiers (`validate_shard_placeholder` counts `lambda_shards` too), and with `{shard}` the rung is read from the key.
- `row_group_indexer` raises without a `rowGroupIndex` block (`row_group_indexer: the config has no \`rowGroupIndex\` block`).
- Tests: `fixtures/row-group-index/config-cases.json` gained five `alwaysIndexShards` cases (and "all keys" sets it); `always-indexed-cases.json` holds 5 configs / 20 keys, checked by `test_yaml.py::test_always_indexed` and `yaml.test.ts`'s `alwaysIndexed` suite; `test_row_group_indexer_from_config` covers the composed policy; `test_cli.py::test_build_indexes_always_indexed_rungs_at_any_footer_size` builds with `alwaysIndexShards: 2d` and a 1 MiB threshold, and exactly the `4d` shards are indexed. Mutations caught: `>=` → `>` in either language's width comparison, and the indexer dropping `alwaysIndexShards`.
