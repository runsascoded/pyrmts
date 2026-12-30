# Index large footers when shards are written; refuse to parse them at serve time

## Context

The D1 row-group index (`specs/done/d1-row-group-index.md`) lets a Worker serve a shard without fetching or parsing its footer. It is filled lazily: a miss takes the footer path, which parses the whole footer and then fills the index via `waitUntil`. That keeps a Worker exposed to the footers the index exists to avoid. ctbk's big shards have 5–8k row groups and 5–8 MB footers; hyparquet's object graph is ~10× that, and two concurrent parses killed a 128 MB isolate (`exceededMemory`, every in-flight request lost).

ctbk worked around it with `fetch_guard.ts`: one footer parse per isolate at a time. Workers can't wake one request from another's promise (a cross-request resolution 1101s the waiter), so waiters poll a timer every 150 ms. That serialized small footers behind each other too. On 2026-12-30 a cold 1-year station chart spent 150–280 ms of a ~620 ms request waiting on it, until ctbk exempted objects ≤ 4 MiB (`34c0b7f3`). The global lock remains for big files and is still a bad design. The root issue is that serving can meet a big footer that isn't indexed at all. On 2026-12-30, ctbk had 924 registered shards over 4 MiB with no index entry; it is backfilling them.

Owner decision (2026-12-30): large footers must be indexed at construction time, as part of pyrmts' design, with "large" and the related thresholds configurable. Serving should treat a large unindexed footer as an error state, not something to parse under a lock.

## Requirements

### Write time (Python)

- A Python twin of `D1RowGroupIndex`'s fill: from a written shard's `pyarrow.parquet.FileMetaData` (which the writer already holds), produce exactly the rows the TS fill writes:
  - the schema row (fingerprint, names, types, codecs);
  - one row per row group (row span, `[start, …lens]` chunk ranges or `[start, len]` pairs, stats for `statsCols`);
  - the files row (key, etag, size, `n_rgs`, `filled_at`).
  - Same `fillChunkBytes` splitting, same one-transaction batch.
- The etag is the object store's etag after the upload (R2 returns it on put; multipart etags as R2 reports them), so a read's `If-Match` succeeds.
- Sinks, mirroring `ShardIndex` (`pyrmts_engine/shard_index.py`):
  - D1 REST, for writers that hold a D1 write token;
  - an injectable `post`, for writers that go through a consumer's proxy;
  - an in-memory sink, for tests.
  - ctbk's Lambda and Batch engine write D1 only through the api worker's registry proxy; ctbk adds an op that accepts the precomputed batch.
- Hook every pyrmts writer path, so a shard that needs an index entry has one before it is registered (or in the same batch as its `pyramid_shards` row when both go to D1). Readers that list the registry should then never see a large shard without its index rows:
  - the engine's consolidate/fill;
  - `pyrmts_ops`' Lambda tick;
  - `fsck`-style backfills.
- `shouldIndex(key, metadata)`: always true when the footer is large (below). Optionally true for smaller shards, where a consumer wants index hits on hot, stable tiles (ctbk indexes day-or-longer `avail` tiles regardless of size). Never for churned tip shards that aren't large.

### Serve time (TS)

- A `maxFooterBytes` option on `fetchShardData` / `parquetBackend`. The cold path's first read is the 64 KiB tail, whose last 8 bytes give the footer length. When the key missed the index and the footer is longer than `maxFooterBytes`, throw a typed `FooterTooLarge` (key, footer bytes, cap) before decoding.
  - No extra round trip.
  - Footers within the cap parse as today, concurrently, without any lock.
- `pyrmts-cfw`'s serve path maps `FooterTooLarge` to a 503 with `Retry-After`, plus an `onError` phase (`'footer-too-large'`) a consumer can alert on.
- A consumer may still `fillFromStorage` such a key out of band, e.g. a backfill op, one call at a time. That is the only place a large footer is parsed in a Worker, and it never runs on a user request.

### Hyperparameters, and the invariant between them

| name | where | meaning |
|---|---|---|
| `indexMinFooterBytes` (or `indexMinRowGroups`) | write | a shard at or above it is always indexed at write time |
| `maxFooterBytes` | serve | an unindexed footer above it is refused, not parsed |
| `statsCols` | both | the columns whose min/max the index stores (ctbk: `dt` + the cell column) |
| `fillChunkBytes` | both | max bytes per bound JSON value in a fill (D1's 2 MB cap) |

- Invariant: `indexMinFooterBytes ≤ maxFooterBytes`, so anything serving refuses was required to be indexed when written. Check it where both are configured, e.g. a pyramid config validator, and document it for consumers who split write and serve config across languages.
- Footer bytes is the quantity that predicts parse memory. File size is only an upper bound; row groups × columns is a proxy. The writer knows the exact footer length (it is in the file), so prefer bytes.

### Golden cross-language test

- One fixture parquet (a few row groups, a dictionary-encoded string column, a timestamp column, two codecs if the encoder allows) indexed by both the TS fill and the Python twin, into SQLite. The tables must be identical, and a TS `lookup` against the Python-filled tables must return the TS-filled result.

## Implementation notes

- Python `schemaSql()` twin: `verifySchema` / `d1 verify` already expects the index tables in ctbk (pyrmts `bd92455+`). Share the SQL text, e.g. a JSON or SQL file both packages read, rather than duplicating it.
- pyarrow exposes per-row-group `column(i).data_page_offset`, `dictionary_page_offset`, `total_compressed_size`, `statistics.min/max`, `compression`, and physical/logical types. Match hyparquet's interpretation, as the TS fill does:
  - chunk start = the dictionary page if present, else the first data page;
  - timestamps and dates as epoch ms;
  - strings compared bytewise.
- The fill's `filled_at` comes from an injectable clock, for golden tests.
- Content-addressed keys: the writer indexes the new key; `pruneOrphans` still drops rows for superseded keys.

## Acceptance

- The Python fill and the TS fill produce identical tables for the golden fixture; TS reads the Python-filled index.
- Engine and Lambda-tick writes leave every shard over `indexMinFooterBytes` indexed before it is registered, shown in a test with the in-memory sink.
- `fetchShardData` with `maxFooterBytes` throws `FooterTooLarge` on an unindexed large footer without decoding it (a test asserting no footer-range read beyond the initial tail), and parses one under the cap as before.
- Docs: README section on the two thresholds and their invariant.

## ctbk adoption (ctbk's work, after a dist/wheel release)

- Registry proxy op accepting a precomputed fill batch (`rgi_put`).
- The Lambda (`ctbk/pyramid_cascade/lambda_exec.py`) and the Batch engine images pass a proxy sink.
- api: set `maxFooterBytes`, map `FooterTooLarge` to 503 + a health alert; delete `fetch_guard.ts`'s slot and its 150 ms poll.
- Keep `rgi backfill` for migrations.

## Implementation (final state)

Implemented in pyrmts; ctbk adoption pending (below). Where it differs from the requirements above:

- **The Python twin decodes footer bytes, not pyarrow's `FileMetaData`.** The fill must equal what a Worker builds from hyparquet's view of the footer, and pyarrow's view differs (codec names, deprecated stats fields, logical-type spelling). So `pyrmts.row_group_index` decodes the footer's Thrift as hyparquet does (`parquetMetadata`, `convertMetadata`: BOM-stripping `TextDecoder`, truncating bigint division for µs/ns timestamps, decimals, float16, unsigned ints, invalid dates), and serializes JSON as `JSON.stringify` does (number layout, integer-like keys first, split lengths in UTF-16 units). Decoding bytes also covers shards found on storage (reconcile, adopt, backfills), which read only the footer (`get_range`). Decoding an 8k-row-group, 7.7 MB footer takes ~1.1 s; TS and Python fills of it are equal.
- **One wire format: `RowGroupFill`** (`rowGroupFill` in `pyrmts`, `row_group_fill` in Python): `{key, etag, size, schema, fp, nRgs, filledAt, rowGroups}`. `D1RowGroupIndex.fill` is now `rowGroupFill` → `put(fill)`; a proxy that receives a fill calls `put(fill)`, which checks `fp` against the schema. `fillStatements(fill)` / Python `fill_statements(fill, scope=…)` give the SQL.
- **Batch order**: the files row is deleted first and written last. A D1 REST batch isn't documented as a transaction, so a batch that runs partway leaves the key a miss (footer path), never a files row over partial row groups.
- **Hooks are at the storage layer.** `IndexingStorage(storage, RowGroupIndexer(sink, …))` indexes every parquet `put` / `put_if_match` whose footer the policy wants, before returning, so before the caller registers it. That covers the engine, consolidation and the Lambda tick, which all write through `pyramid.storage`. Paths that register without putting index explicitly: `put_shard`'s content-addressed "already there" case (`index_written`), gc's `adopt_unregistered` (`index_written`), and `reconcile_registrations` (`index_stored`; a shard that fails to index stays unregistered until the next tick). Backfills: `index_keys(storage, keys)`.
- **`should_index(key, footer_bytes)`**, not `(key, metadata)`. `indexMinRowGroups` isn't implemented (footer bytes is the predictor, as noted above).
- **Etags**: `put` / `put_if_match` now return the stored object's etag (S3/R2: the put response's, unquoted; Mem/Fs: MD5). pyrmts writers use single-part puts, so the etag is the MD5 the R2 binding reports.
- **Shared SQL**: `golden.json` holds `schemaSql`, and both packages' tests assert their DDL equals it. The packages ship separately (JS dist branch, Python subdirectory installs), so neither reads a shared file at runtime.
- **Config**: an optional `rowGroupIndex` block (`indexMinFooterBytes`, default 1 MiB; `maxFooterBytes`; `statsCols`; `fillChunkBytes`), parsed by both YAML parsers, which check the invariant. `fixtures/row-group-index/config-cases.json` holds both parsers to the same accepted blocks and error messages. Split configs use `checkFooterThresholds` / `check_footer_thresholds`.
- **Engine CLI**: `pyrmts-engine --rgi-sink <d1://db[/scope] | module:attr | none>` (env `PYRMTS_RGI_SINK`). The writing commands (`build`, `canonicalize`, `adopt`) wrap storage in `IndexingStorage` when the config has a `rowGroupIndex` block, and refuse to run without a sink (`none` opts out explicitly).
- **Serve**: `maxFooterBytes` on `FetchOptions` (so on `fetchShardData` and `parquetBackend` defaults). The tail read is reused for the parse, so a footer within the tail costs no extra read. The cap applies to every cold footer parse: misses, fallbacks, and index outages. `serveQuery` maps `FooterTooLarge` to a 503 with `retry-after` (`footerRetryAfterSeconds`, default 60). `fillFromStorage` is uncapped.

### Tests

- `js/packages/pyrmts-cfw/src/row-group-index.golden.test.ts` builds `fixtures/row-group-index/golden.json` from `fixture.parquet` (`make_fixture.py`: 3 row groups; SNAPPY and uncompressed, since hyparquet decodes ZSTD only with an extra decompressor; dictionary strings, ms/µs timestamps, date32, int64 past 2^53, float32/64 edge values, decimal, uint32, a BOM string, binary, bool, an all-null row group; a numeric column name). It covers 4 cases, including a `fillChunkBytes` that only UTF-16 counting packs. Lookups over tables built from the golden statements must select the same row groups as TS-filled tables, and serve the same rows. `python/pyrmts/tests/test_row_group_index.py` asserts the Python fill, the statements and the DDL equal the golden.
- `python/pyrmts_engine/tests/test_row_group_index_writes.py`: the engine build and an extension-fill tick (written and reconciled shards) index each shard before registering it, with matching etag and size.
- `maxFooterBytes` (`row-group-index.test.ts`) asserts the exact reads: over the cap, only the tail.

### ctbk adoption

As above, with the names as built:

- `rgi_put` proxy op: `D1RowGroupIndex.put(fill)` on the posted `RowGroupFill` (one `db.batch`).
- Lambda (`_build_context`) and Batch: wrap storage in `IndexingStorage(storage, RowGroupIndexer(PostRowGroupIndexSink(post), stats_cols=…, should_index=…))`. For Batch, set `PYRMTS_RGI_SINK=<module:attr>` to a zero-arg factory returning that sink, and add the `rowGroupIndex` block to the config.
- api: `maxFooterBytes` from the config's `rowGroupIndex`; alert on `onError` phase `'footer-too-large'`; delete `fetch_guard.ts`'s slot.
- The api cron registers Lambda-written shards. Those are indexed at the put, before the cron can see them, so the cron needs no change.
