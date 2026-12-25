# D1 row-group index: serve parquet shards without fetching or parsing their footers

Status: **done** (2026-12-24). `pyrmts`: `RowGroupIndex`, `memRowGroupIndex`, `fillFromStorage`, `rowGroupIndex` / `waitUntil` on the fetch options, `parquetBackend` defaults (`row-group-index.ts`, `fetch.ts`). `pyrmts-cfw`: `D1RowGroupIndex` (`row-group-index.ts`), `ServeOptions.waitUntil`. Adoption by awair and ctbk is theirs (§Adoption).

## Problem

pyrmts' Worker read path (`fetchShardData`) pays, per shard, per request: a `head`, a 64 KiB footer-tail range read, and a full Thrift decode of the footer (O(row groups × columns)), before it can prune row groups and read data. A Worker isolate is short-lived, so the in-memory `MetadataCache` rarely helps. Three consumers built their own D1 cache around this:

| | awair | ctbk | disky |
|---|---|---|---|
| What it stores | the shard's last 64 KiB, in a `footer_bytes` column added to pyrmts' `pyramid_shards` | one row per row group: byte offsets, `cell`/`dt` stats, compact per-column chunk metadata ([`specs/rg-manifest.md`][ctbk-rgm]) | decoded row-group stats of its own path-store sidecars, under an LRU row budget |
| How it plugs in | a `Storage` wrapper serving the tail `getRange` from D1 | its own fetch path, beside pyrmts' | its own reader (not pyrmts shards) |
| Validation | `size_bytes` vs the request's `end` (so still one `head` per shard) | `pyramid_shards.written_at` join, decode failure as a last resort | generation |
| Fill | at write (cascade worker) + backfill | lazily on miss (`waitUntil`), backfill CLI, a 512-row-group floor for churned shards | lazily, with cross-isolate fill claims |
| Measured | ~48 % of query bytes and latency (awair's migration comment) | 4.5 s → 0.47–0.62 s cold; ended `exceededMemory` kills from 7–8 MB footers | |

Lessons recorded by those consumers that this design keeps:
- **Footers can be the whole problem.** ctbk's 245–285 MB shards carry 5.6–6.3k row groups and 7–8 MB footers; hyparquet's object graph is ~10× that, so a few concurrent requests killed the isolate. Caching the footer *bytes* (awair's design) still parses them; only per-row-group rows queried with a predicate avoid it.
- **D1 is never authoritative.** A miss, a stale row or a decode error falls back to the footer path; dropping the tables makes serving slower, never wrong (ctbk §"Non-goals").
- **Size matters.** ctbk's table reached ~5 GB of a 10 GB database before it compacted per-column metadata to `[codec, offsets…]` tuples with names and types taken from a shared schema row.
- **Content-addressed keys orphan rows.** Each rewrite under a hashed template leaves the predecessor's rows behind; ctbk filled its D1 (2026-09-25) before adding an orphan prune.
- **Churned shards aren't worth filling.** Tip shards rewritten every minute would re-fill every minute; ctbk skips shards under 512 row groups.

disky's cache serves disky's own path store, not pyrmts shards, so it is not an adopter; its fill claims and LRU eviction are noted under "Later".

## Design

One row per row group in D1, queried per segment with the request's predicates, rebuilt into a small synthetic `FileMetaData` holding only the candidate row groups, and read with `If-Match` on the etag recorded at fill time. This is ctbk's model, with pyrmts' etag validation instead of `written_at`, a values filter searched in one statement instead of one bind per token, and a fill that is one transaction instead of a sentinel row written last.

### Tables (`D1RowGroupIndex.schemaSql()`)

```sql
CREATE TABLE IF NOT EXISTS pyramid_rg_files (
  scope     TEXT    NOT NULL,  -- '' unless several buckets share one D1
  key       TEXT    NOT NULL,  -- storage key
  etag      TEXT    NOT NULL,  -- the object's etag when its footer was read
  size      INTEGER NOT NULL,
  schema_fp TEXT    NOT NULL,  -- pyramid_rg_schemas.fp
  n_rgs     INTEGER NOT NULL,
  filled_at INTEGER NOT NULL,
  PRIMARY KEY (scope, key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pyramid_rg_schemas (
  fp     TEXT NOT NULL PRIMARY KEY,  -- first 16 hex of the SHA-256 of `schema`
  schema TEXT NOT NULL               -- JSON {schema: SchemaElement[], codecs: [codec per leaf]}
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pyramid_row_groups (
  scope     TEXT    NOT NULL,
  key       TEXT    NOT NULL,
  rg        INTEGER NOT NULL,
  row_start INTEGER NOT NULL,
  num_rows  INTEGER NOT NULL,
  stats     TEXT    NOT NULL,  -- {"col": [min, max], …} for the indexed columns
  chunks    TEXT    NOT NULL,  -- [start, len0, len1, …] (or [[start, len], …]) in leaf order
  PRIMARY KEY (scope, key, rg)
) WITHOUT ROWID;
```

WITHOUT ROWID clusters a shard's row groups on `(scope, key, rg)`, so a lookup reads them as one contiguous range.

- `chunks` holds each column chunk's byte range: it starts at the dictionary page if there is one, else at the first data page, and spans `total_compressed_size`. That's all hyparquet's reader takes from a chunk's offsets (`getColumnRange`); it tells dictionary pages from data pages by their headers, so the synthetic footer sets `data_page_offset` to the start and omits `dictionary_page_offset`. Writers lay a row group's chunks out back to back, so a row group stores its first chunk's start and then each chunk's length; non-contiguous chunks fall back to `[start, len]` pairs. Names, types and codecs come from the schema row; a shard whose codec for a column varies between row groups isn't indexed. A row group is ~5 bytes a column plus its stats.
- ctbk measured the first encoding (`[codec, data_page_offset, total_compressed_size, dictionary_page_offset]` per chunk) on its largest shard: 8,073 row groups, 11 columns, 477 B a row group, ~20% of it the codec spelled out. That prompted moving codecs to the schema row and offsets to lengths, before any consumer filled. Remeasured on the same shard: 152 B a row group, every one in the `[start, …lens]` form; the fill batch is 6 statements carrying ~1.23 MB of row-group JSON (largest bound value 524,161 B), and the schema row is 1,148 B. ctbk's ~1.7M row groups come to ~0.4 GB with keys and overhead. A live D1 fill of that shard (ctbk's dev api Worker, `fillFromStorage`) took one batch and 784 ms end to end (head, footer read and parse, batch); D1 stored 1.05 MB of stats and chunks (130 B a row group), and all 8,073 rows matched ctbk's `rg_manifest` on row spans and `cell` / `dt` bounds. (D1 documents per-statement limits and 30 s per batch call, but no cap on a batch's total size.)
- `stats` covers every flat column with a numeric, string, timestamp or date min/max by default (hyparquet decodes timestamp and date stats to `Date`; the index keeps them as epoch ms, as the footer path's pruning compares them; ctbk found the first version dropped them); `statsCols` restricts it (ctbk would index `dt` and `cell`). A column without indexed stats never prunes on the index path (its row groups are all candidates), where the footer path could prune it.
- Only flat schemas are indexed (pyrmts shards are flat); a nested or misaligned footer is not filled and keeps the footer path.

### Read

`parquetBackend.fetchSegment` (and `fetchShardData` for one key) with a `rowGroupIndex`:

1. One `lookup(keys, query)` per segment, skipping keys the in-memory `metadataCache` holds: one statement, `pyramid_rg_files` for the keys `LEFT JOIN pyramid_row_groups` on `(scope, key)` plus the predicates over `stats` (see Predicates below). The keys are bound as one JSON array (`json_each(?2)`, run once), and each stats column's JSON paths are bound, numbered so each is bound once; terms that would pass D1's 100-bind cap are left out. The plan seeks both primary keys, with no subquery per row group (`SEARCH f USING PRIMARY KEY (scope=? AND key=?)`, `SEARCH r USING PRIMARY KEY (scope=? AND key=?) LEFT-JOIN`; asserted in `row-group-index.sqlite.test.ts`).
2. A key with no files row is a **miss**. A files row exists only beside all of its row groups (see Fill), so no completeness check is needed.
3. A **hit** becomes a synthetic `FileMetaData`: the schema (by fingerprint; a module-level memo, with one extra query per isolate for fingerprints it hasn't seen) and the candidate row groups with their stats. `fetchShardData`'s existing pruning then applies the request's predicates to it as on the footer path, and data ranges are read with `If-Match: <etag>`. A hit with no candidate row groups returns no rows and touches no storage.
4. **Any error on the index path** (a failed lookup, an `EtagConflict` from a rewritten object, a decode error) is passed to the index's `onError` and falls back to the footer path for that key, which then refills it. A footer path that finds the object gone drops its entry.

Invariant: SQL selects a superset of what the JS predicates select (each SQL term passes a row group whose stats are missing or of another type than the value; text compares bytewise, the order parquet writers compute string stats in), so results equal the footer path's; the SQL only bounds how many row-group rows D1 returns.

### Predicates, and what D1 bills

D1 bills rows read, and counts every row a statement scans, a subquery's or a `json_each`'s included. A lookup reads the keys' row groups once each, so its rows read are those row groups (plus a few for the files rows and the keys' `json_each`), whatever the predicates.

- **Bin range and range filters** compare each row group's `[min, max]` (`r.stats->>?N`) with the bounds, inlined as literals. A finite number's literal is `String(v)`, which is `JSON.stringify(v)`, the text the stats JSON holds for a stat of `v`, so SQLite parses both to the same double. Bound doubles aren't safe: D1's SQLite parses some literals an ulp off (about 1 in 20 random doubles, mostly extreme magnitudes; `node:sqlite`'s 3.55 parses all of them exactly). In workerd's D1, a row group with stats `[v, v]` for 3,000 random-bit doubles failed a range filter `[v, v]` with the bounds bound 471 times, and 0 times with them inlined.
- **A values filter** passes a row group iff some value lies in its `[min, max]`. The first version tested that with a correlated `EXISTS (SELECT 1 FROM json_each(?values) …)`, which runs per row group, so D1 billed row groups × values. ctbk measured it on prod D1 on an 8,073-row-group shard: 16,148 rows read for 1 value, 136,889 for 16 and 1,765,543 for 226. `rg_manifest`, which ORs ranges over real columns, 45 values a statement, read 8,076, 8,076 and 48,446. Now the values are sorted and deduped as SQLite compares them (numbers numerically, text bytewise, i.e. UTF-8 order, which isn't JS's UTF-16 order) and inlined as literals in a binary search: nested `iif`s find the first value ≥ the row group's min in log2(n) comparisons, and the row group passes iff its max is ≥ that value. Text with a NUL is inlined as `CAST(X'…' AS TEXT)`; values of mixed types pass every row group, as in the JS pruning. A flat OR chain wouldn't do: D1 caps expression depth at 100, so a chain of 226 values fails, and it costs n comparisons a row group. The search costs log2(n) comparisons, and its depth grows the same way.
- **Statement length.** D1 caps a statement at 100 KB. Past `lookupSqlBytes` (default 90 KB), the largest values filter's neighboring values are merged pairwise into ranges, and the search finds the first range ending at or after the min. This repeats until the statement fits. It selects a superset in one statement, and a filter that won't fit even as one range is left out. 1,242 14-character tokens (ctbk's largest cover) make a 65 KB statement, unmerged.

Measured in workerd's D1, through miniflare, which counts rows read as D1 does (it reproduced ctbk's 136,889 at 137,109). The shard was synthetic: 8,073 row groups, values spread across them.

| values | first version: rows read | now: rows read | now: SQL time | `rg_manifest`'s shape: rows read |
|---|---|---|---|---|
| 1 | 16,149 | 8,077 | 12 ms | 8,074 |
| 16 | 137,109 | 8,077 | 15 ms | 8,074 |
| 226 | 1,806,926 (3.3 s) | 8,077 | 22 ms | 48,444 (6 statements) |
| 1,242 | 9,309,592 (11.2 s) | 8,077 | 26 ms | 226,072 (28 statements) |

Each version selected the same row groups. Tests run `node:sqlite` with D1's limits (`sqlLength` 100,000, `exprDepth` 100).

ctbk then checked `7b19869` on prod D1, read-only. It ran `lookupStatement` with the binds inlined, on its 8,073-row-group `rides/end/1d/1024d/2023-04-09` shard, against real cell tokens:

| values | rows read | `rg_manifest`: rows read | row groups selected |
|---|---|---|---|
| 1 | 8,077 | 8,076 (3 statements) | 2 |
| 16 | 8,077 | 8,076 (3) | 41 |
| 226 | 8,077 | 48,446 (8) | 578 |
| 1,242 | 8,077 | 226,074 (30) | 2,899 |

At every size, `rg_manifest` selected the same set of row groups. The 1,242-value statement was 67.6 KB, unmerged.

### Fill

- On the footer path (a miss, or a fallback), after the footer is decoded and the `head` returned an etag, `fill(key, {etag, size, metadata})` runs through `waitUntil` when given (a Worker's `ctx.waitUntil`), else inline.
- `shouldFill(key, metadata)` (default: always) is where a consumer skips churned shards: a row-group floor (ctbk's 512) or a key pattern (awair's unregistered raw tip).
- A fill is **one `db.batch`** (D1 runs a batch as a transaction): delete the key's row-group rows, `INSERT OR IGNORE` the schema, insert the row groups (`INSERT … SELECT … FROM json_each(?)`, split so no bound value passes `fillChunkBytes`, default 512 KiB, under D1's 2 MB cap), `INSERT OR REPLACE` the files row. Readers never see a partial fill, and concurrent fills serialize, last one winning; a fill from an older etag that lands last costs one conflict and a refill on the next read. (The draft had a per-fill `gen` and a per-read row count against `n_rgs` to survive fills split across batches; a single transaction makes both unnecessary.)
- A writer that has the footer in hand (awair's cascade) calls `fill` directly; `fillFromStorage(index, storage, key)` (a `head` + footer read + `fill`) backs a backfill op or CLI.

### Maintenance

- `drop(keys)` deletes keys' rows.
- `pruneOrphans({ shardsTable, limit })` drops the entries of up to `limit` keys no `pyramid_shards` row references (superseded content-addressed shards; `NOT IN`, so the shards table is read once, not per key), then schemas no files row references. It assumes every indexed key is registered; run it from a cron until it returns no keys.

### API

```ts
// pyrmts
interface RowGroupIndex {
  lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>>
  fill(key: string, file: IndexedFile): Promise<void>
  drop(keys: readonly string[]): Promise<void>
  onError?(e: unknown, phase: 'lookup' | 'read' | 'fill' | 'drop', keys: readonly string[]): void
}
interface IndexedFile { etag: string; size: number; metadata: FileMetaData }
// FetchOptions gains `rowGroupIndex?`; FetchOptionsBase gains `waitUntil?`
// (without it, a fill is awaited after the rows are read);
// parquetBackend(storage, keyTemplate?, defaults?) merges backend-level
// defaults (`rowGroupIndex`, `metadataCache`, …) under each call's options.
memRowGroupIndex({ statsCols?, shouldFill?, onError? })  // reference impl (tests, non-Worker callers)
fillFromStorage(index, storage, key)                     // false (and drops) when the object is gone
indexEntry(metadata, statsCols?) / syntheticMetadata(indexSchema, rowGroups) / fingerprint(text)
compactChunks(ranges) / chunkRanges(chunks)                // [start, len][] ⇄ CompactChunks

// pyrmts-cfw
new D1RowGroupIndex(db, { scope?, statsCols?, shouldFill?, onError?, now?, fillChunkBytes?, lookupSqlBytes?, *Table? })
  .lookup / .fill / .drop / .pruneOrphans / .lookupStatement
D1RowGroupIndex.schemaSql() / .schemaObjects()
// ServeOptions gains `waitUntil?`, passed to fetchSegment.
```

## Adoption

- **awair**: drop the `footer_bytes` wrapper (`cfw/serve/src/index.ts` `wrappedStorage`), the cascade's footer capture and `backfill.ts`; construct `parquetBackend(storage, undefined, { rowGroupIndex })`, pass `waitUntil` to `serveQuery`; `shouldFill` skips the raw tip. Optionally fill from the cascade's writes. Drops a `head` per shard as well as the tail read, and the 2 D1 queries per shard become 1 per segment.
- **ctbk**: replace `gbfs/api/src/rg_manifest.ts`'s read/fill with the index (`statsCols: ['dt', <cellCol>]`, `shouldFill` = its floor), point its backfill op at `fillFromStorage` and its orphan prune at `pruneOrphans`, and drop `rg_manifest*` once refilled. Keeps `fetch_guard.ts` (the footer-parse concurrency cap) for misses.

## Later (not in this spec)

- Python writer-side fill (the engine writes ctbk's big shards; lazy fill and backfill cover them meanwhile).
- LRU eviction under a row budget, and cross-isolate fill claims (disky's footer LRU).
- One lookup across a request's segments instead of one per segment.
- A footer-parse concurrency guard in pyrmts (ctbk's `fetch_guard.ts`).
- `verifySchema` for the index's tables (as `D1ShardIndex` has), and a Python twin of `schemaSql()`.
- Measured numbers from a consumer's prod (the tests count requests, not latency).
- Seeking instead of reading a key's every row group: indexed min/max columns for value-sorted shards (ctbk's rides are sorted by cell, so the row groups holding a value are a contiguous run two `LIMIT 1` seeks could bound). Rows read would fall from the key's row groups to roughly the ones selected; not for shards sorted by time first (ctbk's avail).

## Acceptance

All met, in `js/packages/pyrmts/src/row-group-index.test.ts` (23 tests) and `js/packages/pyrmts-cfw/src/row-group-index.sqlite.test.ts` (38), plus a `serveQuery` `waitUntil` test:

1. Rows served through the index equal the footer path's, over bin ranges, values filters (string, numeric, mismatched types, mixed types, empty, absent column, unsorted and repeated, at row-group bounds, with a quote, with a NUL, NaN, 1,250 strings, 1,250 numbers) and range filters, on a 4-row-group shard; the D1 tests also assert which row groups SQL selects for each query.
2. A hit makes no `head` and no footer read: only data ranges, each with `If-Match`; a hit with no candidates makes no storage request.
3. Rewriting a shard: the next read conflicts, falls back, serves the new rows and refills with the new etag.
4. Row groups without a files row are a miss; a fill is one batch, and a small `fillChunkBytes` splits its INSERT without changing the rows.
5. The lookup seeks both primary keys, with no subquery per row group (`EXPLAIN QUERY PLAN`); `pruneOrphans` removes exactly the unregistered keys, then unreferenced schemas.
6. Chunks are stored as `[start, …lens]` equal to the footer's ranges; a dictionary-encoded column reads from its dictionary page through the index; a column whose codec varies between row groups isn't indexed.
7. A TIMESTAMP-typed bin column prunes through SQL as an INT64 one does.
8. Every query runs within D1's statement length and expression depth limits. Text values are searched in UTF-8 order: a JS-order sort fails the test. Past `lookupSqlBytes`, values merge into ranges, still one statement: the 4 values select row groups [0, 3], 2 ranges still select [0, 3], and 1 range or none selects all 4. Rows still equal the footer path's.

[ctbk-rgm]: https://github.com/hudcostreets/ctbk.dev/blob/main/specs/rg-manifest.md
