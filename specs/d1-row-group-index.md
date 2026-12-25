# D1 row-group index: serve parquet shards without fetching or parsing their footers

Status: **spec** (2026-12-24). Implementation in progress.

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

One row per row group in D1, queried per segment with the request's predicates, rebuilt into a small synthetic `FileMetaData` holding only the candidate row groups, and read with `If-Match` on the etag recorded at fill time. This is ctbk's model, with pyrmts' etag validation instead of `written_at`, and bound JSON arrays instead of one bind per token.

### Tables (`D1RowGroupIndex.schemaSql()`)

```sql
CREATE TABLE IF NOT EXISTS pyramid_rg_files (
  scope     TEXT    NOT NULL,  -- '' unless several buckets share one D1
  key       TEXT    NOT NULL,  -- storage key
  etag      TEXT    NOT NULL,  -- the object's etag when its footer was read
  size      INTEGER NOT NULL,
  schema_fp TEXT    NOT NULL,  -- pyramid_rg_schemas.fp
  gen       INTEGER NOT NULL,  -- this fill's id; every row-group row carries it
  n_rgs     INTEGER NOT NULL,
  filled_at INTEGER NOT NULL,
  PRIMARY KEY (scope, key)
);
CREATE TABLE IF NOT EXISTS pyramid_rg_schemas (
  fp     TEXT NOT NULL PRIMARY KEY,  -- sha-256 prefix of `schema`
  schema TEXT NOT NULL               -- JSON of the footer's SchemaElement[]
);
CREATE TABLE IF NOT EXISTS pyramid_row_groups (
  scope     TEXT    NOT NULL,
  key       TEXT    NOT NULL,
  rg        INTEGER NOT NULL,
  gen       INTEGER NOT NULL,
  row_start INTEGER NOT NULL,
  num_rows  INTEGER NOT NULL,
  stats     TEXT    NOT NULL,  -- {"col": [min, max], …} for the indexed columns
  chunks    TEXT    NOT NULL,  -- [[codec, data_page_offset, total_compressed_size, dictionary_page_offset|null], …] in leaf order
  PRIMARY KEY (scope, key, rg)
);
```

- `chunks` holds only what hyparquet's reader uses (`getColumnRange`, `codec`); column names and types come from the schema row. A row group is ~25 bytes a column plus its stats.
- `stats` covers every flat column with a numeric or string min/max by default; `statsCols` restricts it (ctbk would index `dt` and `cell`).
- Only flat schemas are indexed (pyrmts shards are flat); a nested or misaligned footer is not filled and keeps the footer path.

### Read

`parquetBackend.fetchSegment` (and `fetchShardData` for one key) with a `rowGroupIndex`:

1. One `lookup(keys, predicates)` per segment. SQL: `pyramid_rg_files` for the keys, `LEFT JOIN pyramid_row_groups` on `(scope, key, gen)` plus the predicates, and a per-key count of the fill's rows. Keys and each values-filter's values are bound as one JSON array each (`json_each(?)`), so a statement uses a handful of binds whatever the cover width.
2. A key with no files row, or whose row count ≠ `n_rgs` (a fill in progress, or two fills interleaved), is a **miss**.
3. A **hit** becomes a synthetic `FileMetaData`: the schema (by fingerprint, memoized per isolate) and the candidate row groups with their stats. The existing `selectRowGroupRuns` then applies the request's predicates to it exactly as on the footer path, and data ranges are read with `If-Match: <etag>`. A hit with no candidate row groups returns no rows and touches no storage.
4. **Any error on the index path** (an `EtagConflict` from a rewritten object, a fingerprint mismatch, a decode error) falls back to the footer path for that key, which then refills it. A footer path that finds the object gone drops its rows.

Invariant: SQL selects a superset of what the JS predicates select (each SQL term passes a row group whenever its stats are missing or of another type than the value), so results equal the footer path's byte for byte; the SQL only bounds how many row-group rows D1 returns.

### Fill

- On the footer path (a miss, or a fallback), after the footer is decoded and the `head` returned an etag, `fill(key, {etag, size, metadata})` runs through `waitUntil` when given (a Worker's `ctx.waitUntil`), else inline.
- `shouldFill(key, metadata)` (default: always) is where a consumer skips churned shards: a row-group floor (ctbk's 512) or a key pattern (awair's unregistered raw tip).
- Order: delete the key's files row and row-group rows, upsert the schema; insert the row-group rows (multi-row `INSERT`s, batched); write the files row **last**. A reader mid-fill sees no files row (a miss); two fills of different versions interleaving fail the count check (a miss), never mix.
- A writer that has the footer in hand (awair's cascade) calls `fill` directly; `fillFromStorage(index, storage, key)` (a `head` + footer read + `fill`) backs a backfill op or CLI.

### Maintenance

- `drop(keys)` deletes keys' rows.
- `pruneOrphans({ shardsTable, limit })` deletes the rows of keys no `pyramid_shards` row references (superseded content-addressed shards), `limit` keys a call; run it from a cron.

### API

```ts
// pyrmts
interface RowGroupIndex {
  lookup(keys: string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>>
  fill(key: string, file: IndexedFile): Promise<void>
  drop(keys: string[]): Promise<void>
}
interface IndexedFile { etag: string; size: number; metadata: FileMetaData }
// FetchOptions gains `rowGroupIndex?`; FetchOptionsBase gains `waitUntil?`;
// parquetBackend(storage, keyTemplate?, defaults?) takes backend-level defaults
// (`rowGroupIndex`, `metadataCache`, `initialFetchSize`).
memRowGroupIndex()  // in-memory reference impl (tests, non-Worker callers)
fillFromStorage(index, storage, key)

// pyrmts-cfw
new D1RowGroupIndex(db, { scope?, statsCols?, shouldFill? })
  .schemaSql() / .lookup / .fill / .drop / .pruneOrphans
// ServeOptions gains `waitUntil?`, passed to fetchSegment.
```

## Adoption

- **awair**: drop the `footer_bytes` wrapper (`cfw/serve/src/index.ts` `wrappedStorage`), the cascade's footer capture and `backfill.ts`; construct `parquetBackend(storage, undefined, { rowGroupIndex })`, pass `waitUntil` to `serveQuery`; `shouldFill` skips the raw tip. Optionally fill from the cascade's writes. Drops a `head` per shard as well as the tail read.
- **ctbk**: replace `gbfs/api/src/rg_manifest.ts`'s read/fill with the index (`statsCols: ['dt', <cellCol>]`, `shouldFill` = its floor), point its backfill op at `fillFromStorage` and its orphan prune at `pruneOrphans`, and drop `rg_manifest*` once refilled. Keeps `fetch_guard.ts` (the footer-parse concurrency cap) for misses.

## Later (not in this spec)

- Python writer-side fill (the engine writes ctbk's big shards; lazy fill and backfill cover them meanwhile).
- LRU eviction under a row budget, and cross-isolate fill claims (disky's footer LRU).
- One lookup across a request's segments instead of one per segment.
- A footer-parse concurrency guard in pyrmts (ctbk's `fetch_guard.ts`).

## Acceptance

1. Rows served through the index equal the footer path's, over bin ranges, values filters and range filters, on a multi-row-group shard (core, `memRowGroupIndex`; cfw, `D1RowGroupIndex` on `node:sqlite` with the real DDL).
2. A hit makes no `head` and no footer read: only data ranges, each with `If-Match`.
3. Rewriting a shard: the next read conflicts, falls back, serves the new rows and refills.
4. A fill missing its files row, or with a short row count, is a miss.
5. The lookup seeks the `(scope, key)` primary key (`EXPLAIN QUERY PLAN`); `pruneOrphans` removes exactly the unreferenced keys.

[ctbk-rgm]: https://github.com/hudcostreets/ctbk.dev/blob/main/specs/rg-manifest.md
