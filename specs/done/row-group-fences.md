# Row-group fences: seek a sorted shard's row groups instead of scanning them

## Why

A `D1RowGroupIndex` lookup reads every row group of each shard it hits, then checks its stats in SQL. D1 bills rows read, so a lookup costs a shard's row-group count, however few row groups match. ctbk's cold 1-year station request read ~2,370 D1 rows after `bounded-list-shards`; ~1.5k of them were row-group lookups (a 256-day avail tile has ~385 row groups; ctbk's request selects one or two of them).

ctbk sorts avail shards by `(s2_cell, dt)`, so each row group's `s2_cell` max is at most the next one's min, and a station's rows sit in one or two adjacent row groups. A lookup can find them with index seeks instead of a scan.

Prototype (Miniflare, which reports D1 rows read; a synthetic ctbk-like tile of 3,050 cells × 256 days in 2,048-row groups, 382 row groups):

| Lookup | Rows read today | With seeks | Same row groups |
|---|---|---|---|
| 1 station | 385 | 10 | yes |
| 3 values | 385 | 24 | yes |
| 11 values spread across the tile | 385 | 65 | yes |

## Design

### Fences

A column is **fenced** in a shard when the shard has at least `MIN_FENCE_RGS` (8) row groups, every row group has stats for the column, they're all strings or all numbers, and `min₀ ≤ max₀ ≤ min₁ ≤ max₁ ≤ …` in SQLite's order (numbers numerically, strings by UTF-8 bytes, which isn't JS's UTF-16 order). The fill builder checks this from the stats; writers declare nothing. A shard sorted by `(a, b)` usually has `a` fenced; a column can also be fenced by coincidence, which is harmless.

A fenced column's **fences** are its row groups' mins, one row each:

```
pyramid_rg_fences(scope, key, etag, col, lo, rg)  PK (scope, key, etag, col, lo, rg)  WITHOUT ROWID
```

`lo` is untyped, so it keeps the stat's type (text, integer or real), as `r.stats->>…` does. Fences are keyed by the etag of the bytes they describe: a reader only uses fences whose etag is the files row's. So a refill that doesn't write fences (an older writer or api) can't leave stale fences to be used: their etag differs, or they're the same bytes' (and still right).

### The seek

For a value range `[a, b]` of a fenced column, the row groups that can hold a value in it are within `[lo_rg, hi_rg]`:
- `lo_rg`: the last row group whose min is `< a` (0 if none). Every row group before it has max ≤ the next min ≤ that min `< a`.
- `hi_rg`: the last row group whose min is `≤ b`. Every row group after it has min `> b`.

Each is one index seek (`ORDER BY lo DESC, rg DESC LIMIT 1`). The lookup reads the row groups in each span and applies today's predicates to them, so its result is today's result: the spans hold every row group the predicates select.

The seek column is the query's first filter (a values filter's values, merged into at most `MAX_SEEK_RANGES` (16) ranges, or a range filter's `[min, max]`), or, with no filters, the bin column's `[from, to]`. A shard is seeked when it has fences for that column of the query's type (text, or numbers) and enough row groups for the seeks to beat a scan (`n_rgs > SEEK_ROWS_PER_RANGE × distinct values`; see "Implementation" for why values, not ranges). Every other shard is scanned as today. One statement still serves all of a segment's keys.

Values of mixed types, non-finite range bounds, and empty values sets don't seek.

### Fill payload

`RowGroupFill.fences?: string[]`: JSON chunks of `[col, rg, lo]` triples (columns in stats key order, then row groups), split by `fillChunkBytes` like `rowGroups`. Absent when no column is fenced, so fills of unfenced shards are unchanged. Python's `row_group_fill` builds the identical field (`fixtures/row-group-index/golden.json`).

### Opt-in

`D1RowGroupIndex({ fences: true })` writes fences (fills delete a key's fences and insert the fill's, before the files row comes back), drops them with the key, and seeks. Without it, the index behaves exactly as today and ignores `fill.fences`. So a consumer bumps pyrmts, creates the table (`schemaSql()` includes it), then turns fences on, in any order that keeps the table ahead of the flag. Python: `fill_statements(fill, fences=True)`, `D1RowGroupIndexSink(fences=True)`.

## ctbk's adoption

1. Create `pyramid_rg_fences` (`D1RowGroupIndex.schemaSql()`'s new statement; idempotent).
2. Bump the JS (`pyrmts`, `pyrmts-cfw`) and Python pins.
3. `rgIndex(db)`: `new D1RowGroupIndex(db, { …, fences: true })`.
4. Refill indexed shards so they get fences (fills from the new Python writer or the api's lazy fill carry them).
5. Measure rows read for the cold 1-year station request (was ~2,370).

## Implementation (final state)

As designed above, with these specifics and changes:

- **Fills** (`pyrmts`): `fences(rowGroups)` and `MIN_FENCE_RGS` (exported); `rowGroupFill` adds `fences` when non-empty, chunked by the same `jsonChunks` as `rowGroups`. Python: `row_group_index.fences`, `MIN_FENCE_RGS`, `FENCES_TABLE`; `row_group_fill` adds `'fences'` identically (numbers compared as JS numbers, so ints past 2^53 round as `Number(bigint)` does; strings by UTF-8 bytes).
- **Index** (`pyrmts-cfw`): `D1RowGroupIndex` options `fences` and `fencesTable`; `schemaSql()` always includes the fences table (four tables), so creating it doesn't depend on the flag. `fillStatements` with fences: delete files, row groups, fences; insert schema, row groups, fences (`[scope, key, etag, chunk]`); insert the files row last. `drop` deletes fences too.
- **Lookup SQL** with `fences: true`: `fs` (MATERIALIZED: files rows plus `ft`, the `typeof` of one fence of the seek column, probed only when `n_rgs` passes the gate), `v` (the ranges), `sp` (MATERIALIZED: `fs CROSS JOIN v` for shards whose `ft` matches the query type; `lo_rg`/`hi_rg` seeks), then `UNION ALL` of files rows, span row groups (`sp CROSS JOIN row groups … BETWEEN`) and scanned row groups (shards not seeked), each with the scan's predicates. `CROSS JOIN` fixes the join order: without it SQLite scanned `v` per files row and, for the row groups, searched by scope only. `lookup` merges the rows per key (spans can share a row group). If the seek form is over `lookupSqlBytes`, that iteration falls back to the plain scan with the same predicates, before any values merging, so fences never change what a lookup selects.
- **The gate counts distinct values, not merged ranges.** Measured in Miniflare (`n_rgs` from 8 to 382, 1 to 16 ranges, each in its own row group): a seek costs 6 rows per range plus 7; the plain scan `n_rgs` + 3 to 4; a scan from the seek-form statement `n_rgs` + 8. So `SEEK_ROWS_PER_RANGE = 6` is right per range. But 16 merged ranges of spread-out values span the row groups between them: on a 382-row-group shard, 100 spread values read 427 rows and 300 read 468 (vs 386 scanned) under a ranges gate. Gating on distinct values bounds them at 390 (scanned), at the cost of clustered sets over `n_rgs / 6` values, which would have won (300 clustered values: 141 rows, now 390).
- **Rows read**, final (Miniflare, ctbk-like 382-row-group tiles, real fills; `tmp/rg-fence/measure2.mjs`):

  | Lookup | Scan | Fences |
  |---|---:|---:|
  | 1 value | 386 | 13 |
  | 3 values | 386 | 25 |
  | 11 values, spread | 386 | 78 |
  | 30 values, spread (16 ranges) | 386 | 298 |
  | 60 values, spread | 386 | 388 |
  | 60 values, clustered | 386 | 111 |
  | 100 or 300 values | 386 | 390 (scanned) |
  | 1 value × 4 shards | 1,543 | 52 |
  | 4 values, one per shard | 1,543 | 118 |
  | bin range only, bin column unfenced | 386 | 390 (scanned) |

  The seek-form statement's own overhead (about 4 rows per lookup when nothing is seeked) is what a consumer pays with `fences: true` on unfenced shards.
- **Python sink**: `fill_statements(fill, fences=True)`, `D1RowGroupIndexSink(fences=True, fences_table=…)`; `pyrmts-engine --rgi-sink 'd1://<db>[/<scope>]?fences'`.
- **Tests**: `fences` unit tests in both languages; SQLite tests of `fences: true` lookups against scans and the footer path over a 40-row-group shard (values, ranges, bin ranges, boundaries, type mismatches, the gate, statement-length fallback), the query plan, stale etags, an older writer's refill, statement-at-a-time atomicity, `drop`, and a seeded random comparison of seeks and scans (12 synthetic shards with astral and non-ASCII strings, integer and real stats, 480 queries). The golden fixture gains `sorted.parquet` (10 row groups; a `cell` column sorted in UTF-8 order with `U+FFFF` before an astral cell, a cell spanning row groups, a constant column, a column with an all-null row group), and golden statements are `fences: true`'s.
- **Not verified**: `MATERIALIZED` CTEs on production D1 (Miniflare's SQLite supports them; D1's SQLite is recent enough, but check the first lookup's plan or error after enabling).
