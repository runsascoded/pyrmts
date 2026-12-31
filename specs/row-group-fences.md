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

The seek column is the query's first filter (a values filter's values, merged into at most `MAX_SEEK_RANGES` (16) ranges, or a range filter's `[min, max]`), or, with no filters, the bin column's `[from, to]`. A shard is seeked when it has fences for that column of the query's type (text, or numbers) and enough row groups for the seeks to beat a scan (`n_rgs > SEEK_ROWS_PER_RANGE × ranges`). Every other shard is scanned as today. One statement still serves all of a segment's keys.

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
