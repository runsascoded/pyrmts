# Multi-scan intervals at fleet scale: streaming output, key-range parallelism, one-scan append

Status: **done** (2026-12-02). Phase 1 landed and was accepted on 2026-10-08, and disky switched over on 2026-10-09 (see "Phase 1 — landed"). Phase 2 landed on 2026-10-09 as `pyrmts.runs` (see "Phase 2 — landed"), and disky's daily append adopted it the same day. It is accepted on real data: a disky compaction is md5-equal to a full rebuild (see "Phase 2 — real data"). Origin: disky's static name search.

## Origin

disky (`runsascoded/disky`, branch `ch-store`) rebuilt a GCS fleet's full version history: 70 daily scans → 1,153,480,980 opened and 545,152,608 closed versions. That took 38 min on 32 spot Batch tasks, and the result is equal to an independent ClickHouse build on every scan. It uses pyrmts' gaps-and-islands kernel (`pyrmts_engine.multiscan_duckdb._intervals_sql`), but had to **restate** it in `cloud/src/dt_cloud/static_names.py` (`islands_sql`, pinned to pyrmts by `test_islands_equal_pyrmts`), because:

1. `consolidate_parquet_duckdb` returns an in-memory `MultiScan` (`to_arrow_table()`), and `scan_digest` reads each scan whole (`pq.read_table`). Neither fits 1.15B rows.
2. Parallelism needs the key space cut into ranges, with each range built independently (256 ranges → 32 tasks). pyrmts has no notion of this.
3. The daily job appends **one** scan to existing intervals. pyrmts only consolidates a full scan list.
4. The job image ships `pyrmts` but not `pyrmts-engine` (or its polars dependency), and the kernel lives in the engine package.

pyrmts already has the matching policy layer: `multiscan seal` with `scheme: exponential` (Bentley–Saxe / LSM leveling). What's missing is this mechanism underneath it, at scale.

## Phase 1 — the interval kernel as a streaming, partitionable, appendable library API

### 1.1 Public kernel, no heavy dependencies
- Export the gaps-and-islands SQL builder publicly, from a module importable with only `duckdb` (no polars/pyarrow-heavy engine imports). That means core `pyrmts` with an optional `duckdb` extra, or a slim `pyrmts-engine[duckdb]`. Pick one; disky's job image will depend on it, and disky then deletes `islands_sql`.
- Inputs are generic: a `long` relation `(__scan, *key_cols, *state_cols)`. The kernel must not depend on a `Pyramid`. The `Pyramid`-based `_cols` stays a thin adapter on top.
- **Change columns vs carried columns.** A run should be able to open only when the *change* columns differ, while *carried* columns ride along with a stated policy (`first` | `last` within the run).
  - disky needs this now: name answers depend only on `size`/`n_files`, but rows also carry `last_read` / mean-mtime, which churn daily and inflate versions.
  - The default (all state columns are change columns) is today's behavior.
  - If the carried policy is `last`, appending a scan rewrites the carried values of open runs. Document that.
- Optional sort: the final `ORDER BY` stays opt-in, because disky re-sorts downstream and the sort is the expensive part.

### 1.2 Streaming output
- `write_intervals(con, sources, key_cols, state_cols, out, *, row_group_size, sort=None, ...)` runs `COPY (...) TO 'out.parquet'`, never materializing in Python.
- Per-scan digests are computed in DuckDB (an order-insensitive aggregate hash over the canonical row encoding), not by `pq.read_table`.
- **Scan index → observation stamp.** Optionally map `__scan_lo/__scan_hi` to `(vf, vt)` stamps: `vf` is the run's first scan's stamp; `vt` is the stamp of the first scan *after* the run, or an `OPEN` sentinel if the run is still open at the last scan. disky stores `[vf, vt)` this way, and readers filter `vf ≤ D < vt`.

### 1.3 Key-range partitioning
- `plan_ranges(sources, key_cols, k)` returns `k` contiguous, disjoint key ranges of roughly equal row count, from a sample or histogram of the newest scan. It is deterministic (same inputs → same ranges) and serialized as JSON.
- `write_intervals(..., range=r)` builds one range: every scan's read is predicate-pushed to the range, so ranges run in independent processes or machines. The union of the range outputs is exactly the full build.
- disky's reference: `static_names.py` `ranges` + `intervals` (256 ranges over `(depth, path)`).

### 1.4 One-scan append
- `append_intervals(prev, new_scan, ...)` takes the previous interval files and one new scan, and writes the next interval files.
  - Closed runs are copied unchanged. Only open runs (`scan_hi == last`) can extend or close; keys new in the scan open runs.
  - Its output is **byte-identical** to a full rebuild over all scans. disky already tests this property (`append` vs rebuild, md5-equal on real ranges).
  - It also emits the scan's **delta**: rows opened and closed by that scan, which is what downstream daily deltas consume.
- Per range, like 1.3.

### Acceptance
- disky's `static-names` intervals stage switches to the pyrmts API with no restated kernel. It must produce byte-identical outputs on generation `2026-10-08` (per-range md5) and keep `append == rebuild`.
- pyrmts' own tests: the Python fold stays the oracle for the kernel; add change/carried coalescing, range-union-equals-whole, and append-equals-rebuild.

### Phase 1 — landed

`pyrmts.intervals` in **core** `pyrmts`, with a new `pyrmts[duckdb]` extra. It imports only pyarrow (and duckdb at call time): no polars, no engine, no `Pyramid`. disky's job image can depend on `pyrmts[duckdb]` alone.

- **1.1 Kernel:** `islands_sql(long_sql, key_cols, state_cols, *, carried=None, scan_col='__scan', order=False)`. Output `(*key_cols, *state_cols, __scan_lo, __scan_hi)`. `carried={col: 'first' | 'last'}` columns never open a run; values via `arg_min` / `arg_max` over the scan index. Change columns use `any_value` (equal within a run). `order=True` appends `ORDER BY key_cols, __scan_lo`; off by default. `long_sql(sources)` builds the `__scan` union. `pyrmts_engine.multiscan_duckdb._intervals_sql` is now a thin adapter (kernel + the `Pyramid`'s canonical sort), and its byte-identity tests against the Python fold pass unchanged.
- **1.2 Streaming output:** `write_query(con, sql, out, schema, *, row_group_size, sort, compression, dictionary)` streams DuckDB batches into `write_exact_row_groups` (disky's `write_sorted`, lifted): exact row groups, so bytes depend only on rows. Stamps: `stamped_sql(runs, key_cols, state_cols, stamps, open_stamp)` → `(*keys, vf, vt, *state)`. Digests in DuckDB: `relation_digest(con, sql, cols)` and `interval_digests(con, table, open_cols, close_cols, open_stamp)` (disky's per-stamp opened/closed format; `md5_number_upper` over `col::VARCHAR` joined by `|`). Not done: `consolidate_parquet_duckdb` still builds an in-memory `MultiScan` with pyarrow digests; it is the small-scale `Pyramid` path, and fleet scale now goes through `pyrmts.intervals`.
- **1.3 Ranges:** `plan_ranges(footers: [(FileMetaData, weight)], range_cols, k, *, floor=None)`, generalized from disky: a row group is a cut candidate when every range column but the last is constant in it. Footer fetching stays the caller's (disky reads GCS footers with two ranged reads). `key_range_pieces(range_cols, lo, hi)` → conjunctive predicates for any number of columns; read each piece separately and `UNION ALL`, so each prunes by row-group stats.
- **1.4 Append:** `append_intervals(con, prev, new, key_cols, state_cols, stamp, open_stamp, *, carried=None)` creates the next intervals table (prev's column order) and returns `(opened, closed)`. `delta_sql(table, stamp)` gives the scan's delta (`op` = 1 opened, −1 closed). Carried `last` rewrites the carried values of continuing open runs (documented). Refuses a stamp at or below the intervals' newest `vf`.

**Verified against disky's code** (scratch harness, not committed): disky's own fixture (`cloud/tests/test_static_names.py`, v1 + v2 scans) run through disky's `plan_ranges` / `build_range` / `digests` / `append_range` vs the same stages composed from `pyrmts.intervals`. Ranges JSON equal at k = 1, 4, 7; every per-range interval file **md5-equal**; digests equal; appended intervals and delta files md5-equal. disky keeps its per-scan source parsing (`V1_SELECT` / `V2_SELECT` / `MERGED`) and swaps its `Piece`s for `key_range_pieces` predicates.

**Tests:** `pyrmts/tests/test_intervals.py` (13): kernel vs a sequential-ingest oracle with no / `first` / `last` carried columns, carried columns never opening a run, argument checks, `key_range_pieces` vs brute force (union exact, pieces disjoint), `key_range_terms` structure + ClickHouse rendering, plan-ranges contiguity + determinism + range-union byte-identical to a whole build, append byte-identical to a rebuild (all three carried modes) with exact delta, exact row groups independent of batch chunking, digests order-insensitive and split-additive. Python 466 passed; the core suite also passes on pyarrow 21 without polars.

**Acceptance — met (disky `ch-store` 98ec30a4, on pyrmts 4365396):** `static-names` intervals / append run on `pyrmts.intervals`. Real generation `2026-10-08`: `ranges.json` md5-equal; full rebuilds of 12 ranges (incl. r0, r255, and the largest, r41 at 63.4M rows) md5-equal to the stored intervals, hist and digests; appending 10-08 byte-identical to the rebuild on all 12 (6 with real churn, e.g. r85 294,864 opened / 290,697 closed). disky's coalesced intervals (`2026-10-08c`, versions only on `size` / `n_files` change) are reproduced md5-equal by `islands_sql` over just those two state columns (no `carried` needed). disky deleted `islands_sql` and `test_islands_equal_pyrmts`.

**Follow-ups from the integration:**
- `key_range_terms` returns the pieces as structured `(column, op, value)` conjunctions; `key_range_pieces(..., ident=, lit=)` renders them, with `ident_clickhouse` / `lit_clickhouse` (backslash-escaping) alongside DuckDB's defaults. disky can drop its `Piece`.
- `islands_sql` projects its input to `(scan, *key_cols, *state_cols)` explicitly. On DuckDB 1.5.5 the optimizer already pruned unused columns through `SELECT *` and the `long_sql` union (identical `EXPLAIN`), so this is robustness, not a memory fix.
- Memory: DuckDB exceeded `memory_limit` on wide 70-scan unions (disky: 59 GB RSS at a 36 GB limit; OOM under a 30 GB cgroup at 16 GB). Documented on `islands_sql`: run under a hard cap and size ranges to fit it. The plan has two full `WINDOW` sorts plus a hash aggregate; which operator overshoots is not yet measured.
- `append_intervals` documents that `prev` is read three times (newest `vf`, open rows, full copy), so callers should materialize remote or computed `prev`.

## Phase 2 — sorted-run merge (after disky's daily deltas exist)

disky's daily updates add a small sorted delta per scan and merge deltas under a tiered (binary-counter) policy. That's the same shape as `scheme: exponential` and as `engine-incremental-consolidation.md` Direction 1 (k-way merge of already-sorted shards):

- **Mechanism:** a streaming k-way merge of parquet runs that share a sort key. Resident memory is about one row group per input plus one output row group. It takes the output row-group size and an optional per-group sidecar `(min, max, offset, length, rows)`.
- **Combine hook for equal keys:**
  - disky: delta *close records* (`vt` set) override the base's open rows.
  - pyrmts engine consolidation: disjoint inputs (no-op), possibly zero-decode row-group concatenation (the existing design card).
- **Policy:** reuse the Bentley–Saxe scheme from `MultiScanPolicy` to decide which runs merge when.

### disky's formats (`daily-append` 0e899147, `specs/static-daily-append.md` "Formats")

- Runs share the base's schema and sort key. Suffix rows `(s, depth, path, usr, vf, vt, size, n_files)`, sorted `(s, path, usr, vf)` in code-point order, 8,192-row groups, zstd, `vt` = 2106-01-01 while open, one file per three-character prefix, plus a per-row-group sidecar `(file, rg, s_min, s_max, offset, length, rows)`.
- No `op` / tombstone column. Identity `(s, path, usr, vf)` is unique within a run. A **close record** is the version's row with `vf` before the run and `vt` = the closing scan.
- **Combine:** for equal identity keep the smallest `vt`; other columns are equal by construction. Commutative and associative, since `vt` moves once (OPEN → scan).
- Version delta (`cdelta`): `(depth, path, usr, vf, vt, size, n_files, op)`, sorted `(depth, path, usr, vf, op)`, 65,536-row groups; combines on `(depth, path, usr, vf)`, min `vt`, `op` = 1 if the version opened inside the merged span (= max `op`).
- Catalog cells `(q, bucket, vf, b, o)` sorted `(q, bucket, vf)`: a union; the per-`q` header row `(q, '', 0, …)` comes from the newest tier.
- Tiering: a binary counter; immutable `manifests/<D>.json` list the runs oldest first. The policy stays disky's.

### Phase 2 — landed

`pyrmts.runs` in core `pyrmts` (pyarrow only: no numpy, no duckdb, no engine).

- `merge_sorted(inputs, key, *, identity=None, reduce=None)`: inputs are iterables of record batches, each sorted by `key`, oldest first. Output is one batch stream sorted by `key`. `identity` (default `key`) must be a prefix of `key`; rows with equal identity, within or across inputs, reduce to one row:
  - `None`: no reduce (all rows; ties ordered by input);
  - `{col: 'min' | 'max'}`: those columns aggregated; every other column must agree, else `ValueError` naming the identity and values;
  - `'newest'`: the newest input's row (catalog headers).
- Streaming: per input, one batch at a time. The frontier is the smallest last-identity among unexhausted inputs; buffered rows before it are final, so they're sorted (by key, then input), reduced and emitted, and the inputs at the frontier read their next batch. Resident ≈ one batch per input plus the frontier's pending rows. An input whose batches go backwards raises; nulls in `key` raise. Dictionary columns are decoded for the merge; the writer's schema re-encodes them.
- `merge_parquets(paths, key, ..., columns=)` reads each file row group by row group. `row_group_spans(path)` → per row group `{rg, offset, length, rows}` (disky's sidecar byte span; the `s_min` / `s_max` come from `write_exact_row_groups`' `on_group`).
- Write with `pyrmts.intervals.write_exact_row_groups`, so bytes depend only on rows.
- disky's uses: suffix rows `merge_parquets(runs, ['s','path','usr','vf'], reduce={'vt': 'min'})`; `cdelta` `merge_parquets(runs, ['depth','path','usr','vf','op'], identity=['depth','path','usr','vf'], reduce={'vt': 'min', 'op': 'max'})`; catalog cells `reduce='newest'` on `(q, bucket, vf)`. Re-sharding by prefix and the sidecar stay disky's.

**Tests** (`pyrmts/tests/test_runs.py`, 10), against `pyrmts.intervals`:
- base intervals ⊕ every later scan's delta (from chained `append_intervals`, `op` dropped, min `vt`) is **md5-equal** to a rebuild through the last scan, i.e. compaction;
- per-scan deltas merged flat, binary-counter style (`((d0 d1)(d2 d3)) d4`), and right-nested are md5-equal to each other and to the span's delta read off a rebuild (opened in the span with final `vt`, `op` 1; older versions closed in it, `op` −1);
- brute force over random inputs (dictionary keys, non-ASCII strings, duplicate identities within and across inputs, 1–5-row batches, key longer than identity) for all three reduce modes;
- errors, and `row_group_spans` tiling.

Throughput, **synthetic** (local, 4 runs × 500k rows, 8,192-row groups, string + int key): ~5M rows/s merged and written, with or without reduce. For real-data rates, end to end only, see "Phase 2 — real data".

**disky adoption (2026-10-09, pinned 541bc8e):** the daily append runs on `pyrmts.runs` and is live on disky's dev site for the 2026-10-09 scan: 1.29M versions opened, 388K closed → 44.1M suffix rows (append 16 tasks × 3.5 min, shards 1.2 min); 175/175 checks equal brute force. Base ⊕ runs compaction is byte-identical to a full build on every shard and sidecar, **on disky's test fixture only**. The real-data results follow.

### Phase 2 — real data (disky, reported 2026-12-02)

**Acceptance: met, at small scale.**
- Compaction: disky's r2 demo (`r2://disk-tree-demo`) compacted `static-names/2026-10-15` and 2 runs (58 scans) into `2026-10-15.c001`. This ran in its GHA daily ingest (run 43822507918, 2026-11-16) at disky 86cc9f3e1 and pyrmts 541bc8e.
- Reference: an independent one-machine `static-names build -g 2026-10-15.c001 -r ranges.json -t 2026-11-16` over the same 58 scans, at the same SHAs, on an m6g.4xlarge. `/usr/bin/time -v`: 5:27 wall, 5.7 GB max RSS.
- Result: 57 of the 59 common files match the md5s the compaction recorded. These include `sx/s0000.parquet` (`merge_sorted` with min `vt`), `catalog/cells.parquet` (`merge_parquets` with `'newest'`), and everything under `cintervals/`, `chist/`, `drill/`, `anchors/` and `names/`.
- The other 2 differ only in fields outside the comparison: the bucket in `scans.json` (the R2 URL vs the local copy's path) and `s` in `catalog/meta.json`, which disky's acceptance excludes.
- Re-checked here in `disky/tmp/r2-compact-accept/`: `md5-compare.txt`, `rebuild-md5s.txt` against `c001-compaction.json`, both JSON diffs, and the pyrmts archive SHA in the ingest log.

**Scale.** This is 28.7M suffix rows in 1 shard: a 0.57 GiB generation with 44,643 catalog cells. Fleet compactions run the same `merge_sorted` once per key range (disky's `merge_shards`). At gcs scale (314 shards, 16B rows) they have been checked only for determinism, not against a rebuild: two independent gcs `c001` attempts, on different images, wrote identical md5s for all 314 `sx/` shards. The next larger checks each need the deployment owner's go and Ryan's:
- OA r2 `2026-10-15r2b.c002` (139.7M rows), estimated by disky at about $1;
- sampled ranges of cw or gcs.

**Production merges (measured).** Source: disky's logs, cited by line in its 2026-12-02 message; every cited line was re-read here.
- `merge_shards` times read, `merge_sorted` and write together, per key range, across N processes. The merge alone was never timed.
- Rows are output rows; input rows aren't logged.
- The catalog column is `merge_parquets` alone.

| merge | date | inputs | rows out (shards) | jobs | `merge_shards` | catalog | machine |
|---|---|---|---|---|---|---|---|
| gcs `2026-10-08c` → `c001` | 10-24 | base + 5 (549.1 GiB read) | 15,964,000,310 (314) | 48 | 964.9 s | 29.6 s (6,682,624 cells) | n2-highmem-48 |
| gcs `c001` → `c002` (candidate) | 10-27 | base + 4 (`sx` 161.0 GiB) | 16,162,177,789 (318) | 48 | 657.9 s | 27.7 s (7,910,504) | n2-highmem-48 |
| cw `c001` → `c002` | 11-06 | base + 4 (`sx` 67.6 GiB) | 2,797,212,765 (62) | 48 | 220.9 s | 22.8 s (5,549,326) | not logged |
| cw `c003` → `c004` | 11-26 | base + 5 (`sx` 127.5 GiB) | 6,382,587,143 (136) | 48 | 375.4 s | 54.2 s (13,528,220) | not logged |
| OA r2 `r2b.c001` → `c002` | 11-15 | base + 2 | 139,723,593 (3) | 4 | 128.2 s | 0.3 s (104,521) | `-p 4` |
| r2 demo `2026-10-15` → `c001` | 11-16 | base + 2 | 28,744,602 (1) | 4 | 21.7 s | 0.1 s (44,643) | GHA runner |
| cw carry, 5 runs | 11-26 | 5 runs | 918,776,308 (20 ranges) | 5 | 806.8 s, then a 31.4 s cut | | |
| gcs L3 carry, serial (before range parallelism) | 10-22 | 4 runs (78.5 GiB, all tiers) | | 1 | 3,817 s (whole shards tier) | 4 s | spot n2-highmem-32 |

**Derived from the table (arithmetic, not measured).**
- Output rows per job-second, counting read, merge and write: 228K–512K. By merge: gcs 345K and 512K; cw 264K and 354K; r2 272K and 331K; cw carry 228K.
- The synthetic benchmark above did about 5M rows/s merged and written in one process. Nobody has profiled the 10–20× gap. Candidate causes: real rows are wider; reads are zstd parquet from staged disk; 48 jobs share 48 vCPUs.
- The merge's peak RSS was never measured. Whole-process-tree samples logged near the shards window:
  - gcs `c002`: 51.6 GiB, with a running peak of 102.5 GiB that includes the intervals step;
  - cw `c004`: 49.3 GiB, running peak 52.0 GiB;
  - OA r2 `c002`: 9.6 GiB.

**Problems: none in `pyrmts.runs`.**
- disky searched the gcs, cw, r2 and hf logs for `merge_sorted`'s three errors, pyrmts tracebacks, `MemoryError`, `BrokenProcessPool` and nonzero `oom_kill`.
- The failures near merges were elsewhere: a DuckDB OOM in `merge_drills`, and a cw `BrokenProcessPool` after shards, catalog and anchors had finished.
- `merge_cdeltas` (the `cdelta` reduce) has no production caller yet.

**Follow-ups disky suggested:**
- Key-range-parallel merge upstream (not done). disky's `merge_shards` cuts the key space at `(s, path)` bounds taken from footer stats, then runs one `merge_sorted` per range per process, reading 65,536-row batches.
- Counters: **landed (2026-12-03).** `merge_sorted(..., stats=MergeStats())` and `merge_parquets(..., stats=)` fill `inputs`, `batches_in`, `rows_in`, `rows_out` and `max_buffered_rows` (each input's current batch plus the rows pending at the frontier). They also split wall time three ways: `read_s` (inside the input iterators, i.e. parquet read and decode), `merge_s` (concat, cuts, sort, reduce) and `out_s` (the consumer's time between batches, i.e. the write). Tests use a fake clock and require the split to be exact. No real data has run with them yet: the throughput gap above stays unexplained until disky logs them.

**Not done:** pyrmts' own consumer, the engine's consolidation of already-sorted shards (`engine-incremental-consolidation.md` Direction 1), still re-sorts. `merge_sorted(..., reduce=None)` is its mechanism; wiring it in is separate work. Zero-decode row-group concatenation is not attempted.

## Consumers
- **disky:** `dt_cloud/static_names.py` (fleet name search: intervals → suffix postings, daily append), `dt_cloud/overtime.py` (over-time index).
- **pyrmts:** `multiscan seal` / consolidation at fleet scale, and `engine-incremental-consolidation.md` (Phase 2's merge).
