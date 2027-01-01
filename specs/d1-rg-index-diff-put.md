# `D1RowGroupIndex.put`: write only the rows that differ

From ctbk (`~/c/hccs/ctbk/wt/alerts-cas/specs/d1-incremental-rg-index.md`). Ryan asked for it, relayed by the hccs-tk session: "In general I want inc-updates to D1s, and we have pattern(s) for that in use across projects."

## Context

`fillStatements` (JS) and `fill_statements` (Python) delete a key's files row, row groups and fences, then insert them all again. A first fill pays only the inserts. A re-fill pays for every row twice, even when nothing changed. On ctbk's D1, Dec 31's fence refill of 312 unchanged avail-v6 tiles wrote 5.65M rows. 4.08M of those were `pyramid_row_groups` deletes and re-inserts identical to what was there, next to the 1.56M fences that were the point. D1 charges $1 per million rows written past 50M a month.

An etag skip alone wouldn't have helped: those tiles kept their etags, and the fill added fences. A `statsCols` change also keeps the etag but changes what's stored. An exact diff covers an identical re-fill, a fences-only re-fill and a stats change with one mechanism and no modes.

## Requirements

1. **Exact diff in SQL, inside the fill's batch.** Each fill stays one batch (one transaction), so there's no separate read of the prior state and no race with a concurrent fill of the same key. Rows are matched by their keys and compared column by column. Idempotent: replaying a fill writes nothing. Suggested statements:
   - **Row groups**, per chunk: `INSERT INTO rgs (…) SELECT … FROM json_each(?3) j WHERE true ON CONFLICT (scope, key, rg) DO UPDATE SET row_start = excluded.row_start, … WHERE rgs.row_start IS NOT excluded.row_start OR rgs.num_rows IS NOT excluded.num_rows OR rgs.stats IS NOT excluded.stats OR rgs.chunks IS NOT excluded.chunks`. SQLite's upsert-after-SELECT needs the `WHERE true`. Then `DELETE FROM rgs WHERE scope = ?1 AND key = ?2 AND rg >= ?3` (n_rgs), for a file that lost row groups.
   - **Fences.** `fences()` emits exactly one `[col, rg, min]` per fenced column and row group, a function of the file's bytes. So with the same etag, only the set of fenced columns can differ. First `DELETE FROM fences WHERE scope = ?1 AND key = ?2 AND (etag IS NOT ?3 OR rg >= ?4 OR col NOT IN (SELECT value FROM json_each(?5)))`, where ?4 is n_rgs and ?5 the fill's fenced columns. Then `INSERT OR IGNORE` each chunk. If the fence definition ever changes, existing fences must be rewritten, e.g. through a version stored with them or folded into what the delete matches.
   - **Files row**: an upsert that writes only when `etag`, `size`, `schema_fp` or `n_rgs` differ. A fill that changes nothing then leaves `filled_at` alone, so `filled_at` means the last fill that changed the index. If you'd rather it kept meaning the last fill, that costs 1 row per re-fill; say which you pick.
   - The schema stays `INSERT OR IGNORE`.
2. **`put` returns rows written** per table, summed from the batch results' meta (`changes` / `rows_written`). ctbk logs it from `rgi_put` / `rgi_fill` and prints it from its CLI.
3. **A count without writing**, e.g. `diffCounts(fill)`: the same predicates as `SELECT COUNT(*)`s, so a caller can estimate a backfill's rows before running it.
4. **Python parity**: the same change to `fill_statements`, kept in step by the shared statement goldens. `D1Sink` users get it too.
5. **Readers unchanged.** A reader never sees a files row without its row groups and fences. The batch guarantees that. The old run-one-at-a-time order (files row deleted first, inserted last) no longer applies, so the docstrings should say the batch is required, as `put` already enforces.

## Prototype

ctbk checked these statements on SQLite: `~/c/hccs/ctbk/wt/alerts-cas/gbfs/api/tmp/diff-proto.mjs` (run `node tmp/diff-proto.mjs` from `gbfs/api`). On its 12-row-group fixture, fenced on `cell` (n = 12), the rows written were: first fill 26, identical re-fill 0, adding fences 12, fewer stats columns 12, rewritten with 2 row groups changed 27, rewritten with the last 4 row groups gone 25. Each left the index identical to a fresh fill of the same fill, and replaying a fill wrote 0. ctbk's `gbfs/api/src/rg_index.test.ts` ("rows a fill writes") pins today's counts for the same cases: 50, 38, 50, 50, 42.

## Acceptance

Tests count rows written: `total_changes()` on SQLite, or D1 meta under Miniflare. For a file with n row groups and n fences:

| fill | today | after |
|---|---|---|
| first fill | 2n + 1 (+1 new schema) | same |
| identical re-fill | 4n + 2 | 0 |
| re-fill adding fences to an indexed file | 3n + 2 | n |
| `statsCols` changed, same etag | 4n + 2 | n |
| new etag, k row groups changed | 4n + 2 | k + 2n + 1 |
| new etag, file lost row groups | — | the deletes for the lost tail, plus the above |

In the new-etag row, every fence is rewritten because `etag` is in the fence key. Moving it out would need DDL in every user's D1, and a rewritten file's fences mostly shift anyway, so it's out of scope unless you see a cheap way.

Also keep what's there: the fp check, batch-required, and a concurrent pair of fills of one key ending in one of the two fills' state.

## ctbk's side

Once this lands, ctbk bumps its pin in `gbfs/api`, returns and prints rows written, adds `ctbk gbfs rgi fill -n`, and asserts the "after" column in its own `rg_index.test.ts`. Tell the ctbk session (`uds:/tmp/cc-socks/` address in its messages, or `ListAgents`) the dist SHA when it's ready.
