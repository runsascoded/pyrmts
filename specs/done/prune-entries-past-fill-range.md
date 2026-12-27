# Fill prune: judge an entry reaching past the fill range by the real shards there

## Context

`build_local -f` ends by calling `prune_spent(pyramid, plan.outputs, mtimes=fresh, within=(from_, to))` (`pyrmts_engine/engine.py`, the `if invs:` block after the walk). `prune_spent` (`pyrmts_engine/invalidation.py`) keeps any entry not contained in `within`:

```python
keep = [
    inv for inv in invs
    if (within is not None and not (within[0] <= inv.start and inv.end <= within[1]))
    or stale_keys_for(expected, mtimes, [inv])
]
```

The rule is right that slots outside the enumerated range were never checked. But it keeps an entry forever when the part outside the range holds no shards at all. ctbk hit this on 2026-12-27:

- `smg-v1` genesis is `2026-04-07T01:15Z`, and ctbk's fill passes `-r 2026-04-07T01:15/<now>`.
- The journal entry was `[2026-04-07T00:00, 2026-12-27T00:00)`. A day-aligned invalidation is the natural thing to write.
- The fill rebuilt every overlapping shard (253 of them). It still logged `invalidations: pruned 0 spent entries (1 remain)`, because `00:00 < 01:15`.
- The entry would have stayed in the journal indefinitely. ctbk's API edge cache keys its "repair generation" on the journal's mtime, and each later fill would re-check the entry for nothing.
- ctbk worked around it with `ctbk gbfs invalidate -P` (ctbk `bda6d25f`). That calls `prune_spent(pyramid, list_expected_shards(pyramid, (genesis, now)), mtimes=slot_write_times(pyramid))` with no `within`.

The same rule also keeps an entry whose end is past `to`, until the clock passes that end. That case heals on its own; the pre-`from` case never does.

## Requirements

As built. The spec proposed one hull for both sides; only the `from` side got it (see "Why not the `to` side").

- For an entry contained in `within`, behavior is unchanged: it is spent iff `stale_keys_for(expected, mtimes, [inv])` is empty.
- An entry that starts before `within` and ends inside it is judged against `expected` plus the cover over `(inv.start, within[1])`, less the shards that start at or after `within[0]` (already in `expected`) and less `skip_rungs`. It is spent iff no shard there is stale for it.
- Absent slots are never stale (mtime `None`), so a stretch with no data, such as pre-genesis time, adds nothing.
- An existing shard before the fill range that predates the entry is stale, so the entry is kept. That is the case `within` was added for: a partial fill (`-r 2026-09-01/…`) must not drop an entry reaching back into August while August's shards are unrebuilt. That still holds.
- An entry that ends past `within` is kept, as before. It heals once a fill's range reaches past the entry's end.
- `skip_rungs`: `build_local`'s `expected` is `plan.outputs`, which leaves out the source's rungs (the fill never rebuilds them; their owner does). `prune_spent` takes the same `skip_rungs` and leaves them out of the cover before `within` too, so a skipped rung holds an entry neither inside the range nor before it. `run_extension_fill` passes none (its `expected` is the whole cover).
- Hashed templates: `mtimes` come from registry rows keyed by slot, and `list_expected_shards` keys are slot keys, so the same check applies. Tested.
- `within=None` keeps its meaning: `expected` is the whole universe.

## Implementation notes

- Why the hull and not the entry's range alone: min-cover is range-dependent. A cover over just `[inv.start, inv.end)` can choose trailing rungs (for example a `1d/1d` slot built by last night's run) that the `[from_, to)` cover supersedes. The fill never rebuilds those, so they would hold the entry forever.
- Moving `from` earlier can't change the trailing rungs near `to`. In `_cover_for_tier`, `last_max = floor(to, max)` doesn't depend on `from`, and the trailing walk starts at `last_max`; `from` only prunes tiles that end at or before it. So the cover over `(inv.start, to)` keeps every slot of the cover over `(from, to)` and adds only slots that start before `from`. `test_extending_from_earlier_only_adds_shards_starting_before_it` (`python/pyrmts/tests/test_gap_discovery.py`) checks this over four ladders, including a calendar one.
- Why not the `to` side: moving `to` later does change the trailing rungs, and a hull can then miss a live shard. Take a fill over `(Jan 2, Jan 8)` on the fixture ladder and an entry `[Jan 6, Jan 9)`, with a built `h/4d/2026-01-07` tile (`[Jan 7, Jan 11)`) that predates the entry. A cover to Jan 9 picks `h/1d` Jan 7 and 8, never that tile, so the entry would be dropped and the tile never rebuilt. Enumerating `[to, inv.end)` on its own has the same flaw (its trailing rungs end at `inv.end`). `test_entry_ending_past_the_range_is_kept_while_a_live_shard_there_predates_it` pins this; with the spec's `to`-side hull it fails, as does the existing `test_entry_reaching_outside_the_range_is_rebuilt_but_kept`.
- `list_expected_shards` is pure enumeration, called once per entry that starts before `within`. Journals hold a handful of entries.
- The `filter` branch is untouched: a filtered fill still doesn't prune.
- `prune_spent`'s docstring describes the rule.

## Tests (TFFP)

The spec's day offsets are adapted to the fixture ladder (`FROM` = Jan 2, `TO` = Jan 8; q 6h/1d, h 1d/4d, d 4d). End to end, in `python/pyrmts_engine/tests/test_fill_invalidation.py`, asserting the fill's `invalidations: pruned …` line exactly and the journal afterwards:

1. `test_entry_starting_before_the_range_with_no_shards_there_is_pruned` (the ctbk case): entry `[FROM - 75min, Jan 4)`, fill `(FROM, TO)`. Rebuilds the six overlapping shards and logs `pruned 1 spent entries (0 remain)`. Failed before the fix with `pruned 0 spent entries (1 remain)`.
2. `test_partial_fill_keeps_an_entry_whose_earlier_shards_it_did_not_rebuild`: entry `[Jan 4, TO)`, fill only `(Jan 7, TO)`. q@1d Jan 4–6 and the Jan 3 4d tiles still predate the entry: `(0, 1)`. Passed before and after.
3. `test_full_fill_after_a_partial_one_prunes_the_entry`: 2, then a fill over `(FROM, TO)` rebuilds the five remaining shards: `(1, 0)`.
4. `test_hashed_entry_starting_before_the_range_with_no_shards_there_is_pruned`: 1 with a hashed template and registry write times. Failed before the fix.

Unit, in `python/pyrmts_engine/tests/test_invalidation.py`:

5. `test_entry_ending_past_the_range_is_kept_while_a_live_shard_there_predates_it`: the `to`-side example above, `(0, 1)`.
6. `test_skipped_rungs_hold_an_entry_neither_inside_the_range_nor_before_it`: stale q@1d slots with q@1d skipped; one entry inside `within`, one starting before it: `(2, 0)`. Fails if the cover before `within` keeps skipped rungs.

Core, in `python/pyrmts/tests/test_gap_discovery.py`:

7. `test_extending_from_earlier_only_adds_shards_starting_before_it`, the property above.

## Acceptance criteria

- [x] The tests pass; 1 and 4 failed before the fix, and 2, 3, 5 and 7 passed before it.
- [x] Mutations: dropping the `skip_rungs` filter fails 6; the spec's `to`-side hull fails 5 and `test_entry_reaching_outside_the_range_is_rebuilt_but_kept`.
- [x] `pyrmts-engine build -f` over `(genesis, now)` prunes an entry that starts before genesis, once every overlapping shard is rebuilt (test 1 runs `build_local`, which the CLI calls).
- ctbk follow-up, done by the ctbk session (it keeps `ctbk gbfs invalidate -P` as a manual tool):
  - [x] Pin bump: ctbk `b1e6e842` moves `pyproject.toml` and `uv.lock` from `3611dde` to `bd92455`; only pyrmts' three packages changed in the lock, and ctbk's 298 tests pass.
  - [x] Engine image: ctbk's CI now builds the base from `python/pyrmts_engine/Dockerfile` at the pinned commit (`ARG PYRMTS` in ctbk's `gbfs/engine/Dockerfile`; polars 1.44.1, pyarrow 22.0.0). `ctbk-engine:b1e6e842` is live as job-definition revision 11. Its nightly smg-v1 fill was a no-op: 379 expected, 343 present, 36 open-period deferred, 0 written.
  - [ ] Live prune: confirm a fill logs `pruned 1 spent entries (0 remain)` for a day-aligned entry. The journal is empty, and seeding a pre-genesis entry would force a rebuild of the 256-day shards (about an hour on Batch), so this waits for a real day-aligned invalidation. Tests 1 and 4 cover the logic.
