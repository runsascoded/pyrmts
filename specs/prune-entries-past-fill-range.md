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

- For an entry contained in `within`, behavior is unchanged: it is spent iff `stale_keys_for(expected, mtimes, [inv])` is empty.
- For an entry not contained in `within`, don't keep it on containment alone. Decide it against the expected cover over the hull of `within` and the entry's own range:
  - compute `list_expected_shards(pyramid, (min(inv.start, within[0]), max(inv.end, within[1])))`;
  - the entry is spent iff no shard in that cover is stale for it.
- Absent slots are already never stale (mtime `None`), so a stretch with no data (before genesis, or in the future) adds nothing.
- An existing shard outside the fill range that predates the entry is stale, so the entry is kept. That is the case `within` was added for: a partial fill (`-r 2026-09-01/…`) must not drop an entry reaching back into August while August's shards are unrebuilt. That case must still hold.
- Hashed templates: `mtimes` come from registry records keyed by slot, and `list_expected_shards` keys are slot keys, so the same check applies. Assert this in a test rather than assuming it.
- `within=None` keeps its current meaning: `expected` is the whole universe.

## Implementation notes

- Why the hull and not the entry's range alone: min-cover is range-dependent. A cover over just `[inv.start, inv.end)` can choose trailing rungs (for example a `1d/1d` slot built by last night's run) that the `[from_, to)` cover supersedes. The fill never rebuilds those, so they would hold the entry forever. Extending the fill's own range backward or forward keeps its epoch-aligned max-shard tiles and trailing rungs, and only adds slots in the extension.
  - Check this against `list_expected_shards` before relying on it. If extending `from` can change the trailing rungs near `to`, enumerate the extension separately: `[min(inv.start, from_), from_)` and `[to, max(inv.end, to))`. Then union that with `expected`.
- `list_expected_shards` is pure enumeration, so calling it per out-of-range entry is cheap. Journals hold a handful of entries.
- Don't touch the `filter` branch: a filtered fill still doesn't prune.
- Update `prune_spent`'s docstring paragraph about `within`.

## Tests (TFFP)

In `python/pyrmts_engine/tests/test_invalidation.py` (unit) and `test_fill_invalidation.py` (end to end), with exact assertions on `(n_pruned, n_remaining)` and the journal's contents afterwards:

1. **Pre-range entry, nothing before `from`** (the ctbk case). Use a hashless pyramid with data from `G`. Journal one entry `[G - 75min, T)`, then fill `(G, now)` so every overlapping shard is rebuilt. Expect `(1, 0)` and an empty journal. This test fails today (`(0, 1)`), so commit it before the fix.
2. **Partial fill, real shards before `from`.** Build `[G, G+60d)`, journal `[G+10d, G+40d)`, then fill only `(G+20d, now)`. Shards in `[G+10d, G+20d)` keep their old mtimes, so expect `(0, 1)`. This passes today and must keep passing.
3. **Same as 2, then a full fill.** Expect `(1, 0)`.
4. **Hashed template variant of 1**, with mtimes from registry records.

## Acceptance criteria

- The four tests pass. Test 1 failed before the fix.
- `pyrmts-engine build -f` over `(genesis, now)` prunes an entry that starts before genesis, once every overlapping shard is rebuilt.
- ctbk follow-up, done by the ctbk session and not here: bump the pyrmts pin and rebuild the engine image (`engine-image.yml`). Then confirm a fill logs `pruned 1 spent entries (0 remain)` for a day-aligned entry. ctbk keeps `ctbk gbfs invalidate -P` as a manual tool.
