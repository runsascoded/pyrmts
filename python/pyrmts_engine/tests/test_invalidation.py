"""First-class shard invalidation, reader-side (`specs/shard-invalidation.md`):
overlap staleness, in-place dependency-ordered repair through
`run_extension_fill`, journal prune, expected-only scoping,
byte-identity of repaired shards. Write-side (append/CAS) tests live in
`pyrmts/tests/test_invalidation.py` — the journal appender moved to
`pyrmts.invalidation` for streaming producers
(`specs/streaming-tip-writer.md`); imports of it here go through the
`pyrmts_engine` back-compat re-exports on purpose."""
from __future__ import annotations

import hashlib
import io
from dataclasses import replace
from datetime import datetime, timezone

import polars as pl

from pyrmts import MemStorage, list_expected_shards, write_tier_parquet
from pyrmts_engine import (
    Invalidation,
    MemShardIndex,
    invalidate,
    load_invalidations,
    run_extension_fill,
    stale_keys_for,
)

from conftest import FROM, base_wide_frame, make_pyramid, write_base_shards


def utc(*a: int) -> datetime:
    return datetime(*a, tzinfo=timezone.utc)


T18 = utc(2026, 1, 2, 18)
T_INIT = utc(2026, 1, 2, 19)       # mtime of the genesis build
T_REQ = utc(2026, 1, 2, 21)        # invalidation requested
T_REBUILD = utc(2026, 1, 2, 22)    # mtime of the repair tick

# The late-arriving window: inside q@2h [08,10) and h@3h [09,12);
# edge-touching h@3h [06,09) (ends exactly at 09:00) must NOT match.
W_START, W_END = utc(2026, 1, 2, 9), utc(2026, 1, 2, 9, 30)
Q_KEY = 'pyr/q/2h/2026-01-02T08.parquet'
H_KEY = 'pyr/h/3h/2026-01-02T09.parquet'
J_KEY = 'pyr/_invalidations.json'


def make_ladder(storage: MemStorage):
    """2-tier q(15min)@2h / h(1h)@3h ladder over `storage`."""
    p = make_pyramid(storage=storage)
    return replace(p, tiers=[
        replace(p.tiers[0], shards=('2h',)),
        replace(p.tiers[1], shards=('3h',)),
    ])


def raw_fill(hole, now):
    s, e = hole
    return base_wide_frame(
        int(s.timestamp() * 1000), int(e.timestamp() * 1000),
    ).to_arrow()


def build_pyramid(clock: list[datetime], *, late_window_absent: bool):
    """Base q@2h shards over [FROM, 18:00) + h@3h fills. With
    `late_window_absent`, the [08,10) base shard lacks the rows in
    [`W_START`, `W_END`) — the datum that later 'arrives late'."""
    storage = MemStorage(clock=lambda: clock[0])
    pyramid = make_ladder(storage)
    write_base_shards(pyramid, shard_dur='2h', to=T18)
    if late_window_absent:
        frame = base_wide_frame(
            int(utc(2026, 1, 2, 8).timestamp() * 1000),
            int(utc(2026, 1, 2, 10).timestamp() * 1000),
        ).filter(
            ~(pl.col('dt').is_between(
                int(W_START.timestamp() * 1000),
                int(W_END.timestamp() * 1000),
                closed='left',
            ))
        )
        buf = io.BytesIO()
        write_tier_parquet(frame.to_arrow(), pyramid, out=buf)
        storage.put(Q_KEY, buf.getvalue())
    results = run_extension_fill(
        pyramid, genesis=FROM, now=T18, pyramid_name='test', fill_all=True,
    )
    assert [(r.gap.key, r.status) for r in results] == [
        (f'pyr/h/3h/2026-01-02T{h:02d}.parquet', 'wrote') for h in range(0, 18, 3)
    ]
    return pyramid


def test_overlap_staleness_edge_touching():
    """Only shards genuinely overlapping the interval — and built before
    `requested_at` — are stale; edge-touching periods are excluded, as
    are unknown mtimes and post-request builds."""
    pyramid = make_ladder(MemStorage())
    expected = list_expected_shards(pyramid, (FROM, T18))
    inv = Invalidation(start=W_START, end=W_END, requested_at=T_REQ)
    mtimes = {e.key: T_INIT for e in expected}
    assert stale_keys_for(expected, mtimes, [inv]) == {Q_KEY, H_KEY}
    # Built after the request → fresh.
    assert stale_keys_for(expected, {e.key: T_REBUILD for e in expected}, [inv]) == set()
    # Unknown mtimes → fresh (can't confirm staleness).
    assert stale_keys_for(expected, {e.key: None for e in expected}, [inv]) == set()
    assert stale_keys_for(expected, mtimes, []) == set()


def test_invalidation_repair_end_to_end():
    """The full loop: late datum → `invalidate` its interval → the next
    fill tick rebuilds exactly the overlapping shards, in place,
    fine-before-coarse — byte-identical to a from-scratch build with the
    datum present — prunes the spent journal entry, touches nothing
    else (including non-expected stray keys), and re-runs as a no-op."""
    ref = build_pyramid([T_INIT], late_window_absent=False)
    clock = [T_INIT]
    pyramid = build_pyramid(clock, late_window_absent=True)
    storage = pyramid.storage
    assert storage.get(Q_KEY) != ref.storage.get(Q_KEY)
    assert storage.get(H_KEY) != ref.storage.get(H_KEY)
    initial_keys = set(storage.list('pyr/'))

    # A key outside the expected cover (1d isn't a ladder rung) that
    # overlaps the interval with a pre-request mtime: staleness applies
    # to expected shards only — it must be left alone (GC's concern).
    stray_key = 'pyr/h/1d/2026-01-02.parquet'
    storage.put(stray_key, b'stray')

    index = MemShardIndex()
    invalidate(pyramid, (W_START, W_END), now=T_REQ)

    clock[0] = T_REBUILD
    results = run_extension_fill(
        pyramid, genesis=FROM, now=T18, pyramid_name='test',
        fill_all=True, raw_fill=raw_fill, shard_index=index,
    )
    assert [(r.gap.key, r.status) for r in results] == [
        (Q_KEY, 'wrote'),   # fine before coarse: the h rebuild reads the repaired q tile
        (H_KEY, 'wrote'),
    ]
    assert storage.get(Q_KEY) == ref.storage.get(Q_KEY)
    assert storage.get(H_KEY) == ref.storage.get(H_KEY)

    # In-place re-registration: same keys, fresh md5s matching storage.
    assert [(r.key, r.md5) for r in index.records] == [
        (Q_KEY, hashlib.md5(storage.get(Q_KEY)).hexdigest()),
        (H_KEY, hashlib.md5(storage.get(H_KEY)).hexdigest()),
    ]

    # Spent entry pruned (journal emptied in place, never deleted); every
    # other object untouched (bytes and mtimes).
    invs, _ = load_invalidations(pyramid)
    assert invs == []
    assert storage.get(J_KEY) == b'[]\n'
    assert dict(storage.list_with_mtime('pyr/')) == {
        **{k: T_INIT for k in initial_keys - {Q_KEY, H_KEY}},
        Q_KEY: T_REBUILD,
        H_KEY: T_REBUILD,
        J_KEY: T_REBUILD,
        stray_key: T_INIT,
    }
    assert storage.get(stray_key) == b'stray'

    # Idempotent: replaying finds nothing stale, writes nothing.
    clock[0] = utc(2026, 1, 2, 23)
    assert run_extension_fill(
        pyramid, genesis=FROM, now=T18, pyramid_name='test',
        fill_all=True, raw_fill=raw_fill, shard_index=index,
    ) == []
    assert dict(storage.list_with_mtime('pyr/'))[Q_KEY] == T_REBUILD
    assert [r.key for r in index.records] == [Q_KEY, H_KEY]


def test_repair_registers_changed_md5_vs_initial_build():
    """Across the initial build and the repair, the h shard registers
    twice: same key, different md5 — the registry-side version signal
    consumers cache-bust on."""
    clock = [T_INIT]
    storage = MemStorage(clock=lambda: clock[0])
    pyramid = make_ladder(storage)
    write_base_shards(pyramid, shard_dur='2h', to=T18)
    index = MemShardIndex()
    run_extension_fill(
        pyramid, genesis=FROM, now=T18, pyramid_name='test',
        fill_all=True, shard_index=index,
    )
    invalidate(pyramid, (W_START, W_END), now=T_REQ)
    clock[0] = T_REBUILD
    # The 'late datum': the q source shard's content changes on rebuild
    # (raw_fill doubles the rides count), so the h consolidation's bytes
    # change too.
    def raw_fill_v2(hole, now):
        s, e = hole
        return base_wide_frame(
            int(s.timestamp() * 1000), int(e.timestamp() * 1000),
        ).with_columns(pl.col('rides') * 2).to_arrow()

    run_extension_fill(
        pyramid, genesis=FROM, now=T18, pyramid_name='test',
        fill_all=True, raw_fill=raw_fill_v2, shard_index=index,
    )
    h_recs = [r for r in index.records if r.key == H_KEY]
    assert [(r.key, r.md5 == hashlib.md5(storage.get(H_KEY)).hexdigest()) for r in h_recs] == [
        (H_KEY, False),   # initial build (superseded content)
        (H_KEY, True),    # repair
    ]


def test_entry_ending_past_the_range_is_kept_while_a_live_shard_there_predates_it():
    """`specs/prune-entries-past-fill-range.md` judges an entry that starts
    before `within` against the cover reaching back to its start, but not one
    that ends past `within`: extending `to` changes the cover's trailing rungs.
    Here a cover to Jan 9 would pick h@1d Jan 7 and 8, never the h@4d Jan 7
    tile (it ends Jan 11), so the stale tile would go unseen and the entry
    would be dropped."""
    from pyrmts_engine import prune_spent
    pyramid = make_pyramid(storage=MemStorage())
    within = (FROM, utc(2026, 1, 8))
    expected = list_expected_shards(pyramid, within)
    mtimes = {e.key: T_REBUILD for e in expected} | {'pyr/h/4d/2026-01-07.parquet': T_INIT}
    entry = (utc(2026, 1, 6), utc(2026, 1, 9))
    invalidate(pyramid, entry, now=T_REQ)
    assert prune_spent(pyramid, expected, mtimes=mtimes, within=within) == (0, 1)
    assert [(i.start, i.end) for i in load_invalidations(pyramid)[0]] == [entry]


def test_skipped_rungs_hold_an_entry_neither_inside_the_range_nor_before_it():
    """`build_local` leaves the source's rungs out of `expected` (it never
    rebuilds them; their owner does), and the cover before `within` leaves
    them out too. Here q@1d is the skipped rung and still predates both
    entries; everything else was rebuilt."""
    from pyrmts_engine import prune_spent
    pyramid = make_pyramid(storage=MemStorage())
    skip = {('q', '1d')}
    within = (utc(2026, 1, 3), utc(2026, 1, 8))
    expected = [e for e in list_expected_shards(pyramid, within) if (e.tier, e.shard_dur) not in skip]
    mtimes = {
        e.key: T_INIT if (e.tier, e.shard_dur) in skip else T_REBUILD
        for e in list_expected_shards(pyramid, (FROM, within[1]))
    }
    invalidate(pyramid, (utc(2026, 1, 4), utc(2026, 1, 5)), now=T_REQ)
    invalidate(pyramid, (FROM, utc(2026, 1, 4)), now=T_REQ)
    assert sorted(k for k, t in mtimes.items() if t == T_INIT) == [
        'pyr/q/1d/2026-01-02.parquet',
        'pyr/q/1d/2026-01-03.parquet',
        'pyr/q/1d/2026-01-04.parquet',
        'pyr/q/1d/2026-01-05.parquet',
        'pyr/q/1d/2026-01-06.parquet',
        'pyr/q/1d/2026-01-07.parquet',
    ]
    assert prune_spent(pyramid, expected, mtimes=mtimes, within=within, skip_rungs=skip) == (2, 0)
