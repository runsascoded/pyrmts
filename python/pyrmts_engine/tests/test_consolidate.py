"""Same-tier consolidation / extension fill (`specs/pyrmts-ops-adoption.md`
phase 2): sub-rung tiling, overlap covers, hole-fill strategies, the
extension-fill driver + registration, gap wire format."""
from __future__ import annotations

from dataclasses import replace

import pytest
from datetime import datetime, timezone

from pyrmts import ExpectedShard, MemStorage, list_expected_shards, shard_periods_covering
from pyrmts_engine import (
    MemShardIndex,
    WideShardSource,
    build_local,
    decode_gap,
    encode_gap,
    materialize_extension_shard,
    overlap_cover,
    run_extension_fill,
    run_single_gap,
    tile_from_existing,
)

from conftest import FROM, TO, base_wide_frame, make_pyramid, write_base_shards
from test_engine import _run_engine

H4D_KEY = 'pyr/h/4d/2026-01-03.parquet'


def make_ladder(storage, *, extended: bool):
    """The lambda_shards shape: base ladder stores h only at 1d; the
    extended view adds the 4d consolidation rung."""
    p = make_pyramid(storage=storage)
    tiers = [
        p.tiers[0],
        replace(p.tiers[1], shards=('1d', '4d') if extended else ('1d',)),
        p.tiers[2],
    ]
    return replace(p, tiers=tiers)


def build_base_ladder():
    """Build the 1d-only ladder (h materialized as 6 × h@1d tiles), then
    return the extended-view pyramid over the same storage."""
    storage = MemStorage()
    base = make_ladder(storage, extended=False)
    write_base_shards(base)
    build_local(
        base, (FROM, TO), WideShardSource(base, shard_dur='6h'), pyramid_name='test',
    )
    return make_ladder(storage, extended=True)


def _h4d_gap(pyramid) -> ExpectedShard:
    return next(e for e in list_expected_shards(pyramid, (FROM, TO)) if e.key == H4D_KEY)


def test_tile_from_existing_picks_sub_rung_tiles():
    pyramid = build_base_ladder()
    key_set = set(pyramid.storage.list('pyr/'))
    tier = pyramid.tier('h')
    picks, holes = tile_from_existing(pyramid, tier, _h4d_gap(pyramid), key_set, genesis=FROM)
    assert picks == [
        ('1d', 'pyr/h/1d/2026-01-03.parquet'),
        ('1d', 'pyr/h/1d/2026-01-04.parquet'),
        ('1d', 'pyr/h/1d/2026-01-05.parquet'),
        ('1d', 'pyr/h/1d/2026-01-06.parquet'),
    ]
    assert holes == []


def test_extension_concat_byte_identical_to_engine_build():
    """The consolidated 4d shard (concat of four engine-built 1d tiles)
    is byte-identical to the engine building the 4d shard directly."""
    ref, _, _ = _run_engine()
    pyramid = build_base_ladder()
    key_set = set(pyramid.storage.list('pyr/'))
    res = materialize_extension_shard(
        pyramid, _h4d_gap(pyramid), key_set=key_set, genesis=FROM,
    )
    assert (res.status, res.inputs_present, res.source_desc) == (
        'wrote', 4, 'same-tier cover ×4',
    )
    assert pyramid.storage.get(H4D_KEY) == ref.storage.get(H4D_KEY)
    assert H4D_KEY in key_set


def test_extension_hole_filled_by_generic_cross_tier_rebin():
    """A missing sub-tile (dust scar) inside the gap is re-binned from
    the finer source tier by the default `cross_tier_rebin` — output
    still byte-identical to the engine's direct build."""
    ref, _, _ = _run_engine()
    pyramid = build_base_ladder()
    pyramid.storage._data.pop('pyr/h/1d/2026-01-04.parquet')
    key_set = set(pyramid.storage.list('pyr/'))
    res = materialize_extension_shard(
        pyramid, _h4d_gap(pyramid), key_set=key_set, genesis=FROM,
    )
    assert (res.status, res.inputs_present, res.inputs_expected) == ('wrote', 4, 4)
    assert pyramid.storage.get(H4D_KEY) == ref.storage.get(H4D_KEY)


def test_overlap_cover_clips_partial_tiles():
    """A source tile merely overlapping the interval is used, clipped to
    its assigned subinterval (the 2026-07-13 evening-wedge class)."""
    pyramid = build_base_ladder()
    key_set = set(pyramid.storage.list('pyr/'))
    jan4_12 = datetime(2026, 1, 4, 12, tzinfo=timezone.utc)
    jan5_12 = datetime(2026, 1, 5, 12, tzinfo=timezone.utc)
    picks, uncovered = overlap_cover(pyramid, pyramid.tier('q'), jan4_12, jan5_12, key_set)
    assert uncovered == []
    assert picks == [
        ('pyr/q/1d/2026-01-04.parquet', jan4_12, datetime(2026, 1, 5, tzinfo=timezone.utc)),
        ('pyr/q/1d/2026-01-05.parquet', datetime(2026, 1, 5, tzinfo=timezone.utc), jan5_12),
    ]


def make_calendar_ladder(storage, *, extended: bool):
    """awair's raw shape (`specs/calendar-rung-consolidation.md`): base
    tier stores 1d tip shards; the extended view adds the 1mo
    consolidation rung. Single tier so expected covers stay q-only."""
    p = make_pyramid(storage=storage)
    return replace(p, tiers=[
        replace(p.tiers[0], shards=('1d', '1mo') if extended else ('1d',)),
    ])


FEB = datetime(2026, 2, 1, tzinfo=timezone.utc)
MAR = datetime(2026, 3, 1, tzinfo=timezone.utc)
AUG = datetime(2026, 8, 1, tzinfo=timezone.utc)
SEP = datetime(2026, 9, 1, tzinfo=timezone.utc)


def _mo_gap(pyramid, month_start: datetime, month_end: datetime) -> ExpectedShard:
    gaps = list_expected_shards(pyramid, (month_start, month_end))
    assert [(g.shard_dur, g.period_start, g.period_end) for g in gaps] == [
        ('1mo', month_start, month_end),
    ]
    return gaps[0]


def test_tile_from_existing_calendar_rung():
    """A 1mo gap tiles from daily shards — 28 for Feb 2026, 31 for Aug —
    with calendar (not epoch-modulo) slot bounds."""
    storage = MemStorage()
    pyramid = make_calendar_ladder(storage, extended=True)
    for start, end in ((FEB, MAR), (AUG, SEP)):
        write_base_shards(pyramid, shard_dur='1d', start=start, to=end)
    key_set = set(pyramid.storage.list('pyr/'))
    tier = pyramid.tier('q')
    for start, end, n_days in ((FEB, MAR, 28), (AUG, SEP, 31)):
        picks, holes = tile_from_existing(
            pyramid, tier, _mo_gap(pyramid, start, end), key_set, genesis=FEB,
        )
        assert picks == [
            ('1d', f'pyr/q/1d/{p.label}.parquet')
            for p in shard_periods_covering(start, end, '1d')
        ]
        assert len(picks) == n_days
        assert holes == []


def test_calendar_consolidation_byte_identical_to_engine_build():
    """`specs/calendar-rung-consolidation.md` acceptance #2: consolidated
    1mo shards (concat of 28/31 engine-built 1d tiles) are byte-identical
    to the engine building each 1mo shard directly from the 1d source,
    and re-consolidation is idempotent / RGIP."""
    # Reference: engine builds q@1mo directly (wide→long→rebin→wide).
    ref = make_calendar_ladder(MemStorage(), extended=True)
    for start, end in ((FEB, MAR), (AUG, SEP)):
        write_base_shards(ref, shard_dur='1d', start=start, to=end)
        build_local(
            ref, (start, end), WideShardSource(ref, shard_dur='1d'),
            pyramid_name='test',
        )

    pyramid = make_calendar_ladder(MemStorage(), extended=True)
    for start, end in ((FEB, MAR), (AUG, SEP)):
        write_base_shards(pyramid, shard_dur='1d', start=start, to=end)
    key_set = set(pyramid.storage.list('pyr/'))
    for start, end, n_days in ((FEB, MAR, 28), (AUG, SEP, 31)):
        gap = _mo_gap(pyramid, start, end)
        res = materialize_extension_shard(pyramid, gap, key_set=key_set, genesis=FEB)
        assert (res.status, res.inputs_present, res.source_desc) == (
            'wrote', n_days, f'same-tier cover ×{n_days}',
        )
        assert pyramid.storage.get(gap.key) == ref.storage.get(gap.key)

        # Idempotent: the fresh key short-circuits a re-run…
        again = materialize_extension_shard(pyramid, gap, key_set=key_set, genesis=FEB)
        assert again.status == 'exists'
        # …and a forced rebuild regenerates the same bytes (RGIP).
        pyramid.storage._data.pop(gap.key)
        key_set.discard(gap.key)
        rebuilt = materialize_extension_shard(pyramid, gap, key_set=key_set, genesis=FEB)
        assert (rebuilt.status, rebuilt.md5) == ('wrote', res.md5)


def test_overlap_cover_calendar_rung():
    """A calendar-month source tile merely overlapping the interval is
    used, clipped — the coarse-history case for a `[1d, 1mo]` source tier
    whose dailies have been GC'd."""
    storage = MemStorage()
    pyramid = make_calendar_ladder(storage, extended=True)
    key = 'pyr/q/1mo/2026-02.parquet'
    storage.put(key, b'placeholder')
    key_set = {key}
    feb10 = datetime(2026, 2, 10, tzinfo=timezone.utc)
    feb20 = datetime(2026, 2, 20, tzinfo=timezone.utc)
    picks, uncovered = overlap_cover(pyramid, pyramid.tier('q'), feb10, feb20, key_set)
    assert uncovered == []
    assert picks == [(key, feb10, feb20)]


def test_finest_tier_hole_needs_raw_fill():
    """A finest-tier gap whose sub-tiles are gone falls to the raw-fill
    seam: without a strategy → `no_inputs`; with one → byte-identical."""
    pyramid, _, _ = _run_engine()
    key = 'pyr/q/1d/2026-01-04.parquet'
    orig = pyramid.storage.get(key)
    pyramid.storage._data.pop(key)
    for h in (0, 6, 12, 18):  # the day's 6h sub-tiles
        pyramid.storage._data.pop(f'pyr/q/6h/2026-01-04T{h:02d}.parquet')
    key_set = set(pyramid.storage.list('pyr/'))
    gap = next(e for e in list_expected_shards(pyramid, (FROM, TO)) if e.key == key)

    res = materialize_extension_shard(pyramid, gap, key_set=set(key_set), genesis=FROM)
    assert (res.status, res.source_desc) == ('no_inputs', 'no-raw-ingester')

    def raw_fill(hole, now):
        s, e = hole
        return base_wide_frame(
            int(s.timestamp() * 1000), int(e.timestamp() * 1000),
        ).to_arrow()

    res = materialize_extension_shard(
        pyramid, gap, key_set=key_set, genesis=FROM, raw_fill=raw_fill,
    )
    assert res.status == 'wrote'
    assert pyramid.storage.get(key) == orig


def test_run_extension_fill_driver_registers_and_reconciles():
    pyramid = build_base_ladder()
    index = MemShardIndex()
    results = run_extension_fill(
        pyramid,
        genesis=FROM, now=TO, pyramid_name='test',
        shard_index=index, reconcile=True,
    )
    # The extended ladder's h cover wants two 4d consolidations; all
    # other expected shards are present from the base-ladder build.
    assert [(r.gap.key, r.status) for r in results] == [
        ('pyr/h/4d/2025-12-30.parquet', 'wrote'),
        ('pyr/h/4d/2026-01-03.parquet', 'wrote'),
    ]
    ref, _, _ = _run_engine()
    for r in results:
        assert pyramid.storage.get(r.gap.key) == ref.storage.get(r.gap.key), r.gap.key
    # Registry ends complete: 9 present shards reconciled + 2 written.
    assert sorted(rec.key for rec in index.records) == sorted(
        e.key for e in list_expected_shards(pyramid, (FROM, TO))
    )


def test_run_extension_fill_source_readiness():
    """`specs/source-readiness-pending.md`: an expected shard whose source
    cover is still open (/h@3h ending 21:00 ← /q's smallest rung 2h, so
    buildable at 22:00) is excluded as not-ready — zero attempts, no
    `no_inputs` churn — then source and target both fill in one
    dependency-ordered pass once the source closes."""
    def raw_fill(hole, now):
        s, e = hole
        return base_wide_frame(
            int(s.timestamp() * 1000), int(e.timestamp() * 1000),
        ).to_arrow()

    storage = MemStorage()
    p = make_pyramid(storage=storage)
    pyramid = replace(p, tiers=[
        replace(p.tiers[0], shards=('2h',)),
        replace(p.tiers[1], shards=('3h',)),
    ])
    t20 = datetime(2026, 1, 2, 20, tzinfo=timezone.utc)
    write_base_shards(pyramid, shard_dur='2h', to=t20)
    # Bring /h up to date as of 18:30: fills [00,03) … [15,18).
    t18_30 = datetime(2026, 1, 2, 18, 30, tzinfo=timezone.utc)
    results = run_extension_fill(
        pyramid, genesis=FROM, now=t18_30, pyramid_name='test', fill_all=True,
    )
    assert [(r.gap.key, r.status) for r in results] == [
        (f'pyr/h/3h/2026-01-02T{h:02d}.parquet', 'wrote') for h in range(0, 18, 3)
    ]

    # 21:30: /h@3h [18,21) is expected but its covering /q@2h tile
    # [20,22) is still open → not ready, zero attempts.
    t21_30 = datetime(2026, 1, 2, 21, 30, tzinfo=timezone.utc)
    assert run_extension_fill(
        pyramid, genesis=FROM, now=t21_30, pyramid_name='test',
        fill_all=True, raw_fill=raw_fill,
    ) == []

    # 22:05: source closed → the /q@2h [20,22) gap and the /h@3h [18,21)
    # gap fill in one dependency-ordered pass.
    t22_05 = datetime(2026, 1, 2, 22, 5, tzinfo=timezone.utc)
    results = run_extension_fill(
        pyramid, genesis=FROM, now=t22_05, pyramid_name='test',
        fill_all=True, raw_fill=raw_fill,
    )
    assert [(r.gap.key, r.status) for r in results] == [
        ('pyr/q/2h/2026-01-02T20.parquet', 'wrote'),
        ('pyr/h/3h/2026-01-02T18.parquet', 'wrote'),
    ]


def test_run_extension_fill_reports_not_ready(monkeypatch):
    storage = MemStorage()
    p = make_pyramid(storage=storage)
    pyramid = replace(p, tiers=[
        replace(p.tiers[0], shards=('2h',)),
        replace(p.tiers[1], shards=('3h',)),
    ])
    t20 = datetime(2026, 1, 2, 20, tzinfo=timezone.utc)
    write_base_shards(pyramid, shard_dur='2h', to=t20)
    t18_30 = datetime(2026, 1, 2, 18, 30, tzinfo=timezone.utc)
    run_extension_fill(pyramid, genesis=FROM, now=t18_30, pyramid_name='test', fill_all=True)

    from pyrmts_engine import consolidate
    lines: list[str] = []
    monkeypatch.setattr(consolidate, 'err', lambda *a: lines.append(' '.join(map(str, a))))
    t21_30 = datetime(2026, 1, 2, 21, 30, tzinfo=timezone.utc)
    assert run_extension_fill(
        pyramid, genesis=FROM, now=t21_30, pyramid_name='test',
        fill_all=True, dry_run=True,
    ) == []
    # Dry run: the census line and nothing else (no would-fill lines —
    # the one gap is not-ready).
    assert lines == ['fillable gaps: 0 of 1 total missing (1 not ready — source cover open)']


def test_run_single_gap():
    pyramid = build_base_ladder()
    index = MemShardIndex()
    res = run_single_gap(
        pyramid, _h4d_gap(pyramid),
        genesis=FROM, pyramid_name='test', shard_index=index,
    )
    assert res.status == 'wrote'
    assert [rec.key for rec in index.records] == [H4D_KEY]


def test_encode_decode_gap_roundtrip():
    pyramid, _, _ = _run_engine()
    gap = next(e for e in list_expected_shards(pyramid, (FROM, TO))
               if e.key == 'pyr/d/4d/2025-12-30.parquet')
    payload = encode_gap(gap)
    assert payload == {
        'tier': 'd',
        'shard_dur': '4d',
        'period_start': '2025-12-30T00:00:00+00:00',
        'period_end': '2026-01-03T00:00:00+00:00',
        'key': 'pyr/d/4d/2025-12-30.parquet',
    }
    decoded = decode_gap(payload, FROM)
    # Genesis-clipped effective start (the wire format omits eff bounds).
    assert decoded == replace(gap, effective_end=gap.period_end)
    assert decoded.effective_start == FROM


def test_tiling_parity_fixture():
    """`fixtures/tiling-parity.json` (`specs/js-calendar-same-tier-tiling.md`):
    the normative same-tier tiling table, generated by Python
    `tile_from_existing` (the deployed reference) and asserted verbatim by
    both suites (JS twin: `tile-from-existing.test.ts`). Pins the mixed-rung
    `[1d, 1mo, 1y]` walk: calendar recursion, pre-genesis drop, per-day holes."""
    import json
    from pathlib import Path

    from pyrmts import Pyramid
    from pyrmts.types import Metric, Tier

    fixture = json.loads(
        (Path(__file__).parents[3] / 'fixtures' / 'tiling-parity.json').read_text()
    )
    tier = Tier(name=fixture['tier']['name'], bin=fixture['tier']['bin'],
                shards=tuple(fixture['tier']['shards']))
    pyramid = Pyramid(
        storage=MemStorage(),
        keyTemplate=fixture['keyTemplate'],
        binCol='dt',
        dims=[],
        metrics=[Metric(name='n', monoid='count')],
        tiers=[tier],
    )
    iso = lambda s: datetime.fromisoformat(s.replace('Z', '+00:00'))
    fmt = lambda t: t.strftime('%Y-%m-%dT%H:%M:%S.000Z')
    start, end = iso(fixture['gap']['periodStart']), iso(fixture['gap']['periodEnd'])
    gap = ExpectedShard(
        tier=tier.name, shard_dur=fixture['gap']['shardDur'],
        period_start=start, period_end=end,
        effective_start=start, effective_end=end,
        key='unused',
    )
    picks, holes = tile_from_existing(
        pyramid, tier, gap, set(fixture['keySet']), genesis=iso(fixture['genesis']),
    )
    assert [{'rung': rung, 'key': key} for rung, key in picks] == fixture['picks']
    assert [{'start': fmt(s), 'end': fmt(e)} for s, e in holes] == fixture['holes']


# ── content-hashed keys (`specs/content-addressed-shards.md`)

def _hashed_ladder():
    """The base ladder built under a `{hash:10}` template, registered in a
    `MemShardIndex`; returns (extended-view pyramid, index)."""
    from pyrmts_engine.shard_index import MemShardIndex

    storage = MemStorage()
    base = make_ladder(storage, extended=False)
    base.keyTemplate = base.keyTemplate.replace('.parquet', '.{hash:10}.parquet')
    write_base_shards(base)
    index = MemShardIndex()
    build_local(base, (FROM, TO), WideShardSource(base, shard_dur='6h'), pyramid_name='test', shard_index=index)
    ext = make_ladder(storage, extended=True)
    ext.keyTemplate = base.keyTemplate
    return ext, index


def test_run_extension_fill_hashed_template_uses_the_registry_and_registers_hashed_keys():
    from pyrmts import parse_key, slot_of
    from pyrmts_engine import run_extension_fill

    pyramid, index = _hashed_ladder()
    with pytest.raises(ValueError, match='needs a `shard_index`'):
        run_extension_fill(pyramid, genesis=FROM, now=TO, pyramid_name='test')
    results = run_extension_fill(pyramid, genesis=FROM, now=TO, pyramid_name='test', shard_index=index, reconcile=True)
    assert [(r.gap.key, r.status) for r in results] == [
        ('pyr/h/4d/2025-12-30.{hash:10}.parquet', 'wrote'),
        ('pyr/h/4d/2026-01-03.{hash:10}.parquet', 'wrote'),
    ]
    ref, _, _ = _run_engine()
    for r in results:
        assert r.key is not None and parse_key(pyramid.keyTemplate, r.key)['hash'] == r.md5[:10]
        assert slot_of(pyramid.keyTemplate, r.key) == r.gap.key
        assert pyramid.storage.get(r.key) == ref.storage.get(r.gap.key.replace('.{hash:10}', ''))
        assert index.lookup(r.gap.tier, r.gap.shard_dur, int(r.gap.period_start.timestamp() * 1000)).key == r.key
    # Every expected slot has a registry row (the base-ladder build registered its
    # own; the h@4d consolidations were just added). Adoption only concerns
    # expected slots — the q@6h ingest tiles are below the extended cover, so
    # they stay unregistered, exactly like `reconcile_registrations` treats them.
    registered = {slot_of(pyramid.keyTemplate, rec.key) for rec in index.records}
    assert {e.key for e in list_expected_shards(pyramid, (FROM, TO))} <= registered
    assert not any(rec.tier == 'q' and rec.shard_dur == '6h' for rec in index.records)
    # A second tick: everything is registered → nothing to do, nothing uploaded.
    listed = sorted(pyramid.storage.list('pyr/'))
    assert run_extension_fill(pyramid, genesis=FROM, now=TO, pyramid_name='test', shard_index=index) == []
    assert sorted(pyramid.storage.list('pyr/')) == listed


def test_adopt_and_gc_orphans():
    """A blob whose registration was lost is adopted (newest good version per
    slot); a superseded version is an orphan that `gc` deletes only past the
    grace period, and only with `apply`."""
    from datetime import timedelta

    from pyrmts import put_shard_slot
    from pyrmts_engine import adopt_unregistered, gc_orphans, list_orphans

    pyramid, index = _hashed_ladder()
    # Lose one registration; its blob is still there.
    victim = next(r for r in index.records if r.tier == 'd')
    index.records = [r for r in index.records if r is not victim]
    # A second, superseded version of another slot: orphan by construction.
    other = next(r for r in index.records if r.tier == 'h')
    stale = put_shard_slot(pyramid.storage, pyramid.keyTemplate, other.key.replace(other.key.split('.')[-2], '{hash:10}'), b'not a real shard')
    # The ingest tiles (q@6h ×6) are hashed blobs without rows too, so they list as orphans as well.
    ingest = sorted(k for k in pyramid.storage.list('pyr/q/6h/'))
    assert sorted(o.key for o in list_orphans(pyramid, index.existing_keys())) == sorted([victim.key, stale.key, *ingest])
    adopted = adopt_unregistered(pyramid, index, 'test', (FROM, TO))
    assert [a.key for a in adopted] == [victim.key]                        # the only EXPECTED slot without a row
    assert index.lookup(victim.tier, victim.shard_dur, victim.period_start_ms).key == victim.key
    # gc: dry-run lists, apply deletes; the grace period protects young blobs.
    now = datetime.now(timezone.utc)
    dry = gc_orphans(pyramid, index, 'test', grace=timedelta(0), now=now + timedelta(seconds=1))
    assert dry.dry_run and sorted(dry.deleted) == sorted([stale.key, *ingest]) and pyramid.storage.get(stale.key) is not None
    young = gc_orphans(pyramid, index, 'test', grace=timedelta(hours=24), now=now, apply=True)
    assert young.deleted == [] and sorted(young.kept_young) == sorted([stale.key, *ingest])
    old = gc_orphans(pyramid, index, 'test', grace=timedelta(0), now=now + timedelta(seconds=1), apply=True)
    assert sorted(old.deleted) == sorted([stale.key, *ingest]) and pyramid.storage.get(stale.key) is None
    assert pyramid.storage.get(victim.key) is not None                     # registered again → not an orphan


def test_gc_refuses_hashless_templates_and_empty_registries_and_keeps_repointed_blobs():
    from datetime import timedelta

    from pyrmts import put_shard_slot
    from pyrmts_engine import gc_orphans
    from pyrmts_engine.shard_index import MemShardIndex

    plain = build_base_ladder()
    with pytest.raises(ValueError, match='no {hash} token'):
        gc_orphans(plain, MemShardIndex(), 'test')
    pyramid, index = _hashed_ladder()
    with pytest.raises(ValueError, match='no rows for this pyramid'):
        gc_orphans(pyramid, MemShardIndex(), 'test', apply=True)
    # A slot re-pointed at an old orphan between the listing and the delete is kept:
    # simulate with a registry whose rows change on the second read.
    victim = next(r for r in index.records if r.tier == 'd')
    orphan = put_shard_slot(pyramid.storage, pyramid.keyTemplate, victim.key.replace(victim.key.split('.')[-2], '{hash:10}'), b'old version')

    class Repointing(MemShardIndex):
        reads = 0
        def current_records(self, pyramid=None):
            self.reads += 1
            if self.reads >= 2:      # the re-read right before deleting sees the swap
                return [r for r in super().current_records(pyramid) if r is not victim] + [
                    replace(victim, key=orphan.key)
                ]
            return super().current_records(pyramid)

    reg = Repointing(records=list(index.records))
    far = datetime.now(timezone.utc) + timedelta(days=2)
    res = gc_orphans(pyramid, reg, 'test', grace=timedelta(0), now=far, apply=True)
    assert orphan.key in res.kept_repointed and orphan.key not in res.deleted
    assert pyramid.storage.get(orphan.key) == b'old version'


def test_adopt_registers_a_newer_orphan_for_a_slot_that_already_has_a_row():
    """A rewrite whose registration was lost: the slot has a row, and a newer
    hashed blob exists; adopt re-points the row at the newer blob."""
    import io

    import pyarrow.parquet as pq

    from pyrmts import put_shard_slot, write_tier_parquet
    from pyrmts_engine import adopt_unregistered

    pyramid, index = _hashed_ladder()
    row = next(r for r in index.records if r.tier == 'd')
    t = pq.read_table(io.BytesIO(pyramid.storage.get(row.key)))
    buf = io.BytesIO()
    write_tier_parquet(t.slice(0, max(1, t.num_rows - 1)), pyramid, out=buf)      # a legitimately different rewrite
    newer = put_shard_slot(pyramid.storage, pyramid.keyTemplate, row.key.replace(row.key.split('.')[-2], '{hash:10}'), buf.getvalue())
    assert newer.put and newer.key != row.key
    adopted = adopt_unregistered(pyramid, index, 'test', (FROM, TO))
    assert [a.key for a in adopted] == [newer.key]
    assert index.lookup(row.tier, row.shard_dur, row.period_start_ms).key == newer.key


# ── windowed discovery (`specs/done/tick-discovery-without-full-list.md`)

class CountingStorage:
    """A `Storage` that counts its calls by method name."""

    def __init__(self, inner) -> None:
        from collections import Counter
        self.inner = inner
        self.calls = Counter()

    def __getattr__(self, name: str):
        attr = getattr(self.inner, name)
        if not callable(attr):
            return attr

        def counted(*args, **kwargs):
            self.calls[name] += 1
            return attr(*args, **kwargs)

        return counted


def test_run_extension_fill_window_heads_only_what_became_buildable():
    """At TO (Jan 8), a 2-day window holds `h@4d 2026-01-03` (buildable Jan 7)
    but not `h@4d 2025-12-30` (Jan 3). The window's three candidates
    (that `h@4d` and two present `q@1d` tiles) are HEADed, no LIST; the
    `h@4d` is filled: HEAD of its key, HEADs of its four `h@1d` tiles, read.
    Its bytes are the full discovery's."""
    from datetime import timedelta
    from pyrmts_engine import run_extension_fill

    full = build_base_ladder()
    assert [(r.gap.key, r.status) for r in run_extension_fill(full, genesis=FROM, now=TO, pyramid_name='test')] == [
        ('pyr/h/4d/2025-12-30.parquet', 'wrote'),
        (H4D_KEY, 'wrote'),
    ]
    base = build_base_ladder()
    storage = CountingStorage(base.storage)
    pyramid = replace(base, storage=storage)
    results = run_extension_fill(pyramid, genesis=FROM, now=TO, pyramid_name='test', window=timedelta(days=2))
    assert [(r.gap.key, r.status) for r in results] == [(H4D_KEY, 'wrote')]
    assert dict(storage.calls) == {'get_with_etag': 1, 'head': 8, 'get': 4, 'put': 1}
    assert base.storage.get(H4D_KEY) == full.storage.get(H4D_KEY)


def test_run_extension_fill_window_with_stale_before_discovers_in_full():
    from datetime import timedelta
    from pyrmts_engine import run_extension_fill

    kw = dict(genesis=FROM, now=TO, pyramid_name='test', stale_before=datetime(2100, 1, 1, tzinfo=timezone.utc))
    full = run_extension_fill(build_base_ladder(), **kw)
    base = build_base_ladder()
    storage = CountingStorage(base.storage)
    windowed = run_extension_fill(replace(base, storage=storage), window=timedelta(hours=1), **kw)
    assert [(r.gap.key, r.status) for r in windowed] == [(r.gap.key, r.status) for r in full]
    assert storage.calls['list_with_mtime'] == 1


def test_run_extension_fill_window_hashed_reads_the_registry_window():
    """Hashed: the window's existence comes from one registry read of the
    rows ending at or after the earliest candidate's end (Jan 7), not from
    the whole registry or a LIST; source tiles resolve through `lookup`."""
    from datetime import timedelta
    from pyrmts_engine import run_extension_fill
    from pyrmts_engine.shard_index import MemShardIndex

    ref, ref_index = _hashed_ladder()
    ref_results = run_extension_fill(ref, genesis=FROM, now=TO, pyramid_name='test', shard_index=ref_index)

    class Counting(MemShardIndex):
        reads: list = []

        def current_records(self, pyramid=None, period_end_from_ms=None):
            self.reads.append(period_end_from_ms)
            return super().current_records(pyramid, period_end_from_ms)

    base, index = _hashed_ladder()
    counted = Counting(records=list(index.records))
    storage = CountingStorage(base.storage)
    pyramid = replace(base, storage=storage)
    results = run_extension_fill(
        pyramid, genesis=FROM, now=TO, pyramid_name='test', shard_index=counted, window=timedelta(days=2))
    slot = 'pyr/h/4d/2026-01-03.{hash:10}.parquet'
    assert [(r.gap.key, r.status) for r in results] == [(slot, 'wrote')]
    assert counted.reads == [int(datetime(2026, 1, 7, tzinfo=timezone.utc).timestamp() * 1000)]
    assert storage.calls['list_with_mtime'] == 0
    want = next(r for r in ref_results if r.gap.key == slot)
    assert (results[0].key, base.storage.get(results[0].key)) == (want.key, ref.storage.get(want.key))
