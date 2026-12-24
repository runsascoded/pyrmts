"""Windowed tick discovery (`specs/done/tick-discovery-without-full-list.md`):
a day of 5-minute cron ticks run twice over the same raw feed, once with
full discovery every tick and once windowed (HEADs for what became
buildable in the last 30 minutes, a full LIST on each hour's first tick).
Both write the same shards with the same bytes; the only difference is
that a gap outside the window waits for the hour's fsck slot. The storage
calls each tick makes are pinned."""
from __future__ import annotations

import io
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import polars as pl
import pyarrow as pa

from pyrmts import MemStorage, Tier
from pyrmts_ops import LambdaApp, in_fsck_slot, lambda_entry

from fixture_pyramid import CELLS, make_pyramid

G = datetime(2026, 1, 2, tzinfo=timezone.utc)
M5 = 5 * 60_000
#: Raw minutes are final 7 minutes after they end (the poller's window).
FINALITY = timedelta(minutes=7)
#: An outage: raw data for [02:00, 02:15) arrives only at 03:40.
OUTAGE = (G + timedelta(hours=2), G + timedelta(hours=2, minutes=15))
RECOVERED = G + timedelta(hours=3, minutes=40)
#: Ticks like ctbk's `cron(4/5 * * * ? *)`, through 12:09.
TICKS = [G + timedelta(minutes=4 + 5 * i) for i in range(146)]


class CountingStorage:
    """A `Storage` that counts its calls by method name, per tick."""

    def __init__(self, inner) -> None:
        self.inner = inner
        self.calls: Counter[str] = Counter()
        self.puts: list[str] = []

    def __getattr__(self, name: str):
        attr = getattr(self.inner, name)
        if not callable(attr):
            return attr

        def counted(*args, **kwargs):
            self.calls[name] += 1
            if name == 'put':
                self.puts.append(args[0])
            return attr(*args, **kwargs)

        return counted


def raw_frame(start_ms: int, end_ms: int) -> pl.DataFrame:
    """The raw feed at 5-minute bins: a pure function of the bin index."""
    rows = []
    for ms in range(start_ms, end_ms, M5):
        i = ms // M5
        for c, cell in enumerate(CELLS):
            rows.append({
                'cell': cell, 'dt': ms,
                'bikes': f'{{"{i % 3}":1}}',
                'rides': (i + c) % 7,
                'temp_n': 1, 'temp_sum': float(i), 'temp_sumsq': float(i * i),
            })
    return pl.DataFrame(rows)


#: The simulated time: the fill path hands `raw_fill` the wall clock.
CLOCK: dict[str, datetime] = {}


def raw_fill(hole: tuple[datetime, datetime], _wall: datetime) -> pa.Table | None:
    s, e = hole
    now = CLOCK['now']
    if e > now - FINALITY:
        return None
    if s < OUTAGE[1] and OUTAGE[0] < e and now < RECOVERED:
        return None
    return raw_frame(int(s.timestamp() * 1000), int(e.timestamp() * 1000)).to_arrow()


def pyramid(storage):
    p = make_pyramid(storage)
    return replace(p, tiers=[
        Tier(name='m', bin='5min', shards=('15min', '1h', '6h')),
        Tier(name='h', bin='1h', shards=('6h', '12h')),
    ])


def run_day(window: timedelta | None) -> tuple[dict[str, bytes], list[tuple[str, list[str]]], dict[str, dict]]:
    """Every tick's writes and storage calls, and the final storage."""
    mem = MemStorage()
    storage = CountingStorage(mem)
    p = pyramid(storage)
    app = LambdaApp(pyramid=p, pyramid_name='test', genesis=G, raw_fill=raw_fill, discovery_window=window)
    writes: list[tuple[str, list[str]]] = []
    calls: dict[str, dict] = {}
    for now in TICKS:
        CLOCK['now'] = now
        storage.calls.clear()
        storage.puts.clear()
        lambda_entry({}, load=lambda name, event: app, default_config='test', now=now)
        hhmm = now.strftime('%H:%M')
        if storage.puts:
            writes.append((hhmm, list(storage.puts)))
        calls[hhmm] = dict(sorted(storage.calls.items()))
    return {k: mem.get(k) for k in mem.list('')}, writes, calls


def test_in_fsck_slot():
    at = lambda h, m: datetime(2026, 1, 2, h, m, tzinfo=timezone.utc)
    slot = timedelta(minutes=5)
    assert [in_fsck_slot(at(h, m), '1h', slot) for h, m in [(4, 4), (4, 5), (4, 59), (0, 0)]] == [True, False, False, True]
    assert [in_fsck_slot(at(h, m), '1d', slot) for h, m in [(0, 4), (1, 4)]] == [True, False]


def test_windowed_ticks_write_what_full_ticks_write():
    full_store, full_writes, full_calls = run_day(None)
    win_store, win_writes, win_calls = run_day(timedelta(minutes=30))

    # Same shards, same bytes.
    assert win_store == full_store
    assert len(full_store) == 49

    # Same writes in the same order, except the shard the outage held up.
    # `m@1h 02:00` became buildable at 03:00, but its 02:00 quarter-hour
    # had no raw data until 03:40. The full ticks fill it at 03:44. The
    # window (30 minutes) had moved past it by then, so the windowed ticks
    # fill it at the 04:04 fsck slot.
    held = 'pyr/m/1h/2026-01-02T02.parquet'
    assert [w for w in full_writes if w not in win_writes] == [('03:44', [held])]
    assert [w for w in win_writes if w not in full_writes] == [('04:04', [held])]

    # The full ticks LIST every time; the windowed ones only in the slot.
    assert {t for t, c in full_calls.items() if c.get('list_with_mtime') != 1} == set()
    assert sorted(t for t, c in win_calls.items() if 'list_with_mtime' in c) == [f'{h:02d}:04' for h in range(13)]

    # Every tick reads the invalidation journal (`get_with_etag`).
    # 05:04, the slot: one LIST; `m@1h 04:00` is buildable, but its last
    # quarter-hour's raw data isn't final until 05:07 (HEAD of the gap's
    # key, then no inputs).
    assert win_calls['05:04'] == {'get_with_etag': 1, 'head': 1, 'list_with_mtime': 1}
    # 05:09: the window holds `m@1h 04:00` alone (HEAD: missing), so it's
    # filled: HEAD of its key, HEADs of its four quarter-hours (three
    # present, read; the last from raw).
    assert win_calls['05:09'] == {'get': 3, 'get_with_etag': 1, 'head': 6, 'put': 1}
    assert full_calls['05:09'] == {'get': 3, 'get_with_etag': 1, 'head': 1, 'list_with_mtime': 1, 'put': 1}
    # 05:24: the window holds `m@1h 04:00` and `m@15min 05:00` (two HEADs);
    # the latter is missing and now final: HEAD of its key, fill from raw.
    assert win_calls['05:24'] == {'get_with_etag': 1, 'head': 3, 'put': 1}
    # 05:29: both present.
    assert win_calls['05:29'] == {'get_with_etag': 1, 'head': 2}
