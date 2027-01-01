from datetime import datetime, timedelta, timezone
from math import exp, log
from random import Random

import pytest

from pyrmts import (
    add_span,
    bins_in_range,
    floor_to_span,
    format_period,
    nominal_delta_ms,
    parse_duration,
    parse_period,
    shard_periods_covering,
)
from pyrmts.axis import ParsedTimeSpan


UTC = timezone.utc


def test_parse_duration():
    assert parse_duration('1min') == ParsedTimeSpan(count=1, unit='min')
    assert parse_duration('5min') == ParsedTimeSpan(count=5, unit='min')
    assert parse_duration('2h')   == ParsedTimeSpan(count=2, unit='h')
    assert parse_duration('1mo')  == ParsedTimeSpan(count=1, unit='mo')
    assert parse_duration('1y')   == ParsedTimeSpan(count=1, unit='y')


def test_add_span_fixed_width():
    t = datetime(2026, 5, 10, 12, 34, tzinfo=UTC)
    assert add_span(t, parse_duration('5min')) == datetime(2026, 5, 10, 12, 39, tzinfo=UTC)
    assert add_span(t, parse_duration('1h'))   == datetime(2026, 5, 10, 13, 34, tzinfo=UTC)
    assert add_span(t, parse_duration('1d'))   == datetime(2026, 5, 11, 12, 34, tzinfo=UTC)


def test_add_span_calendar():
    t = datetime(2026, 5, 10, tzinfo=UTC)
    assert add_span(t, parse_duration('1mo'))  == datetime(2026, 6, 10, tzinfo=UTC)
    assert add_span(t, parse_duration('8mo'))  == datetime(2027, 1, 10, tzinfo=UTC)
    assert add_span(t, parse_duration('1y'))   == datetime(2027, 5, 10, tzinfo=UTC)


def test_floor_to_span():
    t = datetime(2026, 5, 10, 12, 34, 56, 789_000, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('1min')) == datetime(2026, 5, 10, 12, 34, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('1h'))   == datetime(2026, 5, 10, 12, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('1d'))   == datetime(2026, 5, 10, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('1mo'))  == datetime(2026, 5, 1, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('1y'))   == datetime(2026, 1, 1, tzinfo=UTC)


def test_floor_to_span_multi():
    t = datetime(2026, 5, 10, 12, 7, 0, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('5min')) == datetime(2026, 5, 10, 12, 5, tzinfo=UTC)
    assert floor_to_span(t, parse_duration('15min')) == datetime(2026, 5, 10, 12, 0, tzinfo=UTC)


def test_bins_in_range():
    f = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    t = datetime(2026, 5, 10, 13, 0, tzinfo=UTC)
    assert bins_in_range(f, t, '1min') == 60
    assert bins_in_range(f, t, '5min') == 12
    assert bins_in_range(f, t, '1h')   == 1
    assert bins_in_range(f, f, '1min') == 0


def _bins_by_stepping(from_: datetime, to: datetime, bin: str) -> int:
    """`bins_in_range` stepped bin by bin (its former body): the oracle its
    closed form must match."""
    if to <= from_:
        return 0
    span = parse_duration(bin)
    n, t = 0, floor_to_span(from_, span)
    while t < to:
        n += 1
        t = add_span(t, span)
    return n


_BINS = ['1min', '15min', '1h', '3h', '6h', '12h', '1d', '3d', '7d', '14d', '1mo', '2mo', '3mo', '5mo', '6mo', '1y', '2y', '4y']


def test_bins_in_range_boundaries():
    def at(*a: int) -> datetime:
        return datetime(*a, tzinfo=UTC)
    assert bins_in_range(at(2026, 1, 1, 0, 7), at(2026, 1, 1, 1), '15min') == 4
    assert bins_in_range(at(2026, 1, 1, 0, 7), at(2026, 1, 1, 1, 0, 0, 1), '15min') == 5
    assert bins_in_range(at(2026, 1, 1), at(2026, 4, 1), '1mo') == 3
    assert bins_in_range(at(2026, 1, 1), at(2026, 4, 1), '3mo') == 1
    assert bins_in_range(at(2026, 1, 1), at(2026, 4, 1, 0, 0, 0, 1), '3mo') == 2
    # 5mo bins from 2025-11, 2026-04 and 2026-09 overlap 2026.
    assert bins_in_range(at(2026, 1, 1), at(2027, 1, 1), '5mo') == 3
    assert bins_in_range(at(2013, 6, 1), at(2027, 2, 1), '1mo') == 164
    assert bins_in_range(at(2013, 6, 1), at(2027, 2, 1), '1y') == 15
    assert bins_in_range(at(2026, 1, 2), at(2026, 1, 1), '1d') == 0
    # Naive datetimes are UTC, as elsewhere in `axis`.
    assert bins_in_range(datetime(2026, 1, 1), datetime(2026, 1, 3), '1d') == 2


def test_bins_in_range_matches_stepping():
    rand = Random(20261231)
    lo = datetime(1990, 1, 1, tzinfo=UTC).timestamp()
    hi = datetime(2030, 1, 1, tzinfo=UTC).timestamp()

    def align(t: datetime, bin: str) -> datetime:
        """Raw (to the microsecond), or floored to a day, a month or the bin."""
        return [t, floor_to_span(t, parse_duration('1d')), floor_to_span(t, parse_duration('1mo')), floor_to_span(t, parse_duration(bin))][rand.randrange(4)]

    mismatches = []
    for _ in range(4000):
        bin = rand.choice(_BINS)
        # Log-uniform from a minute to ~13 years, at most 1,000 bins (the
        # oracle's cost).
        max_s = min(13 * 365.25 * 86_400, 1_000 * nominal_delta_ms(bin) / 1000)
        length = timedelta(seconds=exp(log(60) + rand.random() * log(max_s / 60)))
        from_ = align(datetime.fromtimestamp(rand.uniform(lo, hi), tz=UTC), bin)
        to = align(from_ + length, bin)
        got, want = bins_in_range(from_, to, bin), _bins_by_stepping(from_, to, bin)
        if got != want:
            mismatches.append((from_, to, bin, got, want))
    assert mismatches == []


def test_shard_periods_covering_calendar():
    f = datetime(2026, 5, 1, tzinfo=UTC)
    t = datetime(2026, 7, 1, tzinfo=UTC)
    periods = shard_periods_covering(f, t, '1mo')
    assert [p.label for p in periods] == ['2026-05', '2026-06']
    assert periods[0].start == datetime(2026, 5, 1, tzinfo=UTC)
    assert periods[0].end   == datetime(2026, 6, 1, tzinfo=UTC)


def test_shard_periods_covering_hourly():
    f = datetime(2026, 5, 10, 23, 45, tzinfo=UTC)
    t = datetime(2026, 5, 11, 1, 15, tzinfo=UTC)
    periods = shard_periods_covering(f, t, '1h')
    assert [p.label for p in periods] == [
        '2026-05-10T23',
        '2026-05-11T00',
        '2026-05-11T01',
    ]


def test_format_period():
    t = datetime(2026, 5, 10, 12, 34, tzinfo=UTC)
    assert format_period(t, parse_duration('1y'))   == '2026'
    assert format_period(t, parse_duration('1mo'))  == '2026-05'
    assert format_period(t, parse_duration('1d'))   == '2026-05-10'
    assert format_period(t, parse_duration('1h'))   == '2026-05-10T12'
    assert format_period(t, parse_duration('1min')) == '2026-05-10T12-34'


def test_parse_period_inverts_format_period():
    t = datetime(2026, 5, 10, 12, 34, tzinfo=UTC)
    assert [parse_period(format_period(t, parse_duration(d))) for d in ('1y', '1mo', '1d', '1h', '1min')] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 5, 1, tzinfo=UTC),
        datetime(2026, 5, 10, tzinfo=UTC),
        datetime(2026, 5, 10, 12, tzinfo=UTC),
        datetime(2026, 5, 10, 12, 34, tzinfo=UTC),
    ]
    with pytest.raises(ValueError, match="not a period label: '2026-5'"):
        parse_period('2026-5')


def test_calendar_floor_parity():
    """`fixtures/calendar-floors.json` (`specs/calendar-units.md`): the
    normative multi-unit calendar-floor table, generated by JS `floorToSpan`
    (the deployed reference) and asserted verbatim by both suites. Pins
    `Nmo` month-of-year tiling and `Ny` year-0 (NOT epoch) anchoring."""
    import json
    from pathlib import Path

    fixture = json.loads(
        (Path(__file__).parents[3] / 'fixtures' / 'calendar-floors.json').read_text()
    )
    got = [
        {
            **c,
            'floor': floor_to_span(
                datetime.fromisoformat(c['t']), parse_duration(c['span'])
            ).strftime('%Y-%m-%dT%H:%M:%S.000Z'),
        }
        for c in fixture['cases']
    ]
    assert got == fixture['cases']


def test_multi_unit_calendar_spans():
    from pyrmts import ceil_to_span

    assert ceil_to_span(datetime(2026, 2, 15, tzinfo=UTC), parse_duration('3mo')) == datetime(2026, 4, 1, tzinfo=UTC)
    assert ceil_to_span(datetime(2026, 4, 1, tzinfo=UTC), parse_duration('3mo')) == datetime(2026, 4, 1, tzinfo=UTC)
    assert bins_in_range(datetime(2026, 1, 1, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC), '3mo') == 4
    assert bins_in_range(datetime(2026, 1, 1, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC), '2mo') == 6

    periods = shard_periods_covering(
        datetime(2026, 1, 15, tzinfo=UTC), datetime(2026, 7, 2, tzinfo=UTC), '3mo',
    )
    assert [(p.label, p.start.isoformat(), p.end.isoformat()) for p in periods] == [
        ('2026-01', '2026-01-01T00:00:00+00:00', '2026-04-01T00:00:00+00:00'),
        ('2026-04', '2026-04-01T00:00:00+00:00', '2026-07-01T00:00:00+00:00'),
        ('2026-07', '2026-07-01T00:00:00+00:00', '2026-10-01T00:00:00+00:00'),
    ]
    periods = shard_periods_covering(
        datetime(2023, 6, 1, tzinfo=UTC), datetime(2024, 6, 1, tzinfo=UTC), '4y',
    )
    assert [(p.label, p.start.isoformat(), p.end.isoformat()) for p in periods] == [
        ('2020', '2020-01-01T00:00:00+00:00', '2024-01-01T00:00:00+00:00'),
        ('2024', '2024-01-01T00:00:00+00:00', '2028-01-01T00:00:00+00:00'),
    ]


def test_month_spans_drift_on_year0_grid():
    """`Nmo` widths that don't divide 12 are legal and drift across years
    (`specs/calendar-composition-and-query-limits.md` §1): from 2026-01 the
    5mo grid is …, 2025-11, 2026-04, 2026-09, …"""
    span5 = parse_duration('5mo')
    assert floor_to_span(datetime(2026, 1, 15, 12, tzinfo=UTC), span5) == datetime(2025, 11, 1, tzinfo=UTC)
    assert floor_to_span(datetime(2026, 5, 10, tzinfo=UTC), span5) == datetime(2026, 4, 1, tzinfo=UTC)
    assert floor_to_span(datetime(2026, 4, 1, tzinfo=UTC), span5) == datetime(2026, 4, 1, tzinfo=UTC)
    assert floor_to_span(datetime(2026, 5, 10, tzinfo=UTC), parse_duration('7mo')) == datetime(2025, 12, 1, tzinfo=UTC)
    # `Ny ≡ (12N)mo` identity under year-0 anchoring.
    assert floor_to_span(datetime(2026, 5, 10, tzinfo=UTC), parse_duration('48mo')) == datetime(2024, 1, 1, tzinfo=UTC)
    assert floor_to_span(datetime(2026, 5, 10, tzinfo=UTC), parse_duration('4y')) == datetime(2024, 1, 1, tzinfo=UTC)
