"""Time-axis arithmetic. UTC throughout; calendar-correct for `mo`/`y` units
(variable-width) and millisecond-multiplied for fixed-width units. Mirrors
`js/packages/pyrmts/src/axis.ts`."""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .types import TimeUnit


_MS: dict[str, int] = {
    'min': 60_000,
    'h':   60 * 60_000,
    'd':   24 * 60 * 60_000,
}

_SPAN_RE = re.compile(r'^(\d+)(min|h|d|mo|y)$')


@dataclass(frozen=True)
class ParsedTimeSpan:
    count: int
    unit: TimeUnit


def parse_duration(s: str) -> ParsedTimeSpan:
    m = _SPAN_RE.match(s)
    if not m:
        raise ValueError(f"Not a valid Duration: {s!r}")
    return ParsedTimeSpan(count=int(m.group(1)), unit=m.group(2))  # type: ignore[arg-type]


def is_duration(s: str) -> bool:
    """Whether `s` parses as a Duration (`5min`, `1d`, `1mo`, …); shard
    strings that aren't time spans (`1run`) don't."""
    return _SPAN_RE.match(s) is not None


def nominal_delta_ms(dur: str) -> int:
    """Nominal width in ms — for ordering/eligibility comparisons only.
    Calendar entries use nominal 30d/365d (a month has no fixed ms
    width); fixed entries are exact. Never use for cursor arithmetic —
    that's `add_span`/`floor_to_span`/`ceil_to_span`."""
    span = parse_duration(dur)
    if span.unit == 'mo':
        return span.count * 30 * _MS['d']
    if span.unit == 'y':
        return span.count * 365 * _MS['d']
    return span.count * _MS[span.unit]


def _ensure_utc(t: datetime) -> datetime:
    if t.tzinfo is None:
        return t.replace(tzinfo=timezone.utc)
    return t.astimezone(timezone.utc)


def add_span(t: datetime, span: ParsedTimeSpan) -> datetime:
    t = _ensure_utc(t)
    count, unit = span.count, span.unit
    if unit == 'mo':
        m = t.month - 1 + count
        y = t.year + m // 12
        return t.replace(year=y, month=m % 12 + 1)
    if unit == 'y':
        return t.replace(year=t.year + count)
    delta_ms = count * _MS[unit]
    return datetime.fromtimestamp((t.timestamp() * 1000 + delta_ms) / 1000, tz=timezone.utc)


def floor_to_span(t: datetime, span: ParsedTimeSpan) -> datetime:
    t = _ensure_utc(t)
    count, unit = span.count, span.unit
    if count != 1:
        # Multi-unit calendar spans (`specs/calendar-units.md`,
        # `specs/calendar-composition-and-query-limits.md` §1; JS
        # `floorToSpan` is the deployed reference): `Nmo` floors
        # months-since-year-0 (`M = 12*yyyy + (mm-1)`) to a multiple of N —
        # any N is legal, widths that don't divide 12 drift across years;
        # `Ny` is year-0 anchored, so `Ny ≡ (12N)mo` for all N.
        if unit == 'mo':
            m = (12 * t.year + t.month - 1) // count * count
            return t.replace(year=m // 12, month=m % 12 + 1, day=1, hour=0, minute=0, second=0, microsecond=0)
        if unit == 'y':
            return t.replace(year=t.year // count * count, month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
        bin_ms = count * _MS[unit]
        ms = int(t.timestamp() * 1000)
        floored = (ms // bin_ms) * bin_ms
        return datetime.fromtimestamp(floored / 1000, tz=timezone.utc)
    if unit == 'min':
        return t.replace(second=0, microsecond=0)
    if unit == 'h':
        return t.replace(minute=0, second=0, microsecond=0)
    if unit == 'd':
        return t.replace(hour=0, minute=0, second=0, microsecond=0)
    if unit == 'mo':
        return t.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if unit == 'y':
        return t.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    raise AssertionError(f"unreachable: {unit}")


def ceil_to_span(t: datetime, span: ParsedTimeSpan) -> datetime:
    """`t` if span-aligned, else the next span boundary."""
    floored = floor_to_span(t, span)
    return floored if floored == t else add_span(floored, span)


def bins_in_range(from_: datetime, to: datetime, bin: str) -> int:
    """Count bins of `bin` overlapping `[from_, to)`. Bins are span-aligned,
    so the count is the last overlapping bin's index minus the first's, plus
    one: fixed bins are indexed from the epoch, calendar bins by year-0 month
    index (as `floor_to_span` grids them). O(1); see
    `specs/done/worker-request-cost.md`. Twin of JS `binsInRange`."""
    from_, to = _ensure_utc(from_), _ensure_utc(to)
    if to <= from_:
        return 0
    span = parse_duration(bin)
    if span.unit not in ('mo', 'y'):
        width = timedelta(milliseconds=span.count * _MS[span.unit])
        return -(-(to - _EPOCH) // width) - (from_ - _EPOCH) // width
    months = 12 * span.count if span.unit == 'y' else span.count
    # The last month starting before `to`.
    on_month_start = to == datetime(to.year, to.month, 1, tzinfo=timezone.utc)
    last = _month_index(to) - on_month_start
    return last // months - _month_index(from_) // months + 1


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _month_index(t: datetime) -> int:
    """Months since year 0: `floor_to_span`'s calendar grid."""
    return 12 * t.year + t.month - 1


@dataclass(frozen=True)
class ShardPeriod:
    start: datetime
    end: datetime
    label: str


def shard_periods_covering(from_: datetime, to: datetime, shard: str) -> list[ShardPeriod]:
    """Enumerate shard periods covering `[from, to)`."""
    if shard == '1run':
        raise NotImplementedError("'1run' shards are step-axis only; not yet supported")
    span = parse_duration(shard)
    out: list[ShardPeriod] = []
    cursor = floor_to_span(from_, span)
    while cursor < to:
        nxt = add_span(cursor, span)
        out.append(ShardPeriod(start=cursor, end=nxt, label=format_period(cursor, span)))
        cursor = nxt
    return out


def format_period(t: datetime, span: ParsedTimeSpan) -> str:
    """Format a UTC instant as a `{period}` substitution string."""
    t = _ensure_utc(t)
    yyyy = f"{t.year:04d}"
    mm = f"{t.month:02d}"
    dd = f"{t.day:02d}"
    hh = f"{t.hour:02d}"
    mi = f"{t.minute:02d}"
    unit = span.unit
    if unit == 'y':   return yyyy
    if unit == 'mo':  return f"{yyyy}-{mm}"
    if unit == 'd':   return f"{yyyy}-{mm}-{dd}"
    if unit == 'h':   return f"{yyyy}-{mm}-{dd}T{hh}"
    if unit == 'min': return f"{yyyy}-{mm}-{dd}T{hh}-{mi}"
    raise AssertionError(f"unreachable: {unit}")


_PERIOD_RE = re.compile(r'^(\d{4})(?:-(\d{2})(?:-(\d{2})(?:T(\d{2})(?:-(\d{2}))?)?)?)?$')


def parse_period(label: str) -> datetime:
    """The UTC instant a `{period}` label starts at: the inverse of
    `format_period`, whose label is truncated to its span's unit."""
    m = _PERIOD_RE.match(label)
    if m is None:
        raise ValueError(f"not a period label: {label!r}")
    y, mo, d, h, mi = (int(g) if g else None for g in m.groups())
    return datetime(y, mo or 1, d or 1, h or 0, mi or 0, tzinfo=timezone.utc)
