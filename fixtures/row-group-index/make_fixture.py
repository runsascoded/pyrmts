#!/usr/bin/env python
"""Writes `fixture.parquet`, the shard both row-group index fills (TS
`rowGroupFill`, Python `pyrmts.row_group_index.row_group_fill`) are checked
against in `golden.json` (`specs/done/write-time-row-group-index.md`).

Three row groups of 4 rows, with the stat types the fills must agree on: a
UTC ms timestamp and a µs one, a dictionary-encoded string, ints (one
unsigned, one named "1", which JS orders first in an object), floats whose
shortest decimal forms switch to exponent notation, a date, a decimal, a
string whose max starts with a BOM, invalid UTF-8 in a binary column, a
boolean (not indexed), and a column that is all null in one row group.
Columns use two codecs (Snappy, and none: hyparquet reads others only with extra decompressors). Rerun it to change the fixture, then regenerate
`golden.json` (`UPDATE_GOLDEN=1` on the TS test).

Also writes `sorted.parquet`, for fences (`specs/done/row-group-fences.md`): ten
row groups of 4 rows sorted by `cell` in UTF-8 order (which puts U+FFFF
before an astral character, unlike UTF-16), with a cell spanning a row-group
boundary; `n` ascending through integers and reals; `dt` cycling per cell
(not sorted); `eq` the same in every row; and `gap`, sorted but all null in
one row group."""
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

UTC = timezone.utc
t0 = datetime(2026, 1, 1, tzinfo=UTC)
rows = 12

table = pa.table({
    'dt': pa.array([t0.replace(hour=i) for i in range(rows)], pa.timestamp('ms', tz='UTC')),
    'cell': pa.array(['s:3617.07', '89c25', '89c25', 's:3617.07', '89c24', 'a', 'a', 'b', 'café', 'z☃', 'z☃', 'zz'], pa.string()),
    'n': pa.array([-5, 0, 7, 2**53 + 2, 1, 2, 3, 4, -(2**60), 9, 10, 11], pa.int64()),
    'x': pa.array([1e-7, 0.1, 2.5, 1e21, 1e-6, 123456789.125, -0.0, 3.0, 1.5e300, -2.5e-300, 0.000123, 1e20], pa.float64()),
    'f': pa.array([0.1, 1.5, -2.25, 3.4e38, 1e-3, 2, 3, 4, 5, 6, 7, 8], pa.float32()),
    'd': pa.array([date(2026, 1, i + 1) for i in range(rows)], pa.date32()),
    'ts_us': pa.array([datetime(1969, 12, 31, 23, 59, 59, 999_999 - i) for i in range(rows)], pa.timestamp('us')),
    'u': pa.array([2**32 - 1, 0, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], pa.uint32()),
    '1': pa.array(list(range(rows)), pa.int32()),
    'dec': pa.array([Decimal(f'{i}.{i:02d}') for i in range(rows)], pa.decimal128(9, 2)),
    'bom': pa.array(['a', '\ufeffz', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k'], pa.string()),
    'bin': pa.array([b'\xff\xfe', b'a', b'b', b'c', b'd', b'e', b'f', b'g', b'h', b'\x00', b'j', b'k'], pa.binary()),
    'flag': pa.array([True, False] * 6, pa.bool_()),
    'maybe': pa.array([1, 2, 3, 4, None, None, None, None, 9, 10, 11, 12], pa.int64()),
})

pq.write_table(
    table,
    Path(__file__).parent / 'fixture.parquet',
    row_group_size=4,
    use_dictionary=['cell'],
    compression={c: 'none' if c in ('cell', 'x') else 'snappy' for c in table.column_names},
    write_statistics=True,
)

cells = ['89c24', '89c25', '89c25', '89c25', '89c25', '89c25', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j',
         'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r', 's:3617.07', 's:3618', 'z', 'zz', 'é', 'éa', '☃', '☃☃',
         '\uffff', '\uffff', '\uffff', '\uffffa', '😀', '😀', '😀a', '😀b']
assert cells == sorted(cells, key=lambda c: c.encode())
sorted_rows = len(cells)
sorted_table = pa.table({
    'cell': pa.array(cells, pa.string()),
    'dt': pa.array([t0.replace(hour=i % 3) for i in range(sorted_rows)], pa.timestamp('ms', tz='UTC')),
    'n': pa.array([i / 2 for i in range(sorted_rows)], pa.float64()),
    'eq': pa.array(['x'] * sorted_rows, pa.string()),
    'gap': pa.array([None if 12 <= i < 16 else i for i in range(sorted_rows)], pa.int64()),
})
pq.write_table(
    sorted_table,
    Path(__file__).parent / 'sorted.parquet',
    row_group_size=4,
    compression='snappy',
    write_statistics=True,
)
