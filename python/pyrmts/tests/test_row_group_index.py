"""`pyrmts.row_group_index`, the Python twin of the TS row-group index fill
(`specs/done/write-time-row-group-index.md`). The golden tests check it
against `fixtures/row-group-index/golden.json`, which
`js/packages/pyrmts-cfw/src/row-group-index.golden.test.ts` checks TS
against."""
from __future__ import annotations

import io
import json
import sqlite3
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyrmts import (
    D1RowGroupIndexSink,
    IndexingStorage,
    MemRowGroupIndexSink,
    MemStorage,
    PostRowGroupIndexSink,
    RowGroupIndexer,
    check_footer_thresholds,
    footer_length,
    put_shard,
    row_group_fill,
)
from pyrmts.row_group_index import _js_json, _js_number, _text, fill_statements, schema_sql

FIXTURES = Path(__file__).parents[3] / 'fixtures' / 'row-group-index'
GOLDEN = json.loads((FIXTURES / 'golden.json').read_text())
FIXTURE = (FIXTURES / 'fixture.parquet').read_bytes()


def golden_fill(case: dict) -> dict | None:
    opts = case['opts']
    return row_group_fill(
        GOLDEN['key'], FIXTURE, etag=GOLDEN['etag'], size=len(FIXTURE), now_ms=GOLDEN['now'],
        stats_cols=opts.get('statsCols'), fill_chunk_bytes=opts.get('fillChunkBytes', 512 * 1024),
    )


def test_golden_ddl():
    assert schema_sql() == GOLDEN['schemaSql']


@pytest.mark.parametrize('case', GOLDEN['cases'], ids=[c['name'] for c in GOLDEN['cases']])
def test_golden_fill_and_statements(case):
    fill = golden_fill(case)
    assert fill == case['fill']
    assert fill_statements(fill, scope=GOLDEN['scope']) == case['statements']


@pytest.mark.parametrize('case', GOLDEN['cases'], ids=[c['name'] for c in GOLDEN['cases']])
def test_golden_tail_only(case):
    # The fill needs only the footer, not the data before it.
    n = footer_length(FIXTURE)
    tail = FIXTURE[len(FIXTURE) - n - 8:]
    opts = case['opts']
    fill = row_group_fill(
        GOLDEN['key'], tail, etag=GOLDEN['etag'], size=len(FIXTURE), now_ms=GOLDEN['now'],
        stats_cols=opts.get('statsCols'), fill_chunk_bytes=opts.get('fillChunkBytes', 512 * 1024),
    )
    assert fill == case['fill']


def test_statements_fill_sqlite():
    case = GOLDEN['cases'][2]   # several INSERTs
    db = sqlite3.connect(':memory:')
    for sql in schema_sql():
        db.execute(sql)
    for s in fill_statements(golden_fill(case), scope='sc'):
        db.execute(s['sql'], s['binds'])
    assert db.execute('SELECT scope, key, etag, size, n_rgs, filled_at FROM pyramid_rg_files').fetchall() == [
        ('sc', GOLDEN['key'], GOLDEN['etag'], len(FIXTURE), 3, GOLDEN['now']),
    ]
    rows = db.execute('SELECT rg, row_start, num_rows, json_extract(stats, \'$."1"\') FROM pyramid_row_groups ORDER BY rg').fetchall()
    assert rows == [(0, 0, 4, '[0,3]'), (1, 4, 4, '[4,7]'), (2, 8, 4, '[8,11]')]


# Pairs from node's `JSON.stringify`.
JS_NUMBERS = [
    (0, '0'), (-0.0, '0'), (1, '1'), (-1, '-1'), (0.1, '0.1'), (1e-7, '1e-7'), (1e-6, '0.000001'),
    (0.000123, '0.000123'), (123456789.125, '123456789.125'), (1e21, '1e+21'), (1e20, '100000000000000000000'),
    (1.5e300, '1.5e+300'), (-2.5e-300, '-2.5e-300'), (2 ** 53, '9007199254740992'), (2 ** 53 + 2, '9007199254740994'),
    (2 ** 60, '1152921504606847000'), (-(2 ** 60), '-1152921504606847000'), (3.4e38, '3.4e+38'), (5e-324, '5e-324'),
    (1.7976931348623157e308, '1.7976931348623157e+308'), (0.30000000000000004, '0.30000000000000004'), (100.0, '100'),
    (1e16, '10000000000000000'), (1.23e-18, '1.23e-18'), (1.0000000000000002, '1.0000000000000002'),
]


@pytest.mark.parametrize('value,expected', JS_NUMBERS)
def test_js_number(value, expected):
    assert _js_number(value) == expected


def test_js_key_order():
    # Array-index keys first, ascending; then the rest in insertion order.
    d = {'b': 1, '10': 2, 'a': 3, '2': 4, '01': 5, '4294967295': 6, '4294967294': 7}
    assert _js_json(d) == '{"2":4,"10":2,"4294967294":7,"b":1,"a":3,"01":5,"4294967295":6}'


def test_text_decodes_as_text_decoder():
    # From node's `new TextDecoder().decode(…)`.
    assert [_text(bytes(b)) for b in [
        [0xef, 0xbb, 0xbf, 0x7a], [0xff, 0xfe], [0xf0, 0x80, 0x80], [0xe2, 0x98], [0x61, 0xef, 0xbb, 0xbf],
    ]] == ['z', '\ufffd\ufffd', '\ufffd\ufffd\ufffd', '\ufffd', 'a\ufeff']


def parquet(n_rows: int, rg: int = 2) -> bytes:
    buf = io.BytesIO()
    pq.write_table(pa.table({'dt': pa.array(range(n_rows), pa.int64()), 'cell': [f'c{i}' for i in range(n_rows)]}), buf, row_group_size=rg)
    return buf.getvalue()


def indexing(storage, **kw):
    sink = MemRowGroupIndexSink()
    return IndexingStorage(storage, RowGroupIndexer(sink, now=lambda: 7, **kw)), sink


def test_indexer_indexes_footers_at_or_over_the_threshold():
    small, big = parquet(4), parquet(400)
    n_small, n_big = footer_length(small), footer_length(big)
    storage, sink = indexing(MemStorage(), index_min_footer_bytes=n_big)
    assert storage.put('small.parquet', small) == MemStorage().put('x', small)
    storage.put('big.parquet', big)
    storage.put('notes.txt', b'hello')
    assert sorted(sink.fills) == ['big.parquet']
    assert sink.fills['big.parquet'] == row_group_fill('big.parquet', big, etag=storage.head('big.parquet')['etag'], size=len(big), now_ms=7)
    assert n_small < n_big


def test_should_index_adds_smaller_shards():
    storage, sink = indexing(MemStorage(), index_min_footer_bytes=1 << 30, should_index=lambda key, n: key.startswith('hot/'))
    storage.put('hot/a.parquet', parquet(4))
    storage.put('tip/a.parquet', parquet(4))
    assert sorted(sink.fills) == ['hot/a.parquet']


def test_an_unindexable_footer_the_policy_wants_raises():
    buf = io.BytesIO()
    pq.write_table(pa.table({'s': pa.array([{'a': 1}], pa.struct([('a', pa.int64())]))}), buf)
    storage, sink = indexing(MemStorage(), index_min_footer_bytes=0)
    with pytest.raises(ValueError, match=r"^RowGroupIndexer: n\.parquet: footer \(\d+ bytes\) can't be indexed"):
        storage.put('n.parquet', buf.getvalue())
    assert sink.fills == {}


class RangeLog(MemStorage):
    def __init__(self) -> None:
        super().__init__()
        self.ranges: list[tuple[int, int]] = []

    def get_range(self, key, start, end):
        self.ranges.append((start, end))
        return super().get_range(key, start, end)


def test_index_stored_reads_only_the_footer():
    data = parquet(400)
    inner = RangeLog()
    inner.put('k.parquet', data)
    storage, sink = indexing(inner, index_min_footer_bytes=0)
    n = footer_length(data)
    # A tail shorter than the footer: one more read, for the rest of it.
    assert storage.index_stored('k.parquet', tail_bytes=256) == sink.fills['k.parquet']
    assert inner.ranges == [(len(data) - 256, len(data)), (len(data) - n - 8, len(data) - 256)]
    assert sink.fills['k.parquet'] == row_group_fill('k.parquet', data, etag=inner.head('k.parquet')['etag'], size=len(data), now_ms=7)
    inner.ranges.clear()
    storage.index_stored('k.parquet')
    assert inner.ranges == [(max(0, len(data) - 65536), len(data))]
    assert storage.index_stored('gone.parquet') is None


def test_put_shard_indexes_bytes_it_finds_already_there():
    # Written before the storage indexed; a rebuild finds the same bytes.
    inner = MemStorage()
    template = 'p/{tier}/{shard}/{period}.{hash:10}.parquet'
    values = {'tier': 'h', 'shard': '1d', 'period': '2026-01-01'}
    data = parquet(40)
    first = put_shard(inner, template, values, data)
    storage, sink = indexing(inner, index_min_footer_bytes=0)
    again = put_shard(storage, template, values, data)
    assert (first.put, again.put, again.key) == (True, False, first.key)
    assert sorted(sink.fills) == [first.key]
    assert sink.fills[first.key]['etag'] == inner.head(first.key)['etag']


def test_d1_sink_runs_the_fill_statements_as_one_batch():
    batches = []
    sink = D1RowGroupIndexSink(scope='sc', batch=batches.append)
    fill = golden_fill(GOLDEN['cases'][2])
    sink.put(fill)
    assert batches == [GOLDEN['cases'][2]['statements']]


def test_post_sink_posts_the_fill():
    posted = []
    PostRowGroupIndexSink(posted.append).put({'key': 'k'})
    assert posted == [{'key': 'k'}]


def test_footer_thresholds_invariant():
    check_footer_thresholds(1 << 20, 1 << 20)
    check_footer_thresholds(1 << 20, None)
    with pytest.raises(ValueError, match=r'^indexMinFooterBytes \(2097152\) > maxFooterBytes \(1048576\): '):
        check_footer_thresholds(2 << 20, 1 << 20)
