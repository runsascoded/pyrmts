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
from pyrmts.row_group_index import (
    MIN_FENCE_RGS,
    _js_json,
    _js_number,
    _text,
    fences,
    fill_statements,
    schema_sql,
)

FIXTURES = Path(__file__).parents[3] / 'fixtures' / 'row-group-index'
GOLDEN = json.loads((FIXTURES / 'golden.json').read_text())
FIXTURE = (FIXTURES / 'fixture.parquet').read_bytes()
BYTES = {f: (FIXTURES / f).read_bytes() for f in ('fixture.parquet', 'sorted.parquet')}
CASES = {c['name']: c for c in GOLDEN['cases']}


def golden_fill(case: dict, data: bytes | None = None) -> dict | None:
    opts = case['opts']
    size = len(BYTES[case['fixture']])
    return row_group_fill(
        GOLDEN['key'], BYTES[case['fixture']] if data is None else data,
        etag=GOLDEN['etag'], size=size, now_ms=GOLDEN['now'],
        stats_cols=opts.get('statsCols'), fill_chunk_bytes=opts.get('fillChunkBytes', 512 * 1024),
    )


def test_golden_ddl():
    assert schema_sql() == GOLDEN['schemaSql']


@pytest.mark.parametrize('case', GOLDEN['cases'], ids=[c['name'] for c in GOLDEN['cases']])
def test_golden_fill_and_statements(case):
    fill = golden_fill(case)
    assert fill == case['fill']
    # golden.json's statements write fences (`fences: true`).
    assert fill_statements(fill, scope=GOLDEN['scope'], fences=True) == case['statements']
    # Without `fences`, those statements are left out, the fill's `fences` ignored.
    assert fill_statements(fill, scope=GOLDEN['scope']) == [
        s for s in case['statements'] if '"pyramid_rg_fences"' not in s['sql']
    ]


@pytest.mark.parametrize('case', GOLDEN['cases'], ids=[c['name'] for c in GOLDEN['cases']])
def test_golden_tail_only(case):
    # The fill needs only the footer, not the data before it.
    data = BYTES[case['fixture']]
    n = footer_length(data)
    assert golden_fill(case, data[len(data) - n - 8:]) == case['fill']


def test_statements_fill_sqlite():
    db = sqlite3.connect(':memory:')
    for sql in schema_sql():
        db.execute(sql)
    for name in ('small fillChunkBytes', 'sorted, small fillChunkBytes'):   # several INSERTs each
        for s in fill_statements(golden_fill(CASES[name]), scope=name, fences=True):
            db.execute(s['sql'], s['binds'])
    assert db.execute('SELECT scope, key, etag, size, n_rgs, filled_at FROM pyramid_rg_files ORDER BY scope').fetchall() == [
        ('small fillChunkBytes', GOLDEN['key'], GOLDEN['etag'], len(FIXTURE), 3, GOLDEN['now']),
        ('sorted, small fillChunkBytes', GOLDEN['key'], GOLDEN['etag'], len(BYTES['sorted.parquet']), 10, GOLDEN['now']),
    ]
    rows = db.execute(
        'SELECT rg, row_start, num_rows, json_extract(stats, \'$."1"\') FROM pyramid_row_groups '
        "WHERE scope = 'small fillChunkBytes' ORDER BY rg"
    ).fetchall()
    assert rows == [(0, 0, 4, '[0,3]'), (1, 4, 4, '[4,7]'), (2, 8, 4, '[8,11]')]
    # sorted.parquet's fences: `cell` in UTF-8 order, `n`, `eq`; not `gap` (a
    # row group of nulls has no stats) or `dt` (unsorted). `n`'s mins are
    # whole DOUBLEs, so JSON integers, so SQLite integers.
    fence_rows = db.execute(
        'SELECT col, rg, lo, typeof(lo), etag FROM pyramid_rg_fences ORDER BY scope, col, lo, rg'
    ).fetchall()
    cells = ['89c24', '89c25', 'c', 'g', 'k', 'o', 's:3617.07', 'é', '\uffff', '😀']
    assert fence_rows == [
        *(('cell', rg, lo, 'text', GOLDEN['etag']) for rg, lo in enumerate(cells)),
        *(('eq', rg, 'x', 'text', GOLDEN['etag']) for rg in range(10)),
        *(('n', rg, 2 * rg, 'integer', GOLDEN['etag']) for rg in range(10)),
    ]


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
    case = CASES['sorted, small fillChunkBytes']
    fill = golden_fill(case)
    D1RowGroupIndexSink(scope=GOLDEN['scope'], fences=True, batch=batches.append).put(fill)
    D1RowGroupIndexSink(scope=GOLDEN['scope'], batch=batches.append).put(fill)
    D1RowGroupIndexSink(scope=GOLDEN['scope'], fences=True, transactional=True, batch=batches.append).put(fill)
    delete_files = {'sql': 'DELETE FROM "pyramid_rg_files" WHERE scope = ?1 AND key = ?2', 'binds': [GOLDEN['scope'], GOLDEN['key']]}
    assert [[s['sql'].split('\n')[0] for s in b] for b in batches[:2]] == [
        [
            'DELETE FROM "pyramid_rg_files" WHERE scope = ?1 AND key = ?2',
            'INSERT OR IGNORE INTO "pyramid_rg_schemas" (fp, schema) VALUES (?1, ?2)',
            *['INSERT INTO "pyramid_row_groups" (scope, key, rg, row_start, num_rows, stats, chunks)'] * 5,
            'DELETE FROM "pyramid_row_groups" WHERE scope = ?1 AND key = ?2 AND rg >= ?3',
            'DELETE FROM "pyramid_rg_fences" WHERE scope = ?1 AND key = ?2 AND (etag IS NOT ?3 OR rg >= ?4 OR col NOT IN (SELECT value FROM json_each(?5)))',
            *[
                'DELETE FROM "pyramid_rg_fences" WHERE scope = ?1 AND key = ?2 AND etag = ?3',
                'INSERT OR IGNORE INTO "pyramid_rg_fences" (scope, key, etag, col, lo, rg)',
            ] * 2,
            'INSERT INTO "pyramid_rg_files" (scope, key, etag, size, schema_fp, n_rgs, filled_at)',
        ],
        [
            'DELETE FROM "pyramid_rg_files" WHERE scope = ?1 AND key = ?2',
            'INSERT OR IGNORE INTO "pyramid_rg_schemas" (fp, schema) VALUES (?1, ?2)',
            *['INSERT INTO "pyramid_row_groups" (scope, key, rg, row_start, num_rows, stats, chunks)'] * 5,
            'DELETE FROM "pyramid_row_groups" WHERE scope = ?1 AND key = ?2 AND rg >= ?3',
            'INSERT INTO "pyramid_rg_files" (scope, key, etag, size, schema_fp, n_rgs, filled_at)',
        ],
    ]
    # A REST batch isn't documented as a transaction: by default the files
    # row is deleted first; `transactional` runs golden.json's statements.
    assert [batches[0], batches[2]] == [[delete_files, *case['statements']], case['statements']]


# ---- refills write only what differs ----

def _index_state(db: sqlite3.Connection) -> list[list[tuple]]:
    """The index's rows, all but `filled_at`."""
    return [db.execute(sql).fetchall() for sql in (
        'SELECT scope, key, etag, size, schema_fp, n_rgs FROM pyramid_rg_files ORDER BY scope, key',
        'SELECT * FROM pyramid_rg_schemas ORDER BY fp',
        'SELECT * FROM pyramid_row_groups ORDER BY scope, key, rg',
        'SELECT *, typeof(lo) FROM pyramid_rg_fences ORDER BY scope, key, etag, col, lo, rg',
    )]


def _indexed(*fills: dict, transactional: bool = True) -> tuple[list[int], list[list[tuple]]]:
    """Rows each fill's statements wrote (one transaction per fill), and the
    index after the last."""
    db = sqlite3.connect(':memory:', isolation_level=None)
    for sql in schema_sql():
        db.execute(sql)
    written = []
    for fill in fills:
        before = db.total_changes
        db.execute('BEGIN')
        for s in fill_statements(fill, fences=True, transactional=transactional):
            db.execute(s['sql'], s['binds'])
        db.execute('COMMIT')
        written.append(db.total_changes - before)
    return written, _index_state(db)


def _dumps(v: list) -> str:
    """As `JSON.stringify` writes these (SQLite keeps a subtree's escapes, so
    `\\u00e9` for `é` would be another `stats`)."""
    return json.dumps(v, ensure_ascii=False, separators=(',', ':'))


def _rows(fill: dict) -> list[list]:
    return [r for chunk in fill['rowGroups'] for r in json.loads(chunk)]


def _fence_rows(fill: dict) -> list[list]:
    return [f for chunk in fill.get('fences', []) for f in json.loads(chunk)]


def _without_fences(fill: dict) -> dict:
    return {k: v for k, v in fill.items() if k != 'fences'}


def _truncated(fill: dict, keep: int, etag: str) -> dict:
    return {
        **fill, 'etag': etag, 'nRgs': keep,
        'rowGroups': [_dumps([r for r in _rows(fill) if r[0] < keep])],
        'fences': [_dumps([f for f in _fence_rows(fill) if f[1] < keep])],
    }


def _lo_shifted(fill: dict, i: int) -> dict:
    fences = _fence_rows(fill)
    fences[i] = [fences[i][0], fences[i][1], f'~{fences[i][2]}']
    return {**fill, 'fences': [_dumps(fences)]}


# sorted.parquet: 10 row groups; `cell`, `eq` and `n` fenced (30 fences).
SORTED = golden_fill(CASES['sorted'])
REFILLS = [
    # (name, the fill before (None: an empty index), the fill, rows written)
    ('first fill', None, SORTED, 1 + 1 + 10 + 30),
    ('identical refill', SORTED, SORTED, 0),
    ('refill adding fences', _without_fences(SORTED), SORTED, 30),
    ('refill without fences', SORTED, _without_fences(SORTED), 30),
    ('the same bytes under a new etag', SORTED, {**SORTED, 'etag': 'e2'}, 1 + 30 + 30),
    ('a new etag, the last 2 row groups gone', SORTED, _truncated(SORTED, 8, 'e2'), 1 + 2 + 30 + 24),
    ('a fence whose lo differs', _lo_shifted(SORTED, 4), SORTED, 2),
]


@pytest.mark.parametrize('before, fill, rows', [r[1:] for r in REFILLS], ids=[r[0] for r in REFILLS])
def test_refills_write_only_what_differs(before, fill, rows):
    written, state = _indexed(*([] if before is None else [before]), fill, fill)
    assert (written[-2:], state) == ([rows, 0], _indexed(fill)[1])


def test_non_transactional_refill_rewrites_the_files_row():
    assert _indexed(SORTED, SORTED, transactional=False)[0] == [42, 2]


def test_non_transactional_statements_keep_the_key_a_miss_until_complete():
    db = sqlite3.connect(':memory:', isolation_level=None)
    for sql in schema_sql():
        db.execute(sql)
    for s in fill_statements(SORTED, fences=True):
        db.execute(s['sql'], s['binds'])
    fill = _truncated(_lo_shifted(SORTED, 4), 8, 'e2')
    files = []
    for s in fill_statements(fill, fences=True, transactional=False):
        db.execute(s['sql'], s['binds'])
        files.append(db.execute('SELECT etag FROM pyramid_rg_files').fetchall())
    assert (files, _index_state(db)) == ([*[[]] * (len(files) - 1), [('e2',)]], _indexed(fill)[1])


def test_post_sink_posts_the_fill():
    posted = []
    PostRowGroupIndexSink(posted.append).put({'key': 'k'})
    assert posted == [{'key': 'k'}]


def test_footer_thresholds_invariant():
    check_footer_thresholds(1 << 20, 1 << 20)
    check_footer_thresholds(1 << 20, None)
    with pytest.raises(ValueError, match=r'^indexMinFooterBytes \(2097152\) > maxFooterBytes \(1048576\): '):
        check_footer_thresholds(2 << 20, 1 << 20)


# ---- fences (the TS `fences` tests' twins) ----

def groups(col: str, stats: list) -> list[tuple]:
    """Row groups with `col`'s stats `[min, max]` (None: no stats)."""
    return [(rg, rg, 1, {} if s is None else {col: list(s)}, []) for rg, s in enumerate(stats)]


def ascending(n: int) -> list[tuple[int, int]]:
    return [(2 * i, 2 * i + 1) for i in range(n)]


def test_fences_of_a_sorted_column():
    assert fences(groups('c', ascending(8))) == [['c', rg, 2 * rg] for rg in range(8)]


def test_no_fences_below_min_fence_rgs():
    assert fences(groups('c', ascending(MIN_FENCE_RGS - 1))) == []


def test_fences_touching_vs_overlapping():
    touching = [(0, 5), (5, 5), (5, 9), *((a + 10, b + 10) for a, b in ascending(8)[3:])]
    assert [lo for _, _, lo in fences(groups('c', touching))] == [0, 5, 5, 16, 18, 20, 22, 24]
    overlapping = [(5, 6) if i == 1 else (5.5, 9) if i == 2 else s for i, s in enumerate(touching)]
    assert fences(groups('c', overlapping)) == []


def test_fences_compare_numbers_numerically():
    stats = [(-1e21, -1), (-0.5, 0), (0, 0.5), (1, 1.5), (2, 9), (9.5, 10), (11, 1e20), (1e21, 1e300)]
    assert [lo for _, _, lo in fences(groups('c', stats))] == [a for a, _ in stats]


def test_fences_compare_ints_as_js_numbers():
    # 2^53 + 1 is 2^53 as a JS number (and in the fill's JSON): equal, sorted.
    stats = [(2 ** 53 + 1, 2 ** 53 + 1), (2 ** 53, 2 ** 53), *((2 ** 54 + i, 2 ** 54 + i) for i in range(0, 12, 2))]
    assert [lo for _, _, lo in fences(groups('c', stats))] == [a for a, _ in stats]


def test_fences_compare_strings_by_utf8_bytes():
    # '\uffff' < '😀' in UTF-8 (EF BF BF < F0 9F 98 80), > in UTF-16 (FFFF > D83D).
    stats = [('a', 'b'), ('b', 'c'), ('c', 'z'), ('z', 'é'), ('é', '☃'), ('☃', '\uffff'), ('\uffff', '😀'), ('😀', '😀')]
    assert [lo for _, _, lo in fences(groups('c', stats))] == [a for a, _ in stats]
    assert fences(groups('c', [(b, a) for a, b in reversed(stats)])) == []


def test_no_fences_without_stats_inverted_or_mixed():
    missing: list = ascending(8)
    missing[3] = None
    inverted = ascending(8)
    inverted[3] = (7, 6)
    mixed: list = ascending(8)
    mixed[7] = ('14', '15')
    assert [fences(groups('c', missing)), fences(groups('c', inverted)), fences(groups('c', mixed))] == [[], [], []]


def test_fences_of_each_sorted_column_in_stats_key_order():
    rgs = [(rg, rg, 1, {'b': [f'k{rg}', f'k{rg}'], 'a': [0, 100], 'c': [rg, rg]}, []) for rg in range(8)]
    assert ' '.join(f'{col}{rg}' for col, rg, _ in fences(rgs)) == 'b0 b1 b2 b3 b4 b5 b6 b7 c0 c1 c2 c3 c4 c5 c6 c7'
