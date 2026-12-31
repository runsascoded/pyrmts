"""CLI: plan output, s3:// config parsing, `--source module:attr` hook,
`canonicalize` identity rollup."""
from __future__ import annotations

import io
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from pyrmts import (
    D1RowGroupIndexSink,
    FsStorage,
    parse_pyramid_yaml,
    pyramid_from_config,
    shard_periods_covering,
    substitute_key,
)
from pyrmts_engine import empty_long
from pyrmts_engine.cli import _open_rgi_sink, cli

from conftest import FROM, TO, make_pyramid, write_base_shards

CONFIG_YAML = """\
storage:
  type: s3
  bucket: unused
  key: "pyr/{tier}/{shard}/{period}.parquet"
binCol: dt
dims:
  - name: cell
    type: string
metrics:
  - name: bikes
    monoid: histogram
  - name: rides
    monoid: count
  - name: temp
    monoid: sum
tiers:
  - name: q
    bin: 15min
    shards: [6h, 1d]
  - name: h
    bin: 1h
    shards: [1d, 4d]
  - name: d
    bin: 1d
    shards: [4d]
"""

RANGE = '2026-01-02T00:00/2026-01-08T00:00'


def _setup(tmp_path: Path) -> tuple[Path, Path]:
    config = tmp_path / 'pyr.yaml'
    config.write_text(CONFIG_YAML)
    data = tmp_path / 'data'
    write_base_shards(make_pyramid(storage=FsStorage(data)))
    return config, data


def test_plan_output(tmp_path: Path):
    config, data = _setup(tmp_path)
    result = CliRunner().invoke(cli, ['plan', '-r', RANGE, '-R', str(data), str(config)])
    assert result.exit_code == 0, result.output
    assert result.output.split('\n') == [
        'q        bin=15min ← <source> shards=6',
        'h        bin=1h    ← q        shards=3',
        'd        bin=1d    ← h        shards=2',
        'total expected shards: 11',
        '',
    ]


# `--source` factory the test below points the CLI at.
def null_source_factory(pyramid, filter):
    class NullSource:
        def read_window(self, start, end):
            return empty_long(pyramid)
    return NullSource()


def test_build_with_source_factory(tmp_path: Path):
    """--source module:attr resolves and is used: a null source yields all
    11 cover shards as EMPTY (and no rung is source-skipped, since the
    factory declares no `provides`). Without -e/--allow-empty the same
    build exits 3 (zero-source-rows guard)."""
    config, data = _setup(tmp_path)
    args = [
        'build',
        '-n', 'null',
        '-r', RANGE,
        '-R', str(data),
        '-x', 'test_cli:null_source_factory',
        str(config),
    ]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 3

    result = CliRunner().invoke(cli, [*args, '-e'])
    assert result.exit_code == 0, result.output
    normalized = re.sub(r'\([\d,]+ bytes\)', '(<bytes>)', result.stdout)
    normalized = re.sub(r'wall \d+\.\ds', 'wall <t>', normalized)
    assert normalized.split('\n') == [
        'build_local: 6 windows, 0 source rows → 11 shards (<bytes>), '
        '0 source-provided rungs skipped, wall <t>',
        '',
    ]
    # Startup banner (finding 9) on stderr, before any read: resolved
    # workers/K/budget + window/range/spill. Machine-dependent fields are
    # normalized, shape asserted exactly.
    banner = re.sub(r'workers=\d+, max_inflight=\d+, mem_budget=[\d.]+GB \([^)]+\)', 'workers=<j>, max_inflight=<K>, mem_budget=<b>', result.stderr.split('\n')[0])
    banner = re.sub(r'spill=\S+', 'spill=<dir>', banner)
    assert banner == (
        'build_local: 6 windows × 1d over 2026-01-02T00:00/2026-01-08T00:00, '
        '11 shards to write (0 rung-skipped), workers=<j>, max_inflight=<K>, '
        'mem_budget=<b>, spill=<dir>'
    )
    empty = pl.read_parquet(data / 'pyr/q/1d/2026-01-04.parquet')
    assert empty.height == 0


# `--rgi-sink` factory the tests below point the CLI at.
RGI_FILLS: dict[str, dict] = {}


def rgi_sink_factory():
    from pyrmts import MemRowGroupIndexSink
    return MemRowGroupIndexSink(RGI_FILLS)


RGI_BLOCK = """\
rowGroupIndex:
  indexMinFooterBytes: 0
  maxFooterBytes: 1048576
  statsCols: [dt, cell]
"""


def test_build_with_a_row_group_index_block_needs_a_sink(tmp_path: Path):
    config, data = _setup(tmp_path)
    config.write_text(CONFIG_YAML + RGI_BLOCK)
    args = ['build', '-n', 'rgi', '-r', RANGE, '-R', str(data), '-d', '6h', str(config)]
    result = CliRunner().invoke(cli, args)
    # `SystemExit(message)`: the interpreter prints it to stderr, exit 1.
    assert (result.exit_code, str(result.exception)) == (1, (
        f"{config} has a `rowGroupIndex` block: pass --rgi-sink (or env PYRMTS_RGI_SINK) "
        f"so written shards are indexed, or `--rgi-sink none` to write without indexing"
    ))
    assert sorted(p.relative_to(data).as_posix() for p in data.rglob('*.parquet') if not p.match('q/6h/*')) == []

    RGI_FILLS.clear()
    result = CliRunner().invoke(cli, ['--rgi-sink', 'test_cli:rgi_sink_factory', *args])
    assert result.exit_code == 0, result.output
    written = sorted(p.relative_to(data).as_posix() for p in data.rglob('pyr/*/*/*.parquet') if p.parent.name != '6h' or p.parent.parent.name != 'q')
    assert sorted(RGI_FILLS) == written
    assert len(written) == 11
    fill = RGI_FILLS['pyr/d/4d/2026-01-03.parquet']
    blob = (data / 'pyr/d/4d/2026-01-03.parquet').read_bytes()
    from hashlib import md5
    assert (fill['etag'], fill['size'], sorted(json.loads(fill['rowGroups'][0])[0][3])) == (
        md5(blob).hexdigest(), len(blob), ['cell', 'dt'],
    )

    # `none`: written unindexed, deliberately; also read from the env.
    RGI_FILLS.clear()
    result = CliRunner().invoke(cli, args, env={'PYRMTS_RGI_SINK': 'none'})
    assert result.exit_code == 0, result.output
    assert RGI_FILLS == {}


def test_build_indexes_always_indexed_rungs_at_any_footer_size(tmp_path: Path):
    """`alwaysIndexShards: 2d` with a footer threshold no test shard reaches:
    exactly the shards in rungs ≥ 2d are indexed."""
    config, data = _setup(tmp_path)
    config.write_text(CONFIG_YAML + RGI_BLOCK.replace('indexMinFooterBytes: 0', 'indexMinFooterBytes: 1048576') + '  alwaysIndexShards: 2d\n')
    RGI_FILLS.clear()
    result = CliRunner().invoke(cli, ['--rgi-sink', 'test_cli:rgi_sink_factory', 'build', '-n', 'rgi', '-r', RANGE, '-R', str(data), '-d', '6h', str(config)])
    assert result.exit_code == 0, result.output
    written = sorted(p.relative_to(data).as_posix() for p in data.rglob('pyr/*/*/*.parquet') if p.parent.name != '6h' or p.parent.parent.name != 'q')
    assert written == [
        'pyr/d/4d/2025-12-30.parquet',
        'pyr/d/4d/2026-01-03.parquet',
        'pyr/h/1d/2026-01-07.parquet',
        'pyr/h/4d/2025-12-30.parquet',
        'pyr/h/4d/2026-01-03.parquet',
        *(f'pyr/q/1d/2026-01-0{d}.parquet' for d in range(2, 8)),
    ]
    assert sorted(RGI_FILLS) == [k for k in written if '/4d/' in k]


def test_build_fill(tmp_path: Path):
    """-f/--fill: delete one shard from a fully-built pyramid; fill
    rebuilds exactly it, walking only its window."""
    config, data = _setup(tmp_path)
    args = ['build', '-n', 'fill', '-r', RANGE, '-R', str(data), '-d', '6h', str(config)]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output

    (data / 'pyr/q/1d/2026-01-04.parquet').unlink()
    result = CliRunner().invoke(cli, [*args, '-f'])
    assert result.exit_code == 0, result.output
    assert result.stderr.split('\n')[0] == (
        'fill: 11 expected shards, 10 present, 1 missing, 1 fillable'
    )
    normalized = re.sub(r'\([\d,]+ bytes\)', '(<bytes>)', result.stdout)
    normalized = re.sub(r'wall \d+\.\ds', 'wall <t>', normalized)
    # 1,152 = one day's long rows (192 wide × 6).
    assert normalized.split('\n') == [
        'build_local: 1 windows, 1,152 source rows → 1 shards (<bytes>), '
        '0 source-provided rungs skipped, 10 present shards skipped, wall <t>',
        '',
    ]


CANON_YAML = """\
storage:
  type: s3
  bucket: unused
  key: "pyr/{tier}/{shard}/{period}.parquet"
binCol: dt
dims:
  - name: cell
    type: string
metrics:
  - name: rides
    monoid: count
tiers:
  - name: base
    bin: 1d
    shards: [1mo]
identityRollup:
  col: cell
  map: id-map.json
"""

CANON_RANGE = '2026-01-01T00:00/2026-02-01T00:00'


def _canon_setup(tmp_path: Path):
    """One `base@1mo` shard with three raw `s:` leaves (`s:A`+`s:B` mergeable,
    `s:C` unmerged) + the id-map at the declared storage key."""
    config = tmp_path / 'canon.yaml'
    config.write_text(CANON_YAML)
    data = tmp_path / 'data'
    pyr = pyramid_from_config(parse_pyramid_yaml(CANON_YAML), FsStorage(data))
    tr = (datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2026, 2, 1, tzinfo=timezone.utc))
    (period,) = shard_periods_covering(*tr, '1mo')
    key = substitute_key(pyr.keyTemplate, {'tier': 'base', 'shard': '1mo', 'period': period.label})
    buf = io.BytesIO()
    pq.write_table(pa.table({'dt': [0, 0, 0], 'cell': ['s:A', 's:B', 's:C'], 'rides': [3, 2, 1]}), buf)
    pyr.storage.put(key, buf.getvalue())
    pyr.storage.put('id-map.json', json.dumps({'s:A': 'c:X', 's:B': 'c:X'}).encode())
    return config, data, pyr, key


def _canon_rows(pyr, key) -> list[tuple]:
    d = pq.read_table(io.BytesIO(pyr.storage.get(key))).to_pydict()
    return sorted(zip(d['cell'], d['dt'], d['rides']))


def test_canonicalize_adds_summed_canonical_rows(tmp_path: Path):
    config, data, pyr, key = _canon_setup(tmp_path)
    result = CliRunner().invoke(cli, ['canonicalize', '-r', CANON_RANGE, '-R', str(data), str(config)])
    assert result.exit_code == 0, result.output
    assert result.output.strip() == 'canonicalize_shards: wrote 1, unchanged 0, skipped 0, errors 0'
    assert _canon_rows(pyr, key) == [
        ('c:X', 0, 5),   # s:A + s:B
        ('s:A', 0, 3),
        ('s:B', 0, 2),
        ('s:C', 0, 1),   # unmerged → no c: row
    ]


def test_canonicalize_is_idempotent_across_reruns(tmp_path: Path):
    config, data, pyr, key = _canon_setup(tmp_path)
    args = ['canonicalize', '-r', CANON_RANGE, '-R', str(data), str(config)]
    assert CliRunner().invoke(cli, args).exit_code == 0
    first = pyr.storage.get(key)
    assert CliRunner().invoke(cli, args).exit_code == 0
    # A second pass drops the stale c: row and rebuilds it — same bytes.
    assert pyr.storage.get(key) == first


def test_build_source_rung_flags(tmp_path: Path):
    """The ctbk footgun — durable base rung is the LARGEST shard dur
    (q@1d) — is gone by default: min-cover discovery reads whatever rung
    is present, so the no-flags build just works (and skips the whole
    source tier: 6 rungs = the q@1d cover tiles). Pinning the absent
    rung (-d 6h) still trips the coverage guard (exit 4, keys named)."""
    config = tmp_path / 'pyr.yaml'
    config.write_text(CONFIG_YAML)

    def seeded(name: str) -> Path:
        data = tmp_path / name
        write_base_shards(make_pyramid(storage=FsStorage(data)), shard_dur='1d')
        return data

    args = ['build', '-n', 'rung', '-r', RANGE, str(config)]
    result = CliRunner().invoke(cli, [*args, '-R', str(seeded('pinned-wrong')), '-d', '6h'])
    assert result.exit_code == 4

    result = CliRunner().invoke(cli, [*args, '-R', str(seeded('data'))])
    assert result.exit_code == 0, result.output
    normalized = re.sub(r'\([\d,]+ bytes\)', '(<bytes>)', result.stdout)
    normalized = re.sub(r'wall \d+\.\ds', 'wall <t>', normalized)
    # 6,912 = 192 wide rows/day (96 15-min bins × 2 cells) × 6 long rows
    # each (2 hist states + 1 count + 3 sum cols) × 6 days; "6 rungs
    # skipped" counts the source tier's 6 q@1d cover tiles.
    assert normalized.split('\n') == [
        'build_local: 6 windows, 6,912 source rows → 5 shards (<bytes>), '
        '6 source-provided rungs skipped, wall <t>',
        '',
    ]


@pytest.mark.parametrize('spec, expected', [
    ('d1://db', D1RowGroupIndexSink(database_id='db', scope='')),
    ('d1://db/sc', D1RowGroupIndexSink(database_id='db', scope='sc')),
    ('d1://db/sc?fences', D1RowGroupIndexSink(database_id='db', scope='sc', fences=True)),
    ('d1://?fences', D1RowGroupIndexSink(database_id=None, scope='', fences=True)),
])
def test_d1_rgi_sink_specs(spec: str, expected: D1RowGroupIndexSink):
    assert _open_rgi_sink(spec) == expected


@pytest.mark.parametrize('spec', ['d1://db/sc?fence', 'd1://db?fences=1', 'nope'])
def test_invalid_rgi_sink_specs(spec: str):
    with pytest.raises(SystemExit) as e:
        _open_rgi_sink(spec)
    assert str(e.value) == f"invalid --rgi-sink {spec!r} (want d1://<database-id>[/<scope>][?fences], module:attr, or none)"
