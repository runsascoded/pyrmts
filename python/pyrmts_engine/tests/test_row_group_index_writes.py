"""Write-time row-group indexing (`specs/done/write-time-row-group-index.md`):
through an `IndexingStorage`, the engine build and the extension fill (the
Lambda tick) leave every shard the indexer wants in the index before it is
registered, including shards a tick finds on storage and re-registers."""
from __future__ import annotations

from dataclasses import dataclass, field, replace

from pyrmts import IndexingStorage, MemStorage, RowGroupIndexer, list_expected_shards
from pyrmts_engine import MemShardIndex, WideShardSource, build_local, run_extension_fill

from conftest import FROM, TO, make_pyramid, write_base_shards


@dataclass
class Log:
    """Index and registry events, in order."""
    events: list[tuple[str, str]] = field(default_factory=list)
    fills: dict[str, dict] = field(default_factory=dict)


@dataclass
class LoggingSink:
    log: Log

    def put(self, fill: dict) -> None:
        self.log.events.append(('index', fill['key']))
        self.log.fills[fill['key']] = fill


class LoggingRegistry(MemShardIndex):
    def __init__(self, log: Log) -> None:
        super().__init__()
        self.log = log

    def record_shard(self, record) -> None:
        self.log.events.append(('register', record.key))
        super().record_shard(record)


def indexing(storage: MemStorage, log: Log) -> IndexingStorage:
    # Every footer is "large": index every parquet written.
    return IndexingStorage(storage, RowGroupIndexer(LoggingSink(log), index_min_footer_bytes=0, now=lambda: 0))


def assert_indexed_before_registered(log: Log, storage: MemStorage) -> None:
    registered = [k for e, k in log.events if e == 'register']
    assert registered, 'nothing registered'
    late = [k for k in registered if ('index', k) not in log.events[:log.events.index(('register', k))]]
    assert late == []
    # Each fill describes the object as stored.
    assert {k: (log.fills[k]['etag'], log.fills[k]['size']) for k in registered} == {
        k: (storage.head(k)['etag'], storage.head(k)['size']) for k in registered
    }


def test_engine_build_indexes_each_shard_before_registering_it():
    log = Log()
    storage = MemStorage()
    pyramid = make_pyramid(storage=indexing(storage, log))
    write_base_shards(pyramid)
    registry = LoggingRegistry(log)
    build_local(pyramid, (FROM, TO), WideShardSource(pyramid, shard_dur='6h'), pyramid_name='test', shard_index=registry)
    assert_indexed_before_registered(log, storage)
    assert sorted(k for e, k in log.events if e == 'register') == sorted(
        e.key for e in list_expected_shards(pyramid, (FROM, TO)) if e.tier != 'q' or e.shard_dur != '6h'
    )


def test_extension_fill_indexes_written_and_reconciled_shards_before_registering_them():
    # A base ladder built before the storage indexed anything.
    storage = MemStorage()
    base = make_pyramid(storage=storage)
    base = replace(base, tiers=[base.tiers[0], replace(base.tiers[1], shards=('1d',)), base.tiers[2]])
    write_base_shards(base)
    build_local(base, (FROM, TO), WideShardSource(base, shard_dur='6h'), pyramid_name='test')
    # A tick through an indexing storage: it writes the two h@4d
    # consolidations and re-registers the 9 shards it finds unregistered.
    log = Log()
    pyramid = make_pyramid(storage=indexing(storage, log))
    registry = LoggingRegistry(log)
    results = run_extension_fill(pyramid, genesis=FROM, now=TO, pyramid_name='test', shard_index=registry, reconcile=True)
    assert [(r.gap.key, r.status) for r in results] == [
        ('pyr/h/4d/2025-12-30.parquet', 'wrote'),
        ('pyr/h/4d/2026-01-03.parquet', 'wrote'),
    ]
    assert_indexed_before_registered(log, storage)
    assert sorted(k for e, k in log.events if e == 'register') == sorted(
        e.key for e in list_expected_shards(pyramid, (FROM, TO))
    )


def test_a_reconciled_shard_that_fails_to_index_is_not_registered():
    storage = MemStorage()
    base = make_pyramid(storage=storage)
    write_base_shards(base)
    build_local(base, (FROM, TO), WideShardSource(base, shard_dur='6h'), pyramid_name='test')

    @dataclass
    class Failing:
        def put(self, fill: dict) -> None:
            raise RuntimeError('D1 unavailable')

    pyramid = make_pyramid(storage=IndexingStorage(storage, RowGroupIndexer(Failing(), index_min_footer_bytes=0)))
    registry = MemShardIndex()
    assert run_extension_fill(pyramid, genesis=FROM, now=TO, pyramid_name='test', shard_index=registry, reconcile=True) == []
    assert registry.records == []
