"""The `pyramid_multiscans` D1 table's DDL and row shape (`multiscan_index`)."""
from __future__ import annotations

from pyrmts_engine.multiscan_index import MultiScanRecord, multiscan_d1_ddl, multiscan_d1_row


def test_multiscan_d1_ddl():
    assert multiscan_d1_ddl().split('\n') == [
        'CREATE TABLE IF NOT EXISTS "pyramid_multiscans" (',
        '  dataset TEXT NOT NULL,',
        '  tier TEXT NOT NULL,',
        '  shard_dur TEXT NOT NULL,',
        '  period_start INTEGER NOT NULL,',
        '  period_end INTEGER NOT NULL,',
        '  key TEXT NOT NULL,',
        '  scans TEXT NOT NULL,',
        '  encoder TEXT NOT NULL,',
        '  digests TEXT,',
        '  written_at INTEGER NOT NULL,',
        '  PRIMARY KEY (dataset, key)',
        ')',
    ]
    assert multiscan_d1_ddl('ms').split('\n')[0] == 'CREATE TABLE IF NOT EXISTS "ms" ('


def test_multiscan_d1_row():
    rec = MultiScanRecord('usage', 'base', '1mo', 0, 1, 'k', ['s0', 's1'], 'interval', 7, {'s0': 'd0'})
    assert multiscan_d1_row(rec) == {
        'dataset': 'usage', 'tier': 'base', 'shard_dur': '1mo',
        'period_start': 0, 'period_end': 1, 'key': 'k',
        'scans': '["s0", "s1"]',                             # JSON array (D1 has no array type)
        'encoder': 'interval', 'digests': '{"s0": "d0"}', 'written_at': 7,
    }
    # digests omitted → SQL NULL.
    assert multiscan_d1_row(MultiScanRecord('u', 'base', '1mo', 0, 1, 'k', ['s0'], 'interval', 7))['digests'] is None
