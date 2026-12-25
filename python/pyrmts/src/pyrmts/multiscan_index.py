"""The `pyramid_multiscans` D1 table: one row per consolidated multi-scan
archive (a run of scans folded into one interval-encoded tile), carrying the
ordered member `scans` and the `encoder`.

pyrmts owns the DDL and the row shape; a consumer writes rows through its own
Cloudflare-D1 machinery and reads them with `pyrmts-cfw`'s `MultiScanD1Index`
(disky's over-time groups, read by `seriesAcrossGroups`). PK is `(dataset,
key)`: `key` is the archive's storage path, unique per group, so several groups
share a `(tier, shard, period)` without colliding. See
`specs/done/multi-scan-consolidation.md`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass

MULTISCAN_D1_TABLE = 'pyramid_multiscans'


@dataclass(frozen=True)
class MultiScanRecord:
    """One consolidated tile. `scans` is the ordered member-scan list: an
    archive row's `__scan_lo` / `__scan_hi` index into it. `digests`
    (optional) is each member's content hash."""
    dataset: str
    tier: str
    shard_dur: str
    period_start_ms: int
    period_end_ms: int
    key: str
    scans: list[str]
    encoder: str
    written_at_ms: int
    digests: dict[str, str] | None = None


def multiscan_d1_ddl(table: str = MULTISCAN_D1_TABLE) -> str:
    """`CREATE TABLE` for the manifest, in the `pyramid_shards` style plus a
    scan axis (`scans`, a JSON array) and `encoder`."""
    return (
        f'CREATE TABLE IF NOT EXISTS "{table}" (\n'
        '  dataset TEXT NOT NULL,\n'
        '  tier TEXT NOT NULL,\n'
        '  shard_dur TEXT NOT NULL,\n'
        '  period_start INTEGER NOT NULL,\n'
        '  period_end INTEGER NOT NULL,\n'
        '  key TEXT NOT NULL,\n'
        '  scans TEXT NOT NULL,\n'      # JSON array of ordered member-scan labels
        '  encoder TEXT NOT NULL,\n'
        '  digests TEXT,\n'             # JSON object {scan: digest}, nullable
        '  written_at INTEGER NOT NULL,\n'
        '  PRIMARY KEY (dataset, key)\n'
        ')'
    )


def multiscan_d1_row(record: MultiScanRecord) -> dict:
    """The `pyramid_multiscans` row for `record`, `scans` / `digests`
    JSON-encoded (D1 has no array or object type). Feed it to an `INSERT OR
    REPLACE` (idempotent on the `(dataset, key)` PK)."""
    return {
        'dataset': record.dataset,
        'tier': record.tier,
        'shard_dur': record.shard_dur,
        'period_start': record.period_start_ms,
        'period_end': record.period_end_ms,
        'key': record.key,
        'scans': json.dumps(record.scans),
        'encoder': record.encoder,
        'digests': json.dumps(record.digests) if record.digests is not None else None,
        'written_at': record.written_at_ms,
    }
