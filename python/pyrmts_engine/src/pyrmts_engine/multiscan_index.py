"""Scan-location manifest for multi-scan consolidation — Phase 2c of
`specs/done/multi-scan-consolidation.md`.

Decoding a multi-scan shard is self-describing (its `pyrmts.multiscan`
KV-metadata), but *routing* — "scan `S`'s tile lives where: an individual shard,
or folded into which MS archive, at which fold index?" — is a separate problem
the reader must answer from a manifest, not by footer-reading every parquet.

The existing `ShardIndex` (`pyramid_shards`) has no scan axis, so this is an
additive overlay: one `MultiScanRecord` per consolidated `(dataset, tier, shard,
period)` tile, carrying the ordered member `scans` (a routing key: fold-index =
`scans.index(S)`) + the encoder. D1-ready row shape (`pyramid_multiscans`); the
first impl is JSONL-through-`Storage`, mirroring `StorageJsonlShardIndex`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Protocol


@dataclass(frozen=True)
class MultiScanRecord:
    """One consolidated tile. `scans` is the ordered member-scan list — the
    routing key (a scan `S` is served from `key` at fold-index `scans.index(S)`).
    `digests` (optional) is each member's content hash, for verify-before-drop."""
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

    def covers(self, scan: str) -> bool:
        return scan in self.scans

    def fold_index(self, scan: str) -> int:
        return self.scans.index(scan)


def _row(record: MultiScanRecord) -> dict:
    row = {
        'dataset': record.dataset,
        'tier': record.tier,
        'shard_dur': record.shard_dur,
        'period_start': record.period_start_ms,
        'period_end': record.period_end_ms,
        'key': record.key,
        'scans': record.scans,
        'encoder': record.encoder,
        'written_at': record.written_at_ms,
    }
    if record.digests is not None:
        row['digests'] = record.digests
    return row


def _from_row(row: dict) -> MultiScanRecord:
    return MultiScanRecord(
        dataset=row['dataset'],
        tier=row['tier'],
        shard_dur=row['shard_dur'],
        period_start_ms=row['period_start'],
        period_end_ms=row['period_end'],
        key=row['key'],
        scans=list(row['scans']),
        encoder=row['encoder'],
        written_at_ms=row['written_at'],
        digests=row.get('digests'),
    )


class MultiScanIndex(Protocol):
    def record_multiscan(self, record: MultiScanRecord) -> None: ...
    def list_multiscans(self, dataset: str) -> list[MultiScanRecord]: ...


@dataclass
class MemMultiScanIndex:
    records: list[MultiScanRecord] = field(default_factory=list)

    def record_multiscan(self, record: MultiScanRecord) -> None:
        self.records.append(record)

    def list_multiscans(self, dataset: str) -> list[MultiScanRecord]:
        return [r for r in self.records if r.dataset == dataset]

    def rewrite(self, dataset: str, records: list[MultiScanRecord]) -> None:
        self.records = [r for r in self.records if r.dataset != dataset] + list(records)


class StorageJsonlMultiScanIndex:
    """JSONL manifest written through a pyrmts `Storage` (S3/R2/fs/mem), one
    JSON object per line — mirrors `StorageJsonlShardIndex`. Object stores can't
    append, so each `record_multiscan` re-PUTs the whole manifest (a manifest PUT
    is noise next to the shard write it records). An existing manifest at `key`
    is loaded on init, so records survive resumed runs."""

    def __init__(self, storage, key: str) -> None:
        self.storage = storage
        self.key = key
        existing = storage.get(key)
        self._lines: list[str] = (
            existing.decode().rstrip('\n').split('\n') if existing else []
        )

    def record_multiscan(self, record: MultiScanRecord) -> None:
        self._lines.append(json.dumps(_row(record)))
        self.storage.put(self.key, ('\n'.join(self._lines) + '\n').encode())

    def list_multiscans(self, dataset: str) -> list[MultiScanRecord]:
        out = []
        for line in self._lines:
            if not line:
                continue
            rec = _from_row(json.loads(line))
            if rec.dataset == dataset:
                out.append(rec)
        return out

    def rewrite(self, dataset: str, records: list[MultiScanRecord]) -> None:
        """Replace all rows for `dataset` with `records` (drop superseded blocks,
        write the new set) — the compaction path for the exponential scheme.
        Rows for other datasets are preserved."""
        kept = [
            line for line in self._lines
            if line and _from_row(json.loads(line)).dataset != dataset
        ]
        kept += [json.dumps(_row(r)) for r in records]
        self._lines = kept
        self.storage.put(self.key, ('\n'.join(self._lines) + '\n').encode())


def dyadic_decompose(m: int, base: int = 2) -> list[tuple[int, int]]:
    """The logarithmic-method block decomposition of the first `m` scans: maximal
    `base`-power blocks aligned to their own size, largest-first. Old scans land
    in big blocks, recent ones in small blocks, so the block count is O(log_base m)
    (exactly popcount in base `base`). E.g. `dyadic_decompose(13)` →
    `[(0, 8), (8, 4), (12, 1)]`. Returns `[(start, size), ...]`."""
    if base < 2:
        raise ValueError(f"dyadic_decompose: base must be ≥ 2, got {base}")
    blocks: list[tuple[int, int]] = []
    start = 0
    while start < m:
        remaining = m - start
        size = 1
        while size * base <= remaining and start % (size * base) == 0:
            size *= base
        blocks.append((start, size))
        start += size
    return blocks


def resolve_scan(records: list[MultiScanRecord], scan: str) -> MultiScanRecord | None:
    """The routing decision: the multi-scan record covering `scan`, or None (the
    caller then falls back to the single-scan `ShardIndex`). Assumes at most one
    covering record per tile (the driver never double-consolidates a scan)."""
    for rec in records:
        if rec.covers(scan):
            return rec
    return None


# ── D1 (`pyramid_multiscans`) — pyrmts owns the DDL + row shape; a consumer
# writes via its own Cloudflare-D1 HTTP machinery (creds / retry / local
# wrangler) and reads via `pyrmts-cfw`'s `MultiScanD1Index`. PK is `(dataset,
# key)` — `key` is the archive's storage path, unique per sealed group, so
# multiple groups share a (tier, shard, period) without colliding.

MULTISCAN_D1_TABLE = 'pyramid_multiscans'


def multiscan_d1_ddl(table: str = MULTISCAN_D1_TABLE) -> str:
    """`CREATE TABLE` for the routing manifest — mirrors the `pyramid_shards`
    style, with a scan axis (`scans`, a JSON array) and `encoder`."""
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
    """The `pyramid_multiscans` row for `record` — `scans`/`digests` JSON-encoded
    (D1 has no array/object type). Feed to a consumer's D1 `INSERT OR REPLACE`
    (idempotent on the `(dataset, key)` PK)."""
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


def now_ms() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)
