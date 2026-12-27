"""`local` executor: parallel windowed walk (queue/watermark).

`workers` threads claim windows off a shared forward-marching cursor
(`specs/parallel-window-executor.md`). Each claimed window is one task:

1. Read the window's base long-form frame (`source.read_window`).
2. Walk tiers finest→coarsest; each tier re-bins its divisibility
   predecessor's window frame (`group_by.sum` — one cheap aggregation per
   tier per window; sibling tiers share the predecessor frame, so fused
   fan-outs like `/2m,/3m,/5m ← /1m` scan their input once).
3. Route each tier's window rows to the expected shards they fall in,
   appending run files to per-shard spill (`SpillBuffer` — lock-free
   across workers, one file per append). Rows belonging to no expected
   shard (residual tails) are dropped immediately.

A **completion watermark** (largest prefix of finished windows — not the
claim cursor) gates shard closes: when it passes a shard's
`effective_end`, the coordinator hands the close to a small close pool —
combine the shard's runs (group_by-sum IS the monoid combine; chunked by
bin-range when large), materialize wide (hist-JSON built exactly once),
write via `write_tier_parquet`, single `storage.put`, then
`shard_index.record_shard`. Close *compute* (and PUTs) overlap freely;
registration + result bookkeeping pass through an ordered barrier in
submission order, so the ShardIndex sees the deterministic
(sequential-equivalent) sequence without locking of its own, and closes
never stall the walk. Out-of-order spill
appends are safe: close combines + sorts, so append order can't reach
output bytes (regression-tested: N-worker builds are byte-identical to
`workers=1`).

`max_inflight` bounds claims (window `i` claimable only while
`i − watermark < max_inflight`), so peak memory ≈ in-flight windows'
frames + resident source-shard cache + one closing shard's combined long
form — NOT the sum of open max-rung WIP buffers (ctbk measured ~40 GB
that way on a 4-day smoke; see the spill module docstring). Max-rung
shards accumulate on scratch disk across the whole run: no scaffold
shards, ever.

On top of the `max_inflight` count bound, claims are **byte-aware**
(ctbk finding 10: `j=16` alone busted a 61 GB box regardless of `K`):
window 0 — already serialized for cold-start safety — measures its own
peak live bytes (window frame + cascade frames, freed eagerly as their
consumers finish), the estimate is thereafter the max observed across
completed windows, and further claims are admitted only while

    current_rss + (inflight + 1) × 2 × est ≤ mem_budget

Gating on *actual RSS* (not an estimate of committed bytes) makes the
controller feedback-driven: source-cache growth, parse/group-by
transients, close-thread spikes, and allocator slack all show up in RSS
and shrink further admission, while the reservation term covers tasks
that were claimed but haven't materialized their frames yet (a claim's
RSS lands seconds later; the first 61 GB OOM on `e` was exactly
claim-time-only accounting). `est` is retained-frame bytes only — the
true per-task RSS delta measured ~5× that on ctbk avail (group-by hash
tables, per-shard filter + to_arrow copies in spill appends, allocator
churn) — hence ×4 headroom *plus* two burst limiters: at most 2 new
claims per scheduler pass (slow start: RSS reflects each admission
before the next burst), and no claims at all above 85% of budget (the
last 15% absorbs close-thread spikes, which no per-window term models).
Mature in-flight tasks are double-counted (already in RSS *and*
reserved) — deliberately conservative. The budget defaults to 70% of
the detected memory limit (cgroup v2/v1, then MemTotal), so an
oversized `workers` degrades to throttled parallelism instead of a
silent OOM kill. At least one window is always admitted.

Observability (ctbk finding 9 — two OOM'd Batch runs produced zero log
lines): a startup banner (resolved workers/K/budget, window count,
range, source rung, spill dir) prints to stderr before the first read,
and a progress line (windows done, shards written, in-flight vs
admitted cap, RSS) prints on watermark advance at most every 30 s.

Zero-row expected shards are written (and registered) as EMPTY shards —
cover-complete + zero rows is a legitimate state (outage windows), not a
gap for fsck to re-chase."""
from __future__ import annotations

import hashlib
import io
import os
import sys
import tempfile
import threading
import time
from bisect import bisect_right
from collections import deque
from os.path import commonprefix
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping, Sequence

import polars as pl

from pyrmts import (
    ExpectedShard,
    Pyramid,
    format_period,
    parse_duration,
    put_shard,
    shard_periods_covering,
    slot_key,
    slot_of_any,
    template_has_hash,
    write_tier_parquet,
)

from .longform import long_to_wide, rebin_long
from .discovery import registry_key_set
from .invalidation import load_invalidations, prune_spent, slot_write_times, stale_keys_for
from .plan import UNIT_MS, _divides, bin_floor_expr, compile_plan
from .shard_index import NoopShardIndex, ShardIndex, ShardRecord, now_ms
from .source import Source, Tile
from .spill import SpillBuffer


class EmptySourceError(RuntimeError):
    """The source produced zero rows across the entire range — almost
    always a mis-specified source rung, not real data. (The zero-row
    outputs were still written/registered before this raised.)"""


class SourceCoverageError(RuntimeError):
    """Post-genesis source shards were absent beyond `max_missing_source`.
    The scarier sibling of `EmptySourceError`: partial missing (filter
    typo, GC'd keys, wrong metric name) builds a plausible-looking
    pyramid with quietly wrong numbers. Affirmatively-EMPTY source shards
    (outage windows) are present objects and don't count. (Outputs were
    still written/registered before this raised.)"""


@dataclass(frozen=True)
class WrittenShard:
    key: str
    tier: str
    shard_dur: str
    rows: int
    bytes: int


@dataclass
class BuildResult:
    written: list[WrittenShard] = field(default_factory=list)
    skipped_rungs: int = 0
    resumed_shards: int = 0
    # Fill mode: expected shards already present (listing ∪ manifest), and
    # missing shards the source can't cover (reported + skipped, not built).
    present_shards: int = 0
    unfillable: int = 0
    # Fill mode, tiled sources: missing shards overlapping an ABSENT source
    # tile whose period extends past `to` (open — still happening). Not
    # built this run; a later fill picks them up once the tile exists.
    deferred: int = 0
    # Fill mode: built shards overlapping an invalidation-journal entry newer
    # than their last write — counted as missing, so rebuilt this run.
    invalidated: int = 0
    source_rows: int = 0
    missing_source: int = 0
    # Absent source shards whose period extends past the range's `to` —
    # excluded from the `max_missing_source` ratio (see `build_local`).
    expected_absent: int = 0
    windows: int = 0
    wall_seconds: float = 0.0

    def summary(self) -> str:
        total_bytes = sum(w.bytes for w in self.written)
        resumed = f"{self.resumed_shards} manifested shards skipped, " if self.resumed_shards else ""
        present = f"{self.present_shards} present shards skipped, " if self.present_shards else ""
        unfillable = f"{self.unfillable} unfillable shards skipped, " if self.unfillable else ""
        deferred = f"{self.deferred} shards deferred (open-period source absent), " if self.deferred else ""
        invalidated = f"{self.invalidated} invalidated shards rebuilt-or-pending, " if self.invalidated else ""
        return (
            f"build_local: {self.windows} windows, {self.source_rows:,} source rows → "
            f"{len(self.written)} shards ({total_bytes:,} bytes), "
            f"{self.skipped_rungs} source-provided rungs skipped, {resumed}{present}{unfillable}{deferred}{invalidated}"
            f"wall {self.wall_seconds:.1f}s"
        )


_libc: object = None


def _trim_allocator() -> None:
    """Return freed heap pages to the OS after shard closes (glibc only —
    a no-op elsewhere). Without this, allocator-retained pages grow the
    container footprint ~monotonically (ctbk measured a 90-120 GB
    extrapolated footprint against a ≤15 GB working set; Fargate has no
    swap, so retention OOMs the cgroup). Only effective for allocations
    made through the system allocator — pair with
    `ARROW_DEFAULT_MEMORY_POOL=system` (baked into the engine image)."""
    global _libc
    if _libc is None:
        try:
            import ctypes
            _libc = ctypes.CDLL('libc.so.6')
        except OSError:
            _libc = False
    if _libc:
        _libc.malloc_trim(0)


def _ms(t: datetime) -> int:
    return int(t.timestamp() * 1000)


def _merge_spans(
    spans: list[tuple[datetime, datetime]],
) -> list[tuple[datetime, datetime]]:
    """Sort + coalesce overlapping/adjacent half-open spans."""
    merged: list[tuple[datetime, datetime]] = []
    for s, e in sorted(spans):
        if merged and s <= merged[-1][1]:
            if e > merged[-1][1]:
                merged[-1] = (merged[-1][0], e)
        else:
            merged.append((s, e))
    return merged


_PAGE = os.sysconf('SC_PAGESIZE') if hasattr(os, 'sysconf') else 4096


def _rss_bytes() -> int | None:
    """Current RSS (Linux /proc; None elsewhere)."""
    try:
        with open('/proc/self/statm') as f:
            return int(f.read().split()[1]) * _PAGE
    except (OSError, IndexError, ValueError):
        return None


def _read_limit(path: Path) -> int | None:
    """A cgroup memory limit file's value, or None when absent / unlimited
    (`max`, or v1's ~2^63 sentinel)."""
    try:
        v = path.read_text().strip()
    except OSError:
        return None
    return int(v) if v.isdigit() and int(v) < 1 << 60 else None


def _ecs_task_metadata() -> dict | None:
    """`GET $ECS_CONTAINER_METADATA_URI_V4/task` (Fargate / ECS only; the
    env var is absent everywhere else). None on any failure."""
    uri = os.environ.get('ECS_CONTAINER_METADATA_URI_V4')
    if not uri:
        return None
    import json
    from urllib.request import urlopen
    try:
        with urlopen(f'{uri}/task', timeout=2) as resp:
            return json.load(resp)
    except Exception:
        return None


def _detect_mem_limit(
    *,
    sysfs: str = '/sys/fs/cgroup',
    proc: str = '/proc',
    ecs_task: dict | None = None,
) -> tuple[int, str] | None:
    """`(bytes, source)`: the tightest memory limit visible to this
    process, or None when nothing is readable (non-Linux).

    Candidates, smallest wins:
    - cgroup v2 `memory.max` at this process's own cgroup (from
      `/proc/self/cgroup`) and every ancestor up to the mount root — on
      Fargate the container's own cgroup says `max` while the task-level
      limit sits on an ancestor, so the root file alone reads as unlimited;
    - cgroup v1 `memory/memory.limit_in_bytes` (root);
    - ECS task metadata `Limits.Memory` (MiB) — authoritative on Fargate
      even when no cgroup file exposes the task limit.
    Fallback: host `MemTotal`, tagged `meminfo` so a fallthrough is visible
    in the build banner rather than 30 minutes later as an OOM kill.
    """
    root = Path(sysfs)
    candidates: list[tuple[int, str]] = []
    rel_paths: list[str] = []
    try:
        for line in Path(proc, 'self', 'cgroup').read_text().splitlines():
            # v2: `0::/path`; v1: `N:memory:/path` (only the memory controller matters).
            parts = line.split(':', 2)
            if len(parts) == 3 and (parts[1] == '' or 'memory' in parts[1].split(',')):
                rel_paths.append(parts[2])
    except OSError:
        pass
    for rel in rel_paths:
        parts = [p for p in rel.split('/') if p]
        for depth in range(len(parts), -1, -1):
            sub = '/'.join(parts[:depth])
            v = _read_limit(root / sub / 'memory.max') if sub else _read_limit(root / 'memory.max')
            if v is not None:
                candidates.append((v, f'cgroup:/{sub}'))
    if (v := _read_limit(root / 'memory.max')) is not None:
        candidates.append((v, 'cgroup:/'))
    if (v := _read_limit(root / 'memory' / 'memory.limit_in_bytes')) is not None:
        candidates.append((v, 'cgroup-v1:/'))
    mib = ((ecs_task or {}).get('Limits') or {}).get('Memory')
    if isinstance(mib, (int, float)) and mib > 0:
        candidates.append((int(mib) << 20, 'ecs-metadata'))
    if candidates:
        return min(candidates, key=lambda c: c[0])
    try:
        for line in Path(proc, 'meminfo').read_text().splitlines():
            if line.startswith('MemTotal:'):
                return int(line.split()[1]) * 1024, 'meminfo'
    except OSError:
        pass
    return None


def _detect_mem_bytes() -> int | None:
    """Effective memory limit in bytes (see `_detect_mem_limit`)."""
    lim = _detect_mem_limit(ecs_task=_ecs_task_metadata())
    return lim[0] if lim else None


def _warmup_arrow() -> None:
    """One-time in-memory parquet round-trip on the calling (main) thread,
    before any worker pool exists: forces pyarrow's lazy initialization so
    N workers' first concurrent reads can't race it (ctbk finding 11:
    intermittent cold-start SIGSEGV on aarch64, not fixed by serializing
    only window 0's read — every thread's *first* read participated)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    buf = io.BytesIO()
    pq.write_table(pa.table({'x': [0]}), buf)
    buf.seek(0)
    pq.read_table(buf)


# Admission headroom over retained frame bytes. The measured per-task RSS
# delta on ctbk avail was ~5× retained frames (group-by hash tables,
# routing filter + to_arrow copies, allocator churn); 4× suffices because
# slow-start + the 85%-of-budget claim ceiling bound the un-materialized
# claim burst that headroom has to absorb.
_ADMIT_HEADROOM = 4
# No new claims above this fraction of `mem_budget`: leaves room for
# close-thread transients (combine + wide/hist-JSON materialization),
# which per-window reservations don't model.
_ADMIT_RSS_CEILING = 0.85
# Max new claims per scheduler pass (slow start): each admission's RSS
# should be observable before the next burst — 16 claims in one pass at
# cold start is how the first two OOMs got past claim-time gating.
_ADMIT_BURST = 2

# Chunked-close sizing: target combined-long bytes per close chunk, the
# snappy-parquet → in-memory long-frame inflation used to estimate them
# from run-file sizes (measured ~12-13× on ctbk avail spill runs), and a
# chunk-count cap (each chunk rescans the shard's runs — local snappy
# parquet, cheap, but not free).
_CLOSE_CHUNK_BYTES = 1 << 30
_SPILL_LONG_RATIO = 12
_CLOSE_MAX_CHUNKS = 64
# Concurrent close computations (combine/widen/PUT). Registration stays
# in submission order regardless. Chunking bounds each worker's
# transient; the admission RSS ceiling pauses the walk if a burst of
# closes spikes anyway. 2 (down from 3): the first full-range run's
# close pool had slack (92/99 closed before walk-end) while concurrent
# close transients drove the 37 GB peak RSS.
_CLOSE_WORKERS = 2


def build_local(
    pyramid: Pyramid,
    time_range: tuple[datetime, datetime],
    source: Source,
    *,
    pyramid_name: str,
    shard_index: ShardIndex | None = None,
    window: str = '1d',
    filter: dict[str, str | int] | None = None,
    skip_rungs: set[tuple[str, str]] | None = None,
    sort: Sequence[str] | None = None,
    row_group_size: int | Mapping[str, int] | None = None,
    spill_dir: str | Path | None = None,
    workers: int | None = None,
    max_inflight: int | None = None,
    mem_budget: int | None = None,
    close_workers: int | None = None,
    close_chunk_bytes: int | None = None,
    fill: bool = False,
    honor_invalidations: bool = True,
    resume: bool = False,
    allow_empty: bool = False,
    max_missing_source: float = 0.0,
    strict_open_periods: bool = False,
    verbose: bool = False,
) -> BuildResult:
    """Build every expected shard of `pyramid` over `time_range` from
    `source`, streaming `window`-sized chunks.

    Args:
        pyramid: tiers ordered finest-first.
        time_range: half-open `(from, to)` UTC. `from` is the genesis
            boundary — pre-`from` source data is never read.
        source: yields base-tier long-form frames per window.
        pyramid_name: name shards are registered under in the ShardIndex.
        shard_index: registration sink (default no-op).
        window: outer-loop chunk Duration; fixed-width, a multiple of the
            base tier's bin. Purely a memory/throughput dial.
        filter: extra keyTemplate substitutions (e.g. awair `device_id`).
        skip_rungs: `(tier, shard_dur)` rungs not to write. Defaults to
            `source.provides` when the source declares one (don't re-write
            the rung being read); a min-cover source (`provides` dur of
            None) skips every rung of its tier.
        sort: override `write_tier_parquet` sort cols (e.g. cell-first for
            ctbk avail).
        row_group_size: output-shard row-group size — an int for all tiers
            or a per-tier-name mapping (e.g. ctbk's 2048); default = the
            writer's row-count heuristic.
        spill_dir: scratch dir for WIP spill files (deleted as shards
            close). Default: a fresh temp dir, removed at the end.
        workers: window-worker threads (default: `os.cpu_count()` —
            Fargate reports the job's vCPUs). `workers=1` is the
            sequential reference the byte-identity gate compares against.
        max_inflight: claim bound `K` — window `i` is claimable only
            while `i − watermark < K` (default `2 × workers`). Bounds
            watermark lag (and so source-cache span ≈
            `⌈K·window/source_shard_dur⌉` resident shards); byte-level
            memory is governed by `mem_budget`.
        mem_budget: byte budget gating window admission (see module
            docstring). Default: 70% of the detected memory limit
            (cgroup, then MemTotal); pass 0 to disable byte-aware
            admission entirely.
        close_workers: concurrent close computations (default
            `_CLOSE_WORKERS`). More overlaps closes with the walk
            (wall) at the cost of stacked close transients (peak RSS) —
            the par-vs-mem profile dial, with `window`/`mem_budget`.
        close_chunk_bytes: target combined-long bytes per close chunk
            (default `_CLOSE_CHUNK_BYTES`); smaller bounds each close's
            transient tighter.
        fill: declarative gap-fill (`specs/engine-fill-mode.md`): LIST the
            target prefix on storage, diff against the expected min-cover
            (done-set = listing ∪ manifest records, so `resume` is
            subsumed), and build exactly the missing shards — the window
            walk is restricted to windows feeding them. Missing shards
            the source can't cover — needing data past its coverage end,
            or on a tier finer than the source rung's — are reported and
            skipped (`unfillable`), not an error; likewise absent tiles
            of the source rung itself (raw-ingest territory). A tiled
            (raw-ingest) source is asked `present_keys` for every tile
            the fill would read, BEFORE the walk: missing shards over an
            absent OPEN tile (`period.end > to`) are deferred
            (`BuildResult.deferred`, not an error — the next fill builds
            them); missing shards over an absent CLOSED tile are held,
            and past `max_missing_source` (over the tiles the fill would
            read) the fill raises `SourceCoverageError` with NOTHING
            written — the guard fires before the outputs, not after.
            Within tolerance, closed holes build through as empty and
            the post-walk ratio reports them as before.
        honor_invalidations: fill mode only (default on, like
            `run_extension_fill`): load the pyramid's invalidation journal
            (`pyrmts.invalidate`); a BUILT expected shard overlapping an
            entry whose `requested_at` postdates the shard's last write
            (listing mtime; hashed template: the registry row's
            `written_at`) counts as missing, so it is rebuilt — coarse
            rungs included, so the refold reaches every tier. After a
            successful build, entries with no stale overlap left are
            pruned (CAS'd); an entry reaching outside `time_range`, or any
            entry under a `filter` (the journal is shared by every filter
            value), is kept.
        resume: skip shards already recorded in `shard_index` (which must
            expose `existing_keys()` — the JSONL manifest impls do), and
            skip source windows that only feed skipped shards. Shards are
            deterministic, so a Spot-reclaimed run resumes for the cost of
            the first unfinished shard's windows, not the whole range.
        allow_empty: permit a build whose source produced 0 rows over the
            whole range (all-EMPTY outputs). Off by default: a 0-row
            full-range build is ~always a mis-specified source rung, and
            silently `SUCCEEDED` empty runs clobber real data —
            `EmptySourceError` is raised at end-of-run instead.
        max_missing_source: tolerated fraction of absent source shards
            (when the source exposes `coverage()` — `WideShardSource`
            does). Strict (0.0) by default: reads are range-clamped so
            every miss is post-genesis, and affirmatively-EMPTY shards
            don't count — a miss means a real hole. Raise the threshold
            (up to 1.0) for sources whose outages legitimately have no
            objects at all. Absent shards whose period extends past the
            range's `to` are **open**: not yet finished happening, so
            their objects may legitimately not exist (a month whose
            tripdata publishes mid-following-month). They're excluded
            from both the numerator and the denominator and reported
            separately (`expected-absent (open period): …` on stderr) —
            no ratio can express "only the open period may be absent",
            since the denominator is the sources *this* build reads, not
            all history. `to` is the same clock expected cover is
            computed from, so an uncapped fill reaching `now` forgives
            exactly what it couldn't have expected.
        strict_open_periods: disable the open-period exclusion above —
            every absent shard counts toward the ratio, restoring the
            pre-classification behavior (and in fill mode an absent open
            tile is held like a closed one: fail fast, nothing written).
            For builds that should only ever run over closed history
            (e.g. a backfill whose range deliberately stops at the last
            closed period).
        verbose: per-flush progress lines on stderr.
    """
    t0 = time.time()
    from_, to = time_range
    shard_index = shard_index or NoopShardIndex()

    if skip_rungs is None:
        provides = getattr(source, 'provides', None)
        if provides is None:
            skip_rungs = set()
        elif provides[1] is None:
            # Min-cover source: the whole tier is externally owned — the
            # engine writes none of its rungs (same-tier consolidation is
            # a separate spec).
            skip_rungs = {(provides[0], d) for d in pyramid.tier(provides[0]).shards}
        else:
            skip_rungs = {provides}

    _validate_window(pyramid, window)
    plan = compile_plan(pyramid, time_range, filter=filter, skip_rungs=skip_rungs)

    result = BuildResult(skipped_rungs=len(plan.skipped_rungs))
    if to <= from_:
        result.wall_seconds = time.time() - t0
        return result

    tiers = pyramid.tiers
    bin_col = pyramid.binCol
    floor_exprs = {t.name: bin_floor_expr(bin_col, t.bin) for t in tiers}
    pending: dict[str, deque[ExpectedShard]] = {
        t.name: deque(sorted(plan.outputs_for_tier(t.name), key=lambda e: e.period_start))
        for t in tiers
    }

    def err(msg: str) -> None:
        print(msg, file=sys.stderr, flush=True)

    def log(msg: str) -> None:
        if verbose:
            err(msg)

    resume_from = from_
    fill_spans: list[tuple[datetime, datetime]] | None = None
    invs: list = []
    write_times: dict[str, datetime | None] = {}
    written_slots: list[str] = []
    if fill:
        from .discovery import list_existing_keys
        expected = plan.outputs + plan.skipped_rungs
        listed = list_existing_keys(pyramid, commonprefix([e.key for e in expected]))
        existing_keys = getattr(shard_index, 'existing_keys', None)
        if template_has_hash(pyramid.keyTemplate):
            # Hashed keys: the registry is the truth for "what's built" (a
            # LIST may hold several versions of one slot, incl. orphans), and
            # expected shards are identified by slot key.
            current_records = getattr(shard_index, 'current_records', None)
            if current_records is None:
                raise ValueError(
                    "build_local: a keyTemplate with {hash} needs a shard_index that can list "
                    "prior records (current_records()) — the registry, not a LIST, says what is built"
                )
            registry_records = current_records(pyramid_name)
            done = set(registry_key_set(pyramid, registry_records, filter))
            listed = {s for k in listed if (s := slot_of_any(pyramid.keyTemplate, k)) is not None}
        else:
            registry_records = None
            done = set(listed)
            if existing_keys is not None:
                done |= existing_keys()
        if honor_invalidations:
            invs, _ = load_invalidations(pyramid)
            if invs:
                write_times = slot_write_times(pyramid, registry_records, filter)
                inv_stale = stale_keys_for(plan.outputs, write_times, invs) & done
                done -= inv_stale
                result.invalidated = len(inv_stale)
                err(f"invalidations: {len(invs)} journal entries; {len(inv_stale)} built shards "
                    f"overlap an entry newer than their build → rebuild")
        missing_src = [e for e in plan.skipped_rungs if e.key not in done]
        missing = [e for e in plan.outputs if e.key not in done]
        result.present_shards = len(plan.outputs) - len(missing)
        unfillable: set[str] = set()
        coverage_end = to
        rung = getattr(source, 'provides', None)
        if rung is not None:
            src_tier, src_dur = rung
            src_bin = pyramid.tier(src_tier).bin
            # Tiers finer than the source rung's bin can't be derived
            # from it (e.g. the base tier under a coarser source).
            sub_source = {t.name for t in tiers if not _divides(src_bin, t.bin)}
            # Min-cover source (dur None): any rung's present tile
            # extends coverage — matching the source's tile selection.
            durs = pyramid.tier(src_tier).shards if src_dur is None else [src_dur]
            coverage_end = max(
                (
                    min(p.end, to)
                    for d in durs
                    for p in shard_periods_covering(from_, to, d)
                    if slot_key(
                        pyramid.keyTemplate,
                        {**(filter or {}), 'tier': src_tier, 'shard': d, 'period': p.label},
                    ) in listed
                ),
                default=from_,
            )
            unfillable = {
                e.key for e in missing
                if e.tier in sub_source or e.effective_end > coverage_end
            }
        deferred: dict[str, Tile] = {}
        held: dict[str, Tile] = {}
        held_tiles: dict[str, Tile] = {}
        tiles_read: dict[str, Tile] = {}
        tiles_for = getattr(source, 'tiles_for', None)
        if rung is None and tiles_for is not None:
            # Tiled (raw-ingest) source: check every tile the fill would
            # read BEFORE the walk (one `present_keys` call — a LIST, not
            # fetches). Building a missing shard over an absent tile writes
            # 0 rows (or a partial shard, when it straddles the last real
            # tile) that every later fill then reads as "built" (ctbk
            # 2026-09-07: 28 empty smg-v1 trailing shards, 3 in avail-v6's
            # live tip, 12 per rides-v5 anchor), so no such shard is built:
            # - a tile whose period extends past `to` is OPEN (still
            #   happening) and may legitimately not exist yet — its shards
            #   are DEFERRED, not an error; a later fill builds them.
            # - an absent CLOSED tile is a real hole (late upstream, GC'd
            #   tile, wrong prefix). Its shards are HELD and, past the
            #   `max_missing_source` tolerance, the fill fails fast with
            #   nothing written — the same guard that used to fire after
            #   the outputs had already landed.
            # `strict_open_periods` treats open tiles as closed.
            tiles: list[Tile] = tiles_for(from_, to)
            present_keys = getattr(source, 'present_keys', None)
            if present_keys is not None:
                present = present_keys(tiles)
            else:
                present = set(pyramid.storage.list(commonprefix([t.key for t in tiles])))
            absent = [t for t in tiles if t.key not in present]
            if strict_open_periods:
                absent_open, absent_closed = [], absent
            else:
                absent_open = [t for t in absent if t.period.end > to]
                absent_closed = [t for t in absent if t.period.end <= to]

            def overlaps(e: ExpectedShard, t: Tile) -> bool:
                return e.effective_start < t.period.end and e.effective_end > t.period.start

            for e in missing:
                if e.key in unfillable:
                    continue
                for t in absent_open:
                    if overlaps(e, t):
                        deferred[e.key] = t
                        break
            unfillable |= set(deferred)
            result.deferred = len(deferred)
            candidates = [e for e in missing if e.key not in unfillable]
            for t in tiles:
                if any(overlaps(e, t) for e in candidates):
                    tiles_read[t.key] = t
            held_tiles = {t.key: t for t in absent_closed if t.key in tiles_read}
            if len(held_tiles) > max_missing_source * len(tiles_read):
                for e in candidates:
                    for t in held_tiles.values():
                        if overlaps(e, t):
                            held[e.key] = t
                            break
        result.unfillable = len(unfillable - set(deferred)) + len(missing_src)
        fillable = [e for e in missing if e.key not in unfillable and e.key not in held]
        keep = {e.key for e in fillable}
        for name, q in pending.items():
            pending[name] = deque(e for e in q if e.key in keep)
        err(f"fill: {len(plan.outputs)} expected shards, {result.present_shards} "
            f"present, {len(missing)} missing, {len(fillable)} fillable")
        if unfillable - set(deferred):
            hard = sorted(unfillable - set(deferred))
            sample = ', '.join(hard[:5]) + (', …' if len(hard) > 5 else '')
            err(f"fill: {len(hard)} unfillable (source coverage ends "
                f"{coverage_end:%Y-%m-%dT%H:%M}): {sample}")

        def report_by_tile(shards: dict[str, Tile], label: str) -> None:
            by_tile: dict[str, list[str]] = {}
            for k, t in shards.items():
                by_tile.setdefault(t.key, []).append(k)
            for tkey, ks in sorted(by_tile.items()):
                t = shards[ks[0]]
                sample = ', '.join(sorted(ks)[:5]) + (', …' if len(ks) > 5 else '')
                err(f"fill: {len(ks)} {label} source absent: {tkey} "
                    f"[{t.period.start.isoformat()}, {t.period.end.isoformat()})): {sample}")

        if deferred:
            report_by_tile(deferred, 'deferred (open-period')
        if missing_src:
            sample = ', '.join(e.key for e in missing_src[:5]) + (', …' if len(missing_src) > 5 else '')
            err(f"fill: {len(missing_src)} source-rung tiles absent (the rung the "
                f"engine reads — raw-ingest fills those): {sample}")
        if held:
            report_by_tile(held, 'held (closed-period')
            hs = sorted(held_tiles)
            sample = ', '.join(hs[:5]) + (', …' if len(hs) > 5 else '')
            raise SourceCoverageError(
                f"build_local: {len(held_tiles)}/{len(tiles_read)} source tiles this fill "
                f"would read are absent over CLOSED periods (> max_missing_source="
                f"{max_missing_source}): {sample} — a real hole (late upstream, GC'd "
                f"tile, wrong prefix), not an outage (outage tiles are present-but-EMPTY); "
                f"NOTHING was written — cap the range before the hole, or raise "
                f"max_missing_source / --max-missing if such holes are expected here"
            )
        fill_spans = _merge_spans([(e.effective_start, e.effective_end) for e in fillable])
    elif resume:
        existing_keys = getattr(shard_index, 'existing_keys', None)
        if existing_keys is None:
            raise ValueError(
                "build_local: resume=True needs a shard_index that can list prior "
                "records (existing_keys()) — e.g. a JSONL manifest index"
            )
        done = existing_keys()
        if template_has_hash(pyramid.keyTemplate):
            done = set(registry_key_set(pyramid, shard_index.current_records(pyramid_name), filter))
        for name, q in pending.items():
            kept = deque(e for e in q if e.key not in done)
            result.resumed_shards += len(q) - len(kept)
            pending[name] = kept
        remaining_starts = [e.effective_start for q in pending.values() for e in q]
        # No unfinished shards → nothing to walk at all (`resume_from =
        # to` alone would still admit a final window straddling `to`) —
        # a no-op cron top-up must be exactly free, not one-window-ish.
        if not remaining_starts:
            resume_from = None
        else:
            resume_from = min(remaining_starts)

    own_spill = spill_dir is None
    spill_root = Path(tempfile.mkdtemp(prefix='pyrmts-engine-')) if own_spill else Path(spill_dir)
    spill = SpillBuffer(spill_root, pyramid)

    def rg_size_for(tier_name: str) -> int | None:
        if row_group_size is None:
            return None
        if isinstance(row_group_size, int):
            return row_group_size
        return row_group_size.get(tier_name)

    # Immutable routing snapshot (post-resume), per tier, sorted by
    # period_start: window tasks route against this — never against the
    # coordinator-mutated `pending` deques. Shard periods within a tier
    # are disjoint (min-cover), so bisect finds the overlap run. A window
    # can never overlap an already-closed shard: closes require
    # `effective_end <= cursor ≤` every in-flight window's start.
    route_shards = {
        name: [(_ms(e.period_start), _ms(e.period_end), e.key) for e in q]
        for name, q in pending.items()
    }
    route_starts = {name: [s for s, _, _ in lst] for name, lst in route_shards.items()}

    def _write_shard(shard: ExpectedShard, wide: pl.DataFrame, t_flush: float, seq: int) -> None:
        nonlocal next_reg
        buf = io.BytesIO()
        kwargs: dict = {'sort': list(sort)} if sort is not None else {}
        rgs = rg_size_for(shard.tier)
        if rgs is not None:
            kwargs['row_group_size'] = rgs
        n_bytes = write_tier_parquet(wide.to_arrow(), pyramid, out=buf, **kwargs)
        payload = buf.getvalue()
        # `shard.key` is the slot key; the storage key is derived from the
        # bytes when the template has {hash} (put-if-absent, never overwrite)
        # and equals the slot key otherwise (`specs/content-addressed-shards.md`).
        written = put_shard(pyramid.storage, pyramid.keyTemplate, {
            **(filter or {}), 'tier': shard.tier, 'shard': shard.shard_dur,
            'period': format_period(shard.period_start, parse_duration(shard.shard_dur)),
        }, payload)
        with reg_cond:
            while next_reg != seq:
                reg_cond.wait()
            shard_index.record_shard(ShardRecord(
                pyramid=pyramid_name,
                tier=shard.tier,
                shard_dur=shard.shard_dur,
                period_start_ms=_ms(shard.period_start),
                period_end_ms=_ms(shard.period_end),
                key=written.key,
                written_at_ms=now_ms(),
                md5=written.md5,
                n_bytes=written.n_bytes,
            ))
            result.written.append(WrittenShard(
                key=written.key, tier=shard.tier, shard_dur=shard.shard_dur,
                rows=wide.height, bytes=n_bytes,
            ))
            written_slots.append(shard.key)
            next_reg += 1
            reg_cond.notify_all()
        log(f"  flush {shard.tier:6s} {shard.key}: {wide.height:,} rows, "
            f"{n_bytes/1024:.0f} KiB, {time.time() - t_flush:.1f}s")

    if fill_spans is not None:
        # Walk only windows feeding a fillable-missing shard (spans are
        # sorted + disjoint; the grid itself is unchanged, so spill/close
        # bytes match a full rebuild's). Scattered gaps → a sparse,
        # possibly non-contiguous window list.
        periods = []
        j = 0
        for p in shard_periods_covering(from_, to, window):
            while j < len(fill_spans) and fill_spans[j][1] <= p.start:
                j += 1
            if j < len(fill_spans) and fill_spans[j][0] < p.end:
                periods.append(p)
    elif resume_from is None:
        periods = []
    else:
        periods = [
            p for p in shard_periods_covering(from_, to, window)
            if p.end > resume_from
        ]
    if resume and result.resumed_shards:
        restart = (
            'nothing left to build' if resume_from is None
            else f"restarting from {resume_from:%Y-%m-%dT%H:%M}"
        )
        err(f"resume: {result.resumed_shards} manifested shards skipped, "
            f"{restart} ({len(periods)} windows)")

    # Cascade consumer counts: a tier's window frame is freed as soon as
    # its last consumer has re-binned from it (finding 10: retaining all
    # tiers' frames for the task's whole life ~tripled per-window bytes).
    n_succ: dict[str, int] = {t.name: 0 for t in tiers}
    for t in tiers[1:]:
        n_succ[plan.preds[t.name]] += 1

    def window_task(i: int) -> tuple[int, int]:
        """Returns (source rows, peak retained frame bytes) — the latter
        feeds byte-aware admission."""
        p = periods[i]
        frame = source.read_window(max(p.start, from_), min(p.end, to))
        rows = frame.height
        w_start_ms = _ms(max(p.start, from_))
        w_end_ms = _ms(min(p.end, to))

        def route(tier_name: str, tf: pl.DataFrame) -> None:
            if not tf.height:
                return
            shards = route_shards[tier_name]
            lo = max(bisect_right(route_starts[tier_name], w_start_ms) - 1, 0)
            for s_ms, e_ms, key in shards[lo:]:
                if s_ms >= w_end_ms:
                    break
                if e_ms <= w_start_ms:
                    continue
                spill.append(key, tf.filter(
                    (pl.col(bin_col) >= s_ms) & (pl.col(bin_col) < e_ms)
                ))

        # Base-tier passthrough: the Source contract guarantees bins
        # already floored to the base bin, so a rebin here would be an
        # identity group_by — a full copy plus transients per window.
        # Duplicate keys a source might emit combine at spill close.
        base = tiers[0].name
        remaining = dict(n_succ)
        frames = {base: frame}
        sizes = {base: frame.estimated_size()}
        live = peak = sizes[base]
        route(base, frame)
        if not remaining[base]:
            del frames[base]
            live -= sizes.pop(base)
        del frame
        for tier in tiers[1:]:
            pred = plan.preds[tier.name]
            tf = rebin_long(frames[pred], pyramid, floor_exprs[tier.name])
            sz = tf.estimated_size()
            live += sz
            peak = max(peak, live)
            route(tier.name, tf)
            remaining[pred] -= 1
            if remaining[pred] == 0:
                del frames[pred]
                live -= sizes.pop(pred)
            if remaining[tier.name]:
                frames[tier.name] = tf
                sizes[tier.name] = sz
            else:
                live -= sz
            del tf
        return rows, peak

    reg_cond = threading.Condition()
    next_reg = 0
    chunk_bytes = close_chunk_bytes or _CLOSE_CHUNK_BYTES

    def close_task(shard: ExpectedShard, seq: int) -> None:
        """Combine a shard's spill runs and write it. Shards whose
        estimated combined long frame exceeds `_CLOSE_CHUNK_BYTES` are
        closed in disjoint bin-range chunks (combine + widen each, concat
        the far-smaller wide frames, one global sort at write): a 4d
        max-rung close was materializing a ~100M-row long frame plus a
        non-streaming pivot (~10 GB transient) on top of the walk. Bins
        partition across chunks and wide rows are unique per (dims, bin),
        so chunking cannot reach output bytes.

        Compute (and the PUT) runs on any of the close pool's threads;
        registration + result bookkeeping wait for submission order
        (`seq`), so the ShardIndex sees the sequential-equivalent order
        with no locking of its own. Deadlock-free: the pool queue is
        FIFO, so task k only ever waits on strictly-earlier tasks that
        are already running or done."""
        nonlocal next_reg
        try:
            t_flush = time.time()
            paths, run_bytes = spill.take_shard(shard.key)
            n_chunks = min(
                _CLOSE_MAX_CHUNKS,
                max(1, -(-run_bytes * _SPILL_LONG_RATIO // chunk_bytes)),
            )
            if n_chunks == 1:
                wide = long_to_wide(spill.combine_runs(paths), pyramid)
            else:
                s_ms, e_ms = _ms(shard.period_start), _ms(shard.period_end)
                edges = [s_ms + (e_ms - s_ms) * k // n_chunks for k in range(n_chunks + 1)]
                wides = [
                    long_to_wide(w, pyramid)
                    for lo, hi in zip(edges, edges[1:])
                    if (w := spill.combine_runs(paths, bin_range=(lo, hi))).height
                ]
                wide = pl.concat(wides) if wides else long_to_wide(spill.combine_runs([]), pyramid)
            for path in paths:
                path.unlink()
            _write_shard(shard, wide, t_flush, seq)
        finally:
            with reg_cond:
                if next_reg == seq:
                    # Exception before registration: release the ordered
                    # wait so later closes don't block behind a dead seq
                    # (the error still surfaces via this task's Future).
                    next_reg += 1
                    reg_cond.notify_all()
            _trim_allocator()

    n = len(periods)
    n_workers = workers or os.cpu_count() or 4
    inflight_cap = max_inflight or 2 * n_workers
    if mem_budget is None:
        detected = _detect_mem_limit(ecs_task=_ecs_task_metadata())
        mem_budget = int(detected[0] * 0.7) if detected is not None else 0
        mem_src = detected[1] if detected is not None else 'undetected'
    else:
        mem_src = 'explicit'
    completed = [False] * n
    rows_of = [0] * n
    watermark = 0
    evict = getattr(source, 'evict_before', None)
    cache_bytes = getattr(source, 'cache_bytes', None)
    prefetch = getattr(source, 'prefetch', None)
    est_window = 0  # max observed per-window peak retained bytes
    last_progress = 0.0

    src_rung = getattr(source, 'provides', None)
    err(
        f"build_local: {n} windows × {window} over "
        f"{from_:%Y-%m-%dT%H:%M}/{to:%Y-%m-%dT%H:%M}, "
        f"{sum(len(q) for q in pending.values())} shards to write "
        f"({len(plan.skipped_rungs)} rung-skipped"
        + (f", {result.resumed_shards} resumed" if result.resumed_shards else '')
        + (f", {result.present_shards} present" if result.present_shards else '')
        + (f", {result.unfillable} unfillable" if result.unfillable else '')
        + f"), workers={n_workers}, max_inflight={inflight_cap}, "
        f"mem_budget={mem_budget / 1e9:.1f}GB ({mem_src})"
        + (
            '' if src_rung is None
            else f", source tier={src_rung[0]} (min-cover)" if src_rung[1] is None
            else f", source rung={src_rung[0]}/{src_rung[1]}"
        )
        + f", spill={spill_root}"
    )
    _warmup_arrow()

    def admitted_cap() -> int:
        """Windows the byte budget currently admits (≥1 for progress):
        actual RSS + a worst-case reservation per in-flight window must
        stay under budget."""
        if not (mem_budget and est_window):
            return inflight_cap
        rss = _rss_bytes()
        if rss is None:
            return inflight_cap
        return max(1, int((mem_budget - rss) // (_ADMIT_HEADROOM * est_window)))

    def progress(inflight: int) -> None:
        nonlocal last_progress
        if time.time() - last_progress < 30:
            return
        last_progress = time.time()
        rss = _rss_bytes()
        err(
            f"progress: {watermark}/{n} windows, {len(result.written)} shards "
            f"written, {inflight} in-flight (cap {min(inflight_cap, admitted_cap())})"
            + (f", rss {rss / 1e9:.1f}GB" if rss is not None else '')
            + (f", cache {cache_bytes() / 1e9:.1f}GB" if cache_bytes is not None else '')
            + (f", est {est_window / 1e9:.2f}GB" if est_window else '')
        )

    window_pool = ThreadPoolExecutor(max_workers=n_workers)
    # Close pool: closes never stall the walk, and compute (+PUT) runs on
    # a few threads — the serial close-drain tail was ~half the wall on
    # the 2-week probe. ShardIndex / result bookkeeping still happen in
    # deterministic submission order via the `seq` ordered-registration
    # barrier in `_write_shard`.
    close_pool = ThreadPoolExecutor(max_workers=close_workers or _CLOSE_WORKERS)
    close_futs: list[Future] = []

    def advance_watermark() -> None:
        """Count newly-completed prefix windows, evict dead source cache,
        submit ready closes."""
        nonlocal watermark
        moved = False
        while watermark < n and completed[watermark]:
            result.source_rows += rows_of[watermark]
            result.windows += 1
            watermark += 1
            moved = True
        if not moved:
            return
        if evict is not None and watermark < n:
            evict(_ms(max(periods[watermark].start, from_)))
        cursor = min(periods[watermark - 1].end, to)
        for tier in tiers:
            q = pending[tier.name]
            while q and q[0].effective_end <= cursor:
                close_futs.append(close_pool.submit(close_task, q.popleft(), len(close_futs)))

    try:
        inflight: dict[Future, int] = {}
        next_i = 0

        def _readahead_ok() -> bool:
            """Readahead is a wall optimization that pins an extra parsed
            shard (~one cache entry) — skip it unless the budget has room
            (Lambda-envelope sim peaked 9.7 GB against a 10 GB cap purely
            from the readahead-doubled cache)."""
            if not mem_budget or cache_bytes is None:
                return True
            rss = _rss_bytes()
            if rss is None:
                return True
            return mem_budget - rss > 1.5 * cache_bytes()

        def admit_ok() -> bool:
            if not inflight:
                return True  # progress guarantee
            if mem_budget:
                rss = _rss_bytes()
                if rss is not None and rss >= _ADMIT_RSS_CEILING * mem_budget:
                    return False
            return len(inflight) < admitted_cap()

        def claim() -> None:
            nonlocal next_i, est_window
            burst = 0
            while (
                next_i < n
                and burst < _ADMIT_BURST
                and len(inflight) < n_workers
                and next_i - watermark < inflight_cap
                and admit_ok()
            ):
                fut = window_pool.submit(window_task, next_i)
                if next_i == 0:
                    # Serialize the very first read: concurrent cold-start
                    # `pq.read_table` calls race pyarrow's lazy init
                    # (intermittent SIGSEGV on aarch64 — ctbk finding 6);
                    # window 0's result also seeds the admission estimate.
                    _, est0 = fut.result()
                    est_window = max(est_window, est0)
                inflight[fut] = next_i
                next_i += 1
                burst += 1
                if prefetch is not None and next_i + inflight_cap < n and _readahead_ok():
                    # Warm the shard the claim frontier will reach next
                    # (in-range by construction, so a miss is a real
                    # coverage miss like any foreground read's).
                    prefetch(max(periods[next_i + inflight_cap].start, from_))

        claim()
        while inflight:
            done, _ = wait(inflight, return_when=FIRST_COMPLETED)
            for fut in done:
                i = inflight.pop(fut)
                rows_of[i], est = fut.result()
                est_window = max(est_window, est)
                completed[i] = True
            advance_watermark()
            claim()
            progress(len(inflight))

        for fut in close_futs:
            fut.result()
        leftover = [(t, len(q)) for t, q in pending.items() if q]
        if leftover:
            raise AssertionError(f"build_local: unflushed shards after final window: {leftover}")
        cov = getattr(source, 'coverage', None)
        if cov is not None:
            n_periods, missing = cov()
            if not strict_open_periods:
                # Classify absences by period: a tile whose period extends
                # past `to` (the clock expected cover was computed from)
                # hasn't finished happening, so its object may legitimately
                # not exist yet — excluded from both sides of the ratio.
                # Anything closed stays a real hole at the same threshold.
                mt = getattr(source, 'missing_tiles', None)
                if mt is not None:
                    open_tiles = [t for t in mt() if t.period.end > to]
                    if open_tiles:
                        for t in open_tiles:
                            err(f"expected-absent (open period): {t.key} "
                                f"[{t.period.start.isoformat()}, {t.period.end.isoformat()})")
                        open_keys = {t.key for t in open_tiles}
                        missing = [k for k in missing if k not in open_keys]
                        n_periods -= len(open_tiles)
                        result.expected_absent = len(open_tiles)
            result.missing_source = len(missing)
            if missing:
                err(f"missing source shards ({len(missing)}/{n_periods}): "
                    + ', '.join(missing[:5]) + (', …' if len(missing) > 5 else ''))
            if len(missing) > max_missing_source * n_periods:
                sample = ', '.join(missing[:5]) + (', …' if len(missing) > 5 else '')
                raise SourceCoverageError(
                    f"build_local: {len(missing)}/{n_periods} source shards absent "
                    f"(> max_missing_source={max_missing_source}): {sample} — "
                    f"a real hole (GC'd rung, filter typo, wrong rung), not an "
                    f"outage (outage shards are present-but-EMPTY); raise "
                    f"max_missing_source / --max-missing if such holes are "
                    f"expected here (outputs WERE written/registered)"
                )
        if result.windows and not result.source_rows and not allow_empty:
            raise EmptySourceError(
                f"build_local: 0 source rows across {result.windows} windows — "
                f"almost always a mis-specified source rung (the "
                f"{len(result.written)} zero-row shards WERE written/registered); "
                f"pass allow_empty=True / --allow-empty if intentional"
            )
        if invs:
            if filter:
                err(f"invalidations: not pruning under filter {filter} (the journal is shared "
                    f"by every filter value; an unfiltered fill prunes)")
            else:
                now = datetime.now(timezone.utc)
                fresh = {**write_times, **{k: now for k in written_slots}}
                n_pruned, n_left = prune_spent(
                    pyramid, plan.outputs, mtimes=fresh, within=(from_, to), skip_rungs=skip_rungs)
                err(f"invalidations: pruned {n_pruned} spent entries ({n_left} remain)")
    finally:
        window_pool.shutdown(wait=True, cancel_futures=True)
        close_pool.shutdown(wait=True, cancel_futures=True)
        close_source = getattr(source, 'close', None)
        if close_source is not None:
            close_source()
        close_index = getattr(shard_index, 'close', None)
        if close_index is not None:
            close_index()
        spill.close()
        if own_spill:
            try:
                spill_root.rmdir()
            except OSError:
                pass  # leftover spill files after an abort — keep for debugging

    result.wall_seconds = time.time() - t0
    return result


def _validate_window(pyramid: Pyramid, window: str) -> None:
    span = parse_duration(window)
    if span.unit not in UNIT_MS:
        raise ValueError(f"build_local: window must be fixed-width (min/h/d); got {window!r}")
    window_ms = span.count * UNIT_MS[span.unit]
    base = pyramid.tiers[0]
    base_span = parse_duration(base.bin)
    if base_span.unit in UNIT_MS:
        base_ms = base_span.count * UNIT_MS[base_span.unit]
        if window_ms % base_ms != 0:
            raise ValueError(
                f"build_local: window {window!r} is not a multiple of base tier "
                f"bin {base.bin!r}"
            )
