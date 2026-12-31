"""pyrmts — multi-scale timeseries pyramids."""
from __future__ import annotations

from .axis import (
    ParsedTimeSpan,
    ShardPeriod,
    add_span,
    bins_in_range,
    ceil_to_span,
    floor_to_span,
    format_period,
    is_duration,
    nominal_delta_ms,
    parse_duration,
    parse_period,
    shard_periods_covering,
)
from .canonicalize import CanonicalizeResult, canonicalize_shards, recanonicalize_table
from .cascade import CascadeResult, cascade_tiers
from .gap_discovery import ExpectedShard, list_expected_shards
from .keys import (
    KeyResolver,
    ShardWrite,
    TemplateResolver,
    content_hash,
    hash_width,
    key_pattern,
    legacy_template,
    listed_slots,
    parse_key,
    put_shard,
    put_shard_slot,
    slot_key,
    slot_of,
    slot_of_any,
    slot_values,
    substitute_key,
    template_has_hash,
    validate_key_template,
)
from .monoids import Monoid, Row, get_monoid, state_columns
from .row_group_index import (
    D1RowGroupIndexSink,
    IndexingStorage,
    MemRowGroupIndexSink,
    PostRowGroupIndexSink,
    RowGroupIndexer,
    RowGroupIndexSink,
    check_footer_thresholds,
    footer_length,
    row_group_fill,
)
from .storage import EtagConflict, FsStorage, MemStorage, S3Storage, storage_from_cfg
from .types import (
    Axis,
    Dim,
    DimType,
    GeoSpec,
    IdentityRollup,
    Metric,
    MonoidName,
    Pyramid,
    Storage,
    Tier,
)
from .writer import ShardLayout, read_layout, write_tier_parquet
from .yaml import (
    PyramidConfig,
    RowGroupIndexConfig,
    always_indexed,
    merge_lambda_shards,
    parse_pyramid_yaml,
    pyramid_from_config,
    row_group_indexer,
    shard_rung,
)

__version__ = "0.0.0"

__all__ = [
    'Axis', 'Dim', 'DimType', 'GeoSpec', 'IdentityRollup', 'Metric', 'MonoidName',
    'Pyramid', 'Storage', 'Tier',
    'ParsedTimeSpan', 'ShardPeriod',
    'add_span', 'bins_in_range', 'ceil_to_span', 'floor_to_span', 'format_period', 'parse_period',
    'is_duration', 'nominal_delta_ms', 'parse_duration', 'shard_periods_covering',
    'CanonicalizeResult', 'canonicalize_shards', 'recanonicalize_table',
    'CascadeResult', 'cascade_tiers',
    'ExpectedShard', 'list_expected_shards',
    'substitute_key', 'slot_key', 'slot_of', 'key_pattern', 'parse_key', 'template_has_hash',
    'validate_key_template', 'content_hash', 'hash_width', 'put_shard', 'put_shard_slot', 'slot_values', 'listed_slots', 'legacy_template', 'slot_of_any', 'ShardWrite', 'KeyResolver', 'TemplateResolver',
    'Monoid', 'Row', 'get_monoid', 'state_columns',
    'EtagConflict', 'FsStorage', 'MemStorage', 'S3Storage', 'storage_from_cfg',
    'D1RowGroupIndexSink', 'IndexingStorage', 'MemRowGroupIndexSink', 'PostRowGroupIndexSink',
    'RowGroupIndexer', 'RowGroupIndexSink', 'check_footer_thresholds', 'footer_length', 'row_group_fill',
    'write_tier_parquet', 'read_layout', 'ShardLayout',
    'PyramidConfig', 'merge_lambda_shards', 'parse_pyramid_yaml',
    'pyramid_from_config',
    'RowGroupIndexConfig', 'always_indexed', 'row_group_indexer', 'shard_rung',
]
