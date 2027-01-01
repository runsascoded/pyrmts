"""Row-group index fills, built when a shard is written: the Python twin of
`rowGroupFill` (`js/packages/pyrmts`) and `D1RowGroupIndex.fillStatements` /
`schemaSql` (`js/packages/pyrmts-cfw`). See
`specs/done/write-time-row-group-index.md` and
`specs/done/d1-row-group-index.md`.

A Worker serving a shard reads its row groups from the index (D1) instead of
parsing its footer; a large footer it can't find there is refused
(`maxFooterBytes`), never parsed. So a writer indexes every shard whose footer
is at least `index_min_footer_bytes` before the shard is registered:

    indexer = RowGroupIndexer(D1RowGroupIndexSink(), stats_cols=['dt', 's2_cell'])
    pyramid = pyramid_from_config(cfg, IndexingStorage(storage, indexer))

Every shard `put_shard` writes through `pyramid.storage` is then indexed
before `put_shard` returns, so before the caller registers it.

The fill must equal the one a Worker would build from the same footer, byte
for byte (`fixtures/row-group-index/golden.json`, checked by both languages'
tests). The Worker reduces the footer as hyparquet decodes it, so this module
decodes the footer's Thrift the way hyparquet does (`parquetMetadata`,
`convertMetadata`) rather than through pyarrow, whose view of the footer
differs (codec names, deprecated stats fields), and serializes JSON the way
`JSON.stringify` does (number formatting, integer-like keys first)."""
from __future__ import annotations

import hashlib
import json
import math
import re
import struct
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Protocol, Sequence

from .d1 import SchemaObject, quote_ident

FILES_TABLE = 'pyramid_rg_files'
SCHEMAS_TABLE = 'pyramid_rg_schemas'
ROW_GROUPS_TABLE = 'pyramid_row_groups'
FENCES_TABLE = 'pyramid_rg_fences'
DEFAULT_FILL_CHUNK_BYTES = 512 * 1024
# Shards with fewer row groups get no fences: scanning them costs about as
# many rows read as seeking (`specs/done/row-group-fences.md`).
MIN_FENCE_RGS = 8
# Footers at least this long are indexed when written. A Worker parsing a
# footer builds an object graph ~10x its size; keep a reader's
# `maxFooterBytes` at or above this.
DEFAULT_INDEX_MIN_FOOTER_BYTES = 1 << 20

PAR1 = b'PAR1'


# ---- Thrift compact protocol (hyparquet's `deserializeTCompactProtocol`) ----
#
# Structs decode to `{field_id: value}`; i8/i16/i32 to int, i64 to int (a
# bigint in JS), binary to bytes, lists to lists, bools to bool.

_STOP, _TRUE, _FALSE, _BYTE, _I16, _I32, _I64, _DOUBLE, _BINARY, _LIST, _STRUCT = 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12


def _varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        b = buf[pos]
        pos += 1
        result |= (b & 0x7f) << shift
        if not b & 0x80:
            return result, pos
        shift += 7


def _zigzag(n: int) -> int:
    return (n >> 1) ^ -(n & 1)


def _struct(buf: bytes, pos: int) -> tuple[dict[int, Any], int]:
    out: dict[int, Any] = {}
    fid = 0
    n = len(buf)
    while pos < n:
        byte = buf[pos]
        pos += 1
        typ = byte & 0x0f
        if typ == _STOP:
            break
        delta = byte >> 4
        if delta:
            fid += delta
        else:
            z, pos = _varint(buf, pos)
            fid = _zigzag(z)
        out[fid], pos = _element(buf, pos, typ)
    return out, pos


def _element(buf: bytes, pos: int, typ: int) -> tuple[Any, int]:
    if typ == _TRUE:
        return True, pos
    if typ == _FALSE:
        return False, pos
    if typ == _BYTE:
        b = buf[pos]
        return (b - 256 if b > 127 else b), pos + 1
    if typ in (_I16, _I32, _I64):
        z, pos = _varint(buf, pos)
        return _zigzag(z), pos
    if typ == _DOUBLE:
        return struct.unpack_from('<d', buf, pos)[0], pos + 8
    if typ == _BINARY:
        n, pos = _varint(buf, pos)
        return bytes(buf[pos:pos + n]), pos + n
    if typ == _LIST:
        byte = buf[pos]
        pos += 1
        elem = byte & 0x0f
        size = byte >> 4
        if size == 15:
            size, pos = _varint(buf, pos)
        values = []
        if elem in (_TRUE, _FALSE):
            for _ in range(size):
                v, pos = _element(buf, pos, _BYTE)
                values.append(v == 1)
        else:
            for _ in range(size):
                v, pos = _element(buf, pos, elem)
                values.append(v)
        return values, pos
    if typ == _STRUCT:
        return _struct(buf, pos)
    raise ValueError(f'thrift unhandled type: {typ}')


# ---- hyparquet's `parquetMetadata`, as far as the index reads it ----

PARQUET_TYPES = ['BOOLEAN', 'INT32', 'INT64', 'INT96', 'FLOAT', 'DOUBLE', 'BYTE_ARRAY', 'FIXED_LEN_BYTE_ARRAY']
REPETITION_TYPES = ['REQUIRED', 'OPTIONAL', 'REPEATED']
CONVERTED_TYPES = [
    'UTF8', 'MAP', 'MAP_KEY_VALUE', 'LIST', 'ENUM', 'DECIMAL', 'DATE', 'TIME_MILLIS', 'TIME_MICROS',
    'TIMESTAMP_MILLIS', 'TIMESTAMP_MICROS', 'UINT_8', 'UINT_16', 'UINT_32', 'UINT_64', 'INT_8', 'INT_16',
    'INT_32', 'INT_64', 'JSON', 'BSON', 'INTERVAL',
]
CODECS = ['UNCOMPRESSED', 'SNAPPY', 'GZIP', 'LZO', 'BROTLI', 'LZ4', 'ZSTD', 'LZ4_RAW']
EDGE_ALGORITHMS = ['SPHERICAL', 'VINCENTY', 'THOMAS', 'ANDOYER', 'KARNEY']


def _enum(names: list[str], i: Any) -> str | None:
    """A JS array lookup: undefined (None) out of range."""
    return names[i] if isinstance(i, int) and 0 <= i < len(names) else None


def _text(b: bytes | None) -> str | None:
    """`new TextDecoder().decode(b)`: UTF-8, invalid sequences replaced, and a
    leading BOM dropped."""
    if b is None:
        return None
    if b.startswith(b'\xef\xbb\xbf'):
        b = b[3:]
    return b.decode('utf-8', errors='replace')


class _Undefined:
    """JS `undefined` inside a raw Thrift object (`JSON.stringify` drops it)."""


def _raw(v: Any) -> Any:
    """A Thrift value as hyparquet hands an unrecognized one through, in a
    form `_js_json` serializes as `JSON.stringify` would: structs keyed
    `field_N`, binary as a `Uint8Array` (an object of its bytes)."""
    if isinstance(v, dict):
        return {f'field_{k}': _raw(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_raw(x) for x in v]
    if isinstance(v, bytes):
        return {str(i): b for i, b in enumerate(v)}
    return v


def _truthy(v: Any) -> bool:
    """JS truthiness of a decoded Thrift value: structs, lists and binary
    are objects (truthy even when empty)."""
    if isinstance(v, (dict, list, bytes)):
        return True
    if isinstance(v, float):
        return v != 0 and not math.isnan(v)
    return bool(v)


def _time_unit(u: Any) -> str:
    if not isinstance(u, dict):
        raise ValueError('parquet time unit required')
    for fid, name in ((1, 'MILLIS'), (2, 'MICROS'), (3, 'NANOS')):
        if _truthy(u.get(fid)):
            return name
    raise ValueError('parquet time unit required')


def _logical_type(lt: dict | None) -> Any:
    if lt is None:
        return None
    t = lambda fid: _truthy(lt.get(fid))  # noqa: E731
    if t(1):
        return {'type': 'STRING'}
    if t(2):
        return {'type': 'MAP'}
    if t(3):
        return {'type': 'LIST'}
    if t(4):
        return {'type': 'ENUM'}
    if t(5):
        return {'type': 'DECIMAL', 'scale': lt[5].get(1), 'precision': lt[5].get(2)}
    if t(6):
        return {'type': 'DATE'}
    if t(7):
        return {'type': 'TIME', 'isAdjustedToUTC': lt[7].get(1), 'unit': _time_unit(lt[7].get(2))}
    if t(8):
        return {'type': 'TIMESTAMP', 'isAdjustedToUTC': lt[8].get(1), 'unit': _time_unit(lt[8].get(2))}
    if t(10):
        return {'type': 'INTEGER', 'bitWidth': lt[10].get(1), 'isSigned': lt[10].get(2)}
    if t(11):
        return {'type': 'NULL'}
    if t(12):
        return {'type': 'JSON'}
    if t(13):
        return {'type': 'BSON'}
    if t(14):
        return {'type': 'UUID'}
    if t(15):
        return {'type': 'FLOAT16'}
    if t(16):
        return {'type': 'VARIANT', 'specification_version': lt[16].get(1)}
    if t(17):
        return {'type': 'GEOMETRY', 'crs': _text(lt[17].get(1))}
    if t(18):
        return {'type': 'GEOGRAPHY', 'crs': _text(lt[18].get(1)), 'algorithm': _enum(EDGE_ALGORITHMS, lt[18].get(2))}
    return _raw(lt)


def _schema_element(f: dict) -> dict:
    # Keys in hyparquet's order; None is `undefined` (dropped from JSON).
    return {
        'type': _enum(PARQUET_TYPES, f.get(1)),
        'type_length': f.get(2),
        'repetition_type': _enum(REPETITION_TYPES, f.get(3)),
        'name': _text(f.get(4)),
        'num_children': f.get(5),
        'converted_type': _enum(CONVERTED_TYPES, f.get(6)),
        'scale': f.get(7),
        'precision': f.get(8),
        'field_id': f.get(9),
        'logical_type': _logical_type(f.get(10)),
    }


def _mark_geo_columns(schema: list[dict], kv: list[tuple[str | None, str | None]] | None) -> None:
    """hyparquet's `markGeoColumns`: GeoParquet's `geo` metadata gives
    root-level BYTE_ARRAY columns without a logical type one."""
    columns: dict[str, dict] = {}
    geo = next((v for k, v in kv or [] if k == 'geo'), None)
    decoded = (json.loads(geo) or {}).get('columns') if geo else None
    for name, column in (decoded or {}).items():
        if column.get('encoding') != 'WKB':
            continue
        typ = 'GEOGRAPHY' if column.get('edges') == 'spherical' else 'GEOMETRY'
        crs_obj = column.get('crs')
        ident = (crs_obj or {}).get('id') or ((crs_obj or {}).get('ids') or [None])[0]
        crs = f"{ident['authority']}:{ident['code']}" if ident else None
        columns[name] = {'type': typ, 'crs': crs}
    i = 1
    while i < len(schema):
        el = schema[i]
        if el['num_children']:
            i += el['num_children'] + 1
            continue
        if el['type'] == 'BYTE_ARRAY' and el['logical_type'] is None:
            el['logical_type'] = columns.get(el['name'])
        i += 1


class _Date(float):
    """A stat hyparquet decodes to a `Date`: epoch ms, NaN when invalid."""


def _date(ms: int) -> _Date:
    """`new Date(ms)`: past ±8.64e15 ms it's an invalid date."""
    return _Date(ms if abs(ms) <= 8.64e15 else math.nan)


def _trunc_div(a: int, b: int) -> int:
    """BigInt division (truncates toward zero)."""
    q = abs(a) // b
    return q if a >= 0 else -q


def _parse_decimal(b: bytes) -> float:
    if not b:
        return 0.0
    return float(int.from_bytes(b, 'big', signed=True))


def _parse_float16(b: bytes) -> float:
    int16 = b[1] << 8 | b[0]
    sign = -1 if int16 >> 15 else 1
    exp = int16 >> 10 & 0x1f
    frac = int16 & 0x3ff
    if exp == 0:
        return sign * 2.0 ** -14 * (frac / 1024)
    if exp == 0x1f:
        return math.nan if frac else sign * math.inf
    return sign * 2.0 ** (exp - 15) * (1 + frac / 1024)


def _convert(value: bytes | None, el: dict) -> Any:
    """hyparquet's `convertMetadata` with its default parsers. Returns a JS
    value: bool, int (number or bigint), float, str, `_Date`, or bytes for
    the types it leaves raw."""
    if value is None:
        return None
    typ, ct, lt = el['type'], el['converted_type'], el['logical_type'] or {}
    n = len(value)
    scale = el['scale'] or 0
    if typ == 'BOOLEAN':
        return n > 0 and value[0] == 1
    if typ == 'BYTE_ARRAY':
        return _text(value)
    if typ == 'FLOAT' and n == 4:
        return struct.unpack('<f', value)[0]
    if typ == 'DOUBLE' and n == 8:
        return struct.unpack('<d', value)[0]
    if typ == 'INT32' and ct == 'DECIMAL' and n == 4:
        return struct.unpack('<i', value)[0] * 10 ** -scale
    if typ == 'INT64' and ct == 'DECIMAL' and n == 8:
        return float(struct.unpack('<q', value)[0]) * 10 ** -scale

    def i32() -> int:
        return struct.unpack_from('<i', value)[0]

    def i64() -> int:
        return struct.unpack_from('<q', value)[0]
    if typ == 'INT32' and ct == 'DATE':
        return _date(i32() * 86400000)
    if typ == 'INT64' and ct == 'TIMESTAMP_MILLIS':
        return _date(i64())
    if typ == 'INT64' and ct == 'TIMESTAMP_MICROS':
        return _date(_trunc_div(i64(), 1000))
    if typ == 'INT64' and lt.get('type') == 'TIMESTAMP' and lt.get('unit') == 'NANOS':
        return _date(_trunc_div(i64(), 1_000_000))
    if typ == 'INT64' and lt.get('type') == 'TIMESTAMP' and lt.get('unit') == 'MICROS':
        return _date(_trunc_div(i64(), 1000))
    if typ == 'INT64' and lt.get('type') == 'TIMESTAMP':
        return _date(i64())
    unsigned = (ct or '').startswith('UINT_') or (lt.get('type') == 'INTEGER' and not lt.get('isSigned'))
    if typ == 'INT32' and unsigned and n == 4:
        return struct.unpack('<I', value)[0]
    if typ == 'INT64' and unsigned and n == 8:
        return struct.unpack('<Q', value)[0]
    if typ == 'INT32' and n == 4:
        return struct.unpack('<i', value)[0]
    if typ == 'INT64' and n == 8:
        return struct.unpack('<q', value)[0]
    if ct == 'DECIMAL':
        return _parse_decimal(value) * 10 ** -scale
    if lt.get('type') == 'FLOAT16':
        return _parse_float16(value)
    if lt.get('type') == 'UUID':
        h = value.hex()
        return f'{h[0:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}'
    return value


def _stat_value(v: Any) -> int | float | str | None:
    """`statValue` in `row-group-index.ts`: numbers (finite), int64s, strings
    and dates (as epoch ms) are indexed; other stats aren't."""
    if isinstance(v, bool) or v is None or isinstance(v, bytes):
        return None
    if isinstance(v, _Date):
        return float(v) if math.isfinite(v) else None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else None
    if isinstance(v, str):
        return v
    return None


@dataclass(frozen=True)
class _Column:
    type: str | None
    path: list[str]
    codec: str | None
    total_compressed_size: int
    data_page_offset: int
    dictionary_page_offset: int | None
    min_value: Any
    max_value: Any


@dataclass(frozen=True)
class FooterMetadata:
    """The parts of hyparquet's `FileMetaData` the index reads."""
    schema: list[dict]
    row_groups: list[tuple[int, list[_Column | None]]]   # (num_rows, columns)


def footer_length(tail: bytes) -> int | None:
    """The footer length from a parquet file's trailer (its last 8 bytes):
    the Thrift `FileMetaData`'s size, without the trailer. None when `tail`
    doesn't end in a parquet trailer."""
    if len(tail) < 8 or tail[-4:] != PAR1:
        return None
    return int.from_bytes(tail[-8:-4], 'little')


def parquet_metadata(tail: bytes) -> FooterMetadata:
    """Decode a parquet footer as hyparquet's `parquetMetadata` does. `tail`
    is any suffix of the file that holds the whole footer (the whole file
    will do)."""
    n = footer_length(tail)
    if n is None:
        raise ValueError('parquet file invalid (footer != PAR1)')
    if n > len(tail) - 8:
        raise ValueError(f'parquet metadata length {n} exceeds available buffer {len(tail) - 8}')
    md, _ = _struct(memoryview(tail)[len(tail) - 8 - n:len(tail) - 8].tobytes(), 0)
    schema = [_schema_element(f) for f in md.get(2) or []]
    leaves = [e for e in schema if e['type']]
    row_groups = []
    for g in md.get(4) or []:
        columns: list[_Column | None] = []
        for i, c in enumerate(g.get(1) or []):
            cmd = c.get(3)
            if cmd is None:
                columns.append(None)
                continue
            stats = cmd.get(12)
            el = leaves[i] if i < len(leaves) else None
            if stats is not None and el is None:
                raise ValueError('row group has more columns than the schema has leaves')
            columns.append(_Column(
                type=_enum(PARQUET_TYPES, cmd.get(1)),
                path=[_text(p) for p in cmd.get(3) or []],
                codec=_enum(CODECS, cmd.get(4)),
                total_compressed_size=cmd.get(7),
                data_page_offset=cmd.get(9),
                dictionary_page_offset=cmd.get(11),
                min_value=_convert(stats.get(6), el) if stats is not None else None,
                max_value=_convert(stats.get(5), el) if stats is not None else None,
            ))
        row_groups.append((g.get(3), columns))
    kv = [(_text(e.get(1)), _text(e.get(2))) for e in md.get(5) or []] if md.get(5) is not None else None
    _mark_geo_columns(schema, kv)
    return FooterMetadata(schema=schema, row_groups=row_groups)


# ---- `JSON.stringify` ----

def _js_number(v: int | float) -> str:
    """`String(v)` for a JS number (ints past 2^53 become the nearest double,
    as `Number(bigint)` makes them)."""
    if isinstance(v, int) and abs(v) <= 2 ** 53:
        return str(v)
    x = float(v)
    if not math.isfinite(x):
        return 'null'
    if x == 0:
        return '0'
    sign = '-' if x < 0 else ''
    # Python's repr and JS both print the shortest digits that round-trip;
    # only the layout differs. As in ECMAScript's Number::toString: the
    # value is 0.<digits> × 10^n, with k digits.
    mant, _, exp = repr(abs(x)).partition('e')
    whole, _, frac = mant.partition('.')
    all_digits = whole + frac
    significant = all_digits.lstrip('0')
    n = len(whole) + (int(exp) if exp else 0) - (len(all_digits) - len(significant))
    digits = significant.rstrip('0')
    k = len(digits)
    if k <= n <= 21:
        s = digits + '0' * (n - k)
    elif 0 < n <= 21:
        s = digits[:n] + '.' + digits[n:]
    elif -6 < n <= 0:
        s = '0.' + '0' * (-n) + digits
    else:
        e = n - 1
        es = f"e{'+' if e >= 0 else '-'}{abs(e)}"
        s = (digits if k == 1 else digits[0] + '.' + digits[1:]) + es
    return sign + s


_ARRAY_INDEX = re.compile(r'0|[1-9][0-9]*')


def _key_order(d: Mapping[str, Any]) -> list[str]:
    """A JS object's key order: integer-like keys (array indices) first,
    ascending, then the rest in insertion order."""
    keys = list(d)
    idx = sorted((k for k in keys if _ARRAY_INDEX.fullmatch(k) and int(k) < 2 ** 32 - 1), key=int)
    rest = [k for k in keys if not (_ARRAY_INDEX.fullmatch(k) and int(k) < 2 ** 32 - 1)]
    return idx + rest


def _js_json(v: Any) -> str:
    """`JSON.stringify(v)`, with None as `undefined` (a dict entry dropped)."""
    if v is True:
        return 'true'
    if v is False:
        return 'false'
    if isinstance(v, (int, float)):
        return _js_number(v)
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, (list, tuple)):
        return '[' + ','.join('null' if x is None else _js_json(x) for x in v) + ']'
    if isinstance(v, Mapping):
        return '{' + ','.join(
            f'{json.dumps(k, ensure_ascii=False)}:{_js_json(v[k])}' for k in _key_order(v) if v[k] is not None
        ) + '}'
    raise TypeError(f'_js_json: {type(v).__name__}')


def _utf16_len(s: str) -> int:
    """A JS string's `length`."""
    return len(s.encode('utf-16-le')) // 2


# ---- the index entry (`indexEntry`) and fill (`rowGroupFill`) ----

def compact_chunks(ranges: list[tuple[int, int]]) -> list:
    """`compactChunks`: `[start, len0, len1, …]` when the chunks are back to
    back, else `[[start, len], …]`."""
    for (start, length), (nxt, _) in zip(ranges, ranges[1:]):
        if nxt != start + length:
            return [list(r) for r in ranges]
    return [] if not ranges else [ranges[0][0], *(length for _, length in ranges)]


@dataclass(frozen=True)
class IndexEntry:
    schema_json: str
    row_groups: list[tuple[int, int, int, dict, list]]   # (rg, row_start, num_rows, stats, chunks)


def index_entry(md: FooterMetadata, stats_cols: Sequence[str] | None = None) -> IndexEntry | None:
    """`indexEntry`: None when the footer can't be indexed (a nested schema, a
    row group whose columns don't line up with the leaves, or a codec that
    varies between row groups)."""
    root, *leaves = md.schema or [None]
    if root is None or not leaves or root['num_children'] != len(leaves):
        return None
    if any(l['num_children'] is not None and l['num_children'] > 0 for l in leaves):
        return None
    wanted = None if stats_cols is None else set(stats_cols)
    codecs: list[str | None] = []
    row_groups = []
    row_start = 0
    for rg, (num_rows, columns) in enumerate(md.row_groups):
        if len(columns) != len(leaves):
            return None
        ranges = []
        stats: dict[str, list] = {}
        for i, col in enumerate(columns):
            leaf = leaves[i]
            if col is None or len(col.path) != 1 or col.path[0] != leaf['name'] or col.type != leaf['type']:
                return None
            if rg == 0:
                codecs.append(col.codec)
            elif col.codec != codecs[i]:
                return None
            ranges.append((col.dictionary_page_offset or col.data_page_offset, col.total_compressed_size))
            if wanted is not None and leaf['name'] not in wanted:
                continue
            lo, hi = _stat_value(col.min_value), _stat_value(col.max_value)
            if lo is not None and hi is not None:
                stats[leaf['name']] = [lo, hi]
        row_groups.append((rg, row_start, num_rows, stats, compact_chunks(ranges)))
        row_start += num_rows
    return IndexEntry(schema_json=_js_json({'schema': md.schema, 'codecs': codecs}), row_groups=row_groups)


def fingerprint(text: str) -> str:
    """First 16 hex chars of the SHA-256 of `text`."""
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _fence_order(v: int | float | str) -> float | bytes:
    """A stat bound's sort key in SQLite's order, as the TS fill compares
    them: numbers as JS numbers (ints past 2^53 rounded), strings by UTF-8
    bytes (Python's code-point order, not JS's UTF-16 order)."""
    return v.encode() if isinstance(v, str) else float(v)


def fences(row_groups: Sequence[tuple[int, int, int, dict, list]]) -> list[list]:
    """`fences`: `[col, rg, min]` for each fenced column (in the stats' JS key
    order) and row group. A column is fenced when there are at least
    `MIN_FENCE_RGS` row groups, each has its stats, all strings or all
    numbers, and `min₀ ≤ max₀ ≤ min₁ ≤ max₁ ≤ …` in SQLite's order."""
    out: list[list] = []
    if len(row_groups) < MIN_FENCE_RGS:
        return out
    for col in _key_order(row_groups[0][3]):
        is_str = isinstance(row_groups[0][3][col][0], str)
        prev = None
        fenced = True
        for _, _, _, stats, _ in row_groups:
            s = stats.get(col)
            if s is None or isinstance(s[0], str) != is_str or isinstance(s[1], str) != is_str:
                fenced = False
                break
            lo, hi = _fence_order(s[0]), _fence_order(s[1])
            if (prev is not None and prev > lo) or lo > hi:
                fenced = False
                break
            prev = hi
        if fenced:
            out.extend([col, g[0], g[3][col][0]] for g in row_groups)
    return out


def _json_chunks(values: Iterable[Any], limit: int) -> list[str]:
    """`jsonChunks`: JSON values joined into JSON arrays of at most about
    `limit` UTF-16 code units each (one value, if that is longer)."""
    out: list[str] = []
    chunk: list[str] = []
    n = 0
    for v in values:
        text = _js_json(v)
        length = _utf16_len(text)
        if n > 0 and n + length > limit:
            out.append(f"[{','.join(chunk)}]")
            chunk, n = [], 0
        chunk.append(text)
        n += length + 1
    if chunk:
        out.append(f"[{','.join(chunk)}]")
    return out


def row_group_fill(
    key: str,
    tail: bytes,
    *,
    etag: str,
    size: int,
    now_ms: int,
    stats_cols: Sequence[str] | None = None,
    fill_chunk_bytes: int = DEFAULT_FILL_CHUNK_BYTES,
) -> dict | None:
    """`rowGroupFill`: the payload `D1RowGroupIndex.put` writes, for the shard
    whose footer is in `tail` (any suffix of the file holding the footer).
    None when the footer can't be indexed. `etag` is the object's etag as the
    reader's storage reports it (R2: the unquoted MD5 of a single-part put).
    Sorted columns' `fences` (when there are any) ride along; a sink writes
    them only when asked to (`fences=True`)."""
    entry = index_entry(parquet_metadata(tail), stats_cols)
    if entry is None:
        return None
    fill = {
        'key': key,
        'etag': etag,
        'size': size,
        'schema': entry.schema_json,
        'fp': fingerprint(entry.schema_json),
        'nRgs': len(entry.row_groups),
        'filledAt': now_ms,
        'rowGroups': _json_chunks((list(g) for g in entry.row_groups), fill_chunk_bytes),
    }
    f = fences(entry.row_groups)
    if f:
        fill['fences'] = _json_chunks(f, fill_chunk_bytes)
    return fill


# ---- D1 schema and statements (`D1RowGroupIndex`) ----

def schema_objects(
    *,
    files_table: str = FILES_TABLE,
    schemas_table: str = SCHEMAS_TABLE,
    row_groups_table: str = ROW_GROUPS_TABLE,
    fences_table: str = FENCES_TABLE,
) -> list[SchemaObject]:
    """`D1RowGroupIndex.schemaObjects()`."""
    return [
        SchemaObject(
            name=files_table,
            kind='table',
            sql=(
                f'CREATE TABLE IF NOT EXISTS {quote_ident(files_table)} (\n'
                f'  scope TEXT NOT NULL,\n'
                f'  key TEXT NOT NULL,\n'
                f'  etag TEXT NOT NULL,\n'
                f'  size INTEGER NOT NULL,\n'
                f'  schema_fp TEXT NOT NULL,\n'
                f'  n_rgs INTEGER NOT NULL,\n'
                f'  filled_at INTEGER NOT NULL,\n'
                f'  PRIMARY KEY (scope, key)\n'
                f') WITHOUT ROWID'
            ),
            columns=('scope', 'key', 'etag', 'size', 'schema_fp', 'n_rgs', 'filled_at'),
        ),
        SchemaObject(
            name=schemas_table,
            kind='table',
            sql=(
                f'CREATE TABLE IF NOT EXISTS {quote_ident(schemas_table)} (\n'
                f'  fp TEXT NOT NULL PRIMARY KEY,\n'
                f'  schema TEXT NOT NULL\n'
                f') WITHOUT ROWID'
            ),
            columns=('fp', 'schema'),
        ),
        SchemaObject(
            name=row_groups_table,
            kind='table',
            sql=(
                f'CREATE TABLE IF NOT EXISTS {quote_ident(row_groups_table)} (\n'
                f'  scope TEXT NOT NULL,\n'
                f'  key TEXT NOT NULL,\n'
                f'  rg INTEGER NOT NULL,\n'
                f'  row_start INTEGER NOT NULL,\n'
                f'  num_rows INTEGER NOT NULL,\n'
                f'  stats TEXT NOT NULL,\n'
                f'  chunks TEXT NOT NULL,\n'
                f'  PRIMARY KEY (scope, key, rg)\n'
                f') WITHOUT ROWID'
            ),
            columns=('scope', 'key', 'rg', 'row_start', 'num_rows', 'stats', 'chunks'),
        ),
        # `lo` (a row group's min) is untyped, keeping the stat's type, as
        # `stats->>…` does. Keyed by the etag of the bytes the fences
        # describe: a lookup only seeks fences of its files row's etag.
        SchemaObject(
            name=fences_table,
            kind='table',
            sql=(
                f'CREATE TABLE IF NOT EXISTS {quote_ident(fences_table)} (\n'
                f'  scope TEXT NOT NULL,\n'
                f'  key TEXT NOT NULL,\n'
                f'  etag TEXT NOT NULL,\n'
                f'  col TEXT NOT NULL,\n'
                f'  lo NOT NULL,\n'
                f'  rg INTEGER NOT NULL,\n'
                f'  PRIMARY KEY (scope, key, etag, col, lo, rg)\n'
                f') WITHOUT ROWID'
            ),
            columns=('scope', 'key', 'etag', 'col', 'lo', 'rg'),
        ),
    ]


def schema_sql(**tables: str) -> list[str]:
    """`D1RowGroupIndex.schemaSql()`: DDL, all `IF NOT EXISTS`."""
    return [o.sql for o in schema_objects(**tables)]


def fill_statements(
    fill: Mapping[str, Any],
    *,
    scope: str = '',
    files_table: str = FILES_TABLE,
    schemas_table: str = SCHEMAS_TABLE,
    row_groups_table: str = ROW_GROUPS_TABLE,
    fences_table: str = FENCES_TABLE,
    fences: bool = False,
    transactional: bool = True,
) -> list[dict]:
    """`D1RowGroupIndex.fillStatements`: `[{sql, binds}]`, writing only the
    rows that differ from what's indexed (a replayed fill writes nothing).
    With `fences` (`D1RowGroupIndex`'s `fences: true`), the fill's fences are
    written too. Run them as one transaction: one at a time, a reader between
    them could see a files row over a partial fill. Without `transactional`
    (a batch that may run partway, as a D1 REST batch isn't documented as a
    transaction), the files row is deleted first, so until the last statement
    puts it back the key is a miss (costing that row's delete and insert)."""
    files, schemas, rgs = quote_ident(files_table), quote_ident(schemas_table), quote_ident(row_groups_table)
    fnc = quote_ident(fences_table) if fences else None
    key, etag, n_rgs = fill['key'], fill['etag'], fill['nRgs']

    def j(i: int) -> str:
        return f"json_extract(j.value, '$[{i}]')"

    rg_cols = ('row_start', 'num_rows', 'stats', 'chunks')
    upsert_rgs = (
        f'INSERT INTO {rgs} (scope, key, rg, row_start, num_rows, stats, chunks)\n'
        f'SELECT ?1, ?2, {j(0)}, {j(1)}, {j(2)}, {j(3)}, {j(4)}\n'
        f'FROM json_each(?3) j WHERE true\n'
        f'ON CONFLICT (scope, key, rg) DO UPDATE SET {", ".join(f"{c} = excluded.{c}" for c in rg_cols)}\n'
        f'WHERE {" OR ".join(f"{rgs}.{c} IS NOT excluded.{c}" for c in rg_cols)}'
    )
    stmts = [
        *([] if transactional else [{'sql': f'DELETE FROM {files} WHERE scope = ?1 AND key = ?2', 'binds': [scope, key]}]),
        {'sql': f'INSERT OR IGNORE INTO {schemas} (fp, schema) VALUES (?1, ?2)', 'binds': [fill['fp'], fill['schema']]},
        *({'sql': upsert_rgs, 'binds': [scope, key, chunk]} for chunk in fill['rowGroups']),
        {'sql': f'DELETE FROM {rgs} WHERE scope = ?1 AND key = ?2 AND rg >= ?3', 'binds': [scope, key, n_rgs]},
    ]
    if fnc is not None:
        chunks = fill.get('fences', [])
        cols = list(dict.fromkeys(f[0] for chunk in chunks for f in json.loads(chunk)))
        stmts.append({
            'sql': (
                f'DELETE FROM {fnc} WHERE scope = ?1 AND key = ?2 AND '
                f'(etag IS NOT ?3 OR rg >= ?4 OR col NOT IN (SELECT value FROM json_each(?5)))'
            ),
            'binds': [scope, key, etag, n_rgs, _js_json(cols)],
        })
        # A fence of the same column and row group whose `lo` differs (the
        # fence definition changed): deleted, so the insert replaces it.
        stale = (
            f'DELETE FROM {fnc} WHERE scope = ?1 AND key = ?2 AND etag = ?3\n'
            f'AND (col, rg) IN (SELECT {j(0)}, {j(1)} FROM json_each(?4) j)\n'
            f'AND (col, rg, lo) NOT IN (SELECT {j(0)}, {j(1)}, {j(2)} FROM json_each(?4) j)'
        )
        insert_fences = (
            f'INSERT OR IGNORE INTO {fnc} (scope, key, etag, col, lo, rg)\n'
            f'SELECT ?1, ?2, ?3, {j(0)}, {j(2)}, {j(1)}\n'
            f'FROM json_each(?4) j'
        )
        for chunk in chunks:
            binds = [scope, key, etag, chunk]
            stmts += [{'sql': stale, 'binds': binds}, {'sql': insert_fences, 'binds': binds}]
    file_cols = ('etag', 'size', 'schema_fp', 'n_rgs')
    stmts.append({
        'sql': (
            f'INSERT INTO {files} (scope, key, etag, size, schema_fp, n_rgs, filled_at)\n'
            f'VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)\n'
            f'ON CONFLICT (scope, key) DO UPDATE SET {", ".join(f"{c} = excluded.{c}" for c in (*file_cols, "filled_at"))}\n'
            f'WHERE {" OR ".join(f"{files}.{c} IS NOT excluded.{c}" for c in file_cols)}'
        ),
        'binds': [scope, key, etag, fill['size'], fill['fp'], n_rgs, fill['filledAt']],
    })
    return stmts


# ---- sinks: where a writer sends fills ----

class RowGroupIndexSink(Protocol):
    def put(self, fill: dict) -> None: ...


@dataclass
class MemRowGroupIndexSink:
    """Fills by key (tests)."""
    fills: dict[str, dict] = field(default_factory=dict)

    def put(self, fill: dict) -> None:
        self.fills[fill['key']] = fill


@dataclass
class PostRowGroupIndexSink:
    """Hands each fill to `post`, e.g. a consumer's proxy to a Worker that
    calls `D1RowGroupIndex.put(fill)` (fills are JSON-serializable). Raises
    whatever `post` raises."""
    post: Callable[[dict], Any]

    def put(self, fill: dict) -> None:
        self.post(fill)


@dataclass
class D1RowGroupIndexSink:
    """Runs each fill's statements against D1's REST API as one batch
    (`pyrmts.d1.d1_batch`). Needs a D1 write token (`CLOUDFLARE_API_TOKEN`).
    `fences` writes sorted columns' fences too (the fences table must exist;
    readers seek them with `D1RowGroupIndex`'s `fences: true`). A REST batch
    isn't documented as a transaction, so by default each fill deletes and
    rewrites the key's files row around the rest (`fill_statements`'
    `transactional`); `transactional=True` skips that. `batch` overrides the
    call (tests)."""
    database_id: str | None = None
    scope: str = ''
    files_table: str = FILES_TABLE
    schemas_table: str = SCHEMAS_TABLE
    row_groups_table: str = ROW_GROUPS_TABLE
    fences_table: str = FENCES_TABLE
    fences: bool = False
    transactional: bool = False
    batch: Callable[[list[dict]], Any] | None = None

    def put(self, fill: dict) -> None:
        stmts = fill_statements(
            fill, scope=self.scope, files_table=self.files_table,
            schemas_table=self.schemas_table, row_groups_table=self.row_groups_table,
            fences_table=self.fences_table, fences=self.fences, transactional=self.transactional,
        )
        if self.batch is not None:
            self.batch(stmts)
            return
        from .d1 import d1_batch
        d1_batch([(s['sql'], s['binds']) for s in stmts], database_id=self.database_id)


# ---- the write-time policy ----

def _now_ms() -> int:
    from datetime import datetime, timezone
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)


@dataclass
class RowGroupIndexer:
    """Which written shards get index entries, and where they go.

    A shard whose footer is at least `index_min_footer_bytes` is always
    indexed (a reader with `maxFooterBytes` ≥ it refuses such a footer
    unindexed); `should_index(key, footer_bytes)` adds smaller ones (e.g.
    hot, stable tiles). Leave churned tip shards out of it: each rewrite is
    a refill."""
    sink: RowGroupIndexSink
    stats_cols: Sequence[str] | None = None
    index_min_footer_bytes: int = DEFAULT_INDEX_MIN_FOOTER_BYTES
    should_index: Callable[[str, int], bool] | None = None
    fill_chunk_bytes: int = DEFAULT_FILL_CHUNK_BYTES
    now: Callable[[], int] = _now_ms

    def wants(self, key: str, footer_bytes: int) -> bool:
        return footer_bytes >= self.index_min_footer_bytes or (
            self.should_index is not None and self.should_index(key, footer_bytes)
        )

    def index(self, key: str, tail: bytes, *, etag: str, size: int) -> dict | None:
        """Index `key` if the policy wants it: build its fill from `tail` (a
        suffix of the object holding its footer) and send it to the sink.
        Returns the fill (None when not wanted, or `tail` isn't parquet).
        Raises when a footer the policy wants can't be indexed: a reader would
        refuse it."""
        n = footer_length(tail)
        if n is None or not self.wants(key, n):
            return None
        fill = row_group_fill(
            key, tail, etag=etag, size=size, now_ms=self.now(),
            stats_cols=self.stats_cols, fill_chunk_bytes=self.fill_chunk_bytes,
        )
        if fill is None:
            raise ValueError(f'RowGroupIndexer: {key}: footer ({n} bytes) can\'t be indexed (nested schema, or a codec varying between row groups)')
        self.sink.put(fill)
        return fill


def check_footer_thresholds(index_min_footer_bytes: int, max_footer_bytes: int | None) -> None:
    """The invariant between write and serve config: everything a reader
    refuses unindexed (`maxFooterBytes`) was required to be indexed when
    written (`indexMinFooterBytes`)."""
    if max_footer_bytes is not None and index_min_footer_bytes > max_footer_bytes:
        raise ValueError(
            f'indexMinFooterBytes ({index_min_footer_bytes}) > maxFooterBytes ({max_footer_bytes}): '
            f'footers between them would be neither indexed when written nor parsed when read'
        )


def _md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def _unquote(etag: str | None) -> str | None:
    return etag.strip('"') if isinstance(etag, str) else None


class IndexingStorage:
    """A `Storage` whose parquet writes are indexed (per `indexer`) before
    `put` returns. Every other method passes through to `inner`.

    The etag recorded is the one `inner.put` returns (pyrmts' storages
    return the store's; S3/R2's unquoted), else the one `inner.head` reports,
    else the content MD5 (a single-part S3/R2 put's etag)."""

    def __init__(self, inner, indexer: RowGroupIndexer) -> None:
        self.inner = inner
        self.indexer = indexer

    def __getattr__(self, name: str):
        return getattr(self.inner, name)

    def put(self, key: str, data: bytes):
        etag = self.inner.put(key, data)
        self.index_written(key, data, _unquote(etag))
        return etag

    def put_if_match(self, key: str, data: bytes, etag: str | None):
        new = self.inner.put_if_match(key, data, etag)
        self.index_written(key, data, _unquote(new))
        return new

    def index_written(self, key: str, data: bytes, etag: str | None = None) -> dict | None:
        """Index an object whose bytes are in hand (just written, or found
        already there with these bytes)."""
        n = footer_length(data)
        if n is None or not self.indexer.wants(key, n):
            return None
        if etag is None:
            head = self.inner.head(key)
            etag = _unquote(head.get('etag')) if isinstance(head, dict) else None
        return self.indexer.index(key, data, etag=etag or _md5(data), size=len(data))

    def index_stored(self, key: str, tail_bytes: int = 64 * 1024) -> dict | None:
        """Index an object already in storage, reading only its footer (a
        `head`, then a tail range, then the rest of the footer if the tail
        was short). For backfills, and registering shards found on storage."""
        head = self.inner.head(key)
        if head is None:
            return None
        size = head['size']
        start = max(0, size - tail_bytes)
        tail = self.inner.get_range(key, start, size)
        n = footer_length(tail)
        if n is None or not self.indexer.wants(key, n):
            return None
        if n + 8 > len(tail):
            tail = self.inner.get_range(key, size - n - 8, start) + tail
        # A storage whose `head` has no etag is local (`FsStorage`): hash it.
        etag = _unquote(head.get('etag')) or _md5(self.inner.get(key))
        return self.indexer.index(key, tail, etag=etag, size=size)


def index_keys(storage: IndexingStorage, keys: Iterable[str]) -> list[str]:
    """Backfill: `index_stored` each key; returns those indexed."""
    return [k for k in keys if storage.index_stored(k) is not None]
