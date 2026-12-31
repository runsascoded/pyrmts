// Row-group index: a per-row-group copy of each shard's footer, kept outside
// the shard (D1 in `pyrmts-cfw`'s `D1RowGroupIndex`), so a read can skip the
// `head`, the footer range read and the footer decode. See
// ../../../../specs/done/d1-row-group-index.md.
//
// A hit is a synthetic `FileMetaData` holding only the candidate row groups,
// with their stats, so `fetchShardData`'s usual row-group pruning applies to
// it unchanged; data ranges are read with `If-Match` on the etag recorded at
// fill time. The index is never authoritative: any error on its path falls
// back to the footer path, which refills it.
//
// Only flat schemas are indexed (pyrmts shards are flat). Each row group keeps
// its column chunks' byte ranges, which with the leaves' names, types and
// codecs (stored once per fingerprint) is all hyparquet's reader uses: it
// reads a chunk from its first page (`getColumnRange`) and tells dictionary
// pages from data pages by their headers.

import type { CompressionCodec, FileMetaData, SchemaElement } from 'hyparquet'
import type { ColumnFilter } from './types.js'

/** The predicates a read prunes row groups by (`FetchOptionsBase`'s). */
export interface RowGroupQuery {
  binCol?: string
  range?: { from: Date; to: Date }
  filters?: ColumnFilter[]
}

/** A shard as the index knows it: the etag and size its footer was read at,
 * and a footer. From `lookup`, a synthetic footer holding only the candidate
 * row groups; to `fill`, the real one. */
export interface IndexedFile {
  etag: string
  size: number
  metadata: FileMetaData
}

export interface RowGroupIndex {
  /** Hits among `keys`; a key absent from the result is a miss. A hit's
   * row groups must include every row group `query` could select (they may
   * include more; the reader prunes again). */
  lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>>
  /** Record `key`'s footer (replacing any earlier one). May decline (a nested
   * schema, or the implementation's own fill policy). */
  fill(key: string, file: IndexedFile): Promise<void>
  drop(keys: readonly string[]): Promise<void>
  /** Called when the index path fails and the read falls back to the footer
   * path (`lookup` or `read`), or a `fill` / `drop` fails; the read itself
   * still succeeds. Default: errors are dropped. */
  onError?(e: unknown, phase: RowGroupIndexPhase, keys: readonly string[]): void
}

/** Where an index event happened: `lookup`, `read` (an index hit's data
 * read), `fill` and `drop` are failures the read survived;
 * `footer-too-large` is a read refused because the key wasn't indexed and
 * its footer is over `maxFooterBytes` (the read throws `FooterTooLarge`). */
export type RowGroupIndexPhase = 'lookup' | 'read' | 'fill' | 'drop' | 'footer-too-large'

/** A row group's column chunks as byte ranges, in leaf order. A chunk starts
 * at its dictionary page when it has one, else at its first data page, and
 * spans `total_compressed_size`. Stored as `[start, len0, len1, …]` when each
 * chunk starts where the previous one ends (how writers lay out a row group),
 * else as `[[start, len], …]`. */
export type CompactChunks = number[] | [number, number][]

/** A stat bound the index keeps: numbers (int64 as Number, and timestamps and
 * dates, which hyparquet decodes to `Date`, as epoch ms, like the reader's own
 * stat decoding) and strings. Other stat types aren't indexed, so their row
 * groups always pass. */
export type StatValue = number | string

export interface IndexedRowGroup {
  rg: number
  rowStart: number
  numRows: number
  stats: Record<string, [StatValue, StatValue]>
  chunks: CompactChunks
}

/** What a shard's row groups share, stored once per fingerprint: the footer's
 * schema and each leaf column's codec. */
export interface IndexSchema {
  schema: SchemaElement[]
  codecs: CompressionCodec[]
}

/** A footer reduced to what the index stores. */
export interface IndexEntry {
  /** `schemaJson` of the shard's `IndexSchema`. */
  schemaJson: string
  rowGroups: IndexedRowGroup[]
}

interface Leaf {
  name: string
  type: SchemaElement['type']
}

function flatLeaves(schema: SchemaElement[]): Leaf[] | null {
  const [root, ...leaves] = schema
  if (root === undefined || leaves.length === 0 || root.num_children !== leaves.length) return null
  if (leaves.some(l => l.num_children !== undefined && l.num_children > 0)) return null
  return leaves.map(l => ({ name: l.name, type: l.type }))
}

function statValue(v: unknown): StatValue | null {
  if (typeof v === 'number') return Number.isFinite(v) ? v : null
  if (typeof v === 'bigint') return Number(v)
  if (typeof v === 'string') return v
  if (v instanceof Date) return Number.isFinite(v.getTime()) ? v.getTime() : null
  return null
}

const toNumber = (v: bigint | number): number => typeof v === 'bigint' ? Number(v) : v

/** JSON of an `IndexSchema` (bigints as numbers): the text stored and
 * fingerprinted once per distinct schema. */
export const schemaJson = (s: IndexSchema): string =>
  JSON.stringify(s, (_k, v: unknown) => typeof v === 'bigint' ? Number(v) : v)

/** `[start, len]` ranges → `CompactChunks`. */
export function compactChunks(ranges: [number, number][]): CompactChunks {
  for (let i = 1; i < ranges.length; i++) {
    const [start, len] = ranges[i - 1]!
    if (ranges[i]![0] !== start + len) return ranges
  }
  return ranges.length === 0 ? [] : [ranges[0]![0], ...ranges.map(([, len]) => len)]
}

/** `CompactChunks` → `[start, len]` ranges. */
export function chunkRanges(chunks: CompactChunks): [number, number][] {
  const [first, ...rest] = chunks
  if (first === undefined || Array.isArray(first)) return chunks as [number, number][]
  let at = first
  return (rest as number[]).map(len => {
    const range: [number, number] = [at, len]
    at += len
    return range
  })
}

/** Reduce a footer to its index entry: every row group's row span, chunk
 * ranges and stats (for `statsCols`, default every column). Null when the
 * footer can't be indexed: a nested schema, a row group whose columns don't
 * line up with the schema's leaves, or a column whose codec varies between
 * row groups. */
export function indexEntry(metadata: FileMetaData, statsCols?: readonly string[]): IndexEntry | null {
  const leaves = flatLeaves(metadata.schema)
  if (leaves === null) return null
  const wanted = statsCols === undefined ? null : new Set(statsCols)
  const codecs: CompressionCodec[] = []
  const rowGroups: IndexedRowGroup[] = []
  let rowStart = 0
  for (const [rg, group] of metadata.row_groups.entries()) {
    if (group.columns.length !== leaves.length) return null
    const ranges: [number, number][] = []
    const stats: Record<string, [StatValue, StatValue]> = {}
    for (const [i, col] of group.columns.entries()) {
      const md = col.meta_data
      const leaf = leaves[i]!
      if (md === undefined || md.path_in_schema.length !== 1 || md.path_in_schema[0] !== leaf.name || md.type !== leaf.type) return null
      if (rg === 0) codecs.push(md.codec)
      else if (md.codec !== codecs[i]) return null
      ranges.push([toNumber(md.dictionary_page_offset || md.data_page_offset), toNumber(md.total_compressed_size)])
      if (wanted !== null && !wanted.has(leaf.name)) continue
      const min = statValue(md.statistics?.min_value)
      const max = statValue(md.statistics?.max_value)
      if (min !== null && max !== null) stats[leaf.name] = [min, max]
    }
    const numRows = toNumber(group.num_rows)
    rowGroups.push({ rg, rowStart, numRows, stats, chunks: compactChunks(ranges) })
    rowStart += numRows
  }
  return { schemaJson: schemaJson({ schema: metadata.schema, codecs }), rowGroups }
}

/** A fill, precomputed: what `D1RowGroupIndex` writes for one shard, as a
 * payload a writer can build where the footer is (pyrmts' Python writer builds
 * the identical payload, `pyrmts.row_group_index.row_group_fill`) and send to
 * `D1RowGroupIndex.put`, directly or through a proxy. */
export interface RowGroupFill {
  key: string
  /** The object's etag, as the reader's storage reports it (R2: unquoted). */
  etag: string
  size: number
  /** `schemaJson` of the shard's `IndexSchema`. */
  schema: string
  /** `fingerprint(schema)`. */
  fp: string
  /** Row groups in the shard. */
  nRgs: number
  /** Epoch ms. */
  filledAt: number
  /** The row groups, each `[rg, rowStart, numRows, stats, chunks]`, as JSON
   * arrays of them: one INSERT each, each within about `fillChunkBytes`
   * (or one row group, if that is longer). */
  rowGroups: string[]
  /** Fenced columns' fences (`fences`), each `[col, rg, min]`, chunked like
   * `rowGroups`. Absent when no column is fenced. */
  fences?: string[]
}

export interface RowGroupFillOptions {
  /** Columns whose min/max are kept (default: every column). */
  statsCols?: readonly string[]
  /** Clock (epoch ms) for `filledAt`. Default `Date.now`. */
  now?: () => number
  /** Max length of one `rowGroups` element (D1 caps a bound value at 2 MB).
   * Default `DEFAULT_FILL_CHUNK_BYTES`. Measured in UTF-16 code units (JS
   * string length); the stats are ASCII unless a value or column name isn't. */
  fillChunkBytes?: number
}

export const DEFAULT_FILL_CHUNK_BYTES = 512 * 1024

/** Shards with fewer row groups get no fences: scanning them costs about as
 * many D1 rows as seeking them. */
export const MIN_FENCE_RGS = 8

const utf8 = new TextEncoder()

// SQLite's order for a stat bound: numbers numerically, strings by UTF-8 bytes
// (BINARY collation), which isn't JS's UTF-16 order.
function compareStat(a: StatValue, b: StatValue): number {
  if (typeof a === 'number') return (a as number) - (b as number)
  const x = utf8.encode(a), y = utf8.encode(b as string)
  const n = Math.min(x.length, y.length)
  for (let i = 0; i < n; i++) if (x[i] !== y[i]) return x[i]! - y[i]!
  return x.length - y.length
}

/** The shard's fences: `[col, rg, min]` for each fenced column (in stats key
 * order) and row group. A column is fenced when there are at least
 * `MIN_FENCE_RGS` row groups, each has its stats, all strings or all numbers,
 * and `min₀ ≤ max₀ ≤ min₁ ≤ max₁ ≤ …` in SQLite's order. A lookup then finds
 * the row groups that can hold a value range by seeking the mins
 * (`specs/done/row-group-fences.md`). */
export function fences(rowGroups: readonly IndexedRowGroup[]): [string, number, StatValue][] {
  const out: [string, number, StatValue][] = []
  if (rowGroups.length < MIN_FENCE_RGS) return out
  for (const col of Object.keys(rowGroups[0]!.stats)) {
    const type = typeof rowGroups[0]!.stats[col]![0]
    let prev: StatValue | undefined
    const fenced = rowGroups.every(g => {
      const s = g.stats[col]
      if (s === undefined || typeof s[0] !== type || typeof s[1] !== type) return false
      const ok = (prev === undefined || compareStat(prev, s[0]) <= 0) && compareStat(s[0], s[1]) <= 0
      prev = s[1]
      return ok
    })
    if (fenced) for (const g of rowGroups) out.push([col, g.rg, g.stats[col]![0]])
  }
  return out
}

// JSON values joined into JSON arrays of at most about `limit` UTF-16 code
// units each (one value, if that is longer).
function jsonChunks(values: Iterable<unknown>, limit: number): string[] {
  const out: string[] = []
  let chunk: string[] = []
  let bytes = 0
  for (const v of values) {
    const json = JSON.stringify(v)
    if (bytes > 0 && bytes + json.length > limit) {
      out.push(`[${chunk.join(',')}]`)
      chunk = []
      bytes = 0
    }
    chunk.push(json)
    bytes += json.length + 1
  }
  if (chunk.length > 0) out.push(`[${chunk.join(',')}]`)
  return out
}

/** Footers at least this long are indexed when written (Python's
 * `RowGroupIndexer`), unless a config's `rowGroupIndex.indexMinFooterBytes`
 * says otherwise. A Worker parsing a footer builds an object graph ~10× its
 * size. */
export const DEFAULT_INDEX_MIN_FOOTER_BYTES = 1 << 20

/** The invariant between write and serve config: everything a reader
 * refuses unindexed (`maxFooterBytes`) was required to be indexed when
 * written (`indexMinFooterBytes`). Python's `check_footer_thresholds`. */
export function checkFooterThresholds(indexMinFooterBytes: number, maxFooterBytes: number | undefined): void {
  if (maxFooterBytes !== undefined && indexMinFooterBytes > maxFooterBytes) {
    throw new Error(
      `indexMinFooterBytes (${indexMinFooterBytes}) > maxFooterBytes (${maxFooterBytes}): ` +
      `footers between them would be neither indexed when written nor parsed when read`,
    )
  }
}

/** Reduce `file`'s footer to the fill for `key` (null when it can't be
 * indexed; see `indexEntry`). */
export async function rowGroupFill(key: string, file: IndexedFile, opts: RowGroupFillOptions = {}): Promise<RowGroupFill | null> {
  const entry = indexEntry(file.metadata, opts.statsCols)
  if (entry === null) return null
  const limit = opts.fillChunkBytes ?? DEFAULT_FILL_CHUNK_BYTES
  const fill: RowGroupFill = {
    key,
    etag: file.etag,
    size: file.size,
    schema: entry.schemaJson,
    fp: await fingerprint(entry.schemaJson),
    nRgs: entry.rowGroups.length,
    filledAt: (opts.now ?? Date.now)(),
    rowGroups: jsonChunks(entry.rowGroups.map(g => [g.rg, g.rowStart, g.numRows, g.stats, g.chunks]), limit),
  }
  const f = fences(entry.rowGroups)
  if (f.length > 0) fill.fences = jsonChunks(f, limit)
  return fill
}

/** A `FileMetaData` over `rowGroups` (some of a shard's, in order), enough
 * for hyparquet to read them and for `fetchShardData` to prune them. Each
 * chunk's `data_page_offset` is its start, dictionary page included (the
 * reader finds the dictionary page by its header). Offsets and sizes are
 * numbers throughout (hyparquet adds them, so they must not mix with
 * bigints). Throws when a row group doesn't match the schema. */
export function syntheticMetadata({ schema, codecs }: IndexSchema, rowGroups: IndexedRowGroup[]): FileMetaData {
  const leaves = flatLeaves(schema)
  if (leaves === null) throw new Error('syntheticMetadata: schema is not flat')
  if (codecs.length !== leaves.length) {
    throw new Error(`syntheticMetadata: ${codecs.length} codecs, schema has ${leaves.length} columns`)
  }
  const row_groups = rowGroups.map(g => {
    const ranges = chunkRanges(g.chunks)
    if (ranges.length !== leaves.length) {
      throw new Error(`syntheticMetadata: row group ${g.rg} has ${ranges.length} chunks, schema has ${leaves.length} columns`)
    }
    let bytes = 0
    const columns = leaves.map((leaf, i) => {
      const [start, compressedSize] = ranges[i]!
      bytes += compressedSize
      const stats = g.stats[leaf.name]
      return {
        file_offset: start,
        meta_data: {
          type: leaf.type,
          encodings: [],
          path_in_schema: [leaf.name],
          codec: codecs[i]!,
          num_values: g.numRows,
          total_uncompressed_size: compressedSize,
          total_compressed_size: compressedSize,
          data_page_offset: start,
          ...(stats !== undefined ? { statistics: { min_value: stats[0], max_value: stats[1] } } : {}),
        },
      }
    })
    return { columns, total_byte_size: bytes, num_rows: g.numRows }
  })
  return {
    version: 2,
    schema,
    num_rows: rowGroups.reduce((n, g) => n + g.numRows, 0),
    row_groups,
    metadata_length: 0,
  } as unknown as FileMetaData
}

/** First 16 hex chars of the SHA-256 of `text`. */
export async function fingerprint(text: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text))
  return [...new Uint8Array(digest)].slice(0, 8).map(b => b.toString(16).padStart(2, '0')).join('')
}

export interface MemRowGroupIndexOptions {
  /** Columns whose stats are kept (default: every column). */
  statsCols?: readonly string[]
  /** Fill policy (default: fill every indexable footer). */
  shouldFill?: (key: string, metadata: FileMetaData) => boolean
  onError?: RowGroupIndex['onError']
}

/** In-memory `RowGroupIndex`: the reference implementation (tests, and
 * callers without D1). It returns every indexed row group of a hit and
 * leaves the pruning to the reader. */
export function memRowGroupIndex(opts: MemRowGroupIndexOptions = {}): RowGroupIndex & {
  entries: Map<string, { etag: string; size: number; entry: IndexEntry }>
} {
  const entries = new Map<string, { etag: string; size: number; entry: IndexEntry }>()
  return {
    entries,
    ...(opts.onError !== undefined ? { onError: opts.onError } : {}),
    async lookup(keys) {
      const hits = new Map<string, IndexedFile>()
      for (const key of keys) {
        const e = entries.get(key)
        if (e === undefined) continue
        const schema = JSON.parse(e.entry.schemaJson) as IndexSchema
        hits.set(key, { etag: e.etag, size: e.size, metadata: syntheticMetadata(schema, e.entry.rowGroups) })
      }
      return hits
    },
    async fill(key, file) {
      if (opts.shouldFill !== undefined && !opts.shouldFill(key, file.metadata)) return
      const entry = indexEntry(file.metadata, opts.statsCols)
      if (entry === null) return
      entries.set(key, { etag: file.etag, size: file.size, entry })
    },
    async drop(keys) {
      for (const key of keys) entries.delete(key)
    },
  }
}
