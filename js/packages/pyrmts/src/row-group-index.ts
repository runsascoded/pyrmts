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
// one compact chunk tuple per leaf column — what hyparquet's reader uses
// (`getColumnRange`, `codec`) — with names and types taken from the schema,
// stored once per fingerprint.

import type { FileMetaData, SchemaElement } from 'hyparquet'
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

export type RowGroupIndexPhase = 'lookup' | 'read' | 'fill' | 'drop'

/** `[codec, data_page_offset, total_compressed_size, dictionary_page_offset | null]`. */
export type CompactChunk = [string, number, number, number | null]

/** A stat bound the index keeps: numbers (int64 as Number, like the reader's
 * own stat decoding) and strings. Other stat types aren't indexed, so their
 * row groups always pass. */
export type StatValue = number | string

export interface IndexedRowGroup {
  rg: number
  rowStart: number
  numRows: number
  stats: Record<string, [StatValue, StatValue]>
  chunks: CompactChunk[]
}

/** A footer reduced to what the index stores. */
export interface IndexEntry {
  /** JSON of the footer's `SchemaElement[]` (bigints as numbers). */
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
  return null
}

const toNumber = (v: bigint | number): number => typeof v === 'bigint' ? Number(v) : v

export const schemaJson = (schema: SchemaElement[]): string =>
  JSON.stringify(schema, (_k, v: unknown) => typeof v === 'bigint' ? Number(v) : v)

/** Reduce a footer to its index entry: every row group's row span, compact
 * chunks and stats (for `statsCols`, default every column). Null when the
 * footer can't be indexed: a nested schema, or a row group whose columns
 * don't line up with the schema's leaves. */
export function indexEntry(metadata: FileMetaData, statsCols?: readonly string[]): IndexEntry | null {
  const leaves = flatLeaves(metadata.schema)
  if (leaves === null) return null
  const wanted = statsCols === undefined ? null : new Set(statsCols)
  const rowGroups: IndexedRowGroup[] = []
  let rowStart = 0
  for (const [rg, group] of metadata.row_groups.entries()) {
    if (group.columns.length !== leaves.length) return null
    const chunks: CompactChunk[] = []
    const stats: Record<string, [StatValue, StatValue]> = {}
    for (const [i, col] of group.columns.entries()) {
      const md = col.meta_data
      const leaf = leaves[i]!
      if (md === undefined || md.path_in_schema.length !== 1 || md.path_in_schema[0] !== leaf.name || md.type !== leaf.type) return null
      chunks.push([
        md.codec,
        toNumber(md.data_page_offset),
        toNumber(md.total_compressed_size),
        md.dictionary_page_offset === undefined ? null : toNumber(md.dictionary_page_offset),
      ])
      if (wanted !== null && !wanted.has(leaf.name)) continue
      const min = statValue(md.statistics?.min_value)
      const max = statValue(md.statistics?.max_value)
      if (min !== null && max !== null) stats[leaf.name] = [min, max]
    }
    const numRows = toNumber(group.num_rows)
    rowGroups.push({ rg, rowStart, numRows, stats, chunks })
    rowStart += numRows
  }
  return { schemaJson: schemaJson(metadata.schema), rowGroups }
}

/** A `FileMetaData` over `rowGroups` (some of a shard's, in order), enough
 * for hyparquet to read them and for `fetchShardData` to prune them. Offsets
 * and sizes are numbers throughout (hyparquet adds them, so they must not mix
 * with bigints). Throws when a row group doesn't match the schema. */
export function syntheticMetadata(schema: SchemaElement[], rowGroups: IndexedRowGroup[]): FileMetaData {
  const leaves = flatLeaves(schema)
  if (leaves === null) throw new Error('syntheticMetadata: schema is not flat')
  const row_groups = rowGroups.map(g => {
    if (g.chunks.length !== leaves.length) {
      throw new Error(`syntheticMetadata: row group ${g.rg} has ${g.chunks.length} chunks, schema has ${leaves.length} columns`)
    }
    let bytes = 0
    const columns = leaves.map((leaf, i) => {
      const [codec, dataPageOffset, compressedSize, dictionaryPageOffset] = g.chunks[i]!
      bytes += compressedSize
      const stats = g.stats[leaf.name]
      return {
        file_offset: dictionaryPageOffset ?? dataPageOffset,
        meta_data: {
          type: leaf.type,
          encodings: [],
          path_in_schema: [leaf.name],
          codec,
          num_values: g.numRows,
          total_uncompressed_size: compressedSize,
          total_compressed_size: compressedSize,
          data_page_offset: dataPageOffset,
          ...(dictionaryPageOffset !== null ? { dictionary_page_offset: dictionaryPageOffset } : {}),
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
        const schema = JSON.parse(e.entry.schemaJson) as SchemaElement[]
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
