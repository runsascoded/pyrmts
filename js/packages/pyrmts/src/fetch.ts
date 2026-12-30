// Parquet decode over Storage. Bridges pyrmts' Storage interface to
// hyparquet's AsyncBuffer.
//
// When `opts.binCol + opts.range` are supplied, row groups are pruned via
// their column statistics: only RGs whose binCol min/max overlaps the
// requested range are read. The Range header on `Storage.getRange` means
// the worker fetches only the relevant byte ranges; smaller payload +
// smaller decode cost.

import { parquetMetadataAsync, parquetReadObjects, type AsyncBuffer, type FileMetaData } from 'hyparquet'
import type { IndexedFile, RowGroupIndex, RowGroupIndexPhase } from './row-group-index.js'
import { EtagConflict, FooterTooLarge, type ColumnFilter, type FetchOptionsBase, type FetchSegment, type Row, type Storage, type StorageBackend } from './types.js'

// Parquet-backend-specific options. Extends the shared `FetchOptionsBase`
// (binCol / range / filters / tolerate404) with parquet-only knobs.
export interface FetchOptions extends FetchOptionsBase {
  // Initial bytes-from-EOF fetched to read parquet metadata. Hyparquet's
  // default is 512KB, which over-fetches small shards. 64KB is enough to
  // catch the footer of typical shards in one round trip; hyparquet falls
  // back to a second fetch if the metadata is bigger.
  initialFetchSize?: number
  // Optional byte-range trace. If supplied, every `slice(start, end)` call
  // on the underlying parquet file appends a `FetchTrace` entry. Used by
  // worker `?debug=1` paths to surface the actual request pattern (count,
  // sizes, gaps) so callers can spot RG-prune misses, over-fetched
  // columns, footer-read churn, etc.
  trace?: FetchTrace[]
  // Decoded-footer cache. Without it every call pays a `head` round trip, a
  // footer range fetch and a full metadata decode (O(#RGs × #cols) Thrift)
  // per shard. On a hit the `head` is skipped too: data ranges are read with
  // `If-Match: <cached etag>`, so a rewritten shard surfaces as an
  // `EtagConflict`, the entry is dropped and the call falls back to the cold
  // path. A module-level `new Map()` in a Worker is a per-isolate cache that
  // survives across requests on a warm isolate; wrap the Cache API / KV / D1
  // behind the same two methods for a cross-isolate one.
  metadataCache?: MetadataCache
  // Per-row-group footer index outside the shards (`D1RowGroupIndex` in
  // `pyrmts-cfw`), consulted after `metadataCache` misses. A hit skips the
  // `head`, the footer read and its decode, and reads only the row groups the
  // index says could match, each range with `If-Match` on the indexed etag.
  // A miss, or any failure on the index path, takes the footer path, which
  // then refills the index (through `waitUntil` when given). See
  // ../../../../specs/done/d1-row-group-index.md.
  rowGroupIndex?: RowGroupIndex
  // Refuse to parse a footer longer than this many bytes (the parquet footer
  // length field: the Thrift metadata, without the 8-byte trailer): throw
  // `FooterTooLarge` instead, and report it to `rowGroupIndex.onError` as
  // `'footer-too-large'`. Applies wherever a read would parse a footer, i.e.
  // a key that missed the index (or whose index read failed) and
  // `metadataCache`. The check uses the tail the footer read starts with
  // (`initialFetchSize`), so it costs no extra round trip, and a refused
  // footer is never decoded. Footers within the cap parse as before.
  // Large footers are meant to be indexed when shards are written (keep the
  // writer's `indexMinFooterBytes` ≤ this). `fillFromStorage` ignores it.
  maxFooterBytes?: number
}

/** A cached decoded footer plus what validates it. */
export interface CachedMetadata {
  etag: string
  size: number
  metadata: FileMetaData
}

/** Map-like store for decoded parquet footers, keyed by storage key
 * (`Map<string, CachedMetadata>` satisfies it). */
export interface MetadataCache {
  get(key: string): CachedMetadata | undefined
  set(key: string, entry: CachedMetadata): void
  delete?(key: string): void
}

/** One observed `slice(start, end)` against a parquet file. */
export interface FetchTrace {
  /** Storage key (parquet path) the slice was against. */
  key: string
  /** Inclusive lower byte offset. */
  start: number
  /** Exclusive upper byte offset. */
  end: number
  /** `end - start`. Length in bytes of the range that came back. */
  length: number
  /** Wall-clock milliseconds for the slice (storage call). */
  ms: number
  /** Bucketed phase the slice happened in: `metadata` (footer / metadata
   *  read) or `data` (column-chunk reads after planning). Heuristic — the
   *  first 1-2 slices per file are the footer; subsequent slices are
   *  column chunks. */
  phase: 'metadata' | 'data'
}

const DEFAULT_INITIAL_FETCH_SIZE = 64 * 1024

// Read rows from a single parquet shard, optionally pruning row groups by
// the bin column's statistics.
//
// hyparquet decodes INT64 columns as JS BigInt; this wrapper normalizes to
// Number transparently. ms timestamps + typical counts fit safely below
// `Number.MAX_SAFE_INTEGER` (≈ 9e15); callers with larger ints need to
// access hyparquet output directly.
export async function fetchShardData(
  storage: Storage,
  key: string,
  opts?: FetchOptions,
): Promise<Row[]> {
  const hits = await lookupIndex([key], opts)
  return fetchShard(storage, key, opts, hits.get(key))
}

// `rowGroupIndex` hits among `keys`, skipping keys `metadataCache` already
// holds. A failed lookup is reported and treated as all-miss.
async function lookupIndex(keys: readonly string[], opts: FetchOptions | undefined): Promise<Map<string, IndexedFile>> {
  const index = opts?.rowGroupIndex
  const cache = opts?.metadataCache
  const wanted = cache === undefined ? keys : keys.filter(k => cache.get(k) === undefined)
  if (index === undefined || wanted.length === 0) return new Map()
  try {
    return await index.lookup(wanted, opts ?? {})
  } catch (e) {
    reportIndexError(index, e, 'lookup', wanted)
    return new Map()
  }
}

function reportIndexError(index: RowGroupIndex, e: unknown, phase: RowGroupIndexPhase, keys: readonly string[]): void {
  index.onError?.(e, phase, keys)
}

// Run an index write beside the read: handed to `waitUntil` when given,
// otherwise awaited by the caller (`settle`) once the rows are read. Never
// throws; failures go to the index's `onError`.
function indexWrite(
  index: RowGroupIndex,
  phase: 'fill' | 'drop',
  keys: string[],
  run: () => Promise<void>,
  opts: FetchOptions | undefined,
): Promise<void> | undefined {
  const p = run().catch(e => reportIndexError(index, e, phase, keys))
  if (opts?.waitUntil !== undefined) {
    opts.waitUntil(p)
    return undefined
  }
  return p
}

async function fetchShard(
  storage: Storage,
  key: string,
  opts: FetchOptions | undefined,
  hit: IndexedFile | undefined,
): Promise<Row[]> {
  const cache = opts?.metadataCache
  const cached = cache?.get(key)
  if (cached !== undefined) {
    // Warm path: no `head`, no footer; every data range carries If-Match.
    try {
      return await readShard(storage, key, cached.size, cached.metadata, opts, cached.etag)
    } catch (e) {
      if (!(e instanceof EtagConflict)) throw e
      cache?.delete?.(key)
    }
  }
  if (hit !== undefined) {
    // Index path: a footer holding only the candidate row groups, read with
    // If-Match on the indexed etag. Any failure (a rewritten shard, a row the
    // reader can't decode) falls through to the footer path, which refills.
    try {
      return await readShard(storage, key, hit.size, hit.metadata, opts, hit.etag)
    } catch (e) {
      reportIndexError(opts!.rowGroupIndex!, e, 'read', [key])
    }
  }
  // Cold path: `head`, then footer and data ranges, each with `If-Match` on
  // the head's etag (when the storage returns one). A shard rewritten between
  // the `head` and a range read (e.g. a tip shard its writer replaces every
  // minute) conflicts instead of yielding a torn read (a footer at the old
  // size's offset, or ranges from two versions), and is re-read from a fresh
  // `head`. A `trace` keeps the failed attempts' entries.
  for (let attempt = 1; ; attempt++) {
    const head = await storage.head(key)
    if (head === null) {
      const index = opts?.rowGroupIndex
      if (index !== undefined && hit !== undefined) {
        await indexWrite(index, 'drop', [key], () => index.drop([key]), opts)
      }
      if (opts?.tolerate404) return []
      throw new Error(`fetchShardData: object not found: ${key}`)
    }
    try {
      return await coldRead(storage, key, head, opts)
    } catch (e) {
      if (!(e instanceof EtagConflict) || attempt >= COLD_READ_ATTEMPTS) throw e
    }
  }
}

// Cold reads of a shard that keeps changing underneath give up after this
// many attempts, rethrowing the last `EtagConflict`.
const COLD_READ_ATTEMPTS = 3

async function coldRead(
  storage: Storage,
  key: string,
  head: { size: number; etag?: string },
  opts: FetchOptions | undefined,
): Promise<Row[]> {
  // Phase tag flips from `metadata` → `data` after metadata is read. The
  // trace wrapper consults this mutable cell on each slice so the same
  // AsyncBuffer instance can emit correctly-tagged entries across phases.
  const phaseRef: { current: 'metadata' | 'data' } = { current: 'metadata' }
  const file = opts?.trace !== undefined
    ? asyncBufferFromStorageTraced(storage, key, head.size, opts.trace, phaseRef, head.etag)
    : asyncBufferFromStorage(storage, key, head.size, head.etag)
  const initialFetchSize = opts?.initialFetchSize ?? DEFAULT_INITIAL_FETCH_SIZE
  const metadata = await parquetMetadataAsync(
    opts?.maxFooterBytes === undefined ? file : await capFooter(file, key, initialFetchSize, opts.maxFooterBytes, opts.rowGroupIndex),
    { initialFetchSize },
  )
  const cache = opts?.metadataCache
  if (cache !== undefined && head.etag !== undefined) {
    cache.set(key, { etag: head.etag, size: head.size, metadata })
  }
  const index = opts?.rowGroupIndex
  const etag = head.etag
  const filling = index !== undefined && etag !== undefined
    ? indexWrite(index, 'fill', [key], () => index.fill(key, { etag, size: head.size, metadata }), opts)
    : undefined
  phaseRef.current = 'data'
  const rows = await readRows(file, metadata, opts)
  await filling
  return rows
}

// Read the tail `parquetMetadataAsync` would read first, and throw
// `FooterTooLarge` if the footer length in its last 8 bytes is over `max`.
// Otherwise return `file` with that tail prefetched, so the metadata read
// doesn't fetch it again. A tail that isn't a parquet trailer is left to
// `parquetMetadataAsync` to reject.
async function capFooter(
  file: AsyncBuffer,
  key: string,
  initialFetchSize: number,
  max: number,
  index: RowGroupIndex | undefined,
): Promise<AsyncBuffer> {
  const size = file.byteLength
  const start = Math.max(0, size - initialFetchSize)
  const tail = await file.slice(start, size)
  if (tail.byteLength >= 8) {
    const view = new DataView(tail)
    const footerBytes = view.getUint32(tail.byteLength - 8, true)
    if (view.getUint32(tail.byteLength - 4, true) === PAR1 && footerBytes > max) {
      const e = new FooterTooLarge(key, footerBytes, max)
      if (index !== undefined) reportIndexError(index, e, 'footer-too-large', [key])
      throw e
    }
  }
  return {
    byteLength: size,
    slice: (s, e = size) => s >= start && e <= size ? tail.slice(s - start, e - start) : file.slice(s, e),
  }
}

// "PAR1", little-endian.
const PAR1 = 0x31524150

// Read a shard whose footer is already decoded: data ranges only, each with
// `If-Match: etag` so a rewrite since the footer was cached fails loudly.
async function readShard(
  storage: Storage,
  key: string,
  size: number,
  metadata: FileMetaData,
  opts: FetchOptions | undefined,
  etag: string,
): Promise<Row[]> {
  const phaseRef: { current: 'metadata' | 'data' } = { current: 'data' }
  const file = opts?.trace !== undefined
    ? asyncBufferFromStorageTraced(storage, key, size, opts.trace, phaseRef, etag)
    : asyncBufferFromStorage(storage, key, size, etag)
  return readRows(file, metadata, opts)
}

async function readRows(file: AsyncBuffer, metadata: FileMetaData, opts: FetchOptions | undefined): Promise<Row[]> {
  if (metadata.row_groups.length === 0) return []
  const hasBinPrune = opts?.binCol !== undefined && opts.range !== undefined
  const hasFilters = opts?.filters !== undefined && opts.filters.length > 0
  if (!hasBinPrune && !hasFilters) {
    // No prune → read everything.
    const rows = await parquetReadObjects({ file, metadata })
    return rows.map(normalizeRow)
  }

  const runs = selectRowGroupRuns(metadata, opts!)
  if (runs.length === 0) return []

  // Read each contiguous run of matching RGs in one parquetReadObjects call.
  const perRun = await Promise.all(
    runs.map(({ rowStart, rowEnd }) =>
      parquetReadObjects({ file, metadata, rowStart, rowEnd }),
    ),
  )
  return perRun.flat().map(normalizeRow)
}

// Build a `StorageBackend` that fetches parquet shards over a byte-level
// `Storage`. Keys are interpreted as shard file paths; the planner provides
// them in `segment.keys`. `keyTemplate` is accepted for future API symmetry
// (D1Backend uses it for the table name) but currently unused by this
// backend — the planner has already substituted templates into keys.
//
// `defaults` are merged under each call's options (a call's own fields win):
// the place for a deployment's `rowGroupIndex` / `metadataCache`, which
// `serveQuery`'s per-request options don't carry. With a `rowGroupIndex`, a
// segment makes one `lookup` for all its keys.
export function parquetBackend(
  storage: Storage,
  _keyTemplate?: string,
  defaults?: FetchOptions,
): StorageBackend<FetchOptions> {
  return {
    name: 'parquet',
    async fetchSegment(segment: FetchSegment, callOpts?: FetchOptions): Promise<Row[]> {
      const opts = defaults === undefined ? callOpts : { ...defaults, ...callOpts }
      const hits = await lookupIndex(segment.keys, opts)
      const perShard = await Promise.all(
        segment.keys.map(k => fetchShard(storage, k, opts, hits.get(k))),
      )
      return perShard.flat()
    },
  }
}

// Fill `index` for `key` from storage (a `head`, a footer read, `fill`): for
// backfills, and writers that don't hold the footer. Returns false, and drops
// the key's entry, when the object is gone.
export async function fillFromStorage(
  index: RowGroupIndex,
  storage: Storage,
  key: string,
  opts?: Pick<FetchOptions, 'initialFetchSize'>,
): Promise<boolean> {
  const head = await storage.head(key)
  if (head === null) {
    await index.drop([key])
    return false
  }
  if (head.etag === undefined) throw new Error(`fillFromStorage: storage returned no etag for ${key}`)
  const file = asyncBufferFromStorage(storage, key, head.size, head.etag)
  const metadata = await parquetMetadataAsync(file, { initialFetchSize: opts?.initialFetchSize ?? DEFAULT_INITIAL_FETCH_SIZE })
  await index.fill(key, { etag: head.etag, size: head.size, metadata })
  return true
}

// One RG predicate: given a row group's stats for `colIdx`, decide whether
// that RG could contain a matching row. Returns true if the RG *must* be
// read (either the predicate provably overlaps, or stats are missing /
// undecodable). Predicates AND together.
interface RgPredicate {
  colIdx: number
  check(rawMin: unknown, rawMax: unknown): boolean
}

// Walk the file's row groups, pick those whose stats AND-satisfy every
// predicate built from `opts`, and coalesce adjacent picked RGs into runs
// of (rowStart, rowEnd). Returns zero or more runs.
function selectRowGroupRuns(
  metadata: FileMetaData,
  opts: FetchOptions,
): { rowStart: number; rowEnd: number }[] {
  const predicates: RgPredicate[] = []
  if (opts.binCol !== undefined && opts.range !== undefined) {
    const p = makeBinRangePredicate(metadata, opts.binCol, opts.range)
    // Column missing → can't prune by binCol; just skip this predicate
    // (the per-row range filter in stitch still drops out-of-range rows).
    if (p) predicates.push(p)
  }
  for (const filter of opts.filters ?? []) {
    const p = makeFilterPredicate(metadata, filter)
    if (p) predicates.push(p)
  }

  const runs: { rowStart: number; rowEnd: number }[] = []
  let rowCursor = 0
  let currentRun: { rowStart: number; rowEnd: number } | null = null

  for (const rg of metadata.row_groups) {
    const numRows = Number(rg.num_rows)
    const rgStart = rowCursor
    const rgEnd = rowCursor + numRows
    rowCursor = rgEnd

    const pass = predicates.every(p => {
      const stats = rg.columns[p.colIdx]?.meta_data?.statistics
      return p.check(stats?.min_value, stats?.max_value)
    })

    if (!pass) {
      if (currentRun) {
        runs.push(currentRun)
        currentRun = null
      }
      continue
    }
    if (currentRun === null) {
      currentRun = { rowStart: rgStart, rowEnd: rgEnd }
    } else {
      currentRun.rowEnd = rgEnd
    }
  }
  if (currentRun) runs.push(currentRun)
  return runs
}

function makeBinRangePredicate(
  metadata: FileMetaData,
  binCol: string,
  range: { from: Date; to: Date },
): RgPredicate | null {
  const colIdx = findColumnIndex(metadata, binCol)
  if (colIdx === -1) return null
  const fromMs = range.from.getTime()
  const toMs = range.to.getTime()
  return {
    colIdx,
    check(rawMin, rawMax) {
      const min = decodeStatValue(rawMin)
      const max = decodeStatValue(rawMax)
      if (min === null || max === null) return true   // stats missing → must read
      return !(max < fromMs || min >= toMs)
    },
  }
}

function makeFilterPredicate(
  metadata: FileMetaData,
  filter: ColumnFilter,
): RgPredicate | null {
  const colIdx = findColumnIndex(metadata, filter.col)
  if (colIdx === -1) return null
  if ('range' in filter) {
    const { min: rMin, max: rMax } = filter.range
    return {
      colIdx,
      check(rawMin, rawMax) {
        const min = decodeStatValue(rawMin)
        const max = decodeStatValue(rawMax)
        if (min === null || max === null) return true
        return !(rMax < min || rMin > max)
      },
    }
  }
  // values: set membership. String values compared lex; numeric compared
  // numerically. Mixed-type stats (e.g. string values vs numeric stats)
  // fall back to "must read".
  const values = filter.values
  return {
    colIdx,
    check(rawMin, rawMax) {
      if (rawMin === undefined || rawMin === null) return true
      if (rawMax === undefined || rawMax === null) return true
      const min = decodeArbitraryStatValue(rawMin)
      const max = decodeArbitraryStatValue(rawMax)
      if (min === null || max === null) return true
      return (values as readonly (string | number)[]).some(v => {
        if (typeof v !== typeof min || typeof v !== typeof max) return true
        return v >= min && v <= max
      })
    },
  }
}

function findColumnIndex(metadata: FileMetaData, name: string): number {
  const firstRg = metadata.row_groups[0]
  if (!firstRg) return -1
  return firstRg.columns.findIndex(c => {
    const path = c.meta_data?.path_in_schema
    return path?.length === 1 && path[0] === name
  })
}

// Decode an int64-ms timestamp stat value. hyparquet exposes parquet's
// min_value/max_value as the decoded JS value: BigInt for INT64,
// number/Date for newer logical types. Normalize to a JS number for
// comparison with Date.getTime(). Returns null if absent/undecodable.
function decodeStatValue(v: unknown): number | null {
  if (v === undefined || v === null) return null
  if (typeof v === 'bigint') return Number(v)
  if (typeof v === 'number') return v
  if (v instanceof Date) return v.getTime()
  if (typeof v === 'string') {
    const t = new Date(v)
    return Number.isNaN(t.getTime()) ? null : t.getTime()
  }
  return null
}

// Decode a non-timestamp stat value (string column → string; numeric column
// → number). Used by arbitrary-column filters where the type is unknown.
// Distinct from `decodeStatValue` (which tries to parse strings as dates).
function decodeArbitraryStatValue(v: unknown): string | number | null {
  if (v === undefined || v === null) return null
  if (typeof v === 'string') return v
  if (typeof v === 'number') return v
  if (typeof v === 'bigint') return Number(v)
  return null
}

function normalizeRow(row: Record<string, unknown>): Row {
  const out: Row = {}
  for (const k in row) {
    const v = row[k]
    out[k] = typeof v === 'bigint' ? Number(v) : v
  }
  return out
}

function asyncBufferFromStorageTraced(
  storage: Storage,
  key: string,
  byteLength: number,
  trace: FetchTrace[],
  phaseRef: { current: 'metadata' | 'data' },
  ifMatch?: string,
): AsyncBuffer {
  const rangeOpts = ifMatch !== undefined ? { ifMatch } : undefined
  return {
    byteLength,
    async slice(start: number, end?: number): Promise<ArrayBuffer> {
      const effectiveEnd = end ?? byteLength
      const t0 = performance.now()
      const bytes = await storage.getRange(key, start, effectiveEnd, rangeOpts)
      const ms = performance.now() - t0
      trace.push({
        key,
        start,
        end: effectiveEnd,
        length: effectiveEnd - start,
        ms: Math.round(ms * 100) / 100,
        phase: phaseRef.current,
      })
      return bytes.buffer.slice(
        bytes.byteOffset,
        bytes.byteOffset + bytes.byteLength,
      ) as ArrayBuffer
    },
  }
}

function asyncBufferFromStorage(
  storage: Storage,
  key: string,
  byteLength: number,
  ifMatch?: string,
): AsyncBuffer {
  const rangeOpts = ifMatch !== undefined ? { ifMatch } : undefined
  return {
    byteLength,
    async slice(start: number, end?: number): Promise<ArrayBuffer> {
      const effectiveEnd = end ?? byteLength
      const bytes = await storage.getRange(key, start, effectiveEnd, rangeOpts)
      return bytes.buffer.slice(
        bytes.byteOffset,
        bytes.byteOffset + bytes.byteLength,
      ) as ArrayBuffer
    },
  }
}
