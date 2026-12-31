import type { CompressionCodec, FileMetaData, SchemaElement } from 'hyparquet';
import type { ColumnFilter } from './types.js';
/** The predicates a read prunes row groups by (`FetchOptionsBase`'s). */
export interface RowGroupQuery {
    binCol?: string;
    range?: {
        from: Date;
        to: Date;
    };
    filters?: ColumnFilter[];
}
/** A shard as the index knows it: the etag and size its footer was read at,
 * and a footer. From `lookup`, a synthetic footer holding only the candidate
 * row groups; to `fill`, the real one. */
export interface IndexedFile {
    etag: string;
    size: number;
    metadata: FileMetaData;
}
export interface RowGroupIndex {
    /** Hits among `keys`; a key absent from the result is a miss. A hit's
     * row groups must include every row group `query` could select (they may
     * include more; the reader prunes again). */
    lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>>;
    /** Record `key`'s footer (replacing any earlier one). May decline (a nested
     * schema, or the implementation's own fill policy). */
    fill(key: string, file: IndexedFile): Promise<void>;
    drop(keys: readonly string[]): Promise<void>;
    /** Called when the index path fails and the read falls back to the footer
     * path (`lookup` or `read`), or a `fill` / `drop` fails; the read itself
     * still succeeds. Default: errors are dropped. */
    onError?(e: unknown, phase: RowGroupIndexPhase, keys: readonly string[]): void;
}
/** Where an index event happened: `lookup`, `read` (an index hit's data
 * read), `fill` and `drop` are failures the read survived;
 * `footer-too-large` is a read refused because the key wasn't indexed and
 * its footer is over `maxFooterBytes` (the read throws `FooterTooLarge`). */
export type RowGroupIndexPhase = 'lookup' | 'read' | 'fill' | 'drop' | 'footer-too-large';
/** A row group's column chunks as byte ranges, in leaf order. A chunk starts
 * at its dictionary page when it has one, else at its first data page, and
 * spans `total_compressed_size`. Stored as `[start, len0, len1, …]` when each
 * chunk starts where the previous one ends (how writers lay out a row group),
 * else as `[[start, len], …]`. */
export type CompactChunks = number[] | [number, number][];
/** A stat bound the index keeps: numbers (int64 as Number, and timestamps and
 * dates, which hyparquet decodes to `Date`, as epoch ms, like the reader's own
 * stat decoding) and strings. Other stat types aren't indexed, so their row
 * groups always pass. */
export type StatValue = number | string;
export interface IndexedRowGroup {
    rg: number;
    rowStart: number;
    numRows: number;
    stats: Record<string, [StatValue, StatValue]>;
    chunks: CompactChunks;
}
/** What a shard's row groups share, stored once per fingerprint: the footer's
 * schema and each leaf column's codec. */
export interface IndexSchema {
    schema: SchemaElement[];
    codecs: CompressionCodec[];
}
/** A footer reduced to what the index stores. */
export interface IndexEntry {
    /** `schemaJson` of the shard's `IndexSchema`. */
    schemaJson: string;
    rowGroups: IndexedRowGroup[];
}
/** JSON of an `IndexSchema` (bigints as numbers): the text stored and
 * fingerprinted once per distinct schema. */
export declare const schemaJson: (s: IndexSchema) => string;
/** `[start, len]` ranges → `CompactChunks`. */
export declare function compactChunks(ranges: [number, number][]): CompactChunks;
/** `CompactChunks` → `[start, len]` ranges. */
export declare function chunkRanges(chunks: CompactChunks): [number, number][];
/** Reduce a footer to its index entry: every row group's row span, chunk
 * ranges and stats (for `statsCols`, default every column). Null when the
 * footer can't be indexed: a nested schema, a row group whose columns don't
 * line up with the schema's leaves, or a column whose codec varies between
 * row groups. */
export declare function indexEntry(metadata: FileMetaData, statsCols?: readonly string[]): IndexEntry | null;
/** A fill, precomputed: what `D1RowGroupIndex` writes for one shard, as a
 * payload a writer can build where the footer is (pyrmts' Python writer builds
 * the identical payload, `pyrmts.row_group_index.row_group_fill`) and send to
 * `D1RowGroupIndex.put`, directly or through a proxy. */
export interface RowGroupFill {
    key: string;
    /** The object's etag, as the reader's storage reports it (R2: unquoted). */
    etag: string;
    size: number;
    /** `schemaJson` of the shard's `IndexSchema`. */
    schema: string;
    /** `fingerprint(schema)`. */
    fp: string;
    /** Row groups in the shard. */
    nRgs: number;
    /** Epoch ms. */
    filledAt: number;
    /** The row groups, each `[rg, rowStart, numRows, stats, chunks]`, as JSON
     * arrays of them: one INSERT each, each within about `fillChunkBytes`
     * (or one row group, if that is longer). */
    rowGroups: string[];
    /** Fenced columns' fences (`fences`), each `[col, rg, min]`, chunked like
     * `rowGroups`. Absent when no column is fenced. */
    fences?: string[];
}
export interface RowGroupFillOptions {
    /** Columns whose min/max are kept (default: every column). */
    statsCols?: readonly string[];
    /** Clock (epoch ms) for `filledAt`. Default `Date.now`. */
    now?: () => number;
    /** Max length of one `rowGroups` element (D1 caps a bound value at 2 MB).
     * Default `DEFAULT_FILL_CHUNK_BYTES`. Measured in UTF-16 code units (JS
     * string length); the stats are ASCII unless a value or column name isn't. */
    fillChunkBytes?: number;
}
export declare const DEFAULT_FILL_CHUNK_BYTES: number;
/** Shards with fewer row groups get no fences: scanning them costs about as
 * many D1 rows as seeking them. */
export declare const MIN_FENCE_RGS = 8;
/** The shard's fences: `[col, rg, min]` for each fenced column (in stats key
 * order) and row group. A column is fenced when there are at least
 * `MIN_FENCE_RGS` row groups, each has its stats, all strings or all numbers,
 * and `min₀ ≤ max₀ ≤ min₁ ≤ max₁ ≤ …` in SQLite's order. A lookup then finds
 * the row groups that can hold a value range by seeking the mins
 * (`specs/done/row-group-fences.md`). */
export declare function fences(rowGroups: readonly IndexedRowGroup[]): [string, number, StatValue][];
/** Footers at least this long are indexed when written (Python's
 * `RowGroupIndexer`), unless a config's `rowGroupIndex.indexMinFooterBytes`
 * says otherwise. A Worker parsing a footer builds an object graph ~10× its
 * size. */
export declare const DEFAULT_INDEX_MIN_FOOTER_BYTES: number;
/** The invariant between write and serve config: everything a reader
 * refuses unindexed (`maxFooterBytes`) was required to be indexed when
 * written (`indexMinFooterBytes`). Python's `check_footer_thresholds`. */
export declare function checkFooterThresholds(indexMinFooterBytes: number, maxFooterBytes: number | undefined): void;
/** Reduce `file`'s footer to the fill for `key` (null when it can't be
 * indexed; see `indexEntry`). */
export declare function rowGroupFill(key: string, file: IndexedFile, opts?: RowGroupFillOptions): Promise<RowGroupFill | null>;
/** A `FileMetaData` over `rowGroups` (some of a shard's, in order), enough
 * for hyparquet to read them and for `fetchShardData` to prune them. Each
 * chunk's `data_page_offset` is its start, dictionary page included (the
 * reader finds the dictionary page by its header). Offsets and sizes are
 * numbers throughout (hyparquet adds them, so they must not mix with
 * bigints). Throws when a row group doesn't match the schema. */
export declare function syntheticMetadata({ schema, codecs }: IndexSchema, rowGroups: IndexedRowGroup[]): FileMetaData;
/** First 16 hex chars of the SHA-256 of `text`. */
export declare function fingerprint(text: string): Promise<string>;
export interface MemRowGroupIndexOptions {
    /** Columns whose stats are kept (default: every column). */
    statsCols?: readonly string[];
    /** Fill policy (default: fill every indexable footer). */
    shouldFill?: (key: string, metadata: FileMetaData) => boolean;
    onError?: RowGroupIndex['onError'];
}
/** In-memory `RowGroupIndex`: the reference implementation (tests, and
 * callers without D1). It returns every indexed row group of a hit and
 * leaves the pruning to the reader. */
export declare function memRowGroupIndex(opts?: MemRowGroupIndexOptions): RowGroupIndex & {
    entries: Map<string, {
        etag: string;
        size: number;
        entry: IndexEntry;
    }>;
};
//# sourceMappingURL=row-group-index.d.ts.map