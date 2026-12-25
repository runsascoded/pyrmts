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
export type RowGroupIndexPhase = 'lookup' | 'read' | 'fill' | 'drop';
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