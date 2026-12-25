import type { FileMetaData, SchemaElement } from 'hyparquet';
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
/** `[codec, data_page_offset, total_compressed_size, dictionary_page_offset | null]`. */
export type CompactChunk = [string, number, number, number | null];
/** A stat bound the index keeps: numbers (int64 as Number, like the reader's
 * own stat decoding) and strings. Other stat types aren't indexed, so their
 * row groups always pass. */
export type StatValue = number | string;
export interface IndexedRowGroup {
    rg: number;
    rowStart: number;
    numRows: number;
    stats: Record<string, [StatValue, StatValue]>;
    chunks: CompactChunk[];
}
/** A footer reduced to what the index stores. */
export interface IndexEntry {
    /** JSON of the footer's `SchemaElement[]` (bigints as numbers). */
    schemaJson: string;
    rowGroups: IndexedRowGroup[];
}
export declare const schemaJson: (schema: SchemaElement[]) => string;
/** Reduce a footer to its index entry: every row group's row span, compact
 * chunks and stats (for `statsCols`, default every column). Null when the
 * footer can't be indexed: a nested schema, or a row group whose columns
 * don't line up with the schema's leaves. */
export declare function indexEntry(metadata: FileMetaData, statsCols?: readonly string[]): IndexEntry | null;
/** A `FileMetaData` over `rowGroups` (some of a shard's, in order), enough
 * for hyparquet to read them and for `fetchShardData` to prune them. Offsets
 * and sizes are numbers throughout (hyparquet adds them, so they must not mix
 * with bigints). Throws when a row group doesn't match the schema. */
export declare function syntheticMetadata(schema: SchemaElement[], rowGroups: IndexedRowGroup[]): FileMetaData;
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