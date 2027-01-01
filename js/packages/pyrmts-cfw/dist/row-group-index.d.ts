import { type IndexedFile, type RowGroupFill, type RowGroupIndex, type RowGroupIndexPhase, type RowGroupQuery } from 'pyrmts';
import type { D1Like } from './d1.js';
import type { SchemaObject } from './shard-index.js';
type FileMetaData = IndexedFile['metadata'];
export interface D1RowGroupIndexOptions {
    /** Partitions one D1 between buckets whose keys could collide. Default ''. */
    scope?: string;
    filesTable?: string;
    schemasTable?: string;
    rowGroupsTable?: string;
    fencesTable?: string;
    /** Write fills' fences (`RowGroupFill.fences`), drop them with their keys,
     * and seek fenced shards' row groups instead of scanning them. Create the
     * fences table (`schemaSql()`) first. Default false: fences are ignored. */
    fences?: boolean;
    /** Columns whose min/max are kept, and so can prune (default: every column). */
    statsCols?: readonly string[];
    /** Fill policy, e.g. skip churned tip shards (default: fill everything indexable). */
    shouldFill?: (key: string, metadata: FileMetaData) => boolean;
    onError?: RowGroupIndex['onError'];
    /** Injectable clock (epoch ms) for `filled_at`. Default `Date.now`. */
    now?: () => number;
    /** Max bytes of row-group JSON bound to one INSERT (D1 caps a value at
     * 2 MB). Default 512 KiB (`DEFAULT_FILL_CHUNK_BYTES`). */
    fillChunkBytes?: number;
    /** Max bytes of SQL in a lookup statement (D1 caps a statement at 100 KB).
     * Past it, a values filter's neighboring values are merged into ranges
     * (selecting more row groups, never fewer). Default 90 KB. */
    lookupSqlBytes?: number;
}
/** A seek merges a values filter's values into at most this many ranges. */
export declare const MAX_SEEK_RANGES = 16;
/** D1 rows a seek costs per value range (measured in Miniflare: 6 per range,
 * plus 7; a scan from the seeking statement costs the row groups plus 8). A
 * shard is seeked when it has more row groups than this times the filter's
 * distinct values, not its merged ranges: merged neighbors can span the row
 * groups between them, so spread-out values would cost more seeked than
 * scanned (`specs/done/row-group-fences.md`). */
export declare const SEEK_ROWS_PER_RANGE = 6;
/** One `lookup`'s arguments, for `lookupMany`. */
export interface RowGroupLookup {
    keys: readonly string[];
    query: RowGroupQuery;
}
/** Rows a fill wrote (`put`) or would write (`diffCounts`), per table. Only
 * that fill's own writes: of concurrent fills sharing a new schema, the one
 * that lands first writes (and counts) its row. A `diffCounts` is as of when
 * it ran; a fill landing before the `put` changes what the `put` writes. */
export interface FillWrites {
    files: number;
    schemas: number;
    rowGroups: number;
    fences: number;
}
export declare class D1RowGroupIndex implements RowGroupIndex {
    private readonly db;
    private readonly opts;
    private readonly scope;
    private readonly files;
    private readonly schemas;
    private readonly rowGroups;
    private readonly fences;
    constructor(db: D1Like, opts?: D1RowGroupIndexOptions);
    onError(e: unknown, phase: RowGroupIndexPhase, keys: readonly string[]): void;
    static schemaSql(opts?: D1RowGroupIndexOptions): string[];
    static schemaObjects(opts?: D1RowGroupIndexOptions): SchemaObject[];
    /** The lookup statement for `keys` and `query`: its SQL and binds. */
    lookupStatement(keys: readonly string[], query: RowGroupQuery): {
        sql: string;
        binds: unknown[];
    };
    private seekSql;
    lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>>;
    /** Each request's `lookup`, in one round trip: their statements run as one
     * `db.batch` (or, without `batch`, concurrently). The hits' schemas not yet
     * in the isolate's memo load after, once, unless the isolate has none yet:
     * then the batch reads them too. */
    lookupMany(requests: readonly RowGroupLookup[]): Promise<Map<string, IndexedFile>[]>;
    private readAll;
    private loadSchemas;
    private querySchemas;
    fill(key: string, file: IndexedFile): Promise<void>;
    /** Write a fill built elsewhere (`rowGroupFill`, or pyrmts' Python writer),
     * e.g. one a writer sent through a proxy. `shouldFill` doesn't apply; the
     * writer decided. Throws when `fill.fp` isn't the schema's fingerprint.
     * Writes only the rows that differ from what's indexed (`fillStatements`),
     * and returns how many it wrote, per table: each result's
     * `meta.rows_written` (what D1 bills), else `meta.changes` (0 from a
     * `D1Like` whose results carry neither). */
    put(fill: RowGroupFill): Promise<FillWrites>;
    /** The rows `put(fill)` would write now, per table, without writing: each
     * statement's predicates as a `SELECT count(*)`, e.g. to price a backfill
     * before running it. Equals `put`'s counts where D1's `rows_written` is
     * its `changes` (so for these tables, which have no secondary indexes). */
    diffCounts(fill: RowGroupFill): Promise<FillWrites>;
    /** A fill's statements, to run as one batch (a transaction; `put` needs
     * `db.batch`): the schema inserted if new; the row groups upserted (one
     * statement per `fill.rowGroups` element), updating only those that
     * differ, and any past `fill.nRgs` deleted; with `fences`, the key's
     * fences of other etags, row groups past `nRgs` and columns `fill` doesn't
     * fence deleted, then, per `fill.fences` element, those whose `lo`
     * differs deleted and the missing inserted; the files row upserted when
     * its etag, size, schema or row-group count differ (so `filled_at` is when
     * the index first held this version of the file). Each leaves what's
     * already as the fill has it alone: a replayed fill writes nothing. Run
     * one at a time, a reader between them could see a files row over a
     * partial fill. */
    fillStatements(fill: RowGroupFill): {
        sql: string;
        binds: unknown[];
    }[];
    private fillSteps;
    drop(keys: readonly string[]): Promise<void>;
    /** Drop the entries of up to `limit` keys no `shardsTable` row references
     * (shards superseded under content-addressed keys), then schemas no files
     * row references. Assumes every indexed key is registered in `shardsTable`.
     * Returns the dropped keys; run it from a cron until it returns none. */
    pruneOrphans(opts?: {
        shardsTable?: string;
        limit?: number;
    }): Promise<string[]>;
}
export {};
//# sourceMappingURL=row-group-index.d.ts.map