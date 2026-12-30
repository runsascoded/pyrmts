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
export declare class D1RowGroupIndex implements RowGroupIndex {
    private readonly db;
    private readonly opts;
    private readonly scope;
    private readonly files;
    private readonly schemas;
    private readonly rowGroups;
    constructor(db: D1Like, opts?: D1RowGroupIndexOptions);
    onError(e: unknown, phase: RowGroupIndexPhase, keys: readonly string[]): void;
    static schemaSql(opts?: D1RowGroupIndexOptions): string[];
    static schemaObjects(opts?: D1RowGroupIndexOptions): SchemaObject[];
    /** The lookup statement for `keys` and `query`: its SQL and binds. */
    lookupStatement(keys: readonly string[], query: RowGroupQuery): {
        sql: string;
        binds: unknown[];
    };
    lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>>;
    private loadSchemas;
    fill(key: string, file: IndexedFile): Promise<void>;
    /** Write a fill built elsewhere (`rowGroupFill`, or pyrmts' Python writer),
     * e.g. one a writer sent through a proxy. `shouldFill` doesn't apply; the
     * writer decided. Throws when `fill.fp` isn't the schema's fingerprint. */
    put(fill: RowGroupFill): Promise<void>;
    /** A fill's statements, in order: the files row and row groups deleted,
     * the schema inserted if new, the row groups inserted (one statement per
     * `fill.rowGroups` element), the files row inserted. Run as one batch (D1
     * runs a binding's batch as a transaction). Were they run one at a time,
     * a reader would still never see a files row without all its row groups:
     * the files row goes first and comes back last. */
    fillStatements(fill: RowGroupFill): {
        sql: string;
        binds: unknown[];
    }[];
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