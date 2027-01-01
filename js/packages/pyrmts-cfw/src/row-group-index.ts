// `D1RowGroupIndex` — pyrmts' `RowGroupIndex` in D1: one row per parquet row
// group, so a Worker serves a shard without a `head`, a footer read or a
// footer decode. See ../../../../specs/done/d1-row-group-index.md.
//
//   pyramid_rg_files(scope, key, etag, size, schema_fp, n_rgs, filled_at)  PK (scope, key)
//   pyramid_rg_schemas(fp, schema)                                         PK fp
//   pyramid_row_groups(scope, key, rg, row_start, num_rows, stats, chunks) PK (scope, key, rg)
//   pyramid_rg_fences(scope, key, etag, col, lo, rg)                       PK (all)    (`fences: true`)
//
// `schema` is a shard's schema and per-column codecs (`IndexSchema`), shared
// by every shard with the same; `chunks` is a row group's column-chunk byte
// ranges (`CompactChunks`), `stats` its `{col: [min, max]}`.
//
// A fill is one `db.batch` (a transaction), so a files row exists only beside
// all of its row groups; a reader needs no completeness check. It writes only
// the rows that differ from what's indexed, so a refill of an unchanged file
// writes nothing, and one that adds fences writes only them (see
// ../../../../specs/done/d1-rg-index-diff-put.md). A fill can be
// built where the footer is (`rowGroupFill`; pyrmts' Python writer builds the
// same payload) and written with `put`. A lookup is one
// statement for all of a segment's keys: the files rows, LEFT JOINed to the
// row groups the request's predicates could select (a hit with none reads
// nothing); `lookupMany` runs several segments' lookups as one `db.batch`,
// one round trip (see ../../../../specs/done/worker-request-cost.md). The
// predicates are evaluated in SQL over each row group's `stats`
// JSON and select a superset of what `fetchShardData`'s own pruning selects,
// which runs again on the result. They read each row group once, with no
// subquery per row group: D1 bills rows read, counting a subquery's rows too.
//
// With `fences: true`, a shard sorted by the query's first filter column
// (its row groups' [min, max] don't overlap) is seeked instead of scanned:
// its fences (each row group's min) give, per value range, the span of row
// groups that can hold it, in two index seeks; the predicates then run on the
// span only. See ../../../../specs/done/row-group-fences.md.

import {
  type ColumnFilter,
  fingerprint,
  MIN_FENCE_RGS,
  rowGroupFill,
  syntheticMetadata,
  type IndexSchema,
  type IndexedFile,
  type IndexedRowGroup,
  type RowGroupFill,
  type RowGroupIndex,
  type RowGroupIndexPhase,
  type RowGroupQuery,
} from 'pyrmts'
import type { D1Like, D1PreparedStatement } from './d1.js'
import type { SchemaObject } from './shard-index.js'

type FileMetaData = IndexedFile['metadata']

export interface D1RowGroupIndexOptions {
  /** Partitions one D1 between buckets whose keys could collide. Default ''. */
  scope?: string
  filesTable?: string      // default 'pyramid_rg_files'
  schemasTable?: string    // default 'pyramid_rg_schemas'
  rowGroupsTable?: string  // default 'pyramid_row_groups'
  fencesTable?: string     // default 'pyramid_rg_fences'
  /** Write fills' fences (`RowGroupFill.fences`), drop them with their keys,
   * and seek fenced shards' row groups instead of scanning them. Create the
   * fences table (`schemaSql()`) first. Default false: fences are ignored. */
  fences?: boolean
  /** Columns whose min/max are kept, and so can prune (default: every column). */
  statsCols?: readonly string[]
  /** Fill policy, e.g. skip churned tip shards (default: fill everything indexable). */
  shouldFill?: (key: string, metadata: FileMetaData) => boolean
  onError?: RowGroupIndex['onError']
  /** Injectable clock (epoch ms) for `filled_at`. Default `Date.now`. */
  now?: () => number
  /** Max bytes of row-group JSON bound to one INSERT (D1 caps a value at
   * 2 MB). Default 512 KiB (`DEFAULT_FILL_CHUNK_BYTES`). */
  fillChunkBytes?: number
  /** Max bytes of SQL in a lookup statement (D1 caps a statement at 100 KB).
   * Past it, a values filter's neighboring values are merged into ranges
   * (selecting more row groups, never fewer). Default 90 KB. */
  lookupSqlBytes?: number
}

const DEFAULT_FILES_TABLE = 'pyramid_rg_files'
const DEFAULT_SCHEMAS_TABLE = 'pyramid_rg_schemas'
const DEFAULT_ROW_GROUPS_TABLE = 'pyramid_row_groups'
const DEFAULT_FENCES_TABLE = 'pyramid_rg_fences'
const DEFAULT_LOOKUP_SQL_BYTES = 90_000
/** A seek merges a values filter's values into at most this many ranges. */
export const MAX_SEEK_RANGES = 16
/** D1 rows a seek costs per value range (measured in Miniflare: 6 per range,
 * plus 7; a scan from the seeking statement costs the row groups plus 8). A
 * shard is seeked when it has more row groups than this times the filter's
 * distinct values, not its merged ranges: merged neighbors can span the row
 * groups between them, so spread-out values would cost more seeked than
 * scanned (`specs/done/row-group-fences.md`). */
export const SEEK_ROWS_PER_RANGE = 6
// D1's cap on bound parameters per statement.
const MAX_BINDS = 100

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`
}

// Schemas by fingerprint. A fingerprint is a hash of the schema JSON, so one
// memo serves every index (and every scope) in the isolate.
const SCHEMAS = new Map<string, IndexSchema>()
// Schema loads in flight, by fingerprint: a lookup needing a schema another
// is loading awaits that load, where a fresh isolate's concurrent lookups
// would each query it. Settled loads leave (failed ones aren't cached).
const LOADING = new Map<string, Promise<void>>()

/** One `lookup`'s arguments, for `lookupMany`. */
export interface RowGroupLookup {
  keys: readonly string[]
  query: RowGroupQuery
}

/** Rows a fill wrote (`put`) or would write (`diffCounts`), per table. Only
 * that fill's own writes: of concurrent fills sharing a new schema, the one
 * that lands first writes (and counts) its row. A `diffCounts` is as of when
 * it ran; a fill landing before the `put` changes what the `put` writes. */
export interface FillWrites {
  files: number
  schemas: number
  rowGroups: number
  fences: number
}

type FillTable = keyof FillWrites

// A fill statement, the table it writes, and the `SELECT … AS n` of the rows
// it would write, against the index before the fill. No statement's count
// depends on an earlier one's writes: they touch disjoint rows.
interface FillStep {
  table: FillTable
  sql: string
  binds: unknown[]
  count: { sql: string; binds: unknown[] }
}

function tally(steps: readonly FillStep[], counts: readonly number[]): FillWrites {
  const out: FillWrites = { files: 0, schemas: 0, rowGroups: 0, fences: 0 }
  steps.forEach((s, i) => { out[s.table] += counts[i]! })
  return out
}

function rowsWritten(result: unknown): number {
  const meta = (result as { meta?: { rows_written?: unknown; changes?: unknown } } | null)?.meta
  const n = meta?.rows_written ?? meta?.changes
  return typeof n === 'number' ? n : 0
}

interface SchemaRow {
  fp: string
  schema: string
}

// A lookup statement's rows: each shard's files row, and its row groups by
// index. A row carries its shard's files columns, its row group's, or both.
function lookupRows(rows: readonly LookupRow[]): {
  files: Map<string, LookupRow>
  groups: Map<string, Map<number, IndexedRowGroup>>
} {
  const files = new Map<string, LookupRow>()
  const groups = new Map<string, Map<number, IndexedRowGroup>>()
  for (const row of rows) {
    if (row.etag !== null) files.set(row.key, row)
    if (row.rg === null) continue
    let byRg = groups.get(row.key)
    if (byRg === undefined) groups.set(row.key, byRg = new Map())
    if (byRg.has(row.rg)) continue
    byRg.set(row.rg, {
      rg: row.rg,
      rowStart: row.row_start!,
      numRows: row.num_rows!,
      stats: JSON.parse(row.stats!) as IndexedRowGroup['stats'],
      chunks: JSON.parse(row.chunks!) as IndexedRowGroup['chunks'],
    })
  }
  return { files, groups }
}

interface LookupRow {
  key: string
  // Null on a row group's row in a seeking lookup (its files row has them).
  etag: string | null
  size: number | null
  schema_fp: string | null
  rg: number | null
  row_start: number | null
  num_rows: number | null
  stats: string | null
  chunks: string | null
}

export class D1RowGroupIndex implements RowGroupIndex {
  private readonly scope: string
  private readonly files: string
  private readonly schemas: string
  private readonly rowGroups: string
  private readonly fences: string | null

  constructor(private readonly db: D1Like, private readonly opts: D1RowGroupIndexOptions = {}) {
    this.scope = opts.scope ?? ''
    this.files = quoteIdent(opts.filesTable ?? DEFAULT_FILES_TABLE)
    this.schemas = quoteIdent(opts.schemasTable ?? DEFAULT_SCHEMAS_TABLE)
    this.rowGroups = quoteIdent(opts.rowGroupsTable ?? DEFAULT_ROW_GROUPS_TABLE)
    this.fences = opts.fences === true ? quoteIdent(opts.fencesTable ?? DEFAULT_FENCES_TABLE) : null
  }

  onError(e: unknown, phase: RowGroupIndexPhase, keys: readonly string[]): void {
    this.opts.onError?.(e, phase, keys)
  }

  static schemaSql(opts: D1RowGroupIndexOptions = {}): string[] {
    return D1RowGroupIndex.schemaObjects(opts).map(o => o.sql)
  }

  // All `IF NOT EXISTS`. WITHOUT ROWID clusters a shard's row groups on the
  // `(scope, key, rg)` key, so a lookup reads them as one contiguous range.
  static schemaObjects(opts: D1RowGroupIndexOptions = {}): SchemaObject[] {
    const files = opts.filesTable ?? DEFAULT_FILES_TABLE
    const schemas = opts.schemasTable ?? DEFAULT_SCHEMAS_TABLE
    const rowGroups = opts.rowGroupsTable ?? DEFAULT_ROW_GROUPS_TABLE
    const fences = opts.fencesTable ?? DEFAULT_FENCES_TABLE
    return [
      {
        name: files,
        kind: 'table',
        sql:
          `CREATE TABLE IF NOT EXISTS ${quoteIdent(files)} (\n` +
          `  scope TEXT NOT NULL,\n` +
          `  key TEXT NOT NULL,\n` +
          `  etag TEXT NOT NULL,\n` +
          `  size INTEGER NOT NULL,\n` +
          `  schema_fp TEXT NOT NULL,\n` +
          `  n_rgs INTEGER NOT NULL,\n` +
          `  filled_at INTEGER NOT NULL,\n` +
          `  PRIMARY KEY (scope, key)\n` +
          `) WITHOUT ROWID`,
        columns: ['scope', 'key', 'etag', 'size', 'schema_fp', 'n_rgs', 'filled_at'],
      },
      {
        name: schemas,
        kind: 'table',
        sql:
          `CREATE TABLE IF NOT EXISTS ${quoteIdent(schemas)} (\n` +
          `  fp TEXT NOT NULL PRIMARY KEY,\n` +
          `  schema TEXT NOT NULL\n` +
          `) WITHOUT ROWID`,
        columns: ['fp', 'schema'],
      },
      {
        name: rowGroups,
        kind: 'table',
        sql:
          `CREATE TABLE IF NOT EXISTS ${quoteIdent(rowGroups)} (\n` +
          `  scope TEXT NOT NULL,\n` +
          `  key TEXT NOT NULL,\n` +
          `  rg INTEGER NOT NULL,\n` +
          `  row_start INTEGER NOT NULL,\n` +
          `  num_rows INTEGER NOT NULL,\n` +
          `  stats TEXT NOT NULL,\n` +
          `  chunks TEXT NOT NULL,\n` +
          `  PRIMARY KEY (scope, key, rg)\n` +
          `) WITHOUT ROWID`,
        columns: ['scope', 'key', 'rg', 'row_start', 'num_rows', 'stats', 'chunks'],
      },
      // `lo` (a row group's min) is untyped, keeping the stat's type, as
      // `stats->>…` does. Keyed by the etag of the bytes the fences describe:
      // a lookup only seeks fences of its files row's etag.
      {
        name: fences,
        kind: 'table',
        sql:
          `CREATE TABLE IF NOT EXISTS ${quoteIdent(fences)} (\n` +
          `  scope TEXT NOT NULL,\n` +
          `  key TEXT NOT NULL,\n` +
          `  etag TEXT NOT NULL,\n` +
          `  col TEXT NOT NULL,\n` +
          `  lo NOT NULL,\n` +
          `  rg INTEGER NOT NULL,\n` +
          `  PRIMARY KEY (scope, key, etag, col, lo, rg)\n` +
          `) WITHOUT ROWID`,
        columns: ['scope', 'key', 'etag', 'col', 'lo', 'rg'],
      },
    ]
  }

  /** The lookup statement for `keys` and `query`: its SQL and binds. */
  lookupStatement(keys: readonly string[], query: RowGroupQuery): { sql: string; binds: unknown[] } {
    const filters = query.filters ?? []
    const sets = filters.map(f => 'values' in f ? valueSet(f.values) : null)
    const distinct = sets[0]?.ranges.length ?? 1   // before any merging
    const limit = this.opts.lookupSqlBytes ?? DEFAULT_LOOKUP_SQL_BYTES
    for (;;) {
      // Seeking, if the statement fits; else scanning with the same
      // predicates, so fences never change what a lookup selects.
      const seek = this.fences === null ? null : seekRanges(query, filters, sets, distinct)
      if (seek !== null) {
        const binds: unknown[] = [this.scope, JSON.stringify(keys), seek.col]
        const sql = this.seekSql(seek, predicates(query.binCol, query.range, filters, sets, binds))
        if (utf8.encode(sql).length <= limit) return { sql, binds }
      }
      const binds: unknown[] = [this.scope, JSON.stringify(keys)]
      const preds = predicates(query.binCol, query.range, filters, sets, binds)
      const sql =
        `SELECT f.key, f.etag, f.size, f.schema_fp, r.rg, r.row_start, r.num_rows, r.stats, r.chunks\n` +
        `FROM ${this.files} f\n` +
        `LEFT JOIN ${this.rowGroups} r ON r.scope = f.scope AND r.key = f.key` +
        preds.map(p => `\n  AND ${p}`).join('') + '\n' +
        `WHERE f.scope = ?1 AND f.key IN (SELECT value FROM json_each(?2))`
      if (utf8.encode(sql).length <= limit) return { sql, binds }
      // Too long: merge the largest values set's neighbors pairwise, halving
      // its ranges (or, at one range, leave the filter out).
      let i = -1
      sets.forEach((set, j) => {
        if (set !== null && set.ranges.length > 0 && (i === -1 || set.ranges.length > sets[i]!.ranges.length)) i = j
      })
      if (i === -1) return { sql, binds }
      const { type, ranges } = sets[i]!
      const merged: (readonly [string, string])[] = []
      for (let k = 0; k < ranges.length; k += 2) merged.push([ranges[k]![0], (ranges[k + 1] ?? ranges[k]!)[1]])
      sets[i] = ranges.length > 1 ? { type, ranges: merged } : null
    }
  }

  // A seeking lookup: the files rows (`fs`), each fenced shard's spans
  // (`sp`: per value range of `v`, the last row group whose min is below the
  // range and the last whose min is within or below it), then the row groups
  // in the spans and those of every other shard, through `preds`. A span's
  // ends are seeks on the fences' primary key; `fs.ft` (the type of the
  // shard's fences for the column, read only when the shard has enough row
  // groups to be worth seeking) picks the shards to seek. `CROSS JOIN` keeps
  // the row groups inner (SQLite doesn't reorder it), so they're read by
  // primary key, never scanned for the scope. Adjacent spans can share a row
  // group: `lookup` dedupes.
  private seekSql(seek: Seek, preds: string[]): string {
    const types = seek.type === 'text' ? `('text')` : `('integer', 'real')`
    const fence = (cond: string) =>
      `(SELECT x.rg FROM ${this.fences} x WHERE x.scope = ?1 AND x.key = fs.key AND x.etag = fs.etag AND x.col = ?3 AND ${cond} ` +
      `ORDER BY x.lo DESC, x.rg DESC LIMIT 1)`
    const where = (cond: string) => `\nWHERE ${[cond, ...preds].join('\n  AND ')}`
    const cols = 'r.rg, r.row_start, r.num_rows, r.stats, r.chunks'
    return (
      `WITH\n` +
      `  fs AS MATERIALIZED (\n` +
      `    SELECT f.key, f.etag, f.size, f.schema_fp,\n` +
      `      CASE WHEN f.n_rgs > ${Math.max(SEEK_ROWS_PER_RANGE * seek.values, MIN_FENCE_RGS - 1)} THEN ` +
      `(SELECT typeof(x.lo) FROM ${this.fences} x WHERE x.scope = ?1 AND x.key = f.key AND x.etag = f.etag AND x.col = ?3 LIMIT 1) END AS ft\n` +
      `    FROM ${this.files} f WHERE f.scope = ?1 AND f.key IN (SELECT value FROM json_each(?2))\n` +
      `  ),\n` +
      `  v(a, b) AS (VALUES ${seek.ranges.map(([a, b]) => `(${a}, ${b})`).join(', ')}),\n` +
      `  sp AS MATERIALIZED (\n` +
      `    SELECT fs.key, coalesce(${fence('x.lo < v.a')}, 0) AS lo_rg, ${fence('x.lo <= v.b')} AS hi_rg\n` +
      `    FROM fs CROSS JOIN v WHERE fs.ft IN ${types}\n` +
      `  )\n` +
      `SELECT fs.key, fs.etag, fs.size, fs.schema_fp, NULL AS rg, NULL AS row_start, NULL AS num_rows, NULL AS stats, NULL AS chunks FROM fs\n` +
      `UNION ALL\n` +
      `SELECT sp.key, NULL, NULL, NULL, ${cols}\n` +
      `FROM sp CROSS JOIN ${this.rowGroups} r ON r.scope = ?1 AND r.key = sp.key AND r.rg BETWEEN sp.lo_rg AND sp.hi_rg` +
      where('1') + '\n' +
      `UNION ALL\n` +
      `SELECT fs.key, NULL, NULL, NULL, ${cols}\n` +
      `FROM fs CROSS JOIN ${this.rowGroups} r ON r.scope = ?1 AND r.key = fs.key` +
      where(`(fs.ft IS NULL OR fs.ft NOT IN ${types})`)
    )
  }

  async lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>> {
    return (await this.lookupMany([{ keys, query }]))[0]!
  }

  /** Each request's `lookup`, in one round trip: their statements run as one
   * `db.batch` (or, without `batch`, concurrently). The hits' schemas not yet
   * in the isolate's memo load after, once, unless the isolate has none yet:
   * then the batch reads them too. */
  async lookupMany(requests: readonly RowGroupLookup[]): Promise<Map<string, IndexedFile>[]> {
    const asked = requests.flatMap((r, i) => r.keys.length === 0 ? [] : [i])
    const statements = asked.map(i => this.lookupStatement(requests[i]!.keys, requests[i]!.query))
    const cold = statements.length > 0 && SCHEMAS.size === 0
    if (cold) {
      const keys = [...new Set(asked.flatMap(i => requests[i]!.keys))]
      statements.push({
        sql:
          `SELECT fp, schema FROM ${this.schemas} WHERE fp IN ` +
          `(SELECT schema_fp FROM ${this.files} WHERE scope = ?1 AND key IN (SELECT value FROM json_each(?2)))`,
        binds: [this.scope, JSON.stringify(keys)],
      })
    }
    const results = await this.readAll(statements)
    if (cold) for (const { fp, schema } of results.pop() as SchemaRow[]) SCHEMAS.set(fp, JSON.parse(schema) as IndexSchema)
    const found = results.map(rows => lookupRows(rows as LookupRow[]))
    await this.loadSchemas([...new Set(found.flatMap(({ files }) => [...files.values()].map(f => f.schema_fp!)))])
    const out = requests.map(() => new Map<string, IndexedFile>())
    found.forEach(({ files, groups }, j) => {
      const hits = out[asked[j]!]!
      for (const [key, file] of files) {
        // A schema row gone (pruned under a live files row) is a miss.
        const schema = SCHEMAS.get(file.schema_fp!)
        if (schema === undefined) continue
        const rgs = [...(groups.get(key)?.values() ?? [])].sort((a, b) => a.rg - b.rg)
        try {
          hits.set(key, { etag: file.etag!, size: file.size!, metadata: syntheticMetadata(schema, rgs) })
        } catch (e) {
          this.onError(e, 'lookup', [key])
        }
      }
    })
    return out
  }

  // Each statement's rows, in one round trip when there are several.
  private async readAll(statements: readonly { sql: string; binds: unknown[] }[]): Promise<unknown[][]> {
    const prepared = statements.map(({ sql, binds }) => this.db.prepare(sql).bind(...binds))
    if (prepared.length > 1 && this.db.batch !== undefined) {
      const results = await this.db.batch(prepared) as { results: unknown[] }[]
      return results.map(r => r.results)
    }
    return Promise.all(prepared.map(async p => (await p.all()).results))
  }

  // Load `fps`' schemas into the memo: those another lookup is loading, by
  // awaiting its load; the rest in one query. A load awaited that failed, or
  // read another D1 without the schema, is retried here.
  private async loadSchemas(fps: string[]): Promise<void> {
    const missing = fps.filter(fp => !SCHEMAS.has(fp))
    const mine = missing.filter(fp => !LOADING.has(fp))
    const theirs = new Set(missing.flatMap(fp => mine.includes(fp) ? [] : [LOADING.get(fp)!]))
    await Promise.all([
      this.querySchemas(mine),
      ...[...theirs].map(load => load.catch(() => {})),
    ])
    await this.querySchemas(missing.filter(fp => !mine.includes(fp) && !SCHEMAS.has(fp)))
  }

  private async querySchemas(fps: string[]): Promise<void> {
    if (fps.length === 0) return
    const load = (async () => {
      const { results } = await this.db
        .prepare(`SELECT fp, schema FROM ${this.schemas} WHERE fp IN (SELECT value FROM json_each(?1))`)
        .bind(JSON.stringify(fps))
        .all<SchemaRow>()
      for (const { fp, schema } of results) SCHEMAS.set(fp, JSON.parse(schema) as IndexSchema)
    })()
    for (const fp of fps) LOADING.set(fp, load)
    const done = () => { for (const fp of fps) if (LOADING.get(fp) === load) LOADING.delete(fp) }
    load.then(done, done)
    await load
  }

  async fill(key: string, file: IndexedFile): Promise<void> {
    if (this.opts.shouldFill !== undefined && !this.opts.shouldFill(key, file.metadata)) return
    const fill = await rowGroupFill(key, file, {
      ...(this.opts.statsCols !== undefined ? { statsCols: this.opts.statsCols } : {}),
      ...(this.opts.now !== undefined ? { now: this.opts.now } : {}),
      ...(this.opts.fillChunkBytes !== undefined ? { fillChunkBytes: this.opts.fillChunkBytes } : {}),
    })
    if (fill === null) return
    await this.put(fill)
  }

  /** Write a fill built elsewhere (`rowGroupFill`, or pyrmts' Python writer),
   * e.g. one a writer sent through a proxy. `shouldFill` doesn't apply; the
   * writer decided. Throws when `fill.fp` isn't the schema's fingerprint.
   * Writes only the rows that differ from what's indexed (`fillStatements`),
   * and returns how many it wrote, per table: each result's
   * `meta.rows_written` (what D1 bills), else `meta.changes` (0 from a
   * `D1Like` whose results carry neither). */
  async put(fill: RowGroupFill): Promise<FillWrites> {
    const batch = this.db.batch?.bind(this.db)
    if (batch === undefined) throw new Error('D1RowGroupIndex.put: needs `db.batch` (a fill must be one transaction)')
    if (await fingerprint(fill.schema) !== fill.fp) {
      throw new Error(`D1RowGroupIndex.put: ${fill.key}: fp ${fill.fp} isn't the schema's fingerprint`)
    }
    const steps = this.fillSteps(fill)
    const results = await batch(steps.map(({ sql, binds }) => this.db.prepare(sql).bind(...binds)))
    return tally(steps, results.map(rowsWritten))
  }

  /** The rows `put(fill)` would write now, per table, without writing: each
   * statement's predicates as a `SELECT count(*)`, e.g. to price a backfill
   * before running it. Equals `put`'s counts where D1's `rows_written` is
   * its `changes` (so for these tables, which have no secondary indexes). */
  async diffCounts(fill: RowGroupFill): Promise<FillWrites> {
    const steps = this.fillSteps(fill)
    const counts = await Promise.all(steps.map(async ({ count }) => {
      const { results } = await this.db.prepare(count.sql).bind(...count.binds).all<{ n: number }>()
      return results[0]!.n
    }))
    return tally(steps, counts)
  }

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
  fillStatements(fill: RowGroupFill): { sql: string; binds: unknown[] }[] {
    return this.fillSteps(fill).map(({ sql, binds }) => ({ sql, binds }))
  }

  private fillSteps(fill: RowGroupFill): FillStep[] {
    const { scope, files, schemas, rowGroups: rgs, fences } = this
    const { key, etag, nRgs } = fill
    const j = (i: number) => `json_extract(j.value, '$[${i}]')`
    const rgCols = ['row_start', 'num_rows', 'stats', 'chunks']
    const upsertRgs =
      `INSERT INTO ${rgs} (scope, key, rg, row_start, num_rows, stats, chunks)\n` +
      `SELECT ?1, ?2, ${j(0)}, ${j(1)}, ${j(2)}, ${j(3)}, ${j(4)}\n` +
      `FROM json_each(?3) j WHERE true\n` +
      `ON CONFLICT (scope, key, rg) DO UPDATE SET ${rgCols.map(c => `${c} = excluded.${c}`).join(', ')}\n` +
      `WHERE ${rgCols.map(c => `${rgs}.${c} IS NOT excluded.${c}`).join(' OR ')}`
    const changedRgs =
      `SELECT count(*) AS n FROM json_each(?3) j\n` +
      `LEFT JOIN ${rgs} r ON r.scope = ?1 AND r.key = ?2 AND r.rg = ${j(0)}\n` +
      `WHERE r.rg IS NULL OR ${rgCols.map((c, i) => `r.${c} IS NOT ${j(i + 1)}`).join(' OR ')}`
    const deleting = (table: FillTable, from: string, where: string, binds: unknown[]): FillStep => ({
      table,
      sql: `DELETE FROM ${from} WHERE ${where}`,
      binds,
      count: { sql: `SELECT count(*) AS n FROM ${from} WHERE ${where}`, binds },
    })
    const steps: FillStep[] = [
      {
        table: 'schemas',
        sql: `INSERT OR IGNORE INTO ${schemas} (fp, schema) VALUES (?1, ?2)`,
        binds: [fill.fp, fill.schema],
        count: { sql: `SELECT NOT EXISTS (SELECT 1 FROM ${schemas} WHERE fp = ?1) AS n`, binds: [fill.fp] },
      },
      ...fill.rowGroups.map((json): FillStep => {
        const binds = [scope, key, json]
        return { table: 'rowGroups', sql: upsertRgs, binds, count: { sql: changedRgs, binds } }
      }),
      deleting('rowGroups', rgs, 'scope = ?1 AND key = ?2 AND rg >= ?3', [scope, key, nRgs]),
    ]
    if (fences !== null) {
      const chunks = fill.fences ?? []
      const cols = [...new Set(chunks.flatMap(c => (JSON.parse(c) as [string][]).map(([col]) => col)))]
      steps.push(deleting(
        'fences', fences,
        'scope = ?1 AND key = ?2 AND (etag IS NOT ?3 OR rg >= ?4 OR col NOT IN (SELECT value FROM json_each(?5)))',
        [scope, key, etag, nRgs, JSON.stringify(cols)],
      ))
      // A fence of the same column and row group whose `lo` differs (the
      // fence definition changed): deleted, so the insert replaces it.
      const stale =
        `scope = ?1 AND key = ?2 AND etag = ?3\n` +
        `AND (col, rg) IN (SELECT ${j(0)}, ${j(1)} FROM json_each(?4) j)\n` +
        `AND (col, rg, lo) NOT IN (SELECT ${j(0)}, ${j(1)}, ${j(2)} FROM json_each(?4) j)`
      const insertFences =
        `INSERT OR IGNORE INTO ${fences} (scope, key, etag, col, lo, rg)\n` +
        `SELECT ?1, ?2, ?3, ${j(0)}, ${j(2)}, ${j(1)}\n` +
        `FROM json_each(?4) j`
      const missingFences =
        `SELECT count(*) AS n FROM json_each(?4) j WHERE NOT EXISTS (\n` +
        `  SELECT 1 FROM ${fences} x WHERE x.scope = ?1 AND x.key = ?2 AND x.etag = ?3\n` +
        `  AND x.col = ${j(0)} AND x.lo = ${j(2)} AND x.rg = ${j(1)})`
      for (const json of chunks) {
        const binds = [scope, key, etag, json]
        steps.push(deleting('fences', fences, stale, binds))
        steps.push({ table: 'fences', sql: insertFences, binds, count: { sql: missingFences, binds } })
      }
    }
    const fileCols = ['etag', 'size', 'schema_fp', 'n_rgs']
    steps.push({
      table: 'files',
      sql:
        `INSERT INTO ${files} (scope, key, etag, size, schema_fp, n_rgs, filled_at)\n` +
        `VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)\n` +
        `ON CONFLICT (scope, key) DO UPDATE SET ${[...fileCols, 'filled_at'].map(c => `${c} = excluded.${c}`).join(', ')}\n` +
        `WHERE ${fileCols.map(c => `${files}.${c} IS NOT excluded.${c}`).join(' OR ')}`,
      binds: [scope, key, etag, fill.size, fill.fp, nRgs, fill.filledAt],
      count: {
        sql:
          `SELECT NOT EXISTS (SELECT 1 FROM ${files} WHERE scope = ?1 AND key = ?2\n` +
          `  AND ${fileCols.map((c, i) => `${c} IS ?${i + 3}`).join(' AND ')}) AS n`,
        binds: [scope, key, etag, fill.size, fill.fp, nRgs],
      },
    })
    return steps
  }

  async drop(keys: readonly string[]): Promise<void> {
    if (keys.length === 0) return
    const json = JSON.stringify(keys)
    // Files rows first: without a batch, a reader between the two deletes
    // sees a miss, never a files row missing its row groups.
    const stmts = [this.files, this.rowGroups, ...(this.fences === null ? [] : [this.fences])].map(table =>
      this.db.prepare(`DELETE FROM ${table} WHERE scope = ?1 AND key IN (SELECT value FROM json_each(?2))`).bind(this.scope, json),
    )
    if (this.db.batch !== undefined) {
      await this.db.batch(stmts)
    } else {
      for (const s of stmts) await s.run!()
    }
  }

  /** Drop the entries of up to `limit` keys no `shardsTable` row references
   * (shards superseded under content-addressed keys), then schemas no files
   * row references. Assumes every indexed key is registered in `shardsTable`.
   * Returns the dropped keys; run it from a cron until it returns none. */
  async pruneOrphans(opts: { shardsTable?: string; limit?: number } = {}): Promise<string[]> {
    const shards = quoteIdent(opts.shardsTable ?? 'pyramid_shards')
    const { results } = await this.db
      .prepare(`SELECT key FROM ${this.files} WHERE scope = ?1 AND key NOT IN (SELECT key FROM ${shards}) LIMIT ?2`)
      .bind(this.scope, opts.limit ?? 500)
      .all<{ key: string }>()
    const keys = results.map(r => r.key)
    await this.drop(keys)
    await this.db.prepare(`DELETE FROM ${this.schemas} WHERE fp NOT IN (SELECT schema_fp FROM ${this.files})`).run!()
    return keys
  }
}

// The request's predicates as SQL over `r.stats`, appending their binds
// (numbered `?N`, so each is bound once): JSON paths, and numbers that can't
// be literals. Each term passes a row group whose stats for the column are
// missing or of another type than the value, as `fetchShardData`'s pruning
// does; text compares bytewise (BINARY), the order parquet writers compute
// string stats in. Terms that would exceed D1's bind cap, or name a column a
// JSON path can't quote, are left out (selecting more row groups, never
// fewer), as are values filters whose set is null.
function predicates(
  binCol: string | undefined,
  range: RowGroupQuery['range'],
  filters: readonly ColumnFilter[],
  sets: readonly (ValueSet | null)[],
  binds: unknown[],
): string[] {
  const out: string[] = []
  const bind = (v: unknown): string => {
    binds.push(v)
    return `?${binds.length}`
  }
  const bounds = (col: string, extra: number): [string, string] | null => {
    if (col.includes('"') || binds.length + 2 + extra > MAX_BINDS) return null
    return [`r.stats->>${bind(`$."${col}"[0]`)}`, `r.stats->>${bind(`$."${col}"[1]`)}`]
  }
  // A finite number as a literal: `String(v)` is `JSON.stringify(v)`, so
  // SQLite parses it to the same double as a stat of `v` in the stats JSON.
  // (D1's SQLite parses some literals an ulp off, so a bound double can
  // differ from the same stat.) NaN and ±Infinity are bound.
  const number = (v: number): string => Number.isFinite(v) ? String(v) : bind(v)
  const num = (x: string) => `typeof(${x}) IN ('integer', 'real')`
  if (binCol !== undefined && range !== undefined) {
    const b = bounds(binCol, 2)
    if (b !== null) {
      const [lo, hi] = b
      const from = number(range.from.getTime())
      const to = number(range.to.getTime())
      out.push(`NOT (${num(lo)} AND ${num(hi)} AND (${hi} < ${from} OR ${lo} >= ${to}))`)
    }
  }
  filters.forEach((filter, i) => {
    if ('range' in filter) {
      const b = bounds(filter.col, 2)
      if (b === null) return
      const [lo, hi] = b
      const min = number(filter.range.min)
      const max = number(filter.range.max)
      out.push(`NOT (${num(lo)} AND ${num(hi)} AND (${max} < ${lo} OR ${min} > ${hi}))`)
      return
    }
    const set = sets[i]
    if (set === null || set === undefined) return
    const b = bounds(filter.col, 0)
    if (b === null) return
    const [lo, hi] = b
    const typed = set.type === null ? null
      : set.type === 'text' ? `typeof(${lo}) = 'text' AND typeof(${hi}) = 'text'`
      : `${num(lo)} AND ${num(hi)}`
    out.push(`(${lo} IS NULL OR ${hi} IS NULL${typed === null ? '' : ` OR NOT (${typed})`} OR ${hi} >= ${search(lo, set.ranges)})`)
  })
  return out
}

// What a lookup seeks: a column (bound as ?3), the type of its values, and
// value ranges as SQL literals, each `[a, b]` (b ≥ a, or the range is empty).
interface Seek {
  col: string
  type: 'text' | 'number'
  ranges: readonly (readonly [string, string])[]
  values: number   // distinct values (1 for a range), for the gate
}

// The query's seek: its first filter (a values filter's sorted ranges, merged
// into at most `MAX_SEEK_RANGES` runs of neighbors; a range filter's
// `[min, max]`), or with no filters the bin column's `[from, to]` (`to`
// included, a superset of the half-open range). Null when that isn't
// seekable: mixed-type or no values, or a bound that isn't finite. `values`:
// the first filter's distinct values, before `lookupStatement` merged any.
function seekRanges(
  query: RowGroupQuery,
  filters: readonly ColumnFilter[],
  sets: readonly (ValueSet | null)[],
  values: number,
): Seek | null {
  const numeric = (col: string, a: number, b: number): Seek | null =>
    Number.isFinite(a) && Number.isFinite(b) ? { col, type: 'number', ranges: [[String(a), String(b)]], values: 1 } : null
  const filter = filters[0]
  if (filter === undefined) {
    if (query.binCol === undefined || query.range === undefined) return null
    return numeric(query.binCol, query.range.from.getTime(), query.range.to.getTime())
  }
  if ('range' in filter) return numeric(filter.col, filter.range.min, filter.range.max)
  const set = sets[0]
  if (set === null || set === undefined || set.type === null || set.ranges.length === 0) return null
  const n = set.ranges.length
  const runs = Math.min(n, MAX_SEEK_RANGES)
  const ranges = Array.from({ length: runs }, (_, i) => {
    const first = Math.floor(i * n / runs), last = Math.floor((i + 1) * n / runs) - 1
    return [set.ranges[first]![0], set.ranges[last]![1]] as const
  })
  return { col: filter.col, type: set.type, ranges, values }
}

// A values filter's values as sorted, disjoint ranges of SQL literals (each a
// single value, until `lookupStatement` merges neighbors), and their type
// (null when there are none). Sorted as SQLite compares them: numbers
// numerically, text bytewise, i.e. in UTF-8 (code point) order, which isn't
// JS's UTF-16 order. Numbers that can't match finite stats (NaN, ±Infinity)
// are dropped, but still make the type check apply. Null for values of mixed
// (or other) types: one of them mismatches any row group's stats type, so
// every row group passes.
interface ValueSet {
  type: 'text' | 'number' | null
  ranges: readonly (readonly [string, string])[]
}

const utf8 = new TextEncoder()

function valueSet(values: readonly unknown[]): ValueSet | null {
  if (values.length === 0) return { type: null, ranges: [] }
  let literals: string[]
  if (values.every((v): v is string => typeof v === 'string')) {
    literals = [...new Set(values)]
      .map(v => ({ v, bytes: utf8.encode(v) }))
      .sort((a, b) => compareBytes(a.bytes, b.bytes))
      .map(({ v, bytes }) => textLiteral(v, bytes))
    return { type: 'text', ranges: literals.map(l => [l, l] as const) }
  }
  if (values.every((v): v is number => typeof v === 'number')) {
    // As in `predicates`' `number`: SQLite parses `String(v)` as it does `v`'s stats.
    literals = [...new Set(values.filter(Number.isFinite))].sort((a, b) => a - b).map(String)
    return { type: 'number', ranges: literals.map(l => [l, l] as const) }
  }
  return null
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const n = Math.min(a.length, b.length)
  for (let i = 0; i < n; i++) if (a[i] !== b[i]) return a[i]! - b[i]!
  return a.length - b.length
}

// A SQL text literal; as a blob cast when it holds a NUL, which SQL text can't.
function textLiteral(v: string, bytes: Uint8Array): string {
  if (!v.includes('\0')) return `'${v.replaceAll("'", "''")}'`
  return `CAST(X'${Array.from(bytes, x => x.toString(16).padStart(2, '0')).join('')}' AS TEXT)`
}

// SQL for the start of the first of `ranges` that ends at or after `lo`, or
// NULL if none does: a binary search, in log2(n) comparisons (and nesting
// depth; D1 caps an expression's depth at 100). A row group [lo, hi] holds a
// value of a range iff `hi >=` that start.
function search(lo: string, ranges: readonly (readonly [string, string])[]): string {
  const s = (a: number, b: number): string => {
    if (a === b) return a === ranges.length ? 'NULL' : ranges[a]![0]
    const m = (a + b) >> 1
    return `iif(${lo}<=${ranges[m]![1]},${s(a, m)},${s(m + 1, b)})`
  }
  return s(0, ranges.length)
}
