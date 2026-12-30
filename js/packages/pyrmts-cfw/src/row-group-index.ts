// `D1RowGroupIndex` — pyrmts' `RowGroupIndex` in D1: one row per parquet row
// group, so a Worker serves a shard without a `head`, a footer read or a
// footer decode. See ../../../../specs/done/d1-row-group-index.md.
//
//   pyramid_rg_files(scope, key, etag, size, schema_fp, n_rgs, filled_at)  PK (scope, key)
//   pyramid_rg_schemas(fp, schema)                                         PK fp
//   pyramid_row_groups(scope, key, rg, row_start, num_rows, stats, chunks) PK (scope, key, rg)
//
// `schema` is a shard's schema and per-column codecs (`IndexSchema`), shared
// by every shard with the same; `chunks` is a row group's column-chunk byte
// ranges (`CompactChunks`), `stats` its `{col: [min, max]}`.
//
// A fill is one `db.batch` (a transaction), so a files row exists only beside
// all of its row groups; a reader needs no completeness check. A fill can be
// built where the footer is (`rowGroupFill`; pyrmts' Python writer builds the
// same payload) and written with `put`. A lookup is one
// statement for all of a segment's keys: the files rows, LEFT JOINed to the
// row groups the request's predicates could select (a hit with none reads
// nothing). The predicates are evaluated in SQL over each row group's `stats`
// JSON and select a superset of what `fetchShardData`'s own pruning selects,
// which runs again on the result. They read each row group once, with no
// subquery per row group: D1 bills rows read, counting a subquery's rows too.

import {
  type ColumnFilter,
  fingerprint,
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
const DEFAULT_LOOKUP_SQL_BYTES = 90_000
// D1's cap on bound parameters per statement.
const MAX_BINDS = 100

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`
}

// Schemas by fingerprint. A fingerprint is a hash of the schema JSON, so one
// memo serves every index (and every scope) in the isolate.
const SCHEMAS = new Map<string, IndexSchema>()

interface LookupRow {
  key: string
  etag: string
  size: number
  schema_fp: string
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

  constructor(private readonly db: D1Like, private readonly opts: D1RowGroupIndexOptions = {}) {
    this.scope = opts.scope ?? ''
    this.files = quoteIdent(opts.filesTable ?? DEFAULT_FILES_TABLE)
    this.schemas = quoteIdent(opts.schemasTable ?? DEFAULT_SCHEMAS_TABLE)
    this.rowGroups = quoteIdent(opts.rowGroupsTable ?? DEFAULT_ROW_GROUPS_TABLE)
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
    ]
  }

  /** The lookup statement for `keys` and `query`: its SQL and binds. */
  lookupStatement(keys: readonly string[], query: RowGroupQuery): { sql: string; binds: unknown[] } {
    const filters = query.filters ?? []
    const sets = filters.map(f => 'values' in f ? valueSet(f.values) : null)
    const limit = this.opts.lookupSqlBytes ?? DEFAULT_LOOKUP_SQL_BYTES
    for (;;) {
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

  async lookup(keys: readonly string[], query: RowGroupQuery): Promise<Map<string, IndexedFile>> {
    const hits = new Map<string, IndexedFile>()
    if (keys.length === 0) return hits
    const { sql, binds } = this.lookupStatement(keys, query)
    const { results } = await this.db.prepare(sql).bind(...binds).all<LookupRow>()
    const byKey = new Map<string, { file: LookupRow; groups: IndexedRowGroup[] }>()
    for (const row of results) {
      let entry = byKey.get(row.key)
      if (entry === undefined) {
        entry = { file: row, groups: [] }
        byKey.set(row.key, entry)
      }
      if (row.rg !== null) {
        entry.groups.push({
          rg: row.rg,
          rowStart: row.row_start!,
          numRows: row.num_rows!,
          stats: JSON.parse(row.stats!) as IndexedRowGroup['stats'],
          chunks: JSON.parse(row.chunks!) as IndexedRowGroup['chunks'],
        })
      }
    }
    await this.loadSchemas([...new Set([...byKey.values()].map(e => e.file.schema_fp))])
    for (const [key, { file, groups }] of byKey) {
      // A schema row gone (pruned under a live files row) is a miss.
      const schema = SCHEMAS.get(file.schema_fp)
      if (schema === undefined) continue
      groups.sort((a, b) => a.rg - b.rg)
      try {
        hits.set(key, { etag: file.etag, size: file.size, metadata: syntheticMetadata(schema, groups) })
      } catch (e) {
        this.onError(e, 'lookup', [key])
      }
    }
    return hits
  }

  private async loadSchemas(fps: string[]): Promise<void> {
    const missing = fps.filter(fp => !SCHEMAS.has(fp))
    if (missing.length === 0) return
    const { results } = await this.db
      .prepare(`SELECT fp, schema FROM ${this.schemas} WHERE fp IN (SELECT value FROM json_each(?1))`)
      .bind(JSON.stringify(missing))
      .all<{ fp: string; schema: string }>()
    for (const { fp, schema } of results) SCHEMAS.set(fp, JSON.parse(schema) as IndexSchema)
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
   * writer decided. Throws when `fill.fp` isn't the schema's fingerprint. */
  async put(fill: RowGroupFill): Promise<void> {
    const batch = this.db.batch?.bind(this.db)
    if (batch === undefined) throw new Error('D1RowGroupIndex.put: needs `db.batch` (a fill must be one transaction)')
    if (await fingerprint(fill.schema) !== fill.fp) {
      throw new Error(`D1RowGroupIndex.put: ${fill.key}: fp ${fill.fp} isn't the schema's fingerprint`)
    }
    await batch(this.fillStatements(fill).map(({ sql, binds }) => this.db.prepare(sql).bind(...binds)))
  }

  /** A fill's statements, in order: the files row and row groups deleted,
   * the schema inserted if new, the row groups inserted (one statement per
   * `fill.rowGroups` element), the files row inserted. Run as one batch (D1
   * runs a binding's batch as a transaction). Were they run one at a time,
   * a reader would still never see a files row without all its row groups:
   * the files row goes first and comes back last. */
  fillStatements(fill: RowGroupFill): { sql: string; binds: unknown[] }[] {
    const insert =
      `INSERT INTO ${this.rowGroups} (scope, key, rg, row_start, num_rows, stats, chunks)\n` +
      `SELECT ?1, ?2, json_extract(j.value, '$[0]'), json_extract(j.value, '$[1]'), json_extract(j.value, '$[2]'),\n` +
      `  json_extract(j.value, '$[3]'), json_extract(j.value, '$[4]')\n` +
      `FROM json_each(?3) j`
    return [
      { sql: `DELETE FROM ${this.files} WHERE scope = ?1 AND key = ?2`, binds: [this.scope, fill.key] },
      { sql: `DELETE FROM ${this.rowGroups} WHERE scope = ?1 AND key = ?2`, binds: [this.scope, fill.key] },
      { sql: `INSERT OR IGNORE INTO ${this.schemas} (fp, schema) VALUES (?1, ?2)`, binds: [fill.fp, fill.schema] },
      ...fill.rowGroups.map(json => ({ sql: insert, binds: [this.scope, fill.key, json] })),
      {
        sql:
          `INSERT OR REPLACE INTO ${this.files} (scope, key, etag, size, schema_fp, n_rgs, filled_at)\n` +
          `VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)`,
        binds: [this.scope, fill.key, fill.etag, fill.size, fill.fp, fill.nRgs, fill.filledAt],
      },
    ]
  }

  async drop(keys: readonly string[]): Promise<void> {
    if (keys.length === 0) return
    const json = JSON.stringify(keys)
    // Files rows first: without a batch, a reader between the two deletes
    // sees a miss, never a files row missing its row groups.
    const stmts = [
      this.db.prepare(`DELETE FROM ${this.files} WHERE scope = ?1 AND key IN (SELECT value FROM json_each(?2))`).bind(this.scope, json),
      this.db.prepare(`DELETE FROM ${this.rowGroups} WHERE scope = ?1 AND key IN (SELECT value FROM json_each(?2))`).bind(this.scope, json),
    ]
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
