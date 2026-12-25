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
// all of its row groups; a reader needs no completeness check. A lookup is one
// statement for all of a segment's keys: the files rows, LEFT JOINed to the
// row groups the request's predicates could select (a hit with none reads
// nothing). The predicates are evaluated in SQL over each row group's `stats`
// JSON and select a superset of what `fetchShardData`'s own pruning selects,
// which runs again on the result.

import {
  fingerprint,
  indexEntry,
  syntheticMetadata,
  type IndexSchema,
  type IndexedFile,
  type IndexedRowGroup,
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
   * 2 MB). Default 512 KiB. */
  fillChunkBytes?: number
}

const DEFAULT_FILES_TABLE = 'pyramid_rg_files'
const DEFAULT_SCHEMAS_TABLE = 'pyramid_rg_schemas'
const DEFAULT_ROW_GROUPS_TABLE = 'pyramid_row_groups'
const DEFAULT_FILL_CHUNK_BYTES = 512 * 1024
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
    const binds: unknown[] = [this.scope, JSON.stringify(keys)]
    const preds = predicates(query, binds)
    const sql =
      `SELECT f.key, f.etag, f.size, f.schema_fp, r.rg, r.row_start, r.num_rows, r.stats, r.chunks\n` +
      `FROM ${this.files} f\n` +
      `LEFT JOIN ${this.rowGroups} r ON r.scope = f.scope AND r.key = f.key` +
      preds.map(p => `\n  AND ${p}`).join('') + '\n' +
      `WHERE f.scope = ?1 AND f.key IN (SELECT value FROM json_each(?2))`
    return { sql, binds }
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
    const entry = indexEntry(file.metadata, this.opts.statsCols)
    if (entry === null) return
    const batch = this.db.batch?.bind(this.db)
    if (batch === undefined) throw new Error('D1RowGroupIndex.fill: needs `db.batch` (a fill must be one transaction)')
    const fp = await fingerprint(entry.schemaJson)
    const stmts: D1PreparedStatement[] = [
      this.db.prepare(`DELETE FROM ${this.rowGroups} WHERE scope = ?1 AND key = ?2`).bind(this.scope, key),
      this.db.prepare(`INSERT OR IGNORE INTO ${this.schemas} (fp, schema) VALUES (?1, ?2)`).bind(fp, entry.schemaJson),
    ]
    const insert =
      `INSERT INTO ${this.rowGroups} (scope, key, rg, row_start, num_rows, stats, chunks)\n` +
      `SELECT ?1, ?2, json_extract(j.value, '$[0]'), json_extract(j.value, '$[1]'), json_extract(j.value, '$[2]'),\n` +
      `  json_extract(j.value, '$[3]'), json_extract(j.value, '$[4]')\n` +
      `FROM json_each(?3) j`
    const limit = this.opts.fillChunkBytes ?? DEFAULT_FILL_CHUNK_BYTES
    let chunk: string[] = []
    let bytes = 0
    const flush = () => {
      if (chunk.length === 0) return
      stmts.push(this.db.prepare(insert).bind(this.scope, key, `[${chunk.join(',')}]`))
      chunk = []
      bytes = 0
    }
    for (const g of entry.rowGroups) {
      const json = JSON.stringify([g.rg, g.rowStart, g.numRows, g.stats, g.chunks])
      if (bytes > 0 && bytes + json.length > limit) flush()
      chunk.push(json)
      bytes += json.length + 1
    }
    flush()
    stmts.push(
      this.db.prepare(
        `INSERT OR REPLACE INTO ${this.files} (scope, key, etag, size, schema_fp, n_rgs, filled_at)\n` +
        `VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)`,
      ).bind(this.scope, key, file.etag, file.size, fp, entry.rowGroups.length, (this.opts.now ?? Date.now)()),
    )
    await batch(stmts)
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
// (numbered `?N`, so each is bound once). Each term passes a row group whose
// stats for the column are missing or of another type than the value, as
// `fetchShardData`'s pruning does; text compares bytewise (BINARY), the order
// parquet writers compute string stats in. Terms that would exceed D1's bind
// cap, or name a column a JSON path can't quote, are left out (selecting more
// row groups, never fewer).
function predicates(query: RowGroupQuery, binds: unknown[]): string[] {
  const out: string[] = []
  const bind = (v: unknown): string => {
    binds.push(v)
    return `?${binds.length}`
  }
  const bounds = (col: string, extra: number): [string, string] | null => {
    if (col.includes('"') || binds.length + 2 + extra > MAX_BINDS) return null
    return [
      `json_extract(r.stats, ${bind(`$."${col}"[0]`)})`,
      `json_extract(r.stats, ${bind(`$."${col}"[1]`)})`,
    ]
  }
  const num = (x: string) => `typeof(${x}) IN ('integer', 'real')`
  const kind = (x: string) => `(CASE typeof(${x}) WHEN 'real' THEN 'integer' ELSE typeof(${x}) END)`
  if (query.binCol !== undefined && query.range !== undefined) {
    const b = bounds(query.binCol, 2)
    if (b !== null) {
      const [lo, hi] = b
      const from = bind(query.range.from.getTime())
      const to = bind(query.range.to.getTime())
      out.push(`NOT (${num(lo)} AND ${num(hi)} AND (${hi} < ${from} OR ${lo} >= ${to}))`)
    }
  }
  for (const filter of query.filters ?? []) {
    if ('range' in filter) {
      const b = bounds(filter.col, 2)
      if (b === null) continue
      const [lo, hi] = b
      const min = bind(filter.range.min)
      const max = bind(filter.range.max)
      out.push(`NOT (${num(lo)} AND ${num(hi)} AND (${max} < ${lo} OR ${min} > ${hi}))`)
    } else {
      const b = bounds(filter.col, 1)
      if (b === null) continue
      const [lo, hi] = b
      const values = bind(JSON.stringify(filter.values))
      out.push(
        `(${lo} IS NULL OR ${hi} IS NULL OR EXISTS (SELECT 1 FROM json_each(${values}) v WHERE ` +
        `${kind('v.value')} <> ${kind(lo)} OR ${kind('v.value')} <> ${kind(hi)} OR (v.value >= ${lo} AND v.value <= ${hi})))`,
      )
    }
  }
  return out
}
