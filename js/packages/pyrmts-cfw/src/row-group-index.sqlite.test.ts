// D1RowGroupIndex against a real SQLite engine (`node:sqlite`), with the real
// DDL: rows served through it equal the footer path's, a hit reads only the
// row groups SQL selects, fills are atomic, and the lookup seeks the primary
// keys.

import type { DatabaseSync } from 'node:sqlite'
import { parquetWriteBuffer } from 'hyparquet-writer'
import { fetchShardData, memRowGroupIndex, memStorage, parquetBackend, rowGroupFill, syntheticMetadata, type FetchOptions, type FetchSegment, type IndexedFile, type IndexedRowGroup, type IndexSchema, type RowGroupFill, type RowGroupIndex, type Storage, type Tier } from 'pyrmts'
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import type { D1Like, D1PreparedStatement } from './d1.js'
import { D1ShardIndex } from './shard-index.js'
import { D1RowGroupIndex, type FillWrites } from './row-group-index.js'

// See shard-index.sqlite.test.ts: load `node:sqlite` outside Vite's resolver.
const { DatabaseSync: SqliteDatabase } = process.getBuiltinModule('node:sqlite')

type Bind = string | number | null

// `D1Like` over `node:sqlite`; `batch` is a transaction, as in D1, and
// returns each statement's rows (`results`) or write count (`meta.changes`).
// Records each statement read (sql, binds), batched or not, and each batch's
// statement count.
function sqliteD1(db: DatabaseSync) {
  const selects: { sql: string; binds: Bind[] }[] = []
  const batches: number[] = []
  const reads = new WeakMap<D1PreparedStatement, () => boolean>()
  const d1: D1Like = {
    prepare(sql: string) {
      let binds: Bind[] = []
      const stmt: D1PreparedStatement = {
        bind(...values: unknown[]) {
          binds = values as Bind[]
          return stmt
        },
        async all<T>() {
          selects.push({ sql, binds })
          return { results: db.prepare(sql).all(...binds) as T[] }
        },
        async run() {
          const { changes } = db.prepare(sql).run(...binds)
          return { success: true, meta: { changes: Number(changes) } }
        },
      }
      reads.set(stmt, () => db.prepare(sql).columns().length > 0)
      return stmt
    },
    async batch(statements: D1PreparedStatement[]) {
      batches.push(statements.length)
      db.exec('BEGIN')
      try {
        const results: unknown[] = []
        for (const s of statements) results.push(reads.get(s)!() ? await s.all() : await s.run!())
        db.exec('COMMIT')
        return results
      } catch (e) {
        db.exec('ROLLBACK')
        throw e
      }
    },
  }
  return { d1, selects, batches }
}

const BASE = Date.parse('2026-01-01T00:00:00Z')
const MIN = 60_000
const RG_MS = 2500 * MIN

// 10,000 rows in 4 row groups of 2500 (as in pyrmts' row-group-index.test.ts).
// Every column ascends, so with ≥ 8 row groups (`rowGroupSize` ≤ 1250) each
// is fenced.
function shard(scale = 1, tsType: 'INT64' | 'TIMESTAMP' = 'INT64', rowGroupSize = 2500): Uint8Array {
  const ts: bigint[] = []
  const station: string[] = []
  const device: number[] = []
  const value: number[] = []
  for (let i = 0; i < 10_000; i++) {
    ts.push(BigInt(BASE + i * MIN))
    station.push(`s${i.toString().padStart(5, '0')}`)
    device.push(i)
    value.push(i * scale)
  }
  return new Uint8Array(parquetWriteBuffer({
    columnData: [
      { name: 'ts', type: tsType, data: ts },
      { name: 'station_id', type: 'STRING', data: station },
      { name: 'device_id', type: 'INT32', data: device },
      { name: 'value', type: 'INT32', data: value },
    ],
    rowGroupSize,
    statistics: true,
  }))
}

const KEY = 'a/1h/p1d/2026-01-01.parquet'

type Query = Pick<FetchOptions, 'binCol' | 'range' | 'filters'>
const range = (from: number, to: number) => ({ binCol: 'ts', range: { from: new Date(from), to: new Date(to) } })

// Every 4th row of row groups 1 and 3.
const MANY = [2500, 7500].flatMap(start => Array.from({ length: 625 }, (_, i) => start + 4 * i))

// [name, query, row groups SQL selects]
const QUERIES: [string, Query, number[]][] = [
  ['everything', {}, [0, 1, 2, 3]],
  ['a bin range inside one row group', range(BASE + 2 * RG_MS + 600 * MIN, BASE + 2 * RG_MS + 700 * MIN), [2]],
  ['a bin range spanning row groups 1-2', range(BASE + RG_MS + 2000 * MIN, BASE + 2 * RG_MS + 100 * MIN), [1, 2]],
  ['a bin range ending at a row group\'s first ts', range(BASE, BASE + RG_MS), [0]],
  ['a bin range past the shard', range(BASE + 5 * RG_MS, BASE + 6 * RG_MS), []],
  ['string values', { filters: [{ col: 'station_id', values: ['s00007', 's07600'] }] }, [0, 3]],
  ['numeric values', { filters: [{ col: 'device_id', values: [2600, 9999] }] }, [1, 3]],
  ['numeric values against string stats', { filters: [{ col: 'station_id', values: [7] }] }, [0, 1, 2, 3]],
  ['a numeric range', { filters: [{ col: 'device_id', range: { min: 4000, max: 5100 } }] }, [1, 2]],
  ['unsorted, repeated values', { filters: [{ col: 'device_id', values: [9999, 2600, 9999] }] }, [1, 3]],
  ['values at row groups\' bounds', { filters: [{ col: 'device_id', values: [2499, 7500] }] }, [0, 3]],
  ['a value with a quote', { filters: [{ col: 'station_id', values: ["s'", 's02500'] }] }, [1]],
  ['a value with a NUL', { filters: [{ col: 'station_id', values: ['s\0', 's02500'] }] }, [1]],
  ['a non-finite value', { filters: [{ col: 'device_id', values: [NaN, 5000] }] }, [2]],
  ['values of mixed types', { filters: [{ col: 'station_id', values: ['s00007', 7] as unknown as string[] }] }, [0, 1, 2, 3]],
  ['1,250 string values', { filters: [{ col: 'station_id', values: MANY.map(i => `s${i.toString().padStart(5, '0')}`) }] }, [1, 3]],
  ['1,250 numeric values', { filters: [{ col: 'device_id', values: MANY }] }, [1, 3]],
  ['values matching nothing', { filters: [{ col: 'station_id', values: ['zzz'] }] }, []],
  ['empty values', { filters: [{ col: 'station_id', values: [] }] }, []],
  ['a column the shard lacks', { filters: [{ col: 'nope', values: ['x'] }] }, [0, 1, 2, 3]],
  ['a bin range and a filter', {
    ...range(BASE, BASE + 3 * RG_MS),
    filters: [{ col: 'device_id', range: { min: 7000, max: 7001 } }],
  }, [2]],
]

interface Calls { head: number; ranges: (string | undefined)[] }

function counting(inner: Storage): { storage: Storage; calls: Calls } {
  const calls: Calls = { head: 0, ranges: [] }
  const storage: Storage = {
    ...inner,
    async head(key) { calls.head++; return inner.head(key) },
    async getRange(key, start, end, opts) {
      calls.ranges.push(opts?.ifMatch)
      return inner.getRange(key, start, end, opts)
    },
  }
  return { storage, calls }
}

let db: DatabaseSync
beforeEach(() => {
  db = new SqliteDatabase(':memory:')
  // D1's limits: a statement's SQL is at most 100 KB, its expression tree at
  // most 100 deep. (`limits` is newer than this @types/node.)
  const { limits } = db as unknown as { limits: Record<'sqlLength' | 'exprDepth', number> }
  limits.sqlLength = 100_000
  limits.exprDepth = 100
  for (const sql of D1RowGroupIndex.schemaSql()) db.exec(sql)
})
afterEach(() => db.close())

async function setup(bytes = shard()) {
  const data = new Map<string, Uint8Array>()
  const inner = memStorage(data)
  await inner.put(KEY, bytes)
  const { d1, selects, batches } = sqliteD1(db)
  const errors: [string, string, string[]][] = []
  const index = new D1RowGroupIndex(d1, {
    onError: (e, phase, keys) => errors.push([phase, e instanceof Error ? e.constructor.name : String(e), [...keys]]),
    now: () => 1234,
  })
  const { storage, calls } = counting(inner)
  return { data, inner, storage, calls, d1, selects, batches, index, errors }
}

// The row groups of a hit (device_id's min is 2,500 × rg).
const rgsOf = (hit: IndexedFile): number[] =>
  hit.metadata.row_groups.map(g => Number(g.columns[2]!.meta_data!.statistics!.min_value) / 2500)

// The footer path's `IndexedFile` for `KEY` (what it hands `fill`).
async function indexedFile(storage: Storage): Promise<IndexedFile> {
  let file: IndexedFile | undefined
  const capture: RowGroupIndex = {
    async lookup() { return new Map() },
    async fill(_key, f) { file = f },
    async drop() {},
  }
  await fetchShardData(storage, KEY, { rowGroupIndex: capture })
  return file!
}

const count = (table: string): number =>
  (db.prepare(`SELECT count(*) AS n FROM ${table}`).get() as { n: number }).n

describe('D1RowGroupIndex.schemaSql', () => {
  test('four WITHOUT ROWID tables', () => {
    expect(D1RowGroupIndex.schemaSql({ scope: 'x' }).map(s => s.split('\n'))).toEqual([
      [
        'CREATE TABLE IF NOT EXISTS "pyramid_rg_files" (',
        '  scope TEXT NOT NULL,',
        '  key TEXT NOT NULL,',
        '  etag TEXT NOT NULL,',
        '  size INTEGER NOT NULL,',
        '  schema_fp TEXT NOT NULL,',
        '  n_rgs INTEGER NOT NULL,',
        '  filled_at INTEGER NOT NULL,',
        '  PRIMARY KEY (scope, key)',
        ') WITHOUT ROWID',
      ],
      [
        'CREATE TABLE IF NOT EXISTS "pyramid_rg_schemas" (',
        '  fp TEXT NOT NULL PRIMARY KEY,',
        '  schema TEXT NOT NULL',
        ') WITHOUT ROWID',
      ],
      [
        'CREATE TABLE IF NOT EXISTS "pyramid_row_groups" (',
        '  scope TEXT NOT NULL,',
        '  key TEXT NOT NULL,',
        '  rg INTEGER NOT NULL,',
        '  row_start INTEGER NOT NULL,',
        '  num_rows INTEGER NOT NULL,',
        '  stats TEXT NOT NULL,',
        '  chunks TEXT NOT NULL,',
        '  PRIMARY KEY (scope, key, rg)',
        ') WITHOUT ROWID',
      ],
      [
        'CREATE TABLE IF NOT EXISTS "pyramid_rg_fences" (',
        '  scope TEXT NOT NULL,',
        '  key TEXT NOT NULL,',
        '  etag TEXT NOT NULL,',
        '  col TEXT NOT NULL,',
        '  lo NOT NULL,',
        '  rg INTEGER NOT NULL,',
        '  PRIMARY KEY (scope, key, etag, col, lo, rg)',
        ') WITHOUT ROWID',
      ],
    ])
  })
})

describe('D1RowGroupIndex', () => {
  test('a fill is one batch: schema, row groups, files row', async () => {
    const { inner, index, batches } = await setup()
    await index.fill(KEY, await indexedFile(inner))
    const etag = (await inner.head(KEY))!.etag
    expect(batches).toEqual([4])   // schema, row groups, row groups past n_rgs, files row
    expect(db.prepare('SELECT scope, key, etag, size, n_rgs, filled_at FROM pyramid_rg_files').all()).toEqual([
      { scope: '', key: KEY, etag, size: (await inner.head(KEY))!.size, n_rgs: 4, filled_at: 1234 },
    ])
    expect(db.prepare('SELECT rg, row_start, num_rows, stats FROM pyramid_row_groups ORDER BY rg').all()).toEqual(
      [0, 1, 2, 3].map(rg => ({
        rg,
        row_start: rg * 2500,
        num_rows: 2500,
        stats: JSON.stringify({
          ts: [BASE + rg * RG_MS, BASE + (rg * 2500 + 2499) * MIN],
          station_id: [`s${(rg * 2500).toString().padStart(5, '0')}`, `s${(rg * 2500 + 2499).toString().padStart(5, '0')}`],
          device_id: [rg * 2500, rg * 2500 + 2499],
          value: [rg * 2500, rg * 2500 + 2499],
        }),
      })),
    )
    // Chunks and the schema row are stored as the core encodes them.
    const mem = memRowGroupIndex()
    await fetchShardData(inner, KEY, { rowGroupIndex: mem })
    const { entry } = mem.entries.get(KEY)!
    expect(db.prepare('SELECT rg, chunks FROM pyramid_row_groups ORDER BY rg').all()).toEqual(
      entry.rowGroups.map(g => ({ rg: g.rg, chunks: JSON.stringify(g.chunks) })),
    )
    expect(db.prepare('SELECT schema FROM pyramid_rg_schemas').all()).toEqual([{ schema: entry.schemaJson }])
  })

  test('a small fillChunkBytes splits the row-group INSERT, same rows', async () => {
    const { inner, d1 } = await setup()
    const big = new D1RowGroupIndex(d1)
    await fetchShardData(inner, KEY, { rowGroupIndex: big })
    const rows = db.prepare('SELECT * FROM pyramid_row_groups ORDER BY rg').all()
    db.exec('DELETE FROM pyramid_row_groups; DELETE FROM pyramid_rg_files')
    const { d1: d1b, batches } = sqliteD1(db)
    await new D1RowGroupIndex(d1b, { fillChunkBytes: 1 }).fill(KEY, await indexedFile(inner))
    expect(batches).toEqual([1 + 4 + 1 + 1])
    expect(db.prepare('SELECT * FROM pyramid_row_groups ORDER BY rg').all()).toEqual(rows)
  })

  test.each(QUERIES)('%s: SQL selects row groups %j; rows equal the footer path\'s', async (_name, query, rgs) => {
    const { inner, storage, calls, index, errors } = await setup()
    const footerRows = await fetchShardData(inner, KEY, query)
    await fetchShardData(inner, KEY, { rowGroupIndex: index })   // fill
    expect(rgsOf((await index.lookup([KEY], query)).get(KEY)!)).toEqual(rgs)
    const rows = await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index })
    expect(rows).toEqual(footerRows)
    expect(calls.head).toBe(0)
    if (rgs.length === 0) expect(calls.ranges).toEqual([])
    expect(errors).toEqual([])
  })

  // A TIMESTAMP-typed bin column: hyparquet decodes its stats to `Date`; the
  // index keeps them as ms, so SQL prunes it as it does an INT64 one.
  test.each(QUERIES.filter(([, q]) => q.binCol !== undefined))('TIMESTAMP ts, %s: SQL selects row groups %j', async (_name, query, rgs) => {
    const { inner, storage, calls, index, errors } = await setup(shard(1, 'TIMESTAMP'))
    const footerRows = await fetchShardData(inner, KEY, query)
    await fetchShardData(inner, KEY, { rowGroupIndex: index })   // fill
    expect(rgsOf((await index.lookup([KEY], query)).get(KEY)!)).toEqual(rgs)
    const rows = await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index })
    expect(rows).toEqual(footerRows)
    expect(calls.head).toBe(0)
    expect(errors).toEqual([])
  })

  test('a hit reads data ranges only, each with If-Match', async () => {
    const { inner, storage, calls, index } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    const etag = (await inner.head(KEY))!.etag
    await fetchShardData(storage, KEY, { ...QUERIES[1]![1], rowGroupIndex: index })
    expect(calls.head).toBe(0)
    expect(calls.ranges).toEqual(calls.ranges.map(() => etag))
    expect(calls.ranges.length).toBeGreaterThan(0)
  })

  test('put writes a precomputed fill, as fill does', async () => {
    const { inner, d1, index } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    const tables = ['pyramid_rg_files', 'pyramid_rg_schemas', 'pyramid_row_groups']
    const dump = () => tables.map(t => db.prepare(`SELECT * FROM ${t}`).all())
    const filled = dump()
    db.exec('DELETE FROM pyramid_rg_files; DELETE FROM pyramid_rg_schemas; DELETE FROM pyramid_row_groups')
    const file = await indexedFile(inner)
    const fill = (await rowGroupFill(KEY, file, { now: () => 1234 }))!
    await new D1RowGroupIndex(d1).put(fill)
    expect(dump()).toEqual(filled)
  })

  test('put refuses a fill whose fp isn\'t its schema\'s', async () => {
    const { inner, d1, batches } = await setup()
    const file = await indexedFile(inner)
    const fill = (await rowGroupFill(KEY, file))!
    const err = await new D1RowGroupIndex(d1).put({ ...fill, fp: '0000000000000000' }).catch(e => e)
    expect([err.message, batches]).toEqual([`D1RowGroupIndex.put: ${KEY}: fp 0000000000000000 isn't the schema's fingerprint`, []])
  })

  test('a rewritten shard conflicts, falls back, and refills with the new etag', async () => {
    const { inner, storage, index, errors } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    await inner.put(KEY, shard(2))
    const etag2 = (await inner.head(KEY))!.etag
    const rows = await fetchShardData(storage, KEY, { filters: [{ col: 'device_id', values: [3] }], rowGroupIndex: index })
    expect([rows.length, rows[3]]).toEqual([2500, { ts: BASE + 3 * MIN, station_id: 's00003', device_id: 3, value: 6 }])
    expect(errors).toEqual([['read', 'EtagConflict', [KEY]]])
    expect(db.prepare('SELECT etag FROM pyramid_rg_files').all()).toEqual([{ etag: etag2 }])
    expect(count('pyramid_row_groups')).toBe(4)
  })

  test('row groups without a files row are a miss', async () => {
    const { inner, index } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    db.exec('DELETE FROM pyramid_rg_files')
    expect([...(await index.lookup([KEY], {})).keys()]).toEqual([])
  })

  test('drop deletes a key\'s files row and row groups', async () => {
    const { inner, index } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    await index.drop([KEY])
    expect([count('pyramid_rg_files'), count('pyramid_row_groups'), count('pyramid_rg_schemas')]).toEqual([0, 0, 1])
  })

  test('one lookup statement per segment', async () => {
    const { inner, d1, selects } = await setup()
    const keys = ['k0.parquet', 'k1.parquet', 'k2.parquet']
    for (const [i, k] of keys.entries()) await inner.put(k, shard(i + 1))
    const index = new D1RowGroupIndex(d1)
    const tier: Tier = { name: 't', bin: '1h', shards: ['1d'] }
    const seg: FetchSegment = { from: new Date(0), to: new Date(0), shardTier: tier, keys }
    const backend = parquetBackend(inner, undefined, { rowGroupIndex: index })
    const opts = { filters: [{ col: 'device_id', values: [5] }] }
    const cold = await backend.fetchSegment(seg, opts)
    const warm = await backend.fetchSegment(seg, opts)
    expect(warm).toEqual(cold)
    // Cold: one lookup (all misses), then fills; warm: one lookup (all hits).
    const lookups = selects.filter(s => s.sql.startsWith('SELECT f.key'))
    expect(lookups.map(s => JSON.parse(s.binds[1] as string))).toEqual([keys, keys])
  })

  // D1 bills rows read, and counts each row a subquery scans: a subquery run
  // per row group (e.g. over a values filter's `json_each`) multiplies the
  // shard's row groups by its rows. The keys' `json_each` runs once.
  test('the lookup seeks both primary keys, with no subquery per row group', async () => {
    const { inner, index } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    const { sql, binds } = index.lookupStatement([KEY, 'other.parquet'], {
      ...range(BASE, BASE + RG_MS),
      filters: [{ col: 'station_id', values: MANY.map(String) }, { col: 'device_id', range: { min: 0, max: 1 } }],
    })
    const plan = (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...binds as Bind[]) as { detail: string }[]).map(r => r.detail)
    expect(plan).toEqual([
      'SEARCH f USING PRIMARY KEY (scope=? AND key=?)',
      'LIST SUBQUERY 1',
      'SCAN json_each VIRTUAL TABLE INDEX 1:',
      'SEARCH r USING PRIMARY KEY (scope=? AND key=?) LEFT-JOIN',
    ])
  })

  // U+FFFF is before U+10000 in UTF-8 (SQLite's BINARY) order, after it in
  // UTF-16 (JS's). The values' search must order them as SQLite does.
  test('text values are searched in UTF-8 order', async () => {
    const { d1 } = await setup()
    const index = new D1RowGroupIndex(d1)
    const [a, b] = ['\uffff', '\u{10000}']
    db.exec(`INSERT INTO pyramid_rg_files VALUES ('', 'k', 'e', 1, 'fp', 2, 0)`)
    const insert = db.prepare(`INSERT INTO pyramid_row_groups VALUES ('', 'k', ?, 0, 1, ?, '[]')`)
    insert.run(0, JSON.stringify({ c: [a, a] }))
    insert.run(1, JSON.stringify({ c: [b, b] }))
    const select = (values: string[]): number[] => {
      const { sql, binds } = index.lookupStatement(['k'], { filters: [{ col: 'c', values }] })
      return (db.prepare(sql).all(...binds as Bind[]) as { rg: number }[]).map(r => r.rg)
    }
    expect([select([a]), select([b]), select([a, b]), select([b, a])]).toEqual([[0], [1], [0, 1], [0, 1]])
  })

  // Past `lookupSqlBytes`, the largest values filter's neighbors are merged
  // into ranges, halving them until the statement fits (a superset; still one
  // statement, so still one read of the shard's row groups); a filter that
  // can't fit as one range is left out.
  test('values too long for one statement are merged into ranges', async () => {
    const { inner, storage, calls, d1 } = await setup()
    const query = { filters: [{ col: 'station_id', values: ['s07601', 's00007', 's07600', 's00008'] }] }
    const footerRows = await fetchShardData(inner, KEY, query)
    await fetchShardData(inner, KEY, { rowGroupIndex: new D1RowGroupIndex(d1) })   // fill
    const at = (lookupSqlBytes?: number) => new D1RowGroupIndex(d1, { lookupSqlBytes })
    const limits: (number | undefined)[] = [undefined]
    const bytes = [at().lookupStatement([KEY], query).sql.length]
    for (let i = 0; i < 3; i++) {
      limits.push(bytes.at(-1)! - 1)
      bytes.push(at(limits.at(-1)).lookupStatement([KEY], query).sql.length)
    }
    expect(bytes.map((n, i) => i === 0 || n < bytes[i - 1]!)).toEqual([true, true, true, true])
    // 4 values, then [s00007, s00008] and [s07600, s07601], then one range, then none.
    const selected = await Promise.all(limits.map(async n => rgsOf((await at(n).lookup([KEY], query)).get(KEY)!)))
    expect(selected).toEqual([[0, 3], [0, 3], [0, 1, 2, 3], [0, 1, 2, 3]])
    expect(await fetchShardData(storage, KEY, { ...query, rowGroupIndex: at(limits[1]) })).toEqual(footerRows)
    expect(calls.head).toBe(0)
  })

  test('pruneOrphans drops keys no shard row references, then unreferenced schemas', async () => {
    const { inner, d1, index } = await setup()
    for (const sql of D1ShardIndex.schemaSql()) db.exec(sql)
    const other = 'a/1h/p1d/2026-01-02.parquet'
    await inner.put(other, shard(3))
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    await fetchShardData(inner, other, { rowGroupIndex: index })
    const shards = new D1ShardIndex(d1)
    await shards.recordShard({
      pyramidName: 'a', tier: '1h', shardDur: '1d',
      periodStart: new Date(BASE), periodEnd: new Date(BASE + 86_400_000), key: KEY,
    })
    expect(await index.pruneOrphans()).toEqual([other])
    expect(db.prepare('SELECT DISTINCT key FROM pyramid_row_groups').all()).toEqual([{ key: KEY }])
    expect(count('pyramid_rg_schemas')).toBe(1)
    db.exec('DELETE FROM pyramid_shards')
    expect(await index.pruneOrphans()).toEqual([KEY])
    expect([count('pyramid_rg_files'), count('pyramid_row_groups'), count('pyramid_rg_schemas')]).toEqual([0, 0, 0])
  })
})

// Fences (`fences: true`, specs/done/row-group-fences.md): a sorted shard's row
// groups are seeked, not scanned; lookups select exactly what scans do.
describe('D1RowGroupIndex fences', () => {
  // 40 row groups of 250 rows; every column is fenced.
  const RG = 250
  const fenced = () => setup(shard(1, 'INT64', RG))
  const station = (i: number) => `s${i.toString().padStart(5, '0')}`
  const rgsOf250 = (hit: IndexedFile): number[] =>
    hit.metadata.row_groups.map(g => Number(g.columns[2]!.meta_data!.statistics!.min_value) / RG)
  const all = Array.from({ length: 40 }, (_, i) => i)
  const many = MANY.map(station)

  // [name, query, row groups selected]
  const FENCE_QUERIES: [string, Query, number[]][] = [
    ['one station', { filters: [{ col: 'station_id', values: ['s01234'] }] }, [4]],
    ['stations in 3 row groups', { filters: [{ col: 'station_id', values: ['s09999', 's00007', 's05000'] }] }, [0, 20, 39]],
    ['3 values in one row group (overlapping spans)', { filters: [{ col: 'station_id', values: ['s01000', 's01001', 's01249'] }] }, [4]],
    ['values at a row-group boundary', { filters: [{ col: 'device_id', values: [249, 250] }] }, [0, 1]],
    ['a numeric range', { filters: [{ col: 'device_id', range: { min: 1000, max: 1600 } }] }, [4, 5, 6]],
    ['an inverted range', { filters: [{ col: 'device_id', range: { min: 1600, max: 1000 } }] }, []],
    ['a bin range (no filters)', range(BASE + 1000 * MIN, BASE + 1250 * MIN), [4]],
    ['a bin range and a filter (the filter is seeked)', { ...range(BASE, BASE + 10_000 * MIN), filters: [{ col: 'device_id', values: [7777] }] }, [31]],
    ['values above the shard', { filters: [{ col: 'station_id', values: ['zzz'] }] }, []],
    ['values below the shard', { filters: [{ col: 'station_id', values: ['a'] }] }, []],
    ['a NaN value among numbers', { filters: [{ col: 'device_id', values: [NaN, 5000] }] }, [20]],
    ['16 values, too many ranges for 40 row groups: scanned', { filters: [{ col: 'device_id', values: Array.from({ length: 16 }, (_, i) => i * 600) }] }, [0, 2, 4, 7, 9, 12, 14, 16, 19, 21, 24, 26, 28, 31, 33, 36]],
    // The seek form, with its predicates twice, is too long for one
    // statement: scanned, with the predicates a scan has.
    ['1,250 values: scanned', { filters: [{ col: 'station_id', values: many }] }, [...all.slice(10, 20), ...all.slice(30, 40)]],
    ['numeric values against string stats: scanned', { filters: [{ col: 'station_id', values: [7] }] }, all],
    ['values of mixed types: scanned', { filters: [{ col: 'station_id', values: ['s00007', 7] as unknown as string[] }] }, all],
    ['an infinite range bound: scanned', { filters: [{ col: 'device_id', range: { min: -Infinity, max: 300 } }] }, [0, 1]],
    ['empty values', { filters: [{ col: 'station_id', values: [] }] }, []],
    ['a first filter on a column the shard lacks: scanned', { filters: [{ col: 'nope', values: ['x'] }, { col: 'station_id', values: ['s01234'] }] }, [4]],
  ]

  test.each(FENCE_QUERIES)('%s: selects the row groups a scan does; rows equal the footer path\'s', async (_name, query, rgs) => {
    const { inner, storage, calls, d1, errors } = await fenced()
    const index = new D1RowGroupIndex(d1, { fences: true, onError: e => errors.push(['?', String(e), []]) })
    const footerRows = await fetchShardData(inner, KEY, query)
    await fetchShardData(inner, KEY, { rowGroupIndex: index })   // fill
    const hit = (await index.lookup([KEY], query)).get(KEY)!
    expect(rgsOf250(hit)).toEqual(rgs)
    expect(hit).toEqual((await new D1RowGroupIndex(d1).lookup([KEY], query)).get(KEY))
    expect(await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index })).toEqual(footerRows)
    expect(calls.head).toBe(0)
    expect(errors).toEqual([])
  })

  test('a fill writes each sorted column\'s fences, keyed by the etag, in the fill\'s batch', async () => {
    const { inner, d1, batches } = await fenced()
    await new D1RowGroupIndex(d1, { fences: true }).fill(KEY, await indexedFile(inner))
    const etag = (await inner.head(KEY))!.etag
    expect(batches).toEqual([7])   // schema, row groups, 2 row-group and 2 fence deletes, fences, files row
    expect(db.prepare('SELECT col, count(*) AS n, min(lo) AS lo, max(etag) AS etag FROM pyramid_rg_fences GROUP BY col ORDER BY col').all()).toEqual([
      { col: 'device_id', n: 40, lo: 0, etag },
      { col: 'station_id', n: 40, lo: 's00000', etag },
      { col: 'ts', n: 40, lo: BASE, etag },
      { col: 'value', n: 40, lo: 0, etag },
    ])
    expect(db.prepare(`SELECT rg, lo FROM pyramid_rg_fences WHERE col = 'station_id' AND rg IN (1, 39) ORDER BY rg`).all()).toEqual([
      { rg: 1, lo: 's00250' },
      { rg: 39, lo: 's09750' },
    ])
  })

  test('without fences: true, a fill writes none and a lookup scans', async () => {
    const { inner, d1, batches } = await fenced()
    const index = new D1RowGroupIndex(d1)
    await index.fill(KEY, await indexedFile(inner))
    expect([batches, count('pyramid_rg_fences')]).toEqual([[4], 0])
    expect(index.lookupStatement([KEY], FENCE_QUERIES[0]![1]).sql.startsWith('SELECT f.key')).toBe(true)
  })

  // Per value range, two seeks on the fences' primary key; the row groups
  // between them by the row groups' primary key. The files row's `ft` probe
  // reads one fence; `v` is read only for files rows to seek (fs first).
  test('the lookup seeks the fences, then the row groups between them', async () => {
    const { inner, d1 } = await fenced()
    const index = new D1RowGroupIndex(d1, { fences: true })
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    const { sql, binds } = index.lookupStatement([KEY, 'other.parquet'], FENCE_QUERIES[0]![1])
    const plan = (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...binds as Bind[]) as { detail: string }[]).map(r => r.detail)
    expect(plan).toEqual([
      'COMPOUND QUERY',
      'LEFT-MOST SUBQUERY',
      'MATERIALIZE fs',
      'SEARCH f USING PRIMARY KEY (scope=? AND key=?)',
      'LIST SUBQUERY 2',
      'SCAN json_each VIRTUAL TABLE INDEX 1:',
      'CORRELATED SCALAR SUBQUERY 1',
      'SEARCH x USING PRIMARY KEY (scope=? AND key=? AND etag=? AND col=?)',
      'SCAN fs',
      'UNION ALL',
      'MATERIALIZE sp',
      'MATERIALIZE v',
      'SCAN CONSTANT ROW',
      'SCAN fs',
      'SCAN v',
      'CORRELATED SCALAR SUBQUERY 5',
      'SEARCH x USING PRIMARY KEY (scope=? AND key=? AND etag=? AND col=? AND lo<?)',
      'CORRELATED SCALAR SUBQUERY 6',
      'SEARCH x USING PRIMARY KEY (scope=? AND key=? AND etag=? AND col=? AND lo<?)',
      'SCAN sp',
      'SEARCH r USING PRIMARY KEY (scope=? AND key=? AND rg>? AND rg<?)',
      'UNION ALL',
      'SCAN fs',
      'SEARCH r USING PRIMARY KEY (scope=? AND key=?)',
    ])
  })

  // A row group without stats passes every predicate, so any lookup that
  // reads it selects it: one outside the seeked span isn't read.
  test('a seeked lookup reads only its spans; one with too many ranges for the shard scans', async () => {
    const { inner, d1 } = await fenced()
    const index = new D1RowGroupIndex(d1, { fences: true })
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    db.exec(`UPDATE pyramid_row_groups SET stats = '{}' WHERE rg = 20`)
    const select = async (values: number[]) => {
      const { sql, binds } = index.lookupStatement([KEY], { filters: [{ col: 'device_id', values }] })
      const rows = db.prepare(sql).all(...binds as Bind[]) as { rg: number | null }[]
      return [...new Set(rows.flatMap(r => r.rg === null ? [] : [r.rg]))].sort((a, b) => a - b)
    }
    const six = [1234, 1300, 2000, 3000, 9000, 9999]   // 40 row groups > 6 × 6 values: seeked
    const seven = [...six, 9500]                       // 40 ≤ 6 × 7: scanned
    expect([await select([1234]), await select(six), await select(seven)]).toEqual([
      [4],
      [4, 5, 8, 12, 36, 39],
      [4, 5, 8, 12, 20, 36, 38, 39],
    ])
  })

  // Merged neighbors can span the row groups between them, so the gate
  // counts a values filter's distinct values, not the ranges they merge
  // into: 17 values (16 ranges) on 100 row groups scan.
  test('a shard is seeked when it has more row groups than 6 × the distinct values', async () => {
    const { inner, d1 } = await setup(shard(1, 'INT64', 100))
    const index = new D1RowGroupIndex(d1, { fences: true })
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    db.exec(`UPDATE pyramid_row_groups SET stats = '{}' WHERE rg = 50`)
    const select = async (values: number[]) => {
      const { sql, binds } = index.lookupStatement([KEY], { filters: [{ col: 'device_id', values }] })
      const rows = db.prepare(sql).all(...binds as Bind[]) as { rg: number | null }[]
      return [...new Set(rows.flatMap(r => r.rg === null ? [] : [r.rg]))].sort((a, b) => a - b)
    }
    const values = (n: number) => Array.from({ length: n }, (_, i) => 400 + i)   // all in row group 4
    expect([await select(values(16)), await select(values(17))]).toEqual([[4], [4, 50]])
  })

  test('fences of another etag are never seeked', async () => {
    const { inner, d1 } = await fenced()
    const index = new D1RowGroupIndex(d1, { fences: true })
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    // Stale fences that would select nothing, were they seeked.
    db.exec(`UPDATE pyramid_rg_fences SET etag = 'stale', lo = 'zzz' WHERE col = 'station_id'`)
    const query = FENCE_QUERIES[0]![1]
    expect(rgsOf250((await index.lookup([KEY], query)).get(KEY)!)).toEqual([4])
  })

  test('a refill without fences (an older writer) leaves the old etag\'s fences unseeked', async () => {
    const { inner, storage, d1, errors } = await fenced()
    await fetchShardData(inner, KEY, { rowGroupIndex: new D1RowGroupIndex(d1, { fences: true }) })
    await inner.put(KEY, shard(2, 'INT64', RG))
    await fetchShardData(inner, KEY, { rowGroupIndex: new D1RowGroupIndex(d1) })   // refill, no fences
    const etag2 = (await inner.head(KEY))!.etag
    expect(db.prepare('SELECT etag FROM pyramid_rg_files').all()).toEqual([{ etag: etag2 }])
    expect(db.prepare('SELECT count(*) AS n FROM pyramid_rg_fences WHERE etag = ?').get(etag2)).toEqual({ n: 0 })
    const query = { filters: [{ col: 'value', values: [2 * 1234] }] }
    const index = new D1RowGroupIndex(d1, { fences: true, onError: e => errors.push(['?', String(e), []]) })
    expect(await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index })).toEqual(await fetchShardData(inner, KEY, query))
    expect(rgsOf250((await index.lookup([KEY], query)).get(KEY)!)).toEqual([4])
    expect(errors).toEqual([])
  })

  test('drop deletes a key\'s fences too', async () => {
    const { inner, d1 } = await fenced()
    const index = new D1RowGroupIndex(d1, { fences: true })
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    await index.drop([KEY])
    expect([count('pyramid_rg_files'), count('pyramid_row_groups'), count('pyramid_rg_fences')]).toEqual([0, 0, 0])
  })

  // Shards built from stats alone (no parquet): sorted text and number
  // columns with runs of equal values across row groups, non-ASCII and
  // astral text, integers and reals; queries of random values and ranges.
  // A seeking lookup selects exactly the row groups a scan does.
  test('random sorted shards and queries: seeks select what scans do', async () => {
    let seed = 7
    const rand = () => (seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31
    const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rand() * xs.length)]!
    const ALPHABET = ['a', 'b', 'é', 'z', '☃', '\uffff', '😀']
    const word = () => Array.from({ length: 1 + Math.floor(rand() * 3) }, () => pick(ALPHABET)).join('')
    const utf8 = new TextEncoder()
    const byUtf8 = (a: string, b: string) => Buffer.compare(utf8.encode(a), utf8.encode(b))
    const { d1 } = await setup()
    const scan = new D1RowGroupIndex(d1)
    const seek = new D1RowGroupIndex(d1, { fences: true })
    const schema: IndexSchema = {
      schema: [
        { name: 'schema', num_children: 2 },
        { name: 't', type: 'BYTE_ARRAY' },
        { name: 'n', type: 'DOUBLE' },
      ] as IndexSchema['schema'],
      codecs: ['UNCOMPRESSED', 'UNCOMPRESSED'],
    }
    let checked = 0, seeked = 0
    for (let shard = 0; shard < 12; shard++) {
      const nRgs = 8 + Math.floor(rand() * 60)
      const texts = Array.from({ length: nRgs * 3 }, word).sort(byUtf8)
      const nums = Array.from({ length: nRgs * 3 }, () => Math.round(rand() * 100) / (rand() < 0.5 ? 1 : 4)).sort((a, b) => a - b)
      const groups: IndexedRowGroup[] = Array.from({ length: nRgs }, (_, rg) => ({
        rg, rowStart: 3 * rg, numRows: 3, chunks: [0, 1, 1],
        stats: { t: [texts[3 * rg]!, texts[3 * rg + 2]!], n: [nums[3 * rg]!, nums[3 * rg + 2]!] },
      }))
      const key = `k${shard}`
      const fill = (await rowGroupFill(key, { etag: 'e', size: 1, metadata: syntheticMetadata(schema, groups) }))!
      expect(fill.fences!.length).toBeGreaterThan(0)
      await seek.put(fill)
      for (let q = 0; q < 40; q++) {
        const n = 1 + Math.floor(rand() * 5)
        const query: Query = rand() < 0.5
          ? { filters: [{ col: 't', values: Array.from({ length: n }, word) }] }
          : rand() < 0.5
            ? { filters: [{ col: 'n', values: Array.from({ length: n }, () => Math.round(rand() * 100) / 4) }] }
            : { filters: [{ col: 'n', range: { min: rand() * 100, max: rand() * 100 } }] }
        const [a, b] = await Promise.all([seek.lookup([key], query), scan.lookup([key], query)])
        expect(a).toEqual(b)
        checked++
        if (seek.lookupStatement([key], query).sql.startsWith('WITH')) seeked++
      }
    }
    expect([checked, seeked]).toEqual([480, 480])
  })
})

describe('D1RowGroupIndex diff fills', () => {
  // 40 row groups of 250 rows; every column (4) is fenced: 160 fences.
  const RG = 250
  const TABLES = [
    ['pyramid_rg_files', 'scope, key, etag, size, schema_fp, n_rgs', 'scope, key'],
    ['pyramid_rg_schemas', '*', 'fp'],
    ['pyramid_row_groups', '*', 'scope, key, rg'],
    ['pyramid_rg_fences', '*, typeof(lo) AS t', 'scope, key, etag, col, lo, rg'],
  ] as const
  // Everything but `filled_at` (kept while the file's version is).
  const state = (d: DatabaseSync) => TABLES.map(([t, cols, order]) => d.prepare(`SELECT ${cols} FROM ${t} ORDER BY ${order}`).all())
  // The index a fill writes into an empty D1.
  async function fresh(fill: RowGroupFill) {
    const d = new SqliteDatabase(':memory:')
    for (const sql of D1RowGroupIndex.schemaSql()) d.exec(sql)
    await new D1RowGroupIndex(sqliteD1(d).d1, { fences: true }).put(fill)
    const out = state(d)
    d.close()
    return out
  }
  const ZERO: FillWrites = { files: 0, schemas: 0, rowGroups: 0, fences: 0 }

  // A fill's row groups and fences as one JSON element each.
  const rows = (f: RowGroupFill) => f.rowGroups.flatMap(c => JSON.parse(c) as [number, number, number, unknown, unknown][])
  const fenceRows = (f: RowGroupFill) => (f.fences ?? []).flatMap(c => JSON.parse(c) as [string, number, unknown][])
  const noFences = ({ fences: _, ...f }: RowGroupFill): RowGroupFill => f
  // Its first `keep` row groups, as a file rewritten without the rest.
  const truncated = (f: RowGroupFill, keep: number): RowGroupFill => ({
    ...f, nRgs: keep,
    rowGroups: [JSON.stringify(rows(f).filter(([rg]) => rg < keep))],
    ...(f.fences === undefined ? {} : { fences: [JSON.stringify(fenceRows(f).filter(([, rg]) => rg < keep))] }),
  })
  // Fence `i` with another `lo`, as if the fence definition had changed.
  const loShifted = (f: RowGroupFill, i: number): RowGroupFill => ({
    ...f, fences: [JSON.stringify(fenceRows(f).map((x, j) => j === i ? [x[0], x[1], `~${String(x[2])}`] : x))],
  })
  // Row groups `rgs` with a row fewer.
  const shrunk = (f: RowGroupFill, rgs: number[]): RowGroupFill => ({
    ...f, rowGroups: [JSON.stringify(rows(f).map(([rg, s, n, st, ch]) => [rg, s, rgs.includes(rg) ? n - 1 : n, st, ch]))],
  })

  async function fills() {
    const { inner, d1 } = await setup(shard(1, 'INT64', RG))
    const file = await indexedFile(inner)
    const fill = async (f: IndexedFile, opts: { statsCols?: string[] } = {}) => (await rowGroupFill(KEY, f, { now: () => 1234, ...opts }))!
    await inner.put(KEY, shard(2, 'INT64', RG))
    const rewritten = await indexedFile(inner)
    return {
      d1,
      base: await fill(file),
      sameBytesNewEtag: await fill({ ...file, etag: 'e2' }),
      rewritten: await fill(rewritten),
      stationStats: await fill(file, { statsCols: ['station_id'] }),
    }
  }
  type Fills = Awaited<ReturnType<typeof fills>>

  // [name, the fill before (none: an empty index), the fill, rows written]
  const CASES: [string, ((f: Fills) => RowGroupFill) | null, (f: Fills) => RowGroupFill, Partial<FillWrites>][] = [
    ['first fill', null, f => f.base, { files: 1, schemas: 1, rowGroups: 40, fences: 160 }],
    ['identical refill', f => f.base, f => f.base, {}],
    ['refill adding fences (from an older writer\'s fill)', f => noFences(f.base), f => f.base, { fences: 160 }],
    ['refill without fences: they\'re deleted', f => f.base, f => noFences(f.base), { fences: 160 }],
    ['statsCols changed, same etag', f => f.base, f => f.stationStats, { rowGroups: 40, fences: 120 }],
    ['the same bytes under a new etag: fences rewritten', f => f.base, f => f.sameBytesNewEtag, { files: 1, fences: 320 }],
    ['a rewritten file', f => f.base, f => f.rewritten, { files: 1, rowGroups: 40, fences: 320 }],
    ['a new etag, 3 row groups changed', f => f.base, f => shrunk(f.sameBytesNewEtag, [3, 7, 39]), { files: 1, rowGroups: 3, fences: 320 }],
    ['a new etag, the last 4 row groups gone', f => f.base, f => truncated(f.sameBytesNewEtag, 36), { files: 1, rowGroups: 4, fences: 160 + 144 }],
    ['a fence whose lo differs (its definition changed)', f => loShifted(f.base, 7), f => f.base, { fences: 2 }],
  ]

  test.each(CASES)('%s: diffCounts predicts put; the index is as a fresh fill leaves it; a replay writes nothing', async (_name, before, after, writes) => {
    const f = await fills()
    const index = new D1RowGroupIndex(f.d1, { fences: true })
    if (before !== null) await index.put(before(f))
    const fill = after(f)
    const expected = { ...ZERO, ...writes }
    expect(await index.diffCounts(fill)).toEqual(expected)
    expect(await index.put(fill)).toEqual(expected)
    expect(state(db)).toEqual(await fresh(fill))
    expect([await index.diffCounts(fill), await index.put(fill)]).toEqual([ZERO, ZERO])
  })

  test('without fences: true, a fill leaves fences alone', async () => {
    const f = await fills()
    await new D1RowGroupIndex(f.d1, { fences: true }).put(f.base)
    const index = new D1RowGroupIndex(f.d1)
    expect([await index.diffCounts(f.stationStats), await index.put(f.stationStats)]).toEqual([
      { ...ZERO, rowGroups: 40 },
      { ...ZERO, rowGroups: 40 },
    ])
    expect(count('pyramid_rg_fences')).toBe(160)
  })

  test('filled_at is when the index first held this version of the file', async () => {
    const f = await fills()
    const index = new D1RowGroupIndex(f.d1, { fences: true })
    const filledAt = () => db.prepare('SELECT filled_at FROM pyramid_rg_files').get()
    await index.put({ ...f.base, filledAt: 1 })
    await index.put({ ...f.base, filledAt: 2 })
    await index.put({ ...f.stationStats, filledAt: 3 })
    expect(filledAt()).toEqual({ filled_at: 1 })
    await index.put({ ...f.rewritten, filledAt: 4 })
    expect(filledAt()).toEqual({ filled_at: 4 })
  })

  // JSON prints an integral double past 2^53 as digits SQLite reads as an
  // INTEGER, not always the double's value (-7.682546613236669e16 prints as
  // -76825466132366690; the double is …688). Stats, fences and the lookups'
  // literals all go through that printing, so they agree: a refill rewrites
  // nothing, and a seek for a row group's exact min or max finds it.
  test('integral doubles past 2^53: a refill writes nothing; a seek for a min or max finds its row group', async () => {
    let seed = 5
    const rand = () => (seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31
    const xs = [-7.682546613236669e16, ...Array.from({ length: 59 }, () => (rand() < 0.5 ? -1 : 1) * 2 ** (53 + rand() * 13))]
      .sort((a, b) => a - b)
    expect(BigInt(JSON.stringify(xs[0]))).not.toBe(BigInt(xs[0]!))
    expect(xs.filter(x => BigInt(JSON.stringify(x)) !== BigInt(x)).length).toBeGreaterThan(30)
    const schema: IndexSchema = {
      schema: [{ name: 'schema', num_children: 1 }, { name: 'x', type: 'DOUBLE' }] as IndexSchema['schema'],
      codecs: ['UNCOMPRESSED'],
    }
    const groups: IndexedRowGroup[] = Array.from({ length: 20 }, (_, rg) => ({
      rg, rowStart: 3 * rg, numRows: 3, chunks: [0, 1], stats: { x: [xs[3 * rg]!, xs[3 * rg + 2]!] },
    }))
    const fill = (await rowGroupFill(KEY, { etag: 'e', size: 1, metadata: syntheticMetadata(schema, groups) }))!
    const { d1 } = await setup()
    const seek = new D1RowGroupIndex(d1, { fences: true })
    const scan = new D1RowGroupIndex(d1)
    expect(await seek.put(fill)).toEqual({ files: 1, schemas: 1, rowGroups: 20, fences: 20 })
    expect(await seek.put({ ...fill, filledAt: fill.filledAt + 1 })).toEqual(ZERO)
    const found: number[][] = []
    for (const [rg, { stats }] of groups.entries()) {
      for (const v of stats.x as number[]) {
        const query = { filters: [{ col: 'x', values: [v] }] }
        expect(seek.lookupStatement([KEY], query).sql.startsWith('WITH')).toBe(true)
        const [a, b] = await Promise.all([seek.lookup([KEY], query), scan.lookup([KEY], query)])
        expect(a).toEqual(b)
        found.push([rg, ...a.get(KEY)!.metadata.row_groups.map(g => xs.indexOf(Number(g.columns[0]!.meta_data!.statistics!.min_value)) / 3)])
      }
    }
    expect(found).toEqual(groups.flatMap(({ rg }) => [[rg, rg], [rg, rg]]))
  })

  test('random refills: diffCounts predicts put, which leaves the index as a fresh fill would', async () => {
    let seed = 11
    const rand = () => (seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31
    const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rand() * xs.length)]!
    const f = await fills()
    const { inner } = await setup(shard(1, 'INT64', RG))
    const file = await indexedFile(inner)
    const statsSets = [['ts', 'value'], ['device_id'], []]
    const bases = [f.base, f.rewritten, f.stationStats, ...await Promise.all(statsSets.map(async statsCols => (await rowGroupFill(KEY, file, { statsCols, now: () => 0 }))!))]
    const index = new D1RowGroupIndex(f.d1, { fences: true })
    const totals = { ...ZERO }
    for (let i = 0; i < 60; i++) {
      let fill = pick(bases)
      if (rand() < 0.5) fill = { ...fill, etag: pick(['e1', 'e2', 'e3']) }
      if (rand() < 0.3) fill = truncated(fill, pick([36, 20, 5]))
      if (rand() < 0.2) fill = noFences(fill)
      if (rand() < 0.2 && fill.fences !== undefined) fill = loShifted(fill, Math.floor(rand() * fenceRows(fill).length))
      if (rand() < 0.3) fill = shrunk(fill, [Math.floor(rand() * fill.nRgs)])
      const predicted = await index.diffCounts(fill)
      const written = await index.put(fill)
      expect(written).toEqual(predicted)
      expect(state(db)).toEqual(await fresh(fill))
      for (const k of Object.keys(totals) as (keyof FillWrites)[]) totals[k] += written[k]
    }
    // Every kind of row was written along the way.
    expect(Object.values(totals).every(n => n > 0)).toBe(true)
  })
})

describe('D1RowGroupIndex.lookupMany', () => {
  // The index class from a fresh copy of its module: an isolate that has
  // loaded no schema yet.
  async function freshIsolate(): Promise<typeof D1RowGroupIndex> {
    vi.resetModules()
    return (await import('./row-group-index.js')).D1RowGroupIndex
  }

  const KEYS = ['k0.parquet', 'k1.parquet', 'ts.parquet'] as const
  const LOAD_SCHEMAS = 'SELECT fp, schema FROM "pyramid_rg_schemas" WHERE fp IN (SELECT value FROM json_each(?1))'

  // Three shards, two schemas (`ts.parquet`'s ts is a TIMESTAMP), indexed in
  // a fresh isolate; its D1's reads and batches so far cleared.
  async function indexed() {
    const Index = await freshIsolate()
    const inner = memStorage(new Map())
    await inner.put(KEYS[0], shard(1))
    await inner.put(KEYS[1], shard(2))
    await inner.put(KEYS[2], shard(1, 'TIMESTAMP'))
    const { d1, selects, batches } = sqliteD1(db)
    for (const k of KEYS) await fetchShardData(inner, k, { rowGroupIndex: new Index(d1) })
    selects.length = 0
    batches.length = 0
    const fp = (key: string) => (db.prepare('SELECT schema_fp FROM pyramid_rg_files WHERE key = ?').get(key) as { schema_fp: string }).schema_fp
    return { Index, d1, selects, batches, fp }
  }

  const REQUESTS = [
    { keys: [KEYS[0]], query: QUERIES[1]![1] },
    { keys: [], query: {} },
    { keys: [KEYS[1], KEYS[2]], query: { filters: [{ col: 'device_id', values: [2600, 9999] }] } },
    { keys: [KEYS[0], 'missing.parquet'], query: {} },
  ]
  // Each request's hits' row groups.
  const hitRgs = (maps: Map<string, IndexedFile>[]) => maps.map(m => Object.fromEntries([...m].map(([k, hit]) => [k, rgsOf(hit)])))
  const RGS = [{ [KEYS[0]]: [2] }, {}, { [KEYS[1]]: [1, 3], [KEYS[2]]: [1, 3] }, { [KEYS[0]]: [0, 1, 2, 3] }]

  test('one batch, with the schemas on a fresh isolate; the same hits as a lookup per request', async () => {
    const { Index, d1, selects, batches } = await indexed()
    const index = new Index(d1)
    const cold = await index.lookupMany(REQUESTS)
    // Three lookups and the hits' schemas, every read in the one batch.
    expect([batches, selects.length]).toEqual([[4], 4])
    expect(hitRgs(cold)).toEqual(RGS)
    selects.length = 0
    batches.length = 0
    const warm = await index.lookupMany(REQUESTS)
    expect([batches, selects.length]).toEqual([[3], 3])
    expect(warm).toEqual(cold)
    expect(await Promise.all(REQUESTS.map(r => index.lookup(r.keys, r.query)))).toEqual(cold)
  })

  test('without `db.batch`, the same hits', async () => {
    const { Index, d1, batches } = await indexed()
    const unbatched = new Index({ prepare: sql => d1.prepare(sql) })
    expect(hitRgs(await unbatched.lookupMany(REQUESTS))).toEqual(RGS)
    expect(batches).toEqual([])
  })

  test('no keys, no reads', async () => {
    const { Index, d1, selects } = await indexed()
    expect(await new Index(d1).lookupMany([{ keys: [], query: {} }])).toEqual([new Map()])
    expect(await new Index(d1).lookupMany([])).toEqual([])
    expect(selects).toEqual([])
  })

  test('concurrent lookups needing a schema load it once', async () => {
    const { Index, d1, selects, fp } = await indexed()
    await new Index(d1).lookup([KEYS[0]], {})   // loads k0's schema, not ts's
    selects.length = 0
    const hits = await Promise.all(Array.from({ length: 5 }, () => new Index(d1).lookup([KEYS[2]], {})))
    expect(selects.filter(s => s.sql === LOAD_SCHEMAS).map(s => s.binds)).toEqual([[JSON.stringify([fp(KEYS[2])])]])
    expect(hits.map(h => rgsOf(h.get(KEYS[2])!))).toEqual(Array(5).fill([0, 1, 2, 3]))
  })

  // `d1` whose first `failures` schema loads fail.
  function flaky(d1: D1Like, failures: number): D1Like {
    return {
      ...d1,
      prepare(sql) {
        const stmt = d1.prepare(sql)
        if (sql !== LOAD_SCHEMAS) return stmt
        const wrapped: D1PreparedStatement = {
          bind(...values) { stmt.bind(...values); return wrapped },
          async all<T>() {
            if (failures-- > 0) throw new Error('D1 unavailable')
            return stmt.all<T>()
          },
        }
        return wrapped
      },
    }
  }
  const outcome = (r: PromiseSettledResult<Map<string, IndexedFile>>) =>
    r.status === 'fulfilled' ? rgsOf(r.value.get(KEYS[2])!) : (r.reason as Error).message

  test('lookups awaiting a schema load that fails load it themselves', async () => {
    const { Index, d1 } = await indexed()
    await new Index(d1).lookup([KEYS[0]], {})
    const db1 = flaky(d1, 1)
    const lookups = await Promise.allSettled(Array.from({ length: 3 }, () => new Index(db1).lookup([KEYS[2]], {})))
    expect(lookups.map(outcome)).toEqual(['D1 unavailable', [0, 1, 2, 3], [0, 1, 2, 3]])
  })

  test('a failed schema load isn\'t kept: the next lookups load it once', async () => {
    const { Index, d1, selects } = await indexed()
    await new Index(d1).lookup([KEYS[0]], {})
    const db1 = flaky(d1, 1)
    expect(outcome((await Promise.allSettled([new Index(db1).lookup([KEYS[2]], {})]))[0]!)).toEqual('D1 unavailable')
    selects.length = 0
    const lookups = await Promise.allSettled(Array.from({ length: 3 }, () => new Index(db1).lookup([KEYS[2]], {})))
    expect(lookups.map(outcome)).toEqual(Array(3).fill([0, 1, 2, 3]))
    expect(selects.filter(s => s.sql === LOAD_SCHEMAS).length).toBe(1)
  })
})
