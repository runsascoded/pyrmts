// D1RowGroupIndex against a real SQLite engine (`node:sqlite`), with the real
// DDL: rows served through it equal the footer path's, a hit reads only the
// row groups SQL selects, fills are atomic, and the lookup seeks the primary
// keys.

import type { DatabaseSync } from 'node:sqlite'
import { parquetWriteBuffer } from 'hyparquet-writer'
import { fetchShardData, memRowGroupIndex, memStorage, parquetBackend, rowGroupFill, type FetchOptions, type FetchSegment, type IndexedFile, type RowGroupIndex, type Storage, type Tier } from 'pyrmts'
import { afterEach, beforeEach, describe, expect, test } from 'vitest'
import type { D1Like, D1PreparedStatement } from './d1.js'
import { D1ShardIndex } from './shard-index.js'
import { D1RowGroupIndex } from './row-group-index.js'

// See shard-index.sqlite.test.ts: load `node:sqlite` outside Vite's resolver.
const { DatabaseSync: SqliteDatabase } = process.getBuiltinModule('node:sqlite')

type Bind = string | number | null

// `D1Like` over `node:sqlite`; `batch` is a transaction, as in D1. Records
// each `all()` (sql, binds) and each batch's statement count.
function sqliteD1(db: DatabaseSync) {
  const selects: { sql: string; binds: Bind[] }[] = []
  const batches: number[] = []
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
          db.prepare(sql).run(...binds)
          return { success: true }
        },
      }
      return stmt
    },
    async batch(statements: D1PreparedStatement[]) {
      batches.push(statements.length)
      db.exec('BEGIN')
      try {
        const results: unknown[] = []
        for (const s of statements) results.push(await s.run!())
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
function shard(scale = 1, tsType: 'INT64' | 'TIMESTAMP' = 'INT64'): Uint8Array {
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
    rowGroupSize: 2500,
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
  test('three WITHOUT ROWID tables', () => {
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
    ])
  })
})

describe('D1RowGroupIndex', () => {
  test('a fill is one batch: deletes, schema, row groups, files row', async () => {
    const { inner, index, batches } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    const etag = (await inner.head(KEY))!.etag
    expect(batches).toEqual([5])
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
    await fetchShardData(inner, KEY, { rowGroupIndex: new D1RowGroupIndex(d1b, { fillChunkBytes: 1 }) })
    expect(batches).toEqual([3 + 4 + 1])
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

  test('the statements, run one at a time, never leave a files row without all its row groups', async () => {
    const { inner, d1, index } = await setup()
    await fetchShardData(inner, KEY, { rowGroupIndex: index })   // an earlier fill
    const file = await indexedFile(inner)
    const fill = (await rowGroupFill(KEY, { ...file, etag: 'e2' }, { fillChunkBytes: 1 }))!
    const stmts = new D1RowGroupIndex(d1).fillStatements(fill)
    const states: [number, number][] = []
    for (const { sql, binds } of stmts) {
      db.prepare(sql).run(...binds as Bind[])
      states.push([count('pyramid_rg_files'), count('pyramid_row_groups')])
    }
    expect(states).toEqual([[0, 4], [0, 0], [0, 0], [0, 1], [0, 2], [0, 3], [0, 4], [1, 4]])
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
