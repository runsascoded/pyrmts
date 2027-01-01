// The row-group index's cross-language contract. `fixtures/row-group-index/
// golden.json` holds, for `fixture.parquet` and `sorted.parquet`, the DDL, the
// fills `rowGroupFill` builds and the statements
// `D1RowGroupIndex.fillStatements` runs (with `fences: true`). This test
// checks the TS side against it; `python/pyrmts/tests/test_row_group_index.py`
// checks pyrmts' Python writer (`pyrmts.row_group_index`) against the same
// file. A shard indexed when Python writes it is then indexed exactly as a
// Worker would have indexed it. `UPDATE_GOLDEN=1` rewrites the file from TS.

import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  fetchShardData,
  memStorage,
  rowGroupFill,
  type FetchOptions,
  type IndexedFile,
  type RowGroupFill,
  type RowGroupFillOptions,
  type RowGroupIndex,
} from 'pyrmts'
import { describe, expect, test } from 'vitest'
import type { D1Like, D1PreparedStatement } from './d1.js'
import { D1RowGroupIndex } from './row-group-index.js'

const { DatabaseSync } = process.getBuiltinModule('node:sqlite')

const DIR = join(__dirname, '../../../../fixtures/row-group-index')
const KEY = 'avail/1d/256d/2026-01-01.parquet'
const ETAG = '0123456789abcdef0123456789abcdef'
const NOW = 1_767_225_600_000
const SCOPE = 'sc'

type Fixture = 'fixture.parquet' | 'sorted.parquet'

const CASES: { name: string; fixture: Fixture; opts: Omit<RowGroupFillOptions, 'now'> }[] = [
  { name: 'every column', fixture: 'fixture.parquet', opts: {} },
  { name: 'statsCols', fixture: 'fixture.parquet', opts: { statsCols: ['dt', 'cell', '1'] } },
  { name: 'small fillChunkBytes', fixture: 'fixture.parquet', opts: { fillChunkBytes: 600 } },
  // Row groups 1 and 2 fit in 621 UTF-16 code units (JS string length,
  // what the split counts), not in 621 UTF-8 bytes.
  { name: 'fillChunkBytes in UTF-16 units', fixture: 'fixture.parquet', opts: { fillChunkBytes: 621 } },
  // Fences: `cell` (sorted in UTF-8 order, not UTF-16), `n`, `eq`.
  { name: 'sorted', fixture: 'sorted.parquet', opts: {} },
  { name: 'sorted, statsCols', fixture: 'sorted.parquet', opts: { statsCols: ['cell', 'n'] } },
  { name: 'sorted, small fillChunkBytes', fixture: 'sorted.parquet', opts: { fillChunkBytes: 300 } },
]

interface Golden {
  key: string
  etag: string
  now: number
  scope: string
  schemaSql: string[]
  cases: {
    name: string
    fixture: Fixture
    opts: Omit<RowGroupFillOptions, 'now'>
    fill: RowGroupFill
    statements: { sql: string; binds: unknown[] }[]
  }[]
}

type Bind = string | number | null

// `D1Like` over `node:sqlite`, with `batch` as a transaction returning each
// statement's rows (`results`).
function sqliteD1(db: InstanceType<typeof DatabaseSync>): D1Like {
  const reads = new WeakMap<D1PreparedStatement, () => boolean>()
  return {
    prepare(sql: string) {
      let binds: Bind[] = []
      const stmt: D1PreparedStatement = {
        bind(...values: unknown[]) {
          binds = values as Bind[]
          return stmt
        },
        async all<T>() { return { results: db.prepare(sql).all(...binds) as T[] } },
        async run() {
          db.prepare(sql).run(...binds)
          return { success: true }
        },
      }
      reads.set(stmt, () => db.prepare(sql).columns().length > 0)
      return stmt
    },
    async batch(statements: D1PreparedStatement[]) {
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
}

const storages = Object.fromEntries((['fixture.parquet', 'sorted.parquet'] as const).map(f =>
  [f, memStorage(new Map([[KEY, new Uint8Array(readFileSync(join(DIR, f)))]]))],
)) as Record<Fixture, ReturnType<typeof memStorage>>

// The footer path's `IndexedFile` (what it hands `fill`), with a fixed etag.
async function indexedFile(fixture: Fixture): Promise<IndexedFile> {
  const storage = storages[fixture]
  let file: IndexedFile | undefined
  const capture: RowGroupIndex = {
    async lookup() { return new Map() },
    async fill(_key, f) { file = f },
    async drop() {},
  }
  await fetchShardData(storage, KEY, { rowGroupIndex: capture })
  return { ...file!, etag: ETAG }
}

async function golden(): Promise<Golden> {
  const index = new D1RowGroupIndex(sqliteD1(new DatabaseSync(':memory:')), { scope: SCOPE, fences: true })
  return {
    key: KEY,
    etag: ETAG,
    now: NOW,
    scope: SCOPE,
    schemaSql: D1RowGroupIndex.schemaSql(),
    cases: await Promise.all(CASES.map(async ({ name, fixture, opts }) => {
      const fill = (await rowGroupFill(KEY, await indexedFile(fixture), { ...opts, now: () => NOW }))!
      return { name, fixture, opts, fill, statements: index.fillStatements(fill) }
    })),
  }
}

const GOLDEN_PATH = join(DIR, 'golden.json')

describe('row-group index golden (fixtures/row-group-index)', () => {
  test('TS builds golden.json\'s DDL, fills and statements', async () => {
    const actual = await golden()
    if (process.env.UPDATE_GOLDEN === '1') writeFileSync(GOLDEN_PATH, JSON.stringify(actual, null, 2) + '\n')
    expect(actual).toEqual(JSON.parse(readFileSync(GOLDEN_PATH, 'utf8')))
  })

  // Tables built from golden.json's statements (which Python's writer
  // produces too) answer lookups as tables TS fills itself do, and serve the
  // same rows.
  const g = JSON.parse(readFileSync(GOLDEN_PATH, 'utf8')) as Golden
  const H = 3600_000
  type Query = Pick<FetchOptions, 'binCol' | 'range' | 'filters'>
  // [query, row groups it selects with every column indexed, with statsCols]
  const QUERIES: [string, Query, number[], number[]][] = [
    ['everything', {}, [0, 1, 2], [0, 1, 2]],
    ['a dt range in row group 1', { binCol: 'dt', range: { from: new Date(NOW + 5 * H), to: new Date(NOW + 6 * H) } }, [1], [1]],
    ['cell values', { filters: [{ col: 'cell', values: ['s:3617.07'] }] }, [0, 2], [0, 2]],
    ['non-ASCII cell values', { filters: [{ col: 'cell', values: ['z☃'] }] }, [2], [2]],
    ['a range over column "1"', { filters: [{ col: '1', range: { min: 9, max: 9 } }] }, [2], [2]],
    ['a range over n', { filters: [{ col: 'n', range: { min: 2 ** 53, max: 2 ** 54 } }] }, [0], [0, 1, 2]],
  ]
  // sorted.parquet: [query, row groups it selects with every column indexed,
  // with statsCols]. One value range seeks (10 row groups > 6), two don't.
  const every = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
  const SORTED_QUERIES: [string, Query, number[], number[]][] = [
    ['a cell spanning row groups', { filters: [{ col: 'cell', values: ['89c25'] }] }, [0, 1], [0, 1]],
    ['U+FFFF', { filters: [{ col: 'cell', values: ['\uffff'] }] }, [8], [8]],
    ['an astral cell, after U+FFFF', { filters: [{ col: 'cell', values: ['😀'] }] }, [9], [9]],
    ['two cells (scanned)', { filters: [{ col: 'cell', values: ['b', '😀a'] }] }, [1, 9], [1, 9]],
    ['a cell below the shard', { filters: [{ col: 'cell', values: ['0'] }] }, [], []],
    ['a range over n', { filters: [{ col: 'n', range: { min: 5, max: 6.5 } }] }, [2, 3], [2, 3]],
    ['a value in every row group', { filters: [{ col: 'eq', values: ['x'] }] }, every, every],
    ['a column with a row group of nulls (unfenced)', { filters: [{ col: 'gap', values: [20] }] }, [3, 5], every],
  ]
  // The golden etag isn't the stored object's: ignore If-Match.
  const anyEtag = (fixture: Fixture) => {
    const storage = storages[fixture]
    return { ...storage, getRange: (k: string, s: number, e: number) => storage.getRange(k, s, e) }
  }
  // fixture.parquet: a row group's first row's `1` column is 4 × its index;
  // sorted.parquet: its `n` is 2 × its index.
  const rgs = (fixture: Fixture, file: IndexedFile): number[] => file.metadata.row_groups.map(rg => fixture === 'fixture.parquet'
    ? Number(rg.columns[8]!.meta_data!.statistics!.min_value) / 4
    : Number(rg.columns[2]!.meta_data!.statistics!.min_value) / 2)

  const cases = g.cases.flatMap(c => c.fixture === 'fixture.parquet'
    ? QUERIES.map(([q, query, all, some]) => [c.name, q, query, c.name === 'statsCols' ? some : all] as const)
    : SORTED_QUERIES.map(([q, query, all, some]) => [c.name, q, query, c.name === 'sorted, statsCols' ? some : all] as const))
  test.each(cases)(
    '%s, %s: golden tables select row groups %j, as TS-filled ones do',
    async (name, _q, query, expected) => {
      const c = g.cases.find(c => c.name === name)!
      const errors: string[] = []
      const onError = (e: unknown) => { errors.push(String(e)) }
      const open = () => {
        const db = new DatabaseSync(':memory:')
        for (const sql of g.schemaSql) db.exec(sql)
        return db
      }
      const goldenDb = open()
      for (const { sql, binds } of c.statements) goldenDb.prepare(sql).run(...binds as Bind[])
      const fromGolden = new D1RowGroupIndex(sqliteD1(goldenDb), { scope: g.scope, fences: true, onError })
      const tsDb = open()
      const fromTs = new D1RowGroupIndex(sqliteD1(tsDb), { scope: g.scope, ...c.opts, fences: true, now: () => NOW, onError })
      await fromTs.fill(KEY, await indexedFile(c.fixture))

      const hit = (await fromGolden.lookup([KEY], query)).get(KEY)!
      expect(rgs(c.fixture, hit)).toEqual(expected)
      expect(hit).toEqual((await fromTs.lookup([KEY], query)).get(KEY))
      expect(hit).toEqual((await new D1RowGroupIndex(sqliteD1(goldenDb), { scope: g.scope }).lookup([KEY], query)).get(KEY))
      const storage = anyEtag(c.fixture)
      expect(await fetchShardData(storage, KEY, { ...query, rowGroupIndex: fromGolden }))
        .toEqual(await fetchShardData(storage, KEY, { ...query, rowGroupIndex: fromTs }))
      expect(errors).toEqual([])
      goldenDb.close()
      tsDb.close()
    },
  )
})
