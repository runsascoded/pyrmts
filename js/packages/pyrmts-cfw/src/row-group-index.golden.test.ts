// The row-group index's cross-language contract. `fixtures/row-group-index/
// golden.json` holds, for `fixture.parquet`, the DDL, the fills `rowGroupFill`
// builds and the statements `D1RowGroupIndex.fillStatements` runs. This test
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

const CASES: { name: string; opts: Omit<RowGroupFillOptions, 'now'> }[] = [
  { name: 'every column', opts: {} },
  { name: 'statsCols', opts: { statsCols: ['dt', 'cell', '1'] } },
  { name: 'small fillChunkBytes', opts: { fillChunkBytes: 600 } },
  // Row groups 1 and 2 fit in 621 UTF-16 code units (JS string length,
  // what the split counts), not in 621 UTF-8 bytes.
  { name: 'fillChunkBytes in UTF-16 units', opts: { fillChunkBytes: 621 } },
]

interface Golden {
  key: string
  etag: string
  now: number
  scope: string
  schemaSql: string[]
  cases: {
    name: string
    opts: Omit<RowGroupFillOptions, 'now'>
    fill: RowGroupFill
    statements: { sql: string; binds: unknown[] }[]
  }[]
}

type Bind = string | number | null

// `D1Like` over `node:sqlite`, with `batch` as a transaction.
function sqliteD1(db: InstanceType<typeof DatabaseSync>): D1Like {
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
      return stmt
    },
    async batch(statements: D1PreparedStatement[]) {
      db.exec('BEGIN')
      try {
        for (const s of statements) await s.run!()
        db.exec('COMMIT')
      } catch (e) {
        db.exec('ROLLBACK')
        throw e
      }
      return []
    },
  }
}

const bytes = new Uint8Array(readFileSync(join(DIR, 'fixture.parquet')))
const storage = memStorage(new Map([[KEY, bytes]]))

// The footer path's `IndexedFile` (what it hands `fill`), with a fixed etag.
async function indexedFile(): Promise<IndexedFile> {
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
  const file = await indexedFile()
  const index = new D1RowGroupIndex(sqliteD1(new DatabaseSync(':memory:')), { scope: SCOPE })
  return {
    key: KEY,
    etag: ETAG,
    now: NOW,
    scope: SCOPE,
    schemaSql: D1RowGroupIndex.schemaSql(),
    cases: await Promise.all(CASES.map(async ({ name, opts }) => {
      const fill = (await rowGroupFill(KEY, file, { ...opts, now: () => NOW }))!
      return { name, opts, fill, statements: index.fillStatements(fill) }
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
  // [query, row groups it selects with every column indexed, with statsCols]
  const QUERIES: [string, Pick<FetchOptions, 'binCol' | 'range' | 'filters'>, number[], number[]][] = [
    ['everything', {}, [0, 1, 2], [0, 1, 2]],
    ['a dt range in row group 1', { binCol: 'dt', range: { from: new Date(NOW + 5 * H), to: new Date(NOW + 6 * H) } }, [1], [1]],
    ['cell values', { filters: [{ col: 'cell', values: ['s:3617.07'] }] }, [0, 2], [0, 2]],
    ['non-ASCII cell values', { filters: [{ col: 'cell', values: ['z☃'] }] }, [2], [2]],
    ['a range over column "1"', { filters: [{ col: '1', range: { min: 9, max: 9 } }] }, [2], [2]],
    ['a range over n', { filters: [{ col: 'n', range: { min: 2 ** 53, max: 2 ** 54 } }] }, [0], [0, 1, 2]],
  ]
  // The golden etag isn't the stored object's: ignore If-Match.
  const anyEtag = { ...storage, getRange: (k: string, s: number, e: number) => storage.getRange(k, s, e) }
  // A row group's first row's `1` column is 4 × its index.
  const rgs = (file: IndexedFile): number[] =>
    file.metadata.row_groups.map(rg => Number(rg.columns[8]!.meta_data!.statistics!.min_value) / 4)

  test.each(g.cases.flatMap(c => QUERIES.map(([q, query, all, some]) => [c.name, q, query, c.name === 'statsCols' ? some : all] as const)))(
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
      const fromGolden = new D1RowGroupIndex(sqliteD1(goldenDb), { scope: g.scope, onError })
      const tsDb = open()
      const fromTs = new D1RowGroupIndex(sqliteD1(tsDb), { scope: g.scope, ...c.opts, now: () => NOW, onError })
      await fromTs.fill(KEY, await indexedFile())

      const hit = (await fromGolden.lookup([KEY], query)).get(KEY)!
      expect(rgs(hit)).toEqual(expected)
      expect(hit).toEqual((await fromTs.lookup([KEY], query)).get(KEY))
      expect(await fetchShardData(anyEtag, KEY, { ...query, rowGroupIndex: fromGolden }))
        .toEqual(await fetchShardData(anyEtag, KEY, { ...query, rowGroupIndex: fromTs }))
      expect(errors).toEqual([])
      goldenDb.close()
      tsDb.close()
    },
  )
})
