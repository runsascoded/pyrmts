// Row-group index (`memRowGroupIndex`) through `fetchShardData` /
// `parquetBackend`: rows served from the index equal the footer path's, a hit
// skips the `head` and the footer, and every failure falls back.

import { parquetMetadata, type FileMetaData } from 'hyparquet'
import { parquetWriteBuffer } from 'hyparquet-writer'
import { describe, expect, test } from 'vitest'
import { fetchShardData, fillFromStorage, parquetBackend, type FetchOptions, type FetchTrace } from './fetch.js'
import {
  chunkRanges,
  compactChunks,
  fences,
  indexEntry,
  MIN_FENCE_RGS,
  memRowGroupIndex,
  type IndexedRowGroup,
  type IndexSchema,
  type StatValue,
  type RowGroupIndex,
  type RowGroupIndexPhase,
} from './row-group-index.js'
import { memStorage } from './storage.js'
import { EtagConflict, FooterTooLarge, type ColumnFilter, type FetchSegment, type Storage, type Tier } from './types.js'

const ms = (iso: string): number => new Date(iso).getTime()
const BASE = ms('2026-01-01T00:00:00Z')
const MIN = 60_000

// 10,000 rows in 4 row groups of 2500: `ts` ascending by the minute, a
// station id and device id tight per row group, and `value = i * scale`.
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
const RG_MS = 2500 * MIN

interface Calls {
  head: number
  ranges: { start: number; end: number; ifMatch: string | undefined }[]
}

function counting(inner: Storage): { storage: Storage; calls: Calls } {
  const calls: Calls = { head: 0, ranges: [] }
  const storage: Storage = {
    ...inner,
    async head(key) { calls.head++; return inner.head(key) },
    async getRange(key, start, end, opts) {
      calls.ranges.push({ start, end, ifMatch: opts?.ifMatch })
      return inner.getRange(key, start, end, opts)
    },
  }
  return { storage, calls }
}

function footer(bytes = shard()): FileMetaData {
  return parquetMetadata(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer)
}

async function setup(bytes = shard()) {
  const data = new Map<string, Uint8Array>()
  const inner = memStorage(data)
  await inner.put(KEY, bytes)
  const etag = (await inner.head(KEY))!.etag!
  const errors: [RowGroupIndexPhase, string, string[]][] = []
  const index = memRowGroupIndex({
    onError: (e, phase, keys) => errors.push([phase, e instanceof Error ? e.constructor.name : String(e), [...keys]]),
  })
  const { storage, calls } = counting(inner)
  return { data, inner, storage, calls, etag, index, errors }
}

const QUERIES: [string, Pick<FetchOptions, 'binCol' | 'range' | 'filters'>][] = [
  ['everything', {}],
  ['a bin range inside one row group', { binCol: 'ts', range: { from: new Date(BASE + 2 * RG_MS + 600 * MIN), to: new Date(BASE + 2 * RG_MS + 700 * MIN) } }],
  ['a bin range spanning row groups 1-2', { binCol: 'ts', range: { from: new Date(BASE + RG_MS + 2000 * MIN), to: new Date(BASE + 2 * RG_MS + 100 * MIN) } }],
  ['a bin range past the shard', { binCol: 'ts', range: { from: new Date(BASE + 5 * RG_MS), to: new Date(BASE + 6 * RG_MS) } }],
  ['string values', { filters: [{ col: 'station_id', values: ['s00007', 's07600'] }] }],
  ['numeric values', { filters: [{ col: 'device_id', values: [2600, 9999] }] }],
  ['a numeric range', { filters: [{ col: 'device_id', range: { min: 4000, max: 5100 } }] }],
  ['values matching nothing', { filters: [{ col: 'station_id', values: ['zzz'] }] }],
  ['a bin range and a filter', {
    binCol: 'ts',
    range: { from: new Date(BASE), to: new Date(BASE + 3 * RG_MS) },
    filters: [{ col: 'device_id', range: { min: 7000, max: 7001 } } satisfies ColumnFilter],
  }],
]

describe('indexEntry', () => {
  test('keeps each row group\'s span, stats and one chunk per column', async () => {
    const { inner } = await setup()
    let metadata: FileMetaData | undefined
    const index: RowGroupIndex = {
      ...memRowGroupIndex(),
      async fill(_key, file) { metadata = file.metadata },
    }
    await fetchShardData(inner, KEY, { rowGroupIndex: index })
    const entry = indexEntry(metadata!)!
    expect(entry.rowGroups.map(({ chunks: _, ...g }) => g)).toEqual([0, 1, 2, 3].map(rg => ({
      rg,
      rowStart: rg * 2500,
      numRows: 2500,
      stats: {
        ts: [BASE + rg * RG_MS, BASE + (rg * 2500 + 2499) * MIN],
        station_id: [`s${(rg * 2500).toString().padStart(5, '0')}`, `s${(rg * 2500 + 2499).toString().padStart(5, '0')}`],
        device_id: [rg * 2500, rg * 2500 + 2499],
        value: [rg * 2500, rg * 2500 + 2499],
      },
    })))
    // Codecs once per schema; each row group's chunks as `[start, len0, …, len3]`
    // (the writer lays them out back to back).
    expect((JSON.parse(entry.schemaJson) as IndexSchema).codecs).toEqual(['SNAPPY', 'SNAPPY', 'SNAPPY', 'SNAPPY'])
    expect(entry.rowGroups.map(g => g.chunks)).toEqual(metadata!.row_groups.map(group => {
      const ranges = group.columns.map(c => [
        Number(c.meta_data!.dictionary_page_offset || c.meta_data!.data_page_offset),
        Number(c.meta_data!.total_compressed_size),
      ])
      return [ranges[0]![0], ...ranges.map(([, len]) => len)]
    }))
    expect(indexEntry(metadata!, ['ts'])!.rowGroups.map(g => Object.keys(g.stats))).toEqual(Array(4).fill(['ts']))
  })

  test('keeps TIMESTAMP stats (decoded to Date) as ms', () => {
    const entry = indexEntry(footer(shard(1, 'TIMESTAMP')), ['ts'])!
    expect(entry.rowGroups.map(g => g.stats)).toEqual([0, 1, 2, 3].map(rg => ({
      ts: [BASE + rg * RG_MS, BASE + (rg * 2500 + 2499) * MIN],
    })))
  })

  test('declines a nested schema', () => {
    const metadata = {
      version: 2,
      schema: [{ name: 'root', num_children: 1 }, { name: 'a', num_children: 1 }, { name: 'b', type: 'INT32' }],
      num_rows: 0n,
      row_groups: [],
      metadata_length: 0,
    } as FileMetaData
    expect(indexEntry(metadata)).toBe(null)
  })

  test('declines a column whose codec varies between row groups', () => {
    const metadata = footer()
    const rg1 = metadata.row_groups[1]!
    const columns = rg1.columns.map((c, i) => i === 2 ? { ...c, meta_data: { ...c.meta_data!, codec: 'ZSTD' as const } } : c)
    const mixed = { ...metadata, row_groups: metadata.row_groups.map(g => g === rg1 ? { ...g, columns } : g) }
    expect(indexEntry(metadata) === null).toBe(false)
    expect(indexEntry(mixed)).toBe(null)
  })

  test('chunk ranges: back to back as `[start, …lens]`, else as pairs', () => {
    expect(compactChunks([[4, 10], [14, 5], [19, 7]])).toEqual([4, 10, 5, 7])
    expect(chunkRanges([4, 10, 5, 7])).toEqual([[4, 10], [14, 5], [19, 7]])
    expect(compactChunks([[4, 10], [20, 5], [25, 7]])).toEqual([[4, 10], [20, 5], [25, 7]])
    expect(chunkRanges([[4, 10], [20, 5], [25, 7]])).toEqual([[4, 10], [20, 5], [25, 7]])
    expect(compactChunks([])).toEqual([])
    expect(chunkRanges([])).toEqual([])
  })
})

describe('fences', () => {
  // Row groups with `col`'s stats `[min, max]` (undefined: no stats).
  const groups = (col: string, stats: ([StatValue, StatValue] | undefined)[]): IndexedRowGroup[] =>
    stats.map((s, rg) => ({ rg, rowStart: rg, numRows: 1, stats: s === undefined ? {} : { [col]: s }, chunks: [] }))
  const ascending = (n: number): [number, number][] => Array.from({ length: n }, (_, i) => [2 * i, 2 * i + 1])

  test('a sorted column: one fence per row group, its min', () => {
    expect(fences(groups('c', ascending(8)))).toEqual(Array.from({ length: 8 }, (_, rg) => ['c', rg, 2 * rg]))
  })

  test(`fewer than ${MIN_FENCE_RGS} row groups: none`, () => {
    expect(fences(groups('c', ascending(MIN_FENCE_RGS - 1)))).toEqual([])
  })

  test('a value spanning row groups (max = next min) is sorted; overlapping row groups aren\'t', () => {
    const touching: [number, number][] = [[0, 5], [5, 5], [5, 9], ...ascending(8).slice(3).map(([a, b]): [number, number] => [a + 10, b + 10])]
    expect(fences(groups('c', touching)).map(([, , lo]) => lo)).toEqual([0, 5, 5, 16, 18, 20, 22, 24])
    const overlapping = touching.map(([a, b], i): [number, number] => i === 1 ? [5, 6] : i === 2 ? [5.5, 9] : [a, b])
    expect(fences(groups('c', overlapping))).toEqual([])
  })

  test('numbers compare numerically, integers and reals alike', () => {
    const stats: [number, number][] = [[-1e21, -1], [-0.5, 0], [0, 0.5], [1, 1.5], [2, 9], [9.5, 10], [11, 1e20], [1e21, 1e300]]
    expect(fences(groups('c', stats)).map(([, , lo]) => lo)).toEqual(stats.map(([a]) => a))
  })

  test('strings compare by UTF-8 bytes, not UTF-16 code units', () => {
    // '\uffff' < '😀' in UTF-8 (EF BF BF < F0 9F 98 80), > in UTF-16 (FFFF > D83D).
    const stats: [string, string][] = [['a', 'b'], ['b', 'c'], ['c', 'z'], ['z', 'é'], ['é', '☃'], ['☃', '\uffff'], ['\uffff', '😀'], ['😀', '😀']]
    expect(fences(groups('c', stats)).map(([, , lo]) => lo)).toEqual(stats.map(([a]) => a))
    expect(fences(groups('c', stats.map(([a, b]) => [b, a]).reverse() as [string, string][]))).toEqual([])
  })

  test('a row group without stats, a min above its max, or mixed types: not fenced', () => {
    const missing: ([number, number] | undefined)[] = ascending(8)
    missing[3] = undefined
    expect(fences(groups('c', missing))).toEqual([])
    const inverted = ascending(8)
    inverted[3] = [7, 6]
    expect(fences(groups('c', inverted))).toEqual([])
    const mixed: [StatValue, StatValue][] = ascending(8)
    mixed[7] = ['14', '15']
    expect(fences(groups('c', mixed))).toEqual([])
  })

  test('each sorted column, in stats key order', () => {
    const rgs = Array.from({ length: 8 }, (_, rg): IndexedRowGroup => ({
      rg, rowStart: rg, numRows: 1, chunks: [],
      stats: { b: [`k${rg}`, `k${rg}`], a: [0, 100], c: [rg, rg] },
    }))
    expect(fences(rgs).map(([col, rg]) => `${col}${rg}`).join(' ')).toEqual(
      'b0 b1 b2 b3 b4 b5 b6 b7 c0 c1 c2 c3 c4 c5 c6 c7',
    )
  })
})

describe('fetchShardData with a rowGroupIndex', () => {
  test.each(QUERIES)('%s: the index path returns the footer path\'s rows', async (_name, query) => {
    const { storage, index, errors } = await setup()
    const footerRows = await fetchShardData(storage, KEY, query)
    await fetchShardData(storage, KEY, { rowGroupIndex: index })   // fill
    expect([...index.entries.keys()]).toEqual([KEY])
    const indexRows = await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index })
    expect(indexRows).toEqual(footerRows)
    expect(errors).toEqual([])
  })

  test('a miss reads the footer and fills; a hit makes no head and no footer read', async () => {
    const { storage, calls, etag, index } = await setup()
    const query = QUERIES[1]![1]
    const trace1: FetchTrace[] = []
    const rows1 = await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index, trace: trace1 })
    expect(calls.head).toBe(1)
    expect(trace1.filter(t => t.phase === 'metadata').length).toBeGreaterThan(0)
    expect(index.entries.get(KEY)!.etag).toBe(etag)

    const trace2: FetchTrace[] = []
    const before = calls.ranges.length
    const rows2 = await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index, trace: trace2 })
    expect(rows2).toEqual(rows1)
    // Row-group granularity: all of row group 2 (rows are filtered later, in stitch).
    expect([rows2.length, rows2[0]!['ts'], rows2.at(-1)!['ts']]).toEqual([2500, BASE + 5000 * MIN, BASE + 7499 * MIN])
    expect(calls.head).toBe(1)
    expect(trace2.map(t => t.phase)).toEqual(trace2.map(() => 'data'))
    const ranges = calls.ranges.slice(before)
    expect(ranges.map(r => r.ifMatch)).toEqual(ranges.map(() => etag))
    // Only row group 2's chunks: every range starts at or past row group 1's last chunk.
    const rg2 = index.entries.get(KEY)!.entry.rowGroups[2]!
    const rg2Start = Math.min(...chunkRanges(rg2.chunks).map(([start]) => start))
    expect(ranges.every(r => r.start >= rg2Start)).toBe(true)
  })

  test('a dictionary-encoded column is read from its dictionary page', async () => {
    const n = 10_000
    const bytes = new Uint8Array(parquetWriteBuffer({
      columnData: [
        { name: 'ts', type: 'INT64', data: Array.from({ length: n }, (_, i) => BigInt(BASE + i * MIN)) },
        { name: 'kind', type: 'STRING', data: Array.from({ length: n }, (_, i) => ['a', 'b', 'c'][i % 3]!) },
      ],
      rowGroupSize: 2500,
      statistics: true,
    }))
    const kinds = footer(bytes).row_groups.map(g => g.columns[1]!.meta_data!)
    expect(kinds.map(md => [md.encodings, md.dictionary_page_offset! < md.data_page_offset])).toEqual(Array(4).fill([['RLE_DICTIONARY'], true]))
    const { storage, calls, index, errors } = await setup(bytes)
    const footerRows = await fetchShardData(storage, KEY, {})
    await fetchShardData(storage, KEY, { rowGroupIndex: index })   // fill
    const heads = calls.head
    const indexRows = await fetchShardData(storage, KEY, { rowGroupIndex: index })
    expect(calls.head).toBe(heads)
    expect(indexRows).toEqual(footerRows)
    expect(indexRows.slice(0, 4).map(r => r['kind'])).toEqual(['a', 'b', 'c', 'a'])
    expect(errors).toEqual([])
  })

  test('a rewritten shard conflicts, falls back to the footer path, and refills', async () => {
    const { inner, storage, index, errors } = await setup()
    await fetchShardData(storage, KEY, { rowGroupIndex: index })
    await inner.put(KEY, shard(2))
    const etag2 = (await inner.head(KEY))!.etag
    const query = { filters: [{ col: 'device_id', values: [3] }] }
    const rows = await fetchShardData(storage, KEY, { ...query, rowGroupIndex: index })
    expect([rows.length, rows[3]]).toEqual([2500, { ts: BASE + 3 * MIN, station_id: 's00003', device_id: 3, value: 6 }])
    expect(errors).toEqual([['read', EtagConflict.name, [KEY]]])
    expect(index.entries.get(KEY)!.etag).toBe(etag2)
  })

  test('a shard gone from storage drops its entry', async () => {
    const { data, storage, index } = await setup()
    await fetchShardData(storage, KEY, { rowGroupIndex: index })
    data.delete(KEY)
    expect(await fetchShardData(storage, KEY, { rowGroupIndex: index, tolerate404: true })).toEqual([])
    expect([...index.entries.keys()]).toEqual([])
  })

  test('a failed lookup is reported and the read takes the footer path', async () => {
    const { storage, calls, index, errors } = await setup()
    const failing: RowGroupIndex = {
      ...index,
      async lookup() { throw new Error('D1 unavailable') },
    }
    const rows = await fetchShardData(storage, KEY, { filters: [{ col: 'device_id', values: [3] }], rowGroupIndex: failing })
    expect([rows.length, rows[3]]).toEqual([2500, { ts: BASE + 3 * MIN, station_id: 's00003', device_id: 3, value: 3 }])
    expect(calls.head).toBe(1)
    expect(errors).toEqual([['lookup', 'Error', [KEY]]])
  })

  test('a fill goes to waitUntil when given', async () => {
    const { storage, index } = await setup()
    const pending: Promise<unknown>[] = []
    let filled = false
    const slow: RowGroupIndex = {
      ...index,
      async fill(key, file) {
        await new Promise(resolve => setTimeout(resolve, 10))
        await index.fill(key, file)
        filled = true
      },
    }
    await fetchShardData(storage, KEY, { rowGroupIndex: slow, waitUntil: p => pending.push(p) })
    expect([pending.length, filled]).toEqual([1, false])
    await Promise.all(pending)
    expect([...index.entries.keys()]).toEqual([KEY])
  })

  test('shouldFill declines a shard', async () => {
    const { storage } = await setup()
    const index = memRowGroupIndex({ shouldFill: (_key, md) => md.row_groups.length > 4 })
    await fetchShardData(storage, KEY, { rowGroupIndex: index })
    expect([...index.entries.keys()]).toEqual([])
  })
})

describe('maxFooterBytes', () => {
  // The parquet footer length field, from the last 8 bytes.
  const footerBytes = (bytes: Uint8Array): number =>
    new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(bytes.byteLength - 8, true)
  const bytes = shard()
  const n = footerBytes(bytes)

  test('an unindexed footer over the cap throws FooterTooLarge after reading only the tail', async () => {
    const { storage, calls, etag, index, errors } = await setup(bytes)
    // A tail shorter than the footer: refusing it must not fetch the rest.
    const err = await fetchShardData(storage, KEY, { rowGroupIndex: index, maxFooterBytes: n - 1, initialFetchSize: 256 }).catch(e => e)
    expect(err).toBeInstanceOf(FooterTooLarge)
    expect([err.key, err.footerBytes, err.maxFooterBytes]).toEqual([KEY, n, n - 1])
    expect(n).toBeGreaterThan(256)
    expect(calls.ranges).toEqual([{ start: bytes.byteLength - 256, end: bytes.byteLength, ifMatch: etag }])
    expect(errors).toEqual([['footer-too-large', FooterTooLarge.name, [KEY]]])
    expect([...index.entries.keys()]).toEqual([])
  })

  test('a footer at the cap parses, with the same reads as without a cap', async () => {
    const { storage, calls, index, errors } = await setup(bytes)
    const uncapped = await fetchShardData(storage, KEY, QUERIES[1]![1])
    const reads = calls.ranges.splice(0)
    const capped = await fetchShardData(storage, KEY, { ...QUERIES[1]![1], rowGroupIndex: index, maxFooterBytes: n })
    expect(capped).toEqual(uncapped)
    expect(calls.ranges).toEqual(reads)
    expect([...index.entries.keys()]).toEqual([KEY])
    expect(errors).toEqual([])
  })

  test('the tail is read once when the footer is longer than it', async () => {
    const { storage, calls } = await setup(bytes)
    await fetchShardData(storage, KEY, { maxFooterBytes: n, initialFetchSize: 256 })
    const size = bytes.byteLength
    expect(calls.ranges.slice(0, 2).map(r => [r.start, r.end])).toEqual([[size - 256, size], [size - n - 8, size - 256]])
  })

  test('an indexed key is served under any cap', async () => {
    const { inner, storage, index, errors } = await setup(bytes)
    expect(await fillFromStorage(index, inner, KEY)).toBe(true)
    const rows = await fetchShardData(storage, KEY, { ...QUERIES[4]![1], rowGroupIndex: index, maxFooterBytes: 1 })
    expect(rows).toEqual(await fetchShardData(inner, KEY, QUERIES[4]![1]))
    expect(errors).toEqual([])
  })
})

describe('fillFromStorage', () => {
  test('fills from a head and the footer; a gone object drops its entry', async () => {
    const { data, inner, storage, calls, etag, index } = await setup()
    expect(await fillFromStorage(index, inner, KEY)).toBe(true)
    expect(index.entries.get(KEY)!.etag).toBe(etag)
    await fetchShardData(storage, KEY, { rowGroupIndex: index })
    expect(calls.head).toBe(0)
    data.delete(KEY)
    expect(await fillFromStorage(index, inner, KEY)).toBe(false)
    expect([...index.entries.keys()]).toEqual([])
  })
})

describe('parquetBackend with a rowGroupIndex', () => {
  const TIER: Tier = { name: 't', bin: '1h', shards: ['1d'] }
  const seg = (keys: string[]): FetchSegment => ({ from: new Date(0), to: new Date(0), shardTier: TIER, keys })

  test('one lookup per segment, from backend defaults', async () => {
    const inner = memStorage()
    const keys = ['k0.parquet', 'k1.parquet', 'k2.parquet']
    for (const [i, k] of keys.entries()) await inner.put(k, shard(i + 1))
    const index = memRowGroupIndex()
    const lookups: string[][] = []
    const counted: RowGroupIndex = {
      ...index,
      async lookup(ks, q) { lookups.push([...ks]); return index.lookup(ks, q) },
    }
    const backend = parquetBackend(inner, undefined, { rowGroupIndex: counted })
    const opts = { filters: [{ col: 'device_id', values: [5] }] }
    const cold = await backend.fetchSegment(seg(keys), opts)
    const warm = await backend.fetchSegment(seg(keys), opts)
    expect(warm).toEqual(cold)
    // Row group 0 of each shard, in key order.
    expect([cold.length, cold[5]!['value'], cold[2505]!['value'], cold[5005]!['value']]).toEqual([7500, 5, 10, 15])
    expect(lookups).toEqual([keys, keys])
    expect([...index.entries.keys()].sort()).toEqual(keys)
  })
})
