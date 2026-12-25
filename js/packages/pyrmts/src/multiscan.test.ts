// Multi-scan read primitives: `seriesFor` within one archive and
// `seriesAcrossGroups` across sealed groups. Fixture: three scans, `a`
// constant, `b` changes then vanishes, `c` appears late.

import { describe, expect, test } from 'vitest'
import {
  seriesAcrossGroups,
  seriesFor,
  type MultiScan,
  type MultiScanIndexEntry,
} from './multiscan.js'
import type { Metric, Pyramid } from './types.js'

const SCHEMA: Pick<Pyramid, 'binCol' | 'dims' | 'metrics'> = {
  binCol: 'dt',
  dims: [{ name: 'path', type: 'string' }],
  metrics: [
    { name: 'b', monoid: 'count' } as Metric,
    { name: 'o', monoid: 'count' } as Metric,
  ],
}

// The interval-encoded MultiScan for the shared fixture: `a` spans [0,2]; `b`
// splits at its change then ends before s2; `c` only s2 (O(#changes) rows).
const MS: MultiScan = {
  scans: ['s0', 's1', 's2'],
  encoder: 'interval',
  rows: [
    { dt: 0, path: 'a', b: 10, o: 1, __scan_lo: 0, __scan_hi: 2 },
    { dt: 0, path: 'b', b: 20, o: 2, __scan_lo: 0, __scan_hi: 0 },
    { dt: 0, path: 'b', b: 30, o: 3, __scan_lo: 1, __scan_hi: 1 },
    { dt: 0, path: 'c', b: 5, o: 1, __scan_lo: 2, __scan_hi: 2 },
  ],
}

describe('seriesFor (over-time line)', () => {
  test('constant, dies, born-late', () => {
    const line = (path: string) => seriesFor(MS, SCHEMA, { dt: 0, path }).map(p => [p.scan, p.state.b, p.state.o])
    // `a` constant; `b` present then absent (→ identity 0); `c` absent then born.
    expect(line('a')).toEqual([['s0', 10, 1], ['s1', 10, 1], ['s2', 10, 1]])
    expect(line('b')).toEqual([['s0', 20, 2], ['s1', 30, 3], ['s2', 0, 0]])
    expect(line('c')).toEqual([['s0', 0, 0], ['s1', 0, 0], ['s2', 5, 1]])
  })
})

describe('seriesAcrossGroups (capped-K stitching)', () => {
  // Two sealed groups covering a path 'a' over four scans.
  const groupA: MultiScan = {
    scans: ['s0', 's1'], encoder: 'interval',
    rows: [{ dt: 0, path: 'a', b: 10, o: 1, __scan_lo: 0, __scan_hi: 1 }],
  }
  const groupB: MultiScan = {
    scans: ['s2', 's3'], encoder: 'interval',
    rows: [
      { dt: 0, path: 'a', b: 20, o: 2, __scan_lo: 0, __scan_hi: 0 },
      { dt: 0, path: 'a', b: 30, o: 3, __scan_lo: 1, __scan_hi: 1 },
    ],
  }
  const entry = (key: string, periodStart: number, scans: string[]): MultiScanIndexEntry => ({
    dataset: 'ot', tier: 'base', shardDur: '1mo', periodStart, periodEnd: periodStart + 1,
    key, scans, encoder: 'interval', writtenAt: 0,
  })

  test('orders groups by scan span and concatenates each group series', async () => {
    // Entries deliberately out of order — seriesAcrossGroups sorts by periodStart.
    const entries = [entry('B', 100, ['s2', 's3']), entry('A', 0, ['s0', 's1'])]
    const load = async (k: string) => (k === 'A' ? groupA : groupB)
    const line = await seriesAcrossGroups(entries, SCHEMA, { dt: 0, path: 'a' }, load)
    expect(line.map(p => [p.scan, p.state.b, p.state.o])).toEqual([
      ['s0', 10, 1], ['s1', 10, 1], ['s2', 20, 2], ['s3', 30, 3],
    ])
  })

  test('a key-filtered PARTIAL MultiScan yields the same series (footer-pruned load)', () => {
    // A group holding many paths; the pruned load returns only 'a'-key rows +
    // the full scans list. seriesFor must be identical to the full-group read.
    const full: MultiScan = {
      scans: ['s0', 's1'], encoder: 'interval',
      rows: [
        { dt: 0, path: 'a', b: 10, o: 1, __scan_lo: 0, __scan_hi: 1 },
        { dt: 0, path: 'zzz', b: 99, o: 9, __scan_lo: 0, __scan_hi: 1 }, // other keys
        { dt: 0, path: 'mmm', b: 77, o: 7, __scan_lo: 0, __scan_hi: 0 },
      ],
    }
    const partial: MultiScan = {
      scans: ['s0', 's1'], encoder: 'interval',
      rows: [{ dt: 0, path: 'a', b: 10, o: 1, __scan_lo: 0, __scan_hi: 1 }], // only 'a'
    }
    expect(seriesFor(partial, SCHEMA, { dt: 0, path: 'a' }))
      .toEqual(seriesFor(full, SCHEMA, { dt: 0, path: 'a' }))
  })
})
