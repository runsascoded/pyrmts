// Calendar-floor parity (`specs/calendar-units.md`): `floorToSpan` is the
// deployed normative reference — `fixtures/calendar-floors.json` was
// generated from it and is asserted verbatim by BOTH suites (Python twin:
// `python/pyrmts/tests/test_axis.py::test_calendar_floor_parity`), so
// either implementation drifting from the contract fails its suite.

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { describe, expect, test } from 'vitest'

import { addSpan, binsInRange, floorToSpan, nominalMs, parseDuration } from './axis.js'
import type { Duration } from './types.js'

interface FloorCase { span: string; t: string; floor: string }

describe('floorToSpan calendar parity', () => {
  test('reproduces fixtures/calendar-floors.json exactly', () => {
    const fixture = JSON.parse(
      readFileSync(join(__dirname, '../../../../fixtures/calendar-floors.json'), 'utf8'),
    ) as { cases: FloorCase[] }
    const got = fixture.cases.map(c => ({
      ...c,
      floor: floorToSpan(new Date(c.t), parseDuration(c.span as never)).toISOString(),
    }))
    expect(got).toEqual(fixture.cases)
  })

  test('Nmo spans that do not divide 12 drift on the year-0 month grid', () => {
    // From 2026-01 the 5mo grid is …, 2025-11, 2026-04, 2026-09, … —
    // year-crossing drift is inherent to widths that don't divide 12
    // (`specs/calendar-composition-and-query-limits.md` §1).
    const span5 = { count: 5, unit: 'mo' } as const
    expect(floorToSpan(new Date('2026-01-15T12:00:00Z'), span5).toISOString()).toBe('2025-11-01T00:00:00.000Z')
    expect(floorToSpan(new Date('2026-05-10T00:00:00Z'), span5).toISOString()).toBe('2026-04-01T00:00:00.000Z')
    expect(floorToSpan(new Date('2026-04-01T00:00:00Z'), span5).toISOString()).toBe('2026-04-01T00:00:00.000Z')
    expect(floorToSpan(new Date('2026-09-30T23:59:59Z'), span5).toISOString()).toBe('2026-09-01T00:00:00.000Z')
    expect(floorToSpan(new Date('2026-05-10T00:00:00Z'), { count: 7, unit: 'mo' }).toISOString()).toBe('2025-12-01T00:00:00.000Z')
  })

  test('Ny ≡ (12N)mo identity under year-0 anchoring', () => {
    const t = new Date('2026-05-10T00:00:00Z')
    expect(floorToSpan(t, { count: 48, unit: 'mo' }).toISOString()).toBe('2024-01-01T00:00:00.000Z')
    expect(floorToSpan(t, { count: 4, unit: 'y' }).toISOString()).toBe('2024-01-01T00:00:00.000Z')
  })
})

// `binsInRange` stepped bin by bin (its former body): the oracle its closed
// form must match.
function binsByStepping(from: Date, to: Date, bin: Duration): number {
  if (to <= from) return 0
  const span = parseDuration(bin)
  let n = 0
  for (let t = floorToSpan(from, span); t < to; t = addSpan(t, span)) n++
  return n
}

// Seeded, so a failure reproduces.
function mulberry32(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const BINS: Duration[] = ['1min', '15min', '1h', '3h', '6h', '12h', '1d', '3d', '7d', '14d', '1mo', '2mo', '3mo', '5mo', '6mo', '1y', '2y', '4y']

describe('binsInRange', () => {
  const at = (iso: string) => new Date(iso)

  test('counts span-aligned bins overlapping [from, to)', () => {
    expect(binsInRange(at('2026-01-01T00:07Z'), at('2026-01-01T01:00Z'), '15min')).toBe(4)
    expect(binsInRange(at('2026-01-01T00:07Z'), at('2026-01-01T01:00:00.001Z'), '15min')).toBe(5)
    expect(binsInRange(at('2026-01-01Z'), at('2026-04-01Z'), '1mo')).toBe(3)
    expect(binsInRange(at('2026-01-01Z'), at('2026-04-01Z'), '3mo')).toBe(1)
    expect(binsInRange(at('2026-01-01Z'), at('2026-04-01T00:00:00.001Z'), '3mo')).toBe(2)
    // 5mo bins from 2025-11, 2026-04 and 2026-09 overlap 2026.
    expect(binsInRange(at('2026-01-01Z'), at('2027-01-01Z'), '5mo')).toBe(3)
    expect(binsInRange(at('2013-06-01Z'), at('2027-02-01Z'), '1mo')).toBe(164)
    expect(binsInRange(at('2013-06-01Z'), at('2027-02-01Z'), '1y')).toBe(15)
    expect(binsInRange(at('2026-01-01Z'), at('2026-01-01Z'), '1d')).toBe(0)
    expect(binsInRange(at('2026-01-02Z'), at('2026-01-01Z'), '1d')).toBe(0)
  })

  test('matches stepping bin by bin', () => {
    const rand = mulberry32(20261231)
    const int = (n: number) => Math.floor(rand() * n)
    const lo = Date.parse('1990-01-01Z')
    const hi = Date.parse('2030-01-01Z')
    // Raw, or floored to a day, a month or the bin.
    const align = (t: number, bin: Duration): Date => {
      const d = new Date(t)
      switch (int(4)) {
        case 0: return d
        case 1: return floorToSpan(d, parseDuration('1d'))
        case 2: return floorToSpan(d, parseDuration('1mo'))
        default: return floorToSpan(d, parseDuration(bin))
      }
    }
    const mismatches: [string, string, Duration, number, number][] = []
    for (let i = 0; i < 20_000; i++) {
      const bin = BINS[int(BINS.length)]!
      // Log-uniform from a minute to ~13 years, at most 2,000 bins (the
      // oracle's cost).
      const maxMs = Math.min(13 * 365.25 * 86_400_000, 2_000 * nominalMs(bin))
      const len = Math.exp(Math.log(60_000) + rand() * Math.log(maxMs / 60_000))
      const from = align(lo + Math.floor(rand() * (hi - lo)), bin)
      const to = align(from.getTime() + Math.floor(len), bin)
      const got = binsInRange(from, to, bin)
      const want = binsByStepping(from, to, bin)
      if (got !== want) mismatches.push([from.toISOString(), to.toISOString(), bin, got, want])
    }
    expect(mismatches).toEqual([])
  })
})
