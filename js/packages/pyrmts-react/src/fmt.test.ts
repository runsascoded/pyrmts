import { describe, expect, test } from 'vitest'

import { fmtInstant, fmtInstants, fmtSpan } from './fmt.js'

describe('fmtSpan', () => {
  test('whole days: dates only, no zone', () => {
    expect(fmtSpan('2026-07-01T00:00:00.000Z', '2026-08-01T00:00:00.000Z')).toBe('2026-07-01 → 2026-08-01')
  })

  test('sub-day slots keep their hours', () => {
    expect(fmtSpan('2027-01-01T00:00:00.000Z', '2027-01-01T01:00:00.000Z')).toBe('2027-01-01 00:00 → 2027-01-01 01:00 UTC')
    expect(fmtSpan('2027-01-01T00:13:00Z', '2027-01-01T00:14:00Z')).toBe('2027-01-01 00:13 → 2027-01-01 00:14 UTC')
  })

  test('one sub-day bound puts both at minute precision', () => {
    expect(fmtSpan('2026-12-31T12:00:00.000Z', '2027-01-01T00:00:00.000Z')).toBe('2026-12-31 12:00 → 2027-01-01 00:00 UTC')
  })

  test('takes ms too', () => {
    expect(fmtSpan(Date.parse('2026-08-01T00:00:00Z'), Date.parse('2026-08-02T00:00:00Z'))).toBe('2026-08-01 → 2026-08-02')
  })
})

describe('fmtInstants', () => {
  test('one precision for all: a sub-day end puts a midnight start at minutes', () => {
    expect(fmtInstants('2027-01-01T00:00:00.000Z', '2027-01-01T01:00:00.000Z')).toEqual(['2027-01-01 00:00', '2027-01-01 01:00'])
    expect(fmtInstants('2027-01-01T00:00:00.000Z', '2027-01-02T00:00:00.000Z')).toEqual(['2027-01-01', '2027-01-02'])
  })
})

describe('fmtInstant', () => {
  test('coarsest exact precision', () => {
    expect([
      fmtInstant('2026-08-16T00:00:00.000Z'),
      fmtInstant('2026-08-16T12:00:00.000Z'),
      fmtInstant(Date.parse('2026-08-16T12:00:05.250Z')),
    ]).toEqual([
      '2026-08-16',
      '2026-08-16 12:00',
      '2026-08-16 12:00:05',
    ])
  })
})
