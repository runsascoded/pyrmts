import { createElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, test } from 'vitest'

import type { PyramidCoverSegment, PyramidTierCoverStatus } from 'pyrmts'
import { CoverTip, coverageWindow, coverTipState, monthGridlines, spotlightClass, type CoverTipState } from './cover-timeline.js'

const MS_PER_DAY = 86_400_000
const t = (s: string) => Date.parse(s)

describe('coverageWindow', () => {
  test('pads 2% of the span for long histories', () => {
    // 100-day span → pad = 2 days.
    const genesis = t('2026-01-01T00:00:00Z')
    const now = genesis + 100 * MS_PER_DAY
    expect(coverageWindow(genesis, now)).toEqual({
      genesis: genesis - 2 * MS_PER_DAY,
      now,
    })
  })

  test('pads at least 1 day for short histories', () => {
    // 10-day span → 2% = 0.2 days → clamped to 1 day.
    const genesis = t('2026-08-01T00:00:00Z')
    const now = genesis + 10 * MS_PER_DAY
    expect(coverageWindow(genesis, now)).toEqual({
      genesis: genesis - MS_PER_DAY,
      now,
    })
  })
})

describe('spotlightClass', () => {
  test('no highlight → empty suffix (default rendering, all callers)', () => {
    expect(spotlightClass(null, '32d', '1m')).toBe('')
    expect(spotlightClass(undefined, '32d', '1m')).toBe('')
  })

  test('matching rung → lit; every other rung → faded', () => {
    const hl = { tier: '32d', shardDur: '1m' }
    expect(spotlightClass(hl, '32d', '1m')).toBe(' tt-hl')
    expect(spotlightClass(hl, '32d', '2d')).toBe(' tt-faded') // same tier, other rung
    expect(spotlightClass(hl, '8d', '1m')).toBe(' tt-faded')  // other tier, same shardDur
  })
})

describe('monthGridlines', () => {
  test('first-of-month lines from at-or-before genesis; January is major + year-labeled', () => {
    expect(monthGridlines(t('2025-11-15T06:00:00Z'), t('2026-02-10T00:00:00Z'))).toEqual([
      { t: t('2025-11-01T00:00:00Z'), label: 'Nov', major: false },
      { t: t('2025-12-01T00:00:00Z'), label: 'Dec', major: false },
      { t: t('2026-01-01T00:00:00Z'), label: '2026', major: true },
      { t: t('2026-02-01T00:00:00Z'), label: 'Feb', major: false },
    ])
  })

  test('genesis on a month boundary starts exactly there', () => {
    expect(monthGridlines(t('2026-07-01T00:00:00Z'), t('2026-08-16T00:00:00Z'))).toEqual([
      { t: t('2026-07-01T00:00:00Z'), label: 'Jul', major: false },
      { t: t('2026-08-01T00:00:00Z'), label: 'Aug', major: false },
    ])
  })
})

/** A consumer's segment shape with a field of its own (ctbk's snapshot adds
 *  R2 `bytes` to present segments). */
type SizedTier = PyramidTierCoverStatus & { segments: (PyramidCoverSegment & { bytes?: number })[] }

function makeTier(tier: string, bin: string, segments: SizedTier['segments']): SizedTier {
  return {
    tier,
    bin,
    maxRung: '1mo',
    rungs: [],
    segments,
    totalExpected: segments.length,
    totalPresent: segments.filter(s => s.status === 'present').length,
    totalPending: 0,
    complete: true,
    firstMissingPeriod: null,
    lastMaxBoundary: '2027-01-01T00:00:00.000Z',
    dustAgeSec: 0,
    staleShardCount: 0,
  }
}

const DUST = { start: '2027-01-01T00:00:00.000Z', end: '2027-01-01T01:00:00.000Z', shardDur: '1h', status: 'present', key: 'avail/15min/1h/2027-01-01T00.parquet', bytes: 2048 } as const
const MISSING = { start: '2026-11-01T00:00:00.000Z', end: '2026-12-01T00:00:00.000Z', shardDur: '1mo', status: 'missing', buildableAt: '2026-12-01T06:00:00.000Z' } as const
const AVAIL = makeTier('15min', '15min', [MISSING, DUST])

const tipHtml = (tip: CoverTipState<SizedTier>, clickable: boolean, tipExtra?: (seg: SizedTier['segments'][number], tier: SizedTier) => unknown) =>
  renderToStaticMarkup(createElement(CoverTip<SizedTier>, { tip, clickable, tipExtra: tipExtra as never }))

describe('coverTipState', () => {
  test('counts bins exactly, calendar units included', () => {
    const bins = (bin: string, seg: SizedTier['segments'][number]) => coverTipState(makeTier('t', bin, [seg]), seg).bins
    const feb = { start: '2026-02-01T00:00:00.000Z', end: '2026-03-01T00:00:00.000Z', shardDur: '1mo', status: 'present' } as const
    const year = { start: '2026-01-01T00:00:00.000Z', end: '2027-01-01T00:00:00.000Z', shardDur: '1y', status: 'present' } as const
    expect([bins('15min', DUST), bins('1d', feb), bins('1mo', year), bins('1run', year)]).toEqual([
      { count: 4, bin: '15min' },
      { count: 28, bin: '1d' },
      { count: 12, bin: '1mo' },
      undefined,
    ])
  })
})

describe('CoverTip', () => {
  test('a sub-day slot: span to the minute, bin count, then `tipExtra`, then its key', () => {
    const extra = (seg: SizedTier['segments'][number], tier: SizedTier) =>
      createElement('div', { className: 'extra' }, `${tier.tier} ${seg.bytes} B`)
    expect(tipHtml(coverTipState(AVAIL, DUST), true, extra)).toBe([
      '<div class="tt-tooltip-title">15min · 1h · <span class="tt-status-present">present</span></div>',
      '<div>2027-01-01 00:00 → 2027-01-01 01:00 UTC</div>',
      '<div>4 × 15min bins</div>',
      '<div class="extra">15min 2048 B</div>',
      '<div class="tt-tooltip-key">avail/15min/1h/2027-01-01T00.parquet</div>',
      '<div class="tt-tooltip-hint">click to browse</div>',
    ].join(''))
  })

  test('a whole-month slot reads in days; `buildableAt` to the minute', () => {
    expect(tipHtml(coverTipState(AVAIL, MISSING), false)).toBe([
      '<div class="tt-tooltip-title">15min · 1mo · <span class="tt-status-missing">missing</span></div>',
      '<div>2026-11-01 → 2026-12-01</div>',
      '<div>2,880 × 15min bins</div>',
      '<div>buildable at 2026-12-01 06:00 UTC</div>',
    ].join(''))
  })

  test('`extraTips` rows skip `tipExtra`', () => {
    const tip: CoverTipState<SizedTier> = { tier: '15min', shardDur: '1h', status: 'live tip', key: 'avail/tip.parquet', uploaded: Date.parse('2027-01-01T00:42:07.500Z') }
    expect(tipHtml(tip, false, () => { throw new Error('called') })).toBe([
      '<div class="tt-tooltip-title">15min · 1h · <span class="tt-status-live-tip">live tip</span></div>',
      '<div>uploaded 2027-01-01 00:42:07 UTC</div>',
      '<div class="tt-tooltip-key">avail/tip.parquet</div>',
    ].join(''))
  })
})
