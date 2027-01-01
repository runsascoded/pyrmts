// UTC instant formatting for tooltips and omnibar labels: as coarse as
// shows every given instant exactly, so day-aligned max-rung slots read
// `2026-07-01` while sub-day dust slots (1min / 1h / 12h rungs) keep their
// hours instead of collapsing to `2027-01-01 → 2027-01-01`.

const MS_PER_MIN = 60_000
const MS_PER_DAY = 86_400_000

const toMs = (t: string | number) => typeof t === 'number' ? t : Date.parse(t)

/** ISO prefix length that shows every instant exactly: 10 (date), 16 (to
 *  the minute) or 19 (to the second). */
function precision(ms: number[]): number {
  if (ms.every(t => t % MS_PER_DAY === 0)) return 10
  if (ms.every(t => t % MS_PER_MIN === 0)) return 16
  return 19
}

const fmt = (t: number, width: number) => new Date(t).toISOString().slice(0, width).replace('T', ' ')

/** Each instant as `YYYY-MM-DD`, `YYYY-MM-DD HH:MM` or `YYYY-MM-DD
 *  HH:MM:SS` (UTC, no zone suffix), at the coarsest precision that shows
 *  all of them exactly. Format a slot's start with its end
 *  (`fmtInstants(start, end)[0]`) so a 1h slot starting at midnight reads
 *  `2027-01-01 00:00`, like its neighbors. */
export function fmtInstants(...ts: (string | number)[]): string[] {
  const ms = ts.map(toMs)
  const width = precision(ms)
  return ms.map(t => fmt(t, width))
}

/** One instant at the coarsest precision that shows it exactly. */
export function fmtInstant(t: string | number): string {
  return fmtInstants(t)[0]!
}

/** A slot's `[start, end)` span at one shared precision: `2026-07-01 →
 *  2026-08-01` for whole days, else `2027-01-01 00:00 → 2027-01-01 01:00
 *  UTC`. */
export function fmtSpan(start: string | number, end: string | number): string {
  const [a, b] = fmtInstants(start, end)
  return a!.length === 10 ? `${a} → ${b}` : `${a} → ${b} UTC`
}
