/** Each instant as `YYYY-MM-DD`, `YYYY-MM-DD HH:MM` or `YYYY-MM-DD
 *  HH:MM:SS` (UTC, no zone suffix), at the coarsest precision that shows
 *  all of them exactly. Format a slot's start with its end
 *  (`fmtInstants(start, end)[0]`) so a 1h slot starting at midnight reads
 *  `2027-01-01 00:00`, like its neighbors. */
export declare function fmtInstants(...ts: (string | number)[]): string[];
/** One instant at the coarsest precision that shows it exactly. */
export declare function fmtInstant(t: string | number): string;
/** A slot's `[start, end)` span at one shared precision: `2026-07-01 →
 *  2026-08-01` for whole days, else `2027-01-01 00:00 → 2027-01-01 01:00
 *  UTC`. */
export declare function fmtSpan(start: string | number, end: string | number): string;
//# sourceMappingURL=fmt.d.ts.map