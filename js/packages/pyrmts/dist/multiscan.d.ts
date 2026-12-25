import type { Pyramid, Row } from './types.js';
export declare const SCAN_COL = "__scan";
export declare const SCAN_LO = "__scan_lo";
export declare const SCAN_HI = "__scan_hi";
export type MultiScanEncoder = 'interval' | 'densify';
/** A consolidated tile plus the ordered member-scan labels its folded indices
 * refer to, and (when present) each scan's content digest. */
export interface MultiScan {
    rows: Row[];
    scans: string[];
    encoder: MultiScanEncoder;
    digests?: Record<string, string>;
}
type Schema = Pick<Pyramid, 'binCol' | 'dims' | 'metrics'>;
/** `[state, ...]` value tuple over the concatenated monoid state columns. */
export type State = unknown[];
/** One over-time point: a scan label and the key's state in that scan (the
 * monoid identity when the key is absent). */
export interface SeriesPoint {
    scan: string;
    state: Row;
}
export declare function keyStateCols(schema: Schema): {
    keyCols: string[];
    stateCols: string[];
};
/** The monoid identity per state column — the fill for an absent cell. Mirrors
 * Python `_identities`: additive (sum/count) → 0, histogram → null. */
export declare function identities(schema: Schema): Record<string, number | null>;
/** A key's value stream across every member scan (the "size over time" line) —
 * `[{ scan, state }]`, absent scans carrying the monoid identity. `key` is a
 * row carrying the key columns (`binCol` + dims).
 *
 * Reads only rows matching `key` (no cross-key normalization, no total-key
 * assumption), so a key-filtered *partial* `MultiScan` — just that key's interval
 * rows plus the group's full `scans` list — yields the identical result. A
 * footer-pruned reader can therefore stay O(pruned) per group. */
export declare function seriesFor(ms: MultiScan, schema: Schema, key: Row): SeriesPoint[];
/** One archive's row of the manifest (`pyramid_multiscans`). `scans` is the
 * ordered member list: the archive rows' `__scan_lo` / `__scan_hi` index into
 * it. */
export interface MultiScanIndexEntry {
    dataset: string;
    tier: string;
    shardDur: string;
    periodStart: number;
    periodEnd: number;
    key: string;
    scans: string[];
    encoder: MultiScanEncoder;
    writtenAt: number;
    digests?: Record<string, string>;
}
/** Stitch a key's over-time line across capped-K sealed groups: order the tile's
 * manifest entries by scan span, load each group's shard (via `load` — the
 * consumer's footer-pruned fetch), `seriesFor` within it, and concat in scan
 * order. Keeps the IO in the consumer and the routing/ordering in pyrmts. Pass
 * only one tile's entries (one dataset + tier + period lineage). */
export declare function seriesAcrossGroups(entries: MultiScanIndexEntry[], schema: Schema, key: Row, load: (archiveKey: string) => Promise<MultiScan>): Promise<SeriesPoint[]>;
export {};
//# sourceMappingURL=multiscan.d.ts.map