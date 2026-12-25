// Multi-scan read primitives: the over-time line of one key across
// consolidated multi-scan archives (disky's over-time groups). See
// ../../../../specs/done/multi-scan-consolidation.md.
//
// A multi-scan archive folds a re-observation (scan) axis into one tile. The
// `interval` encoder stores one row per maximal run of consecutive scans in
// which a key is present with constant state (SCD-2), with `__scan_lo` /
// `__scan_hi` bounds into the archive's ordered `scans`; `densify` stores the
// full key×scan grid with a `__scan` column. These functions are pure over an
// in-memory `MultiScan`; the consumer does the IO.
//
// State/identity: additive monoids (sum/count) fill an absent cell with 0,
// histogram with null; a real row never equals the all-identity tuple, so
// "absent" and "present" never collide.
import { stateColumns } from './monoids.js';
export const SCAN_COL = '__scan';
export const SCAN_LO = '__scan_lo';
export const SCAN_HI = '__scan_hi';
export function keyStateCols(schema) {
    const keyCols = [schema.binCol, ...schema.dims.map(d => d.name)];
    const stateCols = schema.metrics.flatMap(m => stateColumns(m.monoid, m.name));
    return { keyCols, stateCols };
}
/** The monoid identity per state column — the fill for an absent cell. Mirrors
 * Python `_identities`: additive (sum/count) → 0, histogram → null. */
export function identities(schema) {
    const ids = {};
    for (const m of schema.metrics) {
        const additive = m.monoid === 'sum' || m.monoid === 'count';
        for (const c of stateColumns(m.monoid, m.name))
            ids[c] = additive ? 0 : null;
    }
    return ids;
}
function idTuple(schema, stateCols) {
    const ids = identities(schema);
    return stateCols.map(c => ids[c]);
}
function keyStr(row, keyCols) {
    return JSON.stringify(keyCols.map(c => row[c] ?? null));
}
function stateOf(row, stateCols) {
    return stateCols.map(c => row[c] ?? null);
}
function keyIntervals(ms, keyCols, stateCols) {
    const out = new Map();
    for (const r of ms.rows) {
        const k = keyStr(r, keyCols);
        let e = out.get(k);
        if (!e) {
            e = { keyRow: r, runs: [] };
            out.set(k, e);
        }
        e.runs.push({ lo: Number(r[SCAN_LO]), hi: Number(r[SCAN_HI]), state: stateOf(r, stateCols) });
    }
    return out;
}
function asOf(runs, idx, id) {
    for (const run of runs)
        if (run.lo <= idx && idx <= run.hi)
            return run.state;
    return id;
}
/** A key's value stream across every member scan (the "size over time" line) —
 * `[{ scan, state }]`, absent scans carrying the monoid identity. `key` is a
 * row carrying the key columns (`binCol` + dims).
 *
 * Reads only rows matching `key` (no cross-key normalization, no total-key
 * assumption), so a key-filtered *partial* `MultiScan` — just that key's interval
 * rows plus the group's full `scans` list — yields the identical result. A
 * footer-pruned reader can therefore stay O(pruned) per group. */
export function seriesFor(ms, schema, key) {
    const { keyCols, stateCols } = keyStateCols(schema);
    const id = idTuple(schema, stateCols);
    const k = keyStr(key, keyCols);
    const toRow = (state) => Object.fromEntries(stateCols.map((c, i) => [c, state[i]]));
    if (ms.encoder === 'interval') {
        const runs = keyIntervals(ms, keyCols, stateCols).get(k)?.runs ?? [];
        return ms.scans.map((scan, j) => ({ scan, state: toRow(asOf(runs, j, id)) }));
    }
    const byScan = new Map();
    for (const r of ms.rows) {
        if (keyStr(r, keyCols) === k)
            byScan.set(Number(r[SCAN_COL]), stateOf(r, stateCols));
    }
    return ms.scans.map((scan, j) => ({ scan, state: toRow(byScan.get(j) ?? id) }));
}
/** Stitch a key's over-time line across capped-K sealed groups: order the tile's
 * manifest entries by scan span, load each group's shard (via `load` — the
 * consumer's footer-pruned fetch), `seriesFor` within it, and concat in scan
 * order. Keeps the IO in the consumer and the routing/ordering in pyrmts. Pass
 * only one tile's entries (one dataset + tier + period lineage). */
export async function seriesAcrossGroups(entries, schema, key, load) {
    const ordered = [...entries].sort((a, b) => {
        if (a.periodStart !== b.periodStart)
            return a.periodStart - b.periodStart;
        const [a0, b0] = [a.scans[0] ?? '', b.scans[0] ?? ''];
        return a0 < b0 ? -1 : a0 > b0 ? 1 : 0;
    });
    const out = [];
    for (const e of ordered) {
        const ms = await load(e.key);
        out.push(...seriesFor(ms, schema, key));
    }
    return out;
}
//# sourceMappingURL=multiscan.js.map