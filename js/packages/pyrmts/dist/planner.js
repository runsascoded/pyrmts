// Pure query planner. Given a pyramid + viewport, choose an output tier and
// emit a segmented plan describing which shards to read and where to
// re-aggregate. No I/O.
import { addSpan, binsInRange, fixedDurationMs, floorToSpan, maxShardSpanMs, nominalMs, parseDuration, shardPeriodsCovering } from './axis.js';
import { substituteKey, templateHasHash } from './keys.js';
import { validateLadders } from './ladder.js';
import { decodeWatermarkKey, encodeWatermarkKey } from './shard-index.js';
import { PlanLimitError } from './types.js';
export const DEFAULT_AUTO_MULTIPLIER = 50;
// Cost enforcement (`specs/calendar-composition-and-query-limits.md` §3).
// `bins` is checked pre-plan where possible (fail before packing); `atoms`
// and `keys` are only knowable after packing, so they're checked here at
// assembly. `binBudget` stands in for `maxOutputBins` when unset.
function resolveLimits(pyramid, input) {
    const limits = input.limits ?? pyramid.limits ?? {};
    if (limits.maxOutputBins !== undefined)
        return limits;
    return { ...limits, maxOutputBins: input.binBudget };
}
function checkBins(outputBins, limits) {
    const max = limits.maxOutputBins;
    if (max !== undefined && outputBins > max) {
        throw new PlanLimitError('bins', outputBins, max);
    }
}
// Single choke point for every planner return: stamps `atomCount` and
// enforces the atom/key ceilings on the assembled plan.
function finalize(plan, atomCount, limits) {
    if (limits.maxAtoms !== undefined && atomCount > limits.maxAtoms) {
        throw new PlanLimitError('atoms', atomCount, limits.maxAtoms);
    }
    if (limits.maxKeys !== undefined) {
        const keys = new Set();
        for (const seg of plan.segments)
            for (const k of seg.keys)
                keys.add(k);
        if (keys.size > limits.maxKeys) {
            throw new PlanLimitError('keys', keys.size, limits.maxKeys);
        }
    }
    return { ...plan, atomCount };
}
export function planQuery(pyramid, input) {
    if (pyramid.axis !== 'time') {
        throw new Error(`planQuery: axis '${pyramid.axis}' not yet implemented (only 'time')`);
    }
    if (pyramid.tiers.length === 0) {
        throw new Error('planQuery: pyramid has no tiers');
    }
    const { from, to } = input.range;
    if (to <= from) {
        throw new Error(`planQuery: empty range (${from.toISOString()} → ${to.toISOString()})`);
    }
    // Validate per-tier shard ladders.
    validateLadders(pyramid);
    const limits = resolveLimits(pyramid, input);
    if (input.targetBin !== undefined) {
        return planRagged(pyramid, input, input.targetBin);
    }
    const outputTier = pickTier(pyramid.tiers, from, to, input.binBudget);
    const outputIdx = pyramid.tiers.indexOf(outputTier);
    const earliest = effectiveEarliestWatermarks(pyramid.tiers, input.earliestWatermarks ?? {});
    // Resolve smoothing → snapped (smoothBin, smoothBinCount) and extend the
    // planning window outward so segments have buffer rows for the rolling
    // pass at the visible edges. The visible range stays as the caller asked;
    // the stitcher trims back to `visibleRange` after smoothing.
    const smoothMode = input.smoothMode ?? 'centered';
    const smoothing = input.smoothing !== undefined
        ? resolveSmoothing(input.smoothing, outputTier.bin, from, to, smoothMode)
        : null;
    const { from: plannedFrom, to: plannedTo } = smoothing
        ? extendForSmoothing(from, to, outputTier.bin, smoothing.smoothBinCount, smoothMode)
        : { from, to };
    // Build the 2D `(tier, shardDur)` effective-watermark grid.
    const grid = effectiveShardWatermarks(pyramid, input.watermarks ?? {}, input.earliestPerShard ?? {});
    // Cursor-aware walk: at each cursor position, try the LARGEST shard
    // duration at the output tier first; if its watermark doesn't reach
    // past cursor (or is before its earliest), try the next-smaller; etc.;
    // then fall to next-finer tier. Emit one segment per period chosen.
    // Adjacent same-(tier, shardDur) segments coalesce after the walk.
    //
    // "Covers cursor" check: `effective > cursor`. The shard's containing
    // period [periodStart, periodEnd) has data sealed up to `effective`;
    // any cursor position strictly less than effective has data available.
    // Emitted segment is clipped to `min(plannedTo, effective, periodEnd)`.
    const rawSegments = [];
    let cursor = plannedFrom;
    walk: while (cursor.getTime() < plannedTo.getTime()) {
        for (let i = outputIdx; i >= 0; i--) {
            const tier = pyramid.tiers[i];
            const tierGrid = grid.byTier[tier.name];
            const earlyT = earliest[tier.name];
            // Try shard durations LARGEST first.
            for (let j = tier.shards.length - 1; j >= 0; j--) {
                const shardDur = tier.shards[j];
                const entry = tierGrid[shardDur];
                if (entry === undefined)
                    continue;
                const span = parseDuration(shardDur);
                const periodStart = floorToSpan(cursor, span);
                const periodEnd = addSpan(periodStart, span);
                // Covers cursor? Data exists at this position.
                if (entry.effective.getTime() <= cursor.getTime())
                    continue;
                // Per-shard earliest gate? earliestPerShard > periodStart means
                // this specific (tier, shardDur) doesn't cover periodStart.
                if (entry.earliestEntry && entry.earliestEntry.getTime() > periodStart.getTime())
                    continue;
                // Per-tier earliest gate? Applies uniformly across shard durations.
                // If earlyT > cursor, clip segment start.
                const segFrom = earlyT && earlyT.getTime() > cursor.getTime() ? earlyT : cursor;
                // Clip to plannedTo, effective (partial-fill case), and periodEnd.
                const upperMs = Math.min(plannedTo.getTime(), entry.effective.getTime(), periodEnd.getTime());
                const segTo = new Date(upperMs);
                if (segTo.getTime() <= segFrom.getTime()) {
                    // Entire range [cursor, segTo) gated by per-tier earliest. The
                    // entry "owns" this range; finer tiers / smaller shardDurs pick
                    // up *after* it, not inside it. Advance cursor to segTo (= entry's
                    // effective end clipped to period/plannedTo).
                    cursor = segTo;
                    continue walk;
                }
                rawSegments.push({
                    from: segFrom,
                    to: segTo,
                    shardTier: tier,
                    shardDur,
                    keys: shardKeys(pyramid, tier, shardDur, segFrom, segTo, input.filter ?? {}),
                    reaggregate: i !== outputIdx,
                });
                cursor = segTo;
                continue walk;
            }
        }
        // No tier/shardDur covered cursor — give up; tail is uncovered.
        break;
    }
    // Coalesce adjacent same-(tier, shardDur) segments. Re-derive `keys` on
    // the coalesced range so the keys list matches the new bounds.
    const segments = [];
    for (const seg of rawSegments) {
        const last = segments[segments.length - 1];
        if (last !== undefined
            && last.shardTier === seg.shardTier
            && last.shardDur === seg.shardDur
            && last.to.getTime() === seg.from.getTime()) {
            last.to = seg.to;
            last.keys = shardKeys(pyramid, last.shardTier, last.shardDur, last.from, last.to, input.filter ?? {});
        }
        else {
            segments.push({ ...seg });
        }
    }
    // raw-tier max effective (across all shard durations) is the authoritative
    // end — past it, the consumer's hot path takes over.
    const rawTierName = pyramid.tiers[0].name;
    const rawGrid = grid.byTier[rawTierName];
    let rawMaxMs = 0;
    for (const [, entry] of Object.entries(rawGrid)) {
        if (entry.effective.getTime() > rawMaxMs)
            rawMaxMs = entry.effective.getTime();
    }
    const rawWm = new Date(rawMaxMs);
    const authoritativeEnd = rawWm < to ? rawWm : null;
    return finalize({
        outputTier,
        outputBin: outputTier.bin,
        segments,
        authoritativeEnd,
        visibleRange: { from, to },
        smoothing: smoothing
            ? {
                smoothBin: smoothing.smoothBin,
                smoothBinCount: smoothing.smoothBinCount,
                smoothMode,
                smoothSourceTier: outputTier.name,
            }
            : null,
    }, rawSegments.length, limits);
}
// Ragged-decomposition planner: caller specifies the exact output bin width
// (`targetBin`); planner packs each output bin with a minimum-item set of
// finer-tier atoms via DP (shortest path on tier-bin-aligned positions),
// then coalesces adjacent same-tier atoms into segments. The DP runs once
// per (eligible-tier-set, phase) — output bins sharing a watermark band and
// a phase mod LCM(tier widths) reuse cached results.
//
// The ragged path uses each eligible tier's LARGEST shard duration
// (`tier.shards.at(-1)`) for all segments — it's a coarse-output path where
// fine-grained shard-duration fall-through doesn't help (each output bin is
// already an arbitrary width; we just need data at the chosen tier).
//
// Calendar-variable targets (`mo`/`y`) delegate to `planRaggedCalendar` —
// non-periodic, so no phase caching; greedy containment instead of DP.
function planRagged(pyramid, input, targetBin) {
    const { from, to } = input.range;
    const tParsed = parseDuration(targetBin);
    if (tParsed.unit === 'mo' || tParsed.unit === 'y') {
        return planRaggedCalendar(pyramid, input, targetBin, tParsed);
    }
    const limits = resolveLimits(pyramid, input);
    checkBins(binsInRange(from, to, targetBin), limits);
    const targetBinMs = fixedDurationMs(targetBin);
    const eligibleTiers = [];
    for (const tier of pyramid.tiers) {
        const tb = parseDuration(tier.bin);
        if (tb.unit === 'mo' || tb.unit === 'y')
            continue;
        const ms = fixedDurationMs(tier.bin);
        if (ms > targetBinMs)
            continue;
        eligibleTiers.push({ tier, ms });
    }
    if (eligibleTiers.length === 0) {
        throw new Error(`planQuery: no tier with fixed-width bin ≤ targetBin '${targetBin}' (pyramid tiers: ${pyramid.tiers.map(t => t.bin).join(', ')})`);
    }
    let tierGcd = eligibleTiers[0].ms;
    for (let i = 1; i < eligibleTiers.length; i++) {
        tierGcd = gcd(tierGcd, eligibleTiers[i].ms);
    }
    if (targetBinMs % tierGcd !== 0) {
        throw new Error(`planQuery: no decomposition of targetBin '${targetBin}' from eligible tiers (gcd ${tierGcd} doesn't divide ${targetBinMs})`);
    }
    eligibleTiers.sort((a, b) => a.ms - b.ms);
    const outputTier = eligibleTiers.find(e => e.ms === targetBinMs)?.tier;
    const smoothMode = input.smoothMode ?? 'centered';
    const smoothing = input.smoothing !== undefined
        ? resolveSmoothing(input.smoothing, targetBin, from, to, smoothMode)
        : null;
    const { from: plannedFrom, to: plannedTo } = smoothing
        ? extendForSmoothing(from, to, targetBin, smoothing.smoothBinCount, smoothMode)
        : { from, to };
    // For ragged, use largest-shard-duration watermark per tier.
    const effective = effectiveLargestShardWatermarks(pyramid.tiers, input.watermarks ?? {}, plannedTo);
    const earliest = effectiveEarliestWatermarks(pyramid.tiers, input.earliestWatermarks ?? {});
    const targetSpan = tParsed;
    const firstBinStart = floorToSpan(plannedFrom, targetSpan);
    const phaseCacheByKey = new Map();
    const lcmAll = eligibleTiers.reduce((l, { ms }) => lcm(l, ms), targetBinMs);
    const atoms = [];
    let binStart = firstBinStart;
    while (binStart < plannedTo) {
        const binStartMs = binStart.getTime();
        const binEnd = addSpan(binStart, targetSpan);
        const binEndMs = binEnd.getTime();
        const perBin = [];
        for (const e of eligibleTiers) {
            if (effective[e.tier.name].getTime() < binEndMs)
                continue;
            const earlyT = earliest[e.tier.name];
            if (earlyT && earlyT.getTime() > binStartMs)
                continue;
            perBin.push(e);
        }
        if (perBin.length === 0) {
            binStart = binEnd;
            continue;
        }
        const cacheKey = perBin.map(e => e.tier.name).join(',');
        let phaseCache = phaseCacheByKey.get(cacheKey);
        if (phaseCache === undefined) {
            phaseCache = new Map();
            phaseCacheByKey.set(cacheKey, phaseCache);
        }
        const phase = ((binStartMs % lcmAll) + lcmAll) % lcmAll;
        let path = phaseCache.get(phase);
        if (path === undefined) {
            path = decomposeBin(perBin, targetBinMs, phase);
            phaseCache.set(phase, path);
        }
        if (path === null) {
            throw new Error(`planQuery: cannot decompose output bin starting at ${binStart.toISOString()} ` +
                `(targetBin '${targetBin}', eligible tiers ${cacheKey})`);
        }
        for (const atom of path) {
            atoms.push({
                tier: atom.tier,
                absStartMs: binStartMs + atom.offsetMs,
                absEndMs: binStartMs + atom.offsetMs + atom.durationMs,
            });
        }
        binStart = binEnd;
    }
    const segments = [];
    if (atoms.length > 0) {
        let curr = { ...atoms[0] };
        for (let i = 1; i < atoms.length; i++) {
            const next = atoms[i];
            if (next.tier === curr.tier && next.absStartMs === curr.absEndMs) {
                curr.absEndMs = next.absEndMs;
            }
            else {
                segments.push(emitRaggedSegment(pyramid, curr, targetBin, input.filter ?? {}));
                curr = { ...next };
            }
        }
        segments.push(emitRaggedSegment(pyramid, curr, targetBin, input.filter ?? {}));
    }
    const rawWm = effective[pyramid.tiers[0].name];
    const authoritativeEnd = rawWm < to ? rawWm : null;
    return finalize({
        ...(outputTier !== undefined ? { outputTier } : {}),
        outputBin: targetBin,
        segments,
        authoritativeEnd,
        visibleRange: { from, to },
        smoothing: smoothing
            ? {
                smoothBin: smoothing.smoothBin,
                smoothBinCount: smoothing.smoothBinCount,
                smoothMode,
                smoothSourceTier: outputTier?.name ?? `<ragged:${targetBin}>`,
            }
            : null,
    }, atoms.length, limits);
}
function decomposeBin(eligibleTiers, targetBinMs, binStartMs) {
    const binEndMs = binStartMs + targetBinMs;
    const memo = new Map();
    function solve(cursor) {
        if (cursor === binEndMs)
            return [];
        const cached = memo.get(cursor);
        if (cached !== undefined)
            return cached;
        let best = null;
        for (const { tier, ms } of eligibleTiers) {
            if (cursor + ms > binEndMs)
                continue;
            if (cursor % ms !== 0)
                continue;
            const sub = solve(cursor + ms);
            if (sub === null)
                continue;
            const candidate = [
                { tier, offsetMs: cursor - binStartMs, durationMs: ms },
                ...sub,
            ];
            if (best === null || candidate.length < best.length)
                best = candidate;
        }
        memo.set(cursor, best);
        return best;
    }
    return solve(binStartMs);
}
function emitRaggedSegment(pyramid, range, targetBin, filter) {
    const fromDate = new Date(range.absStartMs);
    const toDate = new Date(range.absEndMs);
    const shardDur = range.tier.shards[range.tier.shards.length - 1];
    return {
        from: fromDate,
        to: toDate,
        shardTier: range.tier,
        shardDur,
        keys: shardKeys(pyramid, range.tier, shardDur, fromDate, toDate, filter),
        reaggregate: !spanWidthEquals(range.tier.bin, targetBin),
    };
}
const DAY_MS = 24 * 60 * 60_000;
// Normalized-width equality: months for calendar units (`1y` ≡ `12mo`),
// epoch-ms for fixed-width. Calendar vs fixed never compare equal.
function spanWidthEquals(a, b) {
    const pa = parseDuration(a);
    const pb = parseDuration(b);
    const am = pa.unit === 'mo' ? pa.count : pa.unit === 'y' ? pa.count * 12 : null;
    const bm = pb.unit === 'mo' ? pb.count : pb.unit === 'y' ? pb.count * 12 : null;
    if (am !== null || bm !== null)
        return am === bm;
    return fixedDurationMs(a) === fixedDurationMs(b);
}
function fixedGrid(tier, ms) {
    return {
        tier,
        floor: t => Math.floor(t / ms) * ms,
        next: t => t + ms,
        nominalMs: ms,
        isBase: DAY_MS % ms === 0,
    };
}
function calendarGrid(tier, span) {
    return {
        tier,
        floor: t => floorToSpan(new Date(t), span).getTime(),
        next: t => addSpan(new Date(t), span).getTime(),
        nominalMs: nominalMs(tier.bin),
        isBase: false,
    };
}
// `ceil` on a grid: `t` if already aligned, else the next boundary.
function gridCeil(g, t) {
    const f = g.floor(t);
    return f === t ? f : g.next(f);
}
// Packing sources for a calendar target, coarsest-first by nominal width.
// Calendar tiers finer than the target join the fixed day tiers as sources
// — greedy containment decides what actually fits, so no divisibility
// filter is applied (a `5mo` target takes 2×`2mo` + 1×`1mo`); divisibility
// only guarantees that an exact whole-bin cover exists.
function calendarEligibleTiers(pyramid, targetBin, caller) {
    const t = parseDuration(targetBin);
    const targetMonths = t.unit === 'mo' ? t.count : t.count * 12;
    let exactTier;
    const eligible = [];
    for (const tier of pyramid.tiers) {
        const p = parseDuration(tier.bin);
        if (p.unit === 'mo' || p.unit === 'y') {
            const months = p.unit === 'mo' ? p.count : p.count * 12;
            if (months === targetMonths) {
                if (exactTier === undefined)
                    exactTier = tier;
                continue;
            }
            if (months > targetMonths)
                continue;
            eligible.push(calendarGrid(tier, p));
            continue;
        }
        const ms = fixedDurationMs(tier.bin);
        if (ms % DAY_MS !== 0 && DAY_MS % ms !== 0)
            continue;
        eligible.push(fixedGrid(tier, ms));
    }
    const hasBase = eligible.some(e => e.isBase);
    if (!hasBase) {
        if (exactTier === undefined) {
            throw new Error(`${caller}: calendar targetBin '${targetBin}' needs a base tier whose bin divides 1d ` +
                `(calendar boundaries are day-aligned; pyramid tiers: ${pyramid.tiers.map(x => x.bin).join(', ')})`);
        }
        eligible.length = 0;
    }
    // Coarsest-first; at equal nominal width a calendar source outranks a
    // fixed one (its bins land on the target's own boundaries).
    eligible.sort((x, y) => (y.nominalMs - x.nominalMs) || (Number(y.isBase) - Number(x.isBase)));
    return { ...(exactTier !== undefined ? { exactTier } : {}), eligible };
}
// Calendar-target ragged planner, watermark flavor (`specs/calendar-units.md`
// phase 2). Walks target bins `[a, b)`; each is either served whole from
// `exactTier` (when its effective watermark seals the full bin) or
// het-tiled via `packCalendarWatermark`. The trailing partial bin (query end
// or watermark inside the bin) het-tiles up to the covered edge — the
// calendar flavor of mixed-tier tail coverage.
function planRaggedCalendar(pyramid, input, targetBin, targetSpan) {
    const { from, to } = input.range;
    const { exactTier, eligible } = calendarEligibleTiers(pyramid, targetBin, 'planQuery');
    const limits = resolveLimits(pyramid, input);
    checkBins(binsInRange(from, to, targetBin), limits);
    const smoothMode = input.smoothMode ?? 'centered';
    const smoothing = input.smoothing !== undefined
        ? resolveSmoothing(input.smoothing, targetBin, from, to, smoothMode)
        : null;
    const { from: plannedFrom, to: plannedTo } = smoothing
        ? extendForSmoothing(from, to, targetBin, smoothing.smoothBinCount, smoothMode)
        : { from, to };
    const effective = effectiveLargestShardWatermarks(pyramid.tiers, input.watermarks ?? {}, plannedTo);
    const earliest = effectiveEarliestWatermarks(pyramid.tiers, input.earliestWatermarks ?? {});
    const atoms = [];
    let binStart = floorToSpan(plannedFrom, targetSpan);
    while (binStart < plannedTo) {
        const binEnd = addSpan(binStart, targetSpan);
        const a = binStart.getTime();
        const b = binEnd.getTime();
        const exactCovered = exactTier !== undefined
            && effective[exactTier.name].getTime() >= b
            && (earliest[exactTier.name]?.getTime() ?? -Infinity) <= a;
        if (exactCovered) {
            atoms.push({ tier: exactTier, absStartMs: a, absEndMs: b });
        }
        else {
            const packed = [];
            packCalendarWatermark(eligible, effective, earliest, a, Math.min(b, plannedTo.getTime()), 0, packed);
            packed.sort((x, y) => x.absStartMs - y.absStartMs);
            atoms.push(...packed);
        }
        binStart = binEnd;
    }
    const segments = [];
    if (atoms.length > 0) {
        let curr = { ...atoms[0] };
        for (let i = 1; i < atoms.length; i++) {
            const next = atoms[i];
            if (next.tier === curr.tier && next.absStartMs === curr.absEndMs) {
                curr.absEndMs = next.absEndMs;
            }
            else {
                segments.push(emitRaggedSegment(pyramid, curr, targetBin, input.filter ?? {}));
                curr = { ...next };
            }
        }
        segments.push(emitRaggedSegment(pyramid, curr, targetBin, input.filter ?? {}));
    }
    const rawWm = effective[pyramid.tiers[0].name];
    const authoritativeEnd = rawWm < to ? rawWm : null;
    return finalize({
        ...(exactTier !== undefined ? { outputTier: exactTier } : {}),
        outputBin: targetBin,
        segments,
        authoritativeEnd,
        visibleRange: { from, to },
        smoothing: smoothing
            ? {
                smoothBin: smoothing.smoothBin,
                smoothBinCount: smoothing.smoothBinCount,
                smoothMode,
                smoothSourceTier: exactTier?.name ?? `<ragged:${targetBin}>`,
            }
            : null,
    }, atoms.length, limits);
}
// Greedy segment-tree pack of `[startMs, endMs)`, watermark flavor: at the
// coarsest tier, take the run of grid-aligned atoms fully inside the
// interval and sealed (`effective` ≥ atom end, `earliest` ≤ atom start);
// recurse the edge residues with finer tiers. Day-divisor tiers may append
// a trailing atom clipped by `effective`/`endMs` — their rows can't
// straddle a day (hence calendar-bin) boundary, so partial-seal inclusion
// is the main walk's clip-to-effective semantic. Multi-day tiers stay
// strictly sealed-and-fully-inside (a mid-period 14d row could otherwise
// pull cross-boundary data into the target bin). Uncovered residue is
// dropped — watermark coverage is edge-monotone, so residues only occur at
// the genesis/tip edges.
function packCalendarWatermark(tiers, effective, earliest, startMs, endMs, tierIdx, out) {
    if (startMs >= endMs || tierIdx >= tiers.length)
        return;
    const g = tiers[tierIdx];
    const { tier } = g;
    const eff = effective[tier.name].getTime();
    const earlyDate = earliest[tier.name];
    const early = earlyDate === undefined ? -Infinity : earlyDate.getTime();
    // Whole sealed source bins fully inside [start, end): a mid-period row
    // could pull cross-boundary data into the target bin, so only sealed
    // whole bins may be emitted here (calendar tiers included — their bins
    // vary in width, hence the grid walk rather than ms division).
    const runStart = gridCeil(g, Math.max(startMs, early));
    const runEnd = g.floor(Math.min(endMs, eff));
    let covered = null;
    if (runStart < runEnd) {
        out.push({ tier, absStartMs: runStart, absEndMs: runEnd });
        covered = { start: runStart, end: runEnd };
    }
    if (g.isBase) {
        const clipTo = Math.min(endMs, eff);
        const pStart = g.floor(clipTo);
        if (pStart < clipTo && pStart >= startMs && early <= pStart
            && (covered === null || pStart >= covered.end)) {
            out.push({ tier, absStartMs: pStart, absEndMs: clipTo });
            covered = { start: covered?.start ?? pStart, end: clipTo };
        }
    }
    if (covered === null) {
        packCalendarWatermark(tiers, effective, earliest, startMs, endMs, tierIdx + 1, out);
        return;
    }
    packCalendarWatermark(tiers, effective, earliest, startMs, covered.start, tierIdx + 1, out);
    packCalendarWatermark(tiers, effective, earliest, covered.end, endMs, tierIdx + 1, out);
}
function gcd(a, b) {
    while (b !== 0) {
        const t = b;
        b = a % b;
        a = t;
    }
    return a;
}
function lcm(a, b) {
    return (a / gcd(a, b)) * b;
}
// Finest tier whose bin count fits the budget. If even the coarsest tier
// exceeds the budget (over-narrow viewport for the data range), return the
// coarsest tier anyway — the chart can downsample further on the client.
function pickTier(tiers, from, to, binBudget) {
    for (const tier of tiers) {
        const count = binsInRange(from, to, tier.bin);
        if (count <= binBudget)
            return tier;
    }
    return tiers[tiers.length - 1];
}
// Build the 2D `(tier, shardDur)` watermark grid.
//
// Propagation rules:
//   - WITHIN tier (smallest shardDur → largest):
//     `effective[t, s] = min(declared[t, s], effective[t, prev-smaller-s])`
//     Larger shards are built from smaller via promotion; can't be fresher
//     than the smaller they're built from.
//   - ACROSS tiers (finest → coarsest):
//     `effective[coarser, *] = min(its current eff, max-eff-of-finer-tier)`
//     A coarser tier (built from finer) can't be fresher than its source.
//
// Undeclared `(tier, shardDur)` cells default to FAR_FUTURE — the planner
// treats them as "complete enough". Single-shard ladders without
// watermarks behave as today. Consumers with partial coverage should pass
// real watermarks for every (tier, shardDur) they care about.
//
// NOTE: the grid is NOT clamped to the query's `plannedTo` — the walk
// reads `effective` to check whether a shard's full period is sealed
// (`effective ≥ periodEnd`), then clips emitted segments to `plannedTo`
// separately. Clamping the grid would break the sealed check for any
// query strictly shorter than a shard period.
function effectiveShardWatermarks(pyramid, declared, earliestPerShard) {
    const out = {};
    const FAR_FUTURE = new Date(8.64e15);
    let finerTierMax = FAR_FUTURE; // FAR_FUTURE = no bound for the finest tier
    for (const tier of pyramid.tiers) {
        // shards ascending (by ladder convention). Build entries with
        // within-tier `min` propagation: smaller bounds larger.
        let withinTierBound = FAR_FUTURE;
        const tierEntries = {};
        let tierMax = new Date(0);
        for (let i = 0; i < tier.shards.length; i++) {
            const shardDur = tier.shards[i];
            const key = encodeWatermarkKey(tier.name, shardDur);
            const dec = declared[key] ?? FAR_FUTURE;
            // Within-tier: min(declared, prev-smaller's effective).
            const withinEff = dec.getTime() < withinTierBound.getTime() ? dec : withinTierBound;
            // Cross-tier: min(within-tier, finer-tier-max).
            const crossEff = withinEff.getTime() < finerTierMax.getTime() ? withinEff : finerTierMax;
            const earliestEntry = earliestPerShard[key];
            tierEntries[shardDur] = {
                effective: crossEff,
                ...(earliestEntry !== undefined ? { earliestEntry } : {}),
            };
            if (crossEff.getTime() > tierMax.getTime())
                tierMax = crossEff;
            withinTierBound = crossEff;
        }
        out[tier.name] = tierEntries;
        finerTierMax = tierMax;
    }
    return { byTier: out };
}
// For ragged-decomposition planning: per-tier effective watermark using
// each tier's LARGEST shard duration. Within-tier propagation already
// folded into `effectiveShardWatermarks`; this is just the largest-shard
// projection.
function effectiveLargestShardWatermarks(tiers, declared, rangeTo) {
    const out = {};
    const FAR_FUTURE = new Date(8.64e15);
    let finerBound = FAR_FUTURE;
    for (const tier of tiers) {
        // Within-tier: min over all shardDurs at this tier.
        let withinMin = FAR_FUTURE;
        for (const shardDur of tier.shards) {
            const dec = declared[encodeWatermarkKey(tier.name, shardDur)] ?? FAR_FUTURE;
            if (dec.getTime() < withinMin.getTime())
                withinMin = dec;
        }
        // The largest shard's effective is at most the smallest-shard's
        // declared (within-tier propagation). Then cross-tier: bound by finer.
        const cross = withinMin.getTime() < finerBound.getTime() ? withinMin : finerBound;
        const clamped = cross.getTime() > rangeTo.getTime() ? rangeTo : cross;
        out[tier.name] = clamped;
        finerBound = cross; // un-clamped for cross-tier propagation
    }
    return out;
}
// Per-tier effective earliest: max(declared, finer-tier's effective).
// Walks finest → coarsest. Unspecified tiers have no clamp.
function effectiveEarliestWatermarks(tiers, declared) {
    const out = {};
    let finerBound = undefined;
    for (const tier of tiers) {
        const decl = declared[tier.name];
        let eff;
        if (decl && finerBound) {
            eff = decl.getTime() > finerBound.getTime() ? decl : finerBound;
        }
        else {
            eff = decl ?? finerBound;
        }
        out[tier.name] = eff;
        finerBound = eff;
    }
    return out;
}
function shardKeys(pyramid, tier, shardDur, from, to, filter) {
    if (templateHasHash(pyramid.keyTemplate)) {
        throw new Error(`planQuery: keyTemplate '${pyramid.keyTemplate}' has a {hash} token, so shard keys cannot be ` +
            `derived from it — plan from the registry with planQueryFromInventory`);
    }
    const periods = shardPeriodsCovering(from, to, shardDur);
    return periods.map(p => substituteKey(pyramid.keyTemplate, {
        ...filter,
        tier: tier.name,
        shard: shardDur,
        period: p.label,
    }));
}
// Catalog of "nice" widths used when snapping a user-supplied smoothing
// window to a representable Duration. All fixed-width (no mo/y); calendar
// outputs (mo/y) snap to integer-count in their own unit instead.
const NICE_WIDTHS = [
    { label: '1min', ms: 60_000 },
    { label: '2min', ms: 2 * 60_000 },
    { label: '5min', ms: 5 * 60_000 },
    { label: '10min', ms: 10 * 60_000 },
    { label: '15min', ms: 15 * 60_000 },
    { label: '30min', ms: 30 * 60_000 },
    { label: '1h', ms: 60 * 60_000 },
    { label: '2h', ms: 2 * 60 * 60_000 },
    { label: '3h', ms: 3 * 60 * 60_000 },
    { label: '4h', ms: 4 * 60 * 60_000 },
    { label: '6h', ms: 6 * 60 * 60_000 },
    { label: '8h', ms: 8 * 60 * 60_000 },
    { label: '12h', ms: 12 * 60 * 60_000 },
    { label: '1d', ms: 24 * 60 * 60_000 },
    { label: '2d', ms: 2 * 24 * 60 * 60_000 },
    { label: '3d', ms: 3 * 24 * 60 * 60_000 },
    { label: '7d', ms: 7 * 24 * 60 * 60_000 },
    { label: '14d', ms: 14 * 24 * 60 * 60_000 },
    { label: '30d', ms: 30 * 24 * 60 * 60_000 },
];
function resolveSmoothing(spec, outputBin, from, to, _mode) {
    const outSpan = parseDuration(outputBin);
    const visibleBins = binsInRange(from, to, outputBin);
    const maxCount = Math.max(1, Math.floor(visibleBins / 4));
    if (outSpan.unit === 'mo' || outSpan.unit === 'y') {
        if (typeof spec === 'string') {
            const s = parseDuration(spec);
            if (s.unit !== outSpan.unit) {
                throw new Error(`planQuery: smoothing ${spec} is incompatible with calendar output bin ${outputBin} ` +
                    `(use ${outSpan.unit} for both)`);
            }
            const count = Math.max(1, Math.min(maxCount, Math.round(s.count / outSpan.count)));
            return { smoothBin: `${count * outSpan.count}${outSpan.unit}`, smoothBinCount: count };
        }
        const mult = spec.multiplier ?? DEFAULT_AUTO_MULTIPLIER;
        const count = Math.max(1, Math.min(maxCount, mult));
        return { smoothBin: `${count * outSpan.count}${outSpan.unit}`, smoothBinCount: count };
    }
    const outputBinMs = fixedDurationMs(outputBin);
    const desiredMs = typeof spec === 'string'
        ? fixedDurationMs(spec)
        : (spec.multiplier ?? DEFAULT_AUTO_MULTIPLIER) * outputBinMs;
    let best = null;
    let bestDist = Infinity;
    for (const c of NICE_WIDTHS) {
        if (c.ms < outputBinMs)
            continue;
        if (c.ms % outputBinMs !== 0)
            continue;
        const count = c.ms / outputBinMs;
        if (count > maxCount)
            continue;
        const dist = Math.abs(c.ms - desiredMs);
        if (dist < bestDist) {
            bestDist = dist;
            best = { label: c.label, count };
        }
    }
    if (best === null)
        return { smoothBin: outputBin, smoothBinCount: 1 };
    return { smoothBin: best.label, smoothBinCount: best.count };
}
function extendForSmoothing(from, to, outputBin, smoothBinCount, mode) {
    const N = smoothBinCount;
    const leadBins = mode === 'centered' ? Math.ceil((N - 1) / 2) : N - 1;
    const tailBins = mode === 'centered' ? Math.floor((N - 1) / 2) : 0;
    const outSpan = parseDuration(outputBin);
    return {
        from: addSpan(from, { count: -leadBins * outSpan.count, unit: outSpan.unit }),
        to: addSpan(to, { count: tailBins * outSpan.count, unit: outSpan.unit }),
    };
}
// -----------------------------------------------------------------------------
// Inventory-driven planning (min-cover-aware).
//
// `planQuery` above assumes the per-`(tier, shardDur)` watermark implies
// dense coverage — i.e. if `effective ≥ periodEnd`, the shard at that
// period exists. Under min-cover maintenance this is FALSE: rungs get
// their tiles superseded by larger-rung consolidation, and the "last
// constituent" of every closing rung is never materialized (it closes
// and is superseded in the same tick).
//
// `planQueryFromInventory` fixes this by picking tiles from the
// materialized inventory (a snapshot of `ShardIndex.listShards`) rather
// than synthesizing keys. Watermarks retain their freshness/trust role
// (`authoritativeEnd`, earliest-gates); only "does this tile exist?"
// moves to inventory. See `specs/done/inventory-driven-read-walk.md`.
// Rank tier's shard ladder (ascending). Returns -1 for unknown values so
// stale rows whose shardDur is no longer in the ladder sort last.
function shardOrderIndex(tier) {
    const out = new Map();
    for (let i = 0; i < tier.shards.length; i++) {
        out.set(tier.shards[i], i);
    }
    return out;
}
// Pick the deterministic best row among candidates that all cover the
// same cursor position. Tiebreak per
// `specs/done/inventory-driven-read-walk.md`: largest `shardDur`
// (widest span in `tier.shards`), then most-recent `periodStart`, then
// most-recent `writtenAt`.
function pickBestCovering(candidates, tier) {
    const rank = shardOrderIndex(tier);
    let best = candidates[0];
    for (let i = 1; i < candidates.length; i++) {
        const cur = candidates[i];
        const rCur = rank.get(cur.shardDur) ?? -1;
        const rBest = rank.get(best.shardDur) ?? -1;
        if (rCur !== rBest) {
            if (rCur > rBest)
                best = cur;
            continue;
        }
        const psCur = cur.periodStart.getTime();
        const psBest = best.periodStart.getTime();
        if (psCur !== psBest) {
            if (psCur > psBest)
                best = cur;
            continue;
        }
        const wCur = cur.writtenAt?.getTime() ?? 0;
        const wBest = best.writtenAt?.getTime() ?? 0;
        if (wCur > wBest)
            best = cur;
    }
    return best;
}
function buildTierInventory(rows) {
    const out = new Map();
    for (const row of rows) {
        let bucket = out.get(row.tier);
        if (bucket === undefined) {
            bucket = [];
            out.set(row.tier, bucket);
        }
        bucket.push(row);
    }
    for (const bucket of out.values()) {
        bucket.sort((a, b) => a.periodStart.getTime() - b.periodStart.getTime());
    }
    return out;
}
// All registered rows at `tier` whose `[periodStart, periodEnd)` covers
// `cursorMs`. In min-cover-normal operation this is 0 or 1; stale rows
// may add more.
function coveringRows(rows, cursorMs) {
    const out = [];
    for (const row of rows) {
        if (row.periodStart.getTime() > cursorMs)
            break; // sorted asc; further rows start even later
        if (row.periodEnd.getTime() > cursorMs)
            out.push(row);
    }
    return out;
}
// All registered rows at `tier` fully containing `[atomStartMs,
// atomEndMs)`. Used by the ragged decomposer to check whether an atom
// is materialized.
function fullyContainingRows(rows, atomStartMs, atomEndMs) {
    const out = [];
    for (const row of rows) {
        if (row.periodStart.getTime() > atomStartMs)
            break;
        if (row.periodEnd.getTime() >= atomEndMs)
            out.push(row);
    }
    return out;
}
function walkFrame(pyramid, input) {
    const { from, to } = input.range;
    const outputTier = pickTier(pyramid.tiers, from, to, input.binBudget);
    const outputIdx = pyramid.tiers.indexOf(outputTier);
    const smoothMode = input.smoothMode ?? 'centered';
    const smoothing = input.smoothing !== undefined
        ? resolveSmoothing(input.smoothing, outputTier.bin, from, to, smoothMode)
        : null;
    const { from: plannedFrom, to: plannedTo } = smoothing
        ? extendForSmoothing(from, to, outputTier.bin, smoothing.smoothBinCount, smoothMode)
        : { from, to };
    return { outputTier, outputIdx, smoothMode, smoothing, plannedFrom, plannedTo };
}
// The walk's `earliestPerShard` gate: a row counts as covering only if its
// `(tier, shardDur)` has no earliest instant past its start.
function passesEarliestPerShard(tier, row, earliestPerShard) {
    const eps = earliestPerShard[encodeWatermarkKey(tier.name, row.shardDur)];
    return eps === undefined || eps.getTime() <= row.periodStart.getTime();
}
export function planQueryFromInventory(pyramid, input, registeredShards) {
    if (pyramid.axis !== 'time') {
        throw new Error(`planQueryFromInventory: axis '${pyramid.axis}' not yet implemented (only 'time')`);
    }
    if (pyramid.tiers.length === 0) {
        throw new Error('planQueryFromInventory: pyramid has no tiers');
    }
    const { from, to } = input.range;
    if (to <= from) {
        throw new Error(`planQueryFromInventory: empty range (${from.toISOString()} → ${to.toISOString()})`);
    }
    validateLadders(pyramid);
    const limits = resolveLimits(pyramid, input);
    const tierInventory = buildTierInventory(registeredShards);
    if (input.targetBin !== undefined) {
        return planRaggedFromInventory(pyramid, input, input.targetBin, tierInventory);
    }
    const { outputTier, outputIdx, smoothMode, smoothing, plannedFrom, plannedTo } = walkFrame(pyramid, input);
    const earliest = effectiveEarliestWatermarks(pyramid.tiers, input.earliestWatermarks ?? {});
    const earliestPerShard = input.earliestPerShard ?? {};
    const segments = [];
    let cursor = plannedFrom;
    walk: while (cursor.getTime() < plannedTo.getTime()) {
        const cursorMs = cursor.getTime();
        for (let i = outputIdx; i >= 0; i--) {
            const tier = pyramid.tiers[i];
            const rows = tierInventory.get(tier.name);
            if (rows === undefined)
                continue;
            let covering = coveringRows(rows, cursorMs);
            if (covering.length === 0)
                continue;
            covering = covering.filter(row => passesEarliestPerShard(tier, row, earliestPerShard));
            if (covering.length === 0)
                continue;
            const chosen = pickBestCovering(covering, tier);
            const earlyT = earliest[tier.name];
            const segFromMs = earlyT !== undefined && earlyT.getTime() > cursorMs ? earlyT.getTime() : cursorMs;
            const segToMs = Math.min(plannedTo.getTime(), chosen.periodEnd.getTime());
            if (segToMs <= segFromMs) {
                cursor = new Date(segToMs);
                continue walk;
            }
            segments.push({
                from: new Date(segFromMs),
                to: new Date(segToMs),
                shardTier: tier,
                shardDur: chosen.shardDur,
                keys: [chosen.key],
                reaggregate: i !== outputIdx,
            });
            cursor = new Date(segToMs);
            continue walk;
        }
        // No tier had inventory covering cursor — uncovered tail; stop walking.
        break;
    }
    // Watermark-derived authoritativeEnd — same semantics as `planQuery`.
    const grid = effectiveShardWatermarks(pyramid, input.watermarks ?? {}, earliestPerShard);
    const rawTierName = pyramid.tiers[0].name;
    const rawGrid = grid.byTier[rawTierName];
    let rawMaxMs = 0;
    for (const [, entry] of Object.entries(rawGrid)) {
        if (entry.effective.getTime() > rawMaxMs)
            rawMaxMs = entry.effective.getTime();
    }
    const rawWm = new Date(rawMaxMs);
    const authoritativeEnd = rawWm < to ? rawWm : null;
    return finalize({
        outputTier,
        outputBin: outputTier.bin,
        segments,
        authoritativeEnd,
        visibleRange: { from, to },
        smoothing: smoothing
            ? {
                smoothBin: smoothing.smoothBin,
                smoothBinCount: smoothing.smoothBinCount,
                smoothMode,
                smoothSourceTier: outputTier.name,
            }
            : null,
    }, segments.length, limits);
}
function raggedFixedFrame(pyramid, input, targetBin) {
    const { from, to } = input.range;
    const limits = resolveLimits(pyramid, input);
    checkBins(binsInRange(from, to, targetBin), limits);
    const targetBinMs = fixedDurationMs(targetBin);
    const eligibleTiers = [];
    for (const tier of pyramid.tiers) {
        const tb = parseDuration(tier.bin);
        if (tb.unit === 'mo' || tb.unit === 'y')
            continue;
        const ms = fixedDurationMs(tier.bin);
        if (ms > targetBinMs)
            continue;
        eligibleTiers.push({ tier, ms });
    }
    if (eligibleTiers.length === 0) {
        throw new Error(`planQueryFromInventory: no tier with fixed-width bin ≤ targetBin '${targetBin}' (pyramid tiers: ${pyramid.tiers.map(t => t.bin).join(', ')})`);
    }
    let tierGcd = eligibleTiers[0].ms;
    for (let i = 1; i < eligibleTiers.length; i++) {
        tierGcd = gcd(tierGcd, eligibleTiers[i].ms);
    }
    if (targetBinMs % tierGcd !== 0) {
        throw new Error(`planQueryFromInventory: no decomposition of targetBin '${targetBin}' from eligible tiers (gcd ${tierGcd} doesn't divide ${targetBinMs})`);
    }
    eligibleTiers.sort((a, b) => a.ms - b.ms);
    const outputTier = eligibleTiers.find(e => e.ms === targetBinMs)?.tier;
    const smoothMode = input.smoothMode ?? 'centered';
    const smoothing = input.smoothing !== undefined
        ? resolveSmoothing(input.smoothing, targetBin, from, to, smoothMode)
        : null;
    const { from: plannedFrom, to: plannedTo } = smoothing
        ? extendForSmoothing(from, to, targetBin, smoothing.smoothBinCount, smoothMode)
        : { from, to };
    const targetSpan = parseDuration(targetBin);
    const firstBinStart = floorToSpan(plannedFrom, targetSpan);
    return {
        limits, eligibleTiers, targetBinMs, outputTier, smoothMode, smoothing,
        plannedFrom, plannedTo, targetSpan, firstBinStart,
    };
}
// Ragged-decomposition variant. Same shape as `planRagged` but the DP
// only considers a tier-T atom `[cursor, cursor + tier.bin)` if a
// registered shard at T fully contains it. Emitted segments carry the
// covering shard's `key`; when a coalesced range spans multiple tiles,
// each tile contributes one entry to `keys`.
function planRaggedFromInventory(pyramid, input, targetBin, tierInventory) {
    const { from, to } = input.range;
    const tParsed = parseDuration(targetBin);
    if (tParsed.unit === 'mo' || tParsed.unit === 'y') {
        return planRaggedCalendarFromInventory(pyramid, input, targetBin, tierInventory);
    }
    const { limits, eligibleTiers, outputTier, smoothMode, smoothing, plannedTo, targetSpan, firstBinStart, } = raggedFixedFrame(pyramid, input, targetBin);
    const atoms = [];
    let binStart = firstBinStart;
    while (binStart < plannedTo) {
        const binStartMs = binStart.getTime();
        const binEnd = addSpan(binStart, targetSpan);
        const binEndMs = binEnd.getTime();
        // DP: shortest atom sequence packing [binStartMs, binEndMs), where
        // each atom [absStart, absEnd) at tier T requires a registered shard
        // at T that fully contains it.
        const memo = new Map();
        const solve = (cursor) => {
            if (cursor === binEndMs)
                return [];
            const cached = memo.get(cursor);
            if (cached !== undefined)
                return cached;
            let best = null;
            for (const { tier, ms } of eligibleTiers) {
                if (cursor + ms > binEndMs)
                    continue;
                if (cursor % ms !== 0)
                    continue;
                const rows = tierInventory.get(tier.name);
                if (rows === undefined)
                    continue;
                if (fullyContainingRows(rows, cursor, cursor + ms).length === 0)
                    continue;
                const sub = solve(cursor + ms);
                if (sub === null)
                    continue;
                const candidate = [
                    { tier, offsetMs: cursor - binStartMs, durationMs: ms },
                    ...sub,
                ];
                if (best === null || candidate.length < best.length)
                    best = candidate;
            }
            memo.set(cursor, best);
            return best;
        };
        const path = solve(binStartMs);
        if (path === null) {
            // No registered coverage for this output bin — leave it uncovered
            // (mirrors planRagged's "eligible-tiers empty → skip" branch, but
            // without the throw: inventory-driven planning treats an unlisted
            // bin as intentional).
            binStart = binEnd;
            continue;
        }
        for (const atom of path) {
            atoms.push({
                tier: atom.tier,
                absStartMs: binStartMs + atom.offsetMs,
                absEndMs: binStartMs + atom.offsetMs + atom.durationMs,
            });
        }
        binStart = binEnd;
    }
    // Coalesce adjacent same-tier atoms, then materialize each coalesced
    // range against inventory to pull the covering tile key(s).
    const segments = [];
    if (atoms.length > 0) {
        let curr = { ...atoms[0] };
        for (let i = 1; i < atoms.length; i++) {
            const next = atoms[i];
            if (next.tier === curr.tier && next.absStartMs === curr.absEndMs) {
                curr.absEndMs = next.absEndMs;
            }
            else {
                segments.push(inventoryRaggedSegment(tierInventory, curr, targetBin));
                curr = { ...next };
            }
        }
        segments.push(inventoryRaggedSegment(tierInventory, curr, targetBin));
    }
    // authoritativeEnd — watermark-derived (same as planRagged).
    const effective = effectiveLargestShardWatermarks(pyramid.tiers, input.watermarks ?? {}, plannedTo);
    const rawWm = effective[pyramid.tiers[0].name];
    const authoritativeEnd = rawWm < to ? rawWm : null;
    return finalize({
        ...(outputTier !== undefined ? { outputTier } : {}),
        outputBin: targetBin,
        segments,
        authoritativeEnd,
        visibleRange: { from, to },
        smoothing: smoothing
            ? {
                smoothBin: smoothing.smoothBin,
                smoothBinCount: smoothing.smoothBinCount,
                smoothMode,
                smoothSourceTier: outputTier?.name ?? `<ragged:${targetBin}>`,
            }
            : null,
    }, atoms.length, limits);
}
// Materialize a coalesced ragged range against inventory: walk period
// order picking one covering tile per stretch. Under min-cover a single
// largest-fitting tile usually spans the whole coalesced range.
function inventoryRaggedSegment(tierInventory, range, targetBin) {
    const rows = tierInventory.get(range.tier.name) ?? [];
    const keys = [];
    let chosenShardDur = range.tier.shards[range.tier.shards.length - 1];
    let widestOrder = -1;
    const rank = shardOrderIndex(range.tier);
    let cur = range.absStartMs;
    while (cur < range.absEndMs) {
        const covering = coveringRows(rows, cur);
        if (covering.length === 0)
            break; // should not happen — atoms already checked
        const chosen = pickBestCovering(covering, range.tier);
        keys.push(chosen.key);
        const r = rank.get(chosen.shardDur) ?? -1;
        if (r > widestOrder) {
            widestOrder = r;
            chosenShardDur = chosen.shardDur;
        }
        const nextCur = chosen.periodEnd.getTime();
        if (nextCur <= cur)
            break; // defensive; prevents infinite loop
        cur = nextCur;
    }
    return {
        from: new Date(range.absStartMs),
        to: new Date(range.absEndMs),
        shardTier: range.tier,
        shardDur: chosenShardDur,
        keys,
        reaggregate: !spanWidthEquals(range.tier.bin, targetBin),
    };
}
function raggedCalendarFrame(pyramid, input, targetBin) {
    const { from, to } = input.range;
    const { exactTier, eligible } = calendarEligibleTiers(pyramid, targetBin, 'planQueryFromInventory');
    const limits = resolveLimits(pyramid, input);
    checkBins(binsInRange(from, to, targetBin), limits);
    const smoothMode = input.smoothMode ?? 'centered';
    const smoothing = input.smoothing !== undefined
        ? resolveSmoothing(input.smoothing, targetBin, from, to, smoothMode)
        : null;
    const { from: plannedFrom, to: plannedTo } = smoothing
        ? extendForSmoothing(from, to, targetBin, smoothing.smoothBinCount, smoothMode)
        : { from, to };
    const effective = effectiveLargestShardWatermarks(pyramid.tiers, input.watermarks ?? {}, plannedTo);
    return {
        exactTier, eligible, limits, smoothMode, smoothing, plannedFrom, plannedTo,
        targetSpan: parseDuration(targetBin), effective,
    };
}
// Whether the calendar walk serves bin `[a, b)` whole from `exactTier`.
function calendarBinExact(frame, tierInventory, a, b) {
    const { exactTier, effective } = frame;
    if (exactTier === undefined)
        return false;
    const exactRows = tierInventory.get(exactTier.name);
    return exactRows !== undefined
        && effective[exactTier.name].getTime() >= b
        && fullyContainingRows(exactRows, a, b).length > 0;
}
function planRaggedCalendarFromInventory(pyramid, input, targetBin, tierInventory) {
    const { from, to } = input.range;
    const frame = raggedCalendarFrame(pyramid, input, targetBin);
    const { exactTier, eligible, limits, smoothMode, smoothing, plannedFrom, plannedTo, targetSpan, effective } = frame;
    const atoms = [];
    let binStart = floorToSpan(plannedFrom, targetSpan);
    while (binStart < plannedTo) {
        const binEnd = addSpan(binStart, targetSpan);
        const a = binStart.getTime();
        const b = binEnd.getTime();
        if (calendarBinExact(frame, tierInventory, a, b)) {
            atoms.push({ tier: exactTier, absStartMs: a, absEndMs: b });
        }
        else {
            const packed = [];
            packCalendarInventory(eligible, tierInventory, a, b, 0, packed);
            packed.sort((x, y) => x.absStartMs - y.absStartMs);
            atoms.push(...packed);
        }
        binStart = binEnd;
    }
    const segments = [];
    if (atoms.length > 0) {
        let curr = { ...atoms[0] };
        for (let i = 1; i < atoms.length; i++) {
            const next = atoms[i];
            if (next.tier === curr.tier && next.absStartMs === curr.absEndMs) {
                curr.absEndMs = next.absEndMs;
            }
            else {
                segments.push(inventoryRaggedSegment(tierInventory, curr, targetBin));
                curr = { ...next };
            }
        }
        segments.push(inventoryRaggedSegment(tierInventory, curr, targetBin));
    }
    const rawWm = effective[pyramid.tiers[0].name];
    const authoritativeEnd = rawWm < to ? rawWm : null;
    return finalize({
        ...(exactTier !== undefined ? { outputTier: exactTier } : {}),
        outputBin: targetBin,
        segments,
        authoritativeEnd,
        visibleRange: { from, to },
        smoothing: smoothing
            ? {
                smoothBin: smoothing.smoothBin,
                smoothBinCount: smoothing.smoothBinCount,
                smoothMode,
                smoothSourceTier: exactTier?.name ?? `<ragged:${targetBin}>`,
            }
            : null,
    }, atoms.length, limits);
}
// Greedy pack of `[startMs, endMs)`, inventory flavor: at the coarsest
// tier, take every grid-aligned atom fully inside the interval that a
// registered tile fully contains; each uncovered stretch (including the
// unaligned edges) recurses to finer tiers. Unlike the watermark flavor,
// coverage here isn't interval-monotone, so atoms are tested one by one
// and interior gaps recurse too.
function packCalendarInventory(tiers, tierInventory, startMs, endMs, tierIdx, out) {
    if (startMs >= endMs || tierIdx >= tiers.length)
        return;
    const g = tiers[tierIdx];
    const { tier } = g;
    const rows = tierInventory.get(tier.name);
    if (rows === undefined || rows.length === 0) {
        packCalendarInventory(tiers, tierInventory, startMs, endMs, tierIdx + 1, out);
        return;
    }
    let gapStart = startMs;
    for (let c = gridCeil(g, startMs); g.next(c) <= endMs; c = g.next(c)) {
        const cEnd = g.next(c);
        if (fullyContainingRows(rows, c, cEnd).length === 0)
            continue;
        out.push({ tier, absStartMs: c, absEndMs: cEnd });
        if (gapStart < c)
            packCalendarInventory(tiers, tierInventory, gapStart, c, tierIdx + 1, out);
        gapStart = cEnd;
    }
    if (gapStart < endMs)
        packCalendarInventory(tiers, tierInventory, gapStart, endMs, tierIdx + 1, out);
}
// Most `listShards` calls one tier's gaps become; past this, gaps merge
// across their smallest separations. Merging only adds rows.
const MAX_RANGES_PER_TIER = 8;
// The rows `planQueryFromInventory(pyramid, input, …)` can consult, from
// `listShards` calls bounded per tier (`tier` + `range` + `maxPeriodMs`).
export async function listShardsForPlan(shardIndex, pyramidName, pyramid, input, opts = {}) {
    // The planner throws on these before it reads any inventory.
    if (pyramid.axis !== 'time' || pyramid.tiers.length === 0 || input.range.to <= input.range.from) {
        return [];
    }
    validateLadders(pyramid);
    const list = tierLister(shardIndex, pyramidName, input.watermarks ?? {});
    if (input.targetBin === undefined)
        return listForWalk(pyramid, input, list, opts.tiersPerRound ?? 1);
    const t = parseDuration(input.targetBin);
    return t.unit === 'mo' || t.unit === 'y'
        ? listForRaggedCalendar(pyramid, input, input.targetBin, list)
        : listForRaggedFixed(pyramid, input, input.targetBin, list);
}
// `listShardsForPlan`, then `planQueryFromInventory`.
export async function planQueryFromIndex(pyramid, input, shardIndex, pyramidName, opts = {}) {
    const rows = await listShardsForPlan(shardIndex, pyramidName, pyramid, input, opts);
    return planQueryFromInventory(pyramid, input, rows);
}
function tierLister(shardIndex, pyramidName, watermarks) {
    return async (tier, gaps) => {
        if (gaps.length === 0)
            return [];
        const maxPeriodMs = tierMaxPeriodMs(tier, watermarks);
        const batches = await Promise.all(capRanges(gaps, MAX_RANGES_PER_TIER).map(([a, b]) => shardIndex.listShards(pyramidName, {
            tier: tier.name,
            range: { from: new Date(a), to: new Date(b) },
            ...(maxPeriodMs !== undefined ? { maxPeriodMs } : {}),
        })));
        if (batches.length === 1)
            return batches[0];
        // A row spanning two ranges comes back from both.
        const seen = new Set();
        const out = [];
        for (const batch of batches) {
            for (const row of batch) {
                const k = `${row.shardDur}@${row.periodStart.getTime()}`;
                if (seen.has(k))
                    continue;
                seen.add(k);
                out.push(row);
            }
        }
        return out;
    };
}
// The longest period a row of `tier` can span, over its ladder and every
// `shardDur` recorded for it (the watermark keys), so rows of a rung since
// dropped from the ladder stay inside the bound. `undefined` (unbounded)
// if one of them isn't a time span.
function tierMaxPeriodMs(tier, watermarks) {
    const shards = [...tier.shards];
    for (const key of Object.keys(watermarks)) {
        const { tier: name, shardDur } = decodeWatermarkKey(key);
        if (name === tier.name)
            shards.push(shardDur);
    }
    let max = 0;
    for (const shard of shards) {
        const ms = maxShardSpanMs(shard);
        if (ms === undefined)
            return undefined;
        if (ms > max)
            max = ms;
    }
    return max;
}
// The walk consults tier `i` at a cursor only when no gated row of tiers
// `outputIdx..i+1` covers it, so each tier is listed over (a superset of)
// what the coarser ones leave uncovered.
async function listForWalk(pyramid, input, list, tiersPerRound) {
    if (!Number.isInteger(tiersPerRound) || tiersPerRound < 1) {
        throw new Error(`listShardsForPlan: tiersPerRound must be a positive integer, got ${tiersPerRound}`);
    }
    const { outputIdx, plannedFrom, plannedTo } = walkFrame(pyramid, input);
    const earliestPerShard = input.earliestPerShard ?? {};
    const out = [];
    let gaps = [[plannedFrom.getTime(), plannedTo.getTime()]];
    for (let i = outputIdx; i >= 0 && gaps.length > 0;) {
        // Coarsest first, the order the walk tries them.
        const n = i === outputIdx ? 1 : tiersPerRound;
        const round = pyramid.tiers.slice(Math.max(0, i - n + 1), i + 1).reverse();
        i -= n;
        const listed = await Promise.all(round.map(tier => list(tier, gaps)));
        for (const [k, tier] of round.entries()) {
            const rows = listed[k];
            out.push(...rows);
            gaps = subtractIntervals(gaps, rows
                .filter(row => passesEarliestPerShard(tier, row, earliestPerShard))
                .map(row => [row.periodStart.getTime(), row.periodEnd.getTime()]));
        }
    }
    return out;
}
// A bin an exact-width tier fills packs as that one atom, whatever the
// other tiers hold; only the other bins need them.
async function listForRaggedFixed(pyramid, input, targetBin, list) {
    const { eligibleTiers, targetBinMs, plannedTo, targetSpan, firstBinStart } = raggedFixedFrame(pyramid, input, targetBin);
    const bins = binIntervals(firstBinStart, plannedTo, targetSpan);
    const exact = eligibleTiers.filter(e => e.ms === targetBinMs);
    const exactRows = (await Promise.all(exact.map(({ tier }) => list(tier, [hull(bins)])))).flat();
    const inventory = buildTierInventory(exactRows);
    const gaps = mergeIntervals(bins.filter(([a, b]) => !exact.some(({ tier, ms }) => {
        if (a % ms !== 0)
            return false;
        const rows = inventory.get(tier.name);
        return rows !== undefined && fullyContainingRows(rows, a, b).length > 0;
    })));
    const rest = eligibleTiers.filter(e => e.ms !== targetBinMs);
    const restRows = await Promise.all(rest.map(({ tier }) => list(tier, gaps)));
    return [...exactRows, ...restRows.flat()];
}
async function listForRaggedCalendar(pyramid, input, targetBin, list) {
    const frame = raggedCalendarFrame(pyramid, input, targetBin);
    const bins = binIntervals(floorToSpan(frame.plannedFrom, frame.targetSpan), frame.plannedTo, frame.targetSpan);
    const exactRows = frame.exactTier === undefined ? [] : await list(frame.exactTier, [hull(bins)]);
    const inventory = buildTierInventory(exactRows);
    const gaps = mergeIntervals(bins.filter(([a, b]) => !calendarBinExact(frame, inventory, a, b)));
    const restRows = await Promise.all(frame.eligible.map(g => list(g.tier, gaps)));
    return [...exactRows, ...restRows.flat()];
}
// Target bins from `first` while they start before `plannedTo`; the last
// may end past it, and the ragged planners pack it whole.
function binIntervals(first, plannedTo, span) {
    const out = [];
    for (let t = first; t < plannedTo;) {
        const next = addSpan(t, span);
        out.push([t.getTime(), next.getTime()]);
        t = next;
    }
    return out;
}
function hull(intervals) {
    return [intervals[0][0], intervals[intervals.length - 1][1]];
}
// Sorted, disjoint union; touching intervals merge.
function mergeIntervals(intervals) {
    const sorted = [...intervals].sort((x, y) => x[0] - y[0]);
    const out = [];
    for (const [a, b] of sorted) {
        const last = out[out.length - 1];
        if (last !== undefined && a <= last[1]) {
            if (b > last[1])
                last[1] = b;
        }
        else {
            out.push([a, b]);
        }
    }
    return out;
}
// `gaps` (sorted, disjoint) minus the union of `covers`.
function subtractIntervals(gaps, covers) {
    const union = mergeIntervals(covers);
    const out = [];
    let j = 0;
    for (const [a, b] of gaps) {
        while (j < union.length && union[j][1] <= a)
            j++;
        let cur = a;
        for (let k = j; k < union.length && union[k][0] < b && cur < b; k++) {
            const [ca, cb] = union[k];
            if (ca > cur)
                out.push([cur, ca]);
            if (cb > cur)
                cur = cb;
        }
        if (cur < b)
            out.push([cur, b]);
    }
    return out;
}
// At most `max` ranges covering `gaps` (sorted, disjoint), merging across
// the smallest separations first.
function capRanges(gaps, max) {
    if (gaps.length <= max)
        return gaps;
    const seps = gaps.slice(1).map((g, k) => ({ i: k + 1, sep: g[0] - gaps[k][1] }));
    seps.sort((x, y) => (x.sep - y.sep) || (x.i - y.i));
    const merged = new Set(seps.slice(0, gaps.length - max).map(sep => sep.i));
    const out = [];
    for (const [i, [a, b]] of gaps.entries()) {
        if (merged.has(i))
            out[out.length - 1][1] = b;
        else
            out.push([a, b]);
    }
    return out;
}
//# sourceMappingURL=planner.js.map