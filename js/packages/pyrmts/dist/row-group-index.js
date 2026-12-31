// Row-group index: a per-row-group copy of each shard's footer, kept outside
// the shard (D1 in `pyrmts-cfw`'s `D1RowGroupIndex`), so a read can skip the
// `head`, the footer range read and the footer decode. See
// ../../../../specs/done/d1-row-group-index.md.
//
// A hit is a synthetic `FileMetaData` holding only the candidate row groups,
// with their stats, so `fetchShardData`'s usual row-group pruning applies to
// it unchanged; data ranges are read with `If-Match` on the etag recorded at
// fill time. The index is never authoritative: any error on its path falls
// back to the footer path, which refills it.
//
// Only flat schemas are indexed (pyrmts shards are flat). Each row group keeps
// its column chunks' byte ranges, which with the leaves' names, types and
// codecs (stored once per fingerprint) is all hyparquet's reader uses: it
// reads a chunk from its first page (`getColumnRange`) and tells dictionary
// pages from data pages by their headers.
function flatLeaves(schema) {
    const [root, ...leaves] = schema;
    if (root === undefined || leaves.length === 0 || root.num_children !== leaves.length)
        return null;
    if (leaves.some(l => l.num_children !== undefined && l.num_children > 0))
        return null;
    return leaves.map(l => ({ name: l.name, type: l.type }));
}
function statValue(v) {
    if (typeof v === 'number')
        return Number.isFinite(v) ? v : null;
    if (typeof v === 'bigint')
        return Number(v);
    if (typeof v === 'string')
        return v;
    if (v instanceof Date)
        return Number.isFinite(v.getTime()) ? v.getTime() : null;
    return null;
}
const toNumber = (v) => typeof v === 'bigint' ? Number(v) : v;
/** JSON of an `IndexSchema` (bigints as numbers): the text stored and
 * fingerprinted once per distinct schema. */
export const schemaJson = (s) => JSON.stringify(s, (_k, v) => typeof v === 'bigint' ? Number(v) : v);
/** `[start, len]` ranges → `CompactChunks`. */
export function compactChunks(ranges) {
    for (let i = 1; i < ranges.length; i++) {
        const [start, len] = ranges[i - 1];
        if (ranges[i][0] !== start + len)
            return ranges;
    }
    return ranges.length === 0 ? [] : [ranges[0][0], ...ranges.map(([, len]) => len)];
}
/** `CompactChunks` → `[start, len]` ranges. */
export function chunkRanges(chunks) {
    const [first, ...rest] = chunks;
    if (first === undefined || Array.isArray(first))
        return chunks;
    let at = first;
    return rest.map(len => {
        const range = [at, len];
        at += len;
        return range;
    });
}
/** Reduce a footer to its index entry: every row group's row span, chunk
 * ranges and stats (for `statsCols`, default every column). Null when the
 * footer can't be indexed: a nested schema, a row group whose columns don't
 * line up with the schema's leaves, or a column whose codec varies between
 * row groups. */
export function indexEntry(metadata, statsCols) {
    const leaves = flatLeaves(metadata.schema);
    if (leaves === null)
        return null;
    const wanted = statsCols === undefined ? null : new Set(statsCols);
    const codecs = [];
    const rowGroups = [];
    let rowStart = 0;
    for (const [rg, group] of metadata.row_groups.entries()) {
        if (group.columns.length !== leaves.length)
            return null;
        const ranges = [];
        const stats = {};
        for (const [i, col] of group.columns.entries()) {
            const md = col.meta_data;
            const leaf = leaves[i];
            if (md === undefined || md.path_in_schema.length !== 1 || md.path_in_schema[0] !== leaf.name || md.type !== leaf.type)
                return null;
            if (rg === 0)
                codecs.push(md.codec);
            else if (md.codec !== codecs[i])
                return null;
            ranges.push([toNumber(md.dictionary_page_offset || md.data_page_offset), toNumber(md.total_compressed_size)]);
            if (wanted !== null && !wanted.has(leaf.name))
                continue;
            const min = statValue(md.statistics?.min_value);
            const max = statValue(md.statistics?.max_value);
            if (min !== null && max !== null)
                stats[leaf.name] = [min, max];
        }
        const numRows = toNumber(group.num_rows);
        rowGroups.push({ rg, rowStart, numRows, stats, chunks: compactChunks(ranges) });
        rowStart += numRows;
    }
    return { schemaJson: schemaJson({ schema: metadata.schema, codecs }), rowGroups };
}
export const DEFAULT_FILL_CHUNK_BYTES = 512 * 1024;
/** Shards with fewer row groups get no fences: scanning them costs about as
 * many D1 rows as seeking them. */
export const MIN_FENCE_RGS = 8;
const utf8 = new TextEncoder();
// SQLite's order for a stat bound: numbers numerically, strings by UTF-8 bytes
// (BINARY collation), which isn't JS's UTF-16 order.
function compareStat(a, b) {
    if (typeof a === 'number')
        return a - b;
    const x = utf8.encode(a), y = utf8.encode(b);
    const n = Math.min(x.length, y.length);
    for (let i = 0; i < n; i++)
        if (x[i] !== y[i])
            return x[i] - y[i];
    return x.length - y.length;
}
/** The shard's fences: `[col, rg, min]` for each fenced column (in stats key
 * order) and row group. A column is fenced when there are at least
 * `MIN_FENCE_RGS` row groups, each has its stats, all strings or all numbers,
 * and `min₀ ≤ max₀ ≤ min₁ ≤ max₁ ≤ …` in SQLite's order. A lookup then finds
 * the row groups that can hold a value range by seeking the mins
 * (`specs/done/row-group-fences.md`). */
export function fences(rowGroups) {
    const out = [];
    if (rowGroups.length < MIN_FENCE_RGS)
        return out;
    for (const col of Object.keys(rowGroups[0].stats)) {
        const type = typeof rowGroups[0].stats[col][0];
        let prev;
        const fenced = rowGroups.every(g => {
            const s = g.stats[col];
            if (s === undefined || typeof s[0] !== type || typeof s[1] !== type)
                return false;
            const ok = (prev === undefined || compareStat(prev, s[0]) <= 0) && compareStat(s[0], s[1]) <= 0;
            prev = s[1];
            return ok;
        });
        if (fenced)
            for (const g of rowGroups)
                out.push([col, g.rg, g.stats[col][0]]);
    }
    return out;
}
// JSON values joined into JSON arrays of at most about `limit` UTF-16 code
// units each (one value, if that is longer).
function jsonChunks(values, limit) {
    const out = [];
    let chunk = [];
    let bytes = 0;
    for (const v of values) {
        const json = JSON.stringify(v);
        if (bytes > 0 && bytes + json.length > limit) {
            out.push(`[${chunk.join(',')}]`);
            chunk = [];
            bytes = 0;
        }
        chunk.push(json);
        bytes += json.length + 1;
    }
    if (chunk.length > 0)
        out.push(`[${chunk.join(',')}]`);
    return out;
}
/** Footers at least this long are indexed when written (Python's
 * `RowGroupIndexer`), unless a config's `rowGroupIndex.indexMinFooterBytes`
 * says otherwise. A Worker parsing a footer builds an object graph ~10× its
 * size. */
export const DEFAULT_INDEX_MIN_FOOTER_BYTES = 1 << 20;
/** The invariant between write and serve config: everything a reader
 * refuses unindexed (`maxFooterBytes`) was required to be indexed when
 * written (`indexMinFooterBytes`). Python's `check_footer_thresholds`. */
export function checkFooterThresholds(indexMinFooterBytes, maxFooterBytes) {
    if (maxFooterBytes !== undefined && indexMinFooterBytes > maxFooterBytes) {
        throw new Error(`indexMinFooterBytes (${indexMinFooterBytes}) > maxFooterBytes (${maxFooterBytes}): ` +
            `footers between them would be neither indexed when written nor parsed when read`);
    }
}
/** Reduce `file`'s footer to the fill for `key` (null when it can't be
 * indexed; see `indexEntry`). */
export async function rowGroupFill(key, file, opts = {}) {
    const entry = indexEntry(file.metadata, opts.statsCols);
    if (entry === null)
        return null;
    const limit = opts.fillChunkBytes ?? DEFAULT_FILL_CHUNK_BYTES;
    const fill = {
        key,
        etag: file.etag,
        size: file.size,
        schema: entry.schemaJson,
        fp: await fingerprint(entry.schemaJson),
        nRgs: entry.rowGroups.length,
        filledAt: (opts.now ?? Date.now)(),
        rowGroups: jsonChunks(entry.rowGroups.map(g => [g.rg, g.rowStart, g.numRows, g.stats, g.chunks]), limit),
    };
    const f = fences(entry.rowGroups);
    if (f.length > 0)
        fill.fences = jsonChunks(f, limit);
    return fill;
}
/** A `FileMetaData` over `rowGroups` (some of a shard's, in order), enough
 * for hyparquet to read them and for `fetchShardData` to prune them. Each
 * chunk's `data_page_offset` is its start, dictionary page included (the
 * reader finds the dictionary page by its header). Offsets and sizes are
 * numbers throughout (hyparquet adds them, so they must not mix with
 * bigints). Throws when a row group doesn't match the schema. */
export function syntheticMetadata({ schema, codecs }, rowGroups) {
    const leaves = flatLeaves(schema);
    if (leaves === null)
        throw new Error('syntheticMetadata: schema is not flat');
    if (codecs.length !== leaves.length) {
        throw new Error(`syntheticMetadata: ${codecs.length} codecs, schema has ${leaves.length} columns`);
    }
    const row_groups = rowGroups.map(g => {
        const ranges = chunkRanges(g.chunks);
        if (ranges.length !== leaves.length) {
            throw new Error(`syntheticMetadata: row group ${g.rg} has ${ranges.length} chunks, schema has ${leaves.length} columns`);
        }
        let bytes = 0;
        const columns = leaves.map((leaf, i) => {
            const [start, compressedSize] = ranges[i];
            bytes += compressedSize;
            const stats = g.stats[leaf.name];
            return {
                file_offset: start,
                meta_data: {
                    type: leaf.type,
                    encodings: [],
                    path_in_schema: [leaf.name],
                    codec: codecs[i],
                    num_values: g.numRows,
                    total_uncompressed_size: compressedSize,
                    total_compressed_size: compressedSize,
                    data_page_offset: start,
                    ...(stats !== undefined ? { statistics: { min_value: stats[0], max_value: stats[1] } } : {}),
                },
            };
        });
        return { columns, total_byte_size: bytes, num_rows: g.numRows };
    });
    return {
        version: 2,
        schema,
        num_rows: rowGroups.reduce((n, g) => n + g.numRows, 0),
        row_groups,
        metadata_length: 0,
    };
}
/** First 16 hex chars of the SHA-256 of `text`. */
export async function fingerprint(text) {
    const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
    return [...new Uint8Array(digest)].slice(0, 8).map(b => b.toString(16).padStart(2, '0')).join('');
}
/** In-memory `RowGroupIndex`: the reference implementation (tests, and
 * callers without D1). It returns every indexed row group of a hit and
 * leaves the pruning to the reader. */
export function memRowGroupIndex(opts = {}) {
    const entries = new Map();
    return {
        entries,
        ...(opts.onError !== undefined ? { onError: opts.onError } : {}),
        async lookup(keys) {
            const hits = new Map();
            for (const key of keys) {
                const e = entries.get(key);
                if (e === undefined)
                    continue;
                const schema = JSON.parse(e.entry.schemaJson);
                hits.set(key, { etag: e.etag, size: e.size, metadata: syntheticMetadata(schema, e.entry.rowGroups) });
            }
            return hits;
        },
        async fill(key, file) {
            if (opts.shouldFill !== undefined && !opts.shouldFill(key, file.metadata))
                return;
            const entry = indexEntry(file.metadata, opts.statsCols);
            if (entry === null)
                return;
            entries.set(key, { etag: file.etag, size: file.size, entry });
        },
        async drop(keys) {
            for (const key of keys)
                entries.delete(key);
        },
    };
}
//# sourceMappingURL=row-group-index.js.map