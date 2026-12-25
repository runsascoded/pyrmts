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
// one compact chunk tuple per leaf column — what hyparquet's reader uses
// (`getColumnRange`, `codec`) — with names and types taken from the schema,
// stored once per fingerprint.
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
    return null;
}
const toNumber = (v) => typeof v === 'bigint' ? Number(v) : v;
export const schemaJson = (schema) => JSON.stringify(schema, (_k, v) => typeof v === 'bigint' ? Number(v) : v);
/** Reduce a footer to its index entry: every row group's row span, compact
 * chunks and stats (for `statsCols`, default every column). Null when the
 * footer can't be indexed: a nested schema, or a row group whose columns
 * don't line up with the schema's leaves. */
export function indexEntry(metadata, statsCols) {
    const leaves = flatLeaves(metadata.schema);
    if (leaves === null)
        return null;
    const wanted = statsCols === undefined ? null : new Set(statsCols);
    const rowGroups = [];
    let rowStart = 0;
    for (const [rg, group] of metadata.row_groups.entries()) {
        if (group.columns.length !== leaves.length)
            return null;
        const chunks = [];
        const stats = {};
        for (const [i, col] of group.columns.entries()) {
            const md = col.meta_data;
            const leaf = leaves[i];
            if (md === undefined || md.path_in_schema.length !== 1 || md.path_in_schema[0] !== leaf.name || md.type !== leaf.type)
                return null;
            chunks.push([
                md.codec,
                toNumber(md.data_page_offset),
                toNumber(md.total_compressed_size),
                md.dictionary_page_offset === undefined ? null : toNumber(md.dictionary_page_offset),
            ]);
            if (wanted !== null && !wanted.has(leaf.name))
                continue;
            const min = statValue(md.statistics?.min_value);
            const max = statValue(md.statistics?.max_value);
            if (min !== null && max !== null)
                stats[leaf.name] = [min, max];
        }
        const numRows = toNumber(group.num_rows);
        rowGroups.push({ rg, rowStart, numRows, stats, chunks });
        rowStart += numRows;
    }
    return { schemaJson: schemaJson(metadata.schema), rowGroups };
}
/** A `FileMetaData` over `rowGroups` (some of a shard's, in order), enough
 * for hyparquet to read them and for `fetchShardData` to prune them. Offsets
 * and sizes are numbers throughout (hyparquet adds them, so they must not mix
 * with bigints). Throws when a row group doesn't match the schema. */
export function syntheticMetadata(schema, rowGroups) {
    const leaves = flatLeaves(schema);
    if (leaves === null)
        throw new Error('syntheticMetadata: schema is not flat');
    const row_groups = rowGroups.map(g => {
        if (g.chunks.length !== leaves.length) {
            throw new Error(`syntheticMetadata: row group ${g.rg} has ${g.chunks.length} chunks, schema has ${leaves.length} columns`);
        }
        let bytes = 0;
        const columns = leaves.map((leaf, i) => {
            const [codec, dataPageOffset, compressedSize, dictionaryPageOffset] = g.chunks[i];
            bytes += compressedSize;
            const stats = g.stats[leaf.name];
            return {
                file_offset: dictionaryPageOffset ?? dataPageOffset,
                meta_data: {
                    type: leaf.type,
                    encodings: [],
                    path_in_schema: [leaf.name],
                    codec,
                    num_values: g.numRows,
                    total_uncompressed_size: compressedSize,
                    total_compressed_size: compressedSize,
                    data_page_offset: dataPageOffset,
                    ...(dictionaryPageOffset !== null ? { dictionary_page_offset: dictionaryPageOffset } : {}),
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