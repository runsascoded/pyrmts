import type { Axis, Dim, Duration, GeoSpec, IdentityRollup, Metric, Pyramid, StorageBackend, Tier } from './types.js';
export interface PyramidConfig {
    storage: {
        type: string;
        [key: string]: unknown;
    };
    keyTemplate: string;
    axis: Axis;
    binCol: string;
    dims: Dim[];
    metrics: Metric[];
    tiers: Tier[];
    geo?: GeoSpec;
    identityRollup?: IdentityRollup;
    rowGroupIndex?: RowGroupIndexConfig;
}
/** The optional `rowGroupIndex` block: write- and serve-time thresholds for
 * the row-group index, kept in one place so their invariant
 * (`indexMinFooterBytes ≤ maxFooterBytes`) is checked when parsed. Serving
 * passes `maxFooterBytes` to `fetchShardData` / `parquetBackend`, and
 * `statsCols` / `fillChunkBytes` to the index (`D1RowGroupIndex`); Python
 * writers index footers of at least `indexMinFooterBytes`, and shards in
 * rungs at least `alwaysIndexShards` wide at any footer size
 * (`alwaysIndexed`). */
export interface RowGroupIndexConfig {
    indexMinFooterBytes: number;
    maxFooterBytes?: number;
    statsCols?: string[];
    fillChunkBytes?: number;
    alwaysIndexShards?: Duration;
}
export declare function parsePyramidYaml(text: string): PyramidConfig;
export declare function validateShardPlaceholder(keyTemplate: string, tiers: Tier[]): void;
export declare function pyramidFromConfig(cfg: PyramidConfig, storage: StorageBackend): Pyramid;
/** The shard rung `key` was written at: its `{shard}` value under the
 * config's `keyTemplate`, or, for a template without `{shard}` (which only
 * allows single-rung tiers), the only rung of the key's tier. `null` when the
 * key doesn't match the template. Twin of Python `shard_rung`. */
export declare function shardRung(cfg: Pick<PyramidConfig, 'keyTemplate' | 'tiers'>, key: string): string | null;
/** Whether `rowGroupIndex.alwaysIndexShards` covers `key`: its rung
 * (`shardRung`) is a Duration at least that wide (by nominal width: `mo` =
 * 30d, `y` = 365d). Writers index such shards at any footer size, so a
 * reader can count on finding them in the index. Twin of Python
 * `always_indexed`. */
export declare function alwaysIndexed(cfg: PyramidConfig, key: string): boolean;
//# sourceMappingURL=yaml.d.ts.map