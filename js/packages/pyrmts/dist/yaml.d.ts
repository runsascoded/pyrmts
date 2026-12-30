import type { Axis, Dim, GeoSpec, IdentityRollup, Metric, Pyramid, StorageBackend, Tier } from './types.js';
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
 * writers index footers of at least `indexMinFooterBytes`. */
export interface RowGroupIndexConfig {
    indexMinFooterBytes: number;
    maxFooterBytes?: number;
    statsCols?: string[];
    fillChunkBytes?: number;
}
export declare function parsePyramidYaml(text: string): PyramidConfig;
export declare function validateShardPlaceholder(keyTemplate: string, tiers: Tier[]): void;
export declare function pyramidFromConfig(cfg: PyramidConfig, storage: StorageBackend): Pyramid;
//# sourceMappingURL=yaml.d.ts.map