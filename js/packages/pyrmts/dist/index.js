// pyrmts — multi-scale timeseries pyramids.
// See ../../../../SPEC.md.
export { EtagConflict, FooterTooLarge, NotSupported, PlanLimitError } from './types.js';
export { addSpan, binsInRange, ceilToSpan, floorToSpan, formatPeriod, isDuration, maxShardSpanMs, nominalMs, parseDuration, shardPeriodsCovering, } from './axis.js';
export { shardBuildableAt, sourceTierFor } from './cascade-source.js';
export { DEFAULT_AUTO_MULTIPLIER, listShardsForPlan, planQuery, planQueryFromIndex, planQueryFromInventory, } from './planner.js';
export { getMonoid, stateColumns } from './monoids.js';
export { stitch } from './stitch.js';
export { pivotTallToHistogram } from './pivot.js';
export { fetchShardData, fillFromStorage, parquetBackend } from './fetch.js';
export { chunkRanges, compactChunks, checkFooterThresholds, DEFAULT_FILL_CHUNK_BYTES, DEFAULT_INDEX_MIN_FOOTER_BYTES, fences, fingerprint, indexEntry, MIN_FENCE_RGS, memRowGroupIndex, rowGroupFill, schemaJson, syntheticMetadata, } from './row-group-index.js';
export { validateLadders } from './ladder.js';
export { CachedShardIndex, WATERMARK_KEY_SEPARATOR, decodeWatermarkKey, encodeWatermarkKey, matchesListShardsFilter, } from './shard-index.js';
export { listExpectedShards, listMissingShards } from './gap-discovery.js';
export { CAS_ATTEMPTS, JOURNAL_BASENAME, invalidate, journalKey, listExistingWithMtime, loadInvalidations, overlaps, pruneSpent, staleKeysFor, } from './invalidation.js';
export { hashWidth, keyPattern, keysEtag, parseKey, shardKey, slotKey, slotOf, substituteKey, templateHasHash, validateKeyTemplate, } from './keys.js';
export { tileFromExisting } from './tile-from-existing.js';
export { ManifestShardIndex } from './manifest-shard-index.js';
// `assertShardIndexConformance` is exported separately as
// `pyrmts/test-utils` so consumers importing the main module don't pull
// vitest into their runtime bundle.
export { httpStorage, memStorage } from './storage.js';
export { alwaysIndexed, parsePyramidYaml, pyramidFromConfig, shardRung } from './yaml.js';
export { SCAN_COL, SCAN_HI, SCAN_LO, identities, keyStateCols, seriesAcrossGroups, seriesFor, } from './multiscan.js';
export { buildQueryUrl, fetchPyramidQuery } from './query.js';
export const VERSION = '0.0.0';
//# sourceMappingURL=index.js.map