// Parse a pyramid YAML config into a Pyramid (modulo Storage, which is
// runtime-wired by the caller — different consumers want different bindings).
//
// Defaults:
//   - axis: 'time'
//   - binCol: 'ts'
//
// See SPEC.md §YAML schema for the format. Example:
//
//   storage:
//     type: r2
//     bucket: 380nwk
//     key: 'awair-{device_id}/{tier}/{shard}/{period}.parquet'
//   dims:
//     - { name: device_id, type: int }
//   metrics:
//     - { name: temp, monoid: sum }
//   tiers:
//     - { name: raw, bin: 1min, shards: [1h, 1mo] }
//     - { name: h1,  bin: 1h,   shards: [1d, 1mo] }

import { isDuration, nominalMs } from './axis.js'
import { parseKey, validateKeyTemplate } from './keys.js'
import { checkFooterThresholds, DEFAULT_INDEX_MIN_FOOTER_BYTES } from './row-group-index.js'
import { parse as parseYaml } from 'yaml'
import type {
  Axis,
  Bin,
  Dim,
  Duration,
  GeoSpec,
  IdentityRollup,
  Metric,
  MonoidName,
  Pyramid,
  Shard,
  StorageBackend,
  Tier,
} from './types.js'

// Pyramid config with Storage stripped out — the caller wires Storage based
// on `storage.type` and runtime bindings (R2 binding, fs root, etc.).
export interface PyramidConfig {
  storage: { type: string; [key: string]: unknown }
  keyTemplate: string
  axis: Axis
  binCol: string
  dims: Dim[]
  metrics: Metric[]
  tiers: Tier[]
  geo?: GeoSpec
  identityRollup?: IdentityRollup
  rowGroupIndex?: RowGroupIndexConfig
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
  indexMinFooterBytes: number
  maxFooterBytes?: number
  statsCols?: string[]
  fillChunkBytes?: number
  alwaysIndexShards?: Duration
}

const VALID_AXES = new Set<Axis>(['time', 'step'])
const VALID_DIM_TYPES = new Set<Dim['type']>(['int', 'string', 'h3', 'geohash', 's2'])
const VALID_MONOIDS = new Set<MonoidName>([
  'sum', 'count', 'histogram', 'topk', 'botk', 'hll', 'tdigest',
])

export function parsePyramidYaml(text: string): PyramidConfig {
  const raw = parseYaml(text)
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: top-level must be a mapping')
  }
  const root = raw as Record<string, unknown>

  const storage = parseStorageBlock(root.storage)
  const { keyTemplate, storageMeta } = storage

  const axis = (root.axis as Axis | undefined) ?? 'time'
  if (!VALID_AXES.has(axis)) {
    throw new Error(`parsePyramidYaml: invalid axis '${axis}' (want 'time' or 'step')`)
  }

  const binCol = typeof root.binCol === 'string' ? root.binCol : 'ts'

  const cfg: PyramidConfig = {
    storage: storageMeta,
    keyTemplate,
    axis,
    binCol,
    dims: parseDims(root.dims),
    metrics: parseMetrics(root.metrics),
    tiers: parseTiers(root.tiers),
  }
  if (root.geo !== undefined) cfg.geo = parseGeo(root.geo)
  if (root.identityRollup !== undefined) {
    cfg.identityRollup = parseIdentityRollup(root.identityRollup, cfg.geo)
  }
  if (root.rowGroupIndex !== undefined && root.rowGroupIndex !== null) {
    cfg.rowGroupIndex = parseRowGroupIndex(root.rowGroupIndex)
  }
  validateShardPlaceholder(cfg.keyTemplate, cfg.tiers)
  validateKeyTemplate(cfg.keyTemplate)
  return cfg
}

// A multi-rung tier's per-shard label is the only thing that keeps two
// rungs starting on the same period (e.g. `4d`+`32d`, both aligned on
// `2026-08-07`) from writing to the same key and silently clobbering
// each other. `formatPeriod` produces identical text for the shared
// start, so `{shard}` in the keyTemplate is what disambiguates them.
// Single-rung tiers don't need it (one label per period).
export function validateShardPlaceholder(keyTemplate: string, tiers: Tier[]): void {
  if (keyTemplate.includes('{shard}')) return
  for (const tier of tiers) {
    if (tier.shards.length > 1) {
      throw new Error(
        `parsePyramidYaml: tier '${tier.name}' has a multi-rung ladder ` +
        `(${JSON.stringify(tier.shards)}) but keyTemplate '${keyTemplate}' ` +
        `is missing the '{shard}' placeholder — rungs starting on the same ` +
        `period would collide on one key. Add '{shard}' to the template ` +
        `(e.g. '.../{tier}/{shard}/{period}.parquet') or collapse the tier ` +
        `to a single shard rung.`,
      )
    }
  }
}

// Sanity bound on declared levels. The backend isn't known at parse time
// (`geo.index` is a TS object, not YAML), so this is the widest level any
// supported backend addresses — S2's 30. It was 15 (H3's max) until
// 2026-08-16, which would have rejected any S2 pyramid declaring levels
// 16-30 — e.g. ctbk's per-station LUC cells, which reach level 20.
const MAX_GEO_LEVEL = 30

function parseGeo(raw: unknown): GeoSpec {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: `geo` must be a mapping')
  }
  const g = raw as Record<string, unknown>
  const cellCol = typeof g.cellCol === 'string' ? g.cellCol : 'h3_cell'
  if (!Array.isArray(g.resolutions) || g.resolutions.length === 0) {
    throw new Error('parsePyramidYaml: `geo.resolutions` must be a non-empty array of integers')
  }
  const resolutions = g.resolutions.map((r, i) => {
    if (typeof r !== 'number' || !Number.isInteger(r) || r < 0 || r > MAX_GEO_LEVEL) {
      throw new Error(
        `parsePyramidYaml: geo.resolutions[${i}] must be an integer 0-${MAX_GEO_LEVEL} (got ${String(r)})`,
      )
    }
    return r
  })
  // Validate finest-first ordering (descending).
  for (let i = 1; i < resolutions.length; i++) {
    if (resolutions[i]! >= resolutions[i - 1]!) {
      throw new Error(
        `parsePyramidYaml: geo.resolutions must be finest-first (descending); got ${resolutions.join(', ')}`,
      )
    }
  }
  return { cellCol, resolutions }
}

// Parse the optional `identityRollup` block (`specs/pyrmts-identity-rollup.md`).
// Build-side only — carries no serve behavior in JS; parsed for parity with
// the Python twin so a shared YAML round-trips in both.
function parseIdentityRollup(raw: unknown, geo: GeoSpec | undefined): IdentityRollup {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: `identityRollup` must be a mapping')
  }
  const r = raw as Record<string, unknown>
  let col: string
  if (r.col === undefined) {
    if (geo === undefined) {
      throw new Error(
        'parsePyramidYaml: identityRollup.col is required when no `geo` ' +
        'block supplies a default cellCol',
      )
    }
    col = geo.cellCol
  } else if (typeof r.col === 'string') {
    col = r.col
  } else {
    throw new Error('parsePyramidYaml: identityRollup.col must be a string')
  }
  if (typeof r.map !== 'string' || r.map === '') {
    throw new Error(
      'parsePyramidYaml: identityRollup.map must be a non-empty string ' +
      '(the declared id-map input)',
    )
  }
  const canonicalPrefix = r.canonicalPrefix === undefined ? 'c:' : r.canonicalPrefix
  if (typeof canonicalPrefix !== 'string' || canonicalPrefix === '') {
    throw new Error('parsePyramidYaml: identityRollup.canonicalPrefix must be a non-empty string')
  }
  return { col, map: r.map, canonicalPrefix }
}

// Materialize a full Pyramid by wiring in a StorageBackend. Re-validates
// the `{shard}` placeholder guard so a hand-built PyramidConfig
// (bypassing `parsePyramidYaml`) still can't reach downstream fill/serve
// code with a collision-prone template.
export function pyramidFromConfig(cfg: PyramidConfig, storage: StorageBackend): Pyramid {
  validateShardPlaceholder(cfg.keyTemplate, cfg.tiers)
  validateKeyTemplate(cfg.keyTemplate)
  const p: Pyramid = {
    storage,
    keyTemplate: cfg.keyTemplate,
    axis: cfg.axis,
    binCol: cfg.binCol,
    dims: cfg.dims,
    metrics: cfg.metrics,
    tiers: cfg.tiers,
  }
  if (cfg.geo !== undefined) p.geo = cfg.geo
  if (cfg.identityRollup !== undefined) p.identityRollup = cfg.identityRollup
  return p
}

function parseStorageBlock(
  raw: unknown,
): { keyTemplate: string; storageMeta: PyramidConfig['storage'] } {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: `storage` must be a mapping')
  }
  const s = raw as Record<string, unknown>
  if (typeof s.type !== 'string') {
    throw new Error('parsePyramidYaml: `storage.type` must be a string')
  }
  if (typeof s.key !== 'string') {
    throw new Error('parsePyramidYaml: `storage.key` (key template) must be a string')
  }
  const { key, ...rest } = s
  return {
    keyTemplate: key,
    storageMeta: { ...(rest as Record<string, unknown>), type: s.type },
  }
}

function parseDims(raw: unknown): Dim[] {
  if (!Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: `dims` must be an array')
  }
  return raw.map((d, i) => {
    if (d === null || typeof d !== 'object' || Array.isArray(d)) {
      throw new Error(`parsePyramidYaml: dims[${i}] must be a mapping`)
    }
    const dd = d as Record<string, unknown>
    if (typeof dd.name !== 'string') {
      throw new Error(`parsePyramidYaml: dims[${i}].name must be a string`)
    }
    if (typeof dd.type !== 'string' || !VALID_DIM_TYPES.has(dd.type as Dim['type'])) {
      throw new Error(
        `parsePyramidYaml: dims[${i}].type '${String(dd.type)}' invalid (want one of int/string/h3/geohash/s2)`,
      )
    }
    return { name: dd.name, type: dd.type as Dim['type'] }
  })
}

function parseMetrics(raw: unknown): Metric[] {
  if (!Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: `metrics` must be an array')
  }
  return raw.map((m, i) => {
    if (m === null || typeof m !== 'object' || Array.isArray(m)) {
      throw new Error(`parsePyramidYaml: metrics[${i}] must be a mapping`)
    }
    const mm = m as Record<string, unknown>
    if (typeof mm.name !== 'string') {
      throw new Error(`parsePyramidYaml: metrics[${i}].name must be a string`)
    }
    if (typeof mm.monoid !== 'string' || !VALID_MONOIDS.has(mm.monoid as MonoidName)) {
      throw new Error(
        `parsePyramidYaml: metrics[${i}].monoid '${String(mm.monoid)}' invalid`,
      )
    }
    const out: Metric = { name: mm.name, monoid: mm.monoid as MonoidName }
    if (mm.config !== undefined) {
      if (mm.config === null || typeof mm.config !== 'object' || Array.isArray(mm.config)) {
        throw new Error(`parsePyramidYaml: metrics[${i}].config must be a mapping`)
      }
      out.config = mm.config as Record<string, unknown>
    }
    return out
  })
}

function parseTiers(raw: unknown): Tier[] {
  if (!Array.isArray(raw) || raw.length === 0) {
    throw new Error('parsePyramidYaml: `tiers` must be a non-empty array')
  }
  return raw.map((t, i) => {
    if (t === null || typeof t !== 'object' || Array.isArray(t)) {
      throw new Error(`parsePyramidYaml: tiers[${i}] must be a mapping`)
    }
    const tt = t as Record<string, unknown>
    if (typeof tt.name !== 'string') {
      throw new Error(`parsePyramidYaml: tiers[${i}].name must be a string`)
    }
    if (typeof tt.bin !== 'string') {
      throw new Error(`parsePyramidYaml: tiers[${i}].bin must be a string`)
    }
    if (!Array.isArray(tt.shards) || tt.shards.length === 0) {
      throw new Error(`parsePyramidYaml: tiers[${i}].shards must be a non-empty array of Shard strings`)
    }
    const shards: Shard[] = tt.shards.map((s, j) => {
      if (typeof s !== 'string') {
        throw new Error(`parsePyramidYaml: tiers[${i}].shards[${j}] must be a string (got ${String(s)})`)
      }
      return s as Shard
    })
    return {
      name: tt.name,
      bin: tt.bin as Bin,
      shards,
    }
  })
}

const ROW_GROUP_INDEX_KEYS = new Set(['indexMinFooterBytes', 'maxFooterBytes', 'statsCols', 'fillChunkBytes', 'alwaysIndexShards'])

// Mirrors Python's `_parse_row_group_index`.
function parseRowGroupIndex(raw: unknown): RowGroupIndexConfig {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('parsePyramidYaml: `rowGroupIndex` must be a mapping')
  }
  const r = raw as Record<string, unknown>
  const unknown = Object.keys(r).filter(k => !ROW_GROUP_INDEX_KEYS.has(k)).sort()
  if (unknown.length) {
    throw new Error(`parsePyramidYaml: rowGroupIndex: unknown keys ${JSON.stringify(unknown)}`)
  }
  const size = (name: string, lo: number): number | undefined => {
    const v = r[name]
    if (v === undefined || v === null) return undefined
    if (typeof v !== 'number' || !Number.isInteger(v) || v < lo) {
      throw new Error(`parsePyramidYaml: rowGroupIndex.${name} must be an int ≥ ${lo} (got ${JSON.stringify(v)})`)
    }
    return v
  }
  const cfg: RowGroupIndexConfig = {
    indexMinFooterBytes: size('indexMinFooterBytes', 0) ?? DEFAULT_INDEX_MIN_FOOTER_BYTES,
  }
  const maxFooterBytes = size('maxFooterBytes', 0)
  if (maxFooterBytes !== undefined) cfg.maxFooterBytes = maxFooterBytes
  const fillChunkBytes = size('fillChunkBytes', 1)
  if (fillChunkBytes !== undefined) cfg.fillChunkBytes = fillChunkBytes
  const statsCols = r.statsCols
  if (statsCols !== undefined && statsCols !== null) {
    if (!Array.isArray(statsCols) || !statsCols.every(c => typeof c === 'string')) {
      throw new Error('parsePyramidYaml: rowGroupIndex.statsCols must be a list of column names')
    }
    cfg.statsCols = statsCols
  }
  const always = r.alwaysIndexShards
  if (always !== undefined && always !== null) {
    if (typeof always !== 'string' || !isDuration(always)) {
      throw new Error(`parsePyramidYaml: rowGroupIndex.alwaysIndexShards must be a Duration, e.g. "1d" (got ${JSON.stringify(always)})`)
    }
    cfg.alwaysIndexShards = always as Duration
  }
  try {
    checkFooterThresholds(cfg.indexMinFooterBytes, cfg.maxFooterBytes)
  } catch (e) {
    throw new Error(`parsePyramidYaml: rowGroupIndex: ${(e as Error).message}`)
  }
  return cfg
}

/** The shard rung `key` was written at: its `{shard}` value under the
 * config's `keyTemplate`, or, for a template without `{shard}` (which only
 * allows single-rung tiers), the only rung of the key's tier. `null` when the
 * key doesn't match the template. Twin of Python `shard_rung`. */
export function shardRung(cfg: Pick<PyramidConfig, 'keyTemplate' | 'tiers'>, key: string): string | null {
  const values = parseKey(cfg.keyTemplate, key)
  if (values === null) return null
  if (values.shard !== undefined) return values.shard
  const tiers = values.tier !== undefined ? cfg.tiers.filter(t => t.name === values.tier) : cfg.tiers
  const rungs = new Set(tiers.flatMap(t => t.shards))
  return rungs.size === 1 ? [...rungs][0]! : null
}

/** Whether `rowGroupIndex.alwaysIndexShards` covers `key`: its rung
 * (`shardRung`) is a Duration at least that wide (by nominal width: `mo` =
 * 30d, `y` = 365d). Writers index such shards at any footer size, so a
 * reader can count on finding them in the index. Twin of Python
 * `always_indexed`. */
export function alwaysIndexed(cfg: PyramidConfig, key: string): boolean {
  const always = cfg.rowGroupIndex?.alwaysIndexShards
  if (always === undefined) return false
  const rung = shardRung(cfg, key)
  return rung !== null && isDuration(rung) && nominalMs(rung) >= nominalMs(always)
}
