# Users

Projects that build or serve data with pyrmts, and where in each one to look for working examples. Code links point to each repo's default branch.

| User | What | Python | JS | Runs on |
|---|---|---|---|---|
| [awair] | Air-quality sensors, one pyramid per device | `pyrmts` | `pyrmts`, `pyrmts-cfw`, `pyrmts-react` | AWS Lambda (tip writes), CF Workers (cascade + serve), CF Pages |
| [ctbk] | Citi Bike rides and station availability, time × S2 space | `pyrmts`, `pyrmts-engine`, `pyrmts-ops` | `pyrmts`, `pyrmts-cfw`, `pyrmts-geo` | AWS Lambda + Batch (builds), CF Worker (API), CF Pages |
| [nj-crashes] | NJ crash data in S2 cells | (branch only, see below) | `pyrmts-geo` | CF Worker + D1 |
| [disky] | Daily scans of storage-bucket fleets: name search over history, interval store, over-time index | `pyrmts[duckdb]` (`intervals`, `runs`), `pyrmts-engine` | `pyrmts`, `pyrmts-cfw`, `pyrmts-react` | GCP Batch, GHA, CF Pages |

## [awair]

- **Config:** [`src/awair/pyramid.yml`][awair-yml]: one pyramid per device (`awair-{id}`), 6 `sum` metrics, tiers from raw (1 min) to 1 day.
- **Writes (Python):** per-device Lambdas rewrite the `raw/1d` tip shard in R2 every minute ([`lmbda/updater.py`][awair-updater]), through `pyrmts.storage.S3Storage` ([`pyramid/io.py`][awair-io]) and `pyrmts.invalidation` ([`pyramid/invalidate.py`][awair-inv]).
- **Cascade (CF Worker, cron):** [`cfw/cascade/src/`][awair-cascade] tiles coarser tiers from finer ones: `listExpectedShards`, `listMissingShards`, `loadInvalidations`, `pruneSpent` and `tileFromExisting` from `pyrmts`; `D1ShardIndex` and `r2Storage` from `pyrmts-cfw`.
- **Serve (CF Worker):** [`cfw/serve/src/index.ts`][awair-serve] serves `/q` and `/health` with `serveQuery` and `pyramidCover`.
- **Health page:** `pyrmts-react`'s `CoverTimeline` ([`www/src/components/HealthPage.tsx`][awair-health]) and shard omnibar ([`www/src/hooks/useShardSearch.ts`][awair-search]).

## [ctbk]

- **Configs:** [`configs/pyramids/`][ctbk-configs]:
  - `avail-v6`: station availability; a Lambda ticks every 5 min.
  - `smg-v1`: a daily Batch fill.
  - `rides-{start,end}`: content-hashed keys and an identity rollup; a monthly Batch run.
  - `rides-tl-fine-*`: the timelapse.
- **Builds (Python):** [`ctbk/pyramid_cascade/`][ctbk-cascade] (sources, rebuild, gc, fsck, Lambda exec) on `pyrmts-engine` (`compile_plan`, `build_local`, `TiledSource`, invalidation) and `pyrmts-ops` (`lambda_entry`, `run_rebuild`, `gc_sweep`). The engine image is [`gbfs/engine/Dockerfile`][ctbk-docker]. CI runs `pyrmts-ops d1 verify`.
- **API (CF Worker):** [`gbfs/api/src/`][ctbk-api] (e.g. [`rides_v1.ts`][ctbk-rides], [`avail_geo.ts`][ctbk-avail], [`health.ts`][ctbk-health]):
  - from `pyrmts`: `stitch`, `parquetBackend`;
  - from `pyrmts-cfw`: `r2Storage`, `D1ShardIndex`, `pyramidCover`;
  - from `pyrmts-geo`: `planGeoQueryFromInventory`, `vocabCover`.
- **Frontend:** `pyrmts-geo` in [`www/src/query/rides.ts`][ctbk-www].

## [nj-crashes]

- **API (CF Worker `crashes-cells-api`):** [`cells-api/src/cells.ts`][crashes-cells] uses `pyrmts-geo`'s S2 range math (`s2RangeForCell`, `mergeRanges`, `intersectRanges`, and the token / id / level / parent helpers) to turn cells into D1 `BETWEEN` ranges and to prune parquet row groups.
  - Its pyramid builder is its own (`njdot compute cells`), not `pyrmts-engine`.
  - It hasn't adopted the `pyrmts-geo` cover / planner half; see its `specs/pyrmts-geo-adoption.md`.
- **Publish (Python, branch `cells-labels`):** `njdot/cells_publish.py` uses `pyrmts.keys` and `pyrmts.storage.S3Storage` for content-hashed shard keys. Production runs this branch; it is not yet on `main`.

## [disky]

- **Static name index:** [`static_names.py`][disky-sn] and [`static_append.py`][disky-sa]. `pyrmts.intervals` builds each path's version intervals from daily scans, plans key ranges and appends each new scan. `pyrmts.runs` (`merge_sorted`, `merge_parquets`, with `MergeStats` logged) does the binary-counter tier merges and compactions. See [`specs/done/multiscan-out-of-core.md`](specs/done/multiscan-out-of-core.md).
- **Interval store:** [`interval_store.py`][disky-is], [`interval_append.py`][disky-ia]: `islands_sql`, `append_intervals`, `key_range_pieces`, `merge_parquets`.
- **Over-time index:** [`overtime.py`][disky-ot]: pyrmts types and monoids, `islands_sql`, and `pyrmts.multiscan_index`'s `multiscan_d1_ddl`. It moved out of `pyrmts-engine` in `f786ba8`; disky's bump to that (`38fa6b9d5` on `cloud`) dropped its `overtime` extra, and with it the engine and polars.
- **Site (CF Pages functions):** [`overTime.ts`][disky-ot-ts] (`seriesAcrossGroups`, `pyrmts-cfw`'s `MultiScanD1Index`) and [`agePyramid.ts`][disky-age] (`planQuery`).
- **Health page:** `pyrmts-react`'s `CoverTimeline` on `/health` ([`site/src/HealthPage.tsx`][disky-health]).

## Census, 2026-12-23

A snapshot; it goes stale.

At that date, pyrmts `main` was `810bd16` (Python unchanged since `7fea635`, 2026-12-03), and the latest JS dist was `f610f14`.

| User | Python pin | JS pin (dist) | Health | Size |
|---|---|---|---|---|
| awair | `bdafada` (08-14) | `e75c857`, `1d9c037` (Aug–Sep) | Data flowing; tips under a minute old. Intermittent `/q` 400s (`footer != PAR1`) are fixed in `810bd16`, which awair needs to pick up. | 1,510 indexed shards, ~147 MB, ~3.9M rows; 82% of indexed shards are superseded and never deleted |
| ctbk | `0e3a230` | api `01cb973`; cascade and www `55825c1` | CI green, data fresh | ~116 GB in R2 (rides 2 × 20.9 GB, smg 40.2 GB, avail ≥ 29.0 GB); D1 5.03 GB, with 86,352 superseded avail rows (Lambda GC off) |
| nj-crashes | none on `main` (branch: `0e3a230`) | `3bf5109` (08-28) | CI and daily updates green | 36 shards, 602 MB, 17.7M rows (5.47M crashes, 2001–2025) |
| disky | `7fea635` | `ad35ff8` (09-23) | CI green; deployments succeeding. cw's healthcheck flagged index lag 12-18…22 (not in pyrmts code). | gcs 16.2B suffix rows in 318 shards; cw 6.4B; m3 439M; r2 260M |

[awair]: https://github.com/runsascoded/awair
[awair-yml]: https://github.com/runsascoded/awair/blob/main/src/awair/pyramid.yml
[awair-updater]: https://github.com/runsascoded/awair/blob/main/src/awair/lmbda/updater.py
[awair-io]: https://github.com/runsascoded/awair/blob/main/src/awair/pyramid/io.py
[awair-inv]: https://github.com/runsascoded/awair/blob/main/src/awair/pyramid/invalidate.py
[awair-cascade]: https://github.com/runsascoded/awair/tree/main/cfw/cascade/src
[awair-serve]: https://github.com/runsascoded/awair/blob/main/cfw/serve/src/index.ts
[awair-health]: https://github.com/runsascoded/awair/blob/main/www/src/components/HealthPage.tsx
[awair-search]: https://github.com/runsascoded/awair/blob/main/www/src/hooks/useShardSearch.ts
[ctbk]: https://github.com/hudcostreets/ctbk.dev
[ctbk-configs]: https://github.com/hudcostreets/ctbk.dev/tree/main/configs/pyramids
[ctbk-cascade]: https://github.com/hudcostreets/ctbk.dev/tree/main/ctbk/pyramid_cascade
[ctbk-docker]: https://github.com/hudcostreets/ctbk.dev/blob/main/gbfs/engine/Dockerfile
[ctbk-api]: https://github.com/hudcostreets/ctbk.dev/tree/main/gbfs/api/src
[ctbk-rides]: https://github.com/hudcostreets/ctbk.dev/blob/main/gbfs/api/src/rides_v1.ts
[ctbk-avail]: https://github.com/hudcostreets/ctbk.dev/blob/main/gbfs/api/src/avail_geo.ts
[ctbk-health]: https://github.com/hudcostreets/ctbk.dev/blob/main/gbfs/api/src/health.ts
[ctbk-www]: https://github.com/hudcostreets/ctbk.dev/blob/main/www/src/query/rides.ts
[nj-crashes]: https://github.com/hudcostreets/nj-crashes
[crashes-cells]: https://github.com/hudcostreets/nj-crashes/blob/main/cells-api/src/cells.ts
[disky]: https://github.com/runsascoded/disky
[disky-sn]: https://github.com/runsascoded/disky/blob/cloud/cloud/src/dt_cloud/static_names.py
[disky-sa]: https://github.com/runsascoded/disky/blob/cloud/cloud/src/dt_cloud/static_append.py
[disky-is]: https://github.com/runsascoded/disky/blob/cloud/cloud/src/dt_cloud/interval_store.py
[disky-ia]: https://github.com/runsascoded/disky/blob/cloud/cloud/src/dt_cloud/interval_append.py
[disky-ot]: https://github.com/runsascoded/disky/blob/cloud/cloud/src/dt_cloud/overtime.py
[disky-ot-ts]: https://github.com/runsascoded/disky/blob/cloud/site/functions/_lib/overTime.ts
[disky-age]: https://github.com/runsascoded/disky/blob/cloud/site/functions/_lib/agePyramid.ts
[disky-health]: https://github.com/runsascoded/disky/blob/cloud/site/src/HealthPage.tsx
