# `pyrmts`

> Multi-scale timeseries pyramids.

Pre-compute (shard × bin)-tier aggregates of time-series data once; serve any range × bin-budget query in O(log) bins from edge.

Polyglot: Python for the build side (`python/`), TypeScript for the serve + frontend (`js/`). Shared YAML schema constructs the same data model on both sides.

## Status

| | Side | Status |
|---|---|---|
| **`pyrmts`** core | TS + Python | shipping — used by awair, ctbk, nj-crashes and disky; see [`USERS.md`](./USERS.md) |
| **`pyrmts-cfw`** | TS | shipping — CFW serve handler |
| **`pyrmts-geo`** | TS | shipping — `s2Index` is the backend; see [`js/packages/pyrmts-geo/README.md`](./js/packages/pyrmts-geo/README.md) |
| **`pyrmts-engine`** | Python | shipping — build/fill engine, parallel window executor, Batch packaging |
| **`pyrmts-ops`** | Python | shipping — fan-out rebuild driver, GC, Lambda deployer |
| **`pyrmts-react`** | TS | shipping — health/cover React components, used by awair and disky |

See [`SPEC.md`](./SPEC.md) for the original design + the four consumer projects.

## Layout

```
python/         # uv workspace
├── pyrmts/         PyPI: pyrmts         — writer, CLI, core types
├── pyrmts_engine/  PyPI: pyrmts-engine  — build/fill engine, window executor
└── pyrmts_ops/     PyPI: pyrmts-ops     — rebuild driver, GC, deployers

js/             # pnpm workspace
└── packages/
    ├── pyrmts/         npm: pyrmts         — planner, types, FE hook
    ├── pyrmts-cfw/     npm: pyrmts-cfw     — CFW serving helpers
    ├── pyrmts-geo/     npm: pyrmts-geo     — spatial extension (S2)
    └── pyrmts-react/   npm: pyrmts-react   — health/cover components
```

## Spatial backends (`pyrmts-geo`)

- **`s2Index`** — the backend. S2 quadtree (branching 4), exact lineage, optimal `minimalCover` DP. Built on [`s2js`](https://github.com/missinglink/s2js); Cloudflare-Workers compatible.
- **`h3Index`** — **test-only**, not exported. It survives as the second implementation the conformance suite runs the `SpatialIndex` contract against, which is what keeps the interface from collapsing into "whatever S2 does". H3 is not a serving backend: Boundary-Triangle mismatches affect ~7% of points at each level transition, so exact multi-resolution aggregation is unachievable on it.

Used by [ctbk](https://github.com/hudcostreets/ctbk.dev) (geo query planning and covers for rides and availability) and [nj-crashes](https://github.com/hudcostreets/nj-crashes) (S2 cell-id range math only, which it contributed as `s2-range.ts`; adopting the cover/planner half is specced in its `specs/pyrmts-geo-adoption.md`). See [`USERS.md`](./USERS.md).

## Consume from npm dist branch

`pyrmts`, `pyrmts-cfw`, `pyrmts-geo`, and `pyrmts-react` publish to the `dist` branch via a [GHA workflow](./.github/workflows/build-dist.yml) on every push to `main`. Add the ones you use to your `package.json`, all pinned to the same dist-branch commit SHA:

```json
{
  "dependencies": {
    "pyrmts": "github:runsascoded/pyrmts#<sha>&path:/js/packages/pyrmts",
    "pyrmts-cfw": "github:runsascoded/pyrmts#<sha>&path:/js/packages/pyrmts-cfw",
    "pyrmts-geo": "github:runsascoded/pyrmts#<sha>&path:/js/packages/pyrmts-geo",
    "pyrmts-react": "github:runsascoded/pyrmts#<sha>&path:/js/packages/pyrmts-react"
  }
}
```

`pyrmts-cfw`, `pyrmts-geo` and `pyrmts-react` take `pyrmts` as a peer dependency, so list `pyrmts` too: they use your copy, and there's only one.
