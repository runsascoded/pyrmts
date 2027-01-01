# `pyrmts-react`: shared health-page React components (cover timeline, shard tooltips/click-through, omnibar shard search)

## Motivation

ctbk and awair now each hand-roll the same health-page UI over `pyrmts-cfw.health.pyramidCover` output:

- **Cover timeline**: per-tier SVG bars, one rect per min-cover slot, colored by `present | pending | missing` (ctbk: `www/src/pages/Health.tsx` cover bar; awair: `www/src/components/TierTimeline.tsx`).
- **Shard tooltips**: hover metadata per slot (ctbk: `ShardTip` with lazy parquet-footer reads; awair: single shared `@floating-ui/react` tooltip re-anchored to the hovered rect).
- **File-tree click-through**: present slots deep-link to an `@rdub/file-tree` browser at `/files/<r2-key>` (ctbk: `<Link to={`/files/${s.key}`}>` wrappers; awair: `onClick` → `location.assign`). Both mount `createHandlers(R2Store(bucket, {prefixes}))` worker-side and `<FileTree store={HttpStore(...)}>` client-side.
- **Omnibar shard search** (awair only, new): `use-kbd` `useOmnibarEndpoint` sync filter over every present shard key (from `covers` segments + live raw tips), entries `href`-linking into `/files/*`. ⌘K → "gym m3 32d" → open that shard in the parquet viewer. ctbk has no equivalent yet — this is the piece it would gain for free.

Every future pyrmts consumer will want all four. Extract the React pieces into a new `js/packages/pyrmts-react` package so a health page gets them by composition instead of copy-paste.

## Reference implementation

awair, as of awair@d8539c4 (see `www/src/components/TierTimeline.tsx`, `www/src/hooks/useShardSearch.ts`, `www/src/components/ShardOmnibar.tsx`, `www/src/components/FilesPage.tsx`, `cfw/serve/src/index.ts` `/files/` mount). Notable choices worth carrying over:

- **One floating tooltip per timeline, not per rect**: a single `useFloating` instance whose reference is re-anchored via `refs.setReference(e.currentTarget)` on `pointerenter`. A per-rect `<Tooltip>` wrapper would mount hundreds of hook instances per timeline.
- **Segments straight from `PyramidCoverSegment[]`**: `start`/`end` ISO parse → x-scale over `[genesis - 2% pad, now]`; per-shard slots (not coalesced) so rung/tile boundaries render as strokes.
- **Live-tip overlay**: streaming-tip consumers (Lambda-style writers that bypass the shard registry) pass unregistered-but-present tip segments separately (awair: `rawTip` prop, drawn dimmer). The cover math shouldn't know about them; the renderer should.
- **Omnibar entries**: `label` = `${deviceName} · ${tier}/${shardDur} · ${startDay}`, `description` = full key, `href` = `hrefFor(key)`; multi-term AND filter over `label + key` lowercased; sync `filter` endpoint (instant, no debounce), `pagination: 'scroll'`.

## Proposed package: `js/packages/pyrmts-react`

Peer deps: `react`, `@floating-ui/react`. `use-kbd` must NOT be a dep of the core — omnibar helpers live in a subpath export so consumers without use-kbd don't pull it:

- `pyrmts-react` (core):
  - `<CoverTimeline tiers={PyramidTierCoverStatus[]} genesis now extraTips? hrefFor?={(key) => string} onShardClick? />` — the SVG cover bars + shared floating tooltip. When `hrefFor` is set, keyed slots get `cursor: pointer` + navigation; tooltip appends a "click to browse" hint.
  - `coverageWindow(genesisMs, nowMs)` — left-pad helper.
  - A small default stylesheet (`pyrmts-react/styles.css`) with the status colors as CSS vars so consumers can retheme (`--pyrmts-present`, `--pyrmts-pending`, `--pyrmts-missing`, `--pyrmts-tip`).
- `pyrmts-react/kbd` (requires `use-kbd` peer):
  - `useShardOmnibarEndpoint(covers: PyramidCoverStatus[], opts: { hrefFor: (key: string) => string; deviceName?: (pyramidName: string) => string; extraEntries?; group?; id? })` — registers the sync endpoint described above.

Types come from `pyrmts-cfw` (`PyramidCoverStatus` etc.) — either import them as a dep or (better, to keep pyrmts-react worker-free) move the pure cover-status *types* into `pyrmts` (or a shared types module) that both `pyrmts-cfw` and `pyrmts-react` re-export. TBD at impl time; don't duplicate the interfaces.

Out of scope: `@rdub/file-tree` stays an independent generic package (it has no pyrmts knowledge); the coupling is only the `hrefFor` convention (`/files/<key>`). The worker-side `/files` mount is 5 lines of consumer code and doesn't need wrapping.

## Adoption

1. Implement `pyrmts-react`, port awair's components into it ≈verbatim (they were written prop-injected for this).
2. awair: replace local `TierTimeline` + `useShardSearch` with the package; keep `ShardOmnibar`/`FilesPage` as thin app wiring.
3. ctbk: swap the hand-rolled Health.tsx cover bar for `<CoverTimeline>`; add `useShardOmnibarEndpoint` (net-new capability there).

---

## Status (2026-08-16, pyrmts session)

Implemented; JS suite green (486 vitest, +9 for this package; `tsc -b` clean across all 4 packages).

- **Types**: took the spec's preferred option — pure cover-status shapes (`PyramidCoverRung`/`Segment`/`TierCoverStatus`/`CoverStatus`) moved to `pyrmts` core (`cover-status.ts`), exported from its index; `pyrmts-cfw/health.ts` imports + re-exports them (no BC break for existing importers). `pyrmts-react` depends only on `pyrmts` — worker-free.
- **`js/packages/pyrmts-react`**: peer deps `react >=18` + `@floating-ui/react >=0.27`; `use-kbd >=0.12` optional peer used only by the `pyrmts-react/kbd` subpath. Exports `.`, `./kbd`, `./styles.css`.
- **`<CoverTimeline>`** (`cover-timeline.tsx`): awair's `TierTimeline` ported ≈verbatim, generalized per spec — `rawTip` → `extraTips?: ExtraTip[]` (each targets a `tier` row, optional `label` defaults to `'live tip'`); hard-coded `/files/` → `hrefFor?` (adds `cursor: pointer` + `location.assign` navigation + "click to browse" hint only when set); `onShardClick?` overrides the navigation. `coverageWindow` + a newly-extracted pure `monthGridlines` exported alongside.
- **`pyrmts-react/kbd`**: `useShardOmnibarEndpoint(covers, {hrefFor, pyramidLabel?, extraEntries?, group?, id?})` — sync filter endpoint, multi-term AND, `pagination: 'scroll'`, per the awair reference. Deviation: spec's `deviceName?` opt is named **`pyramidLabel`** (device naming is awair-specific; it maps registry pyramid name → display label, same call shape). Live-tip entries arrive via `extraEntries` (the cover doesn't know about unregistered tips). Pure helpers `shardSearchEntries`/`filterShardEntries` live in `shard-search.ts` (React- and use-kbd-free), re-exported from both `.` and `./kbd`, and unit-tested directly.
- **`styles.css`**: awair's SCSS flattened; status colors via `--pyrmts-present`/`--pyrmts-pending`/`--pyrmts-missing`/`--pyrmts-tip` (+ `--pyrmts-now` and neutral `--pyrmts-*` theme vars), all with awair's values as fallbacks. Class names kept (`tier-timeline`, `tt-*`) so awair's swap is a drop-in.
- **build-dist**: workflow now packs `pyrmts-react` alongside the other three.
- Tests are pure-logic only (`coverageWindow`, `monthGridlines`, `shardSearchEntries`, `filterShardEntries`) — the repo has no DOM test infra; component rendering gets verified visually at adoption (steps 2–3, awair/ctbk side).

Stays in `specs/` until awair (step 2) and ctbk (step 3) adopt.

### Re-pin SHAs (for awair + ctbk)

- `main`: `b518d855db435e862f227458fae56d37a18c3328`
- `dist`: `a4aa2d2` — now packs 4 packages; `pyrmts-react` at `https://github.com/runsascoded/pyrmts#a4aa2d2&path:/js/packages/pyrmts-react`

## ctbk's adoption asks (2027-01-01)

awair adopted (step 2; its `www` pins `pyrmts` and `pyrmts-react` at `e75c857`). ctbk held its swap until `<CoverTimeline>` could show what its own `ShardTip` does. All three asks landed with this section:

1. **`tipExtra?: (seg, tier) => ReactNode`**: extra tooltip rows for a cover slot, under the default rows and above its key; not called for `extraTips`. `CoverTimeline` is generic over the tier shape, so fields a consumer adds to segments (ctbk's R2 `bytes`) reach `tipExtra` typed. It's called during render, so hooks (ctbk's lazy footer read for row and row-group counts) go in a component the callback returns. The default rows also gained an exact bin count (`binsInRange`, calendar units included), which ctbk computed itself.
2. **Sub-day precision**: spans, `buildableAt`, `uploaded` and omnibar labels print at the coarsest precision that shows every instant exactly (`fmtInstants` / `fmtSpan`). Whole-day slots still read `2026-07-01 → 2026-08-01`; dust slots read `2027-01-01 00:00 → 2027-01-01 01:00 UTC` instead of `2027-01-01 → 2027-01-01`. A label's start uses its slot's precision, so a 1h slot at midnight reads `00:00` like its neighbors.
3. **`pyrmts` is a peer dependency** of `pyrmts-react`, `pyrmts-cfw` and `pyrmts-geo`, plus a `workspace:*` devDependency to build here. `build-dist.yml` used to rewrite the regular dependency to `#dist`, a floating ref, so a consumer pinning both got a second copy at whatever dist was current when it installed: ctbk's `www` lockfile has `pyrmts@55825c1` beside `pyrmts@01cb973` (via `pyrmts-geo`), each with a different hyparquet. The workflow now fails if a package gains a `workspace:` regular dependency. Consumers list `pyrmts` themselves, at the same SHA; every known one already does. Checked by packing the three packages into a scratch consumer: one `pyrmts`, linked from both dependents.
4. **Tooltip key and hint colors** (ctbk's follow-up after adopting at `537576d`): `.tt-tooltip-key` and `.tt-tooltip-hint` had fixed light grays (`#cbd5e1`, `#94a3b8`), nearly invisible on a light `--pyrmts-tooltip-bg`. They now default to `--pyrmts-tooltip-fg` at 80% and 60% (`color-mix`), with `--pyrmts-tooltip-key` / `--pyrmts-tooltip-hint` to override. It's a color, not `opacity`, so awair's and disky's own colors on those classes come through unchanged. Checked in headless Chromium (computed colors for the default, a light theme, the vars, and class overrides) and through Lightning CSS, which leaves the `color-mix(var(…))` as written.

Tests: `CoverTip` (the tooltip body, now its own component) rendered with `react-dom/server` and compared as exact markup; `coverTipState` bin counts; the formatters; dust labels in `shardSearchEntries`. Ten mutations (extra rows after the key, or called for `extraTips`, or dropped; day-only, seconds-only and per-instant precision; no `UTC`; labels from the start alone; no bins row; bins for non-Duration bins) are all caught. A scratch `.tsx` checked the generic inference: `seg.bytes` types when `tiers` carries it and is an error when it doesn't.

## Final state (2027-01-01)

All three adoption steps are done. pyrmts `main` is `12a6fb6`, dist `79617a7`.

- **awair** (step 2): `www` pins `pyrmts` and `pyrmts-react` at `e75c857`.
- **ctbk** (step 3): ctbk `9d009eaa`, live on ctbk.dev. `/health` draws its cover bars with `CoverTimeline` and registers `useShardOmnibarEndpoint`; `www` pins `pyrmts`, `pyrmts-geo` and `pyrmts-react` at `79617a7`, and its lockfile holds one `pyrmts`. No ctbk-side tooltip color overrides remain. `gbfs/api` and `gbfs/cascade` move to the same SHA at their next bump.
- **disky** (not in the original plan): `site` uses `pyrmts-react` too, pinned at `ad35ff8`.

Consumers pinned before `537576d` still get a second `pyrmts` through the old floating `#dist` dependency: awair `www` (`pyrmts@7b19869` beside `e75c857`), disky `site` (`01cb973` beside `ad35ff8`) and crashes `cells-api` (`01cb973` beside `3bf5109`, via `pyrmts-geo`). Each goes away when that consumer repins all its pyrmts packages to one SHA at or after `537576d`.
