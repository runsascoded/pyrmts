// HTTP handler that ties planQuery + fetchSegmentRows + stitch behind a CFW
// fetch endpoint. Consumers wire it into their worker's `fetch` export.
//
// Query params:
//   from         ISO-8601 instant (required for time-axis pyramids)
//   to           ISO-8601 instant (required)
//   bin_budget   max output bins (default 1024)
//   <dim>=<v>    one per pyramid dim used in the key template
//
// Watermarks aren't a query param — they're consumer-supplied (this worker
// knows where its raw shards end). Pass a `watermarks` callback to compute
// them lazily on each request, or precompute and pass the map directly.

import {
  FooterTooLarge,
  planQuery,
  planQueryFromIndex,
  stitch,
  type Pyramid,
  type ShardIndex,
  type SmoothingSpec,
  type SmoothMode,
} from 'pyrmts'

export interface ServeOptions {
  pyramid: Pyramid
  request: Request
  // Pyramid name used to fetch the inventory from `shardIndex.listShards`.
  // Required when `shardIndex` is set. Matches the string the writer
  // records shards under.
  pyramidName?: string
  // Min-cover-aware planning: when set, `serveQuery` plans with
  // `planQueryFromIndex` (`listShardsForPlan`, then
  // `planQueryFromInventory`) instead of `planQuery`. Use for pyramids
  // maintained under min-cover semantics (rungs get superseded by larger
  // consolidations and never materialize their "last constituent").
  // Without this, planning uses the ladder × watermark grid and can
  // synthesize keys for tiles that don't exist.
  //
  // Watermarks (`watermarks` below) are still consulted for freshness
  // gates (`authoritativeEnd`, `earliestPerShard`), and their keys bound
  // the listing's row lengths (`ListShardsFilter.maxPeriodMs`).
  shardIndex?: ShardIndex
  // Per-tier latest-complete-bin instants. Missing tiers default to "complete
  // through `to`" (see planQuery semantics).
  watermarks?:
    | Record<string, Date>
    | ((req: Request) => Promise<Record<string, Date>> | Record<string, Date>)
  // Per-tier earliest-available-bin instants. Missing tiers default to "data
  // available since the beginning of time" (no clamp). Useful for pyramids
  // with heterogeneous dim coverage — e.g. some devices started reporting
  // later, so shards for older periods don't exist.
  earliestWatermarks?:
    | Record<string, Date>
    | ((req: Request) => Promise<Record<string, Date>> | Record<string, Date>)
  // Per-(tier, shardDur) earliest-available-bin instants, keyed
  // `${tier}@${shardDur}` (uniform across the per-tier shard ladder).
  // Per-entry gate that doesn't propagate up the tier ladder — use for
  // shard durations with forward-only coverage (e.g. a cascading cron
  // started writing on a deploy date). See
  // `specs/done/unified-shard-ladder.md`.
  earliestPerShard?:
    | Record<string, Date>
    | ((req: Request) => Promise<Record<string, Date>> | Record<string, Date>)
  // Treat missing shard objects as empty instead of erroring. Pair with
  // `earliestWatermarks` for the cleanest behavior: earliest watermarks
  // skip planning shards that shouldn't exist; tolerate404 catches the
  // residual misses (e.g. a shard the writer hasn't flushed yet).
  tolerateMissingShards?: boolean
  // The Worker's `ctx.waitUntil`, handed to the storage backend so background
  // work (a row-group index fill, see `parquetBackend`'s `rowGroupIndex`)
  // outlives the response instead of delaying it.
  waitUntil?: (promise: Promise<unknown>) => void
  // Add `access-control-allow-origin: *` to responses.
  cors?: boolean
  // `Retry-After` seconds on the 503 a request gets when a shard's footer is
  // over the backend's `maxFooterBytes` and the shard isn't in the row-group
  // index (`FooterTooLarge`; the index's `onError` sees it as
  // `'footer-too-large'`). Default 60.
  footerRetryAfterSeconds?: number
}

export async function serveQuery(opts: ServeOptions): Promise<Response> {
  const { pyramid, request, cors } = opts
  const url = new URL(request.url)

  const from = parseInstant(url.searchParams.get('from'))
  const to = parseInstant(url.searchParams.get('to'))
  if (from === null || to === null) {
    return errorResponse(400, 'from and to query params required (ISO-8601)', cors)
  }

  const binBudgetRaw = url.searchParams.get('bin_budget')
  const binBudget = binBudgetRaw === null ? 1024 : Number.parseInt(binBudgetRaw, 10)
  if (!Number.isFinite(binBudget) || binBudget <= 0) {
    return errorResponse(400, `invalid bin_budget '${binBudgetRaw}'`, cors)
  }

  const filter: Record<string, string> = {}
  for (const dim of pyramid.dims) {
    const v = url.searchParams.get(dim.name)
    if (v !== null) filter[dim.name] = v
  }

  let smoothing: SmoothingSpec | undefined
  try {
    smoothing = parseSmoothing(url.searchParams.get('smooth'))
  } catch (err) {
    return errorResponse(400, (err as Error).message, cors)
  }
  const smoothModeRaw = url.searchParams.get('smooth_mode')
  if (smoothModeRaw !== null && smoothModeRaw !== 'centered' && smoothModeRaw !== 'trailing') {
    return errorResponse(400, `invalid smooth_mode '${smoothModeRaw}' (centered|trailing)`, cors)
  }
  const smoothMode: SmoothMode | undefined = smoothModeRaw === null ? undefined : smoothModeRaw

  const watermarks = await resolveWatermarks(opts.watermarks, request)
  const earliestWatermarks = await resolveWatermarks(opts.earliestWatermarks, request)
  const earliestPerShard = await resolveWatermarks(opts.earliestPerShard, request)

  let result: { records: unknown[]; plan: unknown }
  try {
    const planInput = {
      range: { from, to },
      binBudget,
      watermarks,
      earliestWatermarks,
      earliestPerShard,
      filter,
      ...(smoothing !== undefined ? { smoothing } : {}),
      ...(smoothMode !== undefined ? { smoothMode } : {}),
    }
    let plan
    if (opts.shardIndex !== undefined) {
      if (opts.pyramidName === undefined) {
        throw new Error('serveQuery: pyramidName is required when shardIndex is set')
      }
      plan = await planQueryFromIndex(pyramid, planInput, opts.shardIndex, opts.pyramidName)
    } else {
      plan = planQuery(pyramid, planInput)
    }
    const shardRows = await Promise.all(
      plan.segments.map(seg => pyramid.storage.fetchSegment(seg, {
        binCol: pyramid.binCol,
        range: { from: seg.from, to: seg.to },
        ...(opts.tolerateMissingShards !== undefined ? { tolerate404: opts.tolerateMissingShards } : {}),
        ...(opts.waitUntil !== undefined ? { waitUntil: opts.waitUntil } : {}),
      })),
    )
    const records = stitch({ pyramid, plan, shardRows })
    result = {
      records,
      plan: {
        ...(plan.outputTier !== undefined ? { outputTier: plan.outputTier.name } : {}),
        outputBin: plan.outputBin,
        authoritativeEnd: plan.authoritativeEnd?.toISOString() ?? null,
        smoothing: plan.smoothing,
        segments: plan.segments.map(s => ({
          tier: s.shardTier.name,
          shardDur: s.shardDur,
          from: s.from.toISOString(),
          to: s.to.toISOString(),
          reaggregate: s.reaggregate,
          keys: s.keys,
        })),
      },
    }
  } catch (err) {
    if (err instanceof FooterTooLarge) {
      // Not the request's fault: a shard that should have been indexed when
      // it was written wasn't. Retryable once a backfill indexes it.
      const res = errorResponse(503, err.message, cors)
      res.headers.set('retry-after', String(opts.footerRetryAfterSeconds ?? 60))
      return res
    }
    const msg = err instanceof Error ? err.message : String(err)
    return errorResponse(400, msg, cors)
  }

  return jsonResponse(200, result, cors)
}

function parseInstant(s: string | null): Date | null {
  if (s === null) return null
  const t = new Date(s)
  return Number.isNaN(t.getTime()) ? null : t
}

// Parses `?smooth=` query param into a SmoothingSpec.
//   null       → undefined (no smoothing)
//   "auto"     → { auto: true }
//   "auto<N>"  → { auto: true, multiplier: N }
//   "<dur>"    → that Duration literal (e.g. "4h", "30min")
const AUTO_RE = /^auto(\d+)?$/
const DURATION_RE = /^\d+(min|h|d|mo|y)$/
function parseSmoothing(raw: string | null): SmoothingSpec | undefined {
  if (raw === null) return undefined
  const autoMatch = AUTO_RE.exec(raw)
  if (autoMatch) {
    if (autoMatch[1] === undefined) return { auto: true }
    return { auto: true, multiplier: Number.parseInt(autoMatch[1], 10) }
  }
  if (!DURATION_RE.test(raw)) {
    throw new Error(`invalid smooth '${raw}' (expected Duration like '4h' or 'auto[N]')`)
  }
  return raw as SmoothingSpec
}

async function resolveWatermarks(
  src:
    | ServeOptions['watermarks']
    | ServeOptions['earliestWatermarks']
    | ServeOptions['earliestPerShard'],
  request: Request,
): Promise<Record<string, Date>> {
  if (src === undefined) return {}
  if (typeof src === 'function') {
    return await src(request)
  }
  return src
}

function jsonResponse(status: number, body: unknown, cors?: boolean): Response {
  const headers: Record<string, string> = { 'content-type': 'application/json' }
  if (cors) headers['access-control-allow-origin'] = '*'
  return new Response(JSON.stringify(body), { status, headers })
}

function errorResponse(status: number, message: string, cors?: boolean): Response {
  return jsonResponse(status, { error: message }, cors)
}
