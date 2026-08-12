/**
 * config/pubmatic-columns.js
 *
 * Single source of truth for the Pubmatic data layer.
 *
 * Two things live here:
 *   1. COLUMNS  — every column we ever touch in ctv_agg_data, with type and role.
 *   2. SNAPSHOT — the exact SELECT used by the daily cron to build the Redis day-key.
 *
 * If we ever need a new column in any query, add it here first, then use it.
 * The snapshot query drives what ends up in Redis — keep it in sync with STORED_FIELDS.
 */

// ── ClickHouse source ─────────────────────────────────────────────────────────

const TABLE = 'ctv_agg_data';

/**
 * Every column in ctv_agg_data that our queries reference.
 *
 * roles:
 *   dimension  — used in GROUP BY / filter (keeps granularity when grouping)
 *   metric     — numeric column that gets aggregated (SUM, uniq, etc.)
 *   attribute  — descriptive field fetched with any() for display only
 *
 * note: `date` is a filter column — it becomes the Redis key suffix, not stored per row.
 */
const COLUMNS = {
  appid:           { ch: 'appid',           type: 'String',        role: 'dimension',  desc: 'App bundle ID or URL' },
  matchedby:       { ch: 'matchedby',       type: 'String',        role: 'dimension',  desc: 'Match type: PB_C | PB_G | PB_S | PB_TS | PB_CAT — empty string = unmatched' },
  region:          { ch: 'region',          type: 'String',        role: 'dimension',  desc: 'Region code — used as a filter on all queries' },
  hour:            { ch: 'hour',            type: 'Int32',         role: 'dimension',  desc: 'Hour of day (0–23) — used for hourly trend grouping' },
  content_id:      { ch: 'content_id',      type: 'String',        role: 'dimension',  desc: 'Content identifier — used for uniq() counts and content drill-down queries' },
  total_count:     { ch: 'total_count',     type: 'UInt64',        role: 'metric',     desc: 'Raw request count for this row — always aggregated with SUM()' },
  content_title:   { ch: 'content_title',   type: 'String',        role: 'attribute',  desc: 'Human-readable title — fetched with any() for display in content rows' },
  content_series:  { ch: 'content_series',  type: 'String',        role: 'attribute',  desc: 'Series name — fetched with any() for display in content rows' },
  content_season:  { ch: 'content_season',  type: 'String',        role: 'attribute',  desc: 'Season — fetched with any() for display in content rows' },
  content_episode: { ch: 'content_episode', type: 'String',        role: 'attribute',  desc: 'Episode — fetched with any() for display in content rows' },
  categories:      { ch: 'categories',      type: 'Array(String)', role: 'attribute',  desc: 'Segment tag array — rendered as comma-separated string' },
};


// ── Redis snapshot ─────────────────────────────────────────────────────────────

/**
 * Stored row shape (what each element in the decompressed JSON array looks like):
 *   { appid, matchedby, region, total, distinct_cids }
 *
 * Storage: the JSON array is gzip-compressed then base64-encoded before storing in Redis.
 * This keeps each day-key to ~300–500 KB regardless of region expansion.
 *
 * Covers these service queries from Redis:
 *   - getPubmaticEnrichmentBreakdown    (appid, matchedby, total — filter by region)
 *   - getPubmaticMatchbyBreakdown       (matchedby, appid, total — filter by region)
 *   - getPubmaticDistinctAppids         (appid, total — filter by region)
 *   - getPubmaticKpiSummary             (all fields + distinct_cids for content counts)
 *   - getCtvTotalAgg / getCtvFailedAgg  (derived from appid + matchedby + total + region)
 *
 * NOT covered (still hits ClickHouse — need content_id granularity or hour dimension):
 *   - getFailedContentRowsByUrls / getServedContentRowsByUrls
 *   - getPubmaticDistinctContentIdsByAppids
 *   - getPubmaticContentGap
 *   - Hourly trend queries
 */
const STORED_FIELDS = ['appid', 'matchedby', 'region', 'is_iris', 'total', 'distinct_cids'];

/**
 * The SELECT the snapshot script runs for each missing day.
 * Grouped by (appid, matchedby, region, is_iris) — is_iris splits each combo
 * so IRIS/NON-IRIS filtering (see irisCond in pubmaticStats.repo.js — must
 * stay the identical predicate) can be answered straight from Redis instead
 * of a live ClickHouse query.
 */
const SNAPSHOT_QUERY = (date) => `
  SELECT
    appid,
    matchedby,
    region,
    content_id ILIKE '%iris%' AS is_iris,
    SUM(total_count)  AS total,
    uniq(content_id)  AS distinct_cids
  FROM ${TABLE}
  WHERE date = '${date}'
  GROUP BY appid, matchedby, region, is_iris
`;

/** PB_* matchedby taxonomy — single source of truth, shared by services/failure-queue.js and the snapshot scripts (which precompute the matchby-breakdown Redis key). Keep in sync with the FE's own copy in dashboard-2/pubmatic-matchby/pubmatic-matchby.component.ts (backend matchLabel wins in the UI when present — see CLAUDE.md). */
const MATCHBY_LABELS = { PB_C: 'ContentId', PB_U: 'URL', PB_TS: 'Title & Series', PB_S: 'Series', PB_CAT: 'Category', PB_G: 'Genre', PB_DS: 'Domain Slug', PB_D: 'Domain', PB_R: 'Rating' };
const MATCHBY_ORDER  = ['PB_C', 'PB_U', 'PB_TS', 'PB_S', 'PB_CAT', 'PB_G', 'PB_DS', 'PB_D', 'PB_R'];


/**
 * Lightweight summary query — stores 4 scalar values per day.
 * Used for totalRows, servedRows (additive across days),
 * and per-day distinct content ID counts.
 *
 * Note: distinct content ID counts ARE NOT additive across days
 * (same ID can appear on multiple days). The service uses these
 * per-day values only for single-day views; multi-day unique counts
 * come from a single ClickHouse uniq() query.
 */
const SUMMARY_QUERY = (date) => `
  SELECT
    region,
    COUNT(*)                                               AS total_rows,
    COUNTIf(matchedby != '' AND matchedby IS NOT NULL)     AS served_rows
  FROM ${TABLE}
  WHERE date = '${date}'
  GROUP BY region
`;


// ── Redis key structure ───────────────────────────────────────────────────────

const REDIS = {
  /** One key per day: ctv:pubmatic:day:2026-06-15 → gzip+base64 JSON array of STORED_FIELDS rows */
  dayKey:     (date) => `ctv:pubmatic:day:${date}`,

  /** One key per day: ctv:pubmatic:summary:2026-06-15 → JSON object keyed by region: { "us-east-1": { total_rows, served_rows }, ... } */
  summaryKey: (date) => `ctv:pubmatic:summary:${date}`,

  /**
   * One key per day: ctv:pubmatic:matchby:2026-06-15 → plain JSON (no gzip — a
   * few KB), precomputed at snapshot time so the Matchby Daily table never
   * needs to decompress+iterate the full day-key row array on read.
   * Shape: { [region|'all']: { [contentIdType]: <breakdown> } }, where
   * <breakdown> is { total, matched, unmatched, matchedPct, unmatchedPct,
   * categories[], platforms[] } — see utils/matchby-breakdown.js.
   */
  matchbyKey: (date) => `ctv:pubmatic:matchby:${date}`,

  /** Sorted set index of all stored dates — for cheap range lookups */
  daysIndex:  'ctv:pubmatic:days',

  /** 90-day TTL — keys auto-expire to maintain a rolling window */
  ttl:        90 * 24 * 60 * 60,

  /** How many days back to maintain */
  retention:  90,
};


module.exports = { TABLE, COLUMNS, SNAPSHOT_QUERY, SUMMARY_QUERY, STORED_FIELDS, REDIS, MATCHBY_LABELS, MATCHBY_ORDER };
