/**
 * config/ttd-columns.js
 *
 * Single source of truth for the TTD Redis data layer.
 *
 * Stored row shape per day key:
 *   { url, matchedby, success, region, total }
 *
 * Covers from Redis:
 *   - KPI summary (totalHits, failed, served, successRate, period comparison)
 *   - By-platform breakdown (group by url → map to platform name)
 *   - Matchedby breakdown (group by matchedby + success)
 *   - Daily trend (one key per day → iterate)
 *
 * NOT covered (still hits ClickHouse):
 *   - Hourly trend (needs timestamp/hour granularity)
 *   - Content-level detail rows (needs contentid, title, series)
 *   - Segment rankings (needs arrayJoin on segment column)
 *   - CSV export
 */

const TABLE = 'ctv_stats';

/**
 * The SELECT the snapshot script runs for each missing day.
 * Grouped by (url, matchedby, success, region) — right granularity for
 * all dashboard aggregations without storing content-level detail.
 */
const SNAPSHOT_QUERY = (date) => `
  SELECT
    url,
    matchedby,
    success,
    region,
    SUM(total) AS total
  FROM ${TABLE}
  WHERE date = '${date}'
    AND NOT startsWith(contentid, 'iris')
  GROUP BY url, matchedby, success, region
`;

const STORED_FIELDS = ['url', 'matchedby', 'success', 'region', 'total'];

/** TTD matchedby taxonomy — single source of truth, shared by services/failure-queue.js and scripts/ttd-snapshot.js. matchedby values here are the bare category code; ctv_stats' actual matchedby column is composite `<Category>_<Platform>` and must be split before matching against this list (see extractCategory usage in utils/matchby-breakdown.js). */
const TTD_MATCHBY_LABELS = { C: 'ContentId', CG: 'Channel Genre', S: 'Series', G: 'Genre' };
const TTD_MATCHBY_ORDER  = ['C', 'S', 'CG', 'G'];

/**
 * Lightweight summary query — stores unique content ID counts per day.
 * Note: distinct_cids is NOT additive across days (same contentid may appear
 * on multiple days), so multi-day unique counts are an approximation.
 */
const SUMMARY_QUERY = (date) => `
  SELECT
    uniq(contentid)                                                              AS distinct_cids,
    uniqIf(contentid, success > 0 AND matchedby != '' AND matchedby IS NOT NULL) AS served_distinct_cids
  FROM ${TABLE}
  WHERE date = '${date}'
    AND NOT startsWith(contentid, 'iris')
`;

// ── Redis key structure ───────────────────────────────────────────────────────

const REDIS = {
  /** One key per day: ctv:ttd:day:2026-06-15 → gzip+base64 JSON array of STORED_FIELDS rows */
  dayKey: (date) => `ctv:ttd:day:${date}`,

  /** One key per day: ctv:ttd:summary:2026-06-15 → plain JSON { distinct_cids, served_distinct_cids } */
  summaryKey: (date) => `ctv:ttd:summary:${date}`,

  /**
   * One key per day: ctv:ttd:matchby:2026-06-15 → plain JSON (no gzip),
   * precomputed at snapshot time — same purpose and shape as Pubmatic's
   * matchbyKey, minus the contentIdType nesting (TTD has no IRIS concept —
   * iris rows are already excluded before this table is ever populated).
   * Shape: { [region|'all']: <breakdown> } — see utils/matchby-breakdown.js.
   */
  matchbyKey: (date) => `ctv:ttd:matchby:${date}`,

  /** 90-day TTL — keys auto-expire to maintain a rolling window */
  ttl: 90 * 24 * 60 * 60,

  /** How many days back to maintain */
  retention: 90,
};

module.exports = { TABLE, SNAPSHOT_QUERY, SUMMARY_QUERY, STORED_FIELDS, REDIS, TTD_MATCHBY_LABELS, TTD_MATCHBY_ORDER };
