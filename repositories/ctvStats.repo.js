const { queryClickHouse } = require('../db/clickhouse');

const { resolveDb } = require('../db/databases');
const DEFAULT_DB = resolveDb('TTD');

// Wraps a URL string in single quotes with inner quotes escaped.
// Used for building IN-lists; keeps escaping consistent across all queries.
const sq = u => `'${u.replace(/'/g, "\\'")}'`;

// Conditions for failed-request queries (success = 0 + date range + optional brandSafe).
// Use bare date comparisons — wrapping `date` in toDate() breaks partition pruning.
// iris_ content IDs are decommissioned and excluded from all queries.
function dateConditions(dateFrom, dateTo, brandSafe, region) {
  const conds = [
    'success = 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  return conds;
}

// Conditions for total-request queries (no success filter).
function totalDateConditions(dateFrom, dateTo, brandSafe, region) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  return conds;
}

// ── Unified aggregation helpers ───────────────────────────────────────────────

// Builds SELECT / GROUP BY / ORDER BY clauses from a groupBy key.
// All callers get the same projection — the only variable is the key column.
function buildAggClauses(groupBy) {
  switch (groupBy) {
    case 'date':
      return {
        select:   'toString(date) AS date, SUM(total) AS req_total',
        group:    'date',
        order:    'date ASC',
      };
    case 'hour':
      return {
        select:   'toHour(timestamp) AS hour, SUM(total) AS req_total',
        group:    'hour',
        order:    'hour ASC',
      };
    case 'url':
      return {
        select:   'url, SUM(total) AS req_total, uniq(contentid) AS content_count',
        group:    'url',
        order:    'req_total DESC',
      };
    case 'url,matchedby':
      return {
        select:   'url, matchedby, SUM(total) AS req_total, uniq(contentid) AS content_count',
        group:    'url, matchedby',
        order:    'req_total DESC',
      };
    case 'matchedby':
      return {
        select:   'matchedby, SUM(total) AS req_total, uniq(contentid) AS content_count',
        group:    'matchedby',
        order:    'req_total DESC',
      };
    default:
      throw new Error(`[ctvStats] unknown groupBy: ${groupBy}`);
  }
}

/**
 * Unified failed-request aggregate (success = 0).
 * groupBy: 'date' | 'hour' | 'url' | 'url,matchedby' | 'matchedby'
 * Pass urls OR excludeUrls (not both) to scope by platform.
 */
async function getCtvFailedAgg({ dateFrom, dateTo, brandSafe, region = 'all', urls = [], excludeUrls = [], groupBy = 'date', limit, db = DEFAULT_DB }) {
  const conds = dateConditions(dateFrom, dateTo, brandSafe, region);
  if (urls.length)        conds.push(`url IN (${urls.map(sq).join(',')})`);
  if (excludeUrls.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  const { select, group, order } = buildAggClauses(groupBy);
  const limitClause = limit ? `LIMIT ${limit}` : '';
  console.log(`[REPO:ctvStats] getCtvFailedAgg groupBy=${groupBy} dateFrom=${dateFrom} dateTo=${dateTo} urls=${urls.length} excludeUrls=${excludeUrls.length}`);
  const sql = `SELECT ${select} FROM ctv_stats WHERE ${conds.join(' AND ')} GROUP BY ${group} ORDER BY ${order} ${limitClause}`;
  return queryClickHouse(sql, db);
}

/**
 * Unified total-request aggregate (success = 0 + 1, no success filter).
 * Identical base conditions to getCtvFailedAgg except no success = 0 predicate.
 */
async function getCtvTotalAgg({ dateFrom, dateTo, brandSafe, region = 'all', urls = [], excludeUrls = [], groupBy = 'date', limit, db = DEFAULT_DB }) {
  const conds = totalDateConditions(dateFrom, dateTo, brandSafe, region);
  if (urls.length)        conds.push(`url IN (${urls.map(sq).join(',')})`);
  if (excludeUrls.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  const { select, group, order } = buildAggClauses(groupBy);
  const limitClause = limit ? `LIMIT ${limit}` : '';
  console.log(`[REPO:ctvStats] getCtvTotalAgg groupBy=${groupBy} dateFrom=${dateFrom} dateTo=${dateTo} urls=${urls.length} excludeUrls=${excludeUrls.length}`);
  const sql = `SELECT ${select} FROM ctv_stats WHERE ${conds.join(' AND ')} GROUP BY ${group} ORDER BY ${order} ${limitClause}`;
  return queryClickHouse(sql, db);
}

// ── Builds a matchedby condition for Phase-2 queries ─────────────────────────
// 'Unmatched' matches rows where matchedby is empty or NULL.
function matchedByCondition(matchedBy) {
  if (!matchedBy) return null;
  if (matchedBy === 'Unmatched') return `(matchedby = '' OR matchedby IS NULL)`;
  return `matchedby = ${sq(matchedBy)}`;
}

/**
 * Phase-2: paginated content rows for a specific set of URLs.
 * matchedBy = 'Unmatched' matches rows with empty/null matchedby.
 */
async function getFailedContentRowsByUrls({ dateFrom, dateTo, brandSafe, region = 'all', urls, matchedBy, search = '', limit = 25, offset = 0, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getFailedContentRowsByUrls urlCount=${urls.length} matchedBy=${matchedBy} search=${search} limit=${limit} offset=${offset}`);
  const whereConds = [
    ...dateConditions(dateFrom, dateTo, brandSafe, region),
    `url IN (${urls.map(sq).join(',')})`,
  ];
  if (search) whereConds.push(`(positionCaseInsensitive(contentid, ${sq(search)}) > 0 OR positionCaseInsensitive(url, ${sq(search)}) > 0)`);
  const mbCond = matchedByCondition(matchedBy);
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(segment)     AS segment,
      any(title)       AS title,
      any(series)      AS series,
      any(season)      AS season,
      any(episode)     AS episode,
      any(isbrandsafe) AS isbrandsafe
    FROM ctv_stats
    WHERE ${whereConds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
    LIMIT ${limit} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Phase-2 for Others: paginated content rows for URLs NOT in the platform mapping.
 */
async function getFailedContentRowsExcludingUrls({ dateFrom, dateTo, brandSafe, region = 'all', excludeUrls, matchedBy, limit = 25, offset = 0, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getFailedContentRowsExcludingUrls excludeCount=${excludeUrls.length} matchedBy=${matchedBy} limit=${limit} offset=${offset}`);
  const whereConds = [
    ...dateConditions(dateFrom, dateTo, brandSafe, region),
    `url NOT IN (${excludeUrls.map(sq).join(',')})`,
  ];
  const mbCond = matchedByCondition(matchedBy);
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(segment)     AS segment,
      any(title)       AS title,
      any(series)      AS series,
      any(season)      AS season,
      any(episode)     AS episode,
      any(isbrandsafe) AS isbrandsafe
    FROM ctv_stats
    WHERE ${whereConds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
    LIMIT ${limit} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Phase-2 enrichable: paginated success>0 rows for a specific set of URLs.
 * Used when an enrichable (G_/R_/S_) sub-accordion is expanded — shows served content IDs.
 */
async function getServedContentRowsByUrls({ dateFrom, dateTo, brandSafe, region = 'all', urls, matchedBy, search = '', limit = 25, offset = 0, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getServedContentRowsByUrls urlCount=${urls.length} matchedBy=${matchedBy} search=${search} limit=${limit} offset=${offset}`);
  const whereConds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url IN (${urls.map(sq).join(',')})`,
  ];
  if (brandSafe === '1') whereConds.push('isbrandsafe = 1');
  if (brandSafe === '0') whereConds.push('isbrandsafe = 0');
  if (search) whereConds.push(`(positionCaseInsensitive(contentid, ${sq(search)}) > 0 OR positionCaseInsensitive(url, ${sq(search)}) > 0)`);
  const mbCond = matchedBy ? `matchedby = ${sq(matchedBy)}` : null;
  // segment/season/episode omitted — they are large columns (avg 662 bytes each)
  // that cause OOM on ClickHouse for multi-day / high-volume platforms.
  // For enrichable rows we only display title and series; segment is not needed.
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(title)       AS title,
      any(series)      AS series,
      any(isbrandsafe) AS isbrandsafe
    FROM ctv_stats
    WHERE ${whereConds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
    LIMIT ${limit} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Phase-2 enrichable for Others: paginated success>0 rows for unmapped URLs.
 */
async function getServedContentRowsExcludingUrls({ dateFrom, dateTo, brandSafe, region = 'all', excludeUrls, matchedBy, limit = 25, offset = 0, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getServedContentRowsExcludingUrls excludeCount=${excludeUrls.length} matchedBy=${matchedBy} limit=${limit} offset=${offset}`);
  const whereConds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url NOT IN (${excludeUrls.map(sq).join(',')})`,
  ];
  if (brandSafe === '1') whereConds.push('isbrandsafe = 1');
  if (brandSafe === '0') whereConds.push('isbrandsafe = 0');
  const mbCond = matchedBy ? `matchedby = ${sq(matchedBy)}` : null;
  // segment/season/episode omitted — large columns that can OOM on high-volume queries
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(title)       AS title,
      any(series)      AS series,
      any(isbrandsafe) AS isbrandsafe
    FROM ctv_stats
    WHERE ${whereConds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
    LIMIT ${limit} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * All failed content rows for a set of URLs — no LIMIT, used for CSV export.
 * Pass onlyUnmatched=true to restrict to rows where matchedby is empty (failing zone download).
 */
async function getAllFailedContentRowsByUrls({ dateFrom, dateTo, brandSafe, region = 'all', urls, onlyUnmatched = false, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getAllFailedContentRowsByUrls dateFrom=${dateFrom} dateTo=${dateTo} urlCount=${urls.length} onlyUnmatched=${onlyUnmatched}`);
  const conds = [
    ...dateConditions(dateFrom, dateTo, brandSafe, region),
    `url IN (${urls.map(sq).join(',')})`,
  ];
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(segment)     AS segment
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${onlyUnmatched ? "HAVING (matchedby = '' OR matchedby IS NULL)" : ''}
    ORDER BY req_total DESC
  `;
  return queryClickHouse(sql, db);
}

/**
 * All failed content rows for URLs NOT in the platform mapping — no LIMIT, used for Others CSV export.
 */
async function getAllFailedContentRowsExcludingUrls({ dateFrom, dateTo, brandSafe, region = 'all', excludeUrls, onlyUnmatched = false, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getAllFailedContentRowsExcludingUrls excludeCount=${excludeUrls.length} onlyUnmatched=${onlyUnmatched}`);
  const conds = [
    ...dateConditions(dateFrom, dateTo, brandSafe, region),
    `url NOT IN (${excludeUrls.map(sq).join(',')})`,
  ];
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(segment)     AS segment
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${onlyUnmatched ? "HAVING (matchedby = '' OR matchedby IS NULL)" : ''}
    ORDER BY req_total DESC
  `;
  return queryClickHouse(sql, db);
}

/**
 * All served (success>0) content rows for URLs NOT in the platform mapping — no LIMIT, for Others CSV export.
 * Pass matchedBy to scope to a single segment category.
 */
async function getAllServedContentRowsExcludingUrls({ dateFrom, dateTo, brandSafe, region = 'all', excludeUrls, matchedBy, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getAllServedContentRowsExcludingUrls excludeCount=${excludeUrls.length} matchedBy=${matchedBy}`);
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url NOT IN (${excludeUrls.map(sq).join(',')})`,
  ];
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  const mbCond = matchedBy ? `matchedby = ${sq(matchedBy)}` : null;
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(segment)     AS segment
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
  `;
  return queryClickHouse(sql, db);
}

/**
 * All served (success>0) content rows for a set of URLs — no LIMIT, used for enrichable CSV export.
 * Pass matchedBy to scope to a single segment category (e.g. 'G_Roku').
 */
async function getAllServedContentRowsByUrls({ dateFrom, dateTo, brandSafe, region = 'all', urls, matchedBy, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getAllServedContentRowsByUrls dateFrom=${dateFrom} dateTo=${dateTo} urlCount=${urls.length} matchedBy=${matchedBy}`);
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url IN (${urls.map(sq).join(',')})`,
  ];
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  const mbCond = matchedBy ? `matchedby = ${sq(matchedBy)}` : null;
  const sql = `
    SELECT
      contentid,
      url,
      channel,
      SUM(total)       AS req_total,
      any(matchedby)   AS matchedby,
      any(segment)     AS segment
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY contentid, url, channel
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
  `;
  return queryClickHouse(sql, db);
}

/**
 * Served (success>0) category totals for mapped URLs, grouped by (url, matchedby).
 * Used to surface enrichable categories in the platform queue.
 */
async function getHealthyCategoryTotals({ dateFrom, dateTo, brandSafe, region = 'all', urls = [], db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getHealthyCategoryTotals dateFrom=${dateFrom} dateTo=${dateTo} urlCount=${urls.length}`);
  if (!urls.length) return [];
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url IN (${urls.map(sq).join(',')})`,
    "matchedby != ''",
    "matchedby IS NOT NULL",
  ];
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  const sql = `
    SELECT
      url,
      matchedby,
      SUM(total) AS req_served
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, matchedby
    ORDER BY req_served DESC
  `;
  return queryClickHouse(sql, db);
}

/**
 * Total hits per content ID for a given matchedBy category — no success filter,
 * counts all requests regardless of outcome. Used for the Hits tab in category accordions.
 */
async function getCtvContentHits({ dateFrom, dateTo, brandSafe, region = 'all', urls = [], matchedBy, limit = 50, offset = 0, db = DEFAULT_DB }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (urls.length) conds.push(`url IN (${urls.map(sq).join(',')})`);
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');

  // matchedby filter goes in WHERE so SUM(total) only covers that category's rows
  if (matchedBy === 'Unmatched') conds.push(`(matchedby = '' OR matchedby IS NULL)`);
  else if (matchedBy) conds.push(`matchedby = ${sq(matchedBy)}`);

  const sql = `
    SELECT
      contentid,
      SUM(total)    AS hits,
      any(title)    AS title,
      any(series)   AS series
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY contentid
    ORDER BY hits DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  console.log(`[REPO:ctvStats] getCtvContentHits dateFrom=${dateFrom} dateTo=${dateTo} matchedBy=${matchedBy} urlCount=${urls.length} limit=${limit} offset=${offset}`);
  const rows = await queryClickHouse(sql, db);
  return { rows: rows.slice(0, limit), hasMore: rows.length > limit };
}

/**
 * Failed (success=0) rows with empty matchedby, grouped by URL.
 * Used for the unmatched URL breakdown on the platform detail page.
 */
async function getUnmatchedUrlBreakdown({ dateFrom, dateTo, brandSafe, region = 'all', urls, db = DEFAULT_DB }) {
  console.log(`[REPO:ctvStats] getUnmatchedUrlBreakdown urlCount=${urls.length} dateFrom=${dateFrom} dateTo=${dateTo}`);
  if (!urls.length) return [];
  const conds = [
    ...dateConditions(dateFrom, dateTo, brandSafe, region),
    `url IN (${urls.map(sq).join(',')})`,
    "(matchedby = '' OR matchedby IS NULL)",
  ];
  const sql = `
    SELECT url, SUM(total) AS req_total, uniq(contentid) AS content_count
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url
    ORDER BY req_total DESC
  `;
  return queryClickHouse(sql, db);
}

/**
 * Top N and bottom N segments by times served.
 * segment column holds comma-separated sp_* tags — exploded with arrayJoin.
 */
async function getSegmentRankings({ dateFrom, dateTo, brandSafe, region, urls = [], n = 10, db = DEFAULT_DB }) {
  const base = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    "segment != ''",
  ];
  if (brandSafe === '1') base.push('isbrandsafe = 1');
  if (brandSafe === '0') base.push('isbrandsafe = 0');
  if (region && region !== 'all') base.push(`region = ${sq(region)}`);
  if (urls.length) base.push(`url IN (${urls.map(sq).join(',')})`);

  const innerWhere = base.join(' AND ');

  // Inner query selects raw rows with arrayJoin explosion (no aggregation).
  // Outer query aggregates — this avoids the NOT_AN_AGGREGATE error in ClickHouse.
  const topSql = `
    SELECT seg_tag,
           SUM(if(success > 0, total, 0)) AS times_served,
           uniq(contentid)                AS distinct_content,
           SUM(total)                     AS total_requests
    FROM (
      SELECT trimBoth(arrayJoin(splitByChar(',', segment))) AS seg_tag,
             contentid, success, total
      FROM ctv_stats
      WHERE ${innerWhere}
    )
    WHERE seg_tag != ''
    GROUP BY seg_tag
    HAVING times_served > 0
    ORDER BY times_served DESC
    LIMIT ${n}
  `;

  const botSql = `
    SELECT seg_tag,
           SUM(if(success > 0, total, 0)) AS times_served,
           uniq(contentid)                AS distinct_content,
           SUM(total)                     AS total_requests
    FROM (
      SELECT trimBoth(arrayJoin(splitByChar(',', segment))) AS seg_tag,
             contentid, success, total
      FROM ctv_stats
      WHERE ${innerWhere}
    )
    WHERE seg_tag != ''
    GROUP BY seg_tag
    HAVING distinct_content >= 10
    ORDER BY times_served ASC
    LIMIT ${n}
  `;

  console.log(`[REPO:ctvStats] getSegmentRankings dateFrom=${dateFrom} dateTo=${dateTo} n=${n}`);
  const [top, bottom] = await Promise.all([
    queryClickHouse(topSql, db),
    queryClickHouse(botSql, db),
  ]);
  return { top, bottom };
}

/**
 * Detail for a single segment — overview + per-URL breakdown for platform join.
 */
async function getSegmentDetail({ dateFrom, dateTo, brandSafe, region, urls = [], segment, db = DEFAULT_DB }) {
  const base = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `has(splitByChar(',', segment), ${sq(segment)})`,
  ];
  if (brandSafe === '1') base.push('isbrandsafe = 1');
  if (brandSafe === '0') base.push('isbrandsafe = 0');
  if (region && region !== 'all') base.push(`region = ${sq(region)}`);
  if (urls.length) base.push(`url IN (${urls.map(sq).join(',')})`);

  const where = base.join(' AND ');

  const overviewSql = `
    SELECT
      SUM(total)                                        AS total_requests,
      SUM(if(success > 0, total, 0))                   AS times_served,
      uniq(contentid)                                   AS distinct_content
    FROM ctv_stats
    WHERE ${where}
  `;

  const platformSql = `
    SELECT
      url,
      SUM(if(success > 0, total, 0)) AS times_served,
      uniq(contentid)                AS distinct_content
    FROM ctv_stats
    WHERE ${where}
    GROUP BY url
    ORDER BY times_served DESC
  `;

  console.log(`[REPO:ctvStats] getSegmentDetail segment=${segment} dateFrom=${dateFrom}`);
  const [overviewRows, platformRows] = await Promise.all([
    queryClickHouse(overviewSql, db),
    queryClickHouse(platformSql, db),
  ]);
  return { overview: overviewRows[0] ?? {}, platforms: platformRows };
}

/**
 * Distinct segment count per URL for all mapped URLs.
 * One query covering all platforms — result keyed by URL, resolved to platform in service.
 */
async function getPlatformSegmentCounts({ dateFrom, dateTo, brandSafe, region, urls = [], excludeUrls = [], db = DEFAULT_DB }) {
  if (!urls.length && !excludeUrls.length) return [];
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    "segment != ''",
  ];
  if (urls.length)        conds.push(`url IN (${urls.map(sq).join(',')})`);
  if (excludeUrls.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  // For Others: collapse all unmapped URLs into one group keyed 'Others'
  const urlCol = excludeUrls.length ? `'Others'` : 'url';
  const sql = `
    SELECT ${urlCol} AS url, uniq(seg) AS seg_count
    FROM (
      SELECT url, trimBoth(arrayJoin(splitByChar(',', segment))) AS seg
      FROM ctv_stats
      WHERE ${conds.join(' AND ')}
    )
    WHERE seg != ''
    GROUP BY url
  `;
  console.log(`[REPO:ctvStats] getPlatformSegmentCounts urls=${urls.length} excludeUrls=${excludeUrls.length}`);
  return queryClickHouse(sql, db);
}

/**
 * For a specific platform: each distinct segment + % of requests served that contained it.
 */
async function getPlatformSegmentDetail({ dateFrom, dateTo, brandSafe, region, urls = [], excludeUrls = [], db = DEFAULT_DB }) {
  if (!urls.length && !excludeUrls.length) return [];
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    "segment != ''",
  ];
  if (urls.length)        conds.push(`url IN (${urls.map(sq).join(',')})`);
  if (excludeUrls.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (brandSafe === '1') conds.push('isbrandsafe = 1');
  if (brandSafe === '0') conds.push('isbrandsafe = 0');
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT
      seg                                         AS segment,
      SUM(if(success > 0, total, 0))             AS served,
      SUM(total)                                  AS total_req
    FROM (
      SELECT trimBoth(arrayJoin(splitByChar(',', segment))) AS seg, success, total
      FROM ctv_stats
      WHERE ${conds.join(' AND ')}
    )
    WHERE seg != ''
    GROUP BY seg
    HAVING served > 0
    ORDER BY served DESC
  `;
  console.log(`[REPO:ctvStats] getPlatformSegmentDetail urlCount=${urls.length}`);
  return queryClickHouse(sql, db);
}

/**
 * TTD matchby breakdown. matchedby values are composite: `<Category>_<Platform>`
 * (e.g. G_Roku, C_Tubi, CG_Other) — the service splits them.
 */
async function getTtdMatchbyBreakdown({ dateFrom, dateTo, region, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    "matchedby != ''",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT matchedby, count() AS total_rows, SUM(total) AS total_hits
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY matchedby
    ORDER BY total_hits DESC
  `;
  return queryClickHouse(sql, db);
}

/** Grand total over the period (iris excluded) — share denominator for the matchby card. */
async function getTtdTotalHits({ dateFrom, dateTo, region, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const rows = await queryClickHouse(`SELECT SUM(total) AS total FROM ctv_stats WHERE ${conds.join(' AND ')}`, db);
  return rows[0] || {};
}

/**
 * KPI summary aggregate for the dashboard's 4 top cards — queried live rather
 * than from the Redis day-snapshots, which freeze a day's total once it ages
 * past the snapshot cron's 2-day refresh window while ctv_stats keeps
 * accumulating rows for that date for weeks afterward (confirmed via
 * cross-check: cached totals sat at 20-45% of the live total on several
 * recent dates).
 */
async function getTtdSummaryAgg({ dateFrom, dateTo, region, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT
      SUM(total)                                                                   AS total_hits,
      sumIf(total, success > 0)                                                    AS served_hits,
      uniq(contentid)                                                              AS distinct_cids,
      uniqIf(contentid, success > 0 AND matchedby != '' AND matchedby IS NOT NULL) AS served_distinct_cids
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
  `;
  const rows = await queryClickHouse(sql, db);
  return rows[0] || { total_hits: 0, served_hits: 0, distinct_cids: 0, served_distinct_cids: 0 };
}

// ── Platform Breakdown (Explore) ────────────────────────────────────────────
// TTD counterpart of pubmaticStats.repo.js's Platform Breakdown — same shape,
// adapted for ctv_stats' thinner metadata (no genre/category/storeurl/content
// url) and composite matchedby (`<Category>_<Platform>`, category = prefix
// before the first `_`). Categories/order mirror TTD_MATCHBY_ORDER in
// services/failure-queue.js — must stay in sync with the SQL aliases below.
const TTD_STRONG_MATCHBY = ['C', 'S'];
const TTD_WEAK_MATCHBY   = ['G', 'CG'];
const TTD_ALL_MATCHBY    = ['C', 'S', 'CG', 'G'];

// contentid is never blank in ctv_stats (always some hash-like identifier,
// even for totally unmatched rows) so it carries no signal here — confirmed
// via direct query, unlike Pubmatic's content_id which is genuinely optional.
// series' "no value" placeholder is the literal string '0', not '' — also
// confirmed against real data, so title is really the only reliable signal.
// Kept single-line (no embedded newlines) so it drops cleanly into one
// SELECT-column line wherever it's used, instead of breaking the line up.
const TTD_FIELDS_BLANK_COND =
  "((title = '' OR title IS NULL) AND (series = '0' OR series = '' OR series IS NULL))";

function ttdNotEnoughDataCond() {
  const weakPrefixes = TTD_WEAK_MATCHBY.map(c => `startsWith(matchedby, ${sq(c + '_')})`).join(' OR ');
  return `(${TTD_FIELDS_BLANK_COND} AND (${weakPrefixes} OR success = 0))`;
}
function ttdSomeDataAvailableCond() {
  const strongPrefixes = TTD_STRONG_MATCHBY.map(c => `startsWith(matchedby, ${sq(c + '_')})`).join(' OR ');
  return `(NOT (${strongPrefixes}) AND NOT ${TTD_FIELDS_BLANK_COND})`;
}
/** Extra WHERE condition for one drilldown metric — null means no extra filter (the "total" metric). */
// ── Content Quality — Daily ─────────────────────────────────────────────────
// Field-presence metrics — content_id excluded (confirmed elsewhere in this
// file: contentid is never blank in ctv_stats, so a presence % for it would
// always read ~100% and isn't informative). series' "no value" placeholder is
// the literal string '0', not '' — same convention as ttdNotEnoughDataCond.
const TTD_QUALITY_METRICS = [
  { code: 'title',   label: 'Title',   field: 'title_present',   cond: "(title != '' AND title IS NOT NULL)" },
  { code: 'series',  label: 'Series',  field: 'series_present',  cond: "(series != '0' AND series != '' AND series IS NOT NULL)" },
  { code: 'channel', label: 'Channel', field: 'channel_present', cond: "(channel != '' AND channel IS NOT NULL)" },
];

// Two independent filter axes, ANDable in the same drilldown query — mirrors
// pubmaticStats.repo.js's split. "matchedby" family: total/matched/not_matched/
// not_enough_data/some_data_available/<category code>. "quality" family:
// <field>_present.
function ttdMatchedbyCondition(filter) {
  if (!filter || filter === 'all' || filter === 'total') return null;
  if (filter === 'matched')             return 'success > 0';
  if (filter === 'not_matched')         return 'success = 0';
  if (filter === 'not_enough_data')     return ttdNotEnoughDataCond();
  if (filter === 'some_data_available') return ttdSomeDataAvailableCond();
  if (TTD_ALL_MATCHBY.includes(filter)) return `startsWith(matchedby, ${sq(filter + '_')})`;
  return null;
}
function ttdQualityCondition(filter) {
  if (!filter || filter === 'all') return null;
  const present = TTD_QUALITY_METRICS.find(m => m.code + '_present' === filter);
  if (present) return present.cond;
  const missing = TTD_QUALITY_METRICS.find(m => m.code + '_missing' === filter);
  return missing ? `NOT ${missing.cond}` : null;
}
/** Legacy single-condition resolver — kept for callers that still pass one `metric` value. */
function ttdMetricCondition(metric) {
  return ttdMatchedbyCondition(metric) ?? ttdQualityCondition(metric);
}

/** One row per (date, url): total + count of rows carrying each content field. Always live ClickHouse. */
async function getTtdContentQualityDailyRows({ dateFrom, dateTo, region, urls, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  if (urls) conds.push(urls.length ? `url IN (${urls.map(sq).join(',')})` : '1 = 0');

  const selects = [
    'toString(date) AS date',
    'url',
    'SUM(total) AS total_sum',
    ...TTD_QUALITY_METRICS.map(m => `sumIf(total, ${m.cond}) AS ${m.field}`),
  ];
  const sql = [
    'SELECT',
    selects.map(s => `  ${s}`).join(',\n'),
    'FROM ctv_stats',
    `WHERE ${conds.join('\n  AND ')}`,
    'GROUP BY date, url',
  ].join('\n');
  const rows = await queryClickHouse(sql, db);
  return { rows, sql };
}

// ── Content quality intelligence (drilldown rows) ───────────────────────────
// Shares its text-quality heuristics with pubmaticStats.repo.js's classifyQualityText
// (placeholder / generic / too-short) — no content_id rule needed here since
// content_id isn't a TTD quality metric (see note above).
const TTD_GARBAGE_TERMS_QUALITY = ['epg', 'vod', 'live'];
const TTD_PLACEHOLDER_RE = /\{.*\}/; // TTD's own placeholder shape is single-or-double brace, e.g. {showname} — see getTtdTopUnmatched
const TTD_MIN_TEXT_LEN = 3;

function classifyTtdQualityText(value, fieldName) {
  if (!value) return { flag: 'missing', note: `No ${fieldName} on this row` };
  if (TTD_PLACEHOLDER_RE.test(value)) return { flag: 'placeholder', note: 'Unfilled template placeholder' };
  if (TTD_GARBAGE_TERMS_QUALITY.includes(value.toLowerCase())) return { flag: 'generic', note: `Generic non-descriptive ${fieldName} ("${value}")` };
  if (value.trim().length < TTD_MIN_TEXT_LEN) return { flag: 'too_short', note: `${fieldName} shorter than ${TTD_MIN_TEXT_LEN} characters` };
  return { flag: 'ok', note: null };
}

/** Only meaningful for the presence metrics — returns null for everything else (no Quality column shown). */
function ttdQualityFlagFor(metric, row) {
  if (metric === 'title_present')  return classifyTtdQualityText(row.title, 'title');
  if (metric === 'series_present') return classifyTtdQualityText(row.series === '0' ? '' : row.series, 'series');
  return null;
}

/** One row per url: total + not-enough-data/some-data-available/not-matched + per-category sums. */
async function getTtdPlatformBreakdownAgg({ dateFrom, dateTo, region, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);

  const selects = [
    'url',
    'SUM(total) AS total_sum',
    `sumIf(total, ${ttdNotEnoughDataCond()}) AS not_enough_data`,
    `sumIf(total, ${ttdSomeDataAvailableCond()}) AS some_data_available`,
    'sumIf(total, success = 0) AS not_matched',
    ...TTD_ALL_MATCHBY.map(c => `sumIf(total, startsWith(matchedby, ${sq(c + '_')})) AS cat_${c.toLowerCase()}`),
  ];
  const sql = [
    'SELECT',
    selects.map(s => `  ${s}`).join(',\n'),
    'FROM ctv_stats',
    `WHERE ${conds.join('\n  AND ')}`,
    'GROUP BY url',
    'ORDER BY total_sum DESC',
  ].join('\n');
  const rows = await queryClickHouse(sql, db);
  return { rows, sql };
}

/**
 * Individual content rows behind one platform + one breakdown metric — the
 * drilldown table opened in a new tab from Platform Breakdown. urls/excludeUrls
 * mirror the Pubmatic drilldown's appids/excludeAppids convention (inclusive
 * list for a known platform, exclusive list for "Unknown").
 */
/** Shared date/region/url/matchedby/quality WHERE-builder for both the row list and the summary queries below. */
function ttdDrilldownConds({ dateFrom, dateTo, region, urls, excludeUrls, matchedbyFilter, qualityFilter }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  if (urls)        conds.push(urls.length ? `url IN (${urls.map(sq).join(',')})` : '1 = 0');
  if (excludeUrls) conds.push(excludeUrls.length ? `url NOT IN (${excludeUrls.map(sq).join(',')})` : '1 = 1');
  const mbc = ttdMatchedbyCondition(matchedbyFilter);
  if (mbc) conds.push(mbc);
  const qc = ttdQualityCondition(qualityFilter);
  if (qc) conds.push(qc);
  return conds;
}

async function getTtdPlatformDrilldown({ dateFrom, dateTo, region, urls = null, excludeUrls = null, matchedbyFilter, qualityFilter, limit = 100, offset = 0, db }) {
  const conds = ttdDrilldownConds({ dateFrom, dateTo, region, urls, excludeUrls, matchedbyFilter, qualityFilter });

  const cols = ['title', 'series', 'contentid', 'channel', 'segment', 'matchedby', 'url'];
  const sql = [
    'SELECT',
    [...cols, 'SUM(total) AS total_count'].map(c => `  ${c}`).join(',\n'),
    'FROM ctv_stats',
    `WHERE ${conds.join('\n  AND ')}`,
    'GROUP BY',
    cols.map(c => `  ${c}`).join(',\n'),
    'ORDER BY total_count DESC',
    `LIMIT ${limit + 1} OFFSET ${offset}`,
  ].join('\n');
  const rows = await queryClickHouse(sql, db);
  return { rows, sql };
}

/**
 * Distinct-content-ID summary (total / matched / unmatched) for the drilldown
 * row view — mirrors getPubmaticDrilldownSummary. contentid is never blank in
 * ctv_stats (confirmed elsewhere in this file), so unlike Pubmatic there's no
 * "content_id != ''" filter to add — every row already has one.
 */
async function getTtdDrilldownSummary({ dateFrom, dateTo, region, urls = null, excludeUrls = null, matchedbyFilter, qualityFilter, db }) {
  const conds = ttdDrilldownConds({ dateFrom, dateTo, region, urls, excludeUrls, matchedbyFilter, qualityFilter });
  const sql = [
    'SELECT',
    [
      'SUM(total) AS total_requests',
      'uniq(contentid) AS total_content_ids',
      'uniqIf(contentid, success > 0) AS matched_content_ids',
    ].map(s => `  ${s}`).join(',\n'),
    'FROM ctv_stats',
    `WHERE ${conds.join('\n  AND ')}`,
  ].join('\n');
  const rows = await queryClickHouse(sql, db);
  return { row: rows[0] || { total_requests: 0, total_content_ids: 0, matched_content_ids: 0 }, sql };
}

// Generic non-descriptive titles seen in real unmatched data — industry jargon
// standing in for a real title (not a template-placeholder pattern like {showname}).
const GARBAGE_GENERIC_TITLES = ['epg', 'vod', 'live'];

/**
 * Highest-volume unmatched url+contentid pairs — TTD counterpart of Pubmatic's
 * Top Unmatched worklist. dateConditions() already includes success=0 (TTD's
 * "unmatched" condition) and the always-on iris exclusion (no toggle for TTD).
 * The `any(title)` alias is deliberately NOT named `title` — aliasing an
 * aggregate to its own source column name confuses ClickHouse's binder
 * whenever a WHERE condition (hideGarbage) also references that column name.
 */
async function getTtdTopUnmatched({ dateFrom, dateTo, region, includeNoContentId = false, knownUrls = null, excludeUrls = null, search = '', hideGarbage = false, knownPlatformNames = [], limit = 50, offset = 0, db = DEFAULT_DB }) {
  const conds = dateConditions(dateFrom, dateTo, null, region);
  if (!includeNoContentId) conds.push(`contentid != ''`);
  if (knownUrls) conds.push(knownUrls.length ? `url IN (${knownUrls.map(sq).join(',')})` : '1 = 0');
  if (excludeUrls?.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(url, ${sq(search)}) > 0 OR positionCaseInsensitive(contentid, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    // Single OR double curly braces — TTD data has both ({showname} as well as {{IRIS_ID}}).
    conds.push(`NOT (
      match(contentid, '\\{.*\\}')
      OR match(title, '\\{.*\\}')
      OR lower(title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const sql = `
    SELECT url, contentid, any(title) AS content_title, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, contentid
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Distinct unknown (unmapped) urls ranked by total hits — populates the
 * Platform filter dropdown when scope is "Unknown". Deliberately duplicates
 * getTtdTopUnmatched's condition-building rather than sharing it, so that
 * function's already-verified query stays untouched. Capped at 200 rows since
 * this feeds a dropdown, not a paginated table.
 */
async function getTtdUnknownAppids({ dateFrom, dateTo, region, includeNoContentId = false, knownUrls = [], search = '', hideGarbage = false, knownPlatformNames = [], db = DEFAULT_DB }) {
  const conds = dateConditions(dateFrom, dateTo, null, region);
  if (!includeNoContentId) conds.push(`contentid != ''`);
  conds.push(knownUrls.length ? `url NOT IN (${knownUrls.map(sq).join(',')})` : '1 = 1');
  if (search) conds.push(`(positionCaseInsensitive(url, ${sq(search)}) > 0 OR positionCaseInsensitive(contentid, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(contentid, '\\{.*\\}')
      OR match(title, '\\{.*\\}')
      OR lower(title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const sql = `
    SELECT url, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url
    ORDER BY total DESC
    LIMIT 200
  `;
  return queryClickHouse(sql, db);
}

/**
 * Ranked distinct field values (title or channel) by total unmatched volume —
 * feeds the Top Unmatched "Group by" selector's title/channel modes. Both are
 * plain single-valued columns (no exploding needed, unlike Pubmatic's genre).
 */
async function getTtdUnmatchedGroupedByField({ dateFrom, dateTo, region, field, includeNoContentId = false, knownUrls = null, excludeUrls = null, search = '', hideGarbage = false, knownPlatformNames = [], limit = 50, offset = 0, db = DEFAULT_DB }) {
  const conds = dateConditions(dateFrom, dateTo, null, region);
  if (!includeNoContentId) conds.push(`contentid != ''`);
  if (knownUrls) conds.push(knownUrls.length ? `url IN (${knownUrls.map(sq).join(',')})` : '1 = 0');
  if (excludeUrls?.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(url, ${sq(search)}) > 0 OR positionCaseInsensitive(contentid, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(contentid, '\\{.*\\}')
      OR match(title, '\\{.*\\}')
      OR lower(title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const col = field === 'channel' ? 'channel' : 'title';
  const sql = `
    SELECT ${col} AS val, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY ${col}
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Drill-down behind ONE grouped title/channel bucket — ranked url+contentid
 * rows matching that exact value. Same output shape as getTtdTopUnmatched so
 * the FE can reuse its existing row rendering and detail-drawer wiring.
 */
async function getTtdUnmatchedGroupedItems({ dateFrom, dateTo, region, field, value, includeNoContentId = false, knownUrls = null, excludeUrls = null, search = '', hideGarbage = false, knownPlatformNames = [], limit = 50, offset = 0, db = DEFAULT_DB }) {
  const conds = dateConditions(dateFrom, dateTo, null, region);
  if (!includeNoContentId) conds.push(`contentid != ''`);
  if (knownUrls) conds.push(knownUrls.length ? `url IN (${knownUrls.map(sq).join(',')})` : '1 = 0');
  if (excludeUrls?.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(url, ${sq(search)}) > 0 OR positionCaseInsensitive(contentid, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(contentid, '\\{.*\\}')
      OR match(title, '\\{.*\\}')
      OR lower(title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const col = field === 'channel' ? 'channel' : 'title';
  conds.push(`${col} = ${sq(value)}`);

  const sql = `
    SELECT url, contentid, any(title) AS content_title, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, contentid
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Full detail for a single Top Unmatched row (one exact url+contentid pair) —
 * a representative metadata record plus a date x region volume breakdown.
 * `success=0` mirrors the same "unmatched" condition as the list query
 * (dateConditions), scoped down to this one exact pair.
 */
async function getTtdUnmatchedMeta({ dateFrom, dateTo, region, url, contentId, db = DEFAULT_DB }) {
  const conds = [...dateConditions(dateFrom, dateTo, null, region), `url = ${sq(url)}`, `contentid = ${sq(contentId)}`];
  const sql = `
    SELECT
      any(title)       AS contentTitle,
      any(series)       AS seriesName,
      any(season)       AS seasonNum,
      any(episode)      AS episodeNum,
      any(channel)      AS channelName,
      any(segment)      AS segmentName,
      any(isbrandsafe)  AS brandSafe,
      SUM(total)        AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, contentid
  `;
  const rows = await queryClickHouse(sql, db);
  return rows[0] || null;
}

/** Date x region volume breakdown for a single url+contentid pair. */
async function getTtdUnmatchedByDayRegion({ dateFrom, dateTo, region, url, contentId, db = DEFAULT_DB }) {
  const conds = [...dateConditions(dateFrom, dateTo, null, region), `url = ${sq(url)}`, `contentid = ${sq(contentId)}`];
  const sql = `
    SELECT toString(date) AS date, region, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY date, region
    ORDER BY date ASC
  `;
  return queryClickHouse(sql, db);
}

/**
 * Per-url, per-matchedby matched totals — feeds the "Top Matched" outer table
 * (platform x category, ranked by volume). matchedby is composite
 * `<Category>_<Platform>` (e.g. G_Roku); the service splits off the category
 * prefix and resolves platform via urlMap uniformly (not the embedded suffix),
 * consistent with the Daily Matchby table's established choice. `categories`
 * filters on the prefix via startsWith since the composite value isn't a
 * plain equality match.
 */
async function getTtdMatchedByPlatform({ dateFrom, dateTo, region, knownUrls = null, excludeUrls = null, categories = [], db = DEFAULT_DB }) {
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    "matchedby != ''",
    "matchedby IS NOT NULL",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  if (knownUrls) conds.push(knownUrls.length ? `url IN (${knownUrls.map(sq).join(',')})` : '1 = 0');
  if (excludeUrls?.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (categories.length) conds.push(`(${categories.map(c => `startsWith(matchedby, ${sq(c + '_')})`).join(' OR ')})`);
  const sql = `
    SELECT url, matchedby, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, matchedby
  `;
  return queryClickHouse(sql, db);
}

/**
 * Distinct unknown (unmapped) urls ranked by MATCHED hits — populates the Top
 * Matched Platform filter dropdown when scope is "Unknown". Separate from
 * getTtdUnknownAppids (that one is unmatched-scoped, feeds Top Unmatched).
 */
async function getTtdMatchedUnknownUrls({ dateFrom, dateTo, region, knownUrls = [], categories = [], db = DEFAULT_DB }) {
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    "matchedby != ''",
    "matchedby IS NOT NULL",
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  conds.push(knownUrls.length ? `url NOT IN (${knownUrls.map(sq).join(',')})` : '1 = 1');
  if (categories.length) conds.push(`(${categories.map(c => `startsWith(matchedby, ${sq(c + '_')})`).join(' OR ')})`);
  const sql = `
    SELECT url, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url
    ORDER BY total DESC
    LIMIT 200
  `;
  return queryClickHouse(sql, db);
}

/**
 * Ranked url+contentid rows behind ONE (platform, category) Top Matched row —
 * the "why" drill-down, mirrors getTtdTopUnmatched's shape but success>0 and
 * scoped to one category's matchedby prefix.
 */
async function getTtdMatchedContentRows({ dateFrom, dateTo, region, category, knownUrls = null, excludeUrls = null, search = '', limit = 50, offset = 0, db = DEFAULT_DB }) {
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `startsWith(matchedby, ${sq(category + '_')})`,
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  if (knownUrls) conds.push(knownUrls.length ? `url IN (${knownUrls.map(sq).join(',')})` : '1 = 0');
  if (excludeUrls?.length) conds.push(`url NOT IN (${excludeUrls.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(url, ${sq(search)}) > 0 OR positionCaseInsensitive(contentid, ${sq(search)}) > 0)`);
  const sql = `
    SELECT url, contentid, any(title) AS content_title, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, contentid
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return queryClickHouse(sql, db);
}

/**
 * Full detail for a single Top Matched row (one exact url+contentid pair) —
 * matched (success>0) counterpart of getTtdUnmatchedMeta.
 */
async function getTtdMatchedMeta({ dateFrom, dateTo, region, url, contentId, db = DEFAULT_DB }) {
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url = ${sq(url)}`,
    `contentid = ${sq(contentId)}`,
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT
      any(title)        AS contentTitle,
      any(series)        AS seriesName,
      any(season)        AS seasonNum,
      any(episode)       AS episodeNum,
      any(channel)       AS channelName,
      any(segment)       AS segmentName,
      any(isbrandsafe)   AS brandSafe,
      any(matchedby)     AS matchedByCode,
      SUM(total)         AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY url, contentid
  `;
  const rows = await queryClickHouse(sql, db);
  return rows[0] || null;
}

/** Date x region volume breakdown for a single matched url+contentid pair. */
async function getTtdMatchedByDayRegion({ dateFrom, dateTo, region, url, contentId, db = DEFAULT_DB }) {
  const conds = [
    'success > 0',
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    "NOT startsWith(contentid, 'iris')",
    `url = ${sq(url)}`,
    `contentid = ${sq(contentId)}`,
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT toString(date) AS date, region, SUM(total) AS total
    FROM ctv_stats
    WHERE ${conds.join(' AND ')}
    GROUP BY date, region
    ORDER BY date ASC
  `;
  return queryClickHouse(sql, db);
}

module.exports = {
  getTtdMatchbyBreakdown,
  getTtdTotalHits,
  getTtdSummaryAgg,
  getTtdPlatformBreakdownAgg,
  getTtdPlatformDrilldown,
  getTtdDrilldownSummary,
  ttdMatchedbyCondition,
  ttdQualityCondition,
  getTtdContentQualityDailyRows,
  ttdQualityFlagFor,
  TTD_QUALITY_METRICS,
  getTtdTopUnmatched,
  getTtdUnknownAppids,
  getTtdUnmatchedMeta,
  getTtdUnmatchedByDayRegion,
  getTtdUnmatchedGroupedByField,
  getTtdUnmatchedGroupedItems,
  getTtdMatchedByPlatform,
  getTtdMatchedUnknownUrls,
  getTtdMatchedContentRows,
  getTtdMatchedMeta,
  getTtdMatchedByDayRegion,
  getCtvContentHits,
  getSegmentRankings,
  getSegmentDetail,
  getPlatformSegmentCounts,
  getPlatformSegmentDetail,
  // Unified aggregation (preferred for all new callers)
  getCtvFailedAgg,
  getCtvTotalAgg,
  // Phase-2 content-row drills (paginated, different SELECT shape)
  getFailedContentRowsByUrls,
  getAllFailedContentRowsByUrls,
  getAllFailedContentRowsExcludingUrls,
  getFailedContentRowsExcludingUrls,
  getServedContentRowsByUrls,
  getAllServedContentRowsByUrls,
  getServedContentRowsExcludingUrls,
  getAllServedContentRowsExcludingUrls,
  // Enrichable category totals (success>0)
  getHealthyCategoryTotals,
  // Platform detail page helpers
  getUnmatchedUrlBreakdown,
};
