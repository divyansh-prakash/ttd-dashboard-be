/**
 * Pubmatic ClickHouse query layer.
 * Schema: ctv.ctv_agg_data
 *
 * Key differences from TTD ctv_stats:
 *  - Table      : ctv_agg_data (not ctv_stats)
 *  - URL column : appid         (not url)
 *  - Content ID : content_id    (not contentid)
 *  - Total      : total_count   (not total)
 *  - Date       : date  (String, not Date)
 *  - Hour       : hour          (Int32 column — direct, no toHour())
 *  - No success column — served = matchedby IS NOT NULL && != ''
 *                       failed  = matchedby IS NULL || = ''
 *
 * All functions mirror ctvStats.repo.js signatures so the service
 * can swap repos transparently.
 */
const { queryClickHouse } = require('../db/clickhouse');
const { getPartnerConfig } = require('../db/databases');

const PUB = getPartnerConfig('Pubmatic');
const sq  = u => `'${u.replace(/'/g, "\\'")}'`;

// ── Conditions ────────────────────────────────────────────────────────────────

function baseConds(dateFrom, dateTo, region) {
  const c = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
  ];
  if (region && region !== 'all') c.push(`region = ${sq(region)}`);
  return c;
}

const SERVED = "matchedby != '' AND matchedby IS NOT NULL";
const FAILED = "(matchedby = '' OR matchedby IS NULL)";

/**
 * IRIS content filter condition. Must stay identical to the is_iris grouping in
 * getPubmaticContentIdDistribution: case-insensitive 'iris' ANYWHERE in the id.
 * NON-IRIS = everything else, INCLUDING rows with no content_id (iris + nonIris = all).
 */
function irisCond(contentIdType) {
  if (contentIdType === 'iris')    return "content_id ILIKE '%iris%'";
  if (contentIdType === 'nonIris') return "NOT (content_id ILIKE '%iris%')";
  return null;
}

// ── Aggregation helpers ────────────────────────────────────────────────────────

function buildAggSelect(groupBy) {
  switch (groupBy) {
    case 'date':         return { select: `toString(date) AS date, SUM(total_count) AS req_total`, group: 'date', order: 'date ASC' };
    case 'hour':         return { select: `hour, SUM(total_count) AS req_total`,                           group: 'hour',         order: 'hour ASC' };
    case 'url':          return { select: `appid AS url, SUM(total_count) AS req_total, uniq(content_id) AS content_count`, group: 'appid',  order: 'req_total DESC' };
    case 'url,matchedby':return { select: `appid AS url, matchedby, SUM(total_count) AS req_total, uniq(content_id) AS content_count`, group: 'appid, matchedby', order: 'req_total DESC' };
    case 'matchedby':    return { select: `matchedby, SUM(total_count) AS req_total, uniq(content_id) AS content_count`, group: 'matchedby', order: 'req_total DESC' };
    default: throw new Error(`[pubmaticStats] unknown groupBy: ${groupBy}`);
  }
}

async function query(sql, db) {
  return queryClickHouse(sql, db, { host: PUB.host, user: PUB.user, password: PUB.password });
}

// ── Public API (mirrors ctvStats.repo.js) ─────────────────────────────────────

async function getCtvFailedAgg({ dateFrom, dateTo, region, urls = [], excludeUrls = [], groupBy = 'date', limit, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED];
  if (urls.length)        conds.push(`appid IN (${urls.map(sq).join(',')})`);
  if (excludeUrls.length) conds.push(`appid NOT IN (${excludeUrls.map(sq).join(',')})`);
  const { select, group, order } = buildAggSelect(groupBy);
  const lim = limit ? `LIMIT ${limit}` : '';
  const sql = `SELECT ${select} FROM ctv_agg_data WHERE ${conds.join(' AND ')} GROUP BY ${group} ORDER BY ${order} ${lim}`;
  return query(sql, db);
}

async function getCtvTotalAgg({ dateFrom, dateTo, region, urls = [], excludeUrls = [], groupBy = 'date', limit, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  if (urls.length)        conds.push(`appid IN (${urls.map(sq).join(',')})`);
  if (excludeUrls.length) conds.push(`appid NOT IN (${excludeUrls.map(sq).join(',')})`);
  const { select, group, order } = buildAggSelect(groupBy);
  const lim = limit ? `LIMIT ${limit}` : '';
  const sql = `SELECT ${select} FROM ctv_agg_data WHERE ${conds.join(' AND ')} GROUP BY ${group} ORDER BY ${order} ${lim}`;
  return query(sql, db);
}

async function getHealthyCategoryTotals({ dateFrom, dateTo, region, urls = [], db }) {
  if (!urls.length) return [];
  const conds = [
    ...baseConds(dateFrom, dateTo, region),
    SERVED,
    "matchedby IS NOT NULL",
    `appid IN (${urls.map(sq).join(',')})`,
  ];
  const sql = `
    SELECT appid AS url, matchedby, SUM(total_count) AS req_served
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, matchedby
    ORDER BY req_served DESC
  `;
  return query(sql, db);
}

async function getUnmatchedUrlBreakdown({ dateFrom, dateTo, region, urls, db }) {
  if (!urls.length) return [];
  const conds = [
    ...baseConds(dateFrom, dateTo, region),
    FAILED,
    `appid IN (${urls.map(sq).join(',')})`,
  ];
  const sql = `
    SELECT appid AS url, SUM(total_count) AS req_total, uniq(content_id) AS content_count
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
    ORDER BY req_total DESC
  `;
  return query(sql, db);
}

// ── Platform Breakdown (Explore) ────────────────────────────────────────────
// Per-platform matchby distribution + a "how usable is this content" split,
// modeled on an ad-hoc match-quality analysis tool built directly against this
// table. Categories/order mirror MATCHBY_ORDER in services/failure-queue.js —
// must stay in sync since the SQL aliases (cat_pb_c, etc.) feed it directly.
const PB_STRONG_MATCHBY = ['PB_C', 'PB_U', 'PB_S', 'PB_TS'];
const PB_WEAK_MATCHBY   = ['PB_D', 'PB_DS', 'PB_G', 'PB_CAT'];
const PB_ALL_MATCHBY    = ['PB_C', 'PB_U', 'PB_TS', 'PB_S', 'PB_CAT', 'PB_G', 'PB_DS', 'PB_D', 'PB_R'];

// A row has "no usable data" when content_id, title, series, and url are all
// blank, a template placeholder, or (content_id only) iris-prefixed. Kept as a
// single-line expression (no embedded newlines) so it drops cleanly into one
// SELECT-column line wherever it's used, instead of breaking the line up.
const PB_FIELDS_BLANK_COND =
  "((content_id = '' OR content_id ILIKE '%iris%' OR match(content_id, '\\{\\{.*\\}\\}')) " +
  "AND (content_title = '' OR match(content_title, '\\{\\{.*\\}\\}') OR lower(content_title) = 'amc networks') " +
  "AND (content_series = '' OR match(content_series, '\\{\\{.*\\}\\}') OR lower(content_series) IN ('amc networks', '[sas_contentseries]')) " +
  "AND content_url = '')";

function pbNotEnoughDataCond() {
  const scope = [...PB_WEAK_MATCHBY.map(sq), "''"].join(',');
  return `(${PB_FIELDS_BLANK_COND} AND matchedby IN (${scope}))`;
}
function pbSomeDataAvailableCond() {
  return `(matchedby NOT IN (${PB_STRONG_MATCHBY.map(sq).join(',')}) AND NOT ${PB_FIELDS_BLANK_COND})`;
}
// ── Content Quality — Daily ─────────────────────────────────────────────────
// Field-presence metrics (NOT matchedby-based) — "is this row's content_id/
// title/series/url a non-empty value at all". Order here is the column order
// in the Content Quality — Daily table; keep in sync with the FE.
// "High Value" (has a strong identifying field), "Low Value" (nothing strong,
// but at least one weak/descriptive field), "No Value" (nothing at all) — a
// mutually exclusive 3-way partition of every row: every row falls into
// exactly one bucket, so the three sum to the day's total.
const PB_HIGH_VALUE_COND = "(content_id != '' OR content_title != '' OR content_series != '' OR content_url != '')";
const PB_LOW_VALUE_FIELDS_COND = "(content_genre != '' OR content_contentrating != '' OR content_cat != '')";

const PB_QUALITY_METRICS = [
  { code: 'content_id', label: 'Content ID',   field: 'content_id_present', cond: "content_id != ''" },
  { code: 'title',       label: 'Title',        field: 'title_present',      cond: "content_title != ''" },
  { code: 'series',      label: 'Series',       field: 'series_present',     cond: "content_series != ''" },
  { code: 'url',         label: 'URL',          field: 'url_present',        cond: "content_url != ''" },
  { code: 'genre',       label: 'Genre',        field: 'genre_present',      cond: "content_genre != ''" },
  { code: 'rating',      label: 'Rating',       field: 'rating_present',     cond: "content_contentrating != ''" },
  { code: 'iab_cat',     label: 'IAB Category', field: 'iab_cat_present',    cond: "content_cat != ''" },
  { code: 'high_value',  label: 'High Value Content', field: 'high_value_present', cond: PB_HIGH_VALUE_COND },
  { code: 'low_value',   label: 'Low Value Content',  field: 'low_value_present',  cond: `(NOT ${PB_HIGH_VALUE_COND} AND ${PB_LOW_VALUE_FIELDS_COND})` },
  { code: 'no_value',    label: 'No Value',           field: 'no_value_present',   cond: `(NOT ${PB_HIGH_VALUE_COND} AND NOT ${PB_LOW_VALUE_FIELDS_COND})` },
];

/** Extra WHERE condition for one drilldown metric — null means no extra filter (the "total" metric). */
// Two independent filter axes, ANDable in the same drilldown query:
//  - "matchedby" family: total/matched/not_matched/not_enough_data/some_data_available/<category code>
//  - "quality" family: <field>_present, incl. the high/low/no-value composites
// Split out so the drilldown row-view can combine one of each (e.g. "PB_G rows
// that also lack a title") instead of only ever filtering on one condition.
function pbMatchedbyCondition(filter) {
  if (!filter || filter === 'all' || filter === 'total') return null;
  if (filter === 'matched')             return SERVED;
  if (filter === 'not_matched')         return FAILED;
  if (filter === 'not_enough_data')     return pbNotEnoughDataCond();
  if (filter === 'some_data_available') return pbSomeDataAvailableCond();
  if (PB_ALL_MATCHBY.includes(filter))  return `matchedby = ${sq(filter)}`;
  return null;
}
function pbQualityCondition(filter) {
  if (!filter || filter === 'all') return null;
  const present = PB_QUALITY_METRICS.find(m => m.code + '_present' === filter);
  if (present) return present.cond;
  // "_missing" — the negation, e.g. so "PB_G rows that also lack a title" is
  // expressible as matchedbyFilter=PB_G + qualityFilter=title_missing.
  const missing = PB_QUALITY_METRICS.find(m => m.code + '_missing' === filter);
  return missing ? `NOT ${missing.cond}` : null;
}
/**
 * Legacy single-condition resolver — kept for callers that still pass one
 * `metric` value (Platform Breakdown, Matchby Daily, Content Quality Daily
 * all still do, and keep working unchanged). Classifies into whichever family
 * the value belongs to; the drilldown page itself uses the two functions
 * above directly so it can combine both families at once.
 */
function pbMetricCondition(metric) {
  return pbMatchedbyCondition(metric) ?? pbQualityCondition(metric);
}

/** One row per (date, appid): total + count of rows carrying each content field. Always live ClickHouse — the Redis snapshot only stores appid/matchedby/region/total, no content fields. */
async function getPubmaticContentQualityDailyRows({ dateFrom, dateTo, region, appids, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  if (appids) conds.push(appids.length ? `appid IN (${appids.map(sq).join(',')})` : '1 = 0');

  const selects = [
    'toString(date) AS date',
    'appid',
    'SUM(total_count) AS total',
    ...PB_QUALITY_METRICS.map(m => `sumIf(total_count, ${m.cond}) AS ${m.field}`),
  ];
  const sql = [
    'SELECT',
    selects.map(s => `  ${s}`).join(',\n'),
    'FROM ctv_agg_data',
    `WHERE ${conds.join('\n  AND ')}`,
    'GROUP BY date, appid',
  ].join('\n');
  const rows = await query(sql, db);
  return { rows, sql };
}

// ── Content quality intelligence (drilldown rows) ───────────────────────────
// Per-platform content_id format rules — seeded ONLY with confirmed platform
// knowledge. Every platform without an entry here is 'unclassified' rather
// than a guessed rule — add more as they're confirmed, don't invent them.
const PB_CID_FORMAT_RULES = {
  Tubi: { test: v => /^\d{4}$|^\d{6}$|^\d{9}$/.test(v), note: "Tubi catalogue ids are numeric, 4, 6, or 9 digits" },
};

const GARBAGE_TERMS_QUALITY = ['epg', 'vod', 'live']; // mirrors GARBAGE_GENERIC_TITLES below
const PLACEHOLDER_RE = /\{\{.*\}\}/;
const MIN_TEXT_LEN = 3;

function classifyContentId(platform, id) {
  if (!id) return { flag: 'missing', note: 'No content_id on this row' };
  if (PLACEHOLDER_RE.test(id)) return { flag: 'placeholder', note: 'Unfilled template placeholder' };
  if (/^iris/i.test(id)) return { flag: 'placeholder', note: 'iris-prefixed id (decommissioned)' };
  const rule = PB_CID_FORMAT_RULES[platform];
  if (!rule) return { flag: 'unclassified', note: `No content_id format rule defined yet for ${platform}` };
  return rule.test(id)
    ? { flag: 'matchable', note: rule.note }
    : { flag: 'non_matchable', note: `Doesn't match ${platform}'s known id format — ${rule.note}` };
}

function classifyQualityText(value, fieldName) {
  if (!value) return { flag: 'missing', note: `No ${fieldName} on this row` };
  if (PLACEHOLDER_RE.test(value)) return { flag: 'placeholder', note: 'Unfilled template placeholder' };
  if (GARBAGE_TERMS_QUALITY.includes(value.toLowerCase())) return { flag: 'generic', note: `Generic non-descriptive ${fieldName} ("${value}")` };
  if (value.trim().length < MIN_TEXT_LEN) return { flag: 'too_short', note: `${fieldName} shorter than ${MIN_TEXT_LEN} characters` };
  return { flag: 'ok', note: null };
}

/** Only meaningful for the presence metrics — returns null for everything else (no Quality column shown). */
function pbQualityFlagFor(metric, platform, row) {
  if (metric === 'content_id_present') return classifyContentId(platform, row.content_id);
  if (metric === 'title_present')      return classifyQualityText(row.content_title, 'title');
  if (metric === 'series_present')     return classifyQualityText(row.content_series, 'series');
  return null;
}

/** One row per appid: total + not-enough-data/some-data-available/not-matched + per-category sums. */
async function getPubmaticPlatformBreakdownAgg({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);

  const selects = [
    'appid',
    'SUM(total_count) AS total_sum',
    `sumIf(total_count, ${pbNotEnoughDataCond()}) AS not_enough_data`,
    `sumIf(total_count, ${pbSomeDataAvailableCond()}) AS some_data_available`,
    `sumIf(total_count, ${FAILED}) AS not_matched`,
    ...PB_ALL_MATCHBY.map(c => `sumIf(total_count, matchedby = ${sq(c)}) AS cat_${c.toLowerCase()}`),
  ];
  const sql = [
    'SELECT',
    selects.map(s => `  ${s}`).join(',\n'),
    'FROM ctv_agg_data',
    `WHERE ${conds.join('\n  AND ')}`,
    'GROUP BY appid',
    'ORDER BY total_sum DESC',
  ].join('\n');
  const rows = await query(sql, db);
  return { rows, sql };
}

/**
 * Individual content rows behind one platform + one breakdown metric (total,
 * not_enough_data, some_data_available, not_matched, or a matchby category
 * code) — the drilldown table opened in a new tab from Platform Breakdown.
 * appids/excludeAppids mirror getPubmaticTopUnmatched's knownAppids/excludeAppids
 * convention (inclusive list for a known platform, exclusive list for "Unknown").
 */
/** Shared appid/date/region/contentIdType/matchedby/quality WHERE-builder for both the row list and the summary queries below — keeps the two in lockstep so the summary always describes exactly the rows the list shows. */
function pbDrilldownConds({ dateFrom, dateTo, region, appids, excludeAppids, contentIdType, matchedbyFilter, qualityFilter }) {
  const conds = baseConds(dateFrom, dateTo, region);
  if (appids)        conds.push(appids.length ? `appid IN (${appids.map(sq).join(',')})` : '1 = 0');
  if (excludeAppids) conds.push(excludeAppids.length ? `appid NOT IN (${excludeAppids.map(sq).join(',')})` : '1 = 1');
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const mbc = pbMatchedbyCondition(matchedbyFilter);
  if (mbc) conds.push(mbc);
  const qc = pbQualityCondition(qualityFilter);
  if (qc) conds.push(qc);
  return conds;
}

async function getPubmaticPlatformDrilldown({ dateFrom, dateTo, region, appids = null, excludeAppids = null, matchedbyFilter, qualityFilter, contentIdType, limit = 100, offset = 0, db }) {
  const conds = pbDrilldownConds({ dateFrom, dateTo, region, appids, excludeAppids, contentIdType, matchedbyFilter, qualityFilter });

  const cols = ['content_title', 'content_series', 'content_id', 'content_url', 'content_genre', 'content_cat', 'content_contentrating', 'matchedby', 'appid', 'storeurl'];
  const sql = [
    'SELECT',
    [...cols, 'SUM(total_count) AS total_count'].map(c => `  ${c}`).join(',\n'),
    'FROM ctv_agg_data',
    `WHERE ${conds.join('\n  AND ')}`,
    'GROUP BY',
    cols.map(c => `  ${c}`).join(',\n'),
    'ORDER BY total_count DESC',
    `LIMIT ${limit + 1} OFFSET ${offset}`,
  ].join('\n');
  const rows = await query(sql, db);
  return { rows, sql };
}

/**
 * Distinct-content-ID summary (total / matched / unmatched) for the drilldown
 * row view. Shares pbDrilldownConds with the row-list query above, so the
 * "dynamic" summary always describes exactly the rows currently shown —
 * pass matchedbyFilter/qualityFilter for that; omit both (or pass 'all') for
 * the "static" header, which is the same shape scoped to platform+day only.
 */
async function getPubmaticDrilldownSummary({ dateFrom, dateTo, region, appids = null, excludeAppids = null, contentIdType, matchedbyFilter, qualityFilter, db }) {
  const conds = pbDrilldownConds({ dateFrom, dateTo, region, appids, excludeAppids, contentIdType, matchedbyFilter, qualityFilter });
  const sql = [
    'SELECT',
    [
      'SUM(total_count) AS total_requests',
      'uniqIf(content_id, content_id != \'\') AS total_content_ids',
      `uniqIf(content_id, content_id != '' AND ${SERVED}) AS matched_content_ids`,
    ].map(s => `  ${s}`).join(',\n'),
    'FROM ctv_agg_data',
    `WHERE ${conds.join('\n  AND ')}`,
  ].join('\n');
  const rows = await query(sql, db);
  return { row: rows[0] || { total_requests: 0, total_content_ids: 0, matched_content_ids: 0 }, sql };
}

async function getFailedContentRowsByUrls({ dateFrom, dateTo, region, urls, matchedBy, search = '', limit = 25, offset = 0, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED, `appid IN (${urls.map(sq).join(',')})`];
  if (search) conds.push(`(positionCaseInsensitive(content_id, ${sq(search)}) > 0 OR positionCaseInsensitive(appid, ${sq(search)}) > 0)`);
  const mbCond = matchedBy === 'Unmatched' ? null : (matchedBy ? `matchedby = ${sq(matchedBy)}` : null);
  const sql = `
    SELECT content_id AS contentid, appid AS url, '' AS channel,
           SUM(total_count) AS req_total,
           any(matchedby) AS matchedby, '' AS segment,
           any(content_title) AS title, any(content_series) AS series,
           '' AS season, '' AS episode, 1 AS isbrandsafe
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY content_id, appid
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
    LIMIT ${limit} OFFSET ${offset}
  `;
  return query(sql, db);
}

async function getServedContentRowsByUrls({ dateFrom, dateTo, region, urls, matchedBy, search = '', limit = 25, offset = 0, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), SERVED, `appid IN (${urls.map(sq).join(',')})`];
  if (search) conds.push(`(positionCaseInsensitive(content_id, ${sq(search)}) > 0 OR positionCaseInsensitive(appid, ${sq(search)}) > 0)`);
  const mbCond = matchedBy ? `matchedby = ${sq(matchedBy)}` : null;
  const sql = `
    SELECT content_id AS contentid, appid AS url, '' AS channel,
           SUM(total_count) AS req_total,
           any(matchedby) AS matchedby, '' AS segment,
           any(content_title) AS title, any(content_series) AS series,
           '' AS season, '' AS episode, 1 AS isbrandsafe
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY content_id, appid
    ${mbCond ? `HAVING ${mbCond}` : ''}
    ORDER BY req_total DESC
    LIMIT ${limit} OFFSET ${offset}
  `;
  return query(sql, db);
}

// Stub wrappers for CSV export (return same shape as TTD versions)
async function getAllFailedContentRowsByUrls(params)         { return getFailedContentRowsByUrls({ ...params, limit: 10000, offset: 0 }); }
async function getAllFailedContentRowsExcludingUrls(params)  { return []; }
async function getAllServedContentRowsByUrls(params)         { return getServedContentRowsByUrls({ ...params, limit: 10000, offset: 0 }); }
async function getAllServedContentRowsExcludingUrls(params)  { return []; }
async function getFailedContentRowsExcludingUrls(params)    { return []; }
async function getServedContentRowsExcludingUrls(params)    { return []; }

/**
 * KPI summary + known-vs-unknown platform split for the Pubmatic dashboard.
 * knownAppIds = list from platform_url_mapping (resolved in service layer).
 */
async function getPubmaticKpiSummary({ dateFrom, dateTo, region, knownAppIds = [], db }) {
  const baseConds = [`date >= '${dateFrom}'`, `date <= '${dateTo}'`];
  if (region && region !== 'all') baseConds.push(`region = ${sq(region)}`);
  const where = baseConds.join(' AND ');

  const knownIn = knownAppIds.length ? knownAppIds.map(sq).join(',') : "'__NONE__'";

  const [kpi, matchedRows, unmatchedRows, split, platformRows, contentIds, contentIdsMatched, servedHitsRows, matchedContentTotalRequests] = await Promise.all([
    // Total hits + total unique (content_id, appid) pairs + raw row count
    query(`
      SELECT SUM(total_count)        AS total_hits,
             uniq(content_id, appid) AS unique_total,
             COUNT(*)                AS total_rows
      FROM ctv_agg_data WHERE ${where}
    `, db),

    // Unique pairs that HAD a match (matchedby is set)
    query(`
      SELECT uniq(content_id, appid) AS unique_matched
      FROM ctv_agg_data
      WHERE ${where} AND matchedby != '' AND matchedby IS NOT NULL
    `, db),

    // Unique pairs that had NO match (matchedby is empty)
    query(`
      SELECT uniq(content_id, appid) AS unique_unmatched
      FROM ctv_agg_data
      WHERE ${where} AND (matchedby = '' OR matchedby IS NULL)
    `, db),

    // Known vs unknown platform split (by total_count)
    query(`
      SELECT
        SUM(if(appid IN (${knownIn}), total_count, 0))     AS known_hits,
        SUM(if(appid NOT IN (${knownIn}), total_count, 0)) AS unknown_hits
      FROM ctv_agg_data WHERE ${where}
    `, db),

    // Per-appid breakdown — resolved to platform names in service layer
    query(`
      SELECT appid, SUM(total_count) AS hits
      FROM ctv_agg_data WHERE ${where}
      GROUP BY appid ORDER BY hits DESC LIMIT 200
    `, db),

    // Unique distinct content IDs (regardless of appid)
    query(`
      SELECT uniq(content_id) AS unique_content_ids
      FROM ctv_agg_data WHERE ${where}
    `, db),

    // Unique distinct content IDs that were matched
    query(`
      SELECT uniq(content_id) AS unique_content_matched
      FROM ctv_agg_data
      WHERE ${where} AND matchedby != '' AND matchedby IS NOT NULL
    `, db),

    // Total served requests (matched hits) + raw served row count
    query(`
      SELECT SUM(total_count) AS served_hits,
             COUNT(*)         AS served_rows
      FROM ctv_agg_data
      WHERE ${where} AND matchedby != '' AND matchedby IS NOT NULL
    `, db),

    // Total requests (matched + unmatched) for content IDs that were matched at least once
    query(`
      SELECT SUM(total_count) AS matched_content_total_requests
      FROM ctv_agg_data
      WHERE ${where}
        AND content_id IN (
          SELECT content_id FROM ctv_agg_data
          WHERE ${where} AND matchedby != '' AND matchedby IS NOT NULL
          GROUP BY content_id
        )
    `, db),
  ]);

  return {
    kpi:                        kpi[0]                      || {},
    matched:                    matchedRows[0]               || {},
    unmatched:                  unmatchedRows[0]             || {},
    split:                      split[0]                    || {},
    platformRows,
    contentIds:                 contentIds[0]                || {},
    contentIdsMatched:          contentIdsMatched[0]         || {},
    servedHits:                 servedHitsRows[0]            || {},
    matchedContentTotalRequests: matchedContentTotalRequests[0] || {},
  };
}


/**
 * Returns all distinct appids seen in the date range,
 * with their total hit count. Service resolves known/unknown via urlMap.
 */
async function getPubmaticDistinctAppids({ dateFrom, dateTo, region, db }) {
  const conds = [`date >= '${dateFrom}'`, `date <= '${dateTo}'`];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT appid, SUM(total_count) AS hits
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
    ORDER BY hits DESC
  `;
  return query(sql, db);
}

/**
 * Returns all distinct content_ids seen via the given appids in the date range.
 * Used to compute per-platform content ID coverage against dpttd datasets.
 */
async function getPubmaticDistinctContentIdsByAppids({ dateFrom, dateTo, region, appids, db }) {
  if (!appids.length) return [];
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    `appid IN (${appids.map(sq).join(',')})`,
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT appid, content_id
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, content_id
  `;
  return query(sql, db);
}

// getPubmaticDistinctContentIds disabled — cross-server content_id approach abandoned.
// Replaced by getPubmaticContentGap which uses matchedby within Pubmatic's own data.

/**
 * Per-appid breakdown of matched vs unmatched distinct content_ids.
 * Sorted by unmatched descending — tells you which platforms to scrape next.
 */
async function getPubmaticContentGap({ dateFrom, dateTo, region, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const sql = `
    SELECT
      appid,
      uniq(content_id)                                                             AS total_distinct,
      uniqIf(content_id, matchedby != '' AND matchedby IS NOT NULL)                AS matched,
      uniqIf(content_id, matchedby = ''  OR  matchedby IS NULL)                   AS unmatched
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
    ORDER BY unmatched DESC
  `;
  return query(sql, db);
}

/**
 * Returns exact distinct content_id counts for a date range.
 * Used by getPubmaticSummarySvc alongside Redis data — uniq counts
 * cannot be summed across day keys without overcounting.
 */
async function getPubmaticContentCounts({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = [`date >= '${dateFrom}'`, `date <= '${dateTo}'`];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      uniq(content_id)                                                     AS unique_content_ids,
      uniqIf(content_id, matchedby != '' AND matchedby IS NOT NULL)        AS unique_content_matched
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
  `;
  const rows = await query(sql, db);
  return rows[0] || {};
}

const MATCHBY_TYPES = ['PB_C', 'PB_U', 'PB_TS', 'PB_S', 'PB_CAT', 'PB_G', 'PB_DS', 'PB_D', 'PB_R'];

/**
 * Per-matchedby row count and total hits for the 4 known Pubmatic match categories.
 */
async function getPubmaticMatchbyBreakdown({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = [
    `date >= '${dateFrom}'`,
    `date <= '${dateTo}'`,
    `matchedby IN (${MATCHBY_TYPES.map(sq).join(',')})`,
  ];
  if (region && region !== 'all') conds.push(`region = ${sq(region)}`);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      matchedby,
      appid,
      count()           AS total_rows,
      SUM(total_count)  AS total_hits
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY matchedby, appid
    ORDER BY total_hits DESC
  `;
  return query(sql, db);
}

/**
 * IRIS vs NON-IRIS split over rows that carry a content_id.
 * PB_C is the content-ID-based match category.
 */
async function getPubmaticContentIdDistribution({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), `content_id != ''`];
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      content_id ilike '%iris%'               AS is_iris,
      SUM(total_count)                        AS total_requests,
      sumIf(total_count, matchedby = 'PB_C')  AS pbc_matched
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY is_iris
  `;
  return query(sql, db);
}

async function getPubmaticEnrichmentBreakdown({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      appid,
      SUM(total_count)                                               AS total_requests,
      sumIf(total_count, ${SERVED})                                  AS matched,
      sumIf(total_count, ${FAILED})                                  AS unmatched,
      uniqIf(content_id, ${FAILED} AND content_id != '')             AS distinct_unmatched_ids
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
  `;
  return query(sql, db);
}

/**
 * Per-(appid, matchby category) hits — feeds the per-platform category
 * drill-down inside the Enrichment Opportunity accordion.
 */
async function getPubmaticEnrichmentMatchbyBreakdown({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = [
    ...baseConds(dateFrom, dateTo, region),
    `matchedby IN (${MATCHBY_TYPES.map(sq).join(',')})`,
  ];
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      appid,
      matchedby,
      SUM(total_count)  AS total_hits,
      count()           AS total_rows
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, matchedby
  `;
  return query(sql, db);
}

/** Grand total for a period — replaces the Redis grand total when an iris filter is active. */
async function getPubmaticTotalHits({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT SUM(total_count) AS total, sumIf(total_count, ${SERVED}) AS served,
           count() AS total_rows, countIf(${SERVED}) AS served_rows
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
  `;
  const rows = await query(sql, db);
  return rows[0] || {};
}

/**
 * Per-day totals for the filtered KPI summary (replaces the Redis day snapshots
 * when an iris filter is active).
 */
async function getPubmaticDailyAgg({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT toString(date) AS date,
           SUM(total_count) AS total, sumIf(total_count, ${SERVED}) AS served,
           count() AS total_rows, countIf(${SERVED}) AS served_rows
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY date
    ORDER BY date ASC
  `;
  return query(sql, db);
}

/** Per-appid totals for the filtered KPI summary's platform breakdown. */
async function getPubmaticAppidAgg({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT appid, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
  `;
  return query(sql, db);
}

/**
 * Highest-volume unmatched appid+content_id pairs — a ranked triage worklist,
 * generalizing the "Unknown" list buried inside Matchby Breakdown into its
 * own view. Rows with a blank content_id are appid-level noise (not a specific
 * asset anyone could enrich) — excluded unless includeNoContentId is set.
 * knownAppids, when passed, restricts to appids resolved in platform_url_mapping
 * (resolved in the service layer) — filtering here, before LIMIT/OFFSET, keeps
 * pagination consistent.
 */
// Generic non-descriptive titles seen in real unmatched data — industry jargon
// standing in for a real title (not a template-placeholder pattern like {{...}}).
const GARBAGE_GENERIC_TITLES = ['epg', 'vod', 'live'];

async function getPubmaticTopUnmatched({ dateFrom, dateTo, region, includeNoContentId = false, knownAppids = null, excludeAppids = null, search = '', hideGarbage = false, knownPlatformNames = [], limit = 50, offset = 0, contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED];
  if (!includeNoContentId) conds.push(`content_id != ''`);
  if (knownAppids) conds.push(knownAppids.length ? `appid IN (${knownAppids.map(sq).join(',')})` : '1 = 0');
  if (excludeAppids?.length) conds.push(`appid NOT IN (${excludeAppids.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(appid, ${sq(search)}) > 0 OR positionCaseInsensitive(content_id, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(content_id, '\\{\\{.*\\}\\}')
      OR match(content_title, '\\{\\{.*\\}\\}')
      OR lower(content_title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT appid, content_id, any(content_title) AS title, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, content_id
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return query(sql, db);
}

/**
 * Distinct unknown (unmapped) appids ranked by total hits — populates the
 * Platform filter dropdown when scope is "Unknown", since showing known
 * platform names there wouldn't be selectable/meaningful in that mode.
 * Deliberately duplicates getPubmaticTopUnmatched's condition-building rather
 * than sharing it, so that function's already-verified query stays untouched.
 * Always scoped to the unknown set (appid NOT IN knownAppids) — capped at 200
 * rows since this feeds a dropdown, not a paginated table.
 */
async function getPubmaticUnknownAppids({ dateFrom, dateTo, region, includeNoContentId = false, knownAppids = [], search = '', hideGarbage = false, knownPlatformNames = [], contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED];
  if (!includeNoContentId) conds.push(`content_id != ''`);
  conds.push(knownAppids.length ? `appid NOT IN (${knownAppids.map(sq).join(',')})` : '1 = 1');
  if (search) conds.push(`(positionCaseInsensitive(appid, ${sq(search)}) > 0 OR positionCaseInsensitive(content_id, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(content_id, '\\{\\{.*\\}\\}')
      OR match(content_title, '\\{\\{.*\\}\\}')
      OR lower(content_title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT appid, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
    ORDER BY total DESC
    LIMIT 200
  `;
  return query(sql, db);
}

/**
 * Ranked distinct field VALUES (title or exploded genre tag) by total unmatched
 * volume — feeds the Top Unmatched "Group by" selector's title/genre modes.
 * Genre is comma-separated (e.g. "GENRE_DRAMA,GENRE_FOREIGN") so it's exploded
 * via arrayJoin in an inner subquery (mirrors ctvStats.repo.js's
 * getSegmentRankings pattern) before the outer SUM/GROUP BY — a row can then
 * count toward more than one genre bucket, same accepted tradeoff as segments.
 * Title has no such multi-value concern — grouped directly.
 */
async function getPubmaticUnmatchedGroupedByField({ dateFrom, dateTo, region, field, includeNoContentId = false, knownAppids = null, excludeAppids = null, search = '', hideGarbage = false, knownPlatformNames = [], contentIdType, limit = 50, offset = 0, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED];
  if (!includeNoContentId) conds.push(`content_id != ''`);
  if (knownAppids) conds.push(knownAppids.length ? `appid IN (${knownAppids.map(sq).join(',')})` : '1 = 0');
  if (excludeAppids?.length) conds.push(`appid NOT IN (${excludeAppids.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(appid, ${sq(search)}) > 0 OR positionCaseInsensitive(content_id, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(content_id, '\\{\\{.*\\}\\}')
      OR match(content_title, '\\{\\{.*\\}\\}')
      OR lower(content_title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);

  const sql = field === 'genre'
    ? `
      SELECT val, SUM(total) AS total
      FROM (
        SELECT trimBoth(arrayJoin(splitByChar(',', content_genre))) AS val, total_count AS total
        FROM ctv_agg_data
        WHERE ${conds.join(' AND ')}
      )
      WHERE val != ''
      GROUP BY val
      ORDER BY total DESC
      LIMIT ${limit + 1} OFFSET ${offset}
    `
    : `
      SELECT content_title AS val, SUM(total_count) AS total
      FROM ctv_agg_data
      WHERE ${conds.join(' AND ')}
      GROUP BY content_title
      ORDER BY total DESC
      LIMIT ${limit + 1} OFFSET ${offset}
    `;
  return query(sql, db);
}

/**
 * Drill-down behind ONE grouped title/genre bucket — ranked appid+content_id
 * rows whose title matches exactly, or whose exploded genre tags include the
 * value. Same output shape as getPubmaticTopUnmatched so the FE can reuse its
 * existing row rendering and detail-drawer wiring unchanged.
 */
async function getPubmaticUnmatchedGroupedItems({ dateFrom, dateTo, region, field, value, includeNoContentId = false, knownAppids = null, excludeAppids = null, search = '', hideGarbage = false, knownPlatformNames = [], contentIdType, limit = 50, offset = 0, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED];
  if (!includeNoContentId) conds.push(`content_id != ''`);
  if (knownAppids) conds.push(knownAppids.length ? `appid IN (${knownAppids.map(sq).join(',')})` : '1 = 0');
  if (excludeAppids?.length) conds.push(`appid NOT IN (${excludeAppids.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(appid, ${sq(search)}) > 0 OR positionCaseInsensitive(content_id, ${sq(search)}) > 0)`);
  if (hideGarbage) {
    const junkTitles = [...GARBAGE_GENERIC_TITLES, ...knownPlatformNames.map(p => p.toLowerCase())];
    conds.push(`NOT (
      match(content_id, '\\{\\{.*\\}\\}')
      OR match(content_title, '\\{\\{.*\\}\\}')
      OR lower(content_title) IN (${junkTitles.map(sq).join(',')})
    )`);
  }
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  if (field === 'genre') conds.push(`has(splitByChar(',', content_genre), ${sq(value)})`);
  else conds.push(`content_title = ${sq(value)}`);

  const sql = `
    SELECT appid, content_id, any(content_title) AS title, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, content_id
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return query(sql, db);
}

/**
 * Full detail for a single Top Unmatched row (one exact appid+content_id pair) —
 * a representative metadata record (content descriptors from ctv_agg_data,
 * picked via any() since these are already unmatched rows and can't be
 * cross-referenced against a canonical source) plus a date x region volume
 * breakdown. Deliberately NOT aliasing any column to its own raw name (see the
 * ILLEGAL_AGGREGATION bug fixed elsewhere in this file) even though nothing
 * here currently filters on these columns — cheap insurance against the same
 * class of bug if a filter is added later.
 */
async function getPubmaticUnmatchedMeta({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED, `appid = ${sq(appid)}`, `content_id = ${sq(contentId)}`];
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      any(content_title)          AS itemTitle,
      any(content_genre)          AS genre,
      any(content_cat)            AS category,
      any(content_producer_name)  AS producerName,
      any(content_network_name)   AS networkName,
      any(content_channel_name)   AS channelName,
      any(content_language)       AS contentLanguage,
      any(content_contentrating)  AS contentRating,
      any(content_userrating)     AS userRating,
      any(content_livestream)     AS isLivestream,
      any(content_series)         AS seriesName,
      any(content_season)         AS seasonNum,
      any(content_episode)        AS episodeNum,
      any(pageurl)                AS pageUrl,
      any(storeurl)               AS storeUrl,
      SUM(total_count)            AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, content_id
  `;
  const rows = await query(sql, db);
  return rows[0] || null;
}

/** Date x region volume breakdown for a single appid+content_id pair. */
async function getPubmaticUnmatchedByDayRegion({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), FAILED, `appid = ${sq(appid)}`, `content_id = ${sq(contentId)}`];
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT toString(date) AS date, region, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY date, region
    ORDER BY date ASC
  `;
  return query(sql, db);
}

/**
 * Per-appid, per-matchedby matched totals — feeds the "Top Matched" outer
 * table (platform x category, ranked by volume). Returns raw per-appid rows;
 * the service resolves appid -> platform and re-aggregates in JS, same as
 * getPubmaticEnrichmentBreakdownSvc already does elsewhere in this codebase.
 * knownAppids/excludeAppids reuse the exact same IN/NOT-IN mechanism as
 * getPubmaticTopUnmatched (specific platform, or the Known/Unknown scope).
 */
async function getPubmaticMatchedByPlatform({ dateFrom, dateTo, region, knownAppids = null, excludeAppids = null, categories = [], contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), `matchedby IN (${MATCHBY_TYPES.map(sq).join(',')})`];
  if (knownAppids) conds.push(knownAppids.length ? `appid IN (${knownAppids.map(sq).join(',')})` : '1 = 0');
  if (excludeAppids?.length) conds.push(`appid NOT IN (${excludeAppids.map(sq).join(',')})`);
  if (categories.length) conds.push(`matchedby IN (${categories.map(sq).join(',')})`);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT appid, matchedby, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, matchedby
  `;
  return query(sql, db);
}

/**
 * Distinct unknown (unmapped) appids ranked by MATCHED hits — populates the
 * Top Matched Platform filter dropdown when scope is "Unknown". Deliberately
 * separate from getPubmaticUnknownAppids (that one is FAILED-scoped and feeds
 * Top Unmatched) since the ranking here reflects matched volume, which can
 * differ per appid.
 */
async function getPubmaticMatchedUnknownAppids({ dateFrom, dateTo, region, knownAppids = [], categories = [], contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), `matchedby IN (${MATCHBY_TYPES.map(sq).join(',')})`];
  conds.push(knownAppids.length ? `appid NOT IN (${knownAppids.map(sq).join(',')})` : '1 = 1');
  if (categories.length) conds.push(`matchedby IN (${categories.map(sq).join(',')})`);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT appid, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid
    ORDER BY total DESC
    LIMIT 200
  `;
  return query(sql, db);
}

/**
 * Ranked appid+content_id rows behind ONE (platform, category) Top Matched
 * row — the "why" drill-down. Mirrors getPubmaticTopUnmatched's shape but
 * matched (one specific category) instead of unmatched, scoped to one
 * platform's appids (knownAppids) or the Unknown bucket (excludeAppids).
 */
async function getPubmaticMatchedContentRows({ dateFrom, dateTo, region, category, knownAppids = null, excludeAppids = null, search = '', contentIdType, limit = 50, offset = 0, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), `matchedby = ${sq(category)}`];
  if (knownAppids) conds.push(knownAppids.length ? `appid IN (${knownAppids.map(sq).join(',')})` : '1 = 0');
  if (excludeAppids?.length) conds.push(`appid NOT IN (${excludeAppids.map(sq).join(',')})`);
  if (search) conds.push(`(positionCaseInsensitive(appid, ${sq(search)}) > 0 OR positionCaseInsensitive(content_id, ${sq(search)}) > 0)`);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT appid, content_id, any(content_title) AS title, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, content_id
    ORDER BY total DESC
    LIMIT ${limit + 1} OFFSET ${offset}
  `;
  return query(sql, db);
}

/**
 * Full detail for a single Top Matched content row (one exact appid+content_id
 * pair) — matched counterpart of getPubmaticUnmatchedMeta/ByDayRegion (SERVED
 * instead of FAILED). Kept as separate functions rather than a shared
 * parameterized one, so neither the existing unmatched detail queries nor this
 * new one risk regressing the other.
 */
async function getPubmaticMatchedMeta({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), SERVED, `appid = ${sq(appid)}`, `content_id = ${sq(contentId)}`];
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT
      any(content_title)          AS itemTitle,
      any(content_genre)          AS genre,
      any(content_cat)            AS category,
      any(content_producer_name)  AS producerName,
      any(content_network_name)   AS networkName,
      any(content_channel_name)   AS channelName,
      any(content_language)       AS contentLanguage,
      any(content_contentrating)  AS contentRating,
      any(content_userrating)     AS userRating,
      any(content_livestream)     AS isLivestream,
      any(content_series)         AS seriesName,
      any(content_season)         AS seasonNum,
      any(content_episode)        AS episodeNum,
      any(pageurl)                AS pageUrl,
      any(storeurl)               AS storeUrl,
      any(matchedby)               AS matchedByCode,
      SUM(total_count)            AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY appid, content_id
  `;
  const rows = await query(sql, db);
  return rows[0] || null;
}

/** Date x region volume breakdown for a single matched appid+content_id pair. */
async function getPubmaticMatchedByDayRegion({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }) {
  const conds = [...baseConds(dateFrom, dateTo, region), SERVED, `appid = ${sq(appid)}`, `content_id = ${sq(contentId)}`];
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT toString(date) AS date, region, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY date, region
    ORDER BY date ASC
  `;
  return query(sql, db);
}

/**
 * Per-day, per-appid, per-matchedby totals — the same shape as the Redis day
 * snapshots (pubmaticRedis.repo.js loadRowsByDay), but computed live from
 * ClickHouse with the IRIS/NON-IRIS filter applied. Redis snapshots don't
 * carry content_id-level detail, so they can't apply that split; this is the
 * fallback used by the Daily Matchby table and Enrichment Trend when a
 * contentIdType filter is active.
 */
async function getPubmaticMatchbyDailyRows({ dateFrom, dateTo, region, contentIdType, db }) {
  const conds = baseConds(dateFrom, dateTo, region);
  const ic = irisCond(contentIdType);
  if (ic) conds.push(ic);
  const sql = `
    SELECT toString(date) AS date, appid, matchedby, SUM(total_count) AS total
    FROM ctv_agg_data
    WHERE ${conds.join(' AND ')}
    GROUP BY date, appid, matchedby
  `;
  return query(sql, db);
}

module.exports = {
  getPubmaticContentCounts,
  getPubmaticDistinctAppids,
  getPubmaticDistinctContentIdsByAppids,
  getPubmaticContentGap,
  getPubmaticMatchbyBreakdown,
  getPubmaticContentIdDistribution,
  getPubmaticEnrichmentBreakdown,
  getPubmaticEnrichmentMatchbyBreakdown,
  getPubmaticTotalHits,
  getPubmaticDailyAgg,
  getPubmaticAppidAgg,
  getPubmaticTopUnmatched,
  getPubmaticUnknownAppids,
  getPubmaticUnmatchedMeta,
  getPubmaticUnmatchedByDayRegion,
  getPubmaticUnmatchedGroupedByField,
  getPubmaticUnmatchedGroupedItems,
  getPubmaticMatchedByPlatform,
  getPubmaticMatchedUnknownAppids,
  getPubmaticMatchedContentRows,
  getPubmaticMatchedMeta,
  getPubmaticMatchedByDayRegion,
  getPubmaticMatchbyDailyRows,
  getPubmaticKpiSummary,
  getPubmaticPlatformBreakdownAgg,
  getPubmaticPlatformDrilldown,
  getPubmaticDrilldownSummary,
  pbMatchedbyCondition,
  pbQualityCondition,
  getPubmaticContentQualityDailyRows,
  pbQualityFlagFor,
  PB_QUALITY_METRICS,
  getCtvFailedAgg,
  getCtvTotalAgg,
  getHealthyCategoryTotals,
  getUnmatchedUrlBreakdown,
  getFailedContentRowsByUrls,
  getServedContentRowsByUrls,
  getAllFailedContentRowsByUrls,
  getAllFailedContentRowsExcludingUrls,
  getAllServedContentRowsByUrls,
  getAllServedContentRowsExcludingUrls,
  getFailedContentRowsExcludingUrls,
  getServedContentRowsExcludingUrls,
};
