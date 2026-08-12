/**
 * services/exploreQuery.js
 *
 * "Ask the data" — natural language → guarded read-only SQL → results.
 * Pubmatic (ctv_agg_data) only for now; a TTD variant comes later.
 *
 *   NL prompt → Claude (schema + rules, cached) → { sql } → guardSql → ClickHouse (readonly, capped)
 *
 * The generated SQL is always returned to the caller so the UI can show exactly
 * what ran.
 */

const { queryClickHouseReadonly } = require('../db/clickhouse');
const { getPartnerConfig, resolveDb } = require('../db/databases');
const { generateSql } = require('./anthropicClient');
const { guardSql } = require('./sqlGuard');

const PUB = getPartnerConfig('Pubmatic');

// Stable schema + rules — cached by the Anthropic prompt cache. Keep byte-stable.
const PUBMATIC_SYSTEM_PROMPT = `You translate a user's plain-English question into ONE read-only ClickHouse SQL query over the PubMatic CTV table, then return it as JSON.

TABLE: ctv_agg_data — one row per (appid, matchedby, content_id, region, date, hour) aggregate.
COLUMNS:
- appid           String   — app bundle ID / URL (the "platform" identifier). e.g. 'roku.tubitv', 'tv.pluto.roku'.
- content_id      String   — content identifier. IRIS content = content_id ILIKE '%iris%'.
- matchedby       String   — match category, or '' (empty) when the request was NOT matched. Categories:
                             PB_C (ContentId), PB_U (URL), PB_TS (Title & Series), PB_S (Series),
                             PB_CAT (Category), PB_G (Genre), PB_DS (Domain Slug), PB_D (Domain), PB_R (Rating).
- total_count     UInt64   — request count for the row. ALWAYS aggregate with SUM(total_count). Never COUNT(*) for volume.
- region          String   — region code, e.g. 'us-east-1', 'euc-1', 'apse-1'.
- date            String   — 'YYYY-MM-DD'. This is the partition key.
- hour            Int32    — hour of day 0-23.
- content_title   String   — title (use any(content_title) when grouping).
- content_series  String   — series (use any(content_series) when grouping).
- content_season  String, content_episode String — use any() when grouping.
- categories      Array(String) — segment tags; render with arrayStringConcat(categories, ',').

RULES — follow every one:
1. Output exactly ONE statement. It MUST be a SELECT (a leading WITH … SELECT is fine). Never write/DDL.
2. ALWAYS include a date filter using the provided date range: date >= '<from>' AND date <= '<to>'.
3. "matched"/"served"/"enriched" = matchedby != ''. "unmatched"/"failed" = matchedby = ''.
4. "requests"/"volume"/"hits" = SUM(total_count). Match rate = SUM(total_count) where matched ÷ SUM(total_count).
5. Apply the region filter (region = '<region>') only when a specific region is given (not "all").
6. Prefer appid for "platform"/"app". There is no separate platform-name column.
7. Always add an explicit LIMIT (<= 1000). Order results by the most relevant metric DESC.
8. Only query ctv_agg_data. Never reference other tables, system tables, or table functions.

Return JSON: { "sql": "<the query>", "explanation": "<one sentence describing the result>" }.`;

/** Build the per-request user prompt (question + run context). */
function buildUserPrompt({ prompt, dateFrom, dateTo, region }) {
  const lines = [
    `Date range: ${dateFrom} to ${dateTo}.`,
    region && region !== 'all' ? `Region: ${region}.` : `Region: all (do not filter by region).`,
    '',
    `Question: ${prompt}`,
  ];
  return lines.join('\n');
}

async function exploreQuerySvc({ prompt, dateFrom, dateTo, region = 'all', partner = 'Pubmatic' }) {
  if (!prompt || !prompt.trim()) {
    return { ok: false, stage: 'input', error: 'Please enter a question.' };
  }

  // 1. NL → SQL
  let generated;
  try {
    generated = await generateSql(PUBMATIC_SYSTEM_PROMPT, buildUserPrompt({ prompt, dateFrom, dateTo, region }));
  } catch (err) {
    if (err.code === 'NO_API_KEY') return { ok: false, stage: 'config', error: 'AI query is not configured on the server (missing API key).' };
    if (err.code === 'REFUSAL')    return { ok: false, stage: 'model', error: 'The request was declined. Try rephrasing your question.' };
    return { ok: false, stage: 'model', error: `Could not generate a query: ${err.message}` };
  }

  // 2. Guard the SQL string
  const guard = guardSql(generated.sql);
  if (!guard.ok) {
    return { ok: false, stage: 'guard', error: guard.reason, sql: generated.sql, explanation: generated.explanation };
  }

  // 3. Execute read-only + capped
  try {
    const db = resolveDb(partner);
    const { columns, rows, ms } = await queryClickHouseReadonly(
      guard.sql, db,
      { host: PUB.host, user: PUB.user, password: PUB.password },
      { maxResultRows: 1000, maxExecutionTime: 20 },
    );
    return {
      ok: true,
      sql: guard.sql,
      explanation: generated.explanation,
      columns,
      rows,
      rowCount: rows.length,
      truncated: rows.length >= 1000,
      ms,
    };
  } catch (err) {
    return { ok: false, stage: 'execution', error: err.message, sql: guard.sql, explanation: generated.explanation };
  }
}

module.exports = { exploreQuerySvc };
