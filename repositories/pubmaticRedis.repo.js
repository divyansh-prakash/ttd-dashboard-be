/**
 * repositories/pubmaticRedis.repo.js
 *
 * Reads Pubmatic aggregated data from Redis.
 * All values were written by scripts/pubmatic-snapshot.js.
 *
 * Storage format:
 *   ctv:pubmatic:day:YYYY-MM-DD     → gzip+base64 JSON array of row objects
 *   ctv:pubmatic:summary:YYYY-MM-DD → plain JSON scalar summary object
 */

const zlib          = require('zlib');
const { promisify } = require('util');
const { REDIS }     = require('../config/pubmatic-columns');

const gunzip = promisify(zlib.gunzip);

// Lazy singleton — created on first use, shared across all calls.
let _redis = null;

function getRedis() {
  if (_redis) return _redis;
  const { createClient } = require('redis');
  _redis = createClient({
    socket: {
      host: process.env.REDIS_HOST,
      port: Number(process.env.REDIS_PORT ?? 6379),
    },
    ...(process.env.REDIS_PASSWORD ? { password: process.env.REDIS_PASSWORD } : {}),
  });
  // Without this handler, a dropped connection (e.g. ECONNRESET) is an
  // unhandled 'error' event and crashes the whole Node process — the client
  // itself already auto-reconnects, so logging is enough here.
  _redis.on('error', err => console.error('[pubmaticRedis] client error:', err.message));
  _redis.connect().catch(err => console.error('[pubmaticRedis] connect error:', err.message));
  return _redis;
}


// ── Internal helpers ──────────────────────────────────────────────────────────

function datesInRange(dateFrom, dateTo) {
  const dates = [];
  const cur   = new Date(dateFrom);
  const end   = new Date(dateTo);
  while (cur <= end) {
    dates.push(cur.toISOString().slice(0, 10));
    cur.setDate(cur.getDate() + 1);
  }
  return dates;
}

async function decodeRows(encoded) {
  const compressed = Buffer.from(encoded, 'base64');
  const json       = (await gunzip(compressed)).toString('utf8');
  return JSON.parse(json);
}


// ── Public API ────────────────────────────────────────────────────────────────

/**
 * Loads and decompresses all day keys in the date range.
 * Returns { byDay: Map<date, rows[]>, flat: rows[] }
 * Optionally filters by region if region !== 'all'.
 */
async function loadRowsByDay(dateFrom, dateTo, region) {
  const redis  = getRedis();
  const dates  = datesInRange(dateFrom, dateTo);
  const keys   = dates.map(REDIS.dayKey);
  const values = await redis.mGet(keys);

  const byDay = new Map();
  const flat  = [];

  for (let i = 0; i < dates.length; i++) {
    if (!values[i]) continue;
    const rows    = await decodeRows(values[i]);
    const filtered = region && region !== 'all'
      ? rows.filter(r => r.region === region)
      : rows;
    if (filtered.length) byDay.set(dates[i], filtered);
    // Element-wise push: spread (`push(...filtered)`) overflows the call stack
    // once a day snapshot exceeds V8's max argument count (~100k rows).
    for (const r of filtered) flat.push(r);
  }

  return { byDay, flat };
}

/**
 * Loads and decompresses all day keys in the date range.
 * Returns a flat array of row objects: { appid, matchedby, region, total, distinct_cids }
 * Optionally filters by region if region !== 'all'.
 */
async function loadRows(dateFrom, dateTo, region) {
  const { flat } = await loadRowsByDay(dateFrom, dateTo, region);
  return flat;
}

/**
 * Loads and sums summary keys for the date range.
 * Returns { totalRows, servedRows } — these are additive across days.
 *
 * Note: distinct content ID counts in summary keys are NOT additive across days
 * (same content_id can appear on multiple days). Use getPubmaticContentCounts()
 * in pubmaticStats.repo.js for cross-day unique counts.
 */
async function loadSummaries(dateFrom, dateTo, region) {
  const redis  = getRedis();
  const dates  = datesInRange(dateFrom, dateTo);
  const keys   = dates.map(REDIS.summaryKey);
  const values = await redis.mGet(keys);

  let totalRows  = 0;
  let servedRows = 0;

  for (const raw of values) {
    if (!raw) continue;
    const data = JSON.parse(raw);

    if (region && region !== 'all') {
      const s = data[region];
      if (s) {
        totalRows  += Number(s.total_rows  || 0);
        servedRows += Number(s.served_rows || 0);
      }
    } else {
      for (const s of Object.values(data)) {
        totalRows  += Number(s.total_rows  || 0);
        servedRows += Number(s.served_rows || 0);
      }
    }
  }

  return { totalRows, servedRows };
}

/**
 * Checks how many of the expected day keys are present in Redis.
 * Used by health checks and the snapshot script.
 */
async function countStoredDays(dateFrom, dateTo) {
  const redis  = getRedis();
  const dates  = datesInRange(dateFrom, dateTo);
  const keys   = dates.map(REDIS.dayKey);
  const values = await redis.mGet(keys);
  return values.filter(Boolean).length;
}

/**
 * Loads the precomputed matchby-breakdown key (written by
 * scripts/pubmatic-snapshot.js) for each day in the range.
 * Returns Map<date, { [region|'all']: { [contentIdType]: breakdown } }> —
 * dates with no precomputed key (not yet re-snapshotted since this feature
 * shipped) are simply absent from the map; callers fall back to computing
 * from loadRowsByDay's raw rows for those.
 */
async function loadMatchbyByDay(dateFrom, dateTo) {
  const redis  = getRedis();
  const dates  = datesInRange(dateFrom, dateTo);
  const keys   = dates.map(REDIS.matchbyKey);
  const values = await redis.mGet(keys);

  const byDay = new Map();
  for (let i = 0; i < dates.length; i++) {
    if (!values[i]) continue;
    byDay.set(dates[i], JSON.parse(values[i]));
  }
  return byDay;
}

module.exports = { loadRows, loadRowsByDay, loadSummaries, countStoredDays, loadMatchbyByDay };
