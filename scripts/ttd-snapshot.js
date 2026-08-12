/**
 * scripts/ttd-snapshot.js
 *
 * Daily cron: fills Redis with TTD aggregated data for the last 90 days.
 *
 * Storage format per key:
 *   JSON array → gzip → base64 string → redis.set()
 *
 * Behaviour:
 *   First run   → all 90 days missing → fetches everything from ClickHouse
 *   Normal run  → only yesterday missing → fetches just that one day
 *   After loss  → auto-detects gaps and refills them
 *   Not ready yet → ClickHouse returns 0 rows for today/yesterday → leaves
 *                   any existing snapshot untouched and retries next run,
 *                   instead of overwriting good data with an empty one.
 *
 * Cron — run once daily at 11:20 IST (offset from Pubmatic's 11:15; ctv_stats
 * finishes landing the previous day's data ~11:00 IST, so running any earlier
 * just re-fetches yesterday before it's ready). Requires CRON_TZ support
 * (cronie/modern Vixie cron):
 *   CRON_TZ=Asia/Kolkata
 *   20 11 * * * cd /root/ttd-dashboard/ttd-dashboard-be && node scripts/ttd-snapshot.js >> logs/ttd-snapshot.log 2>&1
 * If your crontab doesn't support CRON_TZ and the server clock runs in UTC,
 * use the UTC-equivalent time instead:
 *   50 5 * * * cd /root/ttd-dashboard/ttd-dashboard-be && node scripts/ttd-snapshot.js >> logs/ttd-snapshot.log 2>&1
 */

require('dotenv').config();

const zlib            = require('zlib');
const { promisify }                 = require('util');
const { createClient: chClient }    = require('@clickhouse/client');
const { createClient: redisClient } = require('redis');
const { SNAPSHOT_QUERY, SUMMARY_QUERY, REDIS, TTD_MATCHBY_ORDER, TTD_MATCHBY_LABELS } = require('../config/ttd-columns');
const { effectiveDayOffset }        = require('../utils/effective-date');
const { buildBreakdown }            = require('../utils/matchby-breakdown');
const { getAllPlatformUrlMappings } = require('../repositories/platformUrlMap.repo');
const { closePool }                 = require('../db/postgres');

/** ctv_stats' matchedby is composite `<Category>_<Platform>` — extract just the category code before bucketing. */
function extractCategory(matchedby) {
  const i = matchedby.indexOf('_');
  return i === -1 ? matchedby : matchedby.slice(0, i);
}

const gzip = promisify(zlib.gzip);

// ── Connections ───────────────────────────────────────────────────────────────

const clickhouse = chClient({
  url:             process.env.CH_TTD_HOST,
  username:        process.env.CH_TTD_USER,
  password:        process.env.CH_TTD_PASS,
  database:        process.env.CH_TTD_DB,
  request_timeout: 600_000,
  clickhouse_settings: {
    send_progress_in_http_headers:     1,
    http_headers_progress_interval_ms: '5000',
    max_execution_time:                540,
  },
});

const redis = redisClient({
  socket: {
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT ?? 6379),
  },
  ...(process.env.REDIS_PASSWORD ? { password: process.env.REDIS_PASSWORD } : {}),
});


// ── Helpers ───────────────────────────────────────────────────────────────────

const FRESH_DAYS = 2; // always re-fetch today + yesterday regardless of cache

function buildExpectedDates() {
  const dates = [];
  const base  = new Date();
  base.setDate(base.getDate() - effectiveDayOffset(base)); // before 11:00 IST, "today" shifts back a day
  for (let i = 0; i <= REDIS.retention; i++) {
    const d = new Date(base);
    d.setDate(d.getDate() - i);
    dates.push(d.toISOString().slice(0, 10));
  }
  return dates; // [effective today, effective yesterday, ..., 90 days ago]
}

async function getDatesToFetch(dates) {
  const fresh   = new Set(dates.slice(0, FRESH_DAYS));
  const keys    = dates.map(REDIS.dayKey);
  const results = await redis.mGet(keys);
  return dates.filter((d, i) => results[i] === null || fresh.has(d));
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function formatBytes(bytes) {
  if (bytes < 1024)        return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}


// ── Core ──────────────────────────────────────────────────────────────────────

async function fetchDay(date) {
  const result = await clickhouse.query({
    query:  SNAPSHOT_QUERY(date),
    format: 'JSONEachRow',
  });
  return result.json();
}

async function fetchSummary(date) {
  const result = await clickhouse.query({
    query:  SUMMARY_QUERY(date),
    format: 'JSONEachRow',
  });
  const rows = await result.json();
  return rows[0] || { distinct_cids: 0, served_distinct_cids: 0 };
}

/** Precomputes the matchby breakdown for every region present, so reads never need to decompress+iterate the full day-key array — see utils/matchby-breakdown.js. */
function computeMatchbyMatrix(rows, urlMap) {
  const regions = ['all', ...new Set(rows.map(r => r.region).filter(Boolean))];
  const matrix = {};
  for (const region of regions) {
    const regionRows = region === 'all' ? rows : rows.filter(r => r.region === region);
    matrix[region] = buildBreakdown(regionRows, { order: TTD_MATCHBY_ORDER, labels: TTD_MATCHBY_LABELS, keyField: 'url', urlMap, extractCategory });
  }
  return matrix;
}

async function saveDay(date, rows, summary, urlMap) {
  const json       = JSON.stringify(rows);
  const compressed = await gzip(Buffer.from(json, 'utf8'));
  const encoded    = compressed.toString('base64');
  const matchby    = computeMatchbyMatrix(rows, urlMap);

  await Promise.all([
    redis.set(REDIS.dayKey(date),     encoded,                  { EX: REDIS.ttl }),
    redis.set(REDIS.summaryKey(date), JSON.stringify(summary),  { EX: REDIS.ttl }),
    redis.set(REDIS.matchbyKey(date), JSON.stringify(matchby),  { EX: REDIS.ttl }),
  ]);

  const rawKB  = Buffer.byteLength(json) / 1024;
  const compKB = Buffer.byteLength(encoded) / 1024;
  const ratio  = (rawKB / compKB).toFixed(1);
  return { rows: rows.length, rawKB, compKB, ratio };
}


// ── Main ──────────────────────────────────────────────────────────────────────

async function run() {
  console.log(`\n── TTD snapshot: ${new Date().toISOString()} ────────────────\n`);

  await redis.connect();

  let stored  = 0;
  let skipped = 0;

  try {
    const urlMap = await getAllPlatformUrlMappings();
    const allExpected = buildExpectedDates();
    const freshDates  = new Set(allExpected.slice(0, FRESH_DAYS));
    const toFetch     = await getDatesToFetch(allExpected);

    console.log(`Expected : ${allExpected.length} days`);
    console.log(`In Redis : ${allExpected.length - toFetch.length} days (up to date)`);
    console.log(`To fetch : ${toFetch.length} days (${FRESH_DAYS} forced-fresh + missing)`);

    if (toFetch.length === 0) {
      console.log('\n✓  All days up to date. Nothing to fetch.\n');
      return;
    }

    const sorted = [...toFetch].sort(); // oldest first
    console.log(`\nFetching ${sorted.length} day(s) from ClickHouse…\n`);

    for (let i = 0; i < sorted.length; i++) {
      const date    = sorted[i];
      const counter = `[${i + 1}/${sorted.length}]`;

      process.stdout.write(`${counter} ${date} → `);

      const [rows, summary] = await Promise.all([fetchDay(date), fetchSummary(date)]);

      if (rows.length === 0) {
        // Don't write anything — an existing snapshot (if any) is left as-is
        // and this date stays eligible for retry on the next run instead of
        // getting permanently bricked as an empty-but-present key.
        console.log(freshDates.has(date)
          ? 'no data from ClickHouse yet — leaving existing snapshot untouched, will retry next run.'
          : 'no data, skipped.');
        skipped++;
      } else {
        const { rows: rowCount, rawKB, compKB, ratio } = await saveDay(date, rows, summary, urlMap);
        console.log(`${rowCount.toLocaleString()} rows | ${formatBytes(rawKB * 1024)} → ${formatBytes(compKB * 1024)} (${ratio}× compression)`);
        stored++;
      }

      if (i < sorted.length - 1) await sleep(500);
    }

  } finally {
    await clickhouse.close();
    await redis.disconnect();
    await closePool();
  }

  console.log(`\n── Done ──────────────────────────────────────────────────────────`);
  console.log(`   Stored : ${stored} days`);
  console.log(`   Skipped: ${skipped} days (no data in ClickHouse)`);
  console.log();
}

run().catch(err => {
  console.error('\n[FATAL]', err.message);
  process.exit(1);
});
