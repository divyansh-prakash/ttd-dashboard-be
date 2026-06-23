/**
 * scripts/pubmatic-fill-summaries.js
 *
 * One-time script: fetches summary data from ClickHouse for every day-key
 * already stored in Redis that is missing a summary key.
 *
 * Run once after upgrading the snapshot format to include summary keys.
 * Safe to re-run — skips days that already have a summary key.
 *
 * Usage: node scripts/pubmatic-fill-summaries.js
 */

require('dotenv').config();

const { createClient: chClient }    = require('@clickhouse/client');
const { createClient: redisClient } = require('redis');
const { SUMMARY_QUERY, REDIS }      = require('../config/pubmatic-columns');

const clickhouse = chClient({
  url:             process.env.CH_PUB_HOST,
  username:        process.env.CH_PUB_USER,
  password:        process.env.CH_PUB_PASS,
  database:        process.env.CH_PUB_DB,
  request_timeout: 120_000,
  clickhouse_settings: {
    send_progress_in_http_headers:     1,
    http_headers_progress_interval_ms: '5000',
    max_execution_time:                100,
  },
});

const redis = redisClient({
  socket: {
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT ?? 6379),
  },
  ...(process.env.REDIS_PASSWORD ? { password: process.env.REDIS_PASSWORD } : {}),
});

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function run() {
  console.log(`\n── Fill summaries: ${new Date().toISOString()} ────────────────\n`);
  await redis.connect();

  try {
    // Find all stored day keys
    const dayKeys = (await redis.keys('ctv:pubmatic:day:*')).sort();
    if (!dayKeys.length) { console.log('No day keys found.'); return; }

    // Check which summary keys are missing
    const dates       = dayKeys.map(k => k.replace('ctv:pubmatic:day:', ''));
    const summaryKeys = dates.map(REDIS.summaryKey);
    const existing    = await redis.mGet(summaryKeys);
    const missing     = dates.filter((_, i) => existing[i] === null);

    console.log(`Day keys      : ${dayKeys.length}`);
    console.log(`Already have  : ${dates.length - missing.length} summaries`);
    console.log(`Need to fetch : ${missing.length} summaries\n`);

    if (!missing.length) { console.log('✓  All summaries present.\n'); return; }

    let done = 0;
    for (let i = 0; i < missing.length; i++) {
      const date    = missing[i];
      const counter = `[${i + 1}/${missing.length}]`;
      process.stdout.write(`${counter} ${date} → `);

      const result = await clickhouse.query({ query: SUMMARY_QUERY(date), format: 'JSONEachRow' });
      const rows   = await result.json();
      const byRegion = {};
      for (const r of rows) {
        byRegion[r.region] = { total_rows: r.total_rows, served_rows: r.served_rows };
      }

      await redis.set(REDIS.summaryKey(date), JSON.stringify(byRegion), { EX: REDIS.ttl });
      const totalRows = Object.values(byRegion).reduce((s, r) => s + Number(r.total_rows), 0);
      console.log(`${Object.keys(byRegion).length} regions | totalRows=${totalRows.toLocaleString()}`);
      done++;

      if (i < missing.length - 1) await sleep(300);
    }

    console.log(`\n── Done: ${done} summaries stored.\n`);
  } finally {
    await clickhouse.close();
    await redis.disconnect();
  }
}

run().catch(err => {
  console.error('\n[FATAL]', err.message);
  process.exit(1);
});
