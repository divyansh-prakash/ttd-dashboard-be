/**
 * scripts/redis-sample.js
 *
 * Prints stored fields and a few sample rows from a Redis day-key.
 * Handles the gzip+base64 storage format used by pubmatic-snapshot.js.
 *
 * Usage:
 *   node scripts/redis-sample.js                     # most recent day
 *   node scripts/redis-sample.js --date=2026-06-15   # specific day
 */

require('dotenv').config();

const zlib             = require('zlib');
const { promisify }    = require('util');
const { createClient } = require('redis');
const { REDIS }        = require('../config/pubmatic-columns');

const gunzip = promisify(zlib.gunzip);

const redis = createClient({
  socket: {
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT ?? 6379),
  },
  ...(process.env.REDIS_PASSWORD ? { password: process.env.REDIS_PASSWORD } : {}),
});

function fmt(bytes) {
  if (bytes < 1024)        return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

async function run() {
  const flag = process.argv.find(a => a.startsWith('--date='));
  const date = flag ? flag.split('=')[1] : null;

  await redis.connect();
  try {
    let key;

    if (date) {
      key = REDIS.dayKey(date);
    } else {
      const keys = (await redis.keys('ctv:pubmatic:day:*')).sort();
      if (!keys.length) { console.log('No keys found.'); return; }
      key = keys[keys.length - 1];
    }

    const encoded = await redis.get(key);
    if (!encoded) { console.log(`Key not found: ${key}`); return; }

    const compressed = Buffer.from(encoded, 'base64');
    const json       = (await gunzip(compressed)).toString('utf8');
    const rows       = JSON.parse(json);

    const compSize = fmt(Buffer.byteLength(encoded));
    const rawSize  = fmt(Buffer.byteLength(json));
    const ratio    = (Buffer.byteLength(json) / Buffer.byteLength(encoded)).toFixed(1);

    console.log(`\nKey        : ${key}`);
    console.log(`Rows       : ${rows.length.toLocaleString()}`);
    console.log(`Stored     : ${compSize}  (raw: ${rawSize}, ${ratio}× compression)`);
    console.log(`Fields     : ${JSON.stringify(Object.keys(rows[0]))}`);
    console.log(`\nSample (first 5 rows):`);
    rows.slice(0, 5).forEach((r, i) => console.log(`  [${i}]`, r));

    // Quick region breakdown
    const regions = {};
    for (const r of rows) regions[r.region] = (regions[r.region] || 0) + 1;
    const topRegions = Object.entries(regions).sort((a, b) => b[1] - a[1]).slice(0, 10);
    console.log(`\nTop regions (by row count):`);
    topRegions.forEach(([region, count]) => console.log(`  ${(region || '(empty)').padEnd(10)} ${count.toLocaleString()} rows`));
    console.log();
  } finally {
    await redis.disconnect();
  }
}

run().catch(err => {
  console.error('[ERROR]', err.message);
  process.exit(1);
});
