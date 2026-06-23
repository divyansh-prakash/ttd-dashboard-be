/**
 * scripts/redis-inspect.js
 *
 * Shows all stored Pubmatic day-keys: row count, raw vs compressed size, and TTL.
 * Handles the gzip+base64 storage format used by pubmatic-snapshot.js.
 *
 * Usage: node scripts/redis-inspect.js
 */

require('dotenv').config();

const zlib               = require('zlib');
const { promisify }      = require('util');
const { createClient }   = require('redis');
const { REDIS }          = require('../config/pubmatic-columns');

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

async function decodeRows(encoded) {
  const compressed = Buffer.from(encoded, 'base64');
  const json       = (await gunzip(compressed)).toString('utf8');
  return JSON.parse(json);
}

async function run() {
  await redis.connect();
  try {
    const keys = (await redis.keys('ctv:pubmatic:day:*')).sort();

    if (!keys.length) {
      console.log('No ctv:pubmatic:day:* keys found.');
      return;
    }

    console.log(`\n── Pubmatic snapshots in Redis (${keys.length} days) ────────────────\n`);
    console.log(`  ${'Date'.padEnd(12)} ${'Rows'.padStart(8)}  ${'Compressed'.padStart(11)}  ${'Ratio'.padStart(6)}  ${'Expires'.padStart(10)}`);
    console.log(`  ${'─'.repeat(56)}`);

    let totalCompBytes = 0;

    for (const key of keys) {
      const [encoded, ttl, memBytes] = await Promise.all([
        redis.get(key),
        redis.ttl(key),
        redis.memoryUsage(key),
      ]);

      if (!encoded) continue;

      const rows          = await decodeRows(encoded);
      const compBytes     = Buffer.byteLength(encoded);
      const rawBytes      = Buffer.byteLength(JSON.stringify(rows));
      const ratio         = (rawBytes / compBytes).toFixed(1);
      const daysLeft      = Math.round(ttl / 86400);
      totalCompBytes     += memBytes ?? 0;

      const date = key.replace('ctv:pubmatic:day:', '');
      console.log(`  ${date.padEnd(12)} ${rows.length.toLocaleString().padStart(8)}  ${fmt(compBytes).padStart(11)}  ${(ratio + '×').padStart(6)}  ${(daysLeft + 'd').padStart(10)}`);
    }

    console.log(`  ${'─'.repeat(56)}`);
    console.log(`  Total Redis memory usage : ${fmt(totalCompBytes)}`);
    console.log(`  Date range               : ${keys[0].split(':').pop()} → ${keys[keys.length - 1].split(':').pop()}`);
    console.log(`  Retention setting        : ${REDIS.retention} days\n`);
  } finally {
    await redis.disconnect();
  }
}

run().catch(err => {
  console.error('[ERROR]', err.message);
  process.exit(1);
});
