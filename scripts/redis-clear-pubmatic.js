/**
 * scripts/redis-clear-pubmatic.js
 *
 * Deletes all ctv:pubmatic:day:* keys from Redis.
 * Use when re-populating with a new storage format.
 *
 * Usage: node scripts/redis-clear-pubmatic.js
 */

require('dotenv').config();

const { createClient } = require('redis');

const redis = createClient({
  socket: {
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT ?? 6379),
  },
  ...(process.env.REDIS_PASSWORD ? { password: process.env.REDIS_PASSWORD } : {}),
});

async function run() {
  await redis.connect();
  try {
    const keys = await redis.keys('ctv:pubmatic:day:*');
    if (!keys.length) {
      console.log('No ctv:pubmatic:day:* keys found. Nothing to delete.');
      return;
    }
    await redis.del(keys);
    console.log(`Deleted ${keys.length} keys.`);
  } finally {
    await redis.disconnect();
  }
}

run().catch(err => {
  console.error('[ERROR]', err.message);
  process.exit(1);
});
