const { queryPostgres } = require('../db/postgres');

const CACHE_TTL_MS = 24 * 60 * 60 * 1000; // 24 hrs

let cache      = null;
let cachedAt   = 0;

async function getAllPlatformUrlMappings() {
  if (cache && Date.now() - cachedAt < CACHE_TTL_MS) return cache;
  const rows = await queryPostgres('SELECT url, platform FROM platform_url_mapping');
  cache    = new Map(rows.map(r => [r.url, r.platform]));
  cachedAt = Date.now();
  console.log(`[REPO:platformUrlMap] Loaded ${cache.size} URL→platform mappings`);
  return cache;
}

async function getDistinctPlatforms() {
  console.log('[REPO:platformUrlMap] getDistinctPlatforms');
  const rows = await queryPostgres(
    "SELECT DISTINCT platform FROM platform_url_mapping WHERE platform IS NOT NULL AND platform <> '' ORDER BY platform ASC"
  );
  console.log(`[REPO:platformUrlMap] getDistinctPlatforms → ${rows.length} platforms`);
  return rows.map(r => r.platform);
}

async function addPlatformUrlMapping(platform, url) {
  const rows = await queryPostgres(
    'INSERT INTO platform_url_mapping (platform, url) VALUES ($1, $2) ON CONFLICT (url) DO NOTHING RETURNING id, platform, url',
    [platform, url]
  );
  // Invalidate cache so next read picks up the new entry
  cache    = null;
  cachedAt = 0;
  return rows[0] ?? null; // null = url already existed (conflict)
}

async function deletePlatformUrlMapping(url) {
  const rows = await queryPostgres(
    'DELETE FROM platform_url_mapping WHERE url = $1 RETURNING id, platform, url',
    [url]
  );
  cache    = null;
  cachedAt = 0;
  return rows[0] ?? null; // null = url not found
}

module.exports = { getAllPlatformUrlMappings, getDistinctPlatforms, addPlatformUrlMapping, deletePlatformUrlMapping };

1920
