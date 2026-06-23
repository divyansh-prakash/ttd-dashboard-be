const router = require('express').Router();
const { getAllPlatformUrlMappings, addPlatformUrlMapping, deletePlatformUrlMapping } = require('../repositories/platformUrlMap.repo');

// GET /api/platform-url-mapping
// List all mappings as [{ platform, url }] sorted by platform then url
router.get('/', async (req, res) => {
  try {
    const map = await getAllPlatformUrlMappings();
    const rows = [];
    for (const [url, platform] of map.entries()) rows.push({ platform, url });
    rows.sort((a, b) => a.platform.localeCompare(b.platform) || a.url.localeCompare(b.url));
    res.json(rows);
  } catch (err) {
    console.error('[ROUTE:platform-url-mapping GET]', err.message);
    res.status(500).json({ error: err.message });
  }
});

// POST /api/platform-url-mapping
// Body: { platform: string, url: string }
// Adds a new app-ID → platform entry.
// Returns 201 with the created row, or 409 if the url already exists.
router.post('/', async (req, res) => {
  const { platform, url } = req.body ?? {};

  if (!platform || typeof platform !== 'string' || !platform.trim()) {
    return res.status(400).json({ error: '`platform` is required and must be a non-empty string.' });
  }
  if (!url || typeof url !== 'string' || !url.trim()) {
    return res.status(400).json({ error: '`url` is required and must be a non-empty string (the app ID / bundle ID).' });
  }

  try {
    const created = await addPlatformUrlMapping(platform.trim(), url.trim());
    if (!created) {
      return res.status(409).json({ error: `url "${url.trim()}" already exists in platform_url_mapping.` });
    }
    res.status(201).json(created);
  } catch (err) {
    console.error('[ROUTE:platform-url-mapping POST]', err.message);
    res.status(500).json({ error: err.message });
  }
});

// DELETE /api/platform-url-mapping/:url
// Removes a mapping by its url (app ID). url must be URL-encoded if it contains slashes/dots.
router.delete('/:url', async (req, res) => {
  const url = decodeURIComponent(req.params.url);
  try {
    const deleted = await deletePlatformUrlMapping(url);
    if (!deleted) {
      return res.status(404).json({ error: `url "${url}" not found in platform_url_mapping.` });
    }
    res.json(deleted);
  } catch (err) {
    console.error('[ROUTE:platform-url-mapping DELETE]', err.message);
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
