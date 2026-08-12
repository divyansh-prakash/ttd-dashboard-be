/**
 * utils/matchby-breakdown.js
 *
 * Shared aggregation used both to precompute the Redis matchby-breakdown key
 * at snapshot time (scripts/pubmatic-snapshot.js, scripts/ttd-snapshot.js)
 * and, as a fallback for days that predate that precomputation, by
 * getPubmaticMatchbyDailyTableSvc/getTtdMatchbyDailyTableSvc in
 * services/failure-queue.js. Kept in one place so both call sites always
 * produce byte-identical shapes.
 */

function pctOf(n, total) {
  return total > 0 ? +((n / total) * 100).toFixed(1) : 0;
}

/** Bare summary — no platform breakdown. */
function summarizeRows(rows, { order, labels, extractCategory }) {
  let total = 0, unmatched = 0;
  const catHits = {};
  for (const r of rows) {
    const hits = Number(r.total);
    total += hits;
    if (!r.matchedby) { unmatched += hits; continue; }
    const category = extractCategory ? extractCategory(r.matchedby) : r.matchedby;
    catHits[category] = (catHits[category] || 0) + hits;
  }
  const matched = total - unmatched;
  return {
    total, matched, unmatched,
    matchedPct: pctOf(matched, total), unmatchedPct: pctOf(unmatched, total),
    categories: order.filter(code => catHits[code]).map(code => ({
      code, label: labels[code] ?? code, hits: catHits[code], pct: pctOf(catHits[code], total),
    })),
  };
}

/** Zero-fills every category in `order`, even ones with no hits — used for the top-level aggregate row, not nested platform rows. */
function expandCategories(summary, order, labels) {
  return order.map(code =>
    summary.categories.find(c => c.code === code) ?? { code, label: labels[code] ?? code, hits: 0, pct: 0 });
}

/**
 * Full per-day shape: { total, matched, unmatched, matchedPct, unmatchedPct,
 * categories (zero-filled), platforms[] (each with its own sparse categories) }.
 *
 * @param keyField   'appid' (Pubmatic) or 'url' (TTD) — the row field that maps to a platform via urlMap.
 * @param extractCategory  optional (matchedby) => categoryCode, for TTD's composite `<Category>_<Platform>` values.
 */
function buildBreakdown(rows, { order, labels, keyField, urlMap, extractCategory }) {
  const summary = summarizeRows(rows, { order, labels, extractCategory });
  const categories = expandCategories(summary, order, labels);

  const platMap = new Map();
  for (const r of rows) {
    const plat = urlMap.get(r[keyField]) || 'Other';
    if (!platMap.has(plat)) platMap.set(plat, []);
    platMap.get(plat).push(r);
  }
  const platforms = [...platMap.entries()]
    .map(([plat, platRows]) => ({ platform: plat, ...summarizeRows(platRows, { order, labels, extractCategory }) }))
    .sort((a, b) => b.total - a.total);

  return { ...summary, categories, platforms };
}

module.exports = { pctOf, summarizeRows, expandCategories, buildBreakdown };
