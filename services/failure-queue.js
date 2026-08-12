const ctvStatsRepo = require('../repositories/ctvStats.repo');
const { getCtvContentHits, getSegmentRankings, getSegmentDetail, getPlatformSegmentCounts, getPlatformSegmentDetail } = ctvStatsRepo;
const pubmaticRepo      = require('../repositories/pubmaticStats.repo');
const pubmaticRedisRepo = require('../repositories/pubmaticRedis.repo');
const ttdRedisRepo      = require('../repositories/ttdRedis.repo');
const { getAllPlatformUrlMappings, getDistinctPlatforms } = require('../repositories/platformUrlMap.repo');
const { getContentIdCache, PLATFORM_TABLES } = require('../repositories/contentIdMap.repo');
const { getPubmaticContentCoverage } = require('../repositories/pubmaticContentCache.repo');
const { resolveDb } = require('../db/databases');
const { MATCHBY_LABELS, MATCHBY_ORDER } = require('../config/pubmatic-columns');
const { TTD_MATCHBY_LABELS, TTD_MATCHBY_ORDER } = require('../config/ttd-columns');
const { buildBreakdown, expandCategories } = require('../utils/matchby-breakdown');

function enumerateDates(dateFrom, dateTo) {
  const dates = [];
  const cur = new Date(dateFrom);
  const end = new Date(dateTo);
  while (cur <= end) {
    dates.push(cur.toISOString().slice(0, 10));
    cur.setDate(cur.getDate() + 1);
  }
  return dates;
}

/** Returns the correct ClickHouse repo for the given partner. */
function getRepo(partner) {
  return partner === 'Pubmatic' ? pubmaticRepo : ctvStatsRepo;
}
const { toFailedRow } = require('../models/failure-queue');

// ── Helpers ──────────────────────────────────────────────────────────────────

function sortMatchedByGroups(map) {
	return Object.values(map).sort((a, b) => {
		const aIsC = a.matchedBy.startsWith('C_');
		const bIsC = b.matchedBy.startsWith('C_');
		if (aIsC && !bIsC) return -1;
		if (!aIsC && bIsC) return 1;
		if (a.matchedBy === 'Unmatched') return 1;
		if (b.matchedBy === 'Unmatched') return -1;
		return b.totalRequestsAtRisk - a.totalRequestsAtRisk;
	});
}

function accumMatchedBy(map, mbKey, contentCount, reqTotal) {
	if (!map[mbKey]) map[mbKey] = { matchedBy: mbKey, failedCount: 0, totalRequestsAtRisk: 0, rows: [] };
	map[mbKey].failedCount += contentCount;
	map[mbKey].totalRequestsAtRisk += reqTotal;
}

// ── Service methods ───────────────────────────────────────────────────────────

async function getByPlatform({ dateFrom, dateTo, platformList, channel, brandSafe, region = 'all', limit, offset, partner = 'TTD' }) {
	const db = resolveDb(partner);
	const { getCtvFailedAgg, getCtvTotalAgg, getHealthyCategoryTotals } = getRepo(partner);
	console.log(`[SVC:failure-queue] getByPlatform dateFrom=${dateFrom} dateTo=${dateTo} platforms=[${platformList}] limit=${limit} offset=${offset}`);

	const urlMap = await getAllPlatformUrlMappings();
	const mappedUrls = Array.from(urlMap.keys());
	const includeOthers = !platformList.length;

	// Previous period window (same length, ending the day before dateFrom)
	const msPerDay = 86400000;
	const fromMs = new Date(dateFrom).getTime();
	const toMs = new Date(dateTo).getTime();
	const windowDays = Math.round((toMs - fromMs) / msPerDay) + 1;
	const prevDateTo = new Date(fromMs - msPerDay).toISOString().slice(0, 10);
	const prevDateFrom = new Date(fromMs - windowDays * msPerDay).toISOString().slice(0, 10);

	// Scope the healthy query to only the selected platform's URLs when a filter
	// is active — avoids scanning all 270+ mapped URLs for success=1 rows.
	const healthyUrls = platformList.length
		? [...urlMap.entries()].filter(([, p]) => platformList.includes(p.toLowerCase())).map(([url]) => url)
		: mappedUrls;

	const [urlRows, healthyRows, totalUrlRows, prevTotalUrlRows, prevFailedUrlRows, curFailedUrlRows, segCountRows, othersMatchedRows, othersTopUrlRows, othersTotalRows, othersSegCountRows] = await Promise.all([
		getCtvFailedAgg({ dateFrom, dateTo, brandSafe, region, urls: mappedUrls, groupBy: 'url,matchedby', db }),
		getHealthyCategoryTotals({ dateFrom, dateTo, brandSafe, region, urls: healthyUrls, db }),
		getCtvTotalAgg({ dateFrom, dateTo, brandSafe, region, urls: mappedUrls, groupBy: 'url', db }),
		getCtvTotalAgg({ dateFrom: prevDateFrom, dateTo: prevDateTo, brandSafe, region, urls: mappedUrls, groupBy: 'url', db }),
		getCtvFailedAgg({ dateFrom: prevDateFrom, dateTo: prevDateTo, brandSafe, region, urls: mappedUrls, groupBy: 'url', db }),
		getCtvFailedAgg({ dateFrom, dateTo, brandSafe, region, urls: mappedUrls, groupBy: 'url', db }),
		getPlatformSegmentCounts({ dateFrom, dateTo, brandSafe, region, urls: mappedUrls, db }),
		includeOthers ? getCtvFailedAgg({ dateFrom, dateTo, brandSafe, region, excludeUrls: mappedUrls, groupBy: 'matchedby', db }) : Promise.resolve([]),
		includeOthers ? getCtvFailedAgg({ dateFrom, dateTo, brandSafe, region, excludeUrls: mappedUrls, groupBy: 'url', limit: 100, db }) : Promise.resolve([]),
		includeOthers ? getCtvTotalAgg({ dateFrom, dateTo, brandSafe, region, excludeUrls: mappedUrls, groupBy: 'url', db }) : Promise.resolve([]),
		includeOthers ? getPlatformSegmentCounts({ dateFrom, dateTo, brandSafe, region, excludeUrls: mappedUrls, db }) : Promise.resolve([]),
	]);

	console.log(`[SVC:failure-queue] phase1 urlRows=${urlRows.length} othersMatchedRows=${othersMatchedRows.length} othersTopUrls=${othersTopUrlRows.length} healthyRows=${healthyRows.length} totalUrlRows=${totalUrlRows.length}`);

	// Build per-platform total requests map (success=0+1)
	const platformTotalMap = {};
	for (const row of totalUrlRows) {
		const appName = urlMap.get(row.url);
		if (!appName) continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		platformTotalMap[appName] = (platformTotalMap[appName] || 0) + Number(row.req_total);
	}
	if (othersTotalRows.length) {
		platformTotalMap['Others'] = othersTotalRows.reduce((s, r) => s + Number(r.req_total), 0);
	}

	// Unique requests: uniq(contentid) per URL = unique (contentid,url) pairs
	// Sum content_count across a platform's URLs to get platform-level unique counts
	const platformUniqueTotalMap = {};
	for (const row of totalUrlRows) {
		const appName = urlMap.get(row.url);
		if (!appName) continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		platformUniqueTotalMap[appName] = (platformUniqueTotalMap[appName] || 0) + Number(row.content_count);
	}
	const platformUniqueFailedMap = {};
	for (const row of curFailedUrlRows) {
		const appName = urlMap.get(row.url);
		if (!appName) continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		platformUniqueFailedMap[appName] = (platformUniqueFailedMap[appName] || 0) + Number(row.content_count);
	}

	// Segment count per platform (inlined — no separate API call needed)
	const platformSegmentCountMap = {};
	for (const row of segCountRows) {
		const appName = urlMap.get(row.url);
		if (!appName) continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		platformSegmentCountMap[appName] = (platformSegmentCountMap[appName] || 0) + Number(row.seg_count);
	}
	if (othersSegCountRows.length) platformSegmentCountMap['Others'] = Number(othersSegCountRows[0].seg_count);

	// Previous period per-platform maps
	const prevPlatformTotalMap = {};
	for (const row of prevTotalUrlRows) {
		const appName = urlMap.get(row.url);
		if (!appName) continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		prevPlatformTotalMap[appName] = (prevPlatformTotalMap[appName] || 0) + Number(row.req_total);
	}
	const prevPlatformFailedMap = {};
	for (const row of prevFailedUrlRows) {
		const appName = urlMap.get(row.url);
		if (!appName) continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		prevPlatformFailedMap[appName] = (prevPlatformFailedMap[appName] || 0) + Number(row.req_total);
	}

	const platformMap = {};

	for (const row of urlRows) {
		const appName = urlMap.get(row.url) || 'Others';
		const reqTotal = Number(row.req_total);
		const contentCount = Number(row.content_count);

		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		if (channel !== 'all' && (row.channel || '').toLowerCase() !== channel.toLowerCase()) continue;

		if (!platformMap[appName]) {
			platformMap[appName] = { name: appName, failedCount: 0, totalRequestsAtRisk: 0, totalRequests: 0, rows: [], matchedByMap: {} };
		}
		platformMap[appName].failedCount += contentCount;
		platformMap[appName].totalRequestsAtRisk += reqTotal;

		const mbKey = (row.matchedby || '').trim() || 'Unmatched';
		accumMatchedBy(platformMap[appName].matchedByMap, mbKey, contentCount, reqTotal);
	}

	// Build a per-platform map of healthy (success=1) request totals by matchedby.
	const healthyPlatformMap = {};
	for (const row of healthyRows) {
		const appName = urlMap.get(row.url);
		if (!appName || appName === 'Others') continue;
		if (platformList.length && !platformList.includes(appName.toLowerCase())) continue;
		if (!healthyPlatformMap[appName]) healthyPlatformMap[appName] = {};
		const mb = row.matchedby;
		healthyPlatformMap[appName][mb] = (healthyPlatformMap[appName][mb] || 0) + Number(row.req_served);
	}

	if (includeOthers && othersMatchedRows.length) {
		let totalRequests = 0, totalContent = 0;
		const othersMatchedByMap = {};
		for (const row of othersMatchedRows) {
			const reqTotal = Number(row.req_total);
			const contentCount = Number(row.content_count);
			totalRequests += reqTotal;
			totalContent += contentCount;
			const mbKey = (row.matchedby || '').trim() || 'Unmatched';
			accumMatchedBy(othersMatchedByMap, mbKey, contentCount, reqTotal);
		}
		platformMap['Others'] = {
			name: 'Others',
			failedCount: totalContent,
			totalRequestsAtRisk: totalRequests,
			rows: [],
			matchedByMap: othersMatchedByMap,
			urlSummary: othersTopUrlRows.map(r => ({
				bundleId: r.url || '',
				totalRequestsAtRisk: Number(r.req_total),
				hitCount: Number(r.content_count),
			})),
		};
	}

	const platforms = Object.values(platformMap)
		.map(p => {
			const { matchedByMap, ...rest } = p;
			const healthyMap = healthyPlatformMap[p.name] || {};

			// Merge healthy-only groups (success=1, never failed for this matchedBy)
			// into matchedByMap so all segments appear in one unified list.
			for (const [mb] of Object.entries(healthyMap)) {
				if (!matchedByMap[mb]) {
					matchedByMap[mb] = { matchedBy: mb, failedCount: 0, totalRequestsAtRisk: 0, rows: [] };
				}
			}

			const matchedByGroups = Object.values(matchedByMap)
				.map(group => {
					const served = (group.matchedBy && group.matchedBy !== 'Unmatched')
						? (healthyMap[group.matchedBy] || 0)
						: 0;
					return {
						...group,
						totalRequestsServed: served,
						totalRequests: group.totalRequestsAtRisk + served,
					};
				})
				.sort((a, b) => {
					if (a.matchedBy === 'Unmatched') return 1;
					if (b.matchedBy === 'Unmatched') return -1;
					return b.totalRequests - a.totalRequests;
				});

			// Requests served with no segment tag (success=1, matchedBy='').
			// These don't appear in healthyMap (which filters matchedby != '') or
			// in matchedByMap (which filters success=0). Shown as a non-expandable row.
			const totalServedWithSegment = Object.values(healthyMap).reduce((s, v) => s + v, 0);
			const directServedRequests = Math.max(0,
				(platformTotalMap[p.name] || 0) - p.totalRequestsAtRisk - totalServedWithSegment
			);

			const prevTotal = prevPlatformTotalMap[p.name] || 0;
			const prevFailed = prevPlatformFailedMap[p.name] || 0;
			return { ...rest, matchedByGroups, directServedRequests, totalRequests: platformTotalMap[p.name] || 0, prevTotalRequests: prevTotal, prevTotalRequestsAtRisk: prevFailed, uniqueTotal: platformUniqueTotalMap[p.name] || 0, uniqueFailed: platformUniqueFailedMap[p.name] || 0, segmentCount: platformSegmentCountMap[p.name] || 0 };
		})
		.sort((a, b) => {
			if (a.name === 'Others') return 1;
			if (b.name === 'Others') return -1;
			return b.totalRequestsAtRisk - a.totalRequestsAtRisk;
		});

	const total = platforms.length;
	return {
		platforms: platforms.slice(offset, offset + limit),
		meta: { dateFrom, dateTo, rowCount: urlRows.length, total, offset, limit },
	};
}

async function getByPlatformDetail({ platform, dateFrom, dateTo, brandSafe, matchedBy, enrichable, search, region = 'all', limit, offset, partner = 'TTD' }) {
	const db = resolveDb(partner);
	const { getFailedContentRowsByUrls, getFailedContentRowsExcludingUrls, getServedContentRowsByUrls, getServedContentRowsExcludingUrls } = getRepo(partner);
	console.log(`[SVC:failure-queue] getByPlatformDetail platform=${platform} matchedBy=${matchedBy} enrichable=${enrichable} search=${search} limit=${limit} offset=${offset}`);

	const urlMap = await getAllPlatformUrlMappings();
	const filters = { dateFrom, dateTo, brandSafe, region };
	let rawRows;

	if (platform === 'Others') {
		const mappedUrls = Array.from(urlMap.keys());
		rawRows = enrichable
			? await getServedContentRowsExcludingUrls({ ...filters, excludeUrls: mappedUrls, matchedBy, limit, offset, db })
			: await getFailedContentRowsExcludingUrls({ ...filters, excludeUrls: mappedUrls, matchedBy, limit, offset, db });
	} else {
		const platformUrls = [...urlMap.entries()]
			.filter(([, p]) => p.toLowerCase() === platform.toLowerCase())
			.map(([url]) => url);
		if (!platformUrls.length) return { rows: [], meta: { offset, limit, hasMore: false } };
		rawRows = enrichable
			? await getServedContentRowsByUrls({ ...filters, urls: platformUrls, matchedBy, search, limit, offset, db })
			: await getFailedContentRowsByUrls({ ...filters, urls: platformUrls, matchedBy, search, limit, offset, db });
	}

	const rows = rawRows.map(toFailedRow);
	return { rows, meta: { offset, limit, hasMore: rows.length === limit } };
}

async function getPlatformSummary({ platform, dateFrom, dateTo, brandSafe, region = 'all', partner = 'TTD' }) {
	const db = resolveDb(partner);
	const { getCtvFailedAgg, getCtvTotalAgg, getHealthyCategoryTotals, getUnmatchedUrlBreakdown } = getRepo(partner);
	console.log(`[SVC:failure-queue] getPlatformSummary platform=${platform} dateFrom=${dateFrom} dateTo=${dateTo}`);

	const urlMap = await getAllPlatformUrlMappings();
	const platformUrls = [...urlMap.entries()]
		.filter(([, p]) => p.toLowerCase() === platform.toLowerCase())
		.map(([url]) => url);

	if (!platformUrls.length) return null;

	const filters = { dateFrom, dateTo, brandSafe, region };

	const [totalRows, failedByMb, servedByMb, unmatchedUrlRows, failedUniqueRows] = await Promise.all([
		getCtvTotalAgg({ ...filters, urls: platformUrls, groupBy: 'url', db }),
		getCtvFailedAgg({ ...filters, urls: platformUrls, groupBy: 'matchedby' }),
		getHealthyCategoryTotals({ ...filters, urls: platformUrls, db }),
		getUnmatchedUrlBreakdown({ ...filters, urls: platformUrls, db }),
		getCtvFailedAgg({ ...filters, urls: platformUrls, groupBy: 'url', db }),  // for unique failed count
	]);

	const totalRequests  = totalRows.reduce((s, r) => s + Number(r.req_total), 0);
	const failedCount    = failedByMb.reduce((s, r) => s + Number(r.req_total), 0);
	const successCount   = totalRequests - failedCount;
	// unique (contentid,url) combos: sum uniq(contentid) per URL
	const uniqueTotal    = totalRows.reduce((s, r) => s + Number(r.content_count), 0);
	const uniqueFailed   = failedUniqueRows.reduce((s, r) => s + Number(r.content_count), 0);

	// Aggregate served by matchedby across all URLs
	const servedMap = {};
	for (const row of servedByMb) {
		servedMap[row.matchedby] = (servedMap[row.matchedby] || 0) + Number(row.req_served);
	}

	// Build unified category map (served + failed per matchedby)
	const catMap = {};
	for (const row of failedByMb) {
		const mb = (row.matchedby || '').trim() || 'Unmatched';
		if (!catMap[mb]) catMap[mb] = { matchedBy: mb, served: 0, failed: 0 };
		catMap[mb].failed += Number(row.req_total);
	}
	for (const [mb, served] of Object.entries(servedMap)) {
		const key = mb || 'Direct';
		if (!catMap[key]) catMap[key] = { matchedBy: key, served: 0, failed: 0 };
		catMap[key].served += served;
	}

	// Bucket totals for the pie chart
	let deepRequests = 0, shallowRequests = 0, unknownRequests = 0;
	for (const [mb, cat] of Object.entries(catMap)) {
		const total = cat.served + cat.failed;
		if (mb === 'Unmatched' || mb === '') continue; // failedCount already accounts for this
		if (mb === 'Direct') { unknownRequests += total; }
		else if (mb.startsWith('C_')) { deepRequests += total; }
		else { shallowRequests += total; }
	}

	const enrichableCount = Object.keys(servedMap).filter(mb => mb).length;

	const categories = Object.values(catMap)
		.filter(c => c.matchedBy !== 'Direct')
		.map(c => {
			const total = c.served + c.failed;
			const type = c.matchedBy === 'Unmatched' ? 'fail'
				: c.matchedBy.startsWith('C_') ? 'deep' : 'shallow';
			return {
				matchedBy: c.matchedBy, requests: total, served: c.served, failed: c.failed,
				pct: totalRequests > 0 ? (total / totalRequests) * 100 : 0, type
			};
		})
		.sort((a, b) => {
			if (a.type === 'fail') return 1;
			if (b.type === 'fail') return -1;
			if (a.matchedBy.startsWith('C_') && !b.matchedBy.startsWith('C_')) return -1;
			if (!a.matchedBy.startsWith('C_') && b.matchedBy.startsWith('C_')) return 1;
			return b.requests - a.requests;
		});

	return {
		platform, dateFrom, dateTo,
		totalRequests, successCount, failedCount, enrichableCount,
		uniqueTotal, uniqueFailed,
		deepRequests, shallowRequests, unknownRequests,
		categories,
		unmatchedUrls: unmatchedUrlRows.map(r => ({
			bundleId: r.url, requests: Number(r.req_total), contentCount: Number(r.content_count),
		})),
	};
}

async function getFilterOptions() {
	const platforms = await getDistinctPlatforms();
	return { platforms };
}

async function getTrend({ dateFrom, dateTo, platform, brandSafe, region = 'all', partner = 'TTD' }) {
	const db = resolveDb(partner);
	const { getCtvFailedAgg, getCtvTotalAgg } = getRepo(partner);
	const isSingleDay = dateFrom === dateTo;
	const isPlatformFiltered = platform && platform !== 'all';
	const filters = { dateFrom, dateTo, brandSafe, region };

	console.log(`[SVC:failure-queue] getTrend dateFrom=${dateFrom} dateTo=${dateTo} platform=${platform} branch=${isSingleDay ? 'hourly' : isPlatformFiltered ? 'daily-by-platform' : 'daily-all'}`);

	// Resolve platform URLs once — used for both hourly and daily platform-scoped queries.
	let platformUrls = [];
	if (isPlatformFiltered) {
		const urlMap = await getAllPlatformUrlMappings();
		platformUrls = [...urlMap.entries()]
			.filter(([, p]) => p.toLowerCase() === platform.toLowerCase())
			.map(([url]) => url);
		if (!platformUrls.length) return { dates: [], series: [], granularity: isSingleDay ? 'hourly' : 'daily' };
	}

	if (isSingleDay) {
		const [failedRows, totalRows] = await Promise.all([
			getCtvFailedAgg({ dateFrom, dateTo: dateFrom, brandSafe, region, urls: platformUrls, groupBy: 'hour', db }),
			getCtvTotalAgg({ dateFrom, dateTo: dateFrom, brandSafe, region, urls: platformUrls, groupBy: 'hour', db }),
		]);
		const labels = Array.from({ length: 24 }, (_, h) => `${String(h).padStart(2, '0')}:00`);
		const failData = labels.map((_, h) => Number(failedRows.find(r => Number(r.hour) === h)?.req_total || 0));
		const totalData = labels.map((_, h) => Number(totalRows.find(r => Number(r.hour) === h)?.req_total || 0));
		const name = isPlatformFiltered ? platform : 'All Platforms';
		return {
			dates: labels,
			series: [{ name: `${name} — Failed`, data: failData }, { name: `${name} — Total`, data: totalData }],
			granularity: 'hourly',
		};
	}

	const [failedRows, totalRows] = await Promise.all([
		getCtvFailedAgg({ ...filters, urls: platformUrls, groupBy: 'date', db }),
		getCtvTotalAgg({ ...filters, urls: platformUrls, groupBy: 'date', db }),
	]);
	const dates = Array.from(new Set([...failedRows.map(r => r.date), ...totalRows.map(r => r.date)])).sort();
	const failMap = {};
	for (const row of failedRows) failMap[row.date] = (failMap[row.date] || 0) + Number(row.req_total);
	const totMap = {};
	for (const row of totalRows) totMap[row.date] = (totMap[row.date] || 0) + Number(row.req_total);

	const name = isPlatformFiltered ? platform : 'All Platforms';
	return {
		dates,
		series: [
			{ name: `${name} — Failed`, data: dates.map(d => failMap[d] || 0) },
			{ name: `${name} — Total`, data: dates.map(d => totMap[d] || 0) },
		],
		granularity: 'daily',
	};
}

async function downloadCsv({ platform, dateFrom, dateTo, brandSafe, type = 'failed', matchedBy = '', region = 'all', partner = 'TTD' }) {
	const db = resolveDb(partner);
	const { getAllFailedContentRowsByUrls, getAllFailedContentRowsExcludingUrls, getAllServedContentRowsByUrls, getAllServedContentRowsExcludingUrls } = getRepo(partner);
	console.log(`[SVC:failure-queue] downloadCsv platform=${platform} dateFrom=${dateFrom} dateTo=${dateTo} type=${type} matchedBy=${matchedBy}`);
	const urlMap = await getAllPlatformUrlMappings();
	const isOthers = platform.toLowerCase() === 'others';
	const mappedUrls = Array.from(urlMap.keys());
	const platformUrls = isOthers ? [] : [...urlMap.entries()]
		.filter(([, p]) => p.toLowerCase() === platform.toLowerCase())
		.map(([url]) => url);

	if (!isOthers && !platformUrls.length) return '';

	const filters = { dateFrom, dateTo, brandSafe, region };
	const esc = v => `"${String(v ?? '').replace(/"/g, '""')}"`;

	if (type === 'enrichable') {
		const rows = isOthers
			? await getAllServedContentRowsExcludingUrls({ ...filters, excludeUrls: mappedUrls, matchedBy, db })
			: await getAllServedContentRowsByUrls({ ...filters, urls: platformUrls, matchedBy, db });
		const header = 'content_id,bundle_id,channel,requests_served,matched_by\n';
		const body = rows.map(r => [esc(r.contentid), esc(r.url), esc(r.channel), r.req_total, esc(r.matchedby || '')].join(',')).join('\n');
		return header + body;
	}

	if (type === 'failed') {
		const rows = isOthers
			? await getAllFailedContentRowsExcludingUrls({ ...filters, excludeUrls: mappedUrls, onlyUnmatched: true, db })
			: await getAllFailedContentRowsByUrls({ ...filters, urls: platformUrls, onlyUnmatched: true, db });
		const header = 'content_id,bundle_id,channel,requests_failed,matched_by\n';
		const body = rows.map(r => [esc(r.contentid), esc(r.url), esc(r.channel), r.req_total, esc(r.matchedby || 'Unmatched')].join(',')).join('\n');
		return header + body;
	}

	// type === 'all': both success=0 and success=1 rows
	const [failedRows, servedRows] = await Promise.all([
		isOthers
			? getAllFailedContentRowsExcludingUrls({ ...filters, excludeUrls: mappedUrls, db })
			: getAllFailedContentRowsByUrls({ ...filters, urls: platformUrls, db }),
		isOthers
			? getAllServedContentRowsExcludingUrls({ ...filters, excludeUrls: mappedUrls, db })
			: getAllServedContentRowsByUrls({ ...filters, urls: platformUrls, db }),
	]);
	const header = 'content_id,bundle_id,channel,requests,matched_by,type\n';
	const failBody = failedRows.map(r => [esc(r.contentid), esc(r.url), esc(r.channel), r.req_total, esc(r.matchedby || 'Unmatched'), 'failed'].join(','));
	const servBody = servedRows.map(r => [esc(r.contentid), esc(r.url), esc(r.channel), r.req_total, esc(r.matchedby || ''), 'served'].join(','));
	return header + [...failBody, ...servBody].join('\n');
}

async function getPeriodComparison({ dateFrom, dateTo, brandSafe, platformList, region = 'all', partner = 'TTD' }) {
	const db = resolveDb(partner);
	const { getCtvFailedAgg, getCtvTotalAgg } = getRepo(partner);
	console.log(`[SVC:failure-queue] getPeriodComparison dateFrom=${dateFrom} dateTo=${dateTo}`);

	const msPerDay = 86400000;
	const fromMs = new Date(dateFrom).getTime();
	const toMs = new Date(dateTo).getTime();
	const windowDays = Math.round((toMs - fromMs) / msPerDay) + 1;

	const prevDateTo = new Date(fromMs - msPerDay).toISOString().slice(0, 10);
	const prevDateFrom = new Date(fromMs - windowDays * msPerDay).toISOString().slice(0, 10);

	let urls = [];
	if (platformList && platformList.length) {
		const urlMap = await getAllPlatformUrlMappings();
		urls = [...urlMap.entries()]
			.filter(([, p]) => platformList.includes(p.toLowerCase()))
			.map(([url]) => url);
		if (!urls.length) return null;
	}

	const base = { brandSafe, region, urls, groupBy: 'date' };
	const [curFailed, curTotal, prevFailed, prevTotal] = await Promise.all([
		getCtvFailedAgg({ ...base, dateFrom, dateTo, db }),
		getCtvTotalAgg({ ...base, dateFrom, dateTo, db }),
		getCtvFailedAgg({ ...base, dateFrom: prevDateFrom, dateTo: prevDateTo, db }),
		getCtvTotalAgg({ ...base, dateFrom: prevDateFrom, dateTo: prevDateTo, db }),
	]);

	const sum = rows => rows.reduce((s, r) => s + Number(r.req_total), 0);
	const curFailedCount = sum(curFailed);
	const curTotalCount = sum(curTotal);
	const prevFailedCount = sum(prevFailed);
	const prevTotalCount = sum(prevTotal);

	const curSuccessCount = curTotalCount - curFailedCount;
	const prevSuccessCount = prevTotalCount - prevFailedCount;
	const curRate = curTotalCount ? curSuccessCount / curTotalCount * 100 : 0;
	const prevRate = prevTotalCount ? prevSuccessCount / prevTotalCount * 100 : 0;

	return {
		currentPeriod: { dateFrom, dateTo, totalRequests: curTotalCount, failedCount: curFailedCount, successCount: curSuccessCount, successRate: curRate },
		previousPeriod: { dateFrom: prevDateFrom, dateTo: prevDateTo, totalRequests: prevTotalCount, failedCount: prevFailedCount, successCount: prevSuccessCount, successRate: prevRate },
		deltaRate: curRate - prevRate,
		deltaReqs: curSuccessCount - prevSuccessCount,
	};
}

async function getContentHits({ platform, dateFrom, dateTo, brandSafe, matchedBy, region = 'all', limit = 50, offset = 0, partner = 'TTD' }) {
	const db = resolveDb(partner);
	console.log(`[SVC:failure-queue] getContentHits platform=${platform} matchedBy=${matchedBy} offset=${offset}`);
	const urlMap = await getAllPlatformUrlMappings();
	const platformUrls = [...urlMap.entries()]
		.filter(([, p]) => p.toLowerCase() === platform.toLowerCase())
		.map(([url]) => url);
	if (!platformUrls.length) return { rows: [], hasMore: false };

	const { rows, hasMore } = await getCtvContentHits({ dateFrom, dateTo, brandSafe, urls: platformUrls, matchedBy, limit, offset, db });
	return {
		rows: rows.map(r => ({ contentId: r.contentid, hits: Number(r.hits), title: r.title || '', series: r.series || '' })),
		hasMore,
	};
}


async function getSegmentRankingsSvc({ dateFrom, dateTo, brandSafe, region, n = 10, partner = 'TTD' }) {
	const db = resolveDb(partner);
	console.log(`[SVC:failure-queue] getSegmentRankings dateFrom=${dateFrom} dateTo=${dateTo}`);
	const { top, bottom } = await getSegmentRankings({ dateFrom, dateTo, brandSafe, region, n, db });
	const map = row => ({
		segment: row.seg_tag,
		timesServed: Number(row.times_served),
		distinctContent: Number(row.distinct_content),
		totalRequests: Number(row.total_requests),
	});
	return { top: top.map(map), bottom: bottom.map(map) };
}

async function getSegmentDetailSvc({ segment, dateFrom, dateTo, brandSafe, region, partner = 'TTD' }) {
	const db = resolveDb(partner);
	console.log(`[SVC:failure-queue] getSegmentDetail segment=${segment}`);
	const urlMap = await getAllPlatformUrlMappings();
	const { overview, platforms } = await getSegmentDetail({ dateFrom, dateTo, brandSafe, region, segment, db });
	const total   = Number(overview.total_requests ?? 0);
	const served  = Number(overview.times_served   ?? 0);
	const content = Number(overview.distinct_content ?? 0);
	const platformList = platforms.map(r => ({
		platform:        urlMap.get(r.url) || 'Others',
		timesServed:     Number(r.times_served),
		distinctContent: Number(r.distinct_content),
	}));
	// merge Others
	const pMap = {};
	for (const p of platformList) {
		pMap[p.platform] = pMap[p.platform]
			? { ...pMap[p.platform], timesServed: pMap[p.platform].timesServed + p.timesServed, distinctContent: pMap[p.platform].distinctContent + p.distinctContent }
			: { ...p };
	}
	return {
		segment, timesServed: served, distinctContent: content,
		totalRequests: total,
		successRate: total ? (served / total * 100) : 0,
		platforms: Object.values(pMap).sort((a, b) => b.timesServed - a.timesServed),
	};
}


async function getPlatformSegmentCountsSvc({ dateFrom, dateTo, brandSafe, region, partner = 'TTD' }) {
  const db = resolveDb(partner);
  const urlMap = await getAllPlatformUrlMappings();
  const urls = Array.from(urlMap.keys());
  // Fetch mapped-platform counts + Others in parallel
  const [rows, othersRows] = await Promise.all([
    getPlatformSegmentCounts({ dateFrom, dateTo, brandSafe, region, urls, db }),
    getPlatformSegmentCounts({ dateFrom, dateTo, brandSafe, region, excludeUrls: urls, db }),
  ]);
  const result = {};
  for (const r of rows) {
    const platform = urlMap.get(r.url);
    if (!platform) continue;
    result[platform] = (result[platform] || 0) + Number(r.seg_count);
  }
  if (othersRows.length) result['Others'] = Number(othersRows[0].seg_count);
  return result;
}

async function getPlatformSegmentDetailSvc({ platform, dateFrom, dateTo, brandSafe, region, partner = 'TTD' }) {
  const db = resolveDb(partner);
  const { getCtvFailedAgg, getCtvTotalAgg } = getRepo(partner);
  const urlMap = await getAllPlatformUrlMappings();
  const allUrls = Array.from(urlMap.keys());
  const isOthers = platform.toLowerCase() === 'others';
  const urls        = isOthers ? [] : [...urlMap.entries()].filter(([,p]) => p.toLowerCase() === platform.toLowerCase()).map(([u]) => u);
  const excludeUrls = isOthers ? allUrls : [];
  if (!urls.length && !isOthers) return [];
  const [rows, totalRows, failedRows] = await Promise.all([
    getPlatformSegmentDetail({ dateFrom, dateTo, brandSafe, region, urls, excludeUrls, db }),
    getCtvTotalAgg({ dateFrom, dateTo, brandSafe, region, urls, excludeUrls: isOthers ? allUrls : [], groupBy: 'url', db }),
    getCtvFailedAgg({ dateFrom, dateTo, brandSafe, region, urls, excludeUrls: isOthers ? allUrls : [], groupBy: 'url', db }),
  ]);
  const totalServed = Math.max(1,
    totalRows.reduce((s, r) => s + Number(r.req_total), 0) -
    failedRows.reduce((s, r) => s + Number(r.req_total), 0)
  );
  return rows.map(r => ({
    segment:   r.segment,
    served:    Number(r.served),
    total:     totalServed,
    servedPct: Number(r.served) / totalServed * 100,
  }));
}

function prevPeriodDates(dateFrom, dateTo) {
  const msPerDay   = 86400000;

  const fromMs     = new Date(dateFrom).getTime();
  const toMs       = new Date(dateTo).getTime();
  const daysDiff   = Math.round((toMs - fromMs) / msPerDay) + 1;
  const prevTo     = new Date(fromMs - msPerDay).toISOString().slice(0, 10);
  const prevFrom   = new Date(fromMs - msPerDay * daysDiff).toISOString().slice(0, 10);
  return { prevFrom, prevTo, daysDiff };
}

function aggregateRedisRows(rows) {
  let totalHits = 0, servedRequests = 0;
  for (const r of rows) {
    const hits = Number(r.total);
    totalHits += hits;
    if (r.matchedby !== '' && r.matchedby != null) servedRequests += hits;
  }
  return { totalHits, servedRequests };
}

/**
 * KPI summary under an IRIS/NON-IRIS filter. Redis day snapshots carry no iris
 * flag, so everything comes from ClickHouse. Same response shape as the Redis
 * path — the FE KPI card is agnostic to the source.
 */
async function getPubmaticSummaryFiltered({ dateFrom, dateTo, region, contentIdType, db, urlMap, prevFrom, prevTo, daysDiff }) {
  const [dayRows, appidRows, contentCounts, prevTotals] = await Promise.all([
    pubmaticRepo.getPubmaticDailyAgg({ dateFrom, dateTo, region, contentIdType, db }),
    pubmaticRepo.getPubmaticAppidAgg({ dateFrom, dateTo, region, contentIdType, db }),
    pubmaticRepo.getPubmaticContentCounts({ dateFrom, dateTo, region, contentIdType, db }),
    daysDiff <= 45
      ? pubmaticRepo.getPubmaticTotalHits({ dateFrom: prevFrom, dateTo: prevTo, region, contentIdType, db })
      : Promise.resolve(null),
  ]);

  let totalHits = 0, servedRequests = 0, totalRows = 0, servedRows = 0;
  const dailyRates = [];
  for (const r of dayRows) {
    const dTotal = Number(r.total), dServed = Number(r.served);
    totalHits += dTotal; servedRequests += dServed;
    totalRows += Number(r.total_rows); servedRows += Number(r.served_rows);
    if (dTotal > 0) dailyRates.push({ date: r.date, rate: (dServed / dTotal) * 100 });
  }

  let knownHits = 0, unknownHits = 0;
  const platMap = {};
  for (const r of appidRows) {
    const hits = Number(r.total);
    const platformName = urlMap.get(r.appid);
    if (platformName) {
      knownHits            += hits;
      platMap[platformName] = (platMap[platformName] || 0) + hits;
    } else {
      unknownHits += hits;
    }
  }
  const platformBreakdown = [
    ...Object.entries(platMap).map(([platform, hits]) => ({ platform, hits })).sort((a, b) => b.hits - a.hits),
    ...(unknownHits > 0 ? [{ platform: 'Unknown', hits: unknownHits }] : []),
  ];

  const uniqueContentIds     = Number(contentCounts.unique_content_ids    || 0);
  const uniqueContentMatched = Number(contentCounts.unique_content_matched || 0);
  const contentMatchRate     = uniqueContentIds > 0 ? (uniqueContentMatched / uniqueContentIds) * 100 : 0;
  const successRate          = totalHits > 0 ? (servedRequests / totalHits) * 100 : 0;
  const failures             = totalHits - servedRequests;

  let prev  = null;
  let delta = null;
  const prevTotal  = Number(prevTotals?.total  || 0);
  const prevServed = Number(prevTotals?.served || 0);
  if (prevTotal > 0) {
    const prevSuccessRate = (prevServed / prevTotal) * 100;
    const prevFailures    = prevTotal - prevServed;
    const prevFailureRate = 100 - prevSuccessRate;
    const failureRate     = 100 - successRate;
    prev  = { totalHits: prevTotal, servedRequests: prevServed, successRate: prevSuccessRate, failureRate: prevFailureRate, failures: prevFailures };
    delta = {
      totalHits:      ((totalHits - prevTotal) / prevTotal) * 100,
      servedRequests: prevServed  > 0 ? ((servedRequests - prevServed)  / prevServed)  * 100 : null,
      successRate:    successRate - prevSuccessRate,
      failureRate:    failureRate - prevFailureRate,
      failures:       prevFailures > 0 ? ((failures - prevFailures) / prevFailures) * 100 : null,
    };
  }

  return {
    totalHits, totalRows, servedRequests, servedRows,
    knownHits, unknownHits, platformBreakdown,
    uniqueContentIds, uniqueContentMatched, contentMatchRate,
    successRate, failures, dailyRates, prev, delta,
    // fields kept for API compatibility
    uniqueTotal: 0, uniqueMatched: 0, uniqueUnmatched: 0, matchRate: 0, matchedContentTotalReqs: 0,
  };
}

async function getPubmaticSummarySvc({ dateFrom, dateTo, region, contentIdType = 'all', partner = 'Pubmatic' }) {
  const db     = resolveDb(partner);
  const urlMap = await getAllPlatformUrlMappings();

  const { prevFrom: prevFromDate, prevTo: prevToDate, daysDiff } = prevPeriodDates(dateFrom, dateTo);

  if (contentIdType !== 'all') {
    return getPubmaticSummaryFiltered({ dateFrom, dateTo, region, contentIdType, db, urlMap, prevFrom: prevFromDate, prevTo: prevToDate, daysDiff });
  }

  // Load current + previous Redis data + ClickHouse uniq in parallel
  const [{ byDay, flat: rows }, summary, contentCounts, prevRows] = await Promise.all([
    pubmaticRedisRepo.loadRowsByDay(dateFrom, dateTo, region),
    pubmaticRedisRepo.loadSummaries(dateFrom, dateTo, region),
    pubmaticRepo.getPubmaticContentCounts({ dateFrom, dateTo, region, db }),
    daysDiff <= 45 ? pubmaticRedisRepo.loadRows(prevFromDate, prevToDate, region) : Promise.resolve([]),
  ]);

  // Daily success rates for sparkline (from byDay map, no extra Redis call)
  const dailyRates = [];
  for (const [date, dayRows] of byDay) {
    let dTotal = 0, dServed = 0;
    for (const r of dayRows) {
      const h = Number(r.total);
      dTotal += h;
      if (r.matchedby !== '' && r.matchedby != null) dServed += h;
    }
    if (dTotal > 0) dailyRates.push({ date, rate: (dServed / dTotal) * 100 });
  }

  // Aggregate current period from Redis rows
  let totalHits      = 0;
  let servedRequests = 0;
  let knownHits      = 0;
  let unknownHits    = 0;
  const platMap      = {};

  for (const r of rows) {
    const hits    = Number(r.total);
    const matched = r.matchedby !== '' && r.matchedby != null;

    totalHits      += hits;
    if (matched) servedRequests += hits;

    const platformName = urlMap.get(r.appid);
    if (platformName) {
      knownHits             += hits;
      platMap[platformName]  = (platMap[platformName] || 0) + hits;
    } else {
      unknownHits += hits;
    }
  }

  const platformBreakdown = [
    ...Object.entries(platMap).map(([platform, hits]) => ({ platform, hits })).sort((a, b) => b.hits - a.hits),
    ...(unknownHits > 0 ? [{ platform: 'Unknown', hits: unknownHits }] : []),
  ];

  const uniqueContentIds     = Number(contentCounts.unique_content_ids    || 0);
  const uniqueContentMatched = Number(contentCounts.unique_content_matched || 0);
  const contentMatchRate     = uniqueContentIds > 0 ? (uniqueContentMatched / uniqueContentIds) * 100 : 0;
  const successRate          = totalHits > 0 ? (servedRequests / totalHits) * 100 : 0;
  const failures             = totalHits - servedRequests;

  // Previous period comparison
  let prev  = null;
  let delta = null;

  if (prevRows.length > 0) {
    const p = aggregateRedisRows(prevRows);
    const prevSuccessRate = p.totalHits > 0 ? (p.servedRequests / p.totalHits) * 100 : 0;
    const prevFailures    = p.totalHits - p.servedRequests;

    const prevFailureRate = 100 - prevSuccessRate;
    const failureRate     = 100 - successRate;

    prev = {
      totalHits:      p.totalHits,
      servedRequests: p.servedRequests,
      successRate:    prevSuccessRate,
      failureRate:    prevFailureRate,
      failures:       prevFailures,
    };

    delta = {
      totalHits:      p.totalHits      > 0 ? ((totalHits      - p.totalHits)      / p.totalHits)      * 100 : null,
      servedRequests: p.servedRequests  > 0 ? ((servedRequests - p.servedRequests) / p.servedRequests) * 100 : null,
      successRate:    successRate - prevSuccessRate,
      failureRate:    failureRate - prevFailureRate,
      failures:       prevFailures      > 0 ? ((failures       - prevFailures)      / prevFailures)      * 100 : null,
    };
  }

  return {
    totalHits,
    totalRows:             summary.totalRows,
    servedRequests,
    servedRows:            summary.servedRows,
    knownHits,
    unknownHits,
    platformBreakdown,
    uniqueContentIds,
    uniqueContentMatched,
    contentMatchRate,
    successRate,
    failures,
    dailyRates,
    prev,
    delta,
    // fields kept for API compatibility
    uniqueTotal:           0,
    uniqueMatched:         0,
    uniqueUnmatched:       0,
    matchRate:             0,
    matchedContentTotalReqs: 0,
  };
}

async function getPubmaticAppidBreakdownSvc({ dateFrom, dateTo, region, partner = 'Pubmatic' }) {
  const db = resolveDb(partner);
  const urlMap = await getAllPlatformUrlMappings();
  const rows = await pubmaticRepo.getPubmaticDistinctAppids({ dateFrom, dateTo, region, db });

  const platformMap = {};
  const unknownList = [];

  for (const r of rows) {
    const name = urlMap.get(r.appid);
    if (name) {
      if (!platformMap[name]) platformMap[name] = { platform: name, appids: [] };
      platformMap[name].appids.push(r.appid);
    } else {
      unknownList.push(r.appid);
    }
  }

  const breakdown = [
    ...Object.values(platformMap).sort((a, b) => b.appids.length - a.appids.length),
    ...(unknownList.length ? [{ platform: 'Unknown', appids: unknownList }] : []),
  ].map(p => ({ ...p, count: p.appids.length }));

  const knownCount   = rows.filter(r => urlMap.has(r.appid)).length;
  const unknownCount = rows.filter(r => !urlMap.has(r.appid)).length;

  return { totalAppids: rows.length, knownCount, unknownCount, breakdown };
}

/**
 * Per-platform content ID coverage: how many Pubmatic content_ids (in the
 * selected period) are present in our dpttd platform datasets.
 *
 * Approach:
 *  1. platform_url_mapping → platform → appids (all known platforms)
 *  2. dpttd cache (lazy, built in background at startup) → per-platform Sets
 *  3. For each platform query Pubmatic for distinct content_ids → intersect
 */
async function getPubmaticContentCoverageSvc({ dateFrom, dateTo, region, partner = 'Pubmatic' }) {
  const db = resolveDb(partner);
  const urlMap = await getAllPlatformUrlMappings();

  // Build platform → appids map from platform_url_mapping
  const platformToAppids = new Map();
  for (const [appid, platform] of urlMap.entries()) {
    if (!platformToAppids.has(platform)) platformToAppids.set(platform, []);
    platformToAppids.get(platform).push(appid);
  }

  // Load dpttd content-ID cache (may await up to ~140s on first call after startup)
  const { perPlatform: dpttdPerPlatform } = await getContentIdCache();

  // Query Pubmatic for each known platform's content_ids in parallel, then intersect
  const results = await Promise.all(
    Array.from(platformToAppids.entries()).map(async ([platform, appids]) => {
      const rows = await pubmaticRepo.getPubmaticDistinctContentIdsByAppids({
        dateFrom, dateTo, region, appids, db,
      });
      const pubmaticSet = new Set(rows.map(r => r.content_id));
      const dpttdSet    = dpttdPerPlatform.get(platform);
      const dpttdCount  = dpttdSet ? dpttdSet.size : 0;

      let covered = 0;
      if (dpttdSet && dpttdSet.size > 0) {
        for (const id of pubmaticSet) {
          if (dpttdSet.has(id)) covered++;
        }
      }

      const total = pubmaticSet.size;
      const coverageRate = total > 0 ? +((covered / total) * 100).toFixed(1) : 0;

      return {
        platform,
        pubmaticIds: total,
        dpttdIds:    dpttdCount,
        covered,
        uncovered:   total - covered,
        coverageRate,
        hasDpttdData: dpttdCount > 0,
      };
    })
  );

  return results
    .filter(r => r.pubmaticIds > 0)
    .sort((a, b) => b.pubmaticIds - a.pubmaticIds);
}

async function getPubmaticContentGapSvc({ dateFrom, dateTo, region, partner = 'Pubmatic' }) {
  const db     = resolveDb(partner);
  const urlMap = await getAllPlatformUrlMappings();
  const rows   = await pubmaticRepo.getPubmaticContentGap({ dateFrom, dateTo, region, db });

  return rows.map(r => {
    const platform   = urlMap.get(r.appid) ?? null;
    const total      = Number(r.total_distinct);
    const matched    = Number(r.matched);
    const unmatched  = Number(r.unmatched);
    const matchRate  = total ? +((matched / total) * 100).toFixed(1) : 0;
    return {
      appid:    r.appid,
      platform: platform ?? `Unknown (${r.appid})`,
      known:    !!platform,
      total,
      matched,
      unmatched,
      matchRate,
    };
  });
}


/**
 * TTD matchby breakdown. ctv_stats matchedby values are `<Category>_<Platform>`
 * (G_Roku, C_Tubi, CG_Other, ...) — split on the FIRST underscore into
 * category + platform. Response shape mirrors the Pubmatic matchby card.
 */
async function getTtdMatchbyBreakdownSvc({ dateFrom, dateTo, region, partner = 'TTD' }) {
  const db = resolveDb(partner);
  const [rows, totals] = await Promise.all([
    ctvStatsRepo.getTtdMatchbyBreakdown({ dateFrom, dateTo, region, db }),
    ctvStatsRepo.getTtdTotalHits({ dateFrom, dateTo, region, db }),
  ]);

  const mapped = rows.map(r => {
    const sep      = r.matchedby.indexOf('_');
    const category = sep === -1 ? r.matchedby : r.matchedby.slice(0, sep);
    const platform = sep === -1 ? 'Other'     : r.matchedby.slice(sep + 1);
    return {
      matchedby:  category,
      matchLabel: TTD_MATCHBY_LABELS[category] ?? category,
      appid:      r.matchedby,
      platform,
      known:      true,
      totalRows:  Number(r.total_rows),
      totalHits:  Number(r.total_hits),
    };
  });

  return { rows: mapped, grandTotal: Number(totals.total || 0) };
}

async function getPubmaticMatchbyBreakdownSvc({ dateFrom, dateTo, region, contentIdType = 'all', partner = 'Pubmatic' }) {
  const db = resolveDb(partner);
  const filtered = contentIdType !== 'all';
  const { prevFrom, prevTo } = prevPeriodDates(dateFrom, dateTo);
  // Redis snapshots carry no iris flag — grand total comes from ClickHouse when filtered.
  const [rows, totalSource, urlMap, prevRows] = await Promise.all([
    pubmaticRepo.getPubmaticMatchbyBreakdown({ dateFrom, dateTo, region, contentIdType, db }),
    filtered
      ? pubmaticRepo.getPubmaticTotalHits({ dateFrom, dateTo, region, contentIdType, db })
      : pubmaticRedisRepo.loadRows(dateFrom, dateTo, region),
    getAllPlatformUrlMappings(),
    pubmaticRepo.getPubmaticMatchbyBreakdown({ dateFrom: prevFrom, dateTo: prevTo, region, contentIdType, db }),
  ]);

  const grandTotal = filtered
    ? Number(totalSource.total || 0)
    : totalSource.reduce((s, r) => s + Number(r.total), 0);

  const mapped = rows.map(r => {
    const platform = urlMap.get(r.appid) ?? null;
    return {
      matchedby:  r.matchedby,
      matchLabel: MATCHBY_LABELS[r.matchedby] ?? r.matchedby,
      appid:      r.appid,
      platform:   platform ?? `Unknown (${r.appid})`,
      known:      !!platform,
      totalRows:  Number(r.total_rows),
      totalHits:  Number(r.total_hits),
    };
  });
  mapped.sort((a, b) => {
    const ai = MATCHBY_ORDER.indexOf(a.matchedby);
    const bi = MATCHBY_ORDER.indexOf(b.matchedby);
    return (ai === -1 ? 999 : ai) - (bi === -1 ? 999 : bi);
  });

  // Period-over-period % change per category, aggregated across all platforms —
  // null when the category had zero hits in the previous period (nothing to compare against).
  const curByCat = {};
  for (const r of mapped) curByCat[r.matchedby] = (curByCat[r.matchedby] || 0) + r.totalHits;
  const prevByCat = {};
  for (const r of prevRows) prevByCat[r.matchedby] = (prevByCat[r.matchedby] || 0) + Number(r.total_hits);
  const categoryDeltaPct = {};
  for (const code of Object.keys(curByCat)) {
    const prv = prevByCat[code] || 0;
    categoryDeltaPct[code] = prv > 0 ? +(((curByCat[code] - prv) / prv) * 100).toFixed(1) : null;
  }

  return { rows: mapped, grandTotal, categoryDeltaPct };
}

// ── Platform Breakdown (Explore) ─────────────────────────────────────────────

function shapePlatformBreakdownRows(aggRows, urlMap, platformKey, matchbyOrder, matchbyLabels) {
  const blankAcc = () => ({
    total: 0, notEnoughData: 0, someDataAvailable: 0, notMatched: 0,
    categories: Object.fromEntries(matchbyOrder.map(c => [c, 0])),
  });

  const byPlatform = new Map();
  const unknownAppids = []; // individual raw appids/urls that fell into "Unknown" — surfaced for the accordion drill-in
  for (const r of aggRows) {
    const rawKey = r[platformKey];
    const platform = urlMap.get(rawKey) || 'Unknown';
    if (!byPlatform.has(platform)) byPlatform.set(platform, blankAcc());
    const a = byPlatform.get(platform);
    const rowTotal = Number(r.total_sum || 0);
    a.total             += rowTotal;
    a.notEnoughData     += Number(r.not_enough_data || 0);
    a.someDataAvailable += Number(r.some_data_available || 0);
    a.notMatched        += Number(r.not_matched || 0);
    for (const c of matchbyOrder) a.categories[c] += Number(r[`cat_${c.toLowerCase()}`] || 0);
    if (platform === 'Unknown') unknownAppids.push({ appid: rawKey, total: rowTotal });
  }

  const pct = (part, total) => total > 0 ? +((part / total) * 100).toFixed(1) : 0;
  const shaped = [...byPlatform.entries()]
    .map(([platform, a]) => ({
      platform,
      totalRequests:     a.total,
      notEnoughData:     { count: a.notEnoughData,     pct: pct(a.notEnoughData, a.total) },
      someDataAvailable: { count: a.someDataAvailable, pct: pct(a.someDataAvailable, a.total) },
      notMatched:        { count: a.notMatched,        pct: pct(a.notMatched, a.total) },
      categories: matchbyOrder.map(code => ({
        code, label: matchbyLabels[code] ?? code,
        count: a.categories[code], pct: pct(a.categories[code], a.total),
      })),
      // Capped at 200 — matches getPubmaticUnknownAppids's convention (this feeds
      // a scrollable drill-in list, not a paginated table; the long tail beyond
      // 200 is negligible volume and would otherwise dump tens of thousands of
      // DOM rows on the client).
      ...(platform === 'Unknown' ? { unknownAppids: unknownAppids.sort((x, y) => y.total - x.total).slice(0, 200) } : {}),
    }));

  // Known platforms ranked by volume; "Unknown" (if present) always pinned last —
  // it's a catch-all bucket, not a real platform to compete for the top spot.
  const known   = shaped.filter(r => r.platform !== 'Unknown').sort((x, y) => y.totalRequests - x.totalRequests);
  const unknown = shaped.filter(r => r.platform === 'Unknown');
  return [...known, ...unknown];
}

async function getPubmaticPlatformBreakdownSvc({ dateFrom, dateTo, region, contentIdType = 'all' }) {
  const db = resolveDb('Pubmatic');
  const [{ rows, sql }, urlMap] = await Promise.all([
    pubmaticRepo.getPubmaticPlatformBreakdownAgg({ dateFrom, dateTo, region, contentIdType, db }),
    getAllPlatformUrlMappings(),
  ]);
  return {
    rows: shapePlatformBreakdownRows(rows, urlMap, 'appid', MATCHBY_ORDER, MATCHBY_LABELS),
    categories: MATCHBY_ORDER.map(code => ({ code, label: MATCHBY_LABELS[code] ?? code })),
    query: sql,
  };
}

async function getTtdPlatformBreakdownSvc({ dateFrom, dateTo, region }) {
  const db = resolveDb('TTD');
  const [{ rows, sql }, urlMap] = await Promise.all([
    ctvStatsRepo.getTtdPlatformBreakdownAgg({ dateFrom, dateTo, region, db }),
    getAllPlatformUrlMappings(),
  ]);
  return {
    rows: shapePlatformBreakdownRows(rows, urlMap, 'url', TTD_MATCHBY_ORDER, TTD_MATCHBY_LABELS),
    categories: TTD_MATCHBY_ORDER.map(code => ({ code, label: TTD_MATCHBY_LABELS[code] ?? code })),
    query: sql,
  };
}

/**
 * Resolves a display platform name back to its appids/urls for the drilldown
 * query. "Unknown" (Platform Breakdown's label) and "Other" (Matchby
 * Breakdown — Daily's label for the exact same concept — an appid/url with
 * no platform_url_mapping entry) both flip to an exclude-list of every known
 * appid/url, rather than an (empty) include-list that would zero out results.
 */
async function resolvePlatformIdentifiers(platform) {
  // 'all' — used by the Matchby Breakdown — Daily day-row drilldown when no
  // specific platform is selected — means "no appid/url restriction at all".
  if (platform === 'all') return { include: null, exclude: null };
  const urlMap = await getAllPlatformUrlMappings();
  if (platform === 'Unknown' || platform === 'Other') return { include: null, exclude: [...urlMap.keys()] };
  return { include: [...urlMap.entries()].filter(([, p]) => p === platform).map(([key]) => key), exclude: null };
}

/**
 * Backward compat: legacy callers (Platform Breakdown, Matchby Daily, Content
 * Quality Daily) still pass one `metric` value. The drilldown page's own
 * filter dropdowns pass matchedbyFilter/qualityFilter explicitly and combine
 * both. When only `metric` is given, classify it into whichever family it
 * belongs to so old links keep working unchanged.
 */
function resolvePbFilters({ metric, matchedbyFilter, qualityFilter }) {
  if (matchedbyFilter !== undefined || qualityFilter !== undefined) return { matchedbyFilter, qualityFilter };
  if (metric && pubmaticRepo.pbMatchedbyCondition(metric) !== null) return { matchedbyFilter: metric, qualityFilter: undefined };
  return { matchedbyFilter: undefined, qualityFilter: metric };
}
function resolveTtdFilters({ metric, matchedbyFilter, qualityFilter }) {
  if (matchedbyFilter !== undefined || qualityFilter !== undefined) return { matchedbyFilter, qualityFilter };
  if (metric && ctvStatsRepo.ttdMatchedbyCondition(metric) !== null) return { matchedbyFilter: metric, qualityFilter: undefined };
  return { matchedbyFilter: undefined, qualityFilter: metric };
}

function shapeDrilldownSummary(row) {
  const totalRequests = Number(row.total_requests) || 0;
  const total   = Number(row.total_content_ids) || 0;
  const matched = Number(row.matched_content_ids) || 0;
  return {
    totalRequests,
    totalContentIds:      total,
    matchedContentIds:    matched,
    unmatchedContentIds:  total - matched,
    matchedPct:           total > 0 ? +((matched / total) * 100).toFixed(1) : 0,
  };
}

async function getPubmaticPlatformDrilldownSvc({ dateFrom, dateTo, region, contentIdType = 'all', platform, metric, matchedbyFilter, qualityFilter, limit = 100, offset = 0 }) {
  const db = resolveDb('Pubmatic');
  const { include, exclude } = await resolvePlatformIdentifiers(platform);
  const filters = resolvePbFilters({ metric, matchedbyFilter, qualityFilter });

  const [{ rows, sql }, summary] = await Promise.all([
    pubmaticRepo.getPubmaticPlatformDrilldown({
      dateFrom, dateTo, region, appids: include, excludeAppids: exclude, ...filters, contentIdType, limit, offset, db,
    }),
    pubmaticRepo.getPubmaticDrilldownSummary({
      dateFrom, dateTo, region, appids: include, excludeAppids: exclude, contentIdType, ...filters, db,
    }),
  ]);
  const hasMore = rows.length > limit;
  const page = hasMore ? rows.slice(0, limit) : rows;
  return {
    rows: page.map(r => {
      const q = pubmaticRepo.pbQualityFlagFor(filters.qualityFilter, platform, r);
      return {
        title:      r.content_title || '',
        series:     r.content_series || '',
        contentId:  r.content_id || '',
        contentUrl: r.content_url || '',
        genre:      r.content_genre || '',
        category:   r.content_cat || '',
        rating:     r.content_contentrating || '',
        matchedby:  r.matchedby || '',
        appid:      r.appid || '',
        storeUrl:   r.storeurl || '',
        total:      Number(r.total_count),
        ...(q ? { qualityFlag: q.flag, qualityNote: q.note } : {}),
      };
    }),
    hasMore,
    query: sql,
    summary: shapeDrilldownSummary(summary.row),
  };
}

async function getTtdPlatformDrilldownSvc({ dateFrom, dateTo, region, platform, metric, matchedbyFilter, qualityFilter, limit = 100, offset = 0 }) {
  const db = resolveDb('TTD');
  const { include, exclude } = await resolvePlatformIdentifiers(platform);
  const filters = resolveTtdFilters({ metric, matchedbyFilter, qualityFilter });

  const [{ rows, sql }, summary] = await Promise.all([
    ctvStatsRepo.getTtdPlatformDrilldown({
      dateFrom, dateTo, region, urls: include, excludeUrls: exclude, ...filters, limit, offset, db,
    }),
    ctvStatsRepo.getTtdDrilldownSummary({
      dateFrom, dateTo, region, urls: include, excludeUrls: exclude, ...filters, db,
    }),
  ]);
  const hasMore = rows.length > limit;
  const page = hasMore ? rows.slice(0, limit) : rows;
  return {
    rows: page.map(r => {
      const q = ctvStatsRepo.ttdQualityFlagFor(filters.qualityFilter, r);
      return {
        title:     r.title || '',
        series:    r.series || '',
        contentId: r.contentid || '',
        channel:   r.channel || '',
        segment:   r.segment || '',
        matchedby: r.matchedby || '',
        url:       r.url || '',
        total:     Number(r.total_count),
        ...(q ? { qualityFlag: q.flag, qualityNote: q.note } : {}),
      };
    }),
    hasMore,
    query: sql,
    summary: shapeDrilldownSummary(summary.row),
  };
}

/** Static "orientation" baseline — platform+day scope only, ignores any matchedby/quality filter. Same shape as the drilldown response's own `summary`. */
async function getPubmaticDrilldownHeaderSvc({ dateFrom, dateTo, region, contentIdType = 'all', platform }) {
  const db = resolveDb('Pubmatic');
  const { include, exclude } = await resolvePlatformIdentifiers(platform);
  const summary = await pubmaticRepo.getPubmaticDrilldownSummary({
    dateFrom, dateTo, region, appids: include, excludeAppids: exclude, contentIdType, db,
  });
  return shapeDrilldownSummary(summary.row);
}

async function getTtdDrilldownHeaderSvc({ dateFrom, dateTo, region, platform }) {
  const db = resolveDb('TTD');
  const { include, exclude } = await resolvePlatformIdentifiers(platform);
  const summary = await ctvStatsRepo.getTtdDrilldownSummary({
    dateFrom, dateTo, region, urls: include, excludeUrls: exclude, db,
  });
  return shapeDrilldownSummary(summary.row);
}

async function getPubmaticContentIdDistributionSvc({ dateFrom, dateTo, region, contentIdType = 'all', partner = 'Pubmatic' }) {
  const db   = resolveDb(partner);
  const rows = await pubmaticRepo.getPubmaticContentIdDistribution({ dateFrom, dateTo, region, contentIdType, db });

  const out = { iris: { totalRequests: 0, pbcMatched: 0 }, nonIris: { totalRequests: 0, pbcMatched: 0 } };
  for (const r of rows) {
    const side = Number(r.is_iris) ? 'iris' : 'nonIris';
    out[side] = { totalRequests: Number(r.total_requests), pbcMatched: Number(r.pbc_matched) };
  }
  return out;
}

async function getPubmaticEnrichmentBreakdownSvc({ dateFrom, dateTo, region, contentIdType = 'all', partner = 'Pubmatic' }) {
  const db = resolveDb(partner);
  const { prevFrom, prevTo } = prevPeriodDates(dateFrom, dateTo);
  const [urlMap, rows, matchbyRows, prevRows] = await Promise.all([
    getAllPlatformUrlMappings(),
    pubmaticRepo.getPubmaticEnrichmentBreakdown({ dateFrom, dateTo, region, contentIdType, db }),
    pubmaticRepo.getPubmaticEnrichmentMatchbyBreakdown({ dateFrom, dateTo, region, contentIdType, db }),
    pubmaticRepo.getPubmaticEnrichmentBreakdown({ dateFrom: prevFrom, dateTo: prevTo, region, contentIdType, db }),
  ]);

  // Period-over-period % change in total requests, per platform — null when
  // the platform had zero requests in the previous period (nothing to compare against).
  const prevByPlatform = {};
  for (const r of prevRows) {
    const platform = urlMap.get(r.appid) || 'Other';
    prevByPlatform[platform] = (prevByPlatform[platform] || 0) + Number(r.total_requests);
  }

  const platformMap = new Map();
  const blank = platform => ({ platform, totalRequests: 0, matched: 0, unmatched: 0, distinctUnmatchedIds: 0, catMap: {} });

  for (const r of rows) {
    const platform = urlMap.get(r.appid) || 'Other';
    if (!platformMap.has(platform)) platformMap.set(platform, blank(platform));
    const p = platformMap.get(platform);
    p.totalRequests      += Number(r.total_requests);
    p.matched            += Number(r.matched);
    p.unmatched          += Number(r.unmatched);
    p.distinctUnmatchedIds += Number(r.distinct_unmatched_ids);
  }

  for (const r of matchbyRows) {
    const platform = urlMap.get(r.appid) || 'Other';
    if (!platformMap.has(platform)) platformMap.set(platform, blank(platform));
    const catMap = platformMap.get(platform).catMap;
    const cat = catMap[r.matchedby] ?? (catMap[r.matchedby] = { totalHits: 0, totalRows: 0 });
    cat.totalHits += Number(r.total_hits);
    cat.totalRows += Number(r.total_rows);
  }

  const known  = [];
  const other  = [];
  for (const p of platformMap.values()) {
    const { catMap, ...rest } = p;
    const categories = MATCHBY_ORDER
      .filter(code => catMap[code])
      .map(code => ({ matchedby: code, matchLabel: MATCHBY_LABELS[code] ?? code, ...catMap[code] }));
    const prevTotal = prevByPlatform[p.platform] || 0;
    const deltaPct  = prevTotal > 0 ? +(((p.totalRequests - prevTotal) / prevTotal) * 100).toFixed(1) : null;
    const entry = { ...rest, categories, unmatchedPct: p.totalRequests > 0 ? +((p.unmatched / p.totalRequests) * 100).toFixed(1) : 0, deltaPct };
    (p.platform === 'Other' ? other : known).push(entry);
  }

  known.sort((a, b) => b.totalRequests - a.totalRequests);
  return [...known, ...other];
}

const MATCHBY_CATS = ['PB_C', 'PB_CAT', 'PB_TS', 'PB_S', 'PB_G', 'PB_U'];

function aggregateByMatchedby(rows) {
  const map = {};
  for (const r of rows) {
    if (!r.matchedby) continue;
    map[r.matchedby] = (map[r.matchedby] || 0) + Number(r.total);
  }
  return map;
}

/**
 * Redis day-snapshot rows carry an is_iris flag (see SNAPSHOT_QUERY in
 * config/pubmatic-columns.js), so IRIS/NON-IRIS filtering is answered
 * entirely in-memory from Redis — no live ClickHouse query needed.
 */
async function loadPubmaticDayRows(dateFrom, dateTo, region, contentIdType) {
  const { byDay, flat } = await pubmaticRedisRepo.loadRowsByDay(dateFrom, dateTo, region);
  if (!contentIdType || contentIdType === 'all') return { byDay, flat };

  const wantIris = contentIdType === 'iris';
  const matches  = r => Boolean(r.is_iris) === wantIris;
  const filteredByDay = new Map();
  for (const [date, rows] of byDay) {
    const f = rows.filter(matches);
    if (f.length) filteredByDay.set(date, f);
  }
  return { byDay: filteredByDay, flat: flat.filter(matches) };
}

async function getPubmaticEnrichmentTrendSvc({ dateFrom, dateTo, region, contentIdType = 'all' }) {
  const msPerDay    = 86400000;
  const fromMs      = new Date(dateFrom).getTime();
  const toMs        = new Date(dateTo).getTime();
  const windowDays  = Math.round((toMs - fromMs) / msPerDay) + 1;
  const prevDateTo  = new Date(fromMs - msPerDay).toISOString().slice(0, 10);
  const prevDateFrom = new Date(fromMs - windowDays * msPerDay).toISOString().slice(0, 10);

  const [{ byDay, flat: currentFlat }, { flat: prevFlat }] = await Promise.all([
    loadPubmaticDayRows(dateFrom, dateTo, region, contentIdType),
    loadPubmaticDayRows(prevDateFrom, prevDateTo, region, contentIdType),
  ]);

  // Daily trend points
  const trend = [...byDay.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([date, rows]) => {
      const agg = aggregateByMatchedby(rows);
      const point = { date };
      for (const cat of MATCHBY_CATS) point[cat] = agg[cat] || 0;
      return point;
    });

  const current = aggregateByMatchedby(currentFlat);
  const prev    = aggregateByMatchedby(prevFlat);

  const delta = {};
  for (const cat of MATCHBY_CATS) {
    const cur = current[cat] || 0;
    const prv = prev[cat]    || 0;
    delta[cat] = {
      change: cur - prv,
      pct:    prv ? +((( cur - prv) / prv) * 100).toFixed(1) : null,
    };
  }

  return { trend, current, prev, delta };
}

const MATCHBY_DAILY_TABLE_MAX_DAYS = 14;

/**
 * Per-day matched/unmatched totals + per-category share, for the "how much
 * did each match category contribute, day by day" table. Pubmatic only
 * (PB_* categories). Reuses the same per-day Redis rows as the enrichment
 * trend chart — no new ClickHouse query.
 *
 * Two pivots on the same data:
 *  - platform omitted/'all' → aggregate across every platform (today's view),
 *    PLUS an embedded per-day `platforms[]` breakdown for the day-row accordion
 *    (computed from rows already in memory — no extra request per expand).
 *  - platform given (e.g. 'Pluto') → the exact same day/category shape, but
 *    scoped to that platform's appids only. No `platforms[]` in this mode —
 *    a row is already at platform granularity, nothing further to drill into.
 */
/** A day with real traffic but no rows matching this (region, contentIdType) slice — e.g. a real day with zero IRIS-tagged hits. */
const ZERO_MATCHBY_SUMMARY = { total: 0, matched: 0, unmatched: 0, matchedPct: 0, unmatchedPct: 0, categories: [] };

async function getPubmaticMatchbyDailyTableSvc({ dateFrom, dateTo, region = 'all', platform, contentIdType = 'all' }) {
  const msPerDay   = 86400000;
  const fromMs     = new Date(dateFrom).getTime();
  const toMs       = new Date(dateTo).getTime();
  const spanDays   = Math.round((toMs - fromMs) / msPerDay) + 1;
  // Defensive server-side cap — the FE also caps the picker at 14, but never trust the client alone.
  const clampedFrom = spanDays > MATCHBY_DAILY_TABLE_MAX_DAYS
    ? new Date(toMs - (MATCHBY_DAILY_TABLE_MAX_DAYS - 1) * msPerDay).toISOString().slice(0, 10)
    : dateFrom;

  const [precomputed, urlMap] = await Promise.all([
    pubmaticRedisRepo.loadMatchbyByDay(clampedFrom, dateTo),
    getAllPlatformUrlMappings(),
  ]);

  const knownPlatforms = [...new Set(urlMap.values())].sort();

  let targetPlatform = null;
  if (platform && platform.toLowerCase() !== 'all') {
    targetPlatform = knownPlatforms.find(p => p.toLowerCase() === platform.toLowerCase()) ?? platform;
  }

  // Precomputed (scripts/pubmatic-snapshot.js) covers every (region, contentIdType)
  // combo actually present in a day's rows. Days it doesn't cover — not yet
  // re-snapshotted since this feature shipped, or a combo genuinely absent that
  // day — fall back to computing straight from the raw Redis rows.
  const wantedDates  = enumerateDates(clampedFrom, dateTo);
  const bucketFor    = date => precomputed.get(date)?.[region]?.[contentIdType];
  const missingDates = wantedDates.filter(d => !bucketFor(d));

  let fallbackByDay = new Map();
  if (missingDates.length) {
    ({ byDay: fallbackByDay } = await loadPubmaticDayRows(clampedFrom, dateTo, region, contentIdType));
  }

  const days = wantedDates
    .filter(d => bucketFor(d) || fallbackByDay.has(d))
    .sort((a, b) => b.localeCompare(a))
    .map(date => {
      const bucket = bucketFor(date)
        ?? buildBreakdown(fallbackByDay.get(date) ?? [], { order: MATCHBY_ORDER, labels: MATCHBY_LABELS, keyField: 'appid', urlMap });

      if (targetPlatform) {
        // Scoped to one platform — already-computed platform entry (or an
        // all-zero row if that platform had no traffic this day), always with
        // zero-filled categories (matches the aggregate row's convention).
        const platEntry = bucket.platforms.find(p => p.platform === targetPlatform) ?? ZERO_MATCHBY_SUMMARY;
        return {
          date, total: platEntry.total, matched: platEntry.matched, unmatched: platEntry.unmatched,
          matchedPct: platEntry.matchedPct, unmatchedPct: platEntry.unmatchedPct,
          categories: expandCategories(platEntry, MATCHBY_ORDER, MATCHBY_LABELS),
        };
      }
      return {
        date, total: bucket.total, matched: bucket.matched, unmatched: bucket.unmatched,
        matchedPct: bucket.matchedPct, unmatchedPct: bucket.unmatchedPct,
        categories: bucket.categories, platforms: bucket.platforms,
      };
    });

  return {
    days,
    categories: MATCHBY_ORDER.map(code => ({ code, label: MATCHBY_LABELS[code] })),
    platforms: knownPlatforms,
  };
}

const CONTENT_QUALITY_MAX_DAYS = 14; // same defensive cap as Matchby Daily — this is a live ClickHouse query per request, not a Redis read

/**
 * Per-day content-field-presence rates ("is content_id/title/series/url even
 * populated") — same day-accordion + platform-pivot shape as
 * getPubmaticMatchbyDailyTableSvc, but NOT matchedby-based, and always live
 * ClickHouse (the Redis snapshot has no content fields to read).
 */
async function getPubmaticContentQualityDailyTableSvc({ dateFrom, dateTo, region = 'all', platform, contentIdType = 'all' }) {
  const db = resolveDb('Pubmatic');

  const msPerDay = 86400000;

  const fromMs   = new Date(dateFrom).getTime();
  const toMs     = new Date(dateTo).getTime();
  
  const spanDays = Math.round((toMs - fromMs) / msPerDay) + 1;
  const clampedFrom = spanDays > CONTENT_QUALITY_MAX_DAYS
    ? new Date(toMs - (CONTENT_QUALITY_MAX_DAYS - 1) * msPerDay).toISOString().slice(0, 10)
    : dateFrom;

  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatforms = [...new Set(urlMap.values())].sort();

  let appids = null;
  if (platform && platform.toLowerCase() !== 'all') {
    const target = platform.toLowerCase();
    appids = [...urlMap.entries()].filter(([, p]) => p.toLowerCase() === target).map(([a]) => a);
  }

  const { rows, sql } = await pubmaticRepo.getPubmaticContentQualityDailyRows({ dateFrom: clampedFrom, dateTo, region, appids, contentIdType, db });
  const metrics = pubmaticRepo.PB_QUALITY_METRICS;
  const pctOf = (n, total) => total > 0 ? +((n / total) * 100).toFixed(1) : 0;

  function summarize(rowSet) {
    let total = 0;
    const present = {};
    for (const m of metrics) present[m.code] = 0;
    for (const r of rowSet) {
      total += Number(r.total) || 0;
      for (const m of metrics) present[m.code] += Number(r[m.field]) || 0;
    }
    return { total, categories: metrics.map(m => ({ code: m.code, label: m.label, hits: present[m.code], pct: pctOf(present[m.code], total) })) };
  }

  const byDay = new Map();
  for (const r of rows) { if (!byDay.has(r.date)) byDay.set(r.date, []); byDay.get(r.date).push(r); }

  const days = [...byDay.entries()]
    .sort(([a], [b]) => b.localeCompare(a))
    .map(([date, dayRows]) => {
      const point = { date, ...summarize(dayRows) };
      if (!appids) {
        const platMap = new Map();
        for (const r of dayRows) {
          const plat = urlMap.get(r.appid) || 'Other';
          if (!platMap.has(plat)) platMap.set(plat, []);
          platMap.get(plat).push(r);
        }
        point.platforms = [...platMap.entries()]
          .map(([plat, platRows]) => ({ platform: plat, ...summarize(platRows) }))
          .sort((a, b) => b.total - a.total);
      }
      return point;
    });

  return { days, metrics: metrics.map(m => ({ code: m.code, label: m.label })), platforms: knownPlatforms, query: sql };
}

/**
 * TTD counterpart of getPubmaticMatchbyDailyTableSvc — same day-accordion +
 * platform-pivot shape, adapted for ctv_stats: Redis rows are
 * { url, matchedby, success, region, total } with matchedby composite
 * (`<Category>_<Platform>`), and iris is always excluded (no contentIdType
 * toggle for TTD). Platform is resolved via url -> platform_url_mapping
 * uniformly for matched AND unmatched rows (unmatched rows have no matchedby,
 * so there's no embedded platform suffix to fall back on) — this differs
 * slightly from the main TTD Matchby Breakdown card, which only shows
 * platforms for matched rows via the embedded suffix.
 */
/** ctv_stats' matchedby is composite `<Category>_<Platform>` — extract just the category code before bucketing (mirrors scripts/ttd-snapshot.js's copy of this same function). */
function ttdExtractCategory(matchedby) {
  const i = matchedby.indexOf('_');
  return i === -1 ? matchedby : matchedby.slice(0, i);
}

async function getTtdMatchbyDailyTableSvc({ dateFrom, dateTo, region = 'all', platform }) {
  const msPerDay   = 86400000;
  const fromMs     = new Date(dateFrom).getTime();
  const toMs       = new Date(dateTo).getTime();
  const spanDays   = Math.round((toMs - fromMs) / msPerDay) + 1;
  const clampedFrom = spanDays > MATCHBY_DAILY_TABLE_MAX_DAYS
    ? new Date(toMs - (MATCHBY_DAILY_TABLE_MAX_DAYS - 1) * msPerDay).toISOString().slice(0, 10)
    : dateFrom;

  const [precomputed, urlMap] = await Promise.all([
    ttdRedisRepo.loadMatchbyByDay(clampedFrom, dateTo),
    getAllPlatformUrlMappings(),
  ]);

  const knownPlatforms = [...new Set(urlMap.values())].sort();

  let targetPlatform = null;
  if (platform && platform.toLowerCase() !== 'all') {
    targetPlatform = knownPlatforms.find(p => p.toLowerCase() === platform.toLowerCase()) ?? platform;
  }

  const wantedDates  = enumerateDates(clampedFrom, dateTo);
  const bucketFor    = date => precomputed.get(date)?.[region];
  const missingDates = wantedDates.filter(d => !bucketFor(d));

  let fallbackByDay = new Map();
  if (missingDates.length) {
    ({ byDay: fallbackByDay } = await ttdRedisRepo.loadRowsByDay(clampedFrom, dateTo, region));
  }

  const days = wantedDates
    .filter(d => bucketFor(d) || fallbackByDay.has(d))
    .sort((a, b) => b.localeCompare(a))
    .map(date => {
      const bucket = bucketFor(date)
        ?? buildBreakdown(fallbackByDay.get(date) ?? [], { order: TTD_MATCHBY_ORDER, labels: TTD_MATCHBY_LABELS, keyField: 'url', urlMap, extractCategory: ttdExtractCategory });

      if (targetPlatform) {
        const platEntry = bucket.platforms.find(p => p.platform === targetPlatform) ?? ZERO_MATCHBY_SUMMARY;
        return {
          date, total: platEntry.total, matched: platEntry.matched, unmatched: platEntry.unmatched,
          matchedPct: platEntry.matchedPct, unmatchedPct: platEntry.unmatchedPct,
          categories: expandCategories(platEntry, TTD_MATCHBY_ORDER, TTD_MATCHBY_LABELS),
        };
      }
      return {
        date, total: bucket.total, matched: bucket.matched, unmatched: bucket.unmatched,
        matchedPct: bucket.matchedPct, unmatchedPct: bucket.unmatchedPct,
        categories: bucket.categories, platforms: bucket.platforms,
      };
    });

  return {
    days,
    categories: TTD_MATCHBY_ORDER.map(code => ({ code, label: TTD_MATCHBY_LABELS[code] ?? code })),
    platforms: knownPlatforms,
  };
}

/** TTD counterpart of getPubmaticContentQualityDailyTableSvc — content_id excluded (see TTD_QUALITY_METRICS). */
async function getTtdContentQualityDailyTableSvc({ dateFrom, dateTo, region = 'all', platform }) {
  const db = resolveDb('TTD');
  const msPerDay = 86400000;
  const fromMs   = new Date(dateFrom).getTime();
  const toMs     = new Date(dateTo).getTime();
  const spanDays = Math.round((toMs - fromMs) / msPerDay) + 1;
  const clampedFrom = spanDays > CONTENT_QUALITY_MAX_DAYS
    ? new Date(toMs - (CONTENT_QUALITY_MAX_DAYS - 1) * msPerDay).toISOString().slice(0, 10)
    : dateFrom;

  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatforms = [...new Set(urlMap.values())].sort();

  let urls = null;
  if (platform && platform.toLowerCase() !== 'all') {
    const target = platform.toLowerCase();
    urls = [...urlMap.entries()].filter(([, p]) => p.toLowerCase() === target).map(([u]) => u);
  }

  const { rows, sql } = await ctvStatsRepo.getTtdContentQualityDailyRows({ dateFrom: clampedFrom, dateTo, region, urls, db });
  const metrics = ctvStatsRepo.TTD_QUALITY_METRICS;
  const pctOf = (n, total) => total > 0 ? +((n / total) * 100).toFixed(1) : 0;

  function summarize(rowSet) {
    let total = 0;
    const present = {};
    for (const m of metrics) present[m.code] = 0;
    for (const r of rowSet) {
      total += Number(r.total_sum) || 0;
      for (const m of metrics) present[m.code] += Number(r[m.field]) || 0;
    }
    return { total, categories: metrics.map(m => ({ code: m.code, label: m.label, hits: present[m.code], pct: pctOf(present[m.code], total) })) };
  }

  const byDay = new Map();
  for (const r of rows) { if (!byDay.has(r.date)) byDay.set(r.date, []); byDay.get(r.date).push(r); }

  const days = [...byDay.entries()]
    .sort(([a], [b]) => b.localeCompare(a))
    .map(([date, dayRows]) => {
      const point = { date, ...summarize(dayRows) };
      if (!urls) {
        const platMap = new Map();
        for (const r of dayRows) {
          const plat = urlMap.get(r.url) || 'Other';
          if (!platMap.has(plat)) platMap.set(plat, []);
          platMap.get(plat).push(r);
        }
        point.platforms = [...platMap.entries()]
          .map(([plat, platRows]) => ({ platform: plat, ...summarize(platRows) }))
          .sort((a, b) => b.total - a.total);
      }
      return point;
    });

  return { days, metrics: metrics.map(m => ({ code: m.code, label: m.label })), platforms: knownPlatforms, query: sql };
}

async function getTtdSummarySvc({ dateFrom, dateTo, region = 'all' }) {
  const db = resolveDb('TTD');
  const { prevFrom, prevTo } = prevPeriodDates(dateFrom, dateTo);

  const [curAgg, prevAgg] = await Promise.all([
    ctvStatsRepo.getTtdSummaryAgg({ dateFrom, dateTo, region, db }),
    ctvStatsRepo.getTtdSummaryAgg({ dateFrom: prevFrom, dateTo: prevTo, region, db }),
  ]);

  function shape(agg) {
    const totalHits      = Number(agg.total_hits || 0);
    const servedRequests = Number(agg.served_hits || 0);
    const failures        = totalHits - servedRequests;
    const successRate    = totalHits > 0 ? (servedRequests / totalHits) * 100 : 0;
    const failureRate    = 100 - successRate;
    return {
      totalHits, failures, servedRequests, successRate, failureRate,
      totalRows:  Number(agg.distinct_cids || 0),
      servedRows: Number(agg.served_distinct_cids || 0),
    };
  }

  const pct = (cur, prv) => prv > 0 ? +((( cur - prv) / prv) * 100).toFixed(1) : null;

  const cur  = shape(curAgg);
  const prev = shape(prevAgg);

  const delta = {
    totalHits:      pct(cur.totalHits,      prev.totalHits),
    servedRequests: pct(cur.servedRequests, prev.servedRequests),
    successRate:    +(cur.successRate - prev.successRate).toFixed(1),
    failureRate:    +(cur.failureRate - prev.failureRate).toFixed(1),
  };

  return {
    totalHits:      cur.totalHits,
    totalRows:      cur.totalRows,
    failures:       cur.failures,
    servedRequests: cur.servedRequests,
    servedRows:     cur.servedRows,
    successRate:    cur.successRate,
    failureRate:    cur.failureRate,
    prev: {
      totalHits:      prev.totalHits,
      totalRows:      prev.totalRows,
      failures:       prev.failures,
      servedRequests: prev.servedRequests,
      servedRows:     prev.servedRows,
      successRate:    prev.successRate,
      failureRate:    prev.failureRate,
    },
    delta,
    dateFrom,
    dateTo,
  };
}

/**
 * Highest-volume unmatched appid+content_id pairs for the Top Unmatched worklist.
 * Aggregates over the whole [dateFrom, dateTo] range (follows the Period filter,
 * same as every other Explore card) rather than a single day.
 */
async function getPubmaticTopUnmatchedSvc({ dateFrom, dateTo, region = 'all', includeNoContentId = false, platformScope = 'all', platforms = [], selectedUnknownAppids = [], search = '', hideGarbage = false, limit = 50, offset = 0, contentIdType = 'all' }) {
  const db     = resolveDb('Pubmatic');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownAppids = [...urlMap.keys()];

  // A specific platform multi-select subsumes the All/Known/Unknown scope —
  // both resolve to the same appid IN/NOT-IN mechanism, just scoped differently.
  // Specific unknown-appid picks (only meaningful in "unknown" scope) reuse the
  // exact same IN-list mechanism too — they're already raw appids, no lookup needed.
  let knownAppids = null;
  let excludeAppids = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownAppids = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([appid]) => appid);
  } else if (platformScope === 'known') {
    knownAppids = allKnownAppids;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownAppids = selectedUnknownAppids;
    else excludeAppids = allKnownAppids;
  }

  const [rows, unknownAppidRows] = await Promise.all([
    pubmaticRepo.getPubmaticTopUnmatched({
      dateFrom, dateTo, region, includeNoContentId, knownAppids, excludeAppids, search, hideGarbage, knownPlatformNames, limit, offset, contentIdType, db,
    }),
    // Only computed in "unknown" scope — it feeds that mode's dropdown options
    // and would be wasted work otherwise.
    platformScope === 'unknown'
      ? pubmaticRepo.getPubmaticUnknownAppids({ dateFrom, dateTo, region, includeNoContentId, knownAppids: allKnownAppids, search, hideGarbage, knownPlatformNames, contentIdType, db })
      : Promise.resolve([]),
  ]);

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({
      appid:        r.appid,
      platform:     urlMap.get(r.appid) || 'Unknown',
      known:        urlMap.has(r.appid),
      contentId:    r.content_id,
      contentTitle: r.title,
      total:        Number(r.total),
    })),
    hasMore,
    platforms: [...knownPlatformNames].sort(),
    unknownAppidOptions: unknownAppidRows.map(r => ({ appid: r.appid, total: Number(r.total) })),
  };
}

/**
 * Full detail for one Top Unmatched row — a curated set of content descriptor
 * fields plus a date x region volume breakdown. A generic {label,value}[] list
 * (rather than a typed object) so the same FE detail-drawer template works for
 * both Pubmatic and TTD despite their different underlying columns.
 */
async function getPubmaticUnmatchedDetailSvc({ dateFrom, dateTo, region = 'all', appid, contentId, contentIdType = 'all' }) {
  const db = resolveDb('Pubmatic');
  const [meta, dayRegionRows] = await Promise.all([
    pubmaticRepo.getPubmaticUnmatchedMeta({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }),
    pubmaticRepo.getPubmaticUnmatchedByDayRegion({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }),
  ]);

  const fields = [];
  const push = (label, value) => { if (value !== null && value !== undefined && value !== '') fields.push({ label, value: String(value) }); };
  // Title/Series are always shown (as the primary identity of the content) even
  // when blank, so a missing value reads as "we have no title for this", not "hidden".
  const pushAlways = (label, value) => fields.push({ label, value: (value === null || value === undefined || value === '') ? '-' : String(value) });
  if (meta) {
    pushAlways('Title', meta.itemTitle);
    push('Genre', meta.genre);
    push('Category', meta.category);
    pushAlways('Series', meta.seriesName);
    push('Season', meta.seasonNum);
    push('Episode', meta.episodeNum);
    push('Network', meta.networkName);
    push('Channel', meta.channelName);
    push('Producer', meta.producerName);
    push('Language', meta.contentLanguage);
    push('Content rating', meta.contentRating);
    push('User rating', meta.userRating);
    push('Livestream', Number(meta.isLivestream) ? 'Yes' : null);
    push('Page URL', meta.pageUrl);
    push('Store URL', meta.storeUrl);
  } else {
    pushAlways('Title', null);
    pushAlways('Series', null);
  }

  const byDayMap = new Map();
  const byRegionMap = new Map();
  for (const r of dayRegionRows) {
    const t = Number(r.total);
    byDayMap.set(r.date, (byDayMap.get(r.date) || 0) + t);
    byRegionMap.set(r.region || 'Unknown', (byRegionMap.get(r.region || 'Unknown') || 0) + t);
  }

  return {
    fields,
    byDay:    [...byDayMap.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([date, total]) => ({ date, total })),
    byRegion: [...byRegionMap.entries()].sort(([, a], [, b]) => b - a).map(([region, total]) => ({ region, total })),
  };
}

/**
 * TTD counterpart of getPubmaticTopUnmatchedSvc — same All/Known/Unknown scope,
 * platform multi-select, search, and garbage-filter shape, mapped onto ctv_stats'
 * url/contentid/title columns. No contentIdType — iris is always excluded.
 */
async function getTtdTopUnmatchedSvc({ dateFrom, dateTo, region = 'all', includeNoContentId = false, platformScope = 'all', platforms = [], selectedUnknownAppids = [], search = '', hideGarbage = false, limit = 50, offset = 0 }) {
  const db     = resolveDb('TTD');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownUrls = [...urlMap.keys()];

  let knownUrls   = null;
  let excludeUrls = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownUrls = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([url]) => url);
  } else if (platformScope === 'known') {
    knownUrls = allKnownUrls;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownUrls = selectedUnknownAppids;
    else excludeUrls = allKnownUrls;
  }

  const [rows, unknownAppidRows] = await Promise.all([
    ctvStatsRepo.getTtdTopUnmatched({
      dateFrom, dateTo, region, includeNoContentId, knownUrls, excludeUrls, search, hideGarbage, knownPlatformNames, limit, offset, db,
    }),
    platformScope === 'unknown'
      ? ctvStatsRepo.getTtdUnknownAppids({ dateFrom, dateTo, region, includeNoContentId, knownUrls: allKnownUrls, search, hideGarbage, knownPlatformNames, db })
      : Promise.resolve([]),
  ]);

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({
      appid:        r.url,
      platform:     urlMap.get(r.url) || 'Unknown',
      known:        urlMap.has(r.url),
      contentId:    r.contentid,
      contentTitle: r.content_title,
      total:        Number(r.total),
    })),
    hasMore,
    platforms: [...knownPlatformNames].sort(),
    unknownAppidOptions: unknownAppidRows.map(r => ({ appid: r.url, total: Number(r.total) })),
  };
}

/** TTD counterpart of getPubmaticUnmatchedDetailSvc — same {fields,byDay,byRegion} shape. */
async function getTtdUnmatchedDetailSvc({ dateFrom, dateTo, region = 'all', url, contentId }) {
  const db = resolveDb('TTD');
  const [meta, dayRegionRows] = await Promise.all([
    ctvStatsRepo.getTtdUnmatchedMeta({ dateFrom, dateTo, region, url, contentId, db }),
    ctvStatsRepo.getTtdUnmatchedByDayRegion({ dateFrom, dateTo, region, url, contentId, db }),
  ]);

  const fields = [];
  const push = (label, value) => { if (value !== null && value !== undefined && value !== '') fields.push({ label, value: String(value) }); };
  // Title/Series are always shown (as the primary identity of the content) even
  // when blank, so a missing value reads as "we have no title for this", not "hidden".
  const pushAlways = (label, value) => fields.push({ label, value: (value === null || value === undefined || value === '') ? '-' : String(value) });
  if (meta) {
    pushAlways('Title', meta.contentTitle);
    pushAlways('Series', meta.seriesName);
    push('Season', meta.seasonNum);
    push('Episode', meta.episodeNum);
    push('Channel', meta.channelName);
    push('Segment', meta.segmentName);
    push('Brand safe', meta.brandSafe !== null && meta.brandSafe !== undefined ? (Number(meta.brandSafe) ? 'Yes' : 'No') : null);
  } else {
    pushAlways('Title', null);
    pushAlways('Series', null);
  }

  const byDayMap = new Map();
  const byRegionMap = new Map();
  for (const r of dayRegionRows) {
    const t = Number(r.total);
    byDayMap.set(r.date, (byDayMap.get(r.date) || 0) + t);
    byRegionMap.set(r.region || 'Unknown', (byRegionMap.get(r.region || 'Unknown') || 0) + t);
  }

  return {
    fields,
    byDay:    [...byDayMap.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([date, total]) => ({ date, total })),
    byRegion: [...byRegionMap.entries()].sort(([, a], [, b]) => b - a).map(([region, total]) => ({ region, total })),
  };
}

/**
 * Ranked distinct field-value buckets (title/genre) for Top Unmatched's
 * "Group by" selector — same platform scope resolution as
 * getPubmaticTopUnmatchedSvc, just aggregated by a different dimension than
 * appid+content_id. Small, unpaginated-feeling result set in practice (no more
 * distinct titles/genres than there are pieces of content), but still
 * paginated defensively like every other worklist here.
 */
async function getPubmaticUnmatchedGroupedSvc({ dateFrom, dateTo, region = 'all', field, includeNoContentId = false, platformScope = 'all', platforms = [], selectedUnknownAppids = [], search = '', hideGarbage = false, limit = 50, offset = 0, contentIdType = 'all' }) {
  const db     = resolveDb('Pubmatic');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownAppids = [...urlMap.keys()];

  let knownAppids = null;
  let excludeAppids = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownAppids = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([appid]) => appid);
  } else if (platformScope === 'known') {
    knownAppids = allKnownAppids;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownAppids = selectedUnknownAppids;
    else excludeAppids = allKnownAppids;
  }

  const [rows, unknownAppidRows] = await Promise.all([
    pubmaticRepo.getPubmaticUnmatchedGroupedByField({
      dateFrom, dateTo, region, field, includeNoContentId, knownAppids, excludeAppids, search, hideGarbage, knownPlatformNames, contentIdType, limit, offset, db,
    }),
    platformScope === 'unknown'
      ? pubmaticRepo.getPubmaticUnknownAppids({ dateFrom, dateTo, region, includeNoContentId, knownAppids: allKnownAppids, search, hideGarbage, knownPlatformNames, contentIdType, db })
      : Promise.resolve([]),
  ]);

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({ value: r.val, total: Number(r.total) })),
    hasMore,
    platforms: [...knownPlatformNames].sort(),
    unknownAppidOptions: unknownAppidRows.map(r => ({ appid: r.appid, total: Number(r.total) })),
  };
}

/**
 * Drill-down behind ONE grouped title/genre bucket — same row shape as
 * getPubmaticTopUnmatchedSvc's `rows`, so the FE reuses that exact rendering
 * and row-click detail-drawer wiring for the nested list.
 */
async function getPubmaticUnmatchedGroupedItemsSvc({ dateFrom, dateTo, region = 'all', field, value, includeNoContentId = false, platformScope = 'all', platforms = [], selectedUnknownAppids = [], search = '', hideGarbage = false, contentIdType = 'all', limit = 50, offset = 0 }) {
  const db     = resolveDb('Pubmatic');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownAppids = [...urlMap.keys()];

  let knownAppids = null;
  let excludeAppids = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownAppids = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([appid]) => appid);
  } else if (platformScope === 'known') {
    knownAppids = allKnownAppids;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownAppids = selectedUnknownAppids;
    else excludeAppids = allKnownAppids;
  }

  const rows = await pubmaticRepo.getPubmaticUnmatchedGroupedItems({
    dateFrom, dateTo, region, field, value, includeNoContentId, knownAppids, excludeAppids, search, hideGarbage, knownPlatformNames, contentIdType, limit, offset, db,
  });

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({
      appid:        r.appid,
      platform:     urlMap.get(r.appid) || 'Unknown',
      known:        urlMap.has(r.appid),
      contentId:    r.content_id,
      contentTitle: r.title,
      total:        Number(r.total),
    })),
    hasMore,
  };
}

/** TTD counterpart of getPubmaticUnmatchedGroupedSvc — field is 'title' | 'channel'. */
async function getTtdUnmatchedGroupedSvc({ dateFrom, dateTo, region = 'all', field, includeNoContentId = false, platformScope = 'all', platforms = [], selectedUnknownAppids = [], search = '', hideGarbage = false, limit = 50, offset = 0 }) {
  const db     = resolveDb('TTD');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownUrls = [...urlMap.keys()];

  let knownUrls   = null;
  let excludeUrls = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownUrls = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([url]) => url);
  } else if (platformScope === 'known') {
    knownUrls = allKnownUrls;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownUrls = selectedUnknownAppids;
    else excludeUrls = allKnownUrls;
  }

  const [rows, unknownAppidRows] = await Promise.all([
    ctvStatsRepo.getTtdUnmatchedGroupedByField({
      dateFrom, dateTo, region, field, includeNoContentId, knownUrls, excludeUrls, search, hideGarbage, knownPlatformNames, limit, offset, db,
    }),
    platformScope === 'unknown'
      ? ctvStatsRepo.getTtdUnknownAppids({ dateFrom, dateTo, region, includeNoContentId, knownUrls: allKnownUrls, search, hideGarbage, knownPlatformNames, db })
      : Promise.resolve([]),
  ]);

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({ value: r.val, total: Number(r.total) })),
    hasMore,
    platforms: [...knownPlatformNames].sort(),
    unknownAppidOptions: unknownAppidRows.map(r => ({ appid: r.url, total: Number(r.total) })),
  };
}

/** TTD counterpart of getPubmaticUnmatchedGroupedItemsSvc. */
async function getTtdUnmatchedGroupedItemsSvc({ dateFrom, dateTo, region = 'all', field, value, includeNoContentId = false, platformScope = 'all', platforms = [], selectedUnknownAppids = [], search = '', hideGarbage = false, limit = 50, offset = 0 }) {
  const db     = resolveDb('TTD');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownUrls = [...urlMap.keys()];

  let knownUrls   = null;
  let excludeUrls = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownUrls = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([url]) => url);
  } else if (platformScope === 'known') {
    knownUrls = allKnownUrls;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownUrls = selectedUnknownAppids;
    else excludeUrls = allKnownUrls;
  }

  const rows = await ctvStatsRepo.getTtdUnmatchedGroupedItems({
    dateFrom, dateTo, region, field, value, includeNoContentId, knownUrls, excludeUrls, search, hideGarbage, knownPlatformNames, limit, offset, db,
  });

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({
      appid:        r.url,
      platform:     urlMap.get(r.url) || 'Unknown',
      known:        urlMap.has(r.url),
      contentId:    r.contentid,
      contentTitle: r.content_title,
      total:        Number(r.total),
    })),
    hasMore,
  };
}

/**
 * Ranked (platform, category) pairs for the Top Matched card — platform-wise
 * what's matching via which category (e.g. Roku -> PB_G). Unlike Top
 * Unmatched's per-content-item list, the (platform, category) space is small
 * (known platforms + Unknown) x (MATCHBY_TYPES), so this returns the full
 * ranked list with no pagination — aggregation happens in JS the same way
 * getPubmaticEnrichmentBreakdownSvc already resolves appid -> platform.
 */
async function getPubmaticMatchedByPlatformSvc({ dateFrom, dateTo, region = 'all', platformScope = 'all', platforms = [], selectedUnknownAppids = [], categories = [], contentIdType = 'all' }) {
  const db     = resolveDb('Pubmatic');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownAppids = [...urlMap.keys()];

  let knownAppids = null;
  let excludeAppids = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownAppids = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([appid]) => appid);
  } else if (platformScope === 'known') {
    knownAppids = allKnownAppids;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownAppids = selectedUnknownAppids;
    else excludeAppids = allKnownAppids;
  }

  const [rows, unknownAppidRows] = await Promise.all([
    pubmaticRepo.getPubmaticMatchedByPlatform({ dateFrom, dateTo, region, knownAppids, excludeAppids, categories, contentIdType, db }),
    platformScope === 'unknown'
      ? pubmaticRepo.getPubmaticMatchedUnknownAppids({ dateFrom, dateTo, region, knownAppids: allKnownAppids, categories, contentIdType, db })
      : Promise.resolve([]),
  ]);

  const map = new Map();
  for (const r of rows) {
    const platform = urlMap.get(r.appid) || 'Unknown';
    const known    = urlMap.has(r.appid);
    const key = `${platform}|${r.matchedby}`;
    if (!map.has(key)) map.set(key, { platform, known, category: r.matchedby, total: 0 });
    map.get(key).total += Number(r.total);
  }
  const pairs = [...map.values()].sort((a, b) => b.total - a.total);

  return {
    pairs: pairs.map(p => ({
      platform: p.platform, known: p.known,
      category: p.category, categoryLabel: MATCHBY_LABELS[p.category] ?? p.category,
      total: p.total,
    })),
    platforms: [...knownPlatformNames].sort(),
    unknownAppidOptions: unknownAppidRows.map(r => ({ appid: r.appid, total: Number(r.total) })),
    categories: MATCHBY_ORDER.map(code => ({ code, label: MATCHBY_LABELS[code] })),
  };
}

/**
 * Drill-down behind ONE Top Matched (platform, category) row — ranked
 * appid+content_id pairs, mirrors getPubmaticTopUnmatchedSvc's list shape.
 * `platform` is either a known platform name, or the literal 'Unknown'
 * bucket (resolved to excludeAppids over all known appids).
 */
async function getPubmaticMatchedContentRowsSvc({ dateFrom, dateTo, region = 'all', platform, category, search = '', contentIdType = 'all', limit = 50, offset = 0 }) {
  const db     = resolveDb('Pubmatic');
  const urlMap = await getAllPlatformUrlMappings();
  const allKnownAppids = [...urlMap.keys()];

  let knownAppids = null;
  let excludeAppids = null;
  if (platform === 'Unknown') {
    excludeAppids = allKnownAppids;
  } else {
    knownAppids = [...urlMap.entries()].filter(([, p]) => p === platform).map(([appid]) => appid);
  }

  const rows = await pubmaticRepo.getPubmaticMatchedContentRows({
    dateFrom, dateTo, region, category, knownAppids, excludeAppids, search, contentIdType, limit, offset, db,
  });

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({
      appid:        r.appid,
      platform:     urlMap.get(r.appid) || 'Unknown',
      known:        urlMap.has(r.appid),
      contentId:    r.content_id,
      contentTitle: r.title,
      total:        Number(r.total),
    })),
    hasMore,
  };
}

/**
 * Full detail for one Top Matched row — same {fields,byDay,byRegion} shape as
 * getPubmaticUnmatchedDetailSvc (SERVED instead of FAILED), plus a leading
 * "Matched via" field naming the specific category that matched — the "why".
 */
async function getPubmaticMatchedDetailSvc({ dateFrom, dateTo, region = 'all', appid, contentId, contentIdType = 'all' }) {
  const db = resolveDb('Pubmatic');
  const [meta, dayRegionRows] = await Promise.all([
    pubmaticRepo.getPubmaticMatchedMeta({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }),
    pubmaticRepo.getPubmaticMatchedByDayRegion({ dateFrom, dateTo, region, appid, contentId, contentIdType, db }),
  ]);

  const fields = [];
  const push = (label, value) => { if (value !== null && value !== undefined && value !== '') fields.push({ label, value: String(value) }); };
  const pushAlways = (label, value) => fields.push({ label, value: (value === null || value === undefined || value === '') ? '-' : String(value) });
  if (meta) {
    push('Matched via', meta.matchedByCode ? (MATCHBY_LABELS[meta.matchedByCode] ?? meta.matchedByCode) : null);
    pushAlways('Title', meta.itemTitle);
    push('Genre', meta.genre);
    push('Category', meta.category);
    pushAlways('Series', meta.seriesName);
    push('Season', meta.seasonNum);
    push('Episode', meta.episodeNum);
    push('Network', meta.networkName);
    push('Channel', meta.channelName);
    push('Producer', meta.producerName);
    push('Language', meta.contentLanguage);
    push('Content rating', meta.contentRating);
    push('User rating', meta.userRating);
    push('Livestream', Number(meta.isLivestream) ? 'Yes' : null);
    push('Page URL', meta.pageUrl);
    push('Store URL', meta.storeUrl);
  } else {
    pushAlways('Title', null);
    pushAlways('Series', null);
  }

  const byDayMap = new Map();
  const byRegionMap = new Map();
  for (const r of dayRegionRows) {
    const t = Number(r.total);
    byDayMap.set(r.date, (byDayMap.get(r.date) || 0) + t);
    byRegionMap.set(r.region || 'Unknown', (byRegionMap.get(r.region || 'Unknown') || 0) + t);
  }

  return {
    fields,
    byDay:    [...byDayMap.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([date, total]) => ({ date, total })),
    byRegion: [...byRegionMap.entries()].sort(([, a], [, b]) => b - a).map(([region, total]) => ({ region, total })),
  };
}

/**
 * TTD counterpart of getPubmaticMatchedByPlatformSvc — matchedby is composite
 * `<Category>_<Platform>`; platform is resolved via urlMap uniformly (not the
 * embedded suffix), consistent with the Daily Matchby table's established
 * choice, so the same appid/url can be tagged "Unknown" even if its matchedby
 * suffix names a platform.
 */
async function getTtdMatchedByPlatformSvc({ dateFrom, dateTo, region = 'all', platformScope = 'all', platforms = [], selectedUnknownAppids = [], categories = [] }) {
  const db     = resolveDb('TTD');
  const urlMap = await getAllPlatformUrlMappings();
  const knownPlatformNames = [...new Set(urlMap.values())];
  const allKnownUrls = [...urlMap.keys()];

  let knownUrls = null;
  let excludeUrls = null;
  if (platforms.length) {
    const wanted = new Set(platforms);
    knownUrls = [...urlMap.entries()].filter(([, p]) => wanted.has(p)).map(([url]) => url);
  } else if (platformScope === 'known') {
    knownUrls = allKnownUrls;
  } else if (platformScope === 'unknown') {
    if (selectedUnknownAppids.length) knownUrls = selectedUnknownAppids;
    else excludeUrls = allKnownUrls;
  }

  const [rows, unknownUrlRows] = await Promise.all([
    ctvStatsRepo.getTtdMatchedByPlatform({ dateFrom, dateTo, region, knownUrls, excludeUrls, categories, db }),
    platformScope === 'unknown'
      ? ctvStatsRepo.getTtdMatchedUnknownUrls({ dateFrom, dateTo, region, knownUrls: allKnownUrls, categories, db })
      : Promise.resolve([]),
  ]);

  const map = new Map();
  for (const r of rows) {
    const cat = r.matchedby.split('_')[0];
    const platform = urlMap.get(r.url) || 'Unknown';
    const known    = urlMap.has(r.url);
    const key = `${platform}|${cat}`;
    if (!map.has(key)) map.set(key, { platform, known, category: cat, total: 0 });
    map.get(key).total += Number(r.total);
  }
  const pairs = [...map.values()].sort((a, b) => b.total - a.total);

  return {
    pairs: pairs.map(p => ({
      platform: p.platform, known: p.known,
      category: p.category, categoryLabel: TTD_MATCHBY_LABELS[p.category] ?? p.category,
      total: p.total,
    })),
    platforms: [...knownPlatformNames].sort(),
    unknownAppidOptions: unknownUrlRows.map(r => ({ appid: r.url, total: Number(r.total) })),
    categories: TTD_MATCHBY_ORDER.map(code => ({ code, label: TTD_MATCHBY_LABELS[code] ?? code })),
  };
}

/** TTD counterpart of getPubmaticMatchedContentRowsSvc. */
async function getTtdMatchedContentRowsSvc({ dateFrom, dateTo, region = 'all', platform, category, search = '', limit = 50, offset = 0 }) {
  const db     = resolveDb('TTD');
  const urlMap = await getAllPlatformUrlMappings();
  const allKnownUrls = [...urlMap.keys()];

  let knownUrls = null;
  let excludeUrls = null;
  if (platform === 'Unknown') {
    excludeUrls = allKnownUrls;
  } else {
    knownUrls = [...urlMap.entries()].filter(([, p]) => p === platform).map(([url]) => url);
  }

  const rows = await ctvStatsRepo.getTtdMatchedContentRows({
    dateFrom, dateTo, region, category, knownUrls, excludeUrls, search, limit, offset, db,
  });

  const hasMore = rows.length > limit;
  const page    = hasMore ? rows.slice(0, limit) : rows;

  return {
    rows: page.map(r => ({
      appid:        r.url,
      platform:     urlMap.get(r.url) || 'Unknown',
      known:        urlMap.has(r.url),
      contentId:    r.contentid,
      contentTitle: r.content_title,
      total:        Number(r.total),
    })),
    hasMore,
  };
}

/** TTD counterpart of getPubmaticMatchedDetailSvc — same {fields,byDay,byRegion} shape. */
async function getTtdMatchedDetailSvc({ dateFrom, dateTo, region = 'all', url, contentId }) {
  const db = resolveDb('TTD');
  const [meta, dayRegionRows] = await Promise.all([
    ctvStatsRepo.getTtdMatchedMeta({ dateFrom, dateTo, region, url, contentId, db }),
    ctvStatsRepo.getTtdMatchedByDayRegion({ dateFrom, dateTo, region, url, contentId, db }),
  ]);

  const fields = [];
  const push = (label, value) => { if (value !== null && value !== undefined && value !== '') fields.push({ label, value: String(value) }); };
  const pushAlways = (label, value) => fields.push({ label, value: (value === null || value === undefined || value === '') ? '-' : String(value) });
  if (meta) {
    const cat = meta.matchedByCode ? meta.matchedByCode.split('_')[0] : null;
    push('Matched via', cat ? (TTD_MATCHBY_LABELS[cat] ?? cat) : null);
    pushAlways('Title', meta.contentTitle);
    pushAlways('Series', meta.seriesName);
    push('Season', meta.seasonNum);
    push('Episode', meta.episodeNum);
    push('Channel', meta.channelName);
    push('Segment', meta.segmentName);
    push('Brand safe', meta.brandSafe !== null && meta.brandSafe !== undefined ? (Number(meta.brandSafe) ? 'Yes' : 'No') : null);
  } else {
    pushAlways('Title', null);
    pushAlways('Series', null);
  }

  const byDayMap = new Map();
  const byRegionMap = new Map();
  for (const r of dayRegionRows) {
    const t = Number(r.total);
    byDayMap.set(r.date, (byDayMap.get(r.date) || 0) + t);
    byRegionMap.set(r.region || 'Unknown', (byRegionMap.get(r.region || 'Unknown') || 0) + t);
  }

  return {
    fields,
    byDay:    [...byDayMap.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([date, total]) => ({ date, total })),
    byRegion: [...byRegionMap.entries()].sort(([, a], [, b]) => b - a).map(([region, total]) => ({ region, total })),
  };
}

module.exports = { getByPlatform, getPubmaticAppidBreakdownSvc, getPubmaticContentCoverageSvc, getPubmaticContentGapSvc, getPubmaticMatchbyBreakdownSvc, getTtdMatchbyBreakdownSvc, getPubmaticContentIdDistributionSvc, getPubmaticEnrichmentBreakdownSvc, getPubmaticSummarySvc, getPlatformSegmentCountsSvc, getPlatformSegmentDetailSvc, getSegmentRankingsSvc, getSegmentDetailSvc, getByPlatformDetail, getPlatformSummary, getFilterOptions, getTrend, downloadCsv, getContentHits, getPeriodComparison, getPubmaticEnrichmentTrendSvc, getPubmaticMatchbyDailyTableSvc, getPubmaticTopUnmatchedSvc, getPubmaticUnmatchedDetailSvc, getTtdMatchbyDailyTableSvc, getTtdTopUnmatchedSvc, getTtdUnmatchedDetailSvc, getTtdSummarySvc, getPubmaticMatchedByPlatformSvc, getPubmaticMatchedContentRowsSvc, getPubmaticMatchedDetailSvc, getTtdMatchedByPlatformSvc, getTtdMatchedContentRowsSvc, getTtdMatchedDetailSvc, getPubmaticUnmatchedGroupedSvc, getPubmaticUnmatchedGroupedItemsSvc, getTtdUnmatchedGroupedSvc, getTtdUnmatchedGroupedItemsSvc, getPubmaticPlatformBreakdownSvc, getTtdPlatformBreakdownSvc, getPubmaticPlatformDrilldownSvc, getTtdPlatformDrilldownSvc, getPubmaticContentQualityDailyTableSvc, getTtdContentQualityDailyTableSvc, getPubmaticDrilldownHeaderSvc, getTtdDrilldownHeaderSvc };
