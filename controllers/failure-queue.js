const service = require('../services/failure-queue');
const { exploreQuerySvc } = require('../services/exploreQuery');
const {
  parseByPlatformQuery,
  parseDetailQuery,
  parseSummaryQuery,
  parseTrendQuery,
  parsePagination,
  parseDownloadQuery,
} = require('../models/failure-queue');

async function getByPlatform(req, res) {
  try {
    const filters           = parseByPlatformQuery(req.query);
    const { limit, offset } = parsePagination(req.query);
    const result            = await service.getByPlatform({ ...filters, limit, offset });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getByPlatform]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getByPlatformDetail(req, res) {
  try {
    const params            = parseDetailQuery(req.query);
    const { limit, offset } = parsePagination(req.query);
    const result            = await service.getByPlatformDetail({ ...params, limit, offset });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getByPlatformDetail]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getFilterOptions(req, res) {
  try {
    const result = await service.getFilterOptions();
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getFilterOptions]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getTrend(req, res) {
  try {
    const params = parseTrendQuery(req.query);
    const result = await service.getTrend(params);
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getTrend]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function download(req, res) {
  try {
    const params = parseDownloadQuery(req.query);
    if (!params.platform) return res.status(400).json({ error: 'platform is required' });
    const csv      = await service.downloadCsv(params);
    const filename = `${params.platform}-${params.type}-${params.dateFrom}-${params.dateTo}.csv`;
    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.send(csv);
  } catch (err) {
    console.error('[CTRL:download]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getPlatformSummary(req, res) {
  try {
    const params = parseSummaryQuery(req.query);
    if (!params.platform) return res.status(400).json({ error: 'platform is required' });
    const result = await service.getPlatformSummary(params);
    if (!result) return res.status(404).json({ error: 'Platform not found' });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getPlatformSummary]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getPeriodComparison(req, res) {
  try {
    const { dateFrom, dateTo, brandSafe } = req.query;
    const platforms = req.query.platforms;
    const platformList = Array.isArray(platforms) ? platforms.map(p => p.toLowerCase())
      : platforms ? [platforms.toLowerCase()] : [];
    const result = await service.getPeriodComparison({
      dateFrom:  dateFrom  || '',
      dateTo:    dateTo    || '',
      brandSafe: brandSafe || 'all',
      platformList,
    });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getPeriodComparison]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getContentHits(req, res) {
  try {
    const { platform, dateFrom, dateTo, brandSafe, matchedBy, limit, offset } = req.query;
    if (!platform) return res.status(400).json({ error: 'platform is required' });
    const result = await service.getContentHits({
      platform,
      dateFrom:  dateFrom  || '',
      dateTo:    dateTo    || '',
      brandSafe: brandSafe || 'all',
      matchedBy: matchedBy || '',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getContentHits]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getSegmentRankings(req, res) {
  try {
    const { dateFrom, dateTo, brandSafe, region, n } = req.query;
    const result = await service.getSegmentRankingsSvc({
      dateFrom:  dateFrom  || '',
      dateTo:    dateTo    || '',
      brandSafe: brandSafe || 'all',
      region:    region    || 'all',
      n: Math.max(1, parseInt(n, 10) || 10),
    });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getSegmentRankings]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getSegmentDetail(req, res) {
  try {
    const { segment, dateFrom, dateTo, brandSafe, region } = req.query;
    if (!segment) return res.status(400).json({ error: 'segment is required' });
    const result = await service.getSegmentDetailSvc({
      segment,
      dateFrom:  dateFrom  || '',
      dateTo:    dateTo    || '',
      brandSafe: brandSafe || 'all',
      region:    region    || 'all',
    });
    res.json(result);
  } catch (err) {
    console.error('[CTRL:getSegmentDetail]', err.message);
    res.status(500).json({ error: err.message });
  }
}

async function getPlatformSegmentCounts(req, res) {
  try {
    const { dateFrom, dateTo, brandSafe, region } = req.query;
    const result = await service.getPlatformSegmentCountsSvc({ dateFrom: dateFrom || '', dateTo: dateTo || '', brandSafe: brandSafe || 'all', region: region || 'all' });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPlatformSegmentCounts]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPlatformSegmentDetail(req, res) {
  try {
    const { platform, dateFrom, dateTo, brandSafe, region } = req.query;
    if (!platform) return res.status(400).json({ error: 'platform required' });
    const result = await service.getPlatformSegmentDetailSvc({ platform, dateFrom: dateFrom || '', dateTo: dateTo || '', brandSafe: brandSafe || 'all', region: region || 'all' });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPlatformSegmentDetail]', err.message); res.status(500).json({ error: err.message }); }
}


async function getPubmaticSummary(req, res) {
  try {
    const { dateFrom, dateTo, brandSafe, region, contentIdType } = req.query;
    const params = {
      dateFrom: dateFrom || '', 
      dateTo: dateTo || '',
      region: region || 'all',
      brandSafe: brandSafe || 'all', 
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    }
    const result = await service.getPubmaticSummarySvc(params);
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticSummary]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticAppidBreakdown(req, res) {
  try {
    const { dateFrom, dateTo, region } = req.query;
    const result = await service.getPubmaticAppidBreakdownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticAppidBreakdown]', err.message); res.status(500).json({ error: err.message }); }
}

// getPubmaticContentIdBreakdown disabled — cross-server approach abandoned.
// async function getPubmaticContentIdBreakdown(req, res) { ... }

async function getPubmaticContentGap(req, res) {
  try {
    const { dateFrom, dateTo, region } = req.query;
    const result = await service.getPubmaticContentGapSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticContentGap]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticContentCoverage(req, res) {
  try {
    const { dateFrom, dateTo, region } = req.query;
    const result = await service.getPubmaticContentCoverageSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticContentCoverage]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticMatchbyBreakdown(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType } = req.query;
    const result = await service.getPubmaticMatchbyBreakdownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticMatchbyBreakdown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticPlatformBreakdown(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType } = req.query;
    const result = await service.getPubmaticPlatformBreakdownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticPlatformBreakdown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdPlatformBreakdown(req, res) {
  try {
    const { dateFrom, dateTo, region } = req.query;
    const result = await service.getTtdPlatformBreakdownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdPlatformBreakdown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticPlatformDrilldown(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType, platform, metric, matchedbyFilter, qualityFilter, limit, offset } = req.query;
    if (!platform) return res.status(400).json({ error: 'platform is required' });
    // The drilldown page's own filter dropdowns pass matchedbyFilter/qualityFilter
    // explicitly (combinable); older callers (Platform Breakdown, Matchby Daily,
    // Content Quality Daily) still pass a single `metric` — never mix the two.
    const useDual = matchedbyFilter !== undefined || qualityFilter !== undefined;
    const result = await service.getPubmaticPlatformDrilldownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
      platform,
      ...(useDual
        ? { matchedbyFilter: matchedbyFilter || 'all', qualityFilter: qualityFilter || 'all' }
        : { metric: metric || 'total' }),
      limit:  Math.max(1, parseInt(limit,  10) || 100),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticPlatformDrilldown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdPlatformDrilldown(req, res) {
  try {
    const { dateFrom, dateTo, region, platform, metric, matchedbyFilter, qualityFilter, limit, offset } = req.query;
    if (!platform) return res.status(400).json({ error: 'platform is required' });
    const useDual = matchedbyFilter !== undefined || qualityFilter !== undefined;
    const result = await service.getTtdPlatformDrilldownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platform,
      ...(useDual
        ? { matchedbyFilter: matchedbyFilter || 'all', qualityFilter: qualityFilter || 'all' }
        : { metric: metric || 'total' }),
      limit:  Math.max(1, parseInt(limit,  10) || 100),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdPlatformDrilldown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticDrilldownHeader(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType, platform } = req.query;
    if (!platform) return res.status(400).json({ error: 'platform is required' });
    const result = await service.getPubmaticDrilldownHeaderSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
      platform,
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticDrilldownHeader]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdDrilldownHeader(req, res) {
  try {
    const { dateFrom, dateTo, region, platform } = req.query;
    if (!platform) return res.status(400).json({ error: 'platform is required' });
    const result = await service.getTtdDrilldownHeaderSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platform,
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdDrilldownHeader]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdMatchbyBreakdown(req, res) {
  try {
    const { dateFrom, dateTo, region } = req.query;
    const result = await service.getTtdMatchbyBreakdownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdMatchbyBreakdown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticContentIdDistribution(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType } = req.query;
    const result = await service.getPubmaticContentIdDistributionSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticContentIdDistribution]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticEnrichmentBreakdown(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType } = req.query;
    const result = await service.getPubmaticEnrichmentBreakdownSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticEnrichmentBreakdown]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticEnrichmentTrend(req, res) {
  try {
    const { dateFrom, dateTo, region, contentIdType } = req.query;
    const result = await service.getPubmaticEnrichmentTrendSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticEnrichmentTrend]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticMatchbyDailyTable(req, res) {
  try {
    const { dateFrom, dateTo, region, platform, contentIdType } = req.query;
    const result = await service.getPubmaticMatchbyDailyTableSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platform: platform || undefined,
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticMatchbyDailyTable]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticContentQualityDaily(req, res) {
  try {
    const query = req.query;
    const { dateFrom, dateTo, region, platform, contentIdType } = query;
    const params = {
      dateFrom: dateFrom || '', 
      dateTo: dateTo || '', 
      region: region || 'all',
      platform: platform || undefined,
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    };
    
    const result = await service.getPubmaticContentQualityDailyTableSvc(params);
    res.json(result);
  } catch (err) { 
    console.error('[CTRL:getPubmaticContentQualityDaily]', err.message); 
    res.status(500).json({ error: err.message }); }
}

async function getPubmaticTopUnmatched(req, res) {
  try {
    const { dateFrom, dateTo, region, includeNoContentId, platformScope, search, limit, offset, contentIdType, platforms, selectedUnknownAppids, hideGarbage } = req.query;
    const result = await service.getPubmaticTopUnmatchedSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      includeNoContentId: includeNoContentId === 'true',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      search: search || '',
      hideGarbage: hideGarbage === 'true',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticTopUnmatched]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticUnmatchedDetail(req, res) {
  try {
    const { dateFrom, dateTo, region, appid, contentId, contentIdType } = req.query;
    if (!appid || !contentId) return res.status(400).json({ error: 'appid and contentId are required' });
    const result = await service.getPubmaticUnmatchedDetailSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      appid, contentId,
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticUnmatchedDetail]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdMatchbyDailyTable(req, res) {
  try {
    const { dateFrom, dateTo, region, platform } = req.query;
    const params = {
      dateFrom: dateFrom || '', 
      dateTo: dateTo || '', 
      region: region || 'all',
      platform: platform || undefined,
    };
    const result = await service.getTtdMatchbyDailyTableSvc(params);
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdMatchbyDailyTable]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdContentQualityDaily(req, res) {
  try {
    const { dateFrom, dateTo, region, platform } = req.query;
    const result = await service.getTtdContentQualityDailyTableSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platform: platform || undefined,
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdContentQualityDaily]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdTopUnmatched(req, res) {
  try {
    const { dateFrom, dateTo, region, includeNoContentId, platformScope, search, limit, offset, platforms, selectedUnknownAppids, hideGarbage } = req.query;
    const result = await service.getTtdTopUnmatchedSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      includeNoContentId: includeNoContentId === 'true',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      search: search || '',
      hideGarbage: hideGarbage === 'true',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdTopUnmatched]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdUnmatchedDetail(req, res) {
  try {
    const { dateFrom, dateTo, region, appid, contentId } = req.query;
    if (!appid || !contentId) return res.status(400).json({ error: 'appid and contentId are required' });
    const result = await service.getTtdUnmatchedDetailSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      url: appid, contentId,
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdUnmatchedDetail]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticUnmatchedGrouped(req, res) {
  try {
    const { dateFrom, dateTo, region, field, includeNoContentId, platformScope, search, limit, offset, contentIdType, platforms, selectedUnknownAppids, hideGarbage } = req.query;
    if (!['title', 'genre'].includes(field)) return res.status(400).json({ error: "field must be 'title' or 'genre'" });
    const result = await service.getPubmaticUnmatchedGroupedSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      field,
      includeNoContentId: includeNoContentId === 'true',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      search: search || '',
      hideGarbage: hideGarbage === 'true',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticUnmatchedGrouped]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticUnmatchedGroupedItems(req, res) {
  try {
    const { dateFrom, dateTo, region, field, value, includeNoContentId, platformScope, search, limit, offset, contentIdType, platforms, selectedUnknownAppids, hideGarbage } = req.query;
    if (!['title', 'genre'].includes(field)) return res.status(400).json({ error: "field must be 'title' or 'genre'" });
    if (value === undefined) return res.status(400).json({ error: 'value is required' });
    const result = await service.getPubmaticUnmatchedGroupedItemsSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      field, value,
      includeNoContentId: includeNoContentId === 'true',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      search: search || '',
      hideGarbage: hideGarbage === 'true',
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticUnmatchedGroupedItems]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdUnmatchedGrouped(req, res) {
  try {
    const { dateFrom, dateTo, region, field, includeNoContentId, platformScope, search, limit, offset, platforms, selectedUnknownAppids, hideGarbage } = req.query;
    if (!['title', 'channel'].includes(field)) return res.status(400).json({ error: "field must be 'title' or 'channel'" });
    const result = await service.getTtdUnmatchedGroupedSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      field,
      includeNoContentId: includeNoContentId === 'true',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      search: search || '',
      hideGarbage: hideGarbage === 'true',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdUnmatchedGrouped]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdUnmatchedGroupedItems(req, res) {
  try {
    const { dateFrom, dateTo, region, field, value, includeNoContentId, platformScope, search, limit, offset, platforms, selectedUnknownAppids, hideGarbage } = req.query;
    if (!['title', 'channel'].includes(field)) return res.status(400).json({ error: "field must be 'title' or 'channel'" });
    if (value === undefined) return res.status(400).json({ error: 'value is required' });
    const result = await service.getTtdUnmatchedGroupedItemsSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      field, value,
      includeNoContentId: includeNoContentId === 'true',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      search: search || '',
      hideGarbage: hideGarbage === 'true',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdUnmatchedGroupedItems]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticMatchedByPlatform(req, res) {
  try {
    const { dateFrom, dateTo, region, platformScope, platforms, selectedUnknownAppids, categories, contentIdType } = req.query;
    const result = await service.getPubmaticMatchedByPlatformSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      categories: categories ? [].concat(categories) : [],
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticMatchedByPlatform]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticMatchedContentRows(req, res) {
  try {
    const { dateFrom, dateTo, region, platform, category, search, limit, offset, contentIdType } = req.query;
    if (!platform || !category) return res.status(400).json({ error: 'platform and category are required' });
    const result = await service.getPubmaticMatchedContentRowsSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platform, category, search: search || '',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticMatchedContentRows]', err.message); res.status(500).json({ error: err.message }); }
}

async function getPubmaticMatchedDetail(req, res) {
  try {
    const { dateFrom, dateTo, region, appid, contentId, contentIdType } = req.query;
    if (!appid || !contentId) return res.status(400).json({ error: 'appid and contentId are required' });
    const result = await service.getPubmaticMatchedDetailSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      appid, contentId,
      contentIdType: ['iris', 'nonIris'].includes(contentIdType) ? contentIdType : 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getPubmaticMatchedDetail]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdMatchedByPlatform(req, res) {
  try {
    const { dateFrom, dateTo, region, platformScope, platforms, selectedUnknownAppids, categories } = req.query;
    const result = await service.getTtdMatchedByPlatformSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platformScope: ['known', 'unknown'].includes(platformScope) ? platformScope : 'all',
      platforms: platforms ? [].concat(platforms) : [],
      selectedUnknownAppids: selectedUnknownAppids ? [].concat(selectedUnknownAppids) : [],
      categories: categories ? [].concat(categories) : [],
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdMatchedByPlatform]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdMatchedContentRows(req, res) {
  try {
    const { dateFrom, dateTo, region, platform, category, search, limit, offset } = req.query;
    if (!platform || !category) return res.status(400).json({ error: 'platform and category are required' });
    const result = await service.getTtdMatchedContentRowsSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      platform, category, search: search || '',
      limit:  Math.max(1, parseInt(limit,  10) || 50),
      offset: Math.max(0, parseInt(offset, 10) || 0),
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdMatchedContentRows]', err.message); res.status(500).json({ error: err.message }); }
}

async function getTtdMatchedDetail(req, res) {
  try {
    const { dateFrom, dateTo, region, appid, contentId } = req.query;
    if (!appid || !contentId) return res.status(400).json({ error: 'appid and contentId are required' });
    const result = await service.getTtdMatchedDetailSvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
      url: appid, contentId,
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdMatchedDetail]', err.message); res.status(500).json({ error: err.message }); }
}

async function exploreQuery(req, res) {
  try {
    const { prompt, dateFrom, dateTo, region, partner } = req.body || {};
    const result = await exploreQuerySvc({
      prompt: prompt || '',
      dateFrom: dateFrom || '', dateTo: dateTo || '',
      region: region || 'all', partner: partner || 'Pubmatic',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:exploreQuery]', err.message); res.status(500).json({ ok: false, stage: 'server', error: err.message }); }
}

async function getTtdSummary(req, res) {
  try {
    const { dateFrom, dateTo, region } = req.query;
    const result = await service.getTtdSummarySvc({
      dateFrom: dateFrom || '', dateTo: dateTo || '', region: region || 'all',
    });
    res.json(result);
  } catch (err) { console.error('[CTRL:getTtdSummary]', err.message); res.status(500).json({ error: err.message }); }
}

module.exports = { getPubmaticAppidBreakdown, getPubmaticContentGap, getPubmaticContentCoverage, getPubmaticMatchbyBreakdown, getTtdMatchbyBreakdown, getPubmaticContentIdDistribution, exploreQuery, getPubmaticEnrichmentBreakdown, getPubmaticSummary, getPubmaticEnrichmentTrend, getPubmaticMatchbyDailyTable, getPubmaticTopUnmatched, getPubmaticUnmatchedDetail, getTtdMatchbyDailyTable, getTtdTopUnmatched, getTtdUnmatchedDetail, getByPlatform, getByPlatformDetail, getPlatformSummary, getFilterOptions, getTrend, download, getContentHits, getPeriodComparison, getSegmentRankings, getSegmentDetail, getPlatformSegmentCounts, getPlatformSegmentDetail, getTtdSummary, getPubmaticMatchedByPlatform, getPubmaticMatchedContentRows, getPubmaticMatchedDetail, getTtdMatchedByPlatform, getTtdMatchedContentRows, getTtdMatchedDetail, getPubmaticUnmatchedGrouped, getPubmaticUnmatchedGroupedItems, getTtdUnmatchedGrouped, getTtdUnmatchedGroupedItems, getPubmaticPlatformBreakdown, getTtdPlatformBreakdown, getPubmaticPlatformDrilldown, getTtdPlatformDrilldown, getPubmaticContentQualityDaily, getTtdContentQualityDaily, getPubmaticDrilldownHeader, getTtdDrilldownHeader };
