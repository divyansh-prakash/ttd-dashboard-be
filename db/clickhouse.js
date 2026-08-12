const axios = require('axios');
const fs    = require('fs');
const path  = require('path');

const LOG_FILE = path.join(__dirname, '..', 'queries.log');

function logQuery(entry) {
  const line = JSON.stringify(entry) + '\n';
  fs.appendFileSync(LOG_FILE, line, 'utf8');
}

/**
 * Execute a ClickHouse SQL query.
 *
 * @param {string} sql       - The query string (without FORMAT clause)
 * @param {string} database  - ClickHouse database name
 * @param {object} [conn]    - Optional connection override { host, user, password }
 *                             Defaults to TTD credentials if omitted.
 */
async function queryClickHouse(sql, database, conn = {}) {
  // conn values come from databases.js (loaded from .env)
  const host     = conn.host     || process.env.CH_TTD_HOST;
  const user     = conn.user     || process.env.CH_TTD_USER;
  const password = conn.password || process.env.CH_TTD_PASS;

  const cleanSql = sql.trim().replace(/\s+/g, ' ');
  const preview  = cleanSql.slice(0, 120);
  console.log(`[CH] query db=${database} | ${preview}...`);
  const t = Date.now();

  logQuery({ ts: new Date().toISOString(), db: database, sql: cleanSql });

  const params = new URLSearchParams({ database, user, password });
  try {
    const response = await axios.post(
      `${host}/?${params.toString()}`,
      sql + ' FORMAT JSONEachRow',
      { headers: { 'Content-Type': 'text/plain' }, responseType: 'text', timeout: 120000 }
    );

    const raw   = typeof response.data === 'string' ? response.data : JSON.stringify(response.data);
    const lines = raw.trim().split('\n').filter(Boolean);
    const ms    = Date.now() - t;
    console.log(`[CH] done rows=${lines.length} (${ms}ms)`);
    logQuery({ ts: new Date().toISOString(), db: database, rows: lines.length, ms });
    return lines.map((line) => JSON.parse(line));
  } catch (err) {
    const ms = Date.now() - t;
    console.error(`[CH] error after ${ms}ms:`, err.message);
    logQuery({ ts: new Date().toISOString(), db: database, error: err.message, ms });
    throw err;
  }
}

/**
 * Execute a hardened, read-only query for the "Ask the data" console.
 * Enforces ClickHouse-side caps per request (the real safety backstop):
 *   readonly=1, plus row / result-row / execution-time limits.
 * Returns { columns, rows } (uses FORMAT JSON so column names come back even for 0 rows).
 *
 * @param {string} sql       - a single validated SELECT (no trailing FORMAT clause)
 * @param {string} database  - ClickHouse database name
 * @param {object} conn      - { host, user, password }
 * @param {object} [caps]    - { maxRows, maxResultRows, maxExecutionTime }
 */
async function queryClickHouseReadonly(sql, database, conn = {}, caps = {}) {
  const host     = conn.host     || process.env.CH_TTD_HOST;
  const user     = conn.user     || process.env.CH_TTD_USER;
  const password = conn.password || process.env.CH_TTD_PASS;

  const {
    maxRows          = 200_000_000,
    maxResultRows    = 1000,
    maxExecutionTime = 20,
  } = caps;

  const cleanSql = sql.trim().replace(/\s+/g, ' ');
  console.log(`[CH:readonly] db=${database} | ${cleanSql.slice(0, 120)}...`);
  const t = Date.now();
  logQuery({ ts: new Date().toISOString(), db: database, readonly: true, sql: cleanSql });

  const params = new URLSearchParams({
    database, user, password,
    readonly:                 '1',
    max_execution_time:       String(maxExecutionTime),
    max_rows_to_read:         String(maxRows),
    max_result_rows:          String(maxResultRows),
    result_overflow_mode:     'break',   // return capped result instead of erroring
    max_result_bytes:         String(50 * 1024 * 1024),
  });

  try {
    const response = await axios.post(
      `${host}/?${params.toString()}`,
      sql + ' FORMAT JSON',
      { headers: { 'Content-Type': 'text/plain' }, responseType: 'text', timeout: (maxExecutionTime + 10) * 1000 },
    );
    const parsed  = typeof response.data === 'string' ? JSON.parse(response.data) : response.data;
    const columns = (parsed.meta || []).map(m => m.name);
    const rows    = parsed.data || [];
    const ms      = Date.now() - t;
    console.log(`[CH:readonly] done rows=${rows.length} (${ms}ms)`);
    logQuery({ ts: new Date().toISOString(), db: database, readonly: true, rows: rows.length, ms });
    return { columns, rows, ms };
  } catch (err) {
    const ms = Date.now() - t;
    // ClickHouse returns the human-readable reason in the response body
    const chMessage = err.response?.data && typeof err.response.data === 'string'
      ? err.response.data.split('\n')[0]
      : err.message;
    console.error(`[CH:readonly] error after ${ms}ms:`, chMessage);
    logQuery({ ts: new Date().toISOString(), db: database, readonly: true, error: chMessage, ms });
    const e = new Error(chMessage);
    e.clickhouse = true;
    throw e;
  }
}

module.exports = { queryClickHouse, queryClickHouseReadonly };
