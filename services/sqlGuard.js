/**
 * services/sqlGuard.js
 *
 * String-level validation for LLM-generated SQL, before it reaches ClickHouse.
 * This is the FIRST line of defence — the load-bearing one is the ClickHouse-side
 * readonly=1 + resource caps in db/clickhouse.js (queryClickHouseReadonly). A
 * regex allowlist can never fully tame ClickHouse's grammar, so both layers run.
 *
 * Rules enforced here:
 *   - exactly one statement (no ';'-chaining)
 *   - must be a SELECT (or a WITH … SELECT)
 *   - no write/DDL keywords anywhere
 *   - only the allowlisted physical tables may be referenced
 *   - no ClickHouse table functions (url/file/remote/s3/mysql/…) or system.* access
 *   - a date filter must be present (guards against full-table scans)
 *   - a LIMIT is required — injected if the model omitted one
 */

const ALLOWED_TABLES = ['ctv_agg_data', 'ctv_stats'];
const DEFAULT_LIMIT  = 1000;

// Statement types we never allow, anywhere in the text.
const FORBIDDEN_KEYWORDS = [
  'insert', 'update', 'delete', 'drop', 'alter', 'create', 'truncate', 'rename',
  'attach', 'detach', 'optimize', 'grant', 'revoke', 'set', 'system', 'kill',
  'exchange', 'move', 'replace', 'into', 'outfile', 'infile',
];

// ClickHouse table functions — data-exfiltration / SSRF vectors.
const FORBIDDEN_FUNCTIONS = [
  'url', 'file', 'remote', 'remotesecure', 's3', 's3cluster', 'mysql',
  'postgresql', 'jdbc', 'odbc', 'hdfs', 'mongodb', 'redis', 'executable',
  'cluster', 'clusterallreplicas', 'merge', 'dictionary',
];

/** Strip string literals and comments so keyword checks don't false-positive on data. */
function scrub(sql) {
  return sql
    .replace(/'(?:[^'\\]|\\.)*'/g, "''")   // single-quoted strings → ''
    .replace(/--[^\n]*/g, ' ')             // line comments
    .replace(/\/\*[\s\S]*?\*\//g, ' ');    // block comments
}

/** @returns {{ ok: true, sql: string } | { ok: false, reason: string }} */
function guardSql(rawSql) {
  if (!rawSql || !rawSql.trim()) return { ok: false, reason: 'The model returned an empty query.' };

  let sql = rawSql.trim().replace(/;+\s*$/, '');   // drop a single trailing semicolon
  const scrubbed = scrub(sql);

  if (scrubbed.includes(';')) {
    return { ok: false, reason: 'Only a single statement is allowed — no multi-statement queries.' };
  }

  const lowered = scrubbed.toLowerCase();

  if (!/^\s*(with|select)\b/.test(lowered)) {
    return { ok: false, reason: 'Only read-only SELECT queries are allowed.' };
  }

  for (const kw of FORBIDDEN_KEYWORDS) {
    if (new RegExp(`\\b${kw}\\b`, 'i').test(scrubbed)) {
      return { ok: false, reason: `Query contains a disallowed keyword: ${kw.toUpperCase()}.` };
    }
  }

  for (const fn of FORBIDDEN_FUNCTIONS) {
    if (new RegExp(`\\b${fn}\\s*\\(`, 'i').test(scrubbed)) {
      return { ok: false, reason: `Query uses a disallowed table function: ${fn}().` };
    }
  }

  // Every table referenced (FROM / JOIN) must be on the allowlist.
  const tableRefs = [...scrubbed.matchAll(/\b(?:from|join)\s+([a-zA-Z_][\w.]*)/gi)].map(m => m[1].toLowerCase());
  for (const ref of tableRefs) {
    const bare = ref.replace(/^\w+\./, '');   // strip db. prefix if any
    if (!ALLOWED_TABLES.includes(bare)) {
      return { ok: false, reason: `Query references a table that isn't allowed: ${ref}. Only ${ALLOWED_TABLES.join(' and ')} can be queried.` };
    }
  }
  if (!tableRefs.length) {
    return { ok: false, reason: 'Query must read from one of the allowed tables.' };
  }

  // Require a date filter to prevent unbounded scans.
  if (!/\bdate\b/i.test(scrubbed)) {
    return { ok: false, reason: 'Query must filter on the date column (no unbounded scans).' };
  }

  // Force a LIMIT if the model omitted one.
  if (!/\blimit\s+\d+/i.test(scrubbed)) {
    sql = `${sql}\nLIMIT ${DEFAULT_LIMIT}`;
  }

  return { ok: true, sql };
}

module.exports = { guardSql, ALLOWED_TABLES, DEFAULT_LIMIT };
