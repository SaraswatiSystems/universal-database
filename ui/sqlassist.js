// SQL console helpers (UI-5): autocomplete context/suggestions, saved queries
// store, and EXPLAIN plan parsing. Pure logic; no DOM writes here.
import { state } from './state.js';

export const SQL_KEYWORDS = [
  'SELECT', 'FROM', 'WHERE', 'AND', 'OR', 'NOT', 'IN', 'IS', 'NULL', 'LIKE', 'BETWEEN', 'AS', 'DISTINCT',
  'ORDER', 'BY', 'GROUP', 'HAVING', 'LIMIT', 'OFFSET', 'ASC', 'DESC', 'JOIN', 'INNER', 'LEFT', 'RIGHT',
  'OUTER', 'CROSS', 'ON', 'UNION', 'ALL', 'EXISTS', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'WITH',
  'INSERT', 'INTO', 'VALUES', 'UPDATE', 'SET', 'DELETE', 'RETURNING', 'CREATE', 'TABLE', 'INDEX',
  'UNIQUE', 'PRIMARY', 'KEY', 'DEFAULT', 'CHECK', 'REFERENCES', 'FOREIGN', 'DROP', 'ALTER', 'ADD',
  'COLUMN', 'RENAME', 'TO', 'IF', 'EXPLAIN', 'SHOW', 'TABLES', 'INDEXES', 'DESCRIBE', 'BEGIN',
  'COMMIT', 'ROLLBACK', 'SAVEPOINT', 'RELEASE', 'TRANSACTION', 'VACUUM', 'OVER', 'PARTITION', 'ROWS',
  'RANGE', 'TRUE', 'FALSE', 'NULLS', 'FIRST', 'LAST',
];

export const SQL_FUNCTIONS = [
  'COUNT', 'SUM', 'AVG', 'MIN', 'MAX', 'COALESCE', 'NULLIF', 'UPPER', 'LOWER', 'LENGTH', 'SUBSTR',
  'SUBSTRING', 'TRIM', 'REPLACE', 'ABS', 'ROUND', 'CAST', 'CONCAT', 'NOW', 'DATE', 'EXTRACT',
  'ROW_NUMBER', 'RANK', 'DENSE_RANK', 'LAG', 'LEAD', 'FIRST_VALUE', 'LAST_VALUE', 'NTILE',
];

const IDENT = /[A-Za-z_][\w$]*$/;

/** Bounds [start, end) of the ';'-separated statement around caret (strings/comments respected). */
export function statementAt(text, caret) {
  let start = 0, q = null;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (q) { if (c === q) q = null; continue; }
    if (c === "'" || c === '"') { q = c; continue; }
    if (c === '-' && text[i + 1] === '-') { const n = text.indexOf('\n', i); i = n < 0 ? text.length : n; continue; }
    if (c === ';') {
      if (i >= caret) return [start, i];
      start = i + 1;
    }
  }
  return [start, text.length];
}

/** Table names referenced after FROM/JOIN/UPDATE/INTO/TABLE/DESCRIBE in a statement. */
export function tablesInStatement(stmt) {
  const s = stmt.replace(/'(?:[^']|'')*'/g, "''").replace(/--[^\n]*/g, ' ');
  const out = new Set();
  const rx = /\b(?:FROM|JOIN|UPDATE|INTO|TABLE|DESCRIBE|DESC)\s+([A-Za-z_][\w$]*)/gi;
  let m;
  while ((m = rx.exec(s))) out.add(m[1]);
  // Comma lists after FROM: "FROM a, b"
  const from = /\bFROM\s+([A-Za-z_][\w$]*(?:\s+(?:AS\s+)?[A-Za-z_][\w$]*)?(?:\s*,\s*[A-Za-z_][\w$]*(?:\s+(?:AS\s+)?[A-Za-z_][\w$]*)?)*)/gi;
  while ((m = from.exec(s))) for (const seg of m[1].split(',')) out.add(seg.trim().split(/\s+/)[0]);
  return [...out];
}

/** Map alias -> table for "FROM t a" / "JOIN t AS a". */
export function aliasesInStatement(stmt) {
  const map = {};
  const rx = /\b(?:FROM|JOIN)\s+([A-Za-z_][\w$]*)(?:\s+(?:AS\s+)?([A-Za-z_][\w$]*))?/gi;
  let m;
  while ((m = rx.exec(stmt))) {
    map[m[1]] = m[1];
    if (m[2] && !SQL_KEYWORDS.includes(m[2].toUpperCase())) map[m[2]] = m[1];
  }
  return map;
}

/** Completion context at caret: {prefix, start, qualifier, stmt}. */
export function completionContext(text, caret) {
  const before = text.slice(0, caret);
  const m = before.match(IDENT);
  const prefix = m ? m[0] : '';
  const start = caret - prefix.length;
  let qualifier = null;
  const q = before.slice(0, start).match(/([A-Za-z_][\w$]*)\.$/);
  if (q) qualifier = q[1];
  const [a, b] = statementAt(text, caret);
  return { prefix, start, qualifier, stmt: text.slice(a, b) };
}

/**
 * Ranked suggestions. src: {tables:[], columns:{table:[cols]}}. Returns [{label, kind}] (max 50).
 * With a qualifier only that table's (or alias's) columns are offered.
 */
export function suggest(ctx, src) {
  const p = ctx.prefix.toLowerCase();
  const out = [];
  const seen = new Set();
  const add = (label, kind) => {
    const k = kind + ':' + label;
    if (seen.has(k) || !label.toLowerCase().startsWith(p) || label === ctx.prefix) return;
    seen.add(k);
    out.push({ label, kind });
  };
  const cols = src.columns || {};
  if (ctx.qualifier) {
    const t = aliasesInStatement(ctx.stmt)[ctx.qualifier] || ctx.qualifier;
    for (const c of cols[t] || []) add(c, 'column');
    return out.slice(0, 50);
  }
  if (!p) return [];
  for (const t of tablesInStatement(ctx.stmt)) for (const c of cols[t] || []) add(c, 'column');
  for (const t of src.tables || []) add(t, 'table');
  for (const f of SQL_FUNCTIONS) add(f, 'function');
  for (const k of SQL_KEYWORDS) add(k, 'keyword');
  return out.slice(0, 50);
}

// ---- Saved queries (localStorage; SQL text only, never params or credentials) ----
// Key (UI2-1h claim rule): the shared `dbui.saved` until a principal claims it by importing it
// into the server; after that the claimant keeps the shared key and every other principal uses
// `dbui.saved.<principal>`. Resolved on every read/write from the current login, so a logout or
// principal switch never shows another user's list.
export const SAVED_KEY = 'dbui.saved';
export const CLAIM_KEY = 'dbui.saved.claimedBy';
const currentPrincipal = () => (state.info && typeof state.info.principal === 'string' ? state.info.principal : '');

/** localStorage key holding this principal's v1 saved queries. */
export function savedKey(principal = currentPrincipal(), storage) {
  let claimed = null;
  try { claimed = (storage || localStorage).getItem(CLAIM_KEY); } catch (_) { claimed = null; }
  return claimed && claimed !== principal ? SAVED_KEY + '.' + principal : SAVED_KEY;
}
export const SAVED_MAX = 500;
const NAME_MAX = 200;
const SQL_MAX = 100000;

/** Validate/normalise an array of {name, sql}; throws on bad shape. */
export function normaliseSaved(list) {
  if (!Array.isArray(list)) throw new Error('Expected a JSON array of {name, sql}.');
  const out = [];
  const names = new Set();
  for (const it of list) {
    if (!it || typeof it !== 'object' || typeof it.name !== 'string' || typeof it.sql !== 'string') {
      throw new Error('Each entry needs string "name" and "sql".');
    }
    const name = it.name.trim().slice(0, NAME_MAX);
    if (!name || it.sql.length > SQL_MAX || names.has(name)) continue;
    names.add(name);
    out.push({ name, sql: it.sql });
    if (out.length >= SAVED_MAX) break;
  }
  return out;
}

export function loadSaved() {
  try {
    const raw = localStorage.getItem(savedKey());
    return raw ? normaliseSaved(JSON.parse(raw)) : [];
  } catch (_) { return []; }
}

export function storeSaved(list) {
  const clean = normaliseSaved(list);
  try { localStorage.setItem(savedKey(), JSON.stringify(clean)); } catch (_) { /* quota / disabled */ }
  return clean;
}

/** Merge imported entries; same name replaces. */
export function mergeSaved(current, incoming) {
  const map = new Map(current.map((q) => [q.name, q]));
  for (const q of normaliseSaved(incoming)) map.set(q.name, q);
  return normaliseSaved([...map.values()]);
}

// ---- EXPLAIN plan parsing ----
const NODE_RX = /^(\s*)->\s+([A-Z_][A-Z0-9_ ]*?)(?:\s+on\s+(\S+))?\s*(?:\(cost=([\d.]+),\s*rows=(\d+)\))?\s*$/;
const PROP_RX = /^\s+([A-Za-z_][\w ]*):\s?(.*)$/;

/**
 * Parse optimizer EXPLAIN lines ("-> OP on t (cost=1.00, rows=2)" + "   key: value",
 * two-space indent per level) into a tree. Returns the root node or null if unrecognised.
 * Node: {op, table, cost, rows, index, props:[[k,v]], children:[]}
 */
export function parsePlan(lines) {
  const roots = [];
  const stack = [];
  let last = null;
  for (const line of lines) {
    if (!line.trim()) continue;
    const m = line.match(NODE_RX);
    if (m) {
      const depth = Math.floor(m[1].length / 2);
      const node = { op: m[2].trim(), table: m[3] || null, cost: m[4] !== undefined ? Number(m[4]) : null,
        rows: m[5] !== undefined ? Number(m[5]) : null, index: null, props: [], children: [] };
      while (stack.length > depth) stack.pop();
      if (stack.length) stack[stack.length - 1].children.push(node); else roots.push(node);
      stack.push(node);
      last = node;
      continue;
    }
    const p = line.match(PROP_RX);
    if (!p || !last) return null;
    const k = p[1].trim();
    last.props.push([k, p[2]]);
    if (/index/i.test(k) && !last.index) last.index = p[2];
  }
  if (!roots.length) return null;
  if (roots.length === 1) return roots[0];
  return { op: 'PLAN', table: null, cost: null, rows: null, index: null, props: [], children: roots };
}

/** Extract EXPLAIN text lines from a /sql result ({rows:[{plan}]}) or null. */
export function planLines(res) {
  if (!res || !Array.isArray(res.rows) || !res.rows.length) return null;
  const out = [];
  for (const r of res.rows) {
    if (r && typeof r === 'object' && !Array.isArray(r) && typeof r.plan === 'string') out.push(r.plan);
    else if (Array.isArray(r) && Array.isArray(res.columns) && res.columns.length === 1 && res.columns[0] === 'plan') out.push(String(r[0]));
    else return null;
  }
  return out;
}
