// Governance helpers (UI2-1i, UI2-KV): advisory classification badges from the
// cached data dictionary, and the "KV" system-table badge / sort.
// Classification is an advisory label, never access control (masking/RLS/ACL are server side).
// The cache is per login: it is dropped when the session generation changes
// (login/logout bump it) and on clearDictCache(). Every failure (404, no
// dictionary, network) resolves to null so callers render no badge.
import { h } from './render.js';
import { dictionary } from './api.js';
import { sessionGeneration } from './state.js';

export const CLASS_ORDER = ['pii', 'confidential', 'internal', 'public'];
const LABEL = { pii: 'PII', confidential: 'Confidential', internal: 'Internal', public: 'Public' };
export const ADVISORY_TIP = 'advisory label, not access control';

let cacheGen = -1;
let entries = new Map(); // table -> Promise<{table, columns}|null>
let listPromise = null; // Promise<Array|null>

function ensureGen() {
  const g = sessionGeneration();
  if (g !== cacheGen) { cacheGen = g; entries = new Map(); listPromise = null; }
  return g;
}

/** Drop every cached dictionary entry (logout, session change, annotation edit). */
export function clearDictCache() { entries = new Map(); listPromise = null; cacheGen = sessionGeneration(); }

/** Drop one table's cached entry (after an annotation edit). */
export function invalidateDictTable(table) { ensureGen(); entries.delete(String(table)); listPromise = null; }

const clsOf = (x) => {
  const a = x && x.annotation && typeof x.annotation === 'object' ? x.annotation : null;
  const c = a && typeof a.classification === 'string' ? a.classification : null;
  return CLASS_ORDER.includes(c) ? c : null;
};

/** {table: cls|null, columns: {name: cls}} from a dictionary entry; null for anything else. */
export function classificationsOf(entry, name) {
  if (!entry || typeof entry !== 'object' || Array.isArray(entry)) return null;
  if (name !== undefined && entry.name !== undefined && String(entry.name) !== String(name)) return null;
  const columns = {};
  for (const c of Array.isArray(entry.columns) ? entry.columns : []) {
    const k = clsOf(c);
    if (c && typeof c.name === 'string' && k) columns[c.name] = k;
  }
  return { table: clsOf(entry), columns };
}

/** Cached classifications for a table (one request per table per login). Never throws. */
export function getClassifications(table) {
  const g = ensureGen();
  const key = String(table);
  if (!entries.has(key)) {
    const p = dictionary.table(key)
      .then((e) => (g === sessionGeneration() ? classificationsOf(e, key) : null))
      .catch(() => null);
    entries.set(key, p);
  }
  return entries.get(key);
}

/** Cached dictionary list (tables array) or null when unavailable. Never throws. */
export function getDictionaryList() {
  const g = ensureGen();
  if (!listPromise) {
    listPromise = dictionary.list()
      .then((r) => (g === sessionGeneration() && r && Array.isArray(r.tables) ? r.tables : null))
      .catch(() => null);
  }
  return listPromise;
}

/** The more sensitive of two classifications (pii > confidential > internal > public). */
export function moreSensitive(a, b) {
  if (!CLASS_ORDER.includes(a)) return CLASS_ORDER.includes(b) ? b : null;
  if (!CLASS_ORDER.includes(b)) return a;
  return CLASS_ORDER.indexOf(a) <= CLASS_ORDER.indexOf(b) ? a : b;
}

/** Column -> classification across several tables' classifications (most sensitive wins on clashes). */
export function mergeColumnClasses(list) {
  const out = {};
  for (const c of list || []) {
    if (!c || !c.columns) continue;
    for (const [k, v] of Object.entries(c.columns)) out[k] = moreSensitive(out[k], v);
  }
  return out;
}

/** Small advisory badge (colour class plus text). null for an unknown/absent classification. */
export function govBadge(cls, scope = 'column') {
  if (!CLASS_ORDER.includes(cls)) return null;
  return h('span', { class: 'badge cls cls-' + cls + ' gov-badge', text: LABEL[cls],
    title: (scope === 'table' ? 'Table' : 'Column') + ' classification: ' + LABEL[cls] + ' (' + ADVISORY_TIP + ')' });
}

/** True for the KV backing table flagged by the dictionary (UI2-KV). Defensive: needs both fields. */
export function isKvSystem(entry) {
  return !!(entry && typeof entry === 'object' && entry.system === true && entry.backing === 'kv');
}

/** "KV" badge for system KV backing tables, else null. */
export function kvBadge(entry) {
  return isKvSystem(entry)
    ? h('span', { class: 'badge kv-badge', text: 'KV', title: 'System table backing the key/value API' })
    : null;
}

/** Stable sort with KV system tables last; keyOf(item) -> entry used by isKv. */
export function sortKvLast(items, isKv = isKvSystem) {
  const arr = Array.isArray(items) ? items.slice() : [];
  return arr.map((x, i) => [x, i]).sort((a, b) => (isKv(a[0]) - isKv(b[0])) || (a[1] - b[1])).map((p) => p[0]);
}
