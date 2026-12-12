// Tiny store. Token lives in sessionStorage only; history/prefs in localStorage.

const TOKEN_KEY = 'dbui.token';
const HISTORY_KEY = 'dbui.history';
const HISTORY_MAX = 100;

const listeners = new Set();

export const state = {
  view: 'home',
  workspace: null,
  persona: null,
  info: null,
  tables: [],
  selectedTable: null,
  txnSession: null,
  txnStartedAt: null,
  explorerMethods: null,
  explorerSelected: null,
  catalogTable: null,
};

/** Forget the console transaction (COMMIT/ROLLBACK, reaped, logout). */
export function endTxn() {
  update({ txnSession: null, txnStartedAt: null });
}

/** True if an /sql error means our txn session no longer exists (reaped / unknown). */
export function isTxnLost(err) {
  if (!err || err.status !== 403) return false;
  return /transaction not owned|unknown (txn|transaction|session)|no such transaction/i.test(String(err.message || ''));
}

// Login generation: bumped on every login and logout. Async work captures it
// before awaiting and drops its result if the session changed meanwhile.
let sessionGen = 0;

/** Current login generation. */
export function sessionGeneration() { return sessionGen; }

/** Start a new login generation (login / logout); returns it. */
export function newSession() { sessionGen += 1; return sessionGen; }

/**
 * Fetch the table list and store it only if the same login is still active.
 * fetchTables: () => Promise<{tables}>. Returns true if state.tables was updated.
 */
export async function loadTablesGuarded(fetchTables) {
  const gen = sessionGen;
  const r = await fetchTables();
  if (gen !== sessionGen || !state.info) return false;
  if (!Array.isArray(r && r.tables)) return false;
  update({ tables: r.tables.map(String).sort() });
  return true;
}

/** Merge a patch and notify subscribers. */
export function update(patch) {
  Object.assign(state, patch);
  for (const fn of listeners) fn(state);
}

/** Subscribe to changes; returns an unsubscribe function. */
export function subscribe(fn) {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

export function getToken() {
  try { return sessionStorage.getItem(TOKEN_KEY) || ''; } catch (_) { return ''; }
}

export function setToken(token) {
  try { sessionStorage.setItem(TOKEN_KEY, token); } catch (_) { /* storage blocked */ }
}

export function clearToken() {
  try { sessionStorage.removeItem(TOKEN_KEY); } catch (_) { /* storage blocked */ }
}

export function loadHistory() {
  try {
    const v = JSON.parse(localStorage.getItem(HISTORY_KEY) || '[]');
    return Array.isArray(v) ? v.filter((s) => typeof s === 'string') : [];
  } catch (_) { return []; }
}

export function pushHistory(sql) {
  const list = loadHistory().filter((s) => s !== sql);
  list.unshift(sql);
  try { localStorage.setItem(HISTORY_KEY, JSON.stringify(list.slice(0, HISTORY_MAX))); } catch (_) { /* ignore */ }
  return list.slice(0, HISTORY_MAX);
}

export function clearHistory() {
  try { localStorage.removeItem(HISTORY_KEY); } catch (_) { /* ignore */ }
}
