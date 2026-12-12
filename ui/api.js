// fetch wrapper: bearer token from sessionStorage, X-Txn-Session, typed errors, timeouts.
import { getToken, state } from './state.js';

const DEFAULT_TIMEOUT_MS = 30000;

export class ApiError extends Error {
  constructor(type, message, status) {
    super(message);
    this.name = 'ApiError';
    this.type = type;
    this.status = status;
  }
}

function typeForStatus(status) {
  if (status === 401) return 'unauthorized';
  if (status === 403) return 'forbidden';
  if (status === 404) return 'not_found';
  if (status === 408) return 'timeout';
  if (status === 413) return 'too_large';
  if (status === 503) return 'unavailable';
  if (status >= 500) return 'internal_error';
  return 'bad_request';
}

/** Normalise both {error:{type,message}} and legacy {error:"msg", code} bodies. */
function toError(status, body) {
  const e = body && body.error;
  if (e && typeof e === 'object') {
    return new ApiError(String(e.type || typeForStatus(status)), String(e.message || 'request failed'), status);
  }
  if (typeof e === 'string') {
    return new ApiError(String((body && body.code) || typeForStatus(status)), e, status);
  }
  return new ApiError(typeForStatus(status), 'HTTP ' + status, status);
}

/** Low-level request. Returns parsed JSON or throws ApiError. */
export async function request(method, path, body, { timeoutMs = DEFAULT_TIMEOUT_MS, signal } = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  if (signal) signal.addEventListener('abort', () => ctrl.abort(), { once: true });
  const headers = { Accept: 'application/json' };
  const token = getToken();
  if (token) headers.Authorization = 'Bearer ' + token;
  if (state.txnSession) headers['X-Txn-Session'] = state.txnSession;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  let resp;
  try {
    resp = await fetch(path, {
      method, headers, signal: ctrl.signal, credentials: 'omit', cache: 'no-store',
      referrerPolicy: 'no-referrer',
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (err) {
    if (err && err.name === 'AbortError') {
      throw new ApiError(signal && signal.aborted ? 'aborted' : 'timeout', 'request aborted or timed out', 0);
    }
    throw new ApiError('network', 'network error', 0);
  } finally {
    clearTimeout(timer);
  }
  let data = null;
  try { data = await resp.json(); } catch (_) { data = null; }
  if (!resp.ok) { const e = toError(resp.status, data); e.body = data; throw e; }
  return data;
}

export const getInfo = () => request('GET', '/ui-api/info');
export const listTables = () => request('GET', '/tables');
export const getTable = (name) => request('GET', '/ui-api/tables/' + encodeURIComponent(name));
export const getRows = (q) => request('POST', '/ui-api/rows', q);

/** POST /sql. Returns {rows?, result?, txn_id?, session_id?}. */
export function runSql(query, params, opts) {
  const body = { query };
  if (params !== undefined && params !== null) body.params = params;
  return request('POST', '/sql', body, opts);
}

/** Filename from a Content-Disposition header (quoted or bare; path parts stripped), or null. */
export function dispositionFilename(cd) {
  if (!cd) return null;
  const m = String(cd).match(/filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;\s]+))/i);
  if (!m) return null;
  const name = (m[1] !== undefined ? m[1].replace(/\\(.)/g, '$1') : m[2]).split(/[\\/]/).pop();
  const clean = name.replace(/[\u0000-\u001f\u007f:*?"<>|]/g, '_').trim();
  return clean && clean !== '.' && clean !== '..' ? clean.slice(0, 200) : null;
}

/** Binary request with the auth header; returns {blob, filename} (never put the token in a URL). */
export async function requestBlob(method, path, body, { timeoutMs = 120000 } = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const headers = {};
  const token = getToken();
  if (token) headers.Authorization = 'Bearer ' + token;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  let resp;
  try {
    resp = await fetch(path, { method, headers, signal: ctrl.signal, credentials: 'omit', cache: 'no-store', referrerPolicy: 'no-referrer',
      body: body === undefined ? undefined : JSON.stringify(body) });
    if (!resp.ok) {
      let data = null;
      try { data = await resp.json(); } catch (_) { data = null; }
      throw toError(resp.status, data);
    }
    const b = await resp.blob();
    return { blob: b, filename: dispositionFilename(resp.headers.get('Content-Disposition')) };
  } catch (err) {
    if (err instanceof ApiError) throw err;
    throw new ApiError(err && err.name === 'AbortError' ? 'timeout' : 'network', 'download failed', 0);
  } finally {
    clearTimeout(timer);
  }
}

/** GET a binary resource; returns a Blob. */
export async function fetchBlob(path, opts) {
  return (await requestBlob('GET', path, undefined, opts)).blob;
}

const enc = encodeURIComponent;
/** Add key only for a non-empty object value. */
const withOpt = (body, key, v) => (v && typeof v === 'object' && Object.keys(v).length ? { ...body, [key]: v } : body);
export const get = (path) => request('GET', path);
export const post = (path, body) => request('POST', path, body);
export const kv = {
  keys: (pattern) => post('/kv/keys', { pattern: pattern || '*' }),
  get: (key) => post('/kv/get', { key }),
  put: (key, value) => post('/kv/put', { key, value }),
  del: (key) => post('/kv/delete', { key }),
};
export const ts = {
  metrics: () => get('/ts/metrics'),
  stats: () => get('/ts/stats'),
  read: (metric, start, end, tags) => post('/ts/read', withOpt({ metric, start, end }, 'tags', tags)),
  latest: (metric, n, tags) => post('/ts/latest', withOpt({ metric, n }, 'tags', tags)),
  aggregate: (metric, start, end, aggregation, tags) => post('/ts/aggregate', withOpt({ metric, start, end, aggregation }, 'tags', tags)),
};
export const cs = {
  tables: () => get('/cs/tables'),
  stats: () => get('/cs/stats'),
  scan: (table, columns) => post('/cs/scan', columns && columns.length ? { table, columns } : { table }),
  aggregate: (table, column, fn, groupBy) => post('/cs/aggregate', groupBy ? { table, column, function: fn, group_by: groupBy } : { table, column, function: fn }),
};
export const vec = {
  stats: () => get('/vector/stats'),
  search: (vector, k, filters) => post('/vector/search', withOpt({ vector, k }, 'filters', filters)),
  get: (id) => get('/vector/get/' + enc(id)),
};
export const blob = {
  list: (prefix) => get('/blob/list' + (prefix ? '?prefix=' + enc(prefix) : '')),
  stat: (id) => get('/blob/stat/' + enc(id)),
  download: (id) => fetchBlob('/blob/get/' + enc(id)),
};
export const media = {
  list: (type) => get('/media/list' + (type ? '?type=' + enc(type) : '')),
  meta: (id) => get('/media/meta/' + enc(id)),
  /** Raw bytes: {blob, filename}. */
  download: (id) => requestBlob('POST', '/media/download', { file_id: id }),
};
export const stream = {
  stats: () => get('/stream/stats'),
  sessions: (status) => get('/stream/sessions' + (status ? '?status=' + enc(status) : '')),
  status: (id) => get('/stream/status/' + enc(id)),
};
export const getFiles = () => get('/ui-api/files');
export const getStats = () => get('/ui-api/stats');
export const getCatalog = () => get('/ui-api/catalog');
export const getUsers = () => get('/ui-api/users');
export const getRoles = () => get('/ui-api/roles');
export const ftsSearch = (query, limit, index) => post('/ui-api/fts/search', index ? { query, limit, index } : { query, limit });
export const showCodeFor = (action) => post('/ui-api/showcode', action);
export const explorerMethods = () => get('/ui-api/explorer/methods');
export const explorerCall = (name, args, confirm) => post('/ui-api/explorer/call', confirm === undefined || confirm === null ? { name, args } : { name, args, confirm });
const qs = (params) => {
  const p = Object.entries(params || {}).filter(([, v]) => v !== undefined && v !== null && v !== '');
  return p.length ? '?' + p.map(([k, v]) => enc(k) + '=' + enc(v)).join('&') : '';
};
/** Data dictionary (UI2-1d contract): base /ui-api/dictionary. /ui-api/catalog stays the v1 panel. */
const DICT = '/ui-api/dictionary';
const dt = (t) => DICT + '/tables/' + enc(t);
export const dictionary = {
  list: (filters) => get(DICT + qs(filters)),
  table: (t) => get(dt(t)),
  setTable: (t, fields) => request('PUT', dt(t), fields),
  setColumn: (t, c, fields) => request('PUT', dt(t) + '/columns/' + enc(c), fields),
  clearTable: (t) => request('DELETE', dt(t)),
  clearColumn: (t, c) => request('DELETE', dt(t) + '/columns/' + enc(c)),
  suggest: (t) => get(DICT + '/suggest' + qs({ table: t })),
  agent: (t) => get(DICT + '/agent' + qs({ table: t })),
};
/**
 * Saved assets (UI2-1e contract, docs/TODO.md): base /ui-api/assets.
 * list: GET ?kind=query -> {assets:[...]} (no body unless ?body=1); get: GET /<id> (with body);
 * create: POST -> 201 asset; put: PUT /<id> {version, ...} -> asset, 409 {error:"version_conflict", current_version};
 * delete: DELETE /<id>?version=N -> {deleted:true}; import: POST /import {items:[...]} (<= 100, private);
 * run: POST /<id>/run {params?} -> {columns, rows, truncated, elapsed_ms}. Gated on features.assets.
 */
const ASSETS = '/ui-api/assets';
const aid = (id) => ASSETS + '/' + enc(id);
export const assets = {
  list: (kind, withBody) => get(ASSETS + qs({ kind, body: withBody ? '1' : undefined })),
  get: (id) => get(aid(id)),
  create: (asset) => post(ASSETS, asset),
  put: (id, version, fields) => request('PUT', aid(id), { ...(fields || {}), version }),
  delete: (id, version) => request('DELETE', aid(id) + qs({ version })),
  import: (items) => post(ASSETS + '/import', { items }),
  run: (id, params) => post(aid(id) + '/run', params === undefined ? {} : { params }),
};
/** Data quality (UI2-3b/3c contract): profile + freshness; 404 until the gateway routes land. */
export const quality = {
  profile: (t, sample) => get('/ui-api/quality/profile/' + enc(t) + (sample ? '?sample=1' : '')),
  freshness: (t) => get('/ui-api/quality/freshness' + qs({ table: t })),
};

/** Usage metering (UI2-5b contract): 404 until the gateway routes land; principals is admin-only. */
export const usage = {
  summary: () => get('/ui-api/usage/summary'),
  me: () => get('/ui-api/usage/me'),
  principals: () => get('/ui-api/usage/principals'),
  tables: () => get('/ui-api/usage/tables'),
  engines: () => get('/ui-api/usage/engines'),
};

/** AI playground (UI2-7b contract): 404 until the gateway routes land. Read-only, runs as the viewer. */
export const ai = {
  indexes: () => get('/ui-api/ai/indexes'),
  retrieve: (body) => post('/ui-api/ai/retrieve', body),
};

/** Agent console (UI2-8e/8f contract): 404 until the gateway routes land. Tokens are returned once, never stored. */
export const agents = {
  list: () => get('/ui-api/agents'),
  approvals: () => get('/ui-api/agents/approvals'),
};
