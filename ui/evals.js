// Pure logic for the retrieval evals page (UI2-7e). No DOM. Mirrors ui_evals.py bounds and shapes.
// The backend routes (UI2-7d, pending UI2-A) are PROVISIONAL here: the view feature-gates on
// /ui-api/info features.evals and treats a 404 from any route as "not available".

export const EVAL_PATHS = {
  list: '/ui-api/ai/evals',
  create: '/ui-api/ai/evals',
  run: (id) => '/ui-api/ai/evals/' + encodeURIComponent(String(id)) + '/run',
  runs: (id) => '/ui-api/ai/evals/' + encodeURIComponent(String(id)) + '/runs',
};
// Mirrors ui_evals.py constants.
export const LIMITS = { MAX_CASES: 200, MAX_RELEVANT: 50, MAX_QUERY_CHARS: 2000, MAX_ID_CHARS: 512,
  MAX_DESCRIPTION_CHARS: 2000, MAX_DIM: 4096, MIN_K: 1, MAX_K: 50, DEFAULT_K: 10, MAX_GRADE: 10 };
export const METRICS = ['recall_at_k', 'mrr', 'ndcg_at_k'];
export const METRIC_LABELS = { recall_at_k: 'Recall@k', mrr: 'MRR', ndcg_at_k: 'nDCG@k' };

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const isInt = (v) => Number.isInteger(v);
const arr = (v) => (Array.isArray(v) ? v : []);

/** True only when /ui-api/info advertises the evals feature. */
export function evalsAvailable(info) {
  return !!(info && info.features && typeof info.features === 'object' && info.features.evals === true);
}

/** Parse a comma/newline separated id list; all-digit tokens become integers. */
export function parseIds(text) {
  const t = typeof text === 'string' ? text : '';
  return t.split(/[,\n]/).map((s) => s.trim()).filter(Boolean)
    .map((s) => (/^-?\d{1,15}$/.test(s) && String(Number(s)) === s ? Number(s) : s));
}

/** Parse an optional grade list (parallel to ids). Empty -> null. */
export function parseGrades(text) {
  const t = typeof text === 'string' ? text.trim() : '';
  if (!t) return null;
  return t.split(/[,\s]+/).filter(Boolean).map(Number);
}

const validId = (v) => (isInt(v) || (typeof v === 'string' && v.length > 0 && v.length <= LIMITS.MAX_ID_CHARS));

/** Validate one case like ui_evals.validate_case. Returns {ok, error, case}. */
export function validateCase(c) {
  const bad = (error) => ({ ok: false, error, case: null });
  if (!c || typeof c !== 'object' || Array.isArray(c)) return bad('case must be an object');
  for (const k of Object.keys(c)) if (!['query', 'vector', 'relevant_ids', 'grades'].includes(k)) return bad('unknown field');
  const query = c.query == null ? '' : c.query;
  if (typeof query !== 'string' || query.length > LIMITS.MAX_QUERY_CHARS) return bad('query must be at most ' + LIMITS.MAX_QUERY_CHARS + ' characters');
  let vector = c.vector == null ? null : c.vector;
  if (vector !== null) {
    if (!Array.isArray(vector) || !vector.length || vector.length > LIMITS.MAX_DIM) return bad('vector must be a non-empty array');
    if (!vector.every(isNum)) return bad('vector values must be finite numbers');
  }
  if (!query && vector === null) return bad('case needs a query or a vector');
  const ids = c.relevant_ids;
  if (!Array.isArray(ids) || !ids.length) return bad('relevant ids required');
  if (ids.length > LIMITS.MAX_RELEVANT) return bad('too many relevant ids (max ' + LIMITS.MAX_RELEVANT + ')');
  let grades = c.grades == null ? ids.map(() => 1) : c.grades;
  if (!Array.isArray(grades) || grades.length !== ids.length) return bad('grades must parallel relevant ids');
  const outIds = []; const outGrades = []; const seen = new Set();
  for (let i = 0; i < ids.length; i++) {
    if (!validId(ids[i])) return bad('relevant id must be a short string or integer');
    const g = grades[i];
    if (!isNum(g) || g <= 0 || g > LIMITS.MAX_GRADE) return bad('grade must be in (0, ' + LIMITS.MAX_GRADE + ']');
    const key = typeof ids[i] + ':' + ids[i];
    if (seen.has(key)) continue;
    seen.add(key); outIds.push(ids[i]); outGrades.push(g);
  }
  const out = { query, relevant_ids: outIds, grades: outGrades };
  if (vector !== null) out.vector = vector;
  return { ok: true, error: null, case: out };
}

/** Validate an eval set body {cases, k, description}. Returns {ok, error, body}. */
export function validateEvalSet(set) {
  const s = set || {};
  const bad = (error) => ({ ok: false, error, body: null });
  const cases = s.cases;
  if (!Array.isArray(cases) || !cases.length) return bad('add at least one case');
  if (cases.length > LIMITS.MAX_CASES) return bad('too many cases (max ' + LIMITS.MAX_CASES + ')');
  const k = s.k == null ? LIMITS.DEFAULT_K : Number(s.k);
  if (!isInt(k) || k < LIMITS.MIN_K || k > LIMITS.MAX_K) return bad('k must be ' + LIMITS.MIN_K + '..' + LIMITS.MAX_K);
  const description = s.description == null ? '' : s.description;
  if (typeof description !== 'string' || description.length > LIMITS.MAX_DESCRIPTION_CHARS) return bad('description too long');
  const out = [];
  for (let i = 0; i < cases.length; i++) {
    const v = validateCase(cases[i]);
    if (!v.ok) return bad('case ' + (i + 1) + ': ' + v.error);
    out.push(v.case);
  }
  return { ok: true, error: null, body: { cases: out, k, description } };
}

/** Unwrap a saved asset {id, name, version, body:{...}} into {...body, id, name, version}; non-wrappers pass through. */
export function unwrapAsset(a) {
  if (!a || typeof a !== 'object') return null;
  if (!a.body || typeof a.body !== 'object' || Array.isArray(a.body)) return a;
  return { ...a.body, id: a.id, name: a.name, version: a.version };
}

/** Format a metric value (null/undefined/non-finite -> '–'). */
export function fmtMetric(v) {
  return isNum(v) ? v.toFixed(3) : '–';
}

/** Sort runs oldest first by `at` (ISO string or epoch number); runs without a usable `at` keep input order last. */
export function sortRuns(runs) {
  const t = (r) => { const a = r && r.at; const n = typeof a === 'number' ? a : Date.parse(a); return Number.isFinite(n) ? n : Infinity; };
  return arr(runs).filter((r) => r && typeof r === 'object').map((r, i) => [r, i])
    .sort((a, b) => (t(a[0]) - t(b[0])) || (a[1] - b[1])).map((x) => x[0]);
}

/** Trend series per metric across runs: {metric: [{x: index, y: value|null, id}]}. */
export function trendSeries(runs) {
  const rs = sortRuns(runs);
  const out = {};
  for (const m of METRICS) {
    out[m] = rs.map((r, i) => { const y = r.metrics ? r.metrics[m] : null; return { x: i, y: isNum(y) ? y : null, id: r.id ?? null }; });
  }
  return out;
}

/**
 * Compare run a (baseline) vs b. Returns {metrics:[{metric, a, b, delta}], cases:[{index, a, b, delta, dir}]}
 * where per-case values are recall@k; dir is 'up' | 'down' | 'same' | 'none' (either side unscored).
 */
export function compareRuns(a, b, metric = 'recall_at_k') {
  const ma = (a && a.metrics) || {}; const mb = (b && b.metrics) || {};
  const metrics = METRICS.map((m) => ({ metric: m, a: isNum(ma[m]) ? ma[m] : null, b: isNum(mb[m]) ? mb[m] : null,
    delta: isNum(ma[m]) && isNum(mb[m]) ? mb[m] - ma[m] : null }));
  const byIdx = (r) => { const m = new Map(); for (const c of arr(r && r.cases)) if (c && isInt(c.index)) m.set(c.index, c); return m; };
  const ca = byIdx(a); const cb = byIdx(b);
  const idx = [...new Set([...ca.keys(), ...cb.keys()])].sort((x, y) => x - y);
  const cases = idx.map((i) => {
    const va = ca.get(i) ? ca.get(i)[metric] : null; const vb = cb.get(i) ? cb.get(i)[metric] : null;
    if (!isNum(va) || !isNum(vb)) return { index: i, a: isNum(va) ? va : null, b: isNum(vb) ? vb : null, delta: null, dir: 'none' };
    const d = vb - va; const eps = 1e-9;
    return { index: i, a: va, b: vb, delta: d, dir: d > eps ? 'up' : (d < -eps ? 'down' : 'same') };
  });
  return { metrics, cases };
}
