// RAG playground (UI2-7c), route #/ai, wired to the real UI2-7b routes (http_gateway.py _ui_ai_*).
// Decisions (TODO UI2-7/7b, WEB_UI_V2.md): read-only, every retrieval runs as the VIEWER.
//
// Real response shapes (captured in tests/test_ui_static_lint.py test_ai_view_real_shapes):
//   GET  /ui-api/ai/indexes -> {available, reason?, indexes:[{name, fts, vector, count, embedder, dim?, metrics?}]}
//        (available:false when FTS and vector are both off; reason alone when one is off)
//   POST /ui-api/ai/retrieve body {index, query, k, mode, vector? | like_doc?, weights?, rrf_k?}
//        -> {available:true, mode, k, fused:[{id, table, key, text, fts_rank?, fts_score?, vector_rank?,
//            vector_score?, fused_score, fused_rank}], fts?:[{id, score?, rank, table, key, text}], vector?:[same],
//            truncated?:true, filtered_count? (ADMIN ONLY)}
//        or 200 {available:false, reason} when the needed feature is off.
//   NON-ADMINS: FTS hits carry no score (rank only), fused rows no fts_score, and there is no filtered_count,
//   so no "hidden" note is ever shown to them. An unknown or unreadable index is one identical 404.
import { h, svg, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';

export const NOT_AVAILABLE = 'not available on this server';
export const INDEX_MISSING = 'index not found or not visible to you';
export const INCOMPLETE = 'Results may be incomplete.';
export const CHUNKING_LATER = 'chunking preview coming later';
export const AI_PATHS = { indexes: '/ui-api/ai/indexes', retrieve: '/ui-api/ai/retrieve' };
// Mirrors ui_ai.validate_retrieve bounds.
export const LIMITS = { MAX_QUERY_CHARS: 2000, MIN_K: 1, MAX_K: 50, DEFAULT_K: 10, MIN_RRF_K: 1, MAX_RRF_K: 1000,
  DEFAULT_RRF_K: 60, MAX_WEIGHT: 10, MAX_ID_CHARS: 512 };
export const MODES = ['fts', 'vector', 'hybrid'];
const TEXT_CAP = 500;

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const isInt = (v) => Number.isInteger(v);
const arr = (v) => (Array.isArray(v) ? v : []);

/**
 * Client validation mirroring validate_retrieve. form: {index, query, k, mode, weights:{fts,vector}, rrf_k}.
 * Returns {ok, error, body}; body carries only whitelisted fields.
 */
export function validateRequest(form) {
  const f = form || {};
  const bad = (error) => ({ ok: false, error, body: null });
  const mode = f.mode || 'hybrid';
  if (!MODES.includes(mode)) return bad('mode must be fts, vector or hybrid');
  const k = Number(f.k);
  if (!isInt(k) || k < LIMITS.MIN_K || k > LIMITS.MAX_K) return bad('k must be ' + LIMITS.MIN_K + '..' + LIMITS.MAX_K);
  if (typeof f.index !== 'string' || !f.index || f.index.length > LIMITS.MAX_ID_CHARS) return bad('pick an index');
  const query = typeof f.query === 'string' ? f.query : '';
  if (query.length > LIMITS.MAX_QUERY_CHARS) return bad('query too long (max ' + LIMITS.MAX_QUERY_CHARS + ' characters)');
  if ((mode === 'fts' || mode === 'hybrid') && !query.trim()) return bad('query required');
  const body = { index: f.index, query, k, mode };
  if (mode !== 'fts') {
    const qv = parseQueryVector(f.vector);
    if (qv.error) return bad(qv.error);
    if (qv.vector) body.vector = qv.vector;
    else if (qv.like_doc) body.like_doc = qv.like_doc;
    else return bad('vector (JSON array) or document id required for ' + mode + ' mode');
  }
  if (mode === 'hybrid') {
    const w = f.weights || {};
    const wf = Number(w.fts ?? 1); const wv = Number(w.vector ?? 1);
    for (const x of [wf, wv]) if (!isNum(x) || x < 0 || x > LIMITS.MAX_WEIGHT) return bad('weights must be 0..' + LIMITS.MAX_WEIGHT);
    if (wf === 0 && wv === 0) return bad('weights must not both be zero');
    const r = Number(f.rrf_k ?? LIMITS.DEFAULT_RRF_K);
    if (!isInt(r) || r < LIMITS.MIN_RRF_K || r > LIMITS.MAX_RRF_K) return bad('rrf_k must be ' + LIMITS.MIN_RRF_K + '..' + LIMITS.MAX_RRF_K);
    body.weights = { fts: wf, vector: wv };
    body.rrf_k = r;
  }
  return { ok: true, error: null, body };
}

/** Parse the vector box: a JSON array of finite numbers -> {vector}, any other text -> {like_doc}. */
export function parseQueryVector(text) {
  const t = typeof text === 'string' ? text.trim() : '';
  if (!t) return {};
  if (t.startsWith('[')) {
    let v;
    try { v = JSON.parse(t); } catch (_) { return { error: 'vector must be a JSON array of numbers' }; }
    if (!Array.isArray(v) || !v.length || !v.every(isNum)) return { error: 'vector must be a JSON array of finite numbers' };
    return { vector: v };
  }
  if (t.length > LIMITS.MAX_ID_CHARS) return { error: 'document id too long' };
  return { like_doc: t };
}

/** Rank change of a fused row vs one source: {dir:'up'|'down'|'same'|'none', delta, text}. */
export function rankChange(row, src) {
  const sr = row ? row[src + '_rank'] : null;
  const fr = row ? row.fused_rank : null;
  const name = src === 'fts' ? 'FTS' : 'Vector';
  if (!isInt(sr) || !isInt(fr)) return { dir: 'none', delta: null, text: name + ' –' };
  const d = sr - fr;
  if (d > 0) return { dir: 'up', delta: d, text: name + ' ↑' + d };
  if (d < 0) return { dir: 'down', delta: d, text: name + ' ↓' + (-d) };
  return { dir: 'same', delta: 0, text: name + ' =' };
}

/** Source hit list: the server's list when given, else derived from fused rows (sorted by source rank). */
export function sourceHits(resp, src) {
  const given = resp && resp[src];
  if (Array.isArray(given)) {
    return given.filter((x) => x && typeof x === 'object').map((x, i) => ({ ...x, rank: isInt(x.rank) ? x.rank : i + 1 }));
  }
  return arr(resp && resp.fused).filter((r) => r && isInt(r[src + '_rank']))
    .map((r) => ({ ...r, rank: r[src + '_rank'], score: r[src + '_score'] }))
    .sort((a, b) => a.rank - b.rank);
}

function scoreBar(score, max) {
  const frac = isNum(score) && isNum(max) && max > 0 ? Math.max(0, Math.min(1, score / max)) : 0;
  return svg('svg', { class: 'ai-bar', viewBox: '0 0 100 8', width: '100', height: '8', role: 'img',
    'aria-label': 'score ' + (isNum(score) ? score.toFixed(4) : 'n/a') }, [
    svg('rect', { class: 'ai-bar-bg', x: 0, y: 0, width: 100, height: 8 }),
    svg('rect', { class: 'ai-bar-fg', x: 0, y: 0, width: (frac * 100).toFixed(1), height: 8 }),
  ]);
}

const capText = (t) => { const s = cellText(t); return s.length > TEXT_CAP ? s.slice(0, TEXT_CAP) + '…' : s; };

function hitItem(hit, rank, score, max, extra) {
  const src = hit.table !== undefined || hit.key !== undefined ? cellText(hit.table ?? '') + ' / ' + cellText(hit.key ?? '') : null;
  return h('li', { class: 'ai-hit' }, [
    h('div', { class: 'ai-hit-head' }, [
      h('span', { class: 'ai-rank', text: '#' + (isInt(rank) ? rank : '?') }), ' ',
      h('code', { class: 'ai-id', text: cellText(hit.id) }), ' ',
      h('span', { class: 'muted', text: isNum(score) ? score.toFixed(4) : 'n/a', title: isNum(score) ? '' : 'rank only' }),
    ]),
    scoreBar(score, max),
    extra || null,
    src ? h('div', { class: 'muted ai-src', text: src }) : null,
    hit.text !== undefined && hit.text !== null ? h('p', { class: 'ai-text', text: capText(hit.text) }) : null,
  ]);
}

function column(title, items, cls) {
  return h('section', { class: 'ai-col tile ' + cls }, [h('h3', { class: 'tile-title', text: title }),
    items.length ? h('ol', { class: 'ai-hits' }, items) : h('p', { class: 'muted', text: 'No hits.' })]);
}

const maxOf = (xs) => xs.reduce((m, x) => (isNum(x) && x > m ? x : m), 0);

/**
 * Render the three columns FTS | Vector | Fused plus notes. Exported for tests. The "N hidden" note is
 * admin-only and only when the server sent filtered_count; truncated gives a neutral note.
 */
export function renderResults(resp, isAdmin = false) {
  const fts = sourceHits(resp, 'fts');
  const vec = sourceHits(resp, 'vector');
  const fused = arr(resp && resp.fused).filter((r) => r && typeof r === 'object');
  const mf = maxOf(fts.map((x) => x.score)); const mv = maxOf(vec.map((x) => x.score));
  const mu = maxOf(fused.map((x) => x.fused_score));
  const fc = isAdmin && resp && isInt(resp.filtered_count) && resp.filtered_count > 0 ? resp.filtered_count : 0;
  return h('div', {}, [
    fc ? h('p', { class: 'ai-hidden-note', role: 'status', text: fc + ' hidden by permissions' }) : null,
    resp && resp.truncated === true ? h('p', { class: 'ai-incomplete-note', role: 'status', text: INCOMPLETE }) : null,
    resp && typeof resp.embedder_label === 'string' ? h('p', { class: 'chip', text: resp.embedder_label }) : null,
    h('div', { class: 'ai-cols' }, [
      column('FTS', fts.map((x) => hitItem(x, x.rank, x.score, mf)), 'ai-col-fts'),
      column('Vector', vec.map((x) => hitItem(x, x.rank, x.score, mv)), 'ai-col-vector'),
      column('Fused', fused.map((r) => hitItem(r, r.fused_rank, r.fused_score, mu,
        h('div', { class: 'ai-arrows' }, ['fts', 'vector'].map((s) => {
          const c = rankChange(r, s);
          return h('span', { class: 'ai-arrow ai-' + c.dir, 'data-src': s, 'data-dir': c.dir, text: c.text });
        })))), 'ai-col-fused'),
    ]),
  ]);
}

function slider(label, min, max, step, value) {
  const input = h('input', { type: 'range', min: String(min), max: String(max), step: String(step), value: String(value), 'aria-label': label });
  const out = h('output', { text: String(value) });
  input.addEventListener('input', () => { out.textContent = String(input.value); });
  return { input, node: h('label', { class: 'ai-slider' }, [label + ' ', input, ' ', out]) };
}

/**
 * Render the playground. ctx: {req} (defaults to api.request). Returns {ready, run, controls}.
 * ready resolves after the index list loads; run() submits the current form (resolves when rendered).
 */
export function renderAi(root, info, ctx = {}) {
  const req = ctx.req || request;
  const status = h('p', { class: 'muted', role: 'status' });
  const results = h('div', { class: 'ai-results' });
  const picker = h('select', { 'aria-label': 'Index' });
  const query = h('textarea', { rows: '2', maxlength: String(LIMITS.MAX_QUERY_CHARS), 'aria-label': 'Query', placeholder: 'Ask something...' });
  const isAdmin = !!(info && info.is_admin);
  const vecBox = h('input', { type: 'text', class: 'ai-vector', 'aria-label': 'Query vector or document id',
    placeholder: 'vector e.g. [0.1, 0.2] or a document key (vector/hybrid)' });
  let mode = 'hybrid';
  const modeBtns = MODES.map((m) => h('button', { type: 'button', class: 'tab' + (m === mode ? ' active' : ''), text: m, 'aria-pressed': m === mode ? 'true' : 'false',
    on: { click: () => setMode(m) } }));
  function setMode(m) {
    if (!MODES.includes(m)) return;
    mode = m;
    for (const b of modeBtns) { const on = b.textContent === m; b.className = 'tab' + (on ? ' active' : ''); b.setAttribute('aria-pressed', on ? 'true' : 'false'); }
    hybridBox.hidden = m !== 'hybrid';
    vecBox.hidden = m === 'fts';
  }
  const k = slider('k', LIMITS.MIN_K, LIMITS.MAX_K, 1, LIMITS.DEFAULT_K);
  const wf = slider('FTS weight', 0, LIMITS.MAX_WEIGHT, 0.5, 1);
  const wv = slider('Vector weight', 0, LIMITS.MAX_WEIGHT, 0.5, 1);
  const rk = slider('rrf_k', LIMITS.MIN_RRF_K, LIMITS.MAX_RRF_K, 1, LIMITS.DEFAULT_RRF_K);
  const hybridBox = h('div', { class: 'ai-hybrid' }, [wf.node, wv.node, rk.node]);
  const controls = { picker, query, vector: vecBox, k: k.input, wf: wf.input, wv: wv.input, rk: rk.input, setMode };
  const form = h('form', { class: 'ai-form', on: { submit: (ev) => { if (ev && ev.preventDefault) ev.preventDefault(); return run(); } } }, [
    h('label', {}, ['Index ', picker]),
    h('div', { class: 'ai-modes', role: 'group', 'aria-label': 'Mode' }, modeBtns),
    query, vecBox, k.node, hybridBox,
    h('button', { type: 'submit', text: 'Retrieve' }),
  ]);
  const chunk = h('section', { class: 'tile ai-chunk' }, [h('h3', { class: 'tile-title', text: 'Chunking preview' }),
    h('p', { class: 'muted', text: CHUNKING_LATER + '.' })]);
  mount(root, [h('section', { class: 'content ai' }, [
    h('h2', { text: 'RAG playground' }),
    h('p', { class: 'muted', text: 'Read-only. Retrieval runs with your own permissions.' }),
    form, status, results, chunk,
  ])]);

  async function run() {
    const v = validateRequest({ index: picker.value, query: query.value, k: Number(k.input.value), mode, vector: vecBox.value,
      weights: { fts: Number(wf.input.value), vector: Number(wv.input.value) }, rrf_k: Number(rk.input.value) });
    if (!v.ok) { status.textContent = v.error; return false; }
    status.textContent = 'Retrieving...';
    try {
      const resp = await req('POST', AI_PATHS.retrieve, v.body);
      if (resp && resp.available === false) {
        status.textContent = 'Retrieval is not available' + (resp.reason ? ': ' + cellText(resp.reason) : '') + '.';
        mount(results, []);
        return false;
      }
      status.textContent = '';
      mount(results, [renderResults(resp, isAdmin)]);
      return true;
    } catch (err) {
      status.textContent = '';
      mount(results, [err && err.status === 404 ? h('p', { class: 'placeholder', role: 'status', text: 'Retrieval failed: ' + INDEX_MISSING + '.' }) : errorPanel(err)]);
      return false;
    }
  }

  const ready = (async () => {
    try {
      const d = await req('GET', AI_PATHS.indexes);
      if (d && d.available === false) { status.textContent = 'AI indexes are not available' + (d.reason ? ': ' + cellText(d.reason) : '') + '.'; return; }
      const idx = arr(d && d.indexes).filter((x) => x && typeof x.name === 'string');
      mount(picker, idx.map((x) => h('option', { value: x.name, text: x.name + (x.fts ? ' [fts]' : '') + (x.vector ? ' [vector' + (isInt(x.dim) ? ' ' + x.dim : '') + ']' : '') + (isInt(x.count) ? ' (' + x.count + ')' : '') })));
      if (d && typeof d.reason === 'string') status.textContent = 'Note: ' + cellText(d.reason) + '.';
      if (idx.length) picker.value = idx[0].name;
      else status.textContent = 'No search indexes visible to you.';
    } catch (err) {
      mount(results, [err && err.status === 404 ? h('p', { class: 'placeholder', role: 'status', text: 'AI playground ' + NOT_AVAILABLE + '.' }) : errorPanel(err)]);
    }
  })();
  return { ready, run, controls };
}
