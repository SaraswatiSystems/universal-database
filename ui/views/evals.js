// Retrieval evals page (UI2-7e), route #/evals. Case editor, run, per-case table, trend chart, compare runs.
// Backend routes (UI2-7d) are pending UI2-A, so this page FEATURE-GATES: without /ui-api/info
// features.evals it shows a "not available" state and makes no request. A 404 from any route also
// renders "not available". Provisional shapes (from ui_evals.evaluate):
//   GET  /ui-api/ai/evals -> {evals:[eval_set asset {id, name, version, body:{cases, k, description}}]}
//   POST /ui-api/ai/evals body {cases, k, description} -> {id, ...}
//   POST /ui-api/ai/evals/<id>/run body {index} -> eval_run asset {id, name, version, body:{at, k, metrics, cases, unknown_ids}}
//   GET  /ui-api/ai/evals/<id>/runs -> {runs:[eval_run asset]}
// Run ids come from the asset wrapper (unwrapAsset), never from the eval_run body.
// Runs execute as the VIEWER; unknown ids are reported as unknown, never as misses.
import { h, svg, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';
import { EVAL_PATHS, LIMITS, METRICS, METRIC_LABELS, evalsAvailable, parseIds, parseGrades, validateEvalSet,
  fmtMetric, sortRuns, unwrapAsset, trendSeries, compareRuns } from '../evals.js';

export const NOT_AVAILABLE = 'Retrieval evals are not available on this server.';
const arr = (v) => (Array.isArray(v) ? v : []);
const COLORS = { recall_at_k: '#0072B2', mrr: '#E69F00', ndcg_at_k: '#009E73' };

/** Trend chart (SVG via svg()); one polyline per metric, y in [0, 1]. Exported for tests. */
export function renderTrend(runs) {
  const s = trendSeries(runs);
  const n = sortRuns(runs).length;
  if (n < 1) return h('p', { class: 'muted', text: 'No runs yet.' });
  const W = 320; const H = 120; const P = 10;
  const x = (i) => P + (n === 1 ? (W - 2 * P) / 2 : (i * (W - 2 * P)) / (n - 1));
  const y = (v) => H - P - v * (H - 2 * P);
  const kids = [svg('rect', { class: 'evals-trend-bg', x: 0, y: 0, width: W, height: H, fill: 'none' })];
  for (const m of METRICS) {
    const pts = s[m].filter((p) => p.y !== null);
    if (pts.length > 1) kids.push(svg('polyline', { class: 'evals-line evals-' + m, fill: 'none', stroke: COLORS[m], 'stroke-width': 2,
      points: pts.map((p) => x(p.x).toFixed(1) + ',' + y(p.y).toFixed(1)).join(' ') }));
    for (const p of pts) kids.push(svg('circle', { class: 'evals-pt evals-' + m, cx: x(p.x).toFixed(1), cy: y(p.y).toFixed(1), r: 3, fill: COLORS[m] }));
  }
  return h('div', { class: 'evals-trend' }, [
    svg('svg', { viewBox: '0 0 ' + W + ' ' + H, width: String(W), height: String(H), role: 'img', 'aria-label': 'metric trend across ' + n + ' runs' }, kids),
    h('p', { class: 'muted' }, METRICS.map((m) => h('span', { class: 'evals-legend', 'data-metric': m, text: METRIC_LABELS[m] + ' ' }))),
  ]);
}

/** Per-case table of one run. Exported for tests. */
export function renderRun(run) {
  const m = (run && run.metrics) || {};
  const unk = arr(run && run.unknown_ids);
  return h('div', { class: 'evals-run' }, [
    h('p', {}, METRICS.map((k) => h('span', { class: 'chip', text: METRIC_LABELS[k] + ' ' + fmtMetric(m[k]) + ' ' }))),
    m.unknown_only_cases ? h('p', { class: 'muted', text: m.unknown_only_cases + ' case(s) had only unknown ids and were not scored.' }) : null,
    unk.length ? h('p', { class: 'muted', text: 'Unknown ids (never returned to you): ' + unk.map(cellText).join(', ') + (m.unknown_ids_truncated ? ' …' : '') }) : null,
    h('table', { class: 'grid' }, [
      h('thead', {}, [h('tr', {}, ['#', 'Recall@k', 'MRR', 'nDCG@k', 'Unknown', 'Retrieved'].map((t) => h('th', { text: t })))]),
      h('tbody', {}, arr(run && run.cases).filter((c) => c && typeof c === 'object').map((c) => h('tr', { class: c.unknown_only ? 'muted' : '' }, [
        h('td', { text: String(Number.isInteger(c.index) ? c.index + 1 : '?') }),
        h('td', { text: fmtMetric(c.recall_at_k) }), h('td', { text: fmtMetric(c.mrr) }), h('td', { text: fmtMetric(c.ndcg_at_k) }),
        h('td', { text: c.unknown_only ? 'all' : String(c.unknown_count ?? 0) }),
        h('td', { text: arr(c.retrieved).map(cellText).join(', ') }),
      ]))),
    ]),
  ]);
}

/** Compare table of two runs (a = baseline). Exported for tests. */
export function renderCompare(a, b) {
  const c = compareRuns(a, b);
  const sign = (d) => (d === null ? '–' : (d > 0 ? '+' : '') + d.toFixed(3));
  return h('div', { class: 'evals-compare' }, [
    h('table', { class: 'grid' }, [
      h('thead', {}, [h('tr', {}, ['Metric', 'A', 'B', 'Δ'].map((t) => h('th', { text: t })))]),
      h('tbody', {}, c.metrics.map((r) => h('tr', {}, [h('td', { text: METRIC_LABELS[r.metric] }), h('td', { text: fmtMetric(r.a) }),
        h('td', { text: fmtMetric(r.b) }), h('td', { text: sign(r.delta) })]))),
    ]),
    h('table', { class: 'grid' }, [
      h('thead', {}, [h('tr', {}, ['Case', 'Recall A', 'Recall B', 'Δ'].map((t) => h('th', { text: t })))]),
      h('tbody', {}, c.cases.map((r) => h('tr', { 'data-dir': r.dir }, [h('td', { text: String(r.index + 1) }),
        h('td', { text: fmtMetric(r.a) }), h('td', { text: fmtMetric(r.b) }), h('td', { text: sign(r.delta) })]))),
    ]),
  ]);
}

/**
 * Render the page. ctx: {req} (defaults to api.request). Returns {ready, controls, addCase, save, run, compare}.
 */
export function renderEvals(root, info, ctx = {}) {
  const req = ctx.req || request;
  if (!evalsAvailable(info)) {
    mount(root, [h('section', { class: 'content evals' }, [h('h2', { text: 'Retrieval evals' }),
      h('p', { class: 'placeholder', role: 'status', text: NOT_AVAILABLE })])]);
    return { ready: Promise.resolve(), available: false };
  }
  const status = h('p', { class: 'muted', role: 'status' });
  const setPick = h('select', { 'aria-label': 'Eval set' });
  const indexBox = h('input', { type: 'text', 'aria-label': 'Index', placeholder: 'index name' });
  const desc = h('input', { type: 'text', 'aria-label': 'Description', maxlength: String(LIMITS.MAX_DESCRIPTION_CHARS), placeholder: 'description' });
  const kBox = h('input', { type: 'number', min: String(LIMITS.MIN_K), max: String(LIMITS.MAX_K), value: String(LIMITS.DEFAULT_K), 'aria-label': 'k' });
  const caseList = h('tbody', {});
  const rows = [];
  const runOut = h('div', { class: 'evals-run-out' });
  const trendOut = h('div', {});
  const cmpA = h('select', { 'aria-label': 'Run A' }); const cmpB = h('select', { 'aria-label': 'Run B' });
  const cmpOut = h('div', {});
  let sets = []; let runs = [];

  function addCase(c = {}) {
    if (rows.length >= LIMITS.MAX_CASES) { status.textContent = 'At most ' + LIMITS.MAX_CASES + ' cases.'; return null; }
    const r = { query: h('input', { type: 'text', 'aria-label': 'Query', value: c.query || '' }),
      ids: h('input', { type: 'text', 'aria-label': 'Relevant ids', value: arr(c.relevant_ids).join(', ') }),
      grades: h('input', { type: 'text', 'aria-label': 'Grades', value: c.grades && c.grades.some((g) => g !== 1) ? c.grades.join(', ') : '' }),
      vector: Array.isArray(c.vector) ? c.vector : null };
    r.tr = h('tr', {}, [h('td', {}, [r.query]), h('td', {}, [r.ids]), h('td', {}, [r.grades]),
      h('td', {}, [h('button', { type: 'button', text: 'Remove', on: { click: () => { rows.splice(rows.indexOf(r), 1); r.tr.parentNode && r.tr.parentNode.removeChild(r.tr); } } })])]);
    rows.push(r); caseList.appendChild(r.tr);
    return r;
  }

  function loadSet(id) {
    rows.length = 0; mount(caseList, []);
    const s = sets.find((x) => String(x.id) === String(id));
    if (!s) { addCase(); return; }
    desc.value = typeof s.description === 'string' ? s.description : '';
    kBox.value = String(Number.isInteger(s.k) ? s.k : LIMITS.DEFAULT_K);
    for (const c of arr(s.cases)) addCase(c);
    if (!rows.length) addCase();
  }

  function formBody() {
    return validateEvalSet({ k: Number(kBox.value), description: desc.value,
      cases: rows.map((r) => { const c = { query: r.query.value, relevant_ids: parseIds(r.ids.value) };
        const g = parseGrades(r.grades.value); if (g) c.grades = g; if (r.vector) c.vector = r.vector; return c; }) });
  }

  const handle = (err) => {
    status.textContent = '';
    if (err && err.status === 404) mount(runOut, [h('p', { class: 'placeholder', role: 'status', text: NOT_AVAILABLE })]);
    else mount(runOut, [errorPanel(err)]);
  };

  async function save() {
    const v = formBody();
    if (!v.ok) { status.textContent = v.error; return false; }
    try {
      const d = await req('POST', EVAL_PATHS.create, v.body);
      status.textContent = 'Saved.';
      await loadSets(d && d.id);
      return true;
    } catch (err) { handle(err); return false; }
  }

  function showRuns() {
    const rs = sortRuns(runs);
    mount(trendOut, [renderTrend(rs)]);
    const opts = () => rs.map((r, i) => h('option', { value: String(i), text: '#' + (i + 1) + ' ' + cellText(r.at ?? '') }));
    mount(cmpA, opts()); mount(cmpB, opts());
    if (rs.length > 1) { cmpA.value = String(rs.length - 2); cmpB.value = String(rs.length - 1); }
  }

  async function loadRuns() {
    runs = [];
    if (!setPick.value) { showRuns(); return; }
    try { const d = await req('GET', EVAL_PATHS.runs(setPick.value)); runs = arr(d && d.runs).map(unwrapAsset).filter(Boolean); } catch (err) { handle(err); }
    showRuns();
  }

  async function run() {
    if (!setPick.value) { status.textContent = 'Save the eval set first.'; return false; }
    if (!indexBox.value.trim()) { status.textContent = 'pick an index'; return false; }
    status.textContent = 'Running...';
    try {
      const d = await req('POST', EVAL_PATHS.run(setPick.value), { index: indexBox.value.trim() });
      if (d && d.available === false) { status.textContent = 'Run not available' + (d.reason ? ': ' + cellText(d.reason) : '') + '.'; return false; }
      status.textContent = '';
      const runRec = unwrapAsset(d);
      mount(runOut, [renderRun(runRec)]);
      runs = runs.concat([runRec]); showRuns();
      return true;
    } catch (err) { handle(err); return false; }
  }

  function compare() {
    const rs = sortRuns(runs);
    const a = rs[Number(cmpA.value)]; const b = rs[Number(cmpB.value)];
    if (!a || !b) { mount(cmpOut, [h('p', { class: 'muted', text: 'Pick two runs.' })]); return false; }
    mount(cmpOut, [renderCompare(a, b)]);
    return true;
  }

  async function loadSets(selectId) {
    try {
      const d = await req('GET', EVAL_PATHS.list);
      if (d && d.available === false) { status.textContent = NOT_AVAILABLE; return; }
      sets = arr(d && d.evals).map(unwrapAsset).filter((s) => s && (typeof s.id === 'string' || Number.isInteger(s.id)));
      mount(setPick, [h('option', { value: '', text: '(new set)' }), ...sets.map((s) => h('option', { value: String(s.id),
        text: cellText(s.name || s.description || s.id) }))]);
      setPick.value = selectId != null && sets.some((s) => String(s.id) === String(selectId)) ? String(selectId) : (sets[0] ? String(sets[0].id) : '');
      loadSet(setPick.value);
      await loadRuns();
    } catch (err) { handle(err); }
  }

  setPick.addEventListener('change', () => { loadSet(setPick.value); loadRuns(); });
  mount(root, [h('section', { class: 'content evals' }, [
    h('h2', { text: 'Retrieval evals' }),
    h('p', { class: 'muted', text: 'Runs use your own permissions. Ids never returned to you count as unknown, not as misses.' }),
    h('div', { class: 'evals-head' }, [h('label', {}, ['Eval set ', setPick]), ' ', h('label', {}, ['Index ', indexBox]), ' ',
      h('label', {}, ['k ', kBox])]),
    desc,
    h('table', { class: 'grid evals-cases' }, [h('thead', {}, [h('tr', {}, ['Query', 'Relevant ids', 'Grades (optional)', ''].map((t) => h('th', { text: t })))]), caseList]),
    h('div', {}, [h('button', { type: 'button', text: 'Add case', on: { click: () => addCase() } }), ' ',
      h('button', { type: 'button', text: 'Save set', on: { click: () => save() } }), ' ',
      h('button', { type: 'button', text: 'Run', on: { click: () => run() } })]),
    status, runOut,
    h('h3', { text: 'Trend' }), trendOut,
    h('h3', { text: 'Compare runs' }),
    h('div', {}, [h('label', {}, ['A ', cmpA]), ' ', h('label', {}, ['B ', cmpB]), ' ',
      h('button', { type: 'button', text: 'Compare', on: { click: () => compare() } })]), cmpOut,
  ])]);
  const ready = loadSets();
  return { ready, available: true, addCase, save, run, compare,
    controls: { setPick, indexBox, desc, kBox, cmpA, cmpB, rows } };
}
