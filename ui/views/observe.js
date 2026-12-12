// Observe workspace page (UI2-4g): overview cards (4a), sparklines from the
// series ring buffer via a `since` cursor (4b), slow queries / traces (4c) and
// alerts with ack/resolve (4d), an ad hoc SLO panel (4f route) and the structured rule builder (4e). Panels whose endpoint is not on this server
// (404) say so. Plain-language mode for director/BA personas, detailed for SRE.
// All server strings are rendered as text (render.js); sparklines use svg().
import { h, svg, mount, cellText } from '../render.js';
import { request } from '../api.js';
import { formatNumber } from '../chart.js';
import { createPoller } from '../poll.js';
import { getPersona } from '../personas.js';

export const NOT_AVAILABLE = 'not available on this server';
export const SERIES_MAX = 720;

const REASONS = {
  analytics_disabled: 'analytics is not enabled on this engine',
  mvcc_disabled: 'MVCC is not enabled on this engine',
  cache_disabled: 'the cache is not enabled on this engine',
  feature_disabled: 'feature not enabled',
  unavailable: 'unavailable',
  error: 'could not be read',
};

/** Human text for a section's `reason` code (unknown codes are shown as text). */
export function reasonText(reason) {
  const r = String(reason === undefined || reason === null ? 'unavailable' : reason);
  return Object.prototype.hasOwnProperty.call(REASONS, r) ? REASONS[r] : r;
}

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const sec = (ov, k) => (ov && ov[k] && typeof ov[k] === 'object' ? ov[k] : null);
const avail = (s) => !!(s && s.available !== false);
const fmt = (v, d = 2) => (isNum(v) ? (Math.abs(v) >= 100 ? formatNumber(Math.round(v)) : String(Number(v.toFixed(d)))) : 'n/a');
const ms = (v) => (isNum(v) ? fmt(v) + ' ms' : 'n/a');
const pct = (v, d = 1) => (isNum(v) ? String(Number(v.toFixed(d))) + '%' : 'n/a');
const mins = (s, dflt) => {
  const w = isNum(s && s.window_s) ? s.window_s : (isNum(s && s.window_covered_s) ? s.window_covered_s : dflt);
  return w % 60 === 0 ? (w / 60) + ' min' : w + ' s';
};

/** Cache hit rate (percent) from cache_stats scalars, or null. */
export function cacheHitRate(cache) {
  if (!cache) return null;
  for (const k of ['hit_rate', 'hit_ratio']) {
    if (isNum(cache[k])) return cache[k] <= 1 ? cache[k] * 100 : cache[k];
  }
  const hits = cache.hits; const misses = cache.misses;
  if (isNum(hits) && isNum(misses) && hits + misses > 0) return (hits / (hits + misses)) * 100;
  return null;
}

const HEALTH_PLAIN = { HEALTHY: 'Healthy', DEGRADED: 'Degraded', WARNING: 'Needs attention', UNHEALTHY: 'Unhealthy', CRITICAL: 'Critical', UNKNOWN: 'Status unknown' };

/** One-line plain summary, e.g. "Healthy, 99.9% success in last 5 min". */
export function plainSummary(ov) {
  const h0 = sec(ov, 'health');
  const er = sec(ov, 'error_rate_pct');
  const status = avail(h0) ? (HEALTH_PLAIN[String(h0.status || 'UNKNOWN').toUpperCase()] || 'Status unknown') : 'Health not reported';
  if (avail(er) && isNum(er.pct)) {
    const ok = Math.max(0, Math.min(100, 100 - er.pct));
    return status + ', ' + pct(ok) + ' success in last ' + mins(er, 300);
  }
  return status;
}

/**
 * Overview cards: [{id, title, available, text, lines}] for mode 'plain' or 'detailed'.
 * A section with available:false gives text "not available: <reason>".
 */
export function overviewCards(ov, mode) {
  const plain = mode === 'plain';
  const out = [];
  const add = (id, title, s, textFn, linesFn) => {
    if (!avail(s)) { out.push({ id, title, available: false, text: 'not available: ' + reasonText(s && s.reason), lines: [] }); return; }
    out.push({ id, title, available: true, text: textFn(s), lines: linesFn ? linesFn(s) : [] });
  };
  add('health', 'Health', sec(ov, 'health'), (s) => (plain ? plainSummary(ov) : 'status ' + cellText(s.status || 'UNKNOWN')));
  add('qps', plain ? 'Activity' : 'Throughput', sec(ov, 'throughput_qps'),
    (s) => (plain ? 'About ' + fmt(s.qps, 1) + ' requests per second' : 'qps ' + fmt(s.qps) + ' (' + mins(s, 60) + ' window)'));
  add('errors', plain ? 'Success' : 'Error rate', sec(ov, 'error_rate_pct'),
    (s) => (plain ? (isNum(s.pct) ? pct(100 - s.pct) + ' of requests succeeded' : 'No data yet')
      : 'errors ' + pct(s.pct, 3) + ' (' + mins(s, 300) + ' window)'));
  add('latency', plain ? 'Speed' : 'Latency', sec(ov, 'latency'),
    (s) => (plain ? (isNum(s.p50) ? 'Typical response ' + ms(s.p50) + (isNum(s.p99) ? '; slowest 1% under ' + ms(s.p99) : '') : 'No data yet')
      : 'p50 ' + ms(s.p50) + ' · p95 ' + ms(s.p95) + ' · p99 ' + ms(s.p99)));
  add('cache', 'Cache', sec(ov, 'cache'), (s) => {
    const r = cacheHitRate(s);
    return plain ? (r === null ? 'No cache data yet' : pct(r, 0) + ' of reads served from cache') : 'hit rate ' + (r === null ? 'n/a' : pct(r));
  }, (s) => (plain ? [] : scalarLines(s)));
  add('mvcc', 'MVCC', sec(ov, 'mvcc'), () => (plain ? 'Snapshot reads are on' : 'snapshot reads enabled'), (s) => (plain ? [] : scalarLines(s)));
  return out;
}

function scalarLines(s) {
  return Object.keys(s).filter((k) => k !== 'available' && (isNum(s[k]) || typeof s[k] === 'boolean'))
    .map((k) => k + ': ' + cellText(s[k]));
}

/** Merge a /series response into a buffer (reset clears it); keeps the last SERIES_MAX samples. */
export function mergeSeries(buf, resp) {
  let out = resp && resp.reset ? [] : (Array.isArray(buf) ? buf.slice() : []);
  const samples = resp && Array.isArray(resp.samples) ? resp.samples : [];
  const last = out.length ? out[out.length - 1].seq : -Infinity;
  for (const s of samples) if (s && isNum(s.seq) && s.seq > last) out.push(s);
  if (out.length > SERIES_MAX) out = out.slice(out.length - SERIES_MAX);
  return out;
}

/** Sparkline points string for numeric values in a w x h box ('' if < 2 points). */
export function sparkPoints(values, w = 120, hgt = 28) {
  const v = values.filter(isNum);
  if (v.length < 2) return '';
  const min = Math.min(...v); const max = Math.max(...v);
  const span = max - min || 1;
  return v.map((y, i) => (i * (w / (v.length - 1))).toFixed(1) + ',' + (hgt - 2 - ((y - min) / span) * (hgt - 4)).toFixed(1)).join(' ');
}

function sparkline(label, values) {
  const pts = sparkPoints(values);
  const lastV = values.filter(isNum).slice(-1)[0];
  return h('div', { class: 'spark' }, [
    h('span', { class: 'muted', text: label + ' ' + (lastV === undefined ? 'n/a' : fmt(lastV)) }),
    pts ? svg('svg', { viewBox: '0 0 120 28', width: '120', height: '28', role: 'img', 'aria-label': label + ' trend' },
      [svg('polyline', { points: pts, fill: 'none', stroke: 'currentColor', 'stroke-width': '1.5' })])
      : h('span', { class: 'muted', text: ' (collecting)' }),
  ]);
}

/** Generic table of objects; every value is text. cols default to the union of keys (max 8). */
export function objTable(rows, cols) {
  const list = Array.isArray(rows) ? rows.filter((r) => r && typeof r === 'object') : [];
  if (!list.length) return h('p', { class: 'muted', text: 'Nothing to show.' });
  const keys = cols || [...new Set(list.flatMap((r) => Object.keys(r)))].slice(0, 8);
  return h('table', { class: 'meta-table' }, [
    h('thead', {}, [h('tr', {}, keys.map((k) => h('th', { text: k })))]),
    h('tbody', {}, list.map((r) => h('tr', {}, keys.map((k) => h('td', { text: cellText(r[k]).slice(0, 500) }))))),
  ]);
}

/** Text for a failed panel load. 404 -> not available; 403 -> admin only. */
export function panelError(title, err) {
  const st = err && err.status;
  if (st === 404) return title + ': ' + NOT_AVAILABLE;
  if (st === 403) return title + ': admin only';
  return title + ': ' + cellText((err && err.message) || 'request failed');
}


// ---- Alert rules (UI2-4d/4e). Mirrors the gateway contract; the server re-checks all. ----
export const RULE_NAME_RE = /^[A-Za-z0-9_.-]{1,64}$/;
export const RULE_OPS = [['gt', '>'], ['gte', '≥'], ['lt', '<'], ['lte', '≤'], ['eq', '=']];
export const RULE_SEVERITIES = ['INFO', 'WARNING', 'ERROR', 'CRITICAL'];
const OP_LABEL = Object.fromEntries(RULE_OPS);
const has = (o, k) => Object.prototype.hasOwnProperty.call(o, k);

/**
 * Metric names for the rule builder. ASSUMPTION: GET /ui-api/observe/metrics-list returns
 * {metrics:[...]} or [...] (strings or {name}); if absent (any error) fall back to the metric
 * names of the existing rules. Non-strings and duplicates are dropped; result sorted.
 */
export function metricNames(listResp, rules) {
  const out = new Set();
  const add = (m) => {
    const n = m && typeof m === 'object' ? m.name : m;
    if (typeof n === 'string' && n.length && n.length <= 256) out.add(n);
  };
  const lst = Array.isArray(listResp) ? listResp : (listResp && Array.isArray(listResp.metrics) ? listResp.metrics : []);
  lst.forEach(add);
  if (Array.isArray(rules)) rules.forEach((r) => add(r && r.metric));
  return [...out].sort();
}

/**
 * Validate builder input {name, metric, op, threshold (string|number), severity} against the
 * contract. Returns {ok, errors:{field:msg}, body} where body is exactly
 * {name, metric, op, threshold, severity} (no other fields) when ok.
 */
export function validateRule(input, metrics) {
  const i = input || {};
  const errors = {};
  const name = typeof i.name === 'string' ? i.name : '';
  if (!RULE_NAME_RE.test(name)) errors.name = 'Name: 1-64 characters, letters, digits, _ . - only';
  const metric = typeof i.metric === 'string' ? i.metric : '';
  if (!metric || (Array.isArray(metrics) && !metrics.includes(metric))) errors.metric = 'Choose a metric from the list';
  const op = typeof i.op === 'string' ? i.op : '';
  if (!has(OP_LABEL, op)) errors.op = 'Choose a comparison';
  const raw = i.threshold;
  const threshold = typeof raw === 'number' ? raw : (typeof raw === 'string' && raw.trim() !== '' ? Number(raw.trim()) : NaN);
  if (!Number.isFinite(threshold)) errors.threshold = 'Threshold must be a finite number';
  const severity = typeof i.severity === 'string' ? i.severity : '';
  if (!RULE_SEVERITIES.includes(severity)) errors.severity = 'Choose a severity';
  const ok = Object.keys(errors).length === 0;
  return { ok, errors, body: ok ? { name, metric, op, threshold, severity } : null };
}

/** Plain-language rule text, e.g. "Alert ERROR when p99_latency_ms ≥ 250". */
export function rulePreview(r) {
  const x = r || {};
  const op = has(OP_LABEL, String(x.op)) ? OP_LABEL[String(x.op)] : (x.op === undefined ? '?' : cellText(x.op));
  const thr = typeof x.threshold === 'number' ? x.threshold : (x.threshold === undefined || x.threshold === '' ? '?' : Number(x.threshold));
  return 'Alert ' + cellText(x.severity || '?') + ' when ' + cellText(x.metric || '?') + ' ' + op + ' '
    + (typeof thr === 'number' && Number.isFinite(thr) ? String(thr) : '?');
}

/** True only if the typed text exactly equals the rule name (no trimming). */
export function deleteConfirmOk(ruleName, typed) {
  return typeof ruleName === 'string' && ruleName.length > 0 && typed === ruleName;
}

/** URL for a rule delete. */
export function ruleDeletePath(name) {
  return '/ui-api/observe/alerts/rules/' + encodeURIComponent(String(name));
}


// ---- SLO panel (UI2-4g over UI2-4f POST /ui-api/observe/slo). Select/number inputs only. ----
export const SLO_WINDOWS = ['1h', '24h', '7d'];
export const SLO_SLIS = [['availability', 'Availability (requests without errors)'], ['latency', 'Latency (requests under a threshold)']];
// Non-admin allow-lists mirror the gateway (_SLO_NONADMIN_*, ui_observe.LAT_BUCKETS finite edges).
export const SLO_OBJECTIVES_NONADMIN = { availability: [0.9, 0.95, 0.99, 0.995], latency: [0.9, 0.95] };
export const SLO_OBJECTIVES_ADMIN = { availability: [0.9, 0.95, 0.99, 0.995, 0.999, 0.9999], latency: [0.5, 0.75, 0.9, 0.95, 0.98] };
export const SLO_LATENCY_EDGES = [1, 10, 100, 1000];
const SLO_STATUS = { ok: 'Within budget', burning: 'Burning budget fast', exhausted: 'Budget exhausted', insufficient_history: 'Not enough history yet for this window' };

/**
 * Validate SLO form input {sli, objective, window, latency_ms} (strings or numbers).
 * Returns {ok, errors, body}; body is exactly {slo: {sli, objective, window[, latency_ms]}}
 * (no description or other free text is ever sent).
 */
export function validateSlo(input, isAdmin) {
  const i = input || {};
  const errors = {};
  const sli = SLO_SLIS.some(([v]) => v === i.sli) ? i.sli : '';
  if (!sli) errors.sli = 'Choose what to measure';
  const num = (x) => (typeof x === 'number' ? x : (typeof x === 'string' && x.trim() !== '' ? Number(x.trim()) : NaN));
  const objective = num(i.objective);
  const objs = (isAdmin ? SLO_OBJECTIVES_ADMIN : SLO_OBJECTIVES_NONADMIN)[sli || 'availability'];
  if (!objs.includes(objective)) errors.objective = 'Choose a target from the list';
  const window = SLO_WINDOWS.includes(i.window) ? i.window : '';
  if (!window) errors.window = 'Choose a window';
  const slo = { sli, objective, window };
  if (sli === 'latency') {
    const lat = num(i.latency_ms);
    const okLat = isAdmin ? (Number.isFinite(lat) && lat > 0 && lat <= 3600000) : SLO_LATENCY_EDGES.includes(lat);
    if (!okLat) errors.latency_ms = isAdmin ? 'Threshold must be a number of ms in (0, 3600000]' : 'Choose a threshold from the list';
    slo.latency_ms = lat;
  }
  const ok = Object.keys(errors).length === 0;
  return { ok, errors, body: ok ? { slo } : null };
}

/** Lines describing an SLO result; coarse (non-admin) values are marked approximate. */
export function sloLines(res) {
  const r = res && typeof res === 'object' ? res : {};
  const coarse = r.coarse === true;
  const approx = coarse ? ' (approximate, at least)' : '';
  const st = String(r.status);
  const out = [{ k: 'status', text: 'Status: ' + (has(SLO_STATUS, st) ? SLO_STATUS[st] : cellText(r.status)) }];
  out.push({ k: 'sli', text: 'Measured: ' + (isNum(r.sli_value) ? pct(r.sli_value * 100, coarse ? 0 : 3) + approx : 'no requests in window') });
  out.push({ k: 'remaining', text: 'Budget remaining: ' + (isNum(r.budget_remaining_pct) ? pct(r.budget_remaining_pct, coarse ? 0 : 1) + approx : 'n/a') });
  if (isNum(r.budget_total)) out.push({ k: 'total', text: 'Budget (bad requests allowed): ' + fmt(r.budget_total) });
  const burn = coarse ? (r.burn_rate_bucket ? 'in range ' + cellText(r.burn_rate_bucket) + ' (approximate)' : 'n/a')
    : (isNum(r.burn_rate) ? fmt(r.burn_rate) + 'x' : (r.burn_rate === null ? 'n/a' : cellText(r.burn_rate)));
  out.push({ k: 'burn', text: 'Burn rate: ' + burn });
  if (r.burn_alert && r.burn_alert !== 'none') out.push({ k: 'alert', text: 'Burn alert: ' + cellText(r.burn_alert) });
  out.push({ k: 'covered', text: 'History covered: ' + (isNum(r.window_covered_s) ? mins(r, 0) : 'n/a') + (coarse && isNum(r.window_covered_s) ? ' (rounded down)' : '') });
  if (coarse) out.push({ k: 'coarse', text: 'Approximate figures: values are rounded down to coarse steps for non-admin viewers.' });
  return out;
}

/** Text for a failed SLO evaluation (429 rate limit, 400 validation, others). */
export function sloError(err) {
  const st = err && err.status;
  if (st === 429) return 'Too many SLO checks; wait a minute and try again.';
  if (st === 400) return 'The server rejected these settings: ' + cellText((err && err.message) || 'invalid');
  return panelError('SLO', err);
}

// Live pollers of the mounted page; stopped on re-render, route change and logout.
let pollers = [];

/** Stop every observe poller (app.js calls this on route change and logout). */
export function stopObserve() {
  for (const p of pollers) p.stop('left');
  pollers = [];
}

const pickList = (d, keys) => {
  if (Array.isArray(d)) return d;
  for (const k of keys) if (d && Array.isArray(d[k])) return d[k];
  return [];
};

/**
 * Render the Observe page. ctx: {persona, mode ('plain'|'detailed'), req (request fn),
 * clock, doc, generation} (the last four for tests).
 */
export function renderObserve(root, info, ctx = {}) {
  stopObserve();
  const req = ctx.req || request;
  const p = getPersona(ctx.persona);
  let mode = ctx.mode || (p.defaults && p.defaults.detail === 'plain' ? 'plain' : 'detailed');
  let lastOv = null;
  let series = [];
  const isAdmin = !!(info && info.is_admin);

  const summary = h('p', { class: 'observe-summary' });
  const cardsBox = h('div', { class: 'cards' }, [h('p', { class: 'muted', text: 'Loading...' })]);
  const stamp = h('span', { class: 'muted' });
  const sparkBox = h('div', { class: 'sparks' }, [h('p', { class: 'muted', text: 'Loading...' })]);
  const slowBox = h('div');
  const traceBox = h('div');
  const alertBox = h('div');
  const modeBtn = h('button', { type: 'button' });

  function drawOverview() {
    if (!lastOv) return;
    summary.textContent = plainSummary(lastOv);
    mount(cardsBox, overviewCards(lastOv, mode).map((c) => h('section', { class: 'card' + (c.available ? '' : ' card-off'), 'data-card': c.id }, [
      h('h3', { text: c.title }),
      h('p', { text: c.text }),
      ...c.lines.map((l) => h('div', { class: 'muted', text: l })),
    ])));
  }
  function drawSeries() {
    const col = (k) => series.map((s) => s[k]);
    mount(sparkBox, [
      sparkline(mode === 'plain' ? 'Requests/s' : 'qps', col('qps')),
      sparkline(mode === 'plain' ? 'Errors %' : 'err %', col('err_pct')),
      sparkline('p95 ms', col('p95')),
      mode === 'plain' ? null : sparkline('p99 ms', col('p99')),
    ]);
  }
  function setMode(m) {
    mode = m;
    modeBtn.textContent = mode === 'plain' ? 'Show details' : 'Plain language';
    drawOverview();
    if (series.length) drawSeries();
  }
  modeBtn.addEventListener('click', () => setMode(mode === 'plain' ? 'detailed' : 'plain'));

  async function loadSlow() {
    try {
      const d = await req('GET', '/ui-api/observe/slow?limit=20');
      mount(slowBox, [objTable(pickList(d, ['queries', 'slow_queries', 'items']))]);
    } catch (e) { mount(slowBox, [h('p', { class: 'muted', text: panelError('Slow queries', e) })]); }
  }
  async function loadTraces() {
    try {
      const d = await req('GET', '/ui-api/observe/traces?limit=50');
      mount(traceBox, [objTable(pickList(d, ['traces', 'spans', 'items']))]);
    } catch (e) { mount(traceBox, [h('p', { class: 'muted', text: panelError('Traces', e) })]); }
  }
  async function alertAction(id, action) {
    try {
      await req('POST', '/ui-api/observe/alerts/' + encodeURIComponent(String(id)) + '/' + action, {});
    } catch (e) { mount(alertBox, [h('p', { class: 'muted', text: panelError('Alerts', e) })]); return; }
    loadAlerts();
  }
  const ruleMsg = h('p', { class: 'muted', role: 'status' });
  function ruleRows(rules) {
    const list = rules.filter((r) => r && typeof r === 'object');
    if (!list.length) return h('p', { class: 'muted', text: 'No alert rules.' });
    return h('ul', { class: 'alert-rules' }, list.map((r) => {
      const li = h('li', {}, [h('span', { text: rulePreview(r) + (r.name !== undefined ? ' (' + cellText(r.name) + ')' : '') })]);
      if (isAdmin && typeof r.name === 'string') li.appendChild(deleteControl(r.name, li));
      return li;
    }));
  }
  function deleteControl(name, li) {
    const wrap = h('span');
    const start = h('button', { type: 'button', text: 'Delete', on: { click: () => {
      const typed = h('input', { type: 'text', 'aria-label': 'Type the rule name to confirm' });
      const go = h('button', { type: 'button', text: 'Delete rule', disabled: true });
      typed.addEventListener('input', () => { go.disabled = !deleteConfirmOk(name, typed.value); });
      go.addEventListener('click', async () => {
        if (!deleteConfirmOk(name, typed.value)) return;
        try { await req('DELETE', ruleDeletePath(name)); } catch (e) { ruleMsg.textContent = panelError('Delete rule', e); return; }
        ruleMsg.textContent = 'Deleted rule ' + name;
        loadAlerts();
      });
      mount(wrap, [h('span', { class: 'muted', text: ' Type "' + name + '" to confirm: ' }), typed, go,
        h('button', { type: 'button', text: 'Cancel', on: { click: () => mount(wrap, [start]) } })]);
    } } });
    mount(wrap, [' ', start]);
    return wrap;
  }
  function ruleForm(metrics) {
    const nameIn = h('input', { type: 'text', maxlength: '64', 'aria-label': 'Rule name' });
    const metricSel = h('select', { 'aria-label': 'Metric' }, [h('option', { value: '', text: metrics.length ? 'Choose metric' : 'No metrics available' }),
      ...metrics.map((m) => h('option', { value: m, text: m }))]);
    const opSel = h('select', { 'aria-label': 'Comparison' }, RULE_OPS.map(([v, l]) => h('option', { value: v, text: l })));
    opSel.value = 'gt';
    const thrIn = h('input', { type: 'number', step: 'any', 'aria-label': 'Threshold' });
    const sevSel = h('select', { 'aria-label': 'Severity' }, RULE_SEVERITIES.map((v) => h('option', { value: v, text: v })));
    sevSel.value = 'WARNING';
    const preview = h('p', { class: 'rule-preview' });
    const errs = h('ul', { class: 'form-errors' });
    const save = h('button', { type: 'submit', text: 'Add rule' });
    const read = () => ({ name: nameIn.value, metric: metricSel.value, op: opSel.value, threshold: thrIn.value, severity: sevSel.value });
    const refresh = () => {
      const v = validateRule(read(), metrics);
      preview.textContent = rulePreview(read());
      mount(errs, Object.values(v.errors).map((m) => h('li', { text: m })));
      save.disabled = !v.ok;
      return v;
    };
    for (const el of [nameIn, metricSel, opSel, thrIn, sevSel]) { el.addEventListener('input', refresh); el.addEventListener('change', refresh); }
    const form = h('form', { class: 'rule-form', 'aria-label': 'Add alert rule', on: { submit: async (ev) => {
      ev.preventDefault();
      const v = refresh();
      if (!v.ok) return;
      try { await req('POST', '/ui-api/observe/alerts/rules', v.body); } catch (e) { ruleMsg.textContent = panelError('Add rule', e); return; }
      ruleMsg.textContent = 'Saved rule ' + v.body.name;
      loadAlerts();
    } } }, [
      h('h4', { text: 'Add rule' }),
      h('label', {}, ['Name ', nameIn]), ' ', h('label', {}, ['Metric ', metricSel]), ' ',
      h('label', {}, ['When ', opSel]), ' ', h('label', {}, ['Threshold ', thrIn]), ' ',
      h('label', {}, ['Severity ', sevSel]), ' ', save, preview, errs,
    ]);
    refresh();
    return form;
  }
  async function loadAlerts() {
    try {
      const d = await req('GET', '/ui-api/observe/alerts');
      const active = pickList(d, ['active', 'alerts']);
      const rules = pickList(d, ['rules']);
      const rows = active.filter((a) => a && typeof a === 'object').map((a) => h('li', {}, [
        h('span', { class: 'badge', text: cellText(a.severity || 'alert') }), ' ',
        h('span', { text: cellText(a.name || a.rule || a.metric || a.id) + (a.message ? ': ' + cellText(a.message) : '') }),
        isAdmin && a.id !== undefined ? h('button', { type: 'button', text: 'Ack', on: { click: () => alertAction(a.id, 'ack') } }) : null,
        isAdmin && a.id !== undefined ? h('button', { type: 'button', text: 'Resolve', on: { click: () => alertAction(a.id, 'resolve') } }) : null,
      ]));
      let metrics = [];
      if (isAdmin) {
        let ml = null;
        try { ml = await req('GET', '/ui-api/observe/metrics-list'); } catch (_) { ml = null; }
        metrics = metricNames(ml, rules);
      }
      mount(alertBox, [
        rows.length ? h('ul', { class: 'alerts' }, rows) : h('p', { class: 'muted', text: 'No active alerts.' }),
        h('h4', { text: 'Rules' }),
        ruleRows(rules),
        isAdmin ? ruleForm(metrics) : null,
        ruleMsg,
      ]);
    } catch (e) { mount(alertBox, [h('p', { class: 'muted', text: panelError('Alerts', e) })]); }
  }


  const sloBox = h('div', { class: 'slo-panel' });
  function sloForm() {
    const msg = h('div', { class: 'slo-result', role: 'status' });
    const sliSel = h('select', { 'aria-label': 'SLI' }, SLO_SLIS.map(([v, l]) => h('option', { value: v, text: l })));
    const objSel = h('select', { 'aria-label': 'Target' });
    const winSel = h('select', { 'aria-label': 'Window' }, SLO_WINDOWS.map((w) => h('option', { value: w, text: w })));
    const latIn = isAdmin ? h('input', { type: 'number', min: '1', step: 'any', value: '100', 'aria-label': 'Latency threshold (ms)' })
      : h('select', { 'aria-label': 'Latency threshold (ms)' }, SLO_LATENCY_EDGES.map((e) => h('option', { value: String(e), text: e + ' ms' })));
    sliSel.value = 'availability';
    winSel.value = '24h';
    if (!isAdmin) latIn.value = '100';
    const latLabel = h('label', {}, ['Under ', latIn]);
    const errs = h('ul', { class: 'form-errors' });
    const run = h('button', { type: 'submit', text: 'Check SLO' });
    const fillObj = () => {
      const objs = (isAdmin ? SLO_OBJECTIVES_ADMIN : SLO_OBJECTIVES_NONADMIN)[sliSel.value] || [];
      const prev = objSel.value;
      mount(objSel, objs.map((o) => h('option', { value: String(o), text: String(Number((o * 100).toFixed(2))) + '%' })));
      objSel.value = objs.map(String).includes(prev) ? prev : String(objs[objs.length - 1]);
      latLabel.hidden = sliSel.value !== 'latency';
    };
    const read = () => ({ sli: sliSel.value, objective: objSel.value, window: winSel.value, latency_ms: latIn.value });
    const refresh = () => {
      const v = validateSlo(read(), isAdmin);
      mount(errs, Object.values(v.errors).map((m) => h('li', { text: m })));
      run.disabled = !v.ok;
      return v;
    };
    sliSel.addEventListener('change', () => { fillObj(); refresh(); });
    for (const el of [objSel, winSel, latIn]) { el.addEventListener('input', refresh); el.addEventListener('change', refresh); }
    const form = h('form', { class: 'slo-form', 'aria-label': 'Check an SLO', on: { submit: async (ev) => {
      ev.preventDefault();
      const v = refresh();
      if (!v.ok) return;
      run.disabled = true;
      mount(msg, [h('p', { class: 'muted', text: 'Checking...' })]);
      try {
        const res = await req('POST', '/ui-api/observe/slo', v.body);
        const lines = sloLines(res);
        mount(msg, [h('ul', { class: 'slo-lines' + (res && res.coarse === true ? ' slo-coarse' : '') },
          lines.map((l) => h('li', { 'data-slo': l.k, class: l.k === 'coarse' ? 'muted' : '', text: l.text })))]);
      } catch (e) {
        mount(msg, [h('p', { class: 'muted slo-error', text: sloError(e) })]);
      } finally { refresh(); }
    } } }, [
      h('label', {}, ['Measure ', sliSel]), ' ', latLabel, ' ',
      h('label', {}, ['Target ', objSel]), ' ', h('label', {}, ['Over ', winSel]), ' ', run, errs,
    ]);
    fillObj(); refresh();
    return [form, h('p', { class: 'muted', text: 'Ad hoc check over recent samples; nothing is saved.' }), msg];
  }
  mount(sloBox, sloForm());

  const box = h('section', { class: 'content observe' }, [
    h('h2', { text: 'Health, SLOs & alerts' }),
    h('div', { class: 'toolbar' }, [modeBtn,
      h('button', { type: 'button', text: 'Refresh', on: { click: () => { for (const x of pollers) x.pollNow(); loadSlow(); loadTraces(); loadAlerts(); } } }),
      stamp]),
    summary, cardsBox,
    h('h3', { text: 'Trends (last hour)' }), sparkBox,
    h('h3', { text: 'SLOs' }), sloBox,
    h('h3', { text: 'Alerts' }), alertBox,
    h('h3', { text: 'Slow queries' }), slowBox,
    h('h3', { text: 'Traces' }), traceBox,
  ]);
  setMode(mode);
  mount(root, [box]);

  const common = { clock: ctx.clock, doc: ctx.doc, generation: ctx.generation, alive: () => box.isConnected !== false };
  const ovPoller = createPoller({
    ...common,
    stopOn: [401, 403, 404],
    fetch: () => req('GET', '/ui-api/observe/overview'),
    onData: (d) => { lastOv = d || {}; drawOverview(); stamp.textContent = 'Updated ' + new Date().toLocaleTimeString(); },
    onError: (e, delay) => {
      if (e && e.status === 404) mount(cardsBox, [h('p', { class: 'muted', text: panelError('Overview', e) })]);
      else stamp.textContent = cellText((e && e.message) || 'request failed') + (delay ? ' (retrying in ' + Math.round(delay / 1000) + ' s)' : '');
    },
  });
  const seriesPoller = createPoller({
    ...common,
    stopOn: [401, 403, 404],
    since: null,
    fetch: (since) => req('GET', '/ui-api/observe/series' + (since === null || since === undefined ? '' : '?since=' + encodeURIComponent(String(since)))),
    onData: (d) => { series = mergeSeries(series, d); drawSeries(); },
    onError: (e) => { if (e && e.status === 404) mount(sparkBox, [h('p', { class: 'muted', text: panelError('Trends', e) })]); },
  });
  pollers = [ovPoller, seriesPoller];
  ovPoller.start();
  seriesPoller.start();
  loadAlerts();
  loadSlow();
  loadTraces();
  return { box, pollers: [ovPoller, seriesPoller], setMode };
}
