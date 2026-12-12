// Data quality rules + scorecard page (UI2-3g), route #/scorecard or #/scorecard/<table>.
// Gated on /ui-api/info features.quality_rules === true; without it the page shows a "not available"
// state and makes no request. A 404 from any route also renders "not available".
// PROVISIONAL contract (UI2-3e/3f routes not built yet; recorded fixtures in test_ui_static_lint):
//   GET    /ui-api/quality/rules?table=<t> -> {rules:[dq_rule asset {id, name, version, owner, can_edit?,
//            body:{rule:{type, table, severity, column?, ...thresholds, name?}, schedule_s}}]}
//   POST   /ui-api/quality/rules body {rule, schedule_s} -> dq_rule asset
//   PUT    /ui-api/quality/rules/<id> body {version, rule, schedule_s} -> dq_rule asset (409 on stale version)
//   DELETE /ui-api/quality/rules/<id>?version=<v>
//   POST   /ui-api/quality/rules/<id>/run -> dq_result {rule_id, status, observed, threshold, at, runner, table, rows:[]}
//   GET    /ui-api/quality/scorecard?table=<t> -> {table, status: 'scored'|'no_rules', score (0..100|null),
//            rules_total, not_evaluable, freshness:{status, age_s?}, trend:[{at, score}],
//            incidents:[{rule_id, name, severity, status, observed, threshold, at}]}
//   GET    /ui-api/tables/<t> -> {columns:[{name, type}]} (existing route; viewer-visible columns only)
// The rule builder has selects and number inputs only; the one text field is the literal list for
// allowed_values (split on commas, never an expression). Rule specs mirror ui_quality.validate_rule;
// the server stays the authority (it re-validates against the viewer's visible schema).
import { h, svg, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';
import { freshnessChip } from './quality.js';

export const NOT_AVAILABLE = 'Quality rules and the scorecard are not available on this server.';
export const RULE_TYPES = ['null_pct_max', 'unique', 'distinct_min', 'range', 'allowed_values', 'row_count_min', 'freshness'];
export const TYPE_LABELS = { null_pct_max: 'Max empty %', unique: 'Unique', distinct_min: 'Min distinct values',
  range: 'Value range', allowed_values: 'Allowed values', row_count_min: 'Min row count', freshness: 'Freshness' };
export const FIELDS = { null_pct_max: ['column', 'max_pct'], unique: ['column'], distinct_min: ['column', 'min'],
  range: ['column', 'min', 'max'], allowed_values: ['column', 'values'], row_count_min: ['min'], freshness: ['column', 'max_age_s'] };
export const SEVERITIES = ['critical', 'warn'];
// 0 = manual only; the server minimum interval is 300 s (decision 4).
export const SCHEDULES = [[0, 'Manual only'], [300, 'Every 5 min'], [900, 'Every 15 min'], [3600, 'Hourly'], [21600, 'Every 6 h'], [86400, 'Daily']];
export const LIMITS = { MAX_VALUES: 50, MAX_VALUE_LEN: 200, MAX_NAME_LEN: 100, MAX_COUNT: 1e12 };
const STATUS_TEXT = { pass: 'Pass', fail: 'Fail', not_evaluable: 'Not evaluable', not_visible: 'Not visible', error: 'Error' };

const enc = encodeURIComponent;
const arr = (v) => (Array.isArray(v) ? v : []);
const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
export const featureOn = (info) => !!(info && info.features && typeof info.features === 'object' && info.features.quality_rules === true);
export const PATHS = {
  rules: (t) => '/ui-api/quality/rules?table=' + enc(String(t)),
  create: () => '/ui-api/quality/rules',
  rule: (id) => '/ui-api/quality/rules/' + enc(String(id)),
  del: (id, v) => '/ui-api/quality/rules/' + enc(String(id)) + '?version=' + enc(String(v)),
  run: (id) => '/ui-api/quality/rules/' + enc(String(id)) + '/run',
  scorecard: (t) => '/ui-api/quality/scorecard?table=' + enc(String(t)),
  table: (t) => '/ui-api/tables/' + enc(String(t)),
};

/** Snap a schedule to the allowed list (unknown / < 300 -> 0 = manual). */
export function clampSchedule(s) {
  const n = Number(s);
  return SCHEDULES.some(([v]) => v === n) ? n : 0;
}

function numField(raw, label, { lo, hi, integer }) {
  const s = String(raw === undefined || raw === null ? '' : raw).trim();
  if (s === '') throw new Error(label + ' is required');
  const v = Number(s);
  if (!Number.isFinite(v)) throw new Error(label + ' must be a finite number');
  if (integer && !Number.isInteger(v)) throw new Error(label + ' must be a whole number');
  if (v < lo || v > hi) throw new Error(label + ' must be between ' + lo + ' and ' + hi);
  return v;
}

/** Split the allowed-values literal list (commas), trimmed, de-duplicated, capped. Throws on limits. */
export function parseValues(raw) {
  const out = [];
  for (const p of String(raw || '').split(',')) {
    const s = p.trim();
    if (!s || out.includes(s)) continue;
    if (s.length > LIMITS.MAX_VALUE_LEN) throw new Error('each value must be at most ' + LIMITS.MAX_VALUE_LEN + ' characters');
    out.push(s);
  }
  if (!out.length) throw new Error('give at least one allowed value');
  if (out.length > LIMITS.MAX_VALUES) throw new Error('at most ' + LIMITS.MAX_VALUES + ' allowed values');
  return out;
}

/**
 * Build the POST/PUT body {rule, schedule_s} from raw form values
 * {type, table, column, severity, name, max_pct, min, max, max_age_s, values, schedule_s}.
 * Only the fields of the chosen type are sent (the server refuses unknown fields). Throws Error(message).
 */
export function buildRuleBody(f, columns) {
  const type = f && f.type;
  if (!RULE_TYPES.includes(type)) throw new Error('pick a rule type');
  if (typeof f.table !== 'string' || !f.table) throw new Error('pick a table');
  const severity = SEVERITIES.includes(f.severity) ? f.severity : 'warn';
  const rule = { type, table: f.table, severity };
  const name = typeof f.name === 'string' ? f.name.trim() : '';
  if (name.length > LIMITS.MAX_NAME_LEN) throw new Error('name must be at most ' + LIMITS.MAX_NAME_LEN + ' characters');
  if (name) rule.name = name;
  const fields = FIELDS[type];
  if (fields.includes('column')) {
    if (typeof f.column !== 'string' || !f.column) throw new Error('pick a column');
    if (Array.isArray(columns) && !columns.includes(f.column)) throw new Error('unknown column');
    rule.column = f.column;
  }
  if (type === 'null_pct_max') rule.max_pct = numField(f.max_pct, 'Max empty %', { lo: 0, hi: 100 });
  if (type === 'distinct_min' || type === 'row_count_min') rule.min = numField(f.min, 'Minimum', { lo: 0, hi: LIMITS.MAX_COUNT, integer: true });
  if (type === 'freshness') rule.max_age_s = numField(f.max_age_s, 'Max age (s)', { lo: 1, hi: 10 * 365 * 86400, integer: true });
  if (type === 'range') {
    const has = (v) => String(v === undefined || v === null ? '' : v).trim() !== '';
    if (!has(f.min) && !has(f.max)) throw new Error('give a minimum, a maximum or both');
    if (has(f.min)) rule.min = numField(f.min, 'Minimum', { lo: -1e300, hi: 1e300 });
    if (has(f.max)) rule.max = numField(f.max, 'Maximum', { lo: -1e300, hi: 1e300 });
    if (has(f.min) && has(f.max) && rule.min > rule.max) throw new Error('minimum is above maximum');
  }
  if (type === 'allowed_values') rule.values = parseValues(f.values);
  return { rule, schedule_s: clampSchedule(f.schedule_s) };
}

/** Rule assets from a list response (drops malformed entries). */
export function unwrapRules(resp) {
  return arr(resp && resp.rules).filter((a) => a && typeof a === 'object' && typeof a.id === 'string'
    && a.body && typeof a.body === 'object' && a.body.rule && typeof a.body.rule === 'object');
}

/** One-line threshold summary of a rule spec (text only). */
export function ruleSummary(r) {
  if (!r || typeof r !== 'object') return '';
  const c = r.column !== undefined ? cellText(r.column) + ': ' : '';
  switch (r.type) {
    case 'null_pct_max': return c + 'at most ' + cellText(r.max_pct) + '% empty';
    case 'unique': return c + 'no duplicates';
    case 'distinct_min': return c + 'at least ' + cellText(r.min) + ' distinct values';
    case 'range': return c + 'values within ' + (r.min !== undefined ? cellText(r.min) : '-∞') + ' .. ' + (r.max !== undefined ? cellText(r.max) : '∞');
    case 'allowed_values': return c + 'one of ' + arr(r.values).length + ' allowed values';
    case 'row_count_min': return 'at least ' + cellText(r.min) + ' rows';
    case 'freshness': return c + 'newest row at most ' + cellText(r.max_age_s) + ' s old';
    default: return 'unknown rule type';
  }
}

/** Text for a dq_result (status + observed); never row values (rows is always [] by contract). */
export function resultText(res) {
  if (!res || typeof res !== 'object') return 'No result';
  const st = STATUS_TEXT[res.status] || 'Error';
  return isNum(res.observed) ? st + ' (observed ' + res.observed + ')' : st;
}

/** Score model {text, cls, score}. no_rules (or 0 rules / missing score) is never shown as 100. */
export function scoreModel(sc) {
  const none = !sc || sc.status === 'no_rules' || !isNum(sc.rules_total) || sc.rules_total <= 0 || !isNum(sc.score);
  if (none) return { text: 'No rules', cls: 'score score-none', score: null };
  const s = Math.max(0, Math.min(100, sc.score));
  const band = s >= 90 ? 'good' : s >= 70 ? 'warn' : 'bad';
  return { text: (Math.round(s * 10) / 10) + ' / 100', cls: 'score score-' + band, score: s };
}

/** Sparkline points "x,y ..." for trend [{at, score}] (sorted by at, non-finite dropped). */
export function sparkPoints(trend, W = 160, H = 32) {
  const pts = arr(trend).filter((p) => p && isNum(p.at) && isNum(p.score)).sort((a, b) => a.at - b.at).slice(-50);
  if (!pts.length) return '';
  const n = pts.length;
  return pts.map((p, i) => {
    const x = n === 1 ? W / 2 : (i * W) / (n - 1);
    const y = H - (Math.max(0, Math.min(100, p.score)) / 100) * H;
    return x.toFixed(1) + ',' + y.toFixed(1);
  }).join(' ');
}

function sparkline(trend) {
  const pts = sparkPoints(trend);
  if (!pts) return h('span', { class: 'muted', text: 'No history yet' });
  return h('span', { class: 'dq-spark', title: 'Score trend (last results)' }, [
    svg('svg', { viewBox: '0 0 160 32', width: 160, height: 32, role: 'img', 'aria-label': 'Score trend' }, [
      svg('polyline', { points: pts, fill: 'none', stroke: '#0072B2', 'stroke-width': 2 })])]);
}

const notAvailable = (root) => mount(root, [h('section', { class: 'content dq' }, [h('h2', { text: 'Quality rules & scorecard' }),
  h('p', { class: 'placeholder', role: 'status', text: NOT_AVAILABLE })])]);

/** Safe error text: never echo the server message (it may quote values). */
export function errorText(err) {
  if (!err) return 'Request failed';
  if (err.status === 404) return NOT_AVAILABLE;
  if (err.status === 409) return 'Someone changed this rule; reload and try again.';
  if (err.status === 403) return 'You are not allowed to do that.';
  if (err.status === 400) return 'The server refused the rule (check the fields).';
  if (err.status === 429) return 'Too many requests; wait a moment.';
  return 'Request failed';
}

/**
 * Render the page. ctx: {req, tables, nav(table)}. Returns {ready} (a promise for tests).
 */
export function renderQualityRules(root, info, table, ctx = {}) {
  if (!featureOn(info)) { notAvailable(root); return { ready: Promise.resolve(), available: false }; }
  const req = ctx.req || request;
  const nav = typeof ctx.nav === 'function' ? ctx.nav : () => {};
  const tables = arr(ctx.tables).map(String);

  const picker = h('select', { 'aria-label': 'Table', on: { change: () => nav(picker.value) } },
    [h('option', { value: '', text: 'Pick a table' }), ...tables.map((t) => h('option', { value: t, text: t }))]);
  picker.value = table || '';
  const head = h('div', { class: 'toolbar' }, [h('h2', { text: 'Quality rules & scorecard' }), picker]);
  if (!table) {
    mount(root, [h('section', { class: 'content dq' }, [head, h('p', { class: 'muted', text: 'Pick a table to see its score and rules.' })])]);
    return { ready: Promise.resolve(), available: true };
  }

  const status = h('p', { class: 'muted dq-status', role: 'status' });
  const scoreBox = h('div', { class: 'card dq-score' }, [h('p', { class: 'muted', text: 'Loading...' })]);
  const ruleBox = h('div', { class: 'dq-rules' }, [h('p', { class: 'muted', text: 'Loading...' })]);
  let columns = null;
  let rules = [];
  let gone = false;

  // ---- rule builder (selects + numbers) ----
  const typeSel = h('select', { 'aria-label': 'Rule type' }, RULE_TYPES.map((t) => h('option', { value: t, text: TYPE_LABELS[t] })));
  const colSel = h('select', { 'aria-label': 'Column' });
  const sevSel = h('select', { 'aria-label': 'Severity' }, SEVERITIES.map((s) => h('option', { value: s, text: s })));
  sevSel.value = 'warn';
  const schedSel = h('select', { 'aria-label': 'Schedule' }, SCHEDULES.map(([v, l]) => h('option', { value: String(v), text: l })));
  const nameBox = h('input', { type: 'text', 'aria-label': 'Rule name', maxlength: String(LIMITS.MAX_NAME_LEN), placeholder: 'name (optional)' });
  const pctBox = h('input', { type: 'number', min: '0', max: '100', step: 'any', 'aria-label': 'Max empty %' });
  const minBox = h('input', { type: 'number', step: 'any', 'aria-label': 'Minimum' });
  const maxBox = h('input', { type: 'number', step: 'any', 'aria-label': 'Maximum' });
  const ageBox = h('input', { type: 'number', min: '1', step: '1', 'aria-label': 'Max age (s)' });
  const valBox = h('input', { type: 'text', 'aria-label': 'Allowed values', placeholder: 'a, b, c (literal values)' });
  const formMsg = h('p', { class: 'muted', role: 'status' });
  const fieldWrap = { column: h('label', { class: 'chart-field' }, ['Column ', colSel]), max_pct: h('label', { class: 'chart-field' }, ['Max empty % ', pctBox]),
    min: h('label', { class: 'chart-field' }, ['Min ', minBox]), max: h('label', { class: 'chart-field' }, ['Max ', maxBox]),
    max_age_s: h('label', { class: 'chart-field' }, ['Max age (s) ', ageBox]), values: h('label', { class: 'chart-field' }, ['Allowed values ', valBox]) };
  let editing = null; // asset being edited {id, version}
  const submitBtn = h('button', { type: 'submit', text: 'Add rule' });
  const cancelBtn = h('button', { type: 'button', class: 'secondary', text: 'Cancel edit', hidden: true });

  function showFields() {
    const want = FIELDS[typeSel.value] || [];
    for (const [k, el] of Object.entries(fieldWrap)) el.hidden = !want.includes(k);
  }
  function resetForm() {
    editing = null; submitBtn.textContent = 'Add rule'; cancelBtn.hidden = true;
    for (const b of [nameBox, pctBox, minBox, maxBox, ageBox, valBox]) b.value = '';
    schedSel.value = '0'; sevSel.value = 'warn'; showFields();
  }
  function startEdit(a) {
    const r = a.body.rule;
    editing = { id: a.id, version: a.version };
    typeSel.value = RULE_TYPES.includes(r.type) ? r.type : RULE_TYPES[0];
    colSel.value = typeof r.column === 'string' ? r.column : '';
    sevSel.value = SEVERITIES.includes(r.severity) ? r.severity : 'warn';
    nameBox.value = typeof r.name === 'string' ? r.name : '';
    pctBox.value = isNum(r.max_pct) ? String(r.max_pct) : '';
    minBox.value = isNum(r.min) ? String(r.min) : '';
    maxBox.value = isNum(r.max) ? String(r.max) : '';
    ageBox.value = isNum(r.max_age_s) ? String(r.max_age_s) : '';
    valBox.value = arr(r.values).map(String).join(', ');
    schedSel.value = String(clampSchedule(a.body.schedule_s));
    submitBtn.textContent = 'Save rule'; cancelBtn.hidden = false; formMsg.textContent = ''; showFields();
  }
  typeSel.addEventListener('change', showFields);
  cancelBtn.addEventListener('click', resetForm);

  const form = h('form', { class: 'card dq-builder', 'aria-label': 'Rule builder' }, [
    h('h3', { text: 'Rule builder' }),
    h('div', { class: 'toolbar' }, [h('label', { class: 'chart-field' }, ['Type ', typeSel]), fieldWrap.column,
      h('label', { class: 'chart-field' }, ['Severity ', sevSel]), h('label', { class: 'chart-field' }, ['Schedule ', schedSel])]),
    h('div', { class: 'toolbar' }, [fieldWrap.max_pct, fieldWrap.min, fieldWrap.max, fieldWrap.max_age_s, fieldWrap.values]),
    h('div', { class: 'toolbar' }, [h('label', { class: 'chart-field' }, ['Name ', nameBox]), submitBtn, cancelBtn]),
    formMsg]);
  form.addEventListener('submit', async (ev) => {
    if (ev && ev.preventDefault) ev.preventDefault();
    let body;
    try {
      body = buildRuleBody({ type: typeSel.value, table, column: colSel.value, severity: sevSel.value, name: nameBox.value,
        max_pct: pctBox.value, min: minBox.value, max: maxBox.value, max_age_s: ageBox.value, values: valBox.value, schedule_s: schedSel.value }, columns);
    } catch (e) { formMsg.textContent = e.message; return; }
    try {
      if (editing) await req('PUT', PATHS.rule(editing.id), { version: editing.version, ...body });
      else await req('POST', PATHS.create(), body);
      formMsg.textContent = editing ? 'Rule saved.' : 'Rule added.';
      resetForm();
      await Promise.all([loadRules(), loadScore()]);
    } catch (err) { formMsg.textContent = errorText(err); }
  });

  // ---- rules list ----
  function ruleRow(a) {
    const r = a.body.rule;
    const out = h('span', { class: 'dq-result muted', role: 'status', text: '' });
    const runBtn = h('button', { type: 'button', class: 'secondary', text: 'Run now' });
    runBtn.addEventListener('click', async () => {
      runBtn.disabled = true; out.textContent = 'Running...';
      try {
        const res = await req('POST', PATHS.run(a.id), {});
        out.textContent = resultText(res);
        out.className = 'dq-result dq-' + (STATUS_TEXT[res && res.status] ? res.status : 'error');
        await loadScore();
      } catch (err) { out.textContent = errorText(err); out.className = 'dq-result dq-error'; }
      runBtn.disabled = false;
    });
    const editable = a.can_edit !== false;
    const btns = [runBtn];
    if (editable) {
      btns.push(h('button', { type: 'button', class: 'secondary', text: 'Edit', on: { click: () => startEdit(a) } }));
      const delBtn = h('button', { type: 'button', class: 'secondary', text: 'Delete' });
      delBtn.addEventListener('click', async () => {
        try { await req('DELETE', PATHS.del(a.id, a.version)); status.textContent = 'Rule deleted.'; await Promise.all([loadRules(), loadScore()]); }
        catch (err) { status.textContent = errorText(err); }
      });
      btns.push(delBtn);
    }
    const sched = clampSchedule(a.body.schedule_s);
    return h('tr', { 'data-rule': a.id }, [
      h('td', { text: cellText(r.name || a.name || TYPE_LABELS[r.type] || r.type) }),
      h('td', { text: TYPE_LABELS[r.type] || 'unknown' }),
      h('td', { text: ruleSummary(r) }),
      h('td', {}, [h('span', { class: 'badge sev-' + (r.severity === 'critical' ? 'critical' : 'warn'), text: r.severity === 'critical' ? 'critical' : 'warn' })]),
      h('td', { text: (SCHEDULES.find(([v]) => v === sched) || SCHEDULES[0])[1] }),
      h('td', {}, [...btns, ' ', out]),
    ]);
  }
  function drawRules() {
    if (gone) return;
    mount(ruleBox, rules.length ? [h('table', { class: 'grid dq-rule-table' }, [
      h('thead', {}, [h('tr', {}, ['Name', 'Type', 'Check', 'Severity', 'Schedule', ''].map((t) => h('th', { text: t })))]),
      h('tbody', {}, rules.map(ruleRow))])]
      : [h('p', { class: 'muted', text: 'No rules yet. Add one with the rule builder.' })]);
  }

  async function loadRules() {
    try { rules = unwrapRules(await req('GET', PATHS.rules(table))); drawRules(); }
    catch (err) {
      if (err && err.status === 404) { gone = true; notAvailable(root); return; }
      mount(ruleBox, [errorPanel({ message: errorText(err) })]);
    }
  }
  async function loadScore() {
    try {
      const sc = await req('GET', PATHS.scorecard(table));
      const m = scoreModel(sc);
      const fc = freshnessChip(sc && sc.freshness);
      const incidents = arr(sc && sc.incidents).filter((i) => i && typeof i === 'object');
      const ne = isNum(sc && sc.not_evaluable) ? sc.not_evaluable : 0;
      mount(scoreBox, [
        h('div', { class: 'toolbar' }, [h('span', { class: m.cls, text: m.text }), sparkline(sc && sc.trend), h('span', { class: fc.cls, text: fc.text })]),
        h('p', { class: 'muted', text: (isNum(sc && sc.rules_total) ? sc.rules_total : 0) + ' rules; ' + ne + ' not evaluable (excluded from the score). Critical rules weigh 3x.' }),
        h('h3', { text: 'Open incidents' }),
        incidents.length ? h('ul', { class: 'dq-incidents' }, incidents.map((i) => h('li', { 'data-rule': cellText(i.rule_id) }, [
          h('span', { class: 'badge sev-' + (i.severity === 'critical' ? 'critical' : 'warn'), text: i.severity === 'critical' ? 'critical' : 'warn' }), ' ',
          h('strong', { text: cellText(i.name || i.rule_id) }), ' ', h('span', { text: resultText(i) }),
          isNum(i.at) ? h('span', { class: 'muted', text: ' at ' + new Date(i.at * 1000).toISOString() }) : null])))
          : h('p', { class: 'muted', text: 'No failing rules.' })]);
    } catch (err) {
      if (err && err.status === 404) { gone = true; notAvailable(root); return; }
      mount(scoreBox, [errorPanel({ message: errorText(err) })]);
    }
  }
  async function loadColumns() {
    try {
      const t = await req('GET', PATHS.table(table));
      columns = arr(t && t.columns).map((c) => (c && typeof c.name === 'string' ? c.name : null)).filter((c) => c !== null);
    } catch (_) { columns = []; }
    mount(colSel, columns.map((c) => h('option', { value: c, text: c })));
  }

  mount(root, [h('section', { class: 'content dq' }, [head, status, scoreBox, h('h3', { text: 'Rules' }), ruleBox, form])]);
  resetForm();
  const ready = Promise.all([loadColumns(), loadScore(), loadRules()]);
  return { ready, available: true };
}
