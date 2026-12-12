// UI2-2d: no-code query builder. Table/column pickers come from the cached data
// dictionary (only what it returns is offered). The UI builds a JSON spec (the
// ui_querybuilder.compile_spec format) and the server compiles it:
// POST /ui-api/query/build -> {sql, params}. Run posts exactly that sql+params to
// /sql; the client never builds SQL itself. Client checks mirror compile_spec's
// limits for fast feedback only; the server is authoritative.
import { h, mount, errorPanel } from '../render.js';
import { request } from '../api.js';
import { getDictionaryList, sortKvLast } from '../governance.js';
import { renderGrid, fromObjects } from '../grid.js';
import { renderChartPanel } from '../chart.js';

export const NOT_AVAILABLE = 'query builder backend not available';
export const BUILD_PATH = '/ui-api/query/build';

// Mirrors ui_querybuilder.py.
export const AGG_FNS = ['count', 'sum', 'avg', 'min', 'max', 'count_distinct'];
export const FILTER_OPS = ['=', '!=', '<', '<=', '>', '>=', 'in', 'like', 'is_null', 'is_not_null'];
export const NO_VALUE_OPS = ['is_null', 'is_not_null'];
export const MAX_LIMIT = 10000;
export const MAX_FILTERS = 20;
export const MAX_IN_ITEMS = 100;
export const MAX_ITEMS = 100;
export const MAX_STR_VALUE = 4096;
export const MAX_IDENT_LEN = 128;
export const DEFAULT_LIMIT = 100;
const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** 'number' | 'string' | 'bool' | 'other' from a dictionary column type name. */
export function typeKind(t) {
  const s = String(t || '').toLowerCase();
  if (['int', 'float', 'integer', 'real', 'double', 'decimal', 'number', 'bigint', 'smallint', 'numeric'].includes(s)) return 'number';
  if (['str', 'text', 'string', 'varchar', 'char'].includes(s)) return 'string';
  if (['bool', 'boolean'].includes(s)) return 'bool';
  return 'other';
}

/** Ops offered for a column kind (compile_spec refuses boolean values, so bool gets null tests only). */
export function opsFor(kind) {
  if (kind === 'bool') return NO_VALUE_OPS.slice();
  if (kind === 'number') return FILTER_OPS.filter((o) => o !== 'like');
  return FILTER_OPS.slice();
}

/** Aggregate alias exactly as compile_spec names it. */
export function aggAlias(a) {
  return !a.col || a.col === '*' ? 'count_all' : a.fn + '_' + a.col;
}

/** Fresh builder state. */
export function emptyState(table = '') {
  return { table, columns: [], aggregates: [], filters: [], groupBy: [], groupTouched: false, orderBy: [], limit: String(DEFAULT_LIMIT) };
}

/** Non-aggregated selected columns: the group_by suggestion when aggregating. */
export function suggestGroupBy(st) {
  return st.aggregates.length ? st.columns.slice() : [];
}

/** Convert one raw input string for a column kind. Returns {ok, value} or {ok:false, error}. */
export function convertValue(raw, kind, colType) {
  const s = String(raw ?? '');
  if (kind === 'number') {
    const t = s.trim();
    if (t === '' || !/^[-+]?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?$/.test(t)) return { ok: false, error: 'not a number: ' + JSON.stringify(s) };
    const n = Number(t);
    if (!Number.isFinite(n)) return { ok: false, error: 'not a finite number' };
    if (/^int/i.test(String(colType)) && !Number.isInteger(n)) return { ok: false, error: 'not an integer: ' + t };
    return { ok: true, value: n };
  }
  if (s.length > MAX_STR_VALUE) return { ok: false, error: 'value longer than ' + MAX_STR_VALUE + ' characters' };
  return { ok: true, value: s };
}

/**
 * Spec from UI state plus the table's column list [{name, type}].
 * Returns {spec, errors}; spec is null when there are errors (nothing is sent then).
 */
export function buildSpec(st, cols) {
  const errors = [];
  const byName = new Map((cols || []).map((c) => [String(c.name), c]));
  const known = (c) => byName.has(c);
  if (!st.table) return { spec: null, errors: ['Pick a table.'] };
  const spec = { table: st.table };
  if (st.columns.length) spec.columns = st.columns.slice();
  if (st.aggregates.length) spec.aggregates = st.aggregates.map((a) => (!a.col || a.col === '*' ? { fn: a.fn } : { fn: a.fn, col: a.col }));
  const filters = [];
  st.filters.forEach((f, i) => {
    const where = 'Filter ' + (i + 1) + ': ';
    if (!f.col) { errors.push(where + 'pick a column.'); return; }
    const c = byName.get(f.col);
    const kind = typeKind(c && c.type);
    if (NO_VALUE_OPS.includes(f.op)) { filters.push({ col: f.col, op: f.op }); return; }
    if (!opsFor(kind).includes(f.op)) { errors.push(where + "operator '" + f.op + "' is not available for this column."); return; }
    if (f.op === 'in') {
      const parts = String(f.value ?? '').split(',').map((x) => x.trim()).filter((x) => x !== '');
      if (!parts.length) { errors.push(where + "'in' needs a comma-separated list."); return; }
      if (parts.length > MAX_IN_ITEMS) { errors.push(where + "'in' list over " + MAX_IN_ITEMS + ' items.'); return; }
      const vals = [];
      for (const p of parts) {
        const r = convertValue(p, kind, c && c.type);
        if (!r.ok) { errors.push(where + r.error); return; }
        vals.push(r.value);
      }
      filters.push({ col: f.col, op: 'in', value: vals });
      return;
    }
    const r = convertValue(f.value, kind, c && c.type);
    if (!r.ok) { errors.push(where + r.error); return; }
    filters.push({ col: f.col, op: f.op, value: r.value });
  });
  if (filters.length) spec.filters = filters;
  if (st.groupBy.length) spec.group_by = st.groupBy.slice();
  if (st.orderBy.length) spec.order_by = st.orderBy.map((o) => ({ col: o.col, dir: o.dir === 'desc' ? 'desc' : 'asc' }));
  const lim = String(st.limit ?? '').trim();
  if (lim !== '') {
    if (!/^\d+$/.test(lim)) errors.push('Limit must be a whole number from 1 to ' + MAX_LIMIT + '.');
    else spec.limit = Number(lim);
  }
  errors.push(...validateSpec(spec, cols, known));
  return errors.length ? { spec: null, errors } : { spec, errors: [] };
}

/** Client checks mirroring compile_spec (the server stays authoritative). Returns error strings. */
export function validateSpec(spec, cols, known) {
  const errs = [];
  const has = known || ((c) => (cols || []).some((x) => String(x.name) === c));
  const ident = (v, what) => {
    if (typeof v !== 'string' || !IDENT.test(v) || v.length > MAX_IDENT_LEN) { errs.push('Unsupported ' + what + ' name: ' + JSON.stringify(String(v)) + '.'); return false; }
    if (!has(v)) { errs.push('Unknown ' + what + ': ' + v + '.'); return false; }
    return true;
  };
  if (typeof spec.table !== 'string' || !IDENT.test(spec.table) || spec.table.length > MAX_IDENT_LEN) errs.push('Unsupported table name: ' + JSON.stringify(String(spec.table)) + '.');
  const columns = spec.columns || [];
  const aggs = spec.aggregates || [];
  const filters = spec.filters || [];
  const group = spec.group_by || [];
  const order = spec.order_by || [];
  for (const [k, v] of [['columns', columns], ['aggregates', aggs], ['group_by', group], ['order_by', order]]) {
    if (v.length > MAX_ITEMS) errs.push('At most ' + MAX_ITEMS + ' entries in ' + k + '.');
  }
  if (!columns.length && !aggs.length) errs.push('Select at least one column or aggregate.');
  columns.forEach((c) => ident(c, 'column'));
  if (new Set(columns).size !== columns.length) errs.push('A column is selected twice.');
  const aliases = [];
  for (const a of aggs) {
    if (!AGG_FNS.includes(a.fn)) { errs.push('Unknown aggregate function: ' + String(a.fn) + '.'); continue; }
    if (!a.col || a.col === '*') { if (a.fn !== 'count') errs.push("'" + a.fn + "' needs a column."); }
    else ident(a.col, 'aggregate column');
    const alias = aggAlias(a);
    if (has(alias)) errs.push('Aggregate name ' + alias + ' collides with a column.');
    if (aliases.includes(alias)) errs.push('Duplicate aggregate ' + alias + '.');
    aliases.push(alias);
  }
  group.forEach((c) => ident(c, 'group by column'));
  if (new Set(group).size !== group.length) errs.push('A group by column is listed twice.');
  const missing = columns.filter((c) => !group.includes(c));
  if (aggs.length && missing.length) errs.push('When aggregating, add ' + missing.join(', ') + ' to group by.');
  if (group.length && !aggs.length && missing.length) errs.push('Columns ' + missing.join(', ') + ' are not in group by.');
  if (filters.length > MAX_FILTERS) errs.push('At most ' + MAX_FILTERS + ' filters.');
  for (const f of filters) {
    ident(f.col, 'filter column');
    if (!FILTER_OPS.includes(f.op)) errs.push('Unknown operator ' + String(f.op) + '.');
    if (f.op === 'in') {
      if (!Array.isArray(f.value) || !f.value.length) errs.push("'in' needs a non-empty list.");
      else {
        if (f.value.length > MAX_IN_ITEMS) errs.push("'in' list over " + MAX_IN_ITEMS + ' items.');
        if (new Set(f.value.map((v) => typeof v === 'string')).size > 1) errs.push("'in' list mixes strings and numbers.");
      }
    }
    if (f.op === 'like' && typeof f.value !== 'string') errs.push("'like' needs text.");
  }
  const orderable = new Set([...columns, ...aliases]);
  for (const o of order) {
    if (!orderable.has(o.col)) errs.push('Order by ' + String(o.col) + ' must be a selected column or aggregate.');
  }
  if ('limit' in spec) {
    const l = spec.limit;
    if (!Number.isInteger(l) || l < 1 || l > MAX_LIMIT) errs.push('Limit must be a whole number from 1 to ' + MAX_LIMIT + '.');
  }
  return errs;
}

/** Trailing debounce with injectable timers. Returns fn with .cancel(). */
export function debounce(fn, ms, timers = { setTimeout: (f, t) => setTimeout(f, t), clearTimeout: (id) => clearTimeout(id) }) {
  let id = null;
  const d = (...args) => {
    if (id !== null) timers.clearTimeout(id);
    id = timers.setTimeout(() => { id = null; fn(...args); }, ms);
  };
  d.cancel = () => { if (id !== null) timers.clearTimeout(id); id = null; };
  return d;
}

/** Message for a failed preview request: 404 -> NOT_AVAILABLE, else the server text (rendered as text). */
export function previewErrorText(err) {
  if (err && err.status === 404) return NOT_AVAILABLE;
  return (err && err.message) ? String(err.message) : 'preview failed';
}

const opt = (v, label, sel) => h('option', { value: v, text: label, selected: sel || undefined });
function select(label, options, value, onChange) {
  const s = h('select', { 'aria-label': label }, options.map(([v, l]) => opt(v, l, v === value)));
  s.value = value;
  s.addEventListener('change', () => onChange(s.value));
  return s;
}

/**
 * Render the builder.
 * opts: {openInConsole(sql, params), timers, delayMs, loadDictionary}.
 * Returns {state, ready, settle()} (settle resolves after the in-flight preview, for tests).
 */
export function renderBuilder(root, opts = {}) {
  const loadDict = opts.loadDictionary || getDictionaryList;
  const delayMs = opts.delayMs ?? 400;
  let tables = [];
  let st = emptyState();
  let preview = null; // {key, sql, params}
  let previewSeq = 0;
  let inflight = Promise.resolve();
  let last = null; // {columns, rows}

  const form = h('div', { class: 'builder-form' });
  const msgs = h('div', { class: 'builder-errors', role: 'status' });
  const sqlBox = h('pre', { class: 'builder-sql', 'aria-label': 'SQL preview' });
  const paramsBox = h('pre', { class: 'builder-params', 'aria-label': 'Preview parameters' });
  const previewMsg = h('div', { class: 'muted' });
  const runBtn = h('button', { type: 'button', text: 'Run', disabled: true });
  const chartBtn = h('button', { type: 'button', class: 'secondary', text: 'Chart', disabled: true });
  const consoleBtn = h('button', { type: 'button', class: 'secondary', text: 'Open in console', disabled: true });
  const statusLine = h('div', { class: 'muted' });
  const out = h('div');

  const colsOf = (t) => {
    const e = tables.find((x) => String(x.name) === t);
    return e && Array.isArray(e.columns) ? e.columns.filter((c) => c && typeof c.name === 'string') : [];
  };
  const cols = () => colsOf(st.table);
  const colOpts = (extra = []) => [...extra, ...cols().map((c) => [c.name, c.name])];

  function currentKey() {
    const { spec } = buildSpec(st, cols());
    return spec ? JSON.stringify(spec) : null;
  }
  function refreshButtons() {
    const ok = !!(preview && preview.key === currentKey());
    runBtn.disabled = chartBtn.disabled = consoleBtn.disabled = !ok;
  }

  async function fetchPreview() {
    const { spec, errors } = buildSpec(st, cols());
    const seq = ++previewSeq;
    preview = null;
    refreshButtons();
    mount(msgs, errors.map((e) => h('div', { class: 'hint', text: e })));
    if (!spec) { sqlBox.textContent = ''; paramsBox.textContent = ''; previewMsg.textContent = ''; return; }
    const key = JSON.stringify(spec);
    previewMsg.textContent = 'Compiling…';
    try {
      const res = await request('POST', BUILD_PATH, spec);
      if (seq !== previewSeq) return; // a newer edit superseded this one
      if (!res || typeof res.sql !== 'string' || !Array.isArray(res.params)) throw { message: 'unexpected preview response' };
      preview = { key, sql: res.sql, params: res.params };
      sqlBox.textContent = res.sql;
      paramsBox.textContent = 'params: ' + JSON.stringify(res.params);
      previewMsg.textContent = '';
    } catch (err) {
      if (seq !== previewSeq) return;
      sqlBox.textContent = ''; paramsBox.textContent = '';
      previewMsg.textContent = previewErrorText(err);
    }
    refreshButtons();
  }
  const schedule = debounce(() => { inflight = fetchPreview(); }, delayMs, opts.timers);
  const changed = () => { preview = null; refreshButtons(); schedule(); };
  const restructure = () => { if (!st.groupTouched) st.groupBy = suggestGroupBy(st); drawForm(); changed(); };

  function filterRow(f, i) {
    const c = cols().find((x) => x.name === f.col);
    const kind = typeKind(c && c.type);
    const ops = opsFor(kind);
    if (!ops.includes(f.op)) f.op = ops[0];
    const parts = [
      select('Filter column', colOpts([['', '(column)']]), f.col, (v) => { f.col = v; drawForm(); changed(); }),
      select('Operator', ops.map((o) => [o, o.replace(/_/g, ' ')]), f.op, (v) => { f.op = v; drawForm(); changed(); }),
    ];
    if (!NO_VALUE_OPS.includes(f.op)) {
      const isList = f.op === 'in';
      const input = h('input', {
        type: kind === 'number' && !isList ? 'number' : 'text', 'aria-label': 'Filter value', value: f.value ?? '',
        placeholder: isList ? 'comma-separated, e.g. a, b, c' : (kind === 'number' ? 'number' : 'text'),
        maxlength: isList ? null : MAX_STR_VALUE,
      });
      input.addEventListener('input', () => { f.value = input.value; changed(); });
      parts.push(input);
    } else f.value = '';
    parts.push(h('button', { type: 'button', class: 'secondary', text: 'Remove', 'aria-label': 'Remove filter ' + (i + 1), on: { click: () => { st.filters.splice(i, 1); drawForm(); changed(); } } }));
    return h('div', { class: 'toolbar builder-row' }, parts);
  }

  function aggRow(a, i) {
    const colChoices = a.fn === 'count' ? colOpts([['*', '* (all rows)']]) : colOpts([['', '(column)']]);
    return h('div', { class: 'toolbar builder-row' }, [
      select('Aggregate function', AGG_FNS.map((f) => [f, f.replace('_', ' ')]), a.fn, (v) => {
        a.fn = v; if (v !== 'count' && a.col === '*') a.col = ''; restructure();
      }),
      select('Aggregate column', colChoices, a.col, (v) => { a.col = v; restructure(); }),
      h('span', { class: 'muted', text: 'as ' + aggAlias(a) }),
      h('button', { type: 'button', class: 'secondary', text: 'Remove', 'aria-label': 'Remove aggregate ' + (i + 1), on: { click: () => { st.aggregates.splice(i, 1); restructure(); } } }),
    ]);
  }

  function orderRow(o, i, choices) {
    return h('div', { class: 'toolbar builder-row' }, [
      select('Order by', [['', '(column)'], ...choices.map((c) => [c, c])], o.col, (v) => { o.col = v; changed(); }),
      select('Direction', [['asc', 'ascending'], ['desc', 'descending']], o.dir, (v) => { o.dir = v; changed(); }),
      h('button', { type: 'button', class: 'secondary', text: 'Remove', 'aria-label': 'Remove sort ' + (i + 1), on: { click: () => { st.orderBy.splice(i, 1); drawForm(); changed(); } } }),
    ]);
  }

  function checkList(label, selected, onToggle) {
    return h('div', { class: 'builder-checks', role: 'group', 'aria-label': label }, cols().map((c) => {
      const box = h('input', { type: 'checkbox', checked: selected.includes(c.name), 'aria-label': label + ': ' + c.name });
      box.addEventListener('change', () => onToggle(c.name, !!box.checked));
      return h('label', { class: 'builder-check' }, [box, ' ' + c.name, h('span', { class: 'muted', text: ' ' + String(c.type ?? '') })]);
    }));
  }

  function drawForm() {
    const tableSel = select('Table', [['', '(choose a table)'], ...tables.map((t) => [String(t.name), String(t.name)])], st.table, (v) => {
      st = emptyState(v); drawForm(); changed();
    });
    const parts = [h('div', { class: 'toolbar' }, [h('strong', { text: 'Table' }), tableSel])];
    if (st.table) {
      const aliases = st.aggregates.map(aggAlias);
      const orderChoices = [...st.columns, ...aliases];
      st.orderBy = st.orderBy.filter((o) => !o.col || orderChoices.includes(o.col));
      const suggestion = suggestGroupBy(st);
      parts.push(
        h('h3', { text: 'Columns' }),
        checkList('Column', st.columns, (name, on) => {
          st.columns = on ? [...st.columns.filter((c) => c !== name), name] : st.columns.filter((c) => c !== name);
          restructure();
        }),
        h('h3', { text: 'Aggregates' }),
        ...st.aggregates.map(aggRow),
        h('div', { class: 'toolbar' }, [h('button', { type: 'button', class: 'secondary', text: 'Add aggregate', disabled: st.aggregates.length >= MAX_ITEMS,
          on: { click: () => { st.aggregates.push({ fn: 'count', col: '*' }); restructure(); } } })]),
        h('h3', { text: 'Filters' }),
        ...st.filters.map(filterRow),
        h('div', { class: 'toolbar' }, [
          h('button', { type: 'button', class: 'secondary', text: 'Add filter', disabled: st.filters.length >= MAX_FILTERS,
            on: { click: () => { st.filters.push({ col: '', op: '=', value: '' }); drawForm(); changed(); } } }),
          h('span', { class: 'muted', text: st.filters.length + ' / ' + MAX_FILTERS + ' filters (all must match)' }),
        ]),
        h('h3', { text: 'Group by' }),
        checkList('Group by', st.groupBy, (name, on) => {
          st.groupTouched = true;
          st.groupBy = on ? [...st.groupBy.filter((c) => c !== name), name] : st.groupBy.filter((c) => c !== name);
          drawForm(); changed();
        }),
        suggestion.length && st.groupTouched && suggestion.join() !== st.groupBy.join()
          ? h('div', { class: 'toolbar' }, [h('button', { type: 'button', class: 'secondary', text: 'Use suggested: ' + suggestion.join(', '),
            on: { click: () => { st.groupTouched = false; restructure(); } } })])
          : null,
        h('h3', { text: 'Order by' }),
        ...st.orderBy.map((o, i) => orderRow(o, i, orderChoices)),
        h('div', { class: 'toolbar' }, [h('button', { type: 'button', class: 'secondary', text: 'Add sort', disabled: !orderChoices.length || st.orderBy.length >= MAX_ITEMS,
          on: { click: () => { st.orderBy.push({ col: orderChoices[0], dir: 'asc' }); drawForm(); changed(); } } })]),
      );
      const limit = h('input', { type: 'number', min: '1', max: String(MAX_LIMIT), step: '1', value: st.limit, 'aria-label': 'Limit' });
      limit.addEventListener('input', () => { st.limit = limit.value; changed(); });
      parts.push(h('div', { class: 'toolbar' }, [h('strong', { text: 'Limit' }), limit, h('span', { class: 'muted', text: '1 to ' + MAX_LIMIT })]));
    }
    mount(form, parts);
  }

  function showResult(res, ms, chart) {
    if (!(res && Array.isArray(res.rows))) {
      last = null; statusLine.textContent = 'OK in ' + ms + ' ms'; mount(out, []); return;
    }
    const rows = res.rows;
    last = rows.length && Array.isArray(rows[0]) && Array.isArray(res.columns)
      ? { columns: res.columns.map(String), rows } : fromObjects(rows);
    statusLine.textContent = rows.length + ' row(s) in ' + ms + ' ms';
    const box = h('div');
    const chartBox = h('div', { class: 'chart-panel', hidden: true });
    const shown = last;
    let built = false;
    const tBtn = h('button', { type: 'button', class: 'tab active', text: 'Table', 'aria-pressed': 'true' });
    const cBtn = h('button', { type: 'button', class: 'tab', text: 'Chart', 'aria-pressed': 'false' });
    const pick = (c) => {
      box.hidden = c; chartBox.hidden = !c;
      tBtn.className = c ? 'tab' : 'tab active'; cBtn.className = c ? 'tab active' : 'tab';
      tBtn.setAttribute('aria-pressed', String(!c)); cBtn.setAttribute('aria-pressed', String(c));
      if (c && !built) { built = true; renderChartPanel(chartBox, shown.columns, shown.rows); }
    };
    tBtn.addEventListener('click', () => pick(false));
    cBtn.addEventListener('click', () => pick(true));
    const parts = [];
    if (last.columns.length && last.rows.length) parts.push(h('div', { class: 'toolbar result-toggle', role: 'group', 'aria-label': 'Result view' }, [tBtn, cBtn]));
    parts.push(box, chartBox);
    mount(out, parts);
    if (last.columns.length && last.rows.length) renderGrid(box, last.columns, last.rows);
    else box.appendChild(h('p', { class: 'muted', text: 'No rows.' }));
    if (chart && last.columns.length && last.rows.length) pick(true);
  }

  async function run(chart) {
    if (!preview || preview.key !== currentKey()) return; // only ever the server-compiled preview
    const { sql, params } = preview;
    statusLine.textContent = 'Running…';
    runBtn.disabled = chartBtn.disabled = true;
    mount(out, []);
    const t0 = Date.now();
    try {
      const res = await request('POST', '/sql', { query: sql, params }, { timeoutMs: 120000 });
      showResult(res, Date.now() - t0, chart);
    } catch (err) {
      statusLine.textContent = '';
      mount(out, errorPanel(err));
    } finally { refreshButtons(); }
  }
  runBtn.addEventListener('click', () => run(false));
  chartBtn.addEventListener('click', () => run(true));
  consoleBtn.addEventListener('click', () => {
    if (preview && preview.key === currentKey() && typeof opts.openInConsole === 'function') opts.openInConsole(preview.sql, preview.params.slice());
  });

  mount(root, [h('section', { class: 'content builder' }, [
    h('h2', { text: 'Query builder' }),
    h('p', { class: 'muted', text: 'Pick a table, columns, filters and aggregates. The server compiles the query; Run executes exactly the SQL shown in the preview.' }),
    form,
    msgs,
    h('h3', { text: 'SQL preview' }),
    previewMsg, sqlBox, paramsBox,
    h('div', { class: 'toolbar' }, [runBtn, chartBtn, consoleBtn]),
    statusLine,
    out,
  ])]);

  const ready = Promise.resolve(loadDict()).then((list) => {
    if (!Array.isArray(list)) {
      mount(form, h('p', { class: 'muted', text: 'Data dictionary not available, so there are no tables to pick from.' }));
      return;
    }
    tables = sortKvLast(list.filter((t) => t && typeof t.name === 'string'));
    drawForm();
  }, () => { mount(form, h('p', { class: 'muted', text: 'Data dictionary not available.' })); });

  return {
    get state() { return st; },
    ready,
    settle: () => inflight,
    flushPreview: () => { schedule.cancel(); inflight = fetchPreview(); return inflight; },
  };
}
