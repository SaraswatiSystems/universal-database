// Login screen, sidebar table tree grouped by engine, table view with paged rows.
import { h, mount, errorPanel, cellText } from '../render.js';
import { state, update, setToken, sessionGeneration } from '../state.js';
import { getInfo, listTables, getTable, getRows } from '../api.js';
import { renderGrid } from '../grid.js';
import { showCode } from '../showcode.js';
import { getClassifications, getDictionaryList, govBadge, isKvSystem, kvBadge, sortKvLast, ADVISORY_TIP } from '../governance.js';

const PAGE_SIZES = [50, 100, 250, 500, 1000];

// /ui-api/rows filter ops (backend allowlist, WEB_UI.md 7.2).
export const FILTER_OPS = [
  ['=', '='], ['!=', '≠'], ['<', '<'], ['<=', '≤'], ['>', '>'], ['>=', '≥'],
  ['like', 'LIKE'], ['is_null', 'IS NULL'], ['not_null', 'IS NOT NULL'],
];
const NO_VALUE_OPS = new Set(['is_null', 'not_null']);

function typeKind(t) {
  const s = String(t || '').toLowerCase();
  if (/^(int|integer|bigint|smallint|float|double|real|decimal|numeric|number)/.test(s)) return /^(int|integer|bigint|smallint)/.test(s) ? 'int' : 'float';
  if (/^(bool|boolean)$/.test(s)) return 'bool';
  return 'text';
}

/**
 * Build backend filters [{col, op, value}] from builder rows.
 * Throws {type:'filter', message} on invalid input. value is omitted for
 * is_null/not_null and is always a string, number or boolean otherwise.
 */
export function buildFilters(rows, colTypes) {
  const out = [];
  for (const r of rows) {
    if (!r.col) continue;
    if (NO_VALUE_OPS.has(r.op)) { out.push({ col: r.col, op: r.op }); continue; }
    const kind = r.op === 'like' ? 'text' : typeKind(colTypes[r.col]);
    let v = r.value;
    if (kind === 'bool') v = v === 'true';
    else if (kind === 'int' || kind === 'float') {
      if (String(v).trim() === '' || !Number.isFinite(Number(v))) throw { type: 'filter', message: 'Filter on ' + r.col + ' needs a number.' };
      v = Number(v);
      if (kind === 'int' && !Number.isInteger(v)) throw { type: 'filter', message: 'Filter on ' + r.col + ' needs an integer.' };
    } else v = String(v);
    out.push({ col: r.col, op: r.op, value: v });
  }
  return out;
}

/** Login form; onSuccess(info) after /ui-api/info accepts the token. */
export function renderLogin(root, onSuccess, message) {
  const input = h('input', { type: 'password', autocomplete: 'current-password', placeholder: 'Bearer token', 'aria-label': 'Bearer token' });
  const status = h('div');
  const form = h('form', { class: 'login', on: { submit: async (ev) => {
    ev.preventDefault();
    setToken(input.value.trim());
    input.value = '';
    mount(status, h('span', { class: 'muted', text: 'Signing in…' }));
    try {
      const info = await getInfo();
      onSuccess(info);
    } catch (err) {
      mount(status, errorPanel(err));
    }
  } } }, [
    h('h2', { text: 'Sign in' }),
    h('p', { class: 'muted', text: 'Enter the gateway bearer token. It is kept in this tab’s session storage only.' }),
    input,
    h('button', { type: 'submit', text: 'Sign in' }),
    status,
  ]);
  if (message) status.appendChild(errorPanel(message));
  mount(root, form);
  input.focus();
}

/** Browser view: sidebar + table content. */
export async function renderBrowser(root) {
  const sidebar = h('aside', { class: 'sidebar', 'aria-label': 'Tables' }, [h('div', { class: 'muted', text: 'Loading tables…' })]);
  const content = h('section', { class: 'content' }, [h('p', { class: 'muted', text: 'Select a table.' })]);
  mount(root, [sidebar, content]);

  const gen = sessionGeneration();
  let names;
  try {
    const res = await listTables();
    names = Array.isArray(res && res.tables) ? res.tables.map(String).sort() : [];
  } catch (err) {
    mount(sidebar, errorPanel(err));
    return;
  }
  const [details, dictList] = await Promise.all([
    Promise.all(names.map((n) => getTable(n).catch(() => null))),
    getDictionaryList(), // null when the dictionary is unavailable (never throws)
  ]);
  if (gen !== sessionGeneration() || !state.info) return; // logged out meanwhile
  // UI2-KV: the KV backing table is flagged system/backing=kv (dictionary or table meta); badge it, sort it last.
  const dictByName = new Map((dictList || []).filter((e) => e && typeof e.name === 'string').map((e) => [e.name, e]));
  const kvNames = new Set(names.filter((n, i) => isKvSystem(details[i]) || isKvSystem(dictByName.get(n))));
  const groups = new Map();
  names.forEach((n, i) => {
    const eng = (details[i] && details[i].engine) || 'unknown';
    if (!groups.has(eng)) groups.set(eng, []);
    groups.get(eng).push(n);
  });
  for (const [eng, list] of groups) groups.set(eng, sortKvLast(list, (n) => kvNames.has(n)));
  const allKv = (eng) => groups.get(eng).every((n) => kvNames.has(n));
  update({ tables: names });

  const buttons = new Map();
  const select = (name) => {
    for (const [n, b] of buttons) b.classList.toggle('active', n === name);
    update({ selectedTable: name });
    renderTable(content, name);
  };
  const search = h('input', { id: 'table-search', class: 'table-search', type: 'search', placeholder: 'Search tables (/)', 'aria-label': 'Search tables' });
  const groupEls = [];
  search.addEventListener('input', () => {
    const q = search.value.trim().toLowerCase();
    for (const [n, b] of buttons) b.parentNode.hidden = !!q && !n.toLowerCase().includes(q);
    for (const [hd, ul] of groupEls) hd.hidden = [...ul.children].every((li) => li.hidden);
  });
  search.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape') { search.value = ''; search.dispatchEvent(new Event('input')); search.blur(); }
    if (ev.key === 'Enter') {
      const first = [...buttons].find(([, b]) => !b.parentNode.hidden);
      if (first) select(first[0]);
    }
  });
  const kids = [search];
  if (!names.length) kids.push(h('p', { class: 'muted', text: 'No tables.' }));
  for (const eng of sortKvLast([...groups.keys()].sort(), allKv)) {
    const hd = h('h3', { text: eng });
    const ul = h('ul', {}, groups.get(eng).map((n) => {
      const kv = kvNames.has(n) ? kvBadge({ system: true, backing: 'kv' }) : null;
      const b = h('button', { type: 'button', title: n, 'data-table': n, on: { click: () => select(n) } }, [n, kv ? ' ' : null, kv]);
      buttons.set(n, b);
      return h('li', {}, [b]);
    }));
    groupEls.push([hd, ul]);
    kids.push(hd, ul);
  }
  mount(sidebar, kids);
  if (state.selectedTable && names.includes(state.selectedTable)) select(state.selectedTable);
}

/** Table view: schema, indexes, row count, paged sortable rows. */
async function renderTable(content, name) {
  mount(content, h('p', { class: 'muted', text: 'Loading ' + name + '…' }));
  let meta;
  let cls = null; // advisory classifications from the cached dictionary (null: none / unavailable)
  try {
    [meta, cls] = await Promise.all([getTable(name), getClassifications(name)]);
  } catch (err) {
    mount(content, errorPanel(err));
    return;
  }
  if (state.selectedTable !== name) return;
  const colCls = (c) => (cls && cls.columns ? cls.columns[c] : null);
  const cols = Array.isArray(meta.columns) ? meta.columns : [];
  const idx = Array.isArray(meta.indexes) ? meta.indexes : [];

  const schema = h('table', { class: 'meta-table' }, [
    h('thead', {}, [h('tr', {}, ['Column', 'Type', 'Nullable', 'PK', 'Classification'].map((t) => h('th', t === 'Classification' ? { text: t, title: ADVISORY_TIP } : { text: t })))]),
    h('tbody', {}, cols.map((c) => h('tr', {}, [
      h('td', { text: cellText(c.name) }), h('td', { text: cellText(c.type) }),
      h('td', { text: c.nullable ? 'yes' : 'no' }), h('td', { text: c.pk ? 'PK' : '' }),
      h('td', {}, [govBadge(colCls(String(c.name)))]),
    ]))),
  ]);
  const indexes = idx.length
    ? h('table', { class: 'meta-table' }, [
      h('thead', {}, [h('tr', {}, ['Index', 'Columns', 'Unique', 'Kind'].map((t) => h('th', { text: t })))]),
      h('tbody', {}, idx.map((i) => h('tr', {}, [
        h('td', { text: cellText(i.name) }),
        h('td', { text: Array.isArray(i.columns) ? i.columns.join(', ') : cellText(i.columns) }),
        h('td', { text: i.unique ? 'yes' : 'no' }), h('td', { text: cellText(i.kind) }),
      ]))),
    ])
    : h('p', { class: 'muted', text: 'No indexes.' });

  const page = { limit: 100, offset: 0, sort: [] };
  let total = typeof meta.row_count === 'number' ? meta.row_count : null;
  const pageInfo = h('span', { class: 'muted' });
  const prev = h('button', { type: 'button', class: 'secondary', text: '← Prev' });
  const next = h('button', { type: 'button', class: 'secondary', text: 'Next →' });
  const sizeSel = h('select', { 'aria-label': 'Page size' }, PAGE_SIZES.map((n) => h('option', { value: String(n), text: n + ' / page' })));
  sizeSel.value = String(page.limit);
  const gridBox = h('div');
  const errBox = h('div');

  // Filter builder: rows of (column, op, value) combined with AND/OR.
  const colTypes = Object.fromEntries(cols.map((c) => [String(c.name), c.type]));
  const fRows = [];
  let applied = { filters: [], combine: 'and' };
  const fList = h('div', { class: 'filter-list' });
  const combineSel = h('select', { 'aria-label': 'Combine filters' }, [h('option', { value: 'and', text: 'Match ALL (AND)' }), h('option', { value: 'or', text: 'Match ANY (OR)' })]);
  const fStatus = h('span', { class: 'muted' });

  function valueInput(r) {
    const kind = r.op === 'like' ? 'text' : typeKind(colTypes[r.col]);
    if (NO_VALUE_OPS.has(r.op)) return h('span', { class: 'muted filter-val', text: '(no value)' });
    let el;
    if (kind === 'bool') {
      el = h('select', { class: 'filter-val', 'aria-label': 'Value' }, [h('option', { value: 'true', text: 'true' }), h('option', { value: 'false', text: 'false' })]);
      if (r.value !== 'true' && r.value !== 'false') r.value = 'true';
      el.value = r.value;
    } else {
      el = h('input', { class: 'filter-val', 'aria-label': 'Value', type: kind === 'text' ? 'text' : 'number',
        step: kind === 'int' ? '1' : (kind === 'float' ? 'any' : undefined),
        placeholder: r.op === 'like' ? 'pattern, e.g. %abc%' : 'value', value: r.value });
      el.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') applyFilters(); });
    }
    el.addEventListener('input', () => { r.value = el.value; });
    el.addEventListener('change', () => { r.value = el.value; });
    return el;
  }

  function drawFilters() {
    mount(fList, fRows.map((r, i) => {
      const colSel = h('select', { 'aria-label': 'Column' }, cols.map((c) => h('option', { value: String(c.name), text: String(c.name) + ' (' + cellText(c.type) + ')' })));
      colSel.value = r.col;
      const opSel = h('select', { 'aria-label': 'Operator' }, FILTER_OPS.map(([v, t]) => h('option', { value: v, text: t })));
      opSel.value = r.op;
      colSel.addEventListener('change', () => { r.col = colSel.value; r.value = ''; drawFilters(); });
      opSel.addEventListener('change', () => { r.op = opSel.value; drawFilters(); });
      const del = h('button', { type: 'button', class: 'secondary', text: '✕', title: 'Remove filter', 'aria-label': 'Remove filter',
        on: { click: () => { fRows.splice(i, 1); drawFilters(); } } });
      return h('div', { class: 'filter-row' }, [colSel, opSel, valueInput(r), del]);
    }));
    combineSel.hidden = fRows.length < 2;
  }

  function applyFilters() {
    try {
      applied = { filters: buildFilters(fRows, colTypes), combine: combineSel.value === 'or' ? 'or' : 'and' };
    } catch (e) { mount(errBox, errorPanel(e)); return; }
    fStatus.textContent = applied.filters.length ? applied.filters.length + ' filter(s) active' : '';
    page.offset = 0;
    total = null;
    load();
  }
  const addF = h('button', { type: 'button', class: 'secondary', text: '+ Filter', on: { click: () => {
    if (!cols.length) return;
    fRows.push({ col: String(cols[0].name), op: '=', value: '' });
    drawFilters();
  } } });
  const applyF = h('button', { type: 'button', text: 'Apply', on: { click: applyFilters } });
  const clearF = h('button', { type: 'button', class: 'secondary', text: 'Clear', on: { click: () => { fRows.length = 0; drawFilters(); applyFilters(); } } });
  drawFilters();

  // Current /ui-api/rows request (also the show-code action).
  const rowsRequest = () => ({ table: name, limit: page.limit, offset: page.offset, sort: page.sort, filters: applied.filters, combine: applied.combine });
  const code = showCode(() => ({ kind: 'rows', ...rowsRequest() }));

  async function load() {
    mount(errBox, []);
    try {
      const res = await getRows(rowsRequest());
      if (state.selectedTable !== name) return;
      if (typeof res.total === 'number') total = res.total;
      const rows = Array.isArray(res.rows) ? res.rows : [];
      const columns = Array.isArray(res.columns) ? res.columns.map(String) : cols.map((c) => String(c.name));
      renderGrid(gridBox, columns, rows, {
        sort: page.sort[0] || null,
        onSort: (col, dir) => { page.sort = [{ col, dir }]; page.offset = 0; load(); },
        headerExtra: (c) => govBadge(colCls(c)),
      });
      const end = page.offset + rows.length;
      pageInfo.textContent = rows.length
        ? 'Rows ' + (page.offset + 1) + '–' + end + (total !== null ? ' of ' + total : '')
        : 'No rows';
      prev.disabled = page.offset === 0;
      next.disabled = total !== null ? end >= total : rows.length < page.limit;
    } catch (err) {
      mount(errBox, errorPanel(err));
    }
  }
  prev.addEventListener('click', () => { page.offset = Math.max(0, page.offset - page.limit); load(); });
  next.addEventListener('click', () => { page.offset += page.limit; load(); });
  sizeSel.addEventListener('change', () => { page.limit = Number(sizeSel.value); page.offset = 0; load(); });

  mount(content, [
    h('div', { class: 'toolbar' }, [h('h2', { text: name }), govBadge(cls && cls.table, 'table'),
      h('button', { type: 'button', class: 'link', text: 'Data dictionary entry', title: 'Open this table in the data dictionary',
        on: { click: () => { location.hash = '#/catalog/' + encodeURIComponent(name); } } }),
      h('button', { type: 'button', class: 'link', text: 'Quality', title: 'Column profile and freshness for this table',
        on: { click: () => { location.hash = '#/quality/' + encodeURIComponent(name); } } })]),
    h('p', { class: 'muted', text: 'Engine: ' + cellText(meta.engine) + ' · Rows: ' + (total === null ? 'unknown' : total) }),
    h('h3', { text: 'Schema' }), schema,
    h('h3', { text: 'Indexes' }), indexes,
    h('h3', { text: 'Rows' }),
    h('div', { class: 'filters' }, [fList, h('div', { class: 'toolbar' }, [addF, combineSel, applyF, clearF, fStatus])]),
    h('div', { class: 'toolbar' }, [prev, next, sizeSel, pageInfo, code.button]),
    code.panel,
    errBox, gridBox,
  ]);
  load();
}
