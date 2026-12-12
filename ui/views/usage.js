// Cost and usage page (UI2-5e), route #/usage, wired to the UI2-5b routes (http_gateway._ui_usage,
// ui_usage.py). Decisions (WEB_UI_V2.md section 11): counters are "since process start", cost is
// "proxy units, not money", per-principal usage is admin-only (others see "My usage").
//
// Real response shapes (every response also carries epoch, label, started, units, cache_ttl_s, generated):
//   summary -> {totals:{requests, sql_statements, latency_total_ms, latency_max_ms, rows_returned, errors},
//        scope:'all'|'self', principal_count:int|null, prices_configured,
//        storage:{kind, tables, bytes|null, bytes_estimate|null, rows|null}}
//   me -> {principal, totals, tables:[{table, ...counters}]}
//   principals (admin) -> {scope, principals:[{principal, ...counters}]}
//   tables -> {available, storage_kind, truncated, rows_per_day_note, tables:[{table, engine, rows|null,
//        bytes|null, bytes_estimate|null, rows_restricted, rows_per_day:null, last_read|null, idle}]}
//   engines -> {available, storage_kind, engines:[{engine, tables, rows, bytes, bytes_estimate}],
//        blob_savings:null|{dedup_bytes_saved, dedup_ratio, blob_bytes, chunk_bytes}} (savings admin-only)
// The memory engine reports bytes null (estimate only); `available:false` degrades to a message.
// All server strings are rendered as text via render.js; the chart goes through chart.js/svg().
import { h, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';
import { buildChart, specToNode, formatNumber } from '../chart.js';

export const NOT_AVAILABLE = 'not available on this server';
export const SINCE_LABEL = 'since process start';
export const PROXY_LABEL = 'proxy units, not money';
export const TOP_N = 10;
export const RESTRICTED = 'restricted';

export const USAGE_PATHS = {
  summary: '/ui-api/usage/summary',
  me: '/ui-api/usage/me',
  principals: '/ui-api/usage/principals',
  tables: '/ui-api/usage/tables',
  engines: '/ui-api/usage/engines',
};

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const arr = (v) => (Array.isArray(v) ? v : []);
const num = (v) => (isNum(v) ? formatNumber(v) : 'n/a');
const when = (ts) => (isNum(ts) ? new Date(ts * 1000).toISOString().replace('T', ' ').slice(0, 19) + ' UTC' : 'never');

/** Human bytes text (binary units), 'n/a' when not a finite number. */
export function bytesText(v) {
  if (!isNum(v) || v < 0) return 'n/a';
  const u = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let x = v; let i = 0;
  while (x >= 1024 && i < u.length - 1) { x /= 1024; i++; }
  return (i === 0 ? String(Math.round(x)) : x.toFixed(1)) + ' ' + u[i];
}

/** Size used for ranking: real bytes, else the memory-engine estimate, else null. */
export function sizeOf(t) {
  if (!t || t.rows_restricted === true) return null;
  if (isNum(t.bytes)) return t.bytes;
  return isNum(t.bytes_estimate) ? t.bytes_estimate : null;
}

/** Bytes cell: real bytes, "~X (estimate)", "restricted" on RLS tables, else n/a. */
export function sizeText(t) {
  if (t && t.rows_restricted === true) return RESTRICTED;
  if (t && isNum(t.bytes)) return bytesText(t.bytes);
  if (t && isNum(t.bytes_estimate)) return '~' + bytesText(t.bytes_estimate) + ' (estimate)';
  return 'n/a';
}

/** Rows cell: "restricted" (never 0) on RLS tables, n/a when unknown. */
export function rowsText(t) {
  if (t && t.rows_restricted === true) return RESTRICTED;
  return t && isNum(t.rows) ? num(t.rows) : 'n/a';
}

/** Top tables by size, largest first (restricted / unknown sizes dropped). */
export function topTables(tables, n = TOP_N) {
  return arr(tables).filter((t) => t && sizeOf(t) !== null).slice().sort((a, b) => sizeOf(b) - sizeOf(a)).slice(0, n);
}

/** Tables by growth (rows_per_day), fastest first. */
export function growthTables(tables, n = TOP_N) {
  return arr(tables).filter((t) => t && isNum(t.rows_per_day)).slice()
    .sort((a, b) => b.rows_per_day - a.rows_per_day).slice(0, n);
}

/** Idle tables (server `idle` flag: no reads since process start). */
export function idleTables(tables) {
  return arr(tables).filter((t) => t && t.idle === true);
}

/** True only when an admin views and a price table is configured. */
export function showPriceEditor(info, summary) {
  if (!(info && info.is_admin)) return false;
  return !!(summary && (summary.prices_configured === true || (summary.prices && typeof summary.prices === 'object')));
}

const counterRows = (t) => [
  ['Requests', num(t.requests)], ['SQL statements', num(t.sql_statements)],
  ['Rows returned', num(t.rows_returned)], ['Errors', num(t.errors)],
  ['Total latency', isNum(t.latency_total_ms) ? num(Math.round(t.latency_total_ms)) + ' ms' : 'n/a'],
  ['Max latency', isNum(t.latency_max_ms) ? num(Math.round(t.latency_max_ms)) + ' ms' : 'n/a'],
];

const dl = (pairs) => h('dl', { class: 'usage-stats' }, pairs.flatMap(([k, v]) => [h('dt', { text: k }), h('dd', { text: v })]));

function table(headers, rows) {
  return h('table', { class: 'grid' }, [
    h('thead', {}, [h('tr', {}, headers.map((x) => h('th', { text: x })))]),
    h('tbody', {}, rows.map((r) => h('tr', {}, r.map((c) => h('td', { text: cellText(c) }))))),
  ]);
}

const panel = (title, children) => h('section', { class: 'usage-panel tile' }, [h('h3', { class: 'tile-title', text: title }), ...children]);
const na = (what, err) => (err && err.status === 404
  ? h('p', { class: 'placeholder', role: 'status', text: what + ' ' + NOT_AVAILABLE + '.' })
  : errorPanel(err));
const unavailable = (d) => d && d.available === false;

function bytesChart(top) {
  const res = buildChart(['table', 'bytes'], top.map((t) => [String(t.table), sizeOf(t)]), { type: 'bar', x: 'table', y: ['bytes'] });
  if (!res.spec) return h('p', { class: 'muted', text: res.message || 'Nothing to chart.' });
  return h('div', { class: 'usage-chart' }, [specToNode(res.spec)]);
}

function tablesPanels(d) {
  if (unavailable(d)) {
    const msg = 'Storage sizes are not available on this engine' + (d.reason ? ' (' + cellText(d.reason) + ')' : '') + '.';
    return [panel('Top tables by bytes', [h('p', { class: 'muted', text: msg })])];
  }
  const all = arr(d && d.tables).filter((t) => t && typeof t === 'object');
  const top = topTables(all);
  const grow = growthTables(all);
  const idle = idleTables(all);
  const noBytes = all.length && !all.some((t) => isNum(t.bytes));
  const memNote = noBytes && all.some((t) => isNum(t.bytes_estimate))
    ? h('p', { class: 'muted', text: 'Storage bytes are not available on this engine' + (d.storage_kind ? ' (' + cellText(d.storage_kind) + ')' : '') + '; in-memory estimates shown.' })
    : null;
  const restricted = all.filter((t) => t.rows_restricted === true);
  const list = top.concat(restricted.slice(0, TOP_N));
  return [
    panel('Top tables by bytes', list.length ? [memNote, top.length ? bytesChart(top) : null,
      table(['Table', 'Engine', 'Bytes', 'Rows', 'Last read'], list.map((t) => [t.table, t.engine ?? '', sizeText(t), rowsText(t), when(t.last_read)])),
      restricted.length ? h('p', { class: 'muted', text: 'Row and byte counts are ' + RESTRICTED + ' on tables with row-level security.' }) : null,
      d && d.truncated ? h('p', { class: 'muted', text: 'Showing the largest tables only.' }) : null]
      : [h('p', { class: 'muted', text: 'No table sizes reported.' })]),
    panel('Growth', grow.length
      ? [table(['Table', 'Rows per day', 'Rows'], grow.map((t) => [t.table, num(t.rows_per_day), rowsText(t)]))]
      : [h('p', { class: 'muted', text: 'No growth data yet' + (d && typeof d.rows_per_day_note === 'string' ? ' (' + d.rows_per_day_note + ')' : '') + '.' })]),
    panel('Idle tables', idle.length
      ? [h('p', { class: 'muted', text: 'No reads ' + SINCE_LABEL + '.' }),
        h('ul', { class: 'usage-idle' }, idle.map((t) => h('li', { text: cellText(t.table) + ' (' + sizeText(t) + ')' })))]
      : [h('p', { class: 'muted', text: 'No idle tables.' })]),
  ];
}

function enginesPanel(d, admin, tablesD) {
  if (unavailable(d)) return panel('Per-engine split', [h('p', { class: 'muted', text: 'Not available on this engine.' })]);
  const rows = arr(d && d.engines).filter((e) => e && typeof e === 'object');
  if (!rows.length) return panel('Per-engine split', [h('p', { class: 'muted', text: 'No engine totals reported.' })]);
  const bs = admin && d.blob_savings && typeof d.blob_savings === 'object' ? d.blob_savings : null;
  const all = admin ? [] : restrictedCount(tablesD) === null ? null : tablesD.tables;
  const nFor = (e) => (all === null ? null : all.filter((t) => t && t.rows_restricted === true && (t.engine ?? 'unknown') === e.engine).length);
  return panel('Per-engine split', [table(['Engine', 'Bytes', 'Tables', 'Rows', 'Savings'],
    rows.map((e) => [e.engine, partialText(sizeText(e), nFor(e)), isNum(e.tables) ? num(e.tables) : 'n/a',
      partialText(isNum(e.rows) ? num(e.rows) : 'n/a', nFor(e)),
      isNum(e.savings_bytes) ? bytesText(e.savings_bytes) : ''])),
  bs ? dl([['Blob dedup saved', bytesText(bs.dedup_bytes_saved)], ['Dedup ratio', isNum(bs.dedup_ratio) ? bs.dedup_ratio.toFixed(2) : 'n/a'],
    ['Blob bytes', bytesText(bs.blob_bytes)], ['Chunk bytes', bytesText(bs.chunk_bytes)]]) : null]);
}

/** Count of restricted tables in a /tables response; null when it is not loaded / unavailable. */
export function restrictedCount(d, admin = false) {
  if (admin) return 0; // admin totals cover every table; nothing is restricted for an admin
  if (!d || unavailable(d) || !Array.isArray(d.tables) || d.truncated === true) return null;
  return d.tables.filter((t) => t && t.rows_restricted === true).length;
}

/**
 * Qualify a total that the server summed over non-restricted tables only.
 * n === 0: as is; n > 0: "X+ (excludes n restricted tables)"; n === null: "X (visible tables only)".
 */
export function partialText(text, n, unit = '') {
  if (text === 'n/a') return text;
  if (n === 0) return text + unit;
  if (n === null || n === undefined) return text + unit + ' (visible tables only)';
  return text + '+' + unit + ' (excludes ' + n + ' restricted table' + (n === 1 ? '' : 's') + ')';
}

function storageRows(st, n) {
  if (!st || typeof st !== 'object') return [];
  const b = isNum(st.bytes) ? bytesText(st.bytes) : isNum(st.bytes_estimate) ? '~' + bytesText(st.bytes_estimate) + ' (estimate)' : 'n/a';
  return [['Storage engine', cellText(st.kind ?? 'n/a')], ['Tables', num(st.tables)],
    ['Bytes', partialText(b, n)], ['Rows', partialText(isNum(st.rows) ? num(st.rows) : 'n/a', n, ' rows')]];
}

function principalsPanel(d) {
  const rows = arr(d && d.principals).filter((p) => p && typeof p === 'object');
  return panel('Queries by principal', rows.length
    ? [table(['Principal', 'Requests', 'SQL statements', 'Rows returned', 'Errors'],
      rows.map((p) => [p.principal, num(p.requests), num(p.sql_statements), num(p.rows_returned), num(p.errors)]))]
    : [h('p', { class: 'muted', text: 'No usage recorded yet.' })]);
}

function mePanel(d) {
  const totals = d && d.totals && typeof d.totals === 'object' ? d.totals : {};
  const tables = arr(d && d.tables).filter((t) => t && typeof t === 'object');
  return panel('My usage', [dl(counterRows(totals)),
    tables.length ? table(['Table', 'Requests', 'Rows returned'], tables.map((t) => [t.table, num(t.requests), num(t.rows_returned)])) : null]);
}

function priceEditor(summary, req, status) {
  const p = summary.prices && typeof summary.prices === 'object' ? summary.prices : {};
  const cur = h('input', { type: 'text', 'aria-label': 'Currency', maxlength: '3', pattern: '[A-Z]{3}', value: typeof p.currency === 'string' ? p.currency : '' });
  const gb = h('input', { type: 'number', min: '0', step: 'any', 'aria-label': 'Price per GB-month', value: isNum(p.per_gb_month) ? String(p.per_gb_month) : '' });
  const q = h('input', { type: 'number', min: '0', step: 'any', 'aria-label': 'Price per 1000 queries', value: isNum(p.per_1000_queries) ? String(p.per_1000_queries) : '' });
  async function save(ev) {
    if (ev && ev.preventDefault) ev.preventDefault();
    const body = { currency: String(cur.value).trim(), per_gb_month: Number(gb.value), per_1000_queries: Number(q.value) };
    if (!/^[A-Z]{3}$/.test(body.currency) || !(body.per_gb_month >= 0) || !(body.per_1000_queries >= 0)
      || !Number.isFinite(body.per_gb_month) || !Number.isFinite(body.per_1000_queries)) {
      status.textContent = 'Currency must be three capital letters; prices must be non-negative numbers.';
      return;
    }
    if (typeof p.id !== 'string' || !isNum(p.version)) { status.textContent = 'Price table cannot be edited here: ' + NOT_AVAILABLE + '.'; return; }
    try {
      await req('PUT', '/ui-api/assets/' + encodeURIComponent(p.id), { version: p.version, body });
      status.textContent = 'Prices saved.';
    } catch (err) {
      status.textContent = err && err.status === 404 ? 'Saving prices ' + NOT_AVAILABLE + '.' : 'Save failed: ' + cellText(err && err.message);
    }
  }
  return panel('Price table (admin)', [
    h('form', { class: 'usage-prices', on: { submit: save } }, [
      h('label', {}, ['Currency ', cur]), h('label', {}, ['Per GB-month ', gb]), h('label', {}, ['Per 1000 queries ', q]),
      h('button', { type: 'submit', text: 'Save prices' }),
    ]),
  ]);
}

/**
 * Render the page. ctx: {req} (defaults to api.request). Returns {ready} (resolves after all loads).
 * Non-admins never request /principals and never see a principals list, even if the server sends one.
 */
export function renderUsage(root, info, ctx = {}) {
  const req = ctx.req || request;
  const admin = !!(info && info.is_admin);
  const status = h('p', { class: 'muted', role: 'status' });
  const summaryBox = h('div', {}, [h('p', { class: 'muted', text: 'Loading...' })]);
  const grid = h('div', { class: 'tile-grid usage-grid' });
  const who = h('div');
  const prices = h('div');
  mount(root, [h('section', { class: 'content usage' }, [
    h('h2', { text: 'Cost and usage' }),
    h('p', { class: 'usage-labels' }, [
      h('span', { class: 'chip', text: SINCE_LABEL }), ' ', h('span', { class: 'chip', text: PROXY_LABEL }),
    ]),
    summaryBox, grid, who, prices, status,
  ])]);

  const get = (p) => req('GET', p).then((d) => ({ d }), (err) => ({ err }));
  const ready = (async () => {
    const [s, t, e, w] = await Promise.all([get(USAGE_PATHS.summary), get(USAGE_PATHS.tables), get(USAGE_PATHS.engines),
      get(admin ? USAGE_PATHS.principals : USAGE_PATHS.me)]);
    if (s.err) mount(summaryBox, [na('Usage summary', s.err)]);
    else {
      const totals = s.d && s.d.totals && typeof s.d.totals === 'object' ? s.d.totals : {};
      const self = s.d && s.d.scope === 'self';
      const extra = isNum(s.d && s.d.principal_count) ? [['Principals', num(s.d.principal_count)]] : [];
      const label = s.d && typeof s.d.label === 'string' ? s.d.label : SINCE_LABEL;
      const units = s.d && typeof s.d.units === 'string' ? s.d.units : PROXY_LABEL;
      mount(summaryBox, [panel((self ? 'My totals' : 'All usage') + ' (' + label + ')', [dl(counterRows(totals).concat(extra, storageRows(s.d && s.d.storage, admin || (s.d && s.d.scope === 'all') ? 0 : t.err ? null : restrictedCount(t.d)))),
        h('p', { class: 'muted', text: 'Costs here are ' + units + ': bytes stored and query counts.' }),
        isNum(s.d && s.d.started) ? h('p', { class: 'muted', text: 'Counting since ' + when(s.d.started) + '.' }) : null])]);
    }
    mount(grid, [...(t.err ? [panel('Tables', [na('Table usage', t.err)])] : tablesPanels(t.d)),
      e.err ? panel('Per-engine split', [na('Engine totals', e.err)]) : enginesPanel(e.d, admin, t.err ? null : t.d)]);
    if (w.err) mount(who, [panel(admin ? 'Queries by principal' : 'My usage', [na(admin ? 'Per-principal usage' : 'Your usage', w.err)])]);
    else mount(who, [admin ? principalsPanel(w.d) : mePanel(w.d)]);
    if (!s.err && showPriceEditor(info, s.d)) mount(prices, [priceEditor(s.d, req, status)]);
  })();
  return { ready };
}
