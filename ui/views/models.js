// Other data models: KV, time-series (SVG chart), column store, vectors, blobs/media, streams, catalog lists.
import { h, svg, mount, errorPanel, cellText } from '../render.js';
import { state } from '../state.js';
import { kv, ts, cs, vec, blob, media, stream, getCatalog, getUsers, getRoles, ftsSearch } from '../api.js';
import { renderGrid, fromObjects, download } from '../grid.js';

// [id, label, feature flag from /ui-api/info (null = always on)]
const PANELS = [
  ['kv', 'Key / Value', null],
  ['ts', 'Time series', 'time_series_engine'],
  ['cs', 'Column store', 'column_store_engine'],
  ['vector', 'Vectors', 'vector_index'],
  ['blob', 'Blobs', 'blob'],
  ['media', 'Media', 'media_api'],
  ['stream', 'Streams', 'streaming'],
  ['fts', 'Full-text search', 'fts'],
  ['catalog', 'Views / procedures / triggers', null],
  ['users', 'Users / roles', null],
];

/** Panels enabled per /ui-api/info features. */
export function visiblePanels(info) {
  const f = (info && info.features) || {};
  return PANELS.filter(([, , flag]) => !flag || f[flag]);
}

function failure(err) {
  if (err && err.status === 403) {
    return h('div', { class: 'banner', role: 'alert', text: 'Not permitted for this user (admin only or missing privilege).' });
  }
  return errorPanel(err);
}

/** Run fn, render its result into out (errors become panels). */
async function into(out, fn) {
  mount(out, h('div', { class: 'muted', text: 'Loading…' }));
  try { mount(out, await fn()); } catch (err) { mount(out, failure(err)); }
}

function grid(objs) {
  const box = h('div');
  const list = Array.isArray(objs) ? objs : [];
  const { columns, rows } = fromObjects(list.map((o) => (o && typeof o === 'object' && !Array.isArray(o) ? o : { value: o })));
  if (!rows.length) return h('div', { class: 'muted', text: 'No rows.' });
  renderGrid(box, columns, rows);
  return box;
}

function kvTable(obj) {
  if (!obj || typeof obj !== 'object') return h('pre', { text: cellText(obj) });
  return h('table', { class: 'meta-table' }, [h('tbody', {}, Object.keys(obj).map((k) =>
    h('tr', {}, [h('th', { text: k }), h('td', { text: cellText(obj[k]) })])))]);
}

const field = (label, input) => h('label', {}, [label + ' ', input]);

/** Parse an optional JSON object of scalar values ({} if blank); throws a typed input error. */
export function parseScalarMap(text, what, stringsOnly) {
  const raw = String(text || '').trim();
  if (!raw) return null;
  let v;
  try { v = JSON.parse(raw); } catch (_) { throw { type: 'input', message: what + ' must be a JSON object.' }; }
  if (!v || typeof v !== 'object' || Array.isArray(v)) throw { type: 'input', message: what + ' must be a JSON object.' };
  for (const x of Object.values(v)) {
    const ok = stringsOnly ? typeof x === 'string' : (x === null || ['string', 'number', 'boolean'].includes(typeof x));
    if (!ok) throw { type: 'input', message: what + (stringsOnly ? ' values must be strings.' : ' values must be scalars.') };
  }
  return v;
}
const inp = (attrs) => h('input', attrs);

// ── KV ────────────────────────────────────────────────────────────
function panelKv(c) {
  const pat = inp({ value: '*', 'aria-label': 'pattern' });
  const key = inp({ placeholder: 'key' });
  const val = h('textarea', { rows: '4', class: 'params', placeholder: 'JSON value (or plain text)' });
  const out = h('div');
  const detail = h('div');
  const load = () => into(out, async () => {
    const r = await kv.keys(pat.value);
    const keys = (r.keys || []).slice().sort();
    return h('ul', { class: 'plain-list' }, keys.map((k) => h('li', {}, [h('button', {
      class: 'secondary', text: k, on: { click: () => { key.value = k; show(); } } })])));
  });
  const show = () => into(detail, async () => {
    const r = await kv.get(key.value);
    val.value = JSON.stringify(r.value, null, 2);
    return h('pre', { text: JSON.stringify(r.value, null, 2) });
  });
  const put = async () => {
    let v = val.value;
    try { v = JSON.parse(v); } catch (_) { /* store as string */ }
    if (!key.value || !window.confirm('Write key "' + key.value + '"?')) return;
    await into(detail, async () => { await kv.put(key.value, v); load(); return h('div', { class: 'muted', text: 'Saved.' }); });
  };
  const del = async () => {
    if (!key.value || !window.confirm('Delete key "' + key.value + '"? This cannot be undone.')) return;
    await into(detail, async () => { const r = await kv.del(key.value); load(); return h('div', { class: 'muted', text: r.deleted ? 'Deleted.' : 'Key not found.' }); });
  };
  mount(c, [h('h2', { text: 'Key / Value' }),
    h('div', { class: 'toolbar' }, [field('Pattern', pat), h('button', { text: 'List keys', on: { click: load } })]), out,
    h('div', { class: 'toolbar' }, [field('Key', key), h('button', { class: 'secondary', text: 'Get', on: { click: show } }),
      h('button', { text: 'Put', on: { click: put } }), h('button', { class: 'secondary', text: 'Delete', on: { click: del } })]),
    val, detail]);
  load();
}

// ── Time series ───────────────────────────────────────────────────
function pointXY(p) {
  if (Array.isArray(p)) return [Number(p[0]), Number(p[1])];
  if (p && typeof p === 'object') return [Number(p.timestamp ?? p.ts ?? p.t), Number(p.value ?? p.v)];
  return [NaN, NaN];
}

const fmt = (n) => (Math.abs(n) >= 1e6 || (Math.abs(n) < 1e-3 && n !== 0) ? n.toExponential(2) : String(Math.round(n * 1000) / 1000));

/** Inline SVG line chart of [ts, value] points (built with createElementNS via svg()). */
export function lineChart(points, { width = 720, height = 260 } = {}) {
  const pts = points.map(pointXY).filter(([x, y]) => Number.isFinite(x) && Number.isFinite(y)).sort((a, b) => a[0] - b[0]);
  if (!pts.length) return h('div', { class: 'muted', text: 'No points to chart.' });
  const L = 60, R = 12, T = 10, B = 30;
  let [x0, x1] = [pts[0][0], pts[pts.length - 1][0]];
  let y0 = Math.min(...pts.map((p) => p[1])), y1 = Math.max(...pts.map((p) => p[1]));
  if (x0 === x1) { x0 -= 1; x1 += 1; }
  if (y0 === y1) { y0 -= 1; y1 += 1; }
  const sx = (x) => L + ((x - x0) / (x1 - x0)) * (width - L - R);
  const sy = (y) => height - B - ((y - y0) / (y1 - y0)) * (height - T - B);
  const ticks = [];
  for (let i = 0; i <= 4; i++) {
    const yv = y0 + ((y1 - y0) * i) / 4, xv = x0 + ((x1 - x0) * i) / 4;
    ticks.push(svg('line', { x1: L, x2: width - R, y1: sy(yv), y2: sy(yv), class: 'chart-grid' }));
    ticks.push(svg('text', { x: L - 6, y: sy(yv), 'text-anchor': 'end', 'dominant-baseline': 'middle', class: 'chart-label', text: fmt(yv) }));
    ticks.push(svg('text', { x: sx(xv), y: height - 8, 'text-anchor': 'middle', class: 'chart-label', text: fmt(xv) }));
  }
  const d = pts.map(([x, y], i) => (i ? 'L' : 'M') + sx(x).toFixed(1) + ' ' + sy(y).toFixed(1)).join(' ');
  return svg('svg', { viewBox: '0 0 ' + width + ' ' + height, width: '100%', class: 'chart', role: 'img', 'aria-label': pts.length + ' points' }, [
    ...ticks,
    svg('line', { x1: L, x2: L, y1: T, y2: height - B, class: 'chart-axis' }),
    svg('line', { x1: L, x2: width - R, y1: height - B, y2: height - B, class: 'chart-axis' }),
    svg('path', { d, class: 'chart-line', fill: 'none' }),
  ]);
}

function panelTs(c) {
  const metric = h('select', {});
  const start = inp({ type: 'number', value: '0', class: 'num' });
  const end = inp({ type: 'number', value: String(Math.ceil(Date.now() / 1000) + 86400), class: 'num' });
  const agg = h('select', {}, ['avg', 'min', 'max', 'sum', 'count'].map((a) => h('option', { value: a, text: a })));
  const n = inp({ type: 'number', value: '100', class: 'num' });
  const tags = inp({ class: 'params', placeholder: 'tags filter JSON, e.g. {"host": "a"}', 'aria-label': 'tags filter' });
  const tg = () => parseScalarMap(tags.value, 'Tags', true);
  const chart = h('div'), out = h('div'), stats = h('div');
  const num = (el) => { const v = Number(el.value); if (!Number.isFinite(v)) throw { type: 'input', message: 'start/end must be numbers' }; return v; };
  const show = (points) => { mount(chart, lineChart(points)); return grid(points.map((p) => (Array.isArray(p) ? { timestamp: p[0], value: p[1], tags: p[2] } : p))); };
  const read = () => into(out, async () => show((await ts.read(metric.value, num(start), num(end), tg())).points || []));
  const latest = () => into(out, async () => show((await ts.latest(metric.value, Math.max(1, Number(n.value) || 10), tg())).points || []));
  const aggregate = () => into(out, async () => kvTable({ aggregation: agg.value, result: (await ts.aggregate(metric.value, num(start), num(end), agg.value, tg())).result }));
  mount(c, [h('h2', { text: 'Time series' }), stats,
    h('div', { class: 'toolbar' }, [field('Metric', metric), field('Start', start), field('End', end),
      h('button', { text: 'Read range', on: { click: read } }), field('Agg', agg),
      h('button', { class: 'secondary', text: 'Aggregate', on: { click: aggregate } }),
      field('Latest n', n), h('button', { class: 'secondary', text: 'Latest', on: { click: latest } })]),
    h('div', { class: 'toolbar' }, [field('Tags', tags)]),
    chart, out]);
  into(stats, async () => kvTable(await ts.stats()));
  ts.metrics().then((r) => mount(metric, (r.metrics || []).map((m) => h('option', { value: m, text: m }))))
    .catch((err) => mount(out, failure(err)));
}

// ── Column store ──────────────────────────────────────────────────
function panelCs(c) {
  const table = h('select', {});
  const cols = inp({ placeholder: 'columns (comma separated, blank = all)' });
  const col = inp({ placeholder: 'column' });
  const fn = h('select', {}, ['sum', 'avg', 'min', 'max', 'count'].map((a) => h('option', { value: a, text: a })));
  const gb = inp({ placeholder: 'group by (optional)' });
  const out = h('div'), stats = h('div');
  const list = (s) => s.split(',').map((x) => x.trim()).filter(Boolean);
  mount(c, [h('h2', { text: 'Column store' }), stats,
    h('div', { class: 'toolbar' }, [field('Table', table), cols,
      h('button', { text: 'Scan', on: { click: () => into(out, async () => grid((await cs.scan(table.value, list(cols.value))).rows)) } })]),
    h('div', { class: 'toolbar' }, [col, fn, gb, h('button', { class: 'secondary', text: 'Aggregate', on: { click: () => into(out, async () => {
      const r = (await cs.aggregate(table.value, col.value, fn.value, gb.value.trim() || null)).result;
      return r && typeof r === 'object' ? kvTable(r) : kvTable({ result: r });
    }) } })]), out]);
  into(stats, async () => kvTable(await cs.stats()));
  cs.tables().then((r) => mount(table, (r.tables || []).map((t) => h('option', { value: t, text: t }))))
    .catch((err) => mount(out, failure(err)));
}

// ── Vectors ───────────────────────────────────────────────────────
function panelVector(c) {
  const q = h('textarea', { rows: '3', class: 'params', placeholder: '[0.1, 0.2, 0.3]' });
  const k = inp({ type: 'number', value: '10', class: 'num' });
  const id = inp({ placeholder: 'vector id' });
  const filters = inp({ class: 'params', placeholder: 'metadata filter JSON, e.g. {"lang": "en"}', 'aria-label': 'metadata filter' });
  const out = h('div'), stats = h('div');
  const search = () => into(out, async () => {
    let v;
    try { v = JSON.parse(q.value); } catch (_) { v = null; }
    if (!Array.isArray(v) || !v.length || !v.every((x) => typeof x === 'number' && Number.isFinite(x))) {
      throw { type: 'input', message: 'Vector must be a JSON array of numbers.' };
    }
    return grid((await vec.search(v, Math.max(1, Number(k.value) || 10), parseScalarMap(filters.value, 'Filters', false))).results);
  });
  mount(c, [h('h2', { text: 'Vectors' }), stats, q,
    h('div', { class: 'toolbar' }, [field('Filters', filters)]),
    h('div', { class: 'toolbar' }, [field('k', k), h('button', { text: 'Search', on: { click: search } }),
      id, h('button', { class: 'secondary', text: 'Get by id', on: { click: () => into(out, async () => kvTable(await vec.get(id.value))) } })]),
    out]);
  into(stats, async () => kvTable(await vec.stats()));
}

// ── Blobs / media ─────────────────────────────────────────────────
function saveBlob(name, b) {
  download(String(name).replace(/[\\/:*?"<>|\u0000-\u001f]/g, '_') || 'download', b.type || 'application/octet-stream', b);
}

function panelBlob(c) {
  const prefix = inp({ placeholder: 'prefix' });
  const out = h('div'), detail = h('div');
  const load = () => into(out, async () => {
    const list = (await blob.list(prefix.value.trim())).blobs || [];
    return h('ul', { class: 'plain-list' }, list.map((b) => {
      const bid = b && typeof b === 'object' ? (b.blob_id ?? b.id ?? '') : b;
      return h('li', {}, [
        h('button', { class: 'secondary', text: String(bid), on: { click: () => into(detail, async () => kvTable(await blob.stat(String(bid)))) } }), ' ',
        h('button', { text: 'Download', on: { click: () => into(detail, async () => {
          saveBlob(bid, await blob.download(String(bid)));
          return h('div', { class: 'muted', text: 'Downloaded ' + bid });
        }) } }),
      ]);
    }));
  });
  mount(c, [h('h2', { text: 'Blobs' }), h('div', { class: 'toolbar' }, [prefix, h('button', { text: 'List', on: { click: load } })]), out, detail]);
  load();
}

function panelMedia(c) {
  const type = inp({ placeholder: 'content type filter' });
  const out = h('div'), detail = h('div');
  const load = () => into(out, async () => {
    const list = (await media.list(type.value.trim())).files || [];
    return h('ul', { class: 'plain-list' }, list.map((f) => {
      const fid = String(f && typeof f === 'object' ? (f.file_id ?? f.id ?? '') : f);
      return h('li', {}, [
        h('button', { class: 'secondary', text: fid, on: { click: () => into(detail, async () => kvTable(await media.meta(fid))) } }), ' ',
        h('button', { text: 'Download', on: { click: () => into(detail, async () => {
          const r = await media.download(fid);
          saveBlob(r.filename || fid, r.blob);
          return h('div', { class: 'muted', text: 'Downloaded ' + (r.filename || fid) });
        }) } }),
      ]);
    }));
  });
  mount(c, [h('h2', { text: 'Media' }), h('div', { class: 'toolbar' }, [type, h('button', { text: 'List', on: { click: load } })]), out, detail]);
  load();
}

// ── Streams ───────────────────────────────────────────────────────
function panelStream(c) {
  const status = h('select', {}, ['', 'in_progress', 'completed', 'cancelled', 'failed'].map((s) => h('option', { value: s, text: s || '(any status)' })));
  const out = h('div'), detail = h('div'), stats = h('div');
  const load = () => into(out, async () => {
    const list = (await stream.sessions(status.value)).sessions || [];
    return h('ul', { class: 'plain-list' }, list.map((s) => {
      const sid = String(s && typeof s === 'object' ? (s.session_id ?? s.id ?? '') : s);
      return h('li', {}, [h('button', { class: 'secondary', text: sid, on: { click: () => into(detail, async () => kvTable(await stream.status(sid))) } })]);
    }));
  });
  mount(c, [h('h2', { text: 'Streams' }), stats, h('div', { class: 'toolbar' }, [status, h('button', { text: 'List sessions', on: { click: load } })]), out, detail]);
  into(stats, async () => kvTable(await stream.stats()));
  load();
}

// ── Full-text search ──────────────────────────────────────────────
function panelFts(c) {
  const q = inp({ class: 'params', placeholder: 'search terms', 'aria-label': 'FTS query' });
  const limit = inp({ type: 'number', value: '10', min: '1', max: '1000', class: 'num' });
  const index = inp({ placeholder: 'source table (optional)', 'aria-label': 'index table' });
  const out = h('div');
  const search = () => into(out, async () => {
    const query = q.value.trim();
    if (!query) throw { type: 'input', message: 'Enter a query.' };
    const n = Math.min(1000, Math.max(1, Math.floor(Number(limit.value)) || 10));
    return grid((await ftsSearch(query, n, index.value.trim() || null)).hits || []);
  });
  q.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') search(); });
  mount(c, [h('h2', { text: 'Full-text search' }),
    h('div', { class: 'toolbar' }, [q, field('Limit', limit), index, h('button', { text: 'Search', on: { click: search } })]), out]);
}

// ── Catalog and admin ─────────────────────────────────────────────
function section(title, list, cols) {
  const rows = (Array.isArray(list) ? list : []).map((o) => {
    const r = {};
    for (const k of cols) if (o && o[k] !== undefined) r[k] = o[k];
    return r;
  });
  return [h('h3', { text: title + ' (' + rows.length + ')' }), grid(rows)];
}

function definitions(list, key, label) {
  const withDef = (Array.isArray(list) ? list : []).filter((o) => o && typeof o[key] === 'string');
  if (!withDef.length) return null;
  return h('details', {}, [h('summary', { text: label }), ...withDef.map((o) => h('div', {}, [
    h('strong', { text: String(o.name) }), h('pre', { text: o[key] })]))]);
}

function panelCatalog(c) {
  const out = h('div');
  mount(c, [h('h2', { text: 'Views / procedures / triggers' }), out]);
  into(out, async () => {
    const r = await getCatalog();
    const procs = (r.procedures || []).map((p) => ({ ...p, params: Array.isArray(p.params)
      ? p.params.map((x) => [x.mode, x.name, x.type].filter(Boolean).join(' ')).join(', ') : p.params }));
    return h('div', {}, [
      ...section('Views', r.views, ['name', 'materialized']), definitions(r.views, 'definition', 'View definitions (admin)'),
      ...section('Procedures', procs, ['name', 'params']), definitions(r.procedures, 'body', 'Procedure bodies (admin)'),
      ...section('Triggers', r.triggers, ['name', 'table', 'timing', 'event', 'enabled']),
      ...section('UDFs', r.udfs, ['name']),
    ]);
  });
}

function panelUsers(c) {
  const users = h('div'), roles = h('div');
  mount(c, [h('h2', { text: 'Users / roles' }), h('h3', { text: 'Users' }), users, h('h3', { text: 'Roles' }), roles]);
  into(users, async () => grid(((await getUsers()).users || []).map((u) => ({ username: u.username, is_active: u.is_active,
    is_superuser: u.is_superuser, roles: u.roles, must_change_password: u.must_change_password,
    created_at: u.created_at, last_login: u.last_login, attributes: u.attributes }))));
  into(roles, async () => grid((await getRoles()).roles || []));
}

const RENDER = { kv: panelKv, ts: panelTs, cs: panelCs, vector: panelVector, blob: panelBlob, media: panelMedia, stream: panelStream, catalog: panelCatalog, users: panelUsers, fts: panelFts };
let current = 'kv';

/** Models view: sidebar of enabled panels + the selected panel. */
export function renderModels(root) {
  const panels = visiblePanels(state.info);
  if (!panels.some(([id]) => id === current)) current = panels.length ? panels[0][0] : null;
  const content = h('section', { class: 'content' });
  const sidebar = h('aside', { class: 'sidebar', 'aria-label': 'Data models' });
  const draw = () => {
    mount(sidebar, [h('h3', { text: 'Data models' }), h('ul', {}, panels.map(([id, label]) =>
      h('li', {}, [h('button', { class: id === current ? 'active' : '', text: label, on: { click: () => { current = id; draw(); } } })])))]);
    if (current) RENDER[current](content);
    else mount(content, h('div', { class: 'muted', text: 'No model panels are enabled.' }));
  };
  mount(root, [sidebar, content]);
  draw();
}
