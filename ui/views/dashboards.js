// Dashboards (UI2-2e): saved assets of kind 'dashboard' whose body is
// {tiles:[{asset_id, chart, title}], refresh_s}. Each tile references a saved
// query asset and runs it with POST /ui-api/assets/<id>/run AS THE VIEWER (the
// server binds the viewer's session identity, so RLS/masking/ACL are the
// viewer's). A failing tile shows only its own error; the referenced query's
// owner and SQL are never fetched or shown. Auto-refresh follows the polling
// rules of WEB_UI_V2.md section 7 (ui/poll.js): default off, min 15 s, paused
// while the tab is hidden.
import { h, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';
import { createPoller } from '../poll.js';
import { sessionGeneration } from '../state.js';
import { buildChart, suggestChart, specToNode, CHART_TYPES } from '../chart.js';
import { VISIBILITIES, parseRoles } from './assets.js';

export const MIN_REFRESH_S = 15;
export const MAX_REFRESH_S = 86400;
export const REFRESH_CHOICES = [0, 15, 30, 60, 300, 900];
export const TILE_UNAVAILABLE = 'tile unavailable';
export const SHARE_WARNING = 'Tiles run with each viewer’s rights: every viewer sees only what their own permissions (RLS, masking, ACLs) allow, and a tile they cannot run shows an error.';
export const TILE_CHARTS = ['table', ...CHART_TYPES];
export const MAX_TILES = 50;
export const MAX_TABLE_ROWS = 200;

const BASE = '/ui-api/assets';
const str = (v) => (typeof v === 'string' ? v : v === null || v === undefined ? '' : String(v));
const enc = (v) => encodeURIComponent(str(v));

/** Run URL of a tile's saved query. */
export const tileRunPath = (assetId) => BASE + '/' + enc(assetId) + '/run';

/** Auto-refresh seconds: 0 = off (default); any positive value is clamped to [15, 86400]. */
export function clampRefresh(v) {
  const n = Number(v);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(MAX_REFRESH_S, Math.max(MIN_REFRESH_S, Math.round(n)));
}

/** Normalise one tile; null when it has no asset id. */
export function normalizeTile(t) {
  if (!t || typeof t !== 'object') return null;
  const id = str(t.asset_id).trim();
  if (!id) return null;
  return { asset_id: id, chart: TILE_CHARTS.includes(t.chart) ? t.chart : 'table', title: str(t.title).slice(0, 200) };
}

/** Normalise a dashboard body to {tiles, refresh_s}. */
export function normalizeBody(b) {
  const body = b && typeof b === 'object' ? b : {};
  const tiles = (Array.isArray(body.tiles) ? body.tiles : []).map(normalizeTile).filter(Boolean).slice(0, MAX_TILES);
  return { tiles, refresh_s: clampRefresh(body.refresh_s) };
}

/** POST body for a new dashboard (PUT sends the same fields minus kind, plus version). */
export function buildSaveBody({ name, visibility = 'private', roles = [], tiles = [], refresh_s = 0 } = {}) {
  const vis = VISIBILITIES.some(([v]) => v === visibility) ? visibility : 'private';
  return {
    kind: 'dashboard',
    name: str(name).trim(),
    visibility: vis,
    roles: vis === 'roles' ? [...new Set((roles || []).map(str).filter(Boolean))] : [],
    body: normalizeBody({ tiles, refresh_s }),
  };
}

/** Filter a list response to well-formed assets of one kind. */
export function normalizeAssets(r, kind) {
  const list = Array.isArray(r) ? r : r && Array.isArray(r.assets) ? r.assets : [];
  return list.filter((a) => a && typeof a === 'object' && a.id !== undefined && a.id !== null && (a.kind === undefined || a.kind === kind));
}

/** Split dashboards into mine / shared with me (by owner == principal). */
export function splitDashboards(list, principal) {
  const mine = [], shared = [];
  for (const a of list) (principal && str(a.owner) === principal ? mine : shared).push(a);
  const by = (x, y) => str(x.name).localeCompare(str(y.name));
  return { mine: mine.sort(by), shared: shared.sort(by) };
}

/**
 * Per-tile error text. Only status and type are used, never the server message,
 * so the referenced asset's SQL or owner cannot leak into the tile.
 */
export function tileErrorText(err) {
  const s = err && typeof err.status === 'number' ? err.status : 0;
  if (s === 404) return TILE_UNAVAILABLE;
  if (s === 403) return 'tile failed: you do not have access to the data behind this tile';
  if (s === 408) return 'tile failed: the query timed out';
  if (s === 400) return 'tile failed: the query could not be run';
  if (s === 0) return 'tile failed: network error';
  return 'tile failed (HTTP ' + s + ')';
}

/** Run one tile as the viewer. Never throws: {ok:true, columns, rows, truncated} or {ok:false, error, status}. */
export async function runTile(req, tile) {
  try {
    const r = await req('POST', tileRunPath(tile.asset_id), {});
    const columns = Array.isArray(r && r.columns) ? r.columns.map(str) : [];
    const rows = Array.isArray(r && r.rows) ? r.rows.filter(Array.isArray) : [];
    return { ok: true, columns, rows, truncated: !!(r && r.truncated) };
  } catch (err) {
    return { ok: false, error: tileErrorText(err), status: err && typeof err.status === 'number' ? err.status : 0 };
  }
}

/** Run every tile independently; one failure never affects the others. */
export function runTiles(req, tiles) {
  return Promise.all(tiles.map((t) => runTile(req, t)));
}

function tableNode(columns, rows) {
  const shown = rows.slice(0, MAX_TABLE_ROWS);
  return h('div', { class: 'tile-table' }, [
    h('table', { class: 'grid' }, [
      h('thead', {}, [h('tr', {}, columns.map((c) => h('th', { text: c })))]),
      h('tbody', {}, shown.map((r) => h('tr', {}, columns.map((_, i) => h('td', { text: cellText(r[i]) }))))),
    ]),
    rows.length > shown.length ? h('p', { class: 'muted', text: 'Showing ' + shown.length + ' of ' + rows.length + ' rows.' }) : null,
  ]);
}

/** Tile body for a run result: chart (via chart.js) or table; falls back to a table when not chartable. */
export function tileBody(tile, res) {
  if (!res) return h('p', { class: 'muted', role: 'status', text: 'Loading…' });
  if (!res.ok) return h('p', { class: 'tile-error', role: 'alert', text: res.error });
  if (!res.rows.length) return h('p', { class: 'muted', text: 'No rows.' });
  const note = res.truncated ? h('p', { class: 'muted', text: 'Results truncated.' }) : null;
  if (tile.chart !== 'table') {
    const sug = suggestChart(res.columns, res.rows);
    if (!sug.message) {
      const built = buildChart(res.columns, res.rows, { ...sug, type: tile.chart, log: false });
      if (built.spec) return h('div', { class: 'tile-chart' }, [specToNode(built.spec), note]);
    }
  }
  return h('div', {}, [tableNode(res.columns, res.rows), note]);
}

/** One tile card; the title is always text. */
export function tileNode(tile, res) {
  return h('section', { class: 'tile', 'aria-label': tile.title || 'Tile' }, [
    h('h4', { class: 'tile-title', text: tile.title || '(untitled)' }),
    tileBody(tile, res),
  ]);
}

// Live poller of the mounted dashboard; stopped on re-render, route change and logout.
let poller = null;
let renderGen = 0;

/** Stop the dashboard auto-refresh (app.js calls this on route change and logout). */
export function stopDashboards() {
  renderGen += 1;
  if (poller) { poller.stop('left'); poller = null; }
}

const isConflict = (err) => !!(err && err.status === 409);
const currentVersion = (err) => (err && err.body && Number.isInteger(err.body.current_version) ? err.body.current_version : null);

/** Version-conflict choice for a dashboard: Reload (discard mine) or Overwrite (retry with the server's version). */
export function buildConflictChoice(err, { onReload, onOverwrite } = {}) {
  const cv = currentVersion(err);
  return h('div', { class: 'banner', role: 'alert' }, [
    h('span', { text: 'This dashboard was changed elsewhere' + (cv !== null ? ' (now version ' + cv + ')' : '') + '. ' }),
    h('button', { type: 'button', class: 'secondary', text: 'Reload', on: { click: () => onReload && onReload() } }),
    cv !== null ? h('button', { type: 'button', class: 'secondary', text: 'Overwrite', on: { click: () => onOverwrite && onOverwrite(cv) } }) : null,
  ]);
}

/**
 * Render the Dashboards page. ctx (tests): {req, clock, doc, generation, confirm, open (dashboard id)}.
 * Returns {show(mode, id), poller()}.
 */
export function renderDashboards(root, info, ctx = {}) {
  stopDashboards();
  const myGen = renderGen;
  const req = ctx.req || request;
  const confirmFn = ctx.confirm || ((m) => window.confirm(m));
  const generation = typeof ctx.generation === 'function' ? ctx.generation : sessionGeneration;
  const gen0 = generation();
  const principal = str(info && info.principal);
  const isAdmin = !!(info && info.is_admin);
  const live = () => myGen === renderGen && generation() === gen0;
  const canEdit = (a) => isAdmin || (principal && str(a.owner) === principal);
  const box = h('div', { class: 'dashboards' });
  mount(root, [box]);

  function stopPoller() { if (poller) { poller.stop('left'); poller = null; } }

  // ── list ──
  async function showList() {
    stopPoller();
    const msg = h('div', { role: 'status' });
    const mineList = h('ul'), sharedList = h('ul');
    mount(box, [
      h('div', { class: 'toolbar' }, [h('h2', { text: 'Dashboards' }),
        h('button', { type: 'button', text: 'New dashboard', on: { click: () => showEdit(null) } })]),
      msg,
      h('h3', { text: 'My dashboards' }), mineList,
      h('h3', { text: 'Shared with me' }), sharedList,
    ]);
    let list;
    try { list = normalizeAssets(await req('GET', BASE + '?kind=dashboard'), 'dashboard'); } catch (err) {
      if (live()) mount(msg, errorPanel(err));
      return;
    }
    if (!live()) return;
    const { mine, shared } = splitDashboards(list, principal);
    const item = (a) => h('li', { class: 'saved-item' }, [
      h('button', { type: 'button', class: 'link', text: str(a.name) || '(unnamed)', on: { click: () => showView(a.id) } }),
      h('span', { class: 'muted', text: ' ' + str(a.visibility) }),
    ]);
    mount(mineList, mine.length ? mine.map(item) : [h('li', { class: 'muted', text: 'None yet.' })]);
    mount(sharedList, shared.length ? shared.map(item) : [h('li', { class: 'muted', text: 'Nothing shared with you.' })]);
  }

  // ── view ──
  async function showView(id) {
    stopPoller();
    const msg = h('div', { role: 'status' });
    mount(box, [msg]);
    let dash;
    try { dash = await req('GET', BASE + '/' + enc(id)); } catch (err) {
      if (!live()) return;
      mount(box, [h('button', { type: 'button', class: 'secondary', text: 'All dashboards', on: { click: showList } }),
        err && err.status === 404 ? h('p', { class: 'muted', text: 'Dashboard not found.' }) : errorPanel(err)]);
      return;
    }
    if (!live()) return;
    const body = normalizeBody(dash && dash.body);
    const grid = h('div', { class: 'tile-grid' });
    const stamp = h('span', { class: 'muted', role: 'status' });
    const draw = (results) => mount(grid, body.tiles.length
      ? body.tiles.map((t, i) => tileNode(t, results ? results[i] : null))
      : [h('p', { class: 'muted', text: 'This dashboard has no tiles.' })]);
    const load = async () => {
      const r = await runTiles(req, body.tiles);
      if (live()) { draw(r); stamp.textContent = 'Updated ' + new Date().toLocaleTimeString(); }
      return r;
    };
    const refreshSel = h('select', { 'aria-label': 'Auto-refresh' }, REFRESH_CHOICES.map((s) =>
      h('option', { value: String(s), text: s ? 'every ' + s + ' s' : 'Off' })));
    refreshSel.value = '0'; // auto-refresh is off until the viewer turns it on
    const startAuto = (secs) => {
      stopPoller();
      const s = clampRefresh(secs);
      if (!s) return;
      poller = createPoller({
        fetch: load, intervalMs: s * 1000, clock: ctx.clock, doc: ctx.doc, generation,
        alive: () => live() && box.isConnected !== false,
      });
      poller.start();
    };
    refreshSel.addEventListener('change', () => startAuto(refreshSel.value));
    const own = canEdit(dash);
    mount(box, [
      h('div', { class: 'toolbar' }, [
        h('button', { type: 'button', class: 'secondary', text: 'All dashboards', on: { click: showList } }),
        h('h2', { text: str(dash.name) || '(unnamed)' }),
        h('button', { type: 'button', class: 'secondary', text: 'Refresh', on: { click: () => { load(); } } }),
        h('label', { class: 'field' }, [h('span', { text: 'Auto-refresh' }), refreshSel]),
        own ? h('button', { type: 'button', class: 'secondary', text: 'Edit', on: { click: () => showEdit(dash) } }) : null,
        own ? h('button', { type: 'button', class: 'secondary', text: 'Delete', on: { click: () => doDelete(dash, msg) } }) : null,
        stamp,
      ]),
      body.refresh_s ? h('p', { class: 'muted', text: 'Suggested auto-refresh: every ' + body.refresh_s + ' s.' }) : null,
      msg, grid,
    ]);
    draw(null);
    await load();
  }

  async function doDelete(dash, msg) {
    if (!confirmFn('Delete dashboard "' + str(dash.name) + '"? The saved queries it uses are kept.')) return;
    const attempt = async (version) => {
      try { await req('DELETE', BASE + '/' + enc(dash.id) + '?version=' + enc(version)); } catch (err) {
        if (!live()) return;
        if (!isConflict(err)) { mount(msg, errorPanel(err)); return; }
        mount(msg, buildConflictChoice(err, { onReload: () => showView(dash.id), onOverwrite: (cv) => attempt(cv) }));
        return;
      }
      if (live()) showList();
    };
    await attempt(dash.version);
  }

  // ── create / edit ──
  async function showEdit(dash) {
    stopPoller();
    const editing = !!(dash && dash.id !== undefined);
    const body = normalizeBody(dash && dash.body);
    const tiles = body.tiles.slice();
    const msg = h('div', { role: 'status' });
    const nameIn = h('input', { type: 'text', value: editing ? str(dash.name) : '', 'aria-label': 'Dashboard name', placeholder: 'Dashboard name', maxlength: '200' });
    const vis = h('select', { 'aria-label': 'Visibility' }, VISIBILITIES.map(([v, t]) => h('option', { value: v, text: t })));
    vis.value = editing && VISIBILITIES.some(([v]) => v === dash.visibility) ? dash.visibility : 'private';
    const rolesIn = h('input', { type: 'text', 'aria-label': 'Roles', placeholder: 'role1, role2', value: editing && Array.isArray(dash.roles) ? dash.roles.join(', ') : '' });
    const rolesField = h('label', { class: 'field', hidden: vis.value !== 'roles' }, [h('span', { text: 'Roles' }), rolesIn]);
    vis.addEventListener('change', () => { rolesField.hidden = vis.value !== 'roles'; });
    const refreshSel = h('select', { 'aria-label': 'Suggested auto-refresh' }, REFRESH_CHOICES.map((s) =>
      h('option', { value: String(s), text: s ? 'every ' + s + ' s' : 'Off' })));
    refreshSel.value = String(body.refresh_s);
    const tileList = h('ol', { class: 'tile-edit-list' });
    const querySel = h('select', { 'aria-label': 'Saved query' });
    const chartSel = h('select', { 'aria-label': 'Chart type' }, TILE_CHARTS.map((c) => h('option', { value: c, text: c })));
    chartSel.value = 'table';
    const titleIn = h('input', { type: 'text', 'aria-label': 'Tile title', placeholder: 'Tile title', maxlength: '200' });
    let queries = [];
    const qname = (id) => { const q = queries.find((x) => str(x.id) === id); return q ? str(q.name) : '(not visible to you)'; };

    const drawTiles = () => mount(tileList, tiles.length ? tiles.map((t, i) => h('li', {}, [
      h('span', { text: (t.title || '(untitled)') + ' · ' + t.chart + ' · ' + qname(t.asset_id) + ' ' }),
      h('button', { type: 'button', class: 'secondary', text: 'Remove', 'aria-label': 'Remove tile ' + (i + 1),
        on: { click: () => { tiles.splice(i, 1); drawTiles(); } } }),
    ])) : [h('li', { class: 'muted', text: 'No tiles yet.' })]);

    const addBtn = h('button', { type: 'button', class: 'secondary', text: 'Add tile', on: { click: () => {
      const id = str(querySel.value);
      if (!id) { mount(msg, errorPanel({ type: 'validation', message: 'Pick a saved query.' })); return; }
      if (tiles.length >= MAX_TILES) { mount(msg, errorPanel({ type: 'validation', message: 'At most ' + MAX_TILES + ' tiles.' })); return; }
      tiles.push(normalizeTile({ asset_id: id, chart: chartSel.value, title: titleIn.value.trim() || qname(id) }));
      titleIn.value = '';
      mount(msg, []);
      drawTiles();
    } } });

    const save = async (version) => {
      const n = nameIn.value.trim();
      const roles = vis.value === 'roles' ? parseRoles(rolesIn.value) : [];
      if (!n) { mount(msg, errorPanel({ type: 'validation', message: 'A name is required.' })); return; }
      if (vis.value === 'roles' && !roles.length) { mount(msg, errorPanel({ type: 'validation', message: 'List at least one role.' })); return; }
      const sb = buildSaveBody({ name: n, visibility: vis.value, roles, tiles, refresh_s: refreshSel.value });
      let saved;
      try {
        if (editing) {
          const { kind, ...fields } = sb; // kind cannot change on PUT
          saved = await req('PUT', BASE + '/' + enc(dash.id), { ...fields, version });
        } else {
          saved = await req('POST', BASE, sb);
        }
      } catch (err) {
        if (!live()) return;
        if (!isConflict(err)) { mount(msg, errorPanel(err)); return; }
        mount(msg, buildConflictChoice(err, {
          onReload: () => showView(dash.id),
          onOverwrite: (cv) => { mount(msg, []); save(cv); },
        }));
        return;
      }
      if (live()) showView(saved && saved.id !== undefined ? saved.id : dash.id);
    };

    mount(box, [
      h('div', { class: 'toolbar' }, [
        h('button', { type: 'button', class: 'secondary', text: 'All dashboards', on: { click: showList } }),
        h('h2', { text: editing ? 'Edit dashboard' : 'New dashboard' }),
      ]),
      h('form', { class: 'save-dialog', 'aria-label': 'Dashboard', on: { submit: (ev) => { ev.preventDefault(); save(editing ? dash.version : undefined); } } }, [
        h('label', { class: 'field' }, [h('span', { text: 'Name' }), nameIn]),
        h('h3', { text: 'Tiles' }), tileList,
        h('div', { class: 'toolbar' }, [
          h('label', { class: 'field' }, [h('span', { text: 'Saved query' }), querySel]),
          h('label', { class: 'field' }, [h('span', { text: 'Chart' }), chartSel]),
          h('label', { class: 'field' }, [h('span', { text: 'Title' }), titleIn]),
          addBtn,
        ]),
        h('label', { class: 'field' }, [h('span', { text: 'Suggested auto-refresh' }), refreshSel]),
        h('label', { class: 'field' }, [h('span', { text: 'Visibility' }), vis]),
        rolesField,
        h('p', { class: 'banner share-warning', role: 'note', text: SHARE_WARNING }),
        h('div', { class: 'toolbar' }, [
          h('button', { type: 'submit', text: 'Save' }),
          h('button', { type: 'button', class: 'secondary', text: 'Cancel', on: { click: () => (editing ? showView(dash.id) : showList()) } }),
        ]),
        msg,
      ]),
    ]);
    drawTiles();
    try { queries = normalizeAssets(await req('GET', BASE + '?kind=query'), 'query'); } catch (err) {
      if (live()) mount(msg, errorPanel(err));
    }
    if (!live()) return;
    queries.sort((x, y) => str(x.name).localeCompare(str(y.name)));
    mount(querySel, [h('option', { value: '', text: queries.length ? '(pick a saved query)' : '(no saved queries visible)' }),
      ...queries.map((q) => h('option', { value: str(q.id), text: str(q.name) || '(unnamed)' }))]);
    querySel.value = '';
    drawTiles();
  }

  const show = (mode, id) => (mode === 'view' ? showView(id) : mode === 'edit' ? showEdit(id) : showList());
  const ready = ctx.open !== undefined && ctx.open !== null ? showView(ctx.open) : showList();
  return { show, ready, poller: () => poller };
}
