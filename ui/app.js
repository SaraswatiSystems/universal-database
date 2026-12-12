// Entry point: header (engine info), login, navigation between views.
import { clearDictCache } from './governance.js';
import { h, mount, setText, clear } from './render.js';
import { state, update, getToken, clearToken, endTxn, subscribe, newSession, loadTablesGuarded } from './state.js';
import { getInfo, runSql, listTables } from './api.js';
import { loadTheme, applyTheme, cycleTheme } from './theme.js';
import { installShortcuts, setViewActions, showHelp } from './shortcuts.js';
import { renderLogin, renderBrowser } from './views/browser.js';
import { renderConsole, setDraft } from './views/console.js';
import { renderModels } from './views/models.js';
import { renderFiles } from './views/files.js';
import { renderDashboard } from './views/dashboard.js';
import { renderExplorer, explorerPaletteActions, loadExplorerMethods } from './views/explorer.js';
import { renderHome, renderWorkspace } from './views/home.js';
import { renderCatalog } from './views/catalog.js';
import { renderObserve, stopObserve } from './views/observe.js';
import { renderBuilder } from './views/builder.js';
import { renderDashboards, stopDashboards } from './views/dashboards.js';
import { renderQuality } from './views/quality.js';
import { renderQualityRules } from './views/quality_rules.js';
import { renderUsage } from './views/usage.js';
import { renderAi } from './views/ai.js';
import { renderEvals } from './views/evals.js';
import { renderAiGraph } from './views/ai_graph.js';
import { renderAgents } from './views/agents.js';
import { PERSONAS, ITEMS, getPersona, navWorkspaces, loadPersona, savePersona, itemVisible } from './personas.js';
import { installPalette, openPalette, closePalette } from './palette.js';
import { loadSaved } from './sqlassist.js';

const $ = (id) => document.getElementById(id);

function renderHeader() {
  const info = state.info;
  if (!info) {
    setText($('engine-info'), '');
    clear($('engine-status'));
    $('nav').hidden = true;
    return;
  }
  const feats = info.features && typeof info.features === 'object'
    ? Object.keys(info.features).filter((k) => info.features[k]).sort()
    : [];
  setText($('engine-info'), [
    'v' + (info.version ?? '?'),
    'storage: ' + (info.storage_type ?? '?'),
    'user: ' + (info.principal ?? '(trusted)') + (info.is_admin ? ' [admin]' : ''),
    feats.length ? 'features: ' + feats.join(', ') : '',
  ].filter(Boolean).join(' · '));
  const badges = [];
  if (state.txnSession) badges.push(h('span', { class: 'badge', text: 'TXN open', title: 'An SQL console transaction is open.' }));
  if (info.poisoned) badges.push(h('span', { class: 'badge danger', text: 'POISONED (read-only)', title: 'The engine hit a durability failure and refuses writes.' }));
  else if (info.read_only) badges.push(h('span', { class: 'badge', text: 'read-only' }));
  mount($('engine-status'), badges);
  $('nav').hidden = false;
  renderNav(info);
}

const V1_ROUTES = new Set(['browser', 'console', 'models', 'dashboard', 'files', 'explorer', 'catalog', 'observe', 'builder', 'dashboards', 'quality', 'scorecard', 'usage', 'ai', 'evals', 'ai-graph', 'agents']);

/** Workspace of the current route (for highlighting). */
function currentWorkspace() {
  if (state.view === 'ws') return state.workspace;
  const it = ITEMS.find((i) => i.kind === 'page' && i.route === state.view);
  return it ? it.ws : null;
}

/** Home + workspaces in persona order + persona switcher. Visibility depends on info only. */
function renderNav(info) {
  const persona = getPersona(state.persona);
  $('nav-home').classList.toggle('active', state.view === 'home');
  const cur = currentWorkspace();
  mount($('nav-ws'), navWorkspaces(info, persona.id).map((w) => h('button', {
    type: 'button', class: 'tab' + (w.id === cur ? ' active' : ''), text: w.label,
    on: { click: () => go('ws', w.id) },
  })));
  renderQuickLinks(info);
  // Rebuilding <option>s on every state update would reset an open dropdown:
  // only rebuild when the persona list changes, only set value when it differs.
  const sel = $('persona-select');
  const key = PERSONAS.map((p) => p.id + '=' + p.label).join('|');
  if (sel.dataset.key !== key) {
    mount(sel, PERSONAS.map((p) => h('option', { value: p.id, text: p.label })));
    sel.dataset.key = key;
  }
  if (sel.value !== persona.id) sel.value = persona.id;
}

/** Pinned one-click links to the built v1 pages (visibility from itemVisible only). */
const QUICK = ['browser', 'console', 'models', 'files', 'dashboard'];
function renderQuickLinks(info) {
  const box = $('quick-links');
  const items = QUICK.map((id) => ITEMS.find((i) => i.id === id)).filter((it) => it && itemVisible(info, it));
  const key = items.map((i) => i.id).join(',') + '@' + state.view;
  if (box.dataset.key === key) return;
  box.dataset.key = key;
  mount(box, items.map((it) => h('button', {
    type: 'button', class: 'tab quick' + (state.view === it.route ? ' active' : ''), text: it.label,
    'aria-current': state.view === it.route ? 'page' : null, on: { click: () => go(it.route) },
  })));
}

/** Navigate: a v1 route, 'home', or 'ws' with a workspace id. */
function go(view, workspace = null) {
  if (view !== 'catalog' && catalogFromHash() !== null) location.hash = '';
  if (view !== 'quality' && qualityFromHash() !== null) location.hash = '';
  if (view !== 'scorecard' && scorecardFromHash() !== null) location.hash = '';
  if (view !== 'usage' && usageFromHash()) location.hash = '';
  if (view !== 'ai' && aiFromHash()) location.hash = '';
  if (view !== 'evals' && evalsFromHash()) location.hash = '';
  if (view !== 'ai-graph' && aiGraphFromHash()) location.hash = '';
  if (view !== 'agents' && agentsFromHash()) location.hash = '';
  update({ view, workspace, catalogTable: view === 'catalog' && catalogFromHash() !== null ? state.catalogTable : null,
    qualityTable: view === 'quality' && qualityFromHash() !== null ? state.qualityTable : null,
    scorecardTable: view === 'scorecard' && scorecardFromHash() !== null ? state.scorecardTable : null });
  showView();
}

// Deep link: #/catalog or #/catalog/<table>. Returns the table ('' for the list) or null.
function catalogFromHash() {
  const m = /^#\/catalog(?:\/(.*))?$/.exec(location.hash || '');
  if (!m) return null;
  try { return m[1] ? decodeURIComponent(m[1]) : ''; } catch (_) { return null; }
}

/** Open the dictionary (list or one table) and reflect it in the hash. */
function openCatalog(table) {
  const want = '#/catalog' + (table ? '/' + encodeURIComponent(table) : '');
  update({ catalogTable: table || null });
  if (location.hash !== want) location.hash = want; // hashchange re-renders
  else go('catalog');
}

// Deep link: #/quality or #/quality/<table>. Returns the table ('' for the picker) or null.
function qualityFromHash(hash = location.hash) {
  const m = /^#\/quality(?:\/(.*))?$/.exec(hash || '');
  if (!m) return null;
  try { return m[1] ? decodeURIComponent(m[1]) : ''; } catch (_) { return null; }
}

/** Open the quality tab for a table (or the picker) and reflect it in the hash. */
function openQuality(table) {
  const want = '#/quality' + (table ? '/' + encodeURIComponent(table) : '');
  update({ qualityTable: table || null });
  if (location.hash !== want) location.hash = want; // hashchange re-renders
  else go('quality');
}

// Deep link: #/scorecard or #/scorecard/<table> (quality rules + scorecard, UI2-3g).
function scorecardFromHash(hash = location.hash) {
  const m = /^#\/scorecard(?:\/(.*))?$/.exec(hash || '');
  if (!m) return null;
  try { return m[1] ? decodeURIComponent(m[1]) : ''; } catch (_) { return null; }
}

/** Open the rules/scorecard page for a table (or the picker) and reflect it in the hash. */
function openScorecard(table) {
  const want = '#/scorecard' + (table ? '/' + encodeURIComponent(table) : '');
  update({ scorecardTable: table || null });
  if (location.hash !== want) location.hash = want;
  else go('scorecard');
}

// Deep link: #/usage (cost and usage page).
const usageFromHash = (hash = location.hash) => /^#\/usage\/?$/.test(hash || '');
// Deep link: #/ai (RAG playground).
const aiFromHash = (hash = location.hash) => /^#\/ai\/?$/.test(hash || '');
// Deep link: #/evals (retrieval evals).
const evalsFromHash = (hash = location.hash) => /^#\/evals\/?$/.test(hash || '');
// Deep link: #/ai-graph (knowledge graph + semantic cache).
const aiGraphFromHash = (hash = location.hash) => /^#\/ai-graph\/?$/.test(hash || '');
// Deep link: #/agents (agent console).
const agentsFromHash = (hash = location.hash) => /^#\/agents\/?$/.test(hash || '');

function onHashChange() {
  if (usageFromHash() && state.info) { go('usage'); return; }
  if (aiFromHash() && state.info) { go('ai'); return; }
  if (evalsFromHash() && state.info) { go('evals'); return; }
  if (aiGraphFromHash() && state.info) { go('ai-graph'); return; }
  if (agentsFromHash() && state.info) { go('agents'); return; }
  const sc = scorecardFromHash();
  if (sc !== null && state.info) { update({ scorecardTable: sc || null }); go('scorecard'); return; }
  const q = qualityFromHash();
  if (q !== null && state.info) { update({ qualityTable: q || null }); go('quality'); return; }
  const t = catalogFromHash();
  if (t === null || !state.info) return;
  update({ catalogTable: t || null });
  go('catalog');
}

/** Files tab: admin and a storage with a data_dir (memory has none; the server 404s otherwise). */
function filesAllowed(info) {
  return !!(info && info.is_admin && info.storage_type && info.storage_type !== 'memory');
}

function showView() {
  setViewActions(null);
  stopObserve();
  stopDashboards();
  renderHeader();
  const root = $('app');
  if (!state.info) { renderLogin(root, onLogin); return; }
  const info = state.info;
  if (state.view === 'home') renderHome(root, info, state.persona, (r) => go(r));
  else if (state.view === 'ws') renderWorkspace(root, info, state.workspace, (r) => go(r));
  else if (state.view === 'console') renderConsole(root);
  else if (state.view === 'builder') renderBuilder(root, { openInConsole: (sql, params) => { setDraft(sql, params); go('console'); } });
  else if (state.view === 'models') renderModels(root);
  else if (state.view === 'dashboard') renderDashboard(root);
  else if (state.view === 'files' && filesAllowed(info)) renderFiles(root);
  else if (state.view === 'explorer' && info.is_admin) renderExplorer(root);
  else if (state.view === 'catalog') renderCatalog(root, info, state.catalogTable, openCatalog);
  else if (state.view === 'dashboards') renderDashboards(root, info);
  else if (state.view === 'quality') renderQuality(root, info, state.qualityTable, { persona: state.persona, tables: state.tables, nav: openQuality });
  else if (state.view === 'scorecard') renderQualityRules(root, info, state.scorecardTable, { tables: state.tables, nav: openScorecard });
  else if (state.view === 'observe') renderObserve(root, info, { persona: state.persona });
  else if (state.view === 'usage') renderUsage(root, info);
  else if (state.view === 'ai') renderAi(root, info);
  else if (state.view === 'evals') renderEvals(root, info);
  else if (state.view === 'ai-graph') renderAiGraph(root, info);
  else if (state.view === 'agents' && info.is_admin) renderAgents(root, info);
  else renderBrowser(root);
}

/** Persona for this principal (falls back to the default if storage is blocked). */
function personaHome(info) {
  const persona = loadPersona(info && info.principal);
  const home = getPersona(persona).home;
  return { persona, view: V1_ROUTES.has(home) ? home : 'home', workspace: null };
}

function onPersonaChange(ev) { setPersona(ev.target.value); }

function setPersona(id) {
  if (!PERSONAS.some((p) => p.id === id)) return;
  savePersona(state.info && state.info.principal, id);
  update({ persona: id, view: V1_ROUTES.has(getPersona(id).home) ? getPersona(id).home : 'home', workspace: null });
  showView();
}

/** Start a login: new session generation, drop any previous login's cached lists, refetch tables. */
function startSession(info) {
  newSession();
  clearDictCache(); // advisory classification cache is per login
  update({ info, tables: [], explorerMethods: null, explorerSelected: null, ...personaHome(info) });
  if (catalogFromHash() !== null || qualityFromHash() !== null || scorecardFromHash() !== null || usageFromHash() || aiFromHash() || agentsFromHash()) onHashChange();
  else showView();
  loadTables().catch(() => { /* table list is optional; the palette retries */ });
}

/** Refresh state.tables; results from a previous login are dropped (session generation). */
const loadTables = () => loadTablesGuarded(listTables);

function onLogin(info) { startSession(info); }

async function logout(message, { ask = false } = {}) {
  if (ask && state.txnSession) {
    if (!window.confirm('A transaction is still open. Logging out rolls it back.\n\nLog out anyway?')) return;
    try { await runSql('ROLLBACK', undefined, { timeoutMs: 10000 }); } catch (_) { /* reaper will roll it back */ }
  }
  closePalette(false);
  endTxn();
  setViewActions(null);
  clearToken();
  stopObserve();
  stopDashboards();
  newSession(); // in-flight requests from this login must not write state any more
  clearDictCache();
  update({ info: null, selectedTable: null, tables: [], explorerMethods: null, explorerSelected: null });
  renderHeader();
  renderLogin($('app'), onLogin, message);
}

async function boot() {
  $('nav-home').addEventListener('click', () => go('home'));
  $('persona-select').addEventListener('change', onPersonaChange);
  $('logout').addEventListener('click', () => logout(null, { ask: true }));
  const themeBtn = $('theme-toggle');
  const themeLabel = (t) => { themeBtn.textContent = 'Theme: ' + t; };
  themeLabel(applyTheme(loadTheme()));
  themeBtn.addEventListener('click', () => themeLabel(cycleTheme()));
  $('help').addEventListener('click', showHelp);
  window.addEventListener('hashchange', onHashChange);
  installPalette(() => (state.info ? {
    info: state.info, persona: state.persona, tables: state.tables, saved: loadSaved(), theme: loadTheme(),
    go, setPersona, toggleTheme: () => themeLabel(cycleTheme()),
    openTable: (name) => { update({ selectedTable: name }); go('browser'); },
    openCatalog: (name) => openCatalog(name),
    openQuality: (name) => openQuality(name),
    openSaved: (q) => { setDraft(q.sql); go('console'); },
    loadTables,
    explorerActions: state.info.is_admin && Array.isArray(state.explorerMethods)
      ? explorerPaletteActions(state.info, state.explorerMethods, (name) => { update({ explorerSelected: name }); go('explorer'); })
      : null,
    loadExplorer: state.info.is_admin ? () => loadExplorerMethods() : null,
  } : null));
  $('palette-open').addEventListener('click', () => { if (state.info) openPalette(); });
  installShortcuts();
  subscribe(() => { if (state.info) renderHeader(); });
  window.addEventListener('beforeunload', (ev) => {
    if (!state.txnSession) return;
    ev.preventDefault();
    ev.returnValue = ''; // legacy browsers need returnValue set to show the prompt
  });
  // Try the stored token (or no-auth loopback dev mode).
  try {
    const info = await getInfo();
    startSession(info);
  } catch (err) {
    logout(getToken() && err.status === 401 ? err : null);
  }
}

if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
else boot();
