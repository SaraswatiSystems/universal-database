// Command palette (Ctrl+K / Cmd+K): fuzzy search over pages, workspaces, tables,
// saved queries, persona switches and theme. Visibility comes from personas.js
// itemVisible (info only); the palette never grants access, the server still checks.
import { h, mount } from './render.js';
import { ITEMS, WORKSPACES, PERSONAS, itemVisible, featureState, navWorkspaces } from './personas.js';

const MAX_RESULTS = 200;

/**
 * Fuzzy subsequence score of query in text (case-insensitive). -1 = no match.
 * Higher is better: contiguous runs, word starts and an exact prefix score more.
 */
export function fuzzyScore(query, text) {
  const q = String(query || '').trim().toLowerCase();
  const t = String(text || '').toLowerCase();
  if (!q) return 0;
  let score = 0;
  let ti = 0;
  let prev = -2;
  for (const ch of q) {
    if (ch === ' ') continue;
    const at = t.indexOf(ch, ti);
    if (at < 0) return -1;
    score += 1;
    if (at === prev + 1) score += 3;
    if (at === 0 || /[\s_\-./:&]/.test(t[at - 1])) score += 2;
    prev = at;
    ti = at + 1;
  }
  if (t.startsWith(q)) score += 5;
  else if (t.includes(q)) score += 3;
  return score - Math.min(t.length, 60) / 100;
}

/**
 * Build palette actions. ctx: {info, persona, tables, saved, theme, go, openTable,
 * openSaved, setPersona, toggleTheme}. Each action: {id, group, label, hint, disabled, run}.
 * Disabled actions (planned / feature off) have no run and are never navigable.
 */
export function buildActions(ctx) {
  const c = ctx || {};
  const info = c.info || null;
  const out = [];
  const call = (fn, ...a) => (typeof fn === 'function' ? () => fn(...a) : null);
  out.push({ id: 'nav:home', group: 'Go to', label: 'Home', hint: 'Persona home', run: call(c.go, 'home') });
  for (const it of ITEMS) {
    if (!itemVisible(info, it)) continue;
    const ws = WORKSPACES.find((w) => w.id === it.ws);
    const fs = featureState(info, it.feature);
    if (it.kind !== 'page') {
      out.push({ id: 'item:' + it.id, group: 'Go to', label: it.label, hint: 'coming in phase ' + it.phase, disabled: true, run: null });
    } else if (fs.state === 'off') {
      out.push({ id: 'item:' + it.id, group: 'Go to', label: it.label, hint: fs.hint, disabled: true, run: null });
    } else {
      out.push({ id: 'item:' + it.id, group: 'Go to', label: it.label, hint: ws ? ws.label : '', run: call(c.go, it.route) });
    }
  }
  if (info) out.push({ id: 'catalog:open', group: 'Go to', label: 'Open data dictionary', hint: 'Descriptions, owners, tags, classification', run: typeof c.openCatalog === 'function' ? call(c.openCatalog, null) : call(c.go, 'catalog') });
  for (const w of navWorkspaces(info, c.persona)) {
    out.push({ id: 'ws:' + w.id, group: 'Workspace', label: w.label, hint: 'Workspace', run: call(c.go, 'ws', w.id) });
  }
  for (const t of Array.isArray(c.tables) ? c.tables : []) {
    out.push({ id: 'table:' + t, group: 'Table', label: String(t), hint: 'Open in table browser', run: call(c.openTable, String(t)) });
    if (typeof c.openQuality === 'function') out.push({ id: 'quality:' + t, group: 'Table', label: 'Quality: ' + String(t), hint: 'Column profile and freshness', run: call(c.openQuality, String(t)) });
    if (typeof c.openCatalog === 'function') out.push({ id: 'catalog:' + t, group: 'Table', label: 'Dictionary: ' + String(t), hint: 'Open in data dictionary', run: call(c.openCatalog, String(t)) });
  }
  for (const q of Array.isArray(c.saved) ? c.saved : []) {
    if (!q || typeof q.name !== 'string') continue;
    out.push({ id: 'saved:' + q.name, group: 'Saved query', label: q.name, hint: 'Open in SQL console', run: call(c.openSaved, q) });
  }
  for (const p of PERSONAS) {
    if (p.id === c.persona) continue;
    out.push({ id: 'persona:' + p.id, group: 'Persona', label: 'Switch persona: ' + p.label, hint: 'Changes home and nav order only', run: call(c.setPersona, p.id) });
  }
  // Explorer methods (admin only; app.js supplies them as pre-built actions).
  if (info && info.is_admin) {
    for (const a of Array.isArray(c.explorerActions) ? c.explorerActions : []) {
      if (a && typeof a.id === 'string' && a.id.startsWith('explorer:')) out.push(a);
    }
  }
  out.push({ id: 'theme', group: 'Settings', label: 'Toggle theme', hint: 'Now: ' + (c.theme || 'system'), run: call(c.toggleTheme) });
  return out;
}

/** Filter and rank actions by query (empty query keeps the original order). */
export function filterActions(actions, query) {
  const q = String(query || '').trim();
  if (!q) return actions.slice(0, MAX_RESULTS);
  const scored = [];
  actions.forEach((a, i) => {
    const s = Math.max(fuzzyScore(q, a.label), fuzzyScore(q, a.group + ' ' + a.label) - 1);
    if (s >= 0) scored.push([s, i, a]);
  });
  scored.sort((x, y) => y[0] - x[0] || x[1] - y[1]);
  return scored.slice(0, MAX_RESULTS).map((x) => x[2]);
}

/** Index of the next enabled action from `from` in direction dir (+1/-1), wrapping; -1 if none. */
export function nextEnabled(list, from, dir) {
  const n = list.length;
  for (let k = 1; k <= n; k++) {
    const i = (((from + dir * k) % n) + n) % n;
    if (!list[i].disabled) return i;
  }
  return -1;
}

// ---- DOM ----
let dlg = null;
let input = null;
let listEl = null;
let statusEl = null;
let getCtx = () => ({});
let actions = [];
let shown = [];
let active = -1;
let prevFocus = null;

/** Register the context provider (called at boot). */
export function installPalette(provider) { getCtx = provider; }

export function isPaletteOpen() { return !!(dlg && dlg.open); }

function optId(i) { return 'palette-opt-' + i; }

function renderList() {
  mount(listEl, shown.map((a, i) => h('li', {
    id: optId(i), role: 'option', class: 'palette-opt' + (i === active ? ' active' : '') + (a.disabled ? ' disabled' : ''),
    'aria-selected': i === active ? 'true' : 'false', 'aria-disabled': a.disabled ? 'true' : null,
    on: {
      mousedown: (ev) => ev.preventDefault(), // keep focus in the input
      click: () => { if (!a.disabled) choose(i); },
    },
  }, [
    h('span', { class: 'palette-group', text: a.group }),
    h('span', { class: 'palette-label', text: a.label }),
    a.hint ? h('span', { class: 'palette-hint', text: a.hint }) : null,
  ])));
  if (active >= 0) {
    input.setAttribute('aria-activedescendant', optId(active));
    const el = listEl.children[active];
    if (el && el.scrollIntoView) el.scrollIntoView({ block: 'nearest' });
  } else input.removeAttribute('aria-activedescendant');
  statusEl.textContent = shown.length ? shown.length + ' results' : 'No matches';
}

function refilter() {
  shown = filterActions(actions, input.value);
  active = shown.length ? nextEnabled(shown, -1, 1) : -1;
  renderList();
}

function choose(i) {
  const a = shown[i];
  if (!a || a.disabled || !a.run) return;
  closePalette(false);
  a.run();
}

function onKey(ev) {
  if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp') {
    ev.preventDefault();
    if (shown.length) { const n = nextEnabled(shown, active < 0 ? (ev.key === 'ArrowDown' ? -1 : 0) : active, ev.key === 'ArrowDown' ? 1 : -1); if (n >= 0) { active = n; renderList(); } }
  } else if (ev.key === 'Home' && ev.ctrlKey) {
    ev.preventDefault(); active = shown.length ? nextEnabled(shown, -1, 1) : -1; renderList();
  } else if (ev.key === 'End' && ev.ctrlKey) {
    ev.preventDefault(); active = shown.length ? nextEnabled(shown, 0, -1) : -1; renderList();
  } else if (ev.key === 'Enter') {
    ev.preventDefault(); if (active >= 0) choose(active);
  } else if (ev.key === 'Escape') {
    ev.preventDefault(); closePalette(true);
  } else if (ev.key === 'Tab') {
    ev.preventDefault(); // focus trap: the input is the only focus stop
    input.focus();
  }
}

function build() {
  input = h('input', {
    type: 'text', class: 'palette-input', role: 'combobox', 'aria-expanded': 'true', 'aria-autocomplete': 'list',
    'aria-controls': 'palette-list', 'aria-label': 'Search commands, pages and tables', placeholder: 'Type a command, page or table…',
    autocomplete: 'off', spellcheck: 'false',
    on: { input: refilter, keydown: onKey },
  });
  listEl = h('ul', { id: 'palette-list', class: 'palette-list', role: 'listbox', 'aria-label': 'Results' });
  statusEl = h('p', { class: 'muted palette-status', 'aria-live': 'polite' });
  dlg = h('dialog', { class: 'dialog palette', role: 'dialog', 'aria-modal': 'true', 'aria-label': 'Command palette' }, [input, listEl, statusEl]);
  dlg.addEventListener('cancel', (ev) => { ev.preventDefault(); closePalette(true); });
  dlg.addEventListener('click', (ev) => { if (ev.target === dlg) closePalette(true); }); // backdrop
  // Focus trap for anything focusable that slips in (e.g. a click on the status line).
  dlg.addEventListener('focusin', (ev) => { if (ev.target !== input) input.focus(); });
  document.body.appendChild(dlg);
}

/** Open the palette (no-op if already open). */
export function openPalette() {
  if (isPaletteOpen()) { input.focus(); input.select(); return; }
  const ctx = getCtx();
  if (!ctx) return; // not logged in
  if (!dlg) build();
  prevFocus = document.activeElement;
  actions = buildActions(ctx);
  input.value = '';
  refilter();
  dlg.showModal();
  input.focus();
  // Tables / explorer methods may not be loaded yet: fetch once, then refresh.
  const lazy = [];
  if (typeof ctx.loadTables === 'function' && !(ctx.tables && ctx.tables.length)) lazy.push(ctx.loadTables);
  if (typeof ctx.loadExplorer === 'function' && !ctx.explorerActions) lazy.push(ctx.loadExplorer);
  if (lazy.length) {
    Promise.allSettled(lazy.map((fn) => Promise.resolve().then(fn))).then(() => {
      if (!isPaletteOpen()) return;
      const next = getCtx();
      if (!next) { closePalette(false); return; }
      actions = buildActions(next);
      refilter();
    }).catch(() => { /* tables / explorer methods are optional */ });
  }
}

/** Close; restore the previous focus unless an action is about to move it. */
export function closePalette(restore = true) {
  if (!dlg || !dlg.open) return;
  dlg.close();
  const p = prevFocus;
  prevFocus = null;
  if (restore && p && p.isConnected && typeof p.focus === 'function') p.focus();
}

/** Toggle (the shortcut handler calls this). */
export function togglePalette() {
  if (isPaletteOpen()) closePalette(true);
  else openPalette();
}
