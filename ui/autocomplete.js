// Schema-aware autocomplete for the SQL textarea. Edits only textarea.value
// (setRangeText); suggestions render as text via h().
import { h, mount } from './render.js';
import { listTables, getTable } from './api.js';
import { completionContext, suggest, tablesInStatement, aliasesInStatement } from './sqlassist.js';

// Per-session (page load) schema cache.
let tablesP = null;
const colCache = new Map(); // table -> Promise<string[]>

function loadTables() {
  if (!tablesP) {
    tablesP = listTables().then((r) => (r && Array.isArray(r.tables) ? r.tables.map(String) : []))
      .catch(() => { tablesP = null; return []; });
  }
  return tablesP;
}

function loadColumns(t) {
  if (!colCache.has(t)) {
    colCache.set(t, getTable(t).then((r) => (r && Array.isArray(r.columns) ? r.columns.map((c) => String(c.name)) : []))
      .catch(() => { colCache.delete(t); return []; }));
  }
  return colCache.get(t);
}

/** Drop cached schema (e.g. after DDL). */
export function invalidateSchema() {
  tablesP = null;
  colCache.clear();
}

let measureCtx = null;
function charWidth(ta) {
  try {
    if (!measureCtx) measureCtx = document.createElement('canvas').getContext('2d');
    const cs = getComputedStyle(ta);
    measureCtx.font = cs.fontSize + ' ' + cs.fontFamily;
    return measureCtx.measureText('M').width || 8;
  } catch (_) { return 8; }
}

/** Attach autocomplete to textarea `ta` inside positioned container `host`. onEdit() after inserts. */
export function attachAutocomplete(ta, host, onEdit) {
  const list = h('ul', { class: 'ac-list', role: 'listbox', 'aria-label': 'SQL suggestions', hidden: true });
  host.appendChild(list);
  let items = [];
  let sel = 0;
  let ctx = null;
  let seq = 0;

  const isOpen = () => !list.hidden;
  function close() { list.hidden = true; items = []; }

  function position() {
    const cs = getComputedStyle(ta);
    const lh = parseFloat(cs.lineHeight) || 19.5;
    const padL = parseFloat(cs.paddingLeft) || 6;
    const padT = parseFloat(cs.paddingTop) || 6;
    const before = ta.value.slice(0, ctx.start);
    const lineIdx = before.split('\n').length - 1;
    const col = before.length - before.lastIndexOf('\n') - 1;
    let top = ta.offsetTop + padT + (lineIdx + 1) * lh - ta.scrollTop;
    let left = ta.offsetLeft + padL + col * charWidth(ta) - ta.scrollLeft;
    top = Math.max(0, Math.min(top, ta.offsetTop + ta.clientHeight));
    left = Math.max(0, Math.min(left, ta.offsetLeft + ta.clientWidth - 160));
    list.style.top = top + 'px';
    list.style.left = left + 'px';
  }

  function render() {
    mount(list, items.map((it, i) => h('li', {
      role: 'option', class: i === sel ? 'ac-item active' : 'ac-item', 'aria-selected': i === sel ? 'true' : 'false',
      on: { mousedown: (ev) => { ev.preventDefault(); sel = i; accept(); } },
    }, [h('span', { text: it.label }), h('span', { class: 'ac-kind', text: it.kind })])));
    const act = list.children[sel];
    if (act && act.scrollIntoView) act.scrollIntoView({ block: 'nearest' });
  }

  async function refresh(force) {
    const my = ++seq;
    const c = completionContext(ta.value, ta.selectionStart);
    if (ta.selectionStart !== ta.selectionEnd || (!force && !c.prefix && !c.qualifier)) { close(); return; }
    const tables = await loadTables();
    const wanted = new Set(tablesInStatement(c.stmt));
    if (c.qualifier) wanted.add(aliasesInStatement(c.stmt)[c.qualifier] || c.qualifier);
    const columns = {};
    await Promise.all([...wanted].filter((t) => tables.includes(t)).map(async (t) => { columns[t] = await loadColumns(t); }));
    if (my !== seq) return; // stale
    ctx = c;
    items = suggest(c, { tables, columns });
    if (!items.length && force && !c.prefix) items = tables.map((t) => ({ label: t, kind: 'table' })).slice(0, 50);
    if (!items.length) { close(); return; }
    sel = 0;
    list.hidden = false;
    render();
    position();
  }

  function accept() {
    const it = items[sel];
    if (!it || !ctx) { close(); return; }
    ta.focus();
    ta.setRangeText(it.label, ctx.start, ta.selectionStart, 'end');
    close();
    if (onEdit) onEdit();
  }

  ta.addEventListener('input', () => { refresh(false); });
  ta.addEventListener('blur', () => setTimeout(close, 150));
  ta.addEventListener('scroll', () => { if (isOpen()) close(); });
  ta.addEventListener('keydown', (ev) => {
    if (ev.key === ' ' && ev.ctrlKey) { ev.preventDefault(); refresh(true); return; }
    if (!isOpen()) return;
    if (ev.ctrlKey || ev.metaKey || ev.altKey) return;
    if (ev.key === 'ArrowDown') { ev.preventDefault(); sel = (sel + 1) % items.length; render(); }
    else if (ev.key === 'ArrowUp') { ev.preventDefault(); sel = (sel - 1 + items.length) % items.length; render(); }
    else if (ev.key === 'Tab' || ev.key === 'Enter') { ev.preventDefault(); ev.stopPropagation(); accept(); }
    else if (ev.key === 'Escape') { ev.preventDefault(); ev.stopPropagation(); close(); }
    else if (ev.key === 'ArrowLeft' || ev.key === 'ArrowRight' || ev.key === 'Home' || ev.key === 'End') close();
  });
  return { close, invalidate: invalidateSchema };
}
