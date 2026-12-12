// Results grid: virtualized rows, header sort, cell copy, CSV/JSON/TSV export.
import { h, cellText, clear, append } from './render.js';


/** Convert /sql row dicts to {columns, rows:[[...]]}. */
export function fromObjects(objs) {
  const columns = [];
  const seen = new Set();
  for (const o of objs) {
    if (o && typeof o === 'object') {
      for (const k of Object.keys(o)) if (!seen.has(k)) { seen.add(k); columns.push(k); }
    }
  }
  const rows = objs.map((o) => columns.map((c) => (o && typeof o === 'object' ? o[c] : o)));
  return { columns, rows };
}

function compare(a, b) {
  if (a === b) return 0;
  if (a === null || a === undefined) return -1;
  if (b === null || b === undefined) return 1;
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  return cellText(a).localeCompare(cellText(b), undefined, { numeric: true });
}

export const ROW_HEIGHT = 24;   // must match table.grid td height in app.css
const OVERSCAN = 10;

/** Tab-separated text for clipboard copy. */
export function toTsv(columns, rows) {
  const cell = (v) => cellText(v).replace(/[\t\r\n]/g, ' ');
  return [columns.map(cell).join('\t')].concat(rows.map((r) => r.map(cell).join('\t'))).join('\n') + '\n';
}

async function copyText(text) {
  try { await navigator.clipboard.writeText(text); return true; } catch (_) { return false; }
}

/**
 * Render a virtualized grid into container: only the visible rows (+overscan)
 * exist in the DOM, so 10k+ rows scroll smoothly.
 * opts.sort = {col, dir}; opts.onSort(col, dir) for server-side sort,
 * otherwise sorting is done client-side. Click a cell to select it;
 * Ctrl/Cmd+C copies it; "Copy all" copies every row as TSV.
 * opts.headerExtra(col) returns an optional node shown after the header text.
 */
export function renderGrid(container, columns, rows, opts = {}) {
  clear(container);
  let sort = opts.sort || null;
  let data = rows;
  let selected = null; // {r, c} in data coordinates
  let headerExtra = opts.headerExtra || null; // (col) => Node|null, e.g. a classification badge
  const wrap = h('div', { class: 'grid-wrap', tabindex: '0', role: 'grid', 'aria-rowcount': String(rows.length + 1) });
  const table = h('table', { class: 'grid' });
  const colgroup = h('colgroup');
  const thead = h('thead');
  const tbody = h('tbody');
  const status = h('span', { class: 'muted' });

  // Column widths from a sample (fixed layout keeps widths stable while scrolling).
  const sample = rows.slice(0, 200);
  columns.forEach((c, i) => {
    let w = String(c).length + 3;
    for (const r of sample) w = Math.max(w, Math.min(60, cellText(r[i]).length + 1));
    const col = h('col');
    col.style.width = Math.max(6, w) + 'ch';
    colgroup.appendChild(col);
  });

  function header() {
    clear(thead);
    const tr = h('tr');
    columns.forEach((c, i) => {
      const mark = sort && sort.col === c ? (sort.dir === 'desc' ? ' ▼' : ' ▲') : '';
      const extra = typeof headerExtra === 'function' ? headerExtra(c) : null;
      tr.appendChild(h('th', { scope: 'col', title: 'Sort by ' + c, on: { click: () => toggleSort(c, i) } }, [c + mark, extra ? ' ' : null, extra]));
    });
    thead.appendChild(tr);
  }

  function toggleSort(col, idx) {
    const dir = sort && sort.col === col && sort.dir === 'asc' ? 'desc' : 'asc';
    sort = { col, dir };
    if (opts.onSort) { opts.onSort(col, dir); return; }
    data = rows.slice().sort((a, b) => (dir === 'asc' ? 1 : -1) * compare(a[idx], b[idx]));
    selected = null;
    header();
    wrap.scrollTop = 0;
    paint(true);
  }

  function spacer(px) {
    const td = h('td', { class: 'spacer', colspan: String(Math.max(1, columns.length)) });
    td.style.height = px + 'px';
    return h('tr', { class: 'spacer', 'aria-hidden': 'true' }, [td]);
  }

  let lastRange = '';
  function paint(force) {
    const viewH = wrap.clientHeight || 400;
    const first = Math.max(0, Math.floor(wrap.scrollTop / ROW_HEIGHT) - OVERSCAN);
    const last = Math.min(data.length, Math.ceil((wrap.scrollTop + viewH) / ROW_HEIGHT) + OVERSCAN);
    const key = first + ':' + last;
    if (!force && key === lastRange) return;
    lastRange = key;
    const frag = document.createDocumentFragment();
    if (first > 0) frag.appendChild(spacer(first * ROW_HEIGHT));
    for (let r = first; r < last; r++) {
      const tr = h('tr', { class: r % 2 ? 'odd' : '' });
      const row = data[r];
      for (let c = 0; c < columns.length; c++) {
        const v = row[c];
        const t = cellText(v);
        let cls = v === null || v === undefined ? 'null' : '';
        if (selected && selected.r === r && selected.c === c) cls += ' sel';
        tr.appendChild(h('td', { class: cls.trim() || undefined, text: t, title: t.length > 40 ? t.slice(0, 2000) : undefined, 'data-r': String(r), 'data-c': String(c) }));
      }
      frag.appendChild(tr);
    }
    if (last < data.length) frag.appendChild(spacer((data.length - last) * ROW_HEIGHT));
    clear(tbody);
    tbody.appendChild(frag);
  }

  let raf = 0;
  wrap.addEventListener('scroll', () => {
    if (raf) return;
    raf = requestAnimationFrame(() => { raf = 0; paint(false); });
  });
  tbody.addEventListener('click', (ev) => {
    const td = ev.target && ev.target.closest ? ev.target.closest('td[data-r]') : null;
    if (!td) return;
    selected = { r: Number(td.getAttribute('data-r')), c: Number(td.getAttribute('data-c')) };
    paint(true);
    wrap.focus({ preventScroll: true });
  });
  wrap.addEventListener('keydown', async (ev) => {
    if ((ev.ctrlKey || ev.metaKey) && (ev.key === 'c' || ev.key === 'C') && selected) {
      const sel = window.getSelection ? String(window.getSelection()) : '';
      if (sel) return; // let a normal text selection copy natively
      ev.preventDefault();
      const ok = await copyText(cellText(data[selected.r][selected.c]));
      status.textContent = ok ? 'Cell copied.' : 'Clipboard unavailable.';
    }
  });

  const copyAll = h('button', { type: 'button', class: 'secondary', text: 'Copy all (TSV)', on: { click: async () => {
    const ok = await copyText(toTsv(columns, data));
    status.textContent = ok ? data.length + ' row(s) copied.' : 'Clipboard unavailable.';
  } } });

  header();
  append(table, [colgroup, thead, tbody]);
  wrap.appendChild(table);
  append(container, [wrap, h('div', { class: 'toolbar' }, [copyAll, h('span', { class: 'muted', text: data.length + ' row(s)' }), status])]);
  paint(true);
  // Repaint once laid out (clientHeight is 0 before insertion into the document).
  requestAnimationFrame(() => paint(true));
  return { getRows: () => data, setHeaderExtra: (fn) => { headerExtra = fn; header(); } };
}

/** Escape one CSV cell, neutralising spreadsheet formula injection. */
export function csvCell(v) {
  if (v === null || v === undefined) return '';
  let s = typeof v === 'object' ? JSON.stringify(v) : String(v);
  if (typeof v === 'string' && /^[\s]*[=+\-@]|^[\t\r]/.test(s)) s = "'" + s;
  if (/[",\r\n]/.test(s)) s = '"' + s.replace(/"/g, '""') + '"';
  return s;
}

export function toCsv(columns, rows) {
  const lines = [columns.map(csvCell).join(',')];
  for (const r of rows) lines.push(r.map(csvCell).join(','));
  return lines.join('\r\n') + '\r\n';
}

export function toJson(columns, rows) {
  return JSON.stringify(rows.map((r) => Object.fromEntries(columns.map((c, i) => [c, r[i]]))), null, 2);
}

/** Trigger a client-side download of text content. */
export function download(filename, mime, text) {
  const url = URL.createObjectURL(new Blob([text], { type: mime }));
  const a = h('a', { href: url, download: filename });
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
