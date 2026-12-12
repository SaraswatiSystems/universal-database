// SQL console: editor with line numbers, run all/selection, params, EXPLAIN,
// results grid (10k cap), typed errors, history, CSV/JSON export.
import { h, mount, errorPanel, cellText, copyText } from '../render.js';
import { renderChartPanel } from '../chart.js';
import { state, update, loadHistory, pushHistory, clearHistory, isTxnLost, endTxn } from '../state.js';
import { runSql } from '../api.js';
import { setViewActions } from '../shortcuts.js';
import { renderGrid, fromObjects, toCsv, toJson, download } from '../grid.js';
import { attachAutocomplete, invalidateSchema } from '../autocomplete.js';
import { loadSaved, storeSaved, mergeSaved, planLines, tablesInStatement } from '../sqlassist.js';
import { getClassifications, mergeColumnClasses, govBadge } from '../governance.js';
import { renderServerSaved } from './assets.js';
import { renderPlan } from './plan.js';
import { showCode } from '../showcode.js';

export const MAX_RESULT_ROWS = 10000;
let draft = '';
let draftParams = '';

/**
 * Preload the editor (palette: open a saved query; query builder: SQL plus its
 * params array, shown as JSON in the Params box). Takes effect on the next render.
 */
export function setDraft(sql, params) {
  draft = String(sql ?? '');
  draftParams = Array.isArray(params) && params.length ? JSON.stringify(params) : '';
}

/** Current draft (sql, params JSON text). */
export function getDraft() { return { sql: draft, params: draftParams }; }

/** Strip string literals and comments so keyword checks only see SQL. */
function stripSql(sql) {
  return sql
    .replace(/'(?:[^']|'')*'/g, "''")
    .replace(/"(?:[^"]|"")*"/g, '""')
    .replace(/--[^\n]*/g, ' ')
    .replace(/\/\*[\s\S]*?\*\//g, ' ');
}

/** Return a warning string if the statement is destructive, else null. */
export function dangerReason(sql) {
  const s = stripSql(sql).toUpperCase();
  if (/\bDROP\b/.test(s)) return 'This statement contains DROP.';
  if (/\bTRUNCATE\b/.test(s)) return 'This statement contains TRUNCATE.';
  // Per statement: split on top-level ';' (stripSql already blanked strings/comments).
  for (const stmt of s.split(';')) {
    if (/\b(DELETE|UPDATE)\b/.test(stmt) && !/\bWHERE\b/.test(stmt)) return 'DELETE/UPDATE without a WHERE clause affects every row.';
  }
  return null;
}

export function renderConsole(root) {
  const gutter = h('pre', { class: 'gutter', 'aria-hidden': 'true' });
  const editor = h('textarea', { spellcheck: 'false', 'aria-label': 'SQL editor', placeholder: 'SELECT * FROM users WHERE id = ?' });
  editor.value = draft;
  const params = h('input', { class: 'params', type: 'text', placeholder: 'Params JSON array, e.g. [1, "a"]', 'aria-label': 'Parameters' });
  params.value = draftParams;
  params.addEventListener('input', () => { draftParams = params.value; });
  const runBtn = h('button', { type: 'button', text: 'Run all', title: 'Ctrl/Cmd+Enter' });
  const selBtn = h('button', { type: 'button', class: 'secondary', text: 'Run selection', title: 'Ctrl/Cmd+Shift+Enter' });
  const explainBtn = h('button', { type: 'button', class: 'secondary', text: 'EXPLAIN', title: 'Ctrl/Cmd+E' });
  const beginBtn = h('button', { type: 'button', class: 'secondary', text: 'Begin' });
  const commitBtn = h('button', { type: 'button', class: 'secondary', text: 'Commit' });
  const rollbackBtn = h('button', { type: 'button', class: 'secondary', text: 'Rollback' });
  const csvBtn = h('button', { type: 'button', class: 'secondary', text: 'Export CSV', disabled: true });
  const jsonBtn = h('button', { type: 'button', class: 'secondary', text: 'Export JSON', disabled: true });
  const txnBanner = h('div', { class: 'banner txn-banner', role: 'status' });
  const txnNotice = h('div');
  let gridHandle = null;
  const statusLine = h('div', { class: 'muted' });
  const out = h('div');
  const historyList = h('ul');
  let last = null; // {columns, rows}

  function refreshGutter() {
    const n = editor.value.split('\n').length;
    const lines = [];
    for (let i = 1; i <= n; i++) lines.push(String(i));
    gutter.textContent = lines.join('\n');
    gutter.scrollTop = editor.scrollTop;
  }
  editor.addEventListener('input', () => { draft = editor.value; refreshGutter(); });
  editor.addEventListener('scroll', () => { gutter.scrollTop = editor.scrollTop; });

  // Open-transaction banner with session id prefix and elapsed time.
  function refreshTxn() {
    const open = !!state.txnSession;
    txnBanner.hidden = !open;
    beginBtn.disabled = open;
    commitBtn.disabled = rollbackBtn.disabled = !open;
    if (open) {
      const secs = Math.max(0, Math.floor((Date.now() - (state.txnStartedAt || Date.now())) / 1000));
      const mm = Math.floor(secs / 60), ss = String(secs % 60).padStart(2, '0');
      txnBanner.textContent = 'Open transaction (session ' + String(state.txnSession).slice(0, 8) + '…) — '
        + mm + ':' + ss + ' elapsed. COMMIT or ROLLBACK to end it; idle transactions are rolled back by the server.';
    }
  }
  const timer = setInterval(() => {
    if (!txnBanner.isConnected) { clearInterval(timer); return; }
    refreshTxn();
  }, 1000);

  function selectedOrAll() {
    const { selectionStart: a, selectionEnd: b } = editor;
    return a !== b ? editor.value.slice(a, b) : editor.value;
  }

  function renderHistory(list) {
    mount(historyList, list.map((q) => h('li', {}, [h('button', {
      type: 'button', text: q.replace(/\s+/g, ' '), title: q,
      on: { click: () => { editor.value = q; draft = q; refreshGutter(); editor.focus(); } },
    })])));
  }

  function parseParams() {
    const raw = params.value.trim();
    if (!raw) return undefined;
    let v;
    try { v = JSON.parse(raw); } catch (_) { throw { type: 'params', message: 'Params must be valid JSON.' }; }
    if (!Array.isArray(v)) throw { type: 'params', message: 'Params must be a JSON array.' };
    return v;
  }

  async function execute(sqlText) {
    const sql = sqlText.trim().replace(/;\s*$/, '');
    if (!sql) return;
    let p;
    try { p = parseParams(); } catch (e) { mount(out, errorPanel(e)); return; }
    const danger = dangerReason(sql);
    if (danger && !window.confirm(danger + '\n\nRun it anyway?')) return;
    renderHistory(pushHistory(sql));
    mount(out, []);
    statusLine.textContent = 'Running…';
    for (const b of [runBtn, selBtn, explainBtn, beginBtn, commitBtn, rollbackBtn]) b.disabled = true;
    mount(txnNotice, []);
    const hadTxn = !!state.txnSession;
    const t0 = performance.now();
    try {
      const res = await runSql(sql, p, { timeoutMs: 120000 });
      const ms = Math.round(performance.now() - t0);
      if (res && res.session_id) update({ txnSession: String(res.session_id), txnStartedAt: Date.now() });
      else if (/^\s*(COMMIT|END|ROLLBACK)\b(?!\s+TO\b)/i.test(sql)) endTxn();
      if (/^\s*(CREATE|DROP|ALTER)\b/i.test(sql)) invalidateSchema();
      const pl = /^\s*EXPLAIN\b/i.test(sql) ? planLines(res) : null;
      if (pl) {
        last = null; csvBtn.disabled = jsonBtn.disabled = true;
        statusLine.textContent = 'Plan in ' + ms + ' ms';
        mount(out, renderPlan(pl));
      } else showResult(res, ms, sql);
    } catch (err) {
      statusLine.textContent = '';
      last = null;
      csvBtn.disabled = jsonBtn.disabled = true;
      if (hadTxn && isTxnLost(err)) {
        endTxn();
        mount(txnNotice, h('div', { class: 'banner', role: 'alert', text: 'The transaction is gone (the server rolled it back, e.g. after the idle timeout). Its uncommitted changes were discarded.' }));
      }
      mount(out, errorPanel(err));
    } finally {
      for (const b of [runBtn, selBtn, explainBtn]) b.disabled = false;
      refreshTxn();
    }
  }

  function showResult(res, ms, sql) {
    if (res && Array.isArray(res.rows)) {
      let rows = res.rows;
      const truncated = rows.length > MAX_RESULT_ROWS || res.truncated === true;
      if (rows.length > MAX_RESULT_ROWS) rows = rows.slice(0, MAX_RESULT_ROWS);
      const isArrays = rows.length && Array.isArray(rows[0]);
      last = isArrays && Array.isArray(res.columns)
        ? { columns: res.columns.map(String), rows }
        : fromObjects(rows);
      statusLine.textContent = rows.length + ' row(s) in ' + ms + ' ms';
      csvBtn.disabled = jsonBtn.disabled = false;
      const parts = [];
      if (truncated) parts.push(h('div', { class: 'banner', text: 'Result truncated to the first ' + MAX_RESULT_ROWS + ' rows. Add a LIMIT or narrow the query.' }));
      const box = h('div');
      const chartBox = h('div', { class: 'chart-panel', hidden: true });
      const clsLine = h('div', { class: 'toolbar gov-tables' });
      if (last.columns.length && last.rows.length) parts.push(resultToggle(box, chartBox));
      parts.push(clsLine, box, chartBox);
      mount(out, parts);
      gridHandle = null;
      if (last.columns.length) {
        gridHandle = renderGrid(box, last.columns, last.rows);
        decorateHeaders(gridHandle, sql, clsLine);
      } else box.appendChild(h('p', { class: 'muted', text: 'No rows.' }));
    } else {
      last = null;
      csvBtn.disabled = jsonBtn.disabled = true;
      statusLine.textContent = 'OK in ' + ms + ' ms';
      const r = res ? res.result : null;
      mount(out, h('pre', { text: 'Result: ' + cellText(r === undefined ? null : r) }));
    }
  }

  // UI2-2a: Table | Chart toggle. The chart is built lazily on first open.
  function resultToggle(box, chartBox) {
    const shown = last;
    let built = false;
    const tBtn = h('button', { type: 'button', class: 'tab active', text: 'Table', 'aria-pressed': 'true' });
    const cBtn = h('button', { type: 'button', class: 'tab', text: 'Chart', 'aria-pressed': 'false' });
    const pick = (chart) => {
      box.hidden = chart; chartBox.hidden = !chart;
      tBtn.className = chart ? 'tab' : 'tab active'; cBtn.className = chart ? 'tab active' : 'tab';
      tBtn.setAttribute('aria-pressed', String(!chart)); cBtn.setAttribute('aria-pressed', String(chart));
      if (chart && !built) {
        built = true;
        renderChartPanel(chartBox, shown.columns, shown.rows, { onCopyCsv: async () => {
          const ok = await copyText(toCsv(shown.columns, shown.rows));
          statusLine.textContent = ok ? 'Chart data copied as CSV.' : 'Clipboard unavailable; use Export CSV.';
        } });
      }
    };
    tBtn.addEventListener('click', () => pick(false));
    cBtn.addEventListener('click', () => pick(true));
    return h('div', { class: 'toolbar result-toggle', role: 'group', 'aria-label': 'Result view' }, [tBtn, cBtn]);
  }

  // UI2-1i: advisory classification badges on result headers, from the cached dictionary
  // (no request when cached; silent when the dictionary is unavailable).
  async function decorateHeaders(handle, sql, line) {
    const tables = tablesInStatement(String(sql || ''));
    if (!tables.length) return;
    const found = await Promise.all(tables.map((t) => getClassifications(t)));
    if (handle !== gridHandle) return; // a newer result replaced this grid
    const merged = mergeColumnClasses(found);
    if (Object.keys(merged).length) handle.setHeaderExtra((c) => govBadge(merged[c]));
    const tb = tables.map((t, i) => [t, found[i] && found[i].table]).filter(([, c]) => c);
    if (tb.length) mount(line, tb.flatMap(([t, c]) => [h('span', { class: 'muted', text: t }), govBadge(c, 'table')]));
  }

  // Show code for the editor SQL (selection if any) and params.
  const code = showCode(() => {
    const query = selectedOrAll().trim().replace(/;\s*$/, '');
    if (!query) throw { type: 'show_code', message: 'The editor is empty.' };
    const p = parseParams(); // throws {type:'params'} on invalid JSON
    return p ? { kind: 'sql', query, params: p } : { kind: 'sql', query };
  });

  runBtn.addEventListener('click', () => execute(editor.value));
  selBtn.addEventListener('click', () => execute(selectedOrAll()));
  const explain = () => {
    const q = selectedOrAll().trim();
    if (q) execute(/^EXPLAIN\b/i.test(q) ? q : 'EXPLAIN ' + q);
  };
  explainBtn.addEventListener('click', explain);
  beginBtn.addEventListener('click', () => execute('BEGIN'));
  commitBtn.addEventListener('click', () => execute('COMMIT'));
  rollbackBtn.addEventListener('click', () => execute('ROLLBACK'));
  setViewActions({
    run: () => execute(editor.value),
    runSelection: () => execute(selectedOrAll()),
    explain,
  });
  // Export in the grid's current (possibly client-sorted) order.
  const exportRows = () => (gridHandle ? gridHandle.getRows() : last.rows);
  csvBtn.addEventListener('click', () => { if (last) download('result.csv', 'text/csv;charset=utf-8', toCsv(last.columns, exportRows())); });
  jsonBtn.addEventListener('click', () => { if (last) download('result.json', 'application/json', toJson(last.columns, exportRows())); });

  // Saved queries (localStorage, SQL text only).
  let saved = loadSaved();
  const savedList = h('ul');
  const savedMsg = h('div', { class: 'muted' });
  function setEditor(q) { editor.value = q; draft = q; refreshGutter(); editor.focus(); }
  function renderSaved() {
    mount(savedList, saved.map((q, i) => h('li', { class: 'saved-item' }, [
      h('button', { type: 'button', class: 'saved-name', text: q.name, title: q.sql, on: { click: () => setEditor(q.sql) } }),
      h('button', { type: 'button', class: 'secondary', text: 'Run', on: { click: () => { setEditor(q.sql); execute(q.sql); } } }),
      h('button', { type: 'button', class: 'secondary', text: 'Rename', on: { click: () => {
        const n = window.prompt('New name', q.name);
        if (n && n.trim()) { const next = saved.slice(); next[i] = { name: n.trim(), sql: q.sql }; saved = storeSaved(next); renderSaved(); }
      } } }),
      h('button', { type: 'button', class: 'secondary', text: 'Delete', on: { click: () => {
        if (window.confirm('Delete saved query "' + q.name + '"?')) { saved = storeSaved(saved.filter((_, j) => j !== i)); renderSaved(); }
      } } }),
    ])));
  }
  const saveBtn = h('button', { type: 'button', class: 'secondary', text: 'Save', on: { click: () => {
    const sql = editor.value.trim();
    if (!sql) return;
    const n = window.prompt('Name for this query');
    if (!n || !n.trim()) return;
    saved = mergeSaved(saved, [{ name: n.trim(), sql }]);
    saved = storeSaved(saved);
    renderSaved();
  } } });
  const exportSaved = h('button', { type: 'button', class: 'secondary', text: 'Export', on: { click: () => {
    download('saved-queries.json', 'application/json', JSON.stringify(saved, null, 2));
  } } });
  const importInput = h('input', { type: 'file', accept: 'application/json,.json', hidden: true, on: { change: async () => {
    const f = importInput.files && importInput.files[0];
    importInput.value = '';
    if (!f) return;
    try {
      if (f.size > 5 * 1024 * 1024) throw new Error('File too large.');
      saved = storeSaved(mergeSaved(saved, JSON.parse(await f.text())));
      savedMsg.textContent = 'Imported.';
      renderSaved();
    } catch (e) { savedMsg.textContent = 'Import failed: ' + (e && e.message ? e.message : 'invalid JSON'); }
  } } });
  const importBtn = h('button', { type: 'button', class: 'secondary', text: 'Import', on: { click: () => importInput.click() } });

  // UI2-1h: server-side saved queries (gated on features.assets; v1 local list stays below).
  const serverSaved = h('div', { class: 'server-saved' });
  renderServerSaved(serverSaved, { info: state.info, getSql: () => editor.value, onOpen: setEditor }).catch(() => { /* panel is optional */ });

  const clearHist = h('button', { type: 'button', class: 'secondary', text: 'Clear', on: { click: () => { clearHistory(); renderHistory([]); } } });

  const editorBox = h('div', { class: 'editor' }, [gutter, editor]);
  attachAutocomplete(editor, editorBox, () => { draft = editor.value; refreshGutter(); });

  mount(root, [h('div', { class: 'console-layout' }, [
    h('section', { class: 'content' }, [
      h('h2', { text: 'SQL Console' }),
      txnBanner, txnNotice,
      editorBox,
      h('div', { class: 'toolbar' }, [runBtn, selBtn, explainBtn, params, csvBtn, jsonBtn, code.button]),
      code.panel,
      h('div', { class: 'toolbar' }, [h('span', { class: 'muted', text: 'Transaction:' }), beginBtn, commitBtn, rollbackBtn]),
      statusLine,
      out,
    ]),
    h('aside', { class: 'history', 'aria-label': 'Saved queries and history' }, [
      serverSaved,
      h('div', { class: 'toolbar' }, [h('strong', { text: 'Saved' }), saveBtn, importBtn, exportSaved, importInput]),
      savedMsg, savedList,
      h('div', { class: 'toolbar' }, [h('strong', { text: 'History' }), clearHist]),
      historyList,
    ]),
  ])]);
  refreshGutter();
  refreshTxn();
  renderHistory(loadHistory());
  renderSaved();
  editor.focus();
}
