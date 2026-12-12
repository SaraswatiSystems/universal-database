// API explorer (TODO UI2-0f, WEB_UI_V2.md section 7): admin-only forms over the
// allowlisted facade methods from GET /ui-api/explorer/methods. Client checks
// mirror ui_explorer.py (_coerce, call confirm rules); the server re-checks all.
import { h, mount, errorPanel, cellText } from '../render.js';
import { state, update, sessionGeneration } from '../state.js';
import { explorerMethods, explorerCall } from '../api.js';
import { showCode } from '../showcode.js';

export const TIERS = ['read', 'write', 'destructive'];
export const KINDS = ['number', 'text', 'checkbox', 'select', 'json', 'base64'];

// Mirrors ui_explorer.py limits.
const CAPPED_NUMERIC = new Set(['limit', 'k', 'n', 'workers', 'top_k']);
const NUMERIC_CAP = 1000;
const MAX_TEXT_LEN = 64 * 1024;
const MAX_JSON_BYTES = 256 * 1024;
const MAX_JSON_DEPTH = 32;
const MAX_BASE64_DECODED = 8 * 1024 * 1024;
const TABLE_ARG_NAMES = new Set(['table', 'table_name', 'left_table', 'right_table', 'ref_table', 'object_name', 'name', 'tables']);
const NUMBER_RE = /^-?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?$/;
const BASE64_RE = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

const vErr = (message) => ({ type: 'validation', message });

/** Methods with a known tier, filtered by a case-insensitive query, grouped by tier. */
export function groupMethods(methods, query) {
  const q = String(query || '').trim().toLowerCase();
  const out = { read: [], write: [], destructive: [] };
  for (const m of Array.isArray(methods) ? methods : []) {
    if (!m || typeof m.name !== 'string' || !TIERS.includes(m.tier)) continue;
    if (q && !m.name.toLowerCase().includes(q) && !String(m.doc || '').toLowerCase().includes(q)) continue;
    out[m.tier].push(m);
  }
  for (const t of TIERS) out[t].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  return out;
}

function jsonDepth(v, d = 0) {
  if (d > MAX_JSON_DEPTH) return d;
  if (v && typeof v === 'object') {
    let max = d;
    for (const x of Array.isArray(v) ? v : Object.values(v)) max = Math.max(max, jsonDepth(x, d + 1));
    return max;
  }
  return d;
}

function refuseInternal(name, value) {
  if (!TABLE_ARG_NAMES.has(name) && !name.endsWith('_table')) return;
  for (const x of Array.isArray(value) ? value : [value]) {
    if (typeof x === 'string' && x.startsWith('__')) throw vErr(name + ": internal '__' objects are not accessible");
  }
}

/**
 * Parse one form value for param p. raw is a boolean for checkbox, else a string.
 * Returns {skip: true} (omit the argument) or {value}. Throws {type:'validation', message}.
 */
export function parseField(p, raw) {
  const name = p.name;
  if (p.kind === 'checkbox') {
    if (typeof raw !== 'boolean') throw vErr(name + ': expected boolean');
    return { value: raw };
  }
  const s = raw === undefined || raw === null ? '' : String(raw);
  const empty = p.kind === 'text' ? s === '' : s.trim() === '';
  if (empty) {
    if (p.required) throw vErr(name + ': value required');
    return { skip: true };
  }
  let value;
  if (p.kind === 'number') {
    const t = s.trim();
    if (!NUMBER_RE.test(t)) throw vErr(name + ': expected number');
    value = Number(t);
    if (!Number.isFinite(value)) throw vErr(name + ': non-finite number');
    if (CAPPED_NUMERIC.has(name) && !(value >= 0 && value <= NUMERIC_CAP)) throw vErr(name + ': must be between 0 and ' + NUMERIC_CAP);
  } else if (p.kind === 'text') {
    if (s.length > MAX_TEXT_LEN) throw vErr(name + ': text too long');
    value = s;
  } else if (p.kind === 'select') {
    if (!Array.isArray(p.options) || !p.options.includes(s)) throw vErr(name + ': must be one of ' + JSON.stringify(p.options || []));
    value = s;
  } else if (p.kind === 'base64') {
    const t = s.replace(/\s+/g, '');
    if (!BASE64_RE.test(t)) throw vErr(name + ': invalid base64');
    if (t.length > (Math.floor(MAX_BASE64_DECODED / 3) + 1) * 4) throw vErr(name + ': base64 data too large');
    value = t;
  } else {
    try { value = JSON.parse(s); } catch (_) { throw vErr(name + ': invalid JSON'); }
    if (new TextEncoder().encode(JSON.stringify(value)).length > MAX_JSON_BYTES) throw vErr(name + ': JSON argument too large');
    if (jsonDepth(value) > MAX_JSON_DEPTH) throw vErr(name + ': JSON argument nested too deeply');
    if (value === null && p.required) throw vErr(name + ': null not allowed');
  }
  refuseInternal(name, value);
  return { value };
}

/** Build {args, errors} from a method's params and raw form values {name: raw}. */
export function buildArgs(method, raws) {
  const args = {};
  const errors = [];
  for (const p of Array.isArray(method && method.params) ? method.params : []) {
    try {
      const r = parseField(p, raws ? raws[p.name] : undefined);
      if (!r.skip) args[p.name] = r.value;
    } catch (e) { errors.push(e.message || String(e)); }
  }
  return { args, errors };
}

/**
 * Confirmation a call needs (mirrors ui_explorer.call / _confirm_target):
 * read -> {mode:'none'}; write -> {mode:'yes', confirm:'yes'};
 * destructive -> {mode:'typed', target}: first required text param's value, else the method name.
 */
export function confirmRule(method, args) {
  if (!method || method.tier === 'read') return { mode: 'none' };
  if (method.tier === 'write') return { mode: 'yes', confirm: 'yes' };
  for (const p of Array.isArray(method.params) ? method.params : []) {
    if (p.required && p.kind === 'text') return { mode: 'typed', target: String(args ? args[p.name] : '') };
  }
  return { mode: 'typed', target: String(method.name) };
}

/** True if typed text satisfies a destructive confirm rule (exact match, no trimming). */
export function typedConfirmOk(rule, typed) {
  return !!rule && rule.mode === 'typed' && typeof typed === 'string' && typed !== '' && typed === rule.target;
}

/** Palette actions for explorer methods (admin only; none otherwise). */
export function explorerPaletteActions(info, methods, open) {
  if (!(info && info.is_admin) || !Array.isArray(methods)) return [];
  return methods.filter((m) => m && typeof m.name === 'string' && TIERS.includes(m.tier)).map((m) => ({
    id: 'explorer:' + m.name, group: 'Explorer', label: m.name, hint: m.tier + (m.doc ? ' · ' + m.doc : ''),
    run: typeof open === 'function' ? () => open(m.name) : null,
  }));
}

/** Load (and cache in state) the method list for the current login. Throws ApiError. */
export async function loadExplorerMethods() {
  const gen = sessionGeneration();
  const res = await explorerMethods();
  const list = Array.isArray(res) ? res : (res && Array.isArray(res.methods) ? res.methods : []);
  if (gen !== sessionGeneration() || !state.info || !state.info.is_admin) return null;
  update({ explorerMethods: list });
  return list;
}

/** Collapsible JSON tree built with h() only. */
export function jsonView(v, key = null, depth = 0) {
  const label = key === null ? null : h('span', { class: 'json-key', text: key + ': ' });
  if (v !== null && typeof v === 'object') {
    const isArr = Array.isArray(v);
    const entries = isArr ? v.map((x, i) => [String(i), x]) : Object.entries(v);
    const summary = h('summary', {}, [label, h('span', { class: 'muted', text: isArr ? 'Array(' + v.length + ')' : 'Object{' + entries.length + '}' })]);
    return h('details', { class: 'json-node', open: depth < 2 ? true : null },
      [summary, h('div', { class: 'json-children' }, entries.map(([k, x]) => jsonView(x, k, depth + 1)))]);
  }
  const cls = v === null ? 'json-null' : 'json-' + typeof v;
  return h('div', { class: 'json-leaf' }, [label, h('span', { class: cls, text: typeof v === 'string' ? JSON.stringify(v) : cellText(v) })]);
}

function tierBadge(tier) {
  return h('span', { class: 'badge tier tier-' + tier, text: tier });
}

function fieldInput(p) {
  const id = 'ex-arg-' + p.name;
  const def = p.default;
  let el;
  if (p.kind === 'checkbox') {
    el = h('input', { id, type: 'checkbox', checked: def === true });
  } else if (p.kind === 'select') {
    const opts = (p.required ? [] : [h('option', { value: '', text: '(default)' })])
      .concat((p.options || []).map((o) => h('option', { value: String(o), text: String(o) })));
    el = h('select', { id }, opts);
    if (def !== null && def !== undefined && (p.options || []).includes(String(def))) el.value = String(def);
  } else if (p.kind === 'json') {
    el = h('textarea', { id, class: 'ex-json', rows: '3', spellcheck: 'false',
      placeholder: def !== null && def !== undefined ? 'default: ' + JSON.stringify(def) : 'JSON' });
  } else {
    el = h('input', { id, type: 'text', spellcheck: 'false',
      inputmode: p.kind === 'number' ? 'decimal' : null,
      placeholder: p.kind === 'base64' ? 'base64' : (def !== null && def !== undefined ? 'default: ' + cellText(def) : '') });
  }
  const label = h('label', { for: id }, [h('code', { text: p.name }), ' ', h('span', { class: 'muted', text: p.kind + (p.required ? ' · required' : '') })]);
  return { el, row: h('div', { class: 'ex-field' }, [label, el]), raw: () => (p.kind === 'checkbox' ? el.checked : el.value) };
}

/** Confirm dialog; resolves the confirm string or null if cancelled. */
function askConfirm(method, rule) {
  return new Promise((resolve) => {
    const typed = h('input', { type: 'text', autocomplete: 'off', spellcheck: 'false', 'aria-label': 'Type to confirm' });
    const ok = h('button', { type: 'button', class: rule.mode === 'typed' ? 'danger' : '', text: rule.mode === 'typed' ? 'Delete / run' : 'Run', disabled: rule.mode === 'typed' });
    const cancel = h('button', { type: 'button', class: 'secondary', text: 'Cancel' });
    const body = rule.mode === 'typed'
      ? [h('p', {}, ['This is a destructive call. Type ', h('code', { text: rule.target }), ' to confirm.']), typed]
      : [h('p', { text: method.name + ' writes data. Run it?' })];
    const dlg = h('dialog', { class: 'dialog', 'aria-label': 'Confirm ' + method.name }, [
      h('h3', {}, [method.name + ' ', tierBadge(method.tier)]), ...body, h('div', { class: 'toolbar' }, [ok, cancel]),
    ]);
    let done = false;
    const finish = (v) => { if (done) return; done = true; dlg.close(); dlg.remove(); resolve(v); };
    typed.addEventListener('input', () => { ok.disabled = !typedConfirmOk(rule, typed.value); });
    typed.addEventListener('keydown', (ev) => { if (ev.key === 'Enter' && !ok.disabled) { ev.preventDefault(); finish(typed.value); } });
    ok.addEventListener('click', () => finish(rule.mode === 'typed' ? (typedConfirmOk(rule, typed.value) ? typed.value : null) : 'yes'));
    cancel.addEventListener('click', () => finish(null));
    dlg.addEventListener('cancel', (ev) => { ev.preventDefault(); finish(null); });
    document.body.appendChild(dlg);
    dlg.showModal();
    (rule.mode === 'typed' ? typed : cancel).focus();
  });
}

/** Explorer page (admin only; app.js also gates the route). */
export async function renderExplorer(root) {
  if (!(state.info && state.info.is_admin)) {
    mount(root, h('section', { class: 'content' }, [h('p', { class: 'muted', text: 'The API explorer is available to administrators only.' })]));
    return;
  }
  const search = h('input', { type: 'search', class: 'table-search', placeholder: 'Search methods', 'aria-label': 'Search methods' });
  const list = h('nav', { class: 'ex-list', 'aria-label': 'Methods' });
  const sidebar = h('aside', { class: 'sidebar' }, [search, list]);
  const content = h('section', { class: 'content' }, [h('p', { class: 'muted', text: 'Loading methods…' })]);
  mount(root, [sidebar, content]);

  let methods = state.explorerMethods;
  if (!Array.isArray(methods)) {
    try { methods = await loadExplorerMethods(); } catch (err) {
      mount(content, err && err.status === 404
        ? h('p', { class: 'muted', role: 'alert', text: 'Explorer backend not available on this server.' })
        : errorPanel(err));
      mount(list, []);
      return;
    }
    if (!methods || !content.isConnected) return;
  }

  function drawList() {
    const groups = groupMethods(methods, search.value);
    const kids = [];
    for (const t of TIERS) {
      if (!groups[t].length) continue;
      kids.push(h('h3', {}, [tierBadge(t), ' ' + groups[t].length]));
      kids.push(h('ul', {}, groups[t].map((m) => h('li', {}, [h('button', {
        type: 'button', text: m.name, title: m.doc || m.name, class: state.explorerSelected === m.name ? 'active' : null,
        on: { click: () => select(m.name) },
      })]))));
    }
    if (!kids.length) kids.push(h('p', { class: 'muted', text: 'No matching methods.' }));
    mount(list, kids);
  }
  search.addEventListener('input', drawList);

  function select(name) {
    update({ explorerSelected: name });
    drawList();
    const m = methods.find((x) => x.name === name);
    if (!m) { mount(content, h('p', { class: 'muted', text: 'Select a method.' })); return; }
    drawMethod(m);
  }

  function drawMethod(m) {
    const fields = (Array.isArray(m.params) ? m.params : []).filter((p) => KINDS.includes(p.kind)).map((p) => [p, fieldInput(p)]);
    const raws = () => Object.fromEntries(fields.map(([p, f]) => [p.name, f.raw()]));
    const errBox = h('div');
    const out = h('div', { class: 'ex-result' });
    const status = h('div', { class: 'muted', 'aria-live': 'polite' });
    const runBtn = h('button', { type: 'button', text: 'Call ' + m.name });
    const code = showCode(() => {
      const { args, errors } = buildArgs(m, raws());
      if (errors.length) throw { message: errors.join('; ') };
      return { kind: 'method', name: m.name, args };
    });
    runBtn.addEventListener('click', async () => {
      mount(errBox, []);
      const { args, errors } = buildArgs(m, raws());
      if (errors.length) { mount(errBox, h('ul', { class: 'error-panel', role: 'alert' }, errors.map((e) => h('li', { text: e })))); return; }
      const rule = confirmRule(m, args);
      let confirm = null;
      if (rule.mode !== 'none') { confirm = await askConfirm(m, rule); if (confirm === null) return; }
      runBtn.disabled = true;
      status.textContent = 'Calling…';
      const gen = sessionGeneration();
      const t0 = performance.now();
      try {
        const res = await explorerCall(m.name, args, confirm);
        if (gen !== sessionGeneration() || !out.isConnected) return;
        status.textContent = 'OK in ' + Math.round(performance.now() - t0) + ' ms' + (res && res.truncated ? ' · result truncated' : '');
        mount(out, [res && res.truncated ? h('div', { class: 'banner', text: 'Result truncated by the server (1 MiB cap).' }) : null,
          jsonView(res ? res.result : null)]);
      } catch (err) {
        if (gen !== sessionGeneration() || !out.isConnected) return;
        status.textContent = '';
        mount(out, err && err.status === 404 ? h('p', { class: 'muted', role: 'alert', text: 'Explorer backend not available on this server.' }) : errorPanel(err));
      } finally { runBtn.disabled = false; }
    });
    mount(content, [
      h('h2', {}, [m.name + ' ', tierBadge(m.tier)]),
      m.doc ? h('p', { class: 'muted', text: m.doc }) : null,
      h('div', { class: 'ex-form' }, fields.length ? fields.map(([, f]) => f.row) : [h('p', { class: 'muted', text: 'No arguments.' })]),
      errBox,
      h('div', { class: 'toolbar' }, [runBtn, code.button]),
      code.panel, status, out,
    ]);
  }

  drawList();
  if (state.explorerSelected && methods.some((x) => x.name === state.explorerSelected)) select(state.explorerSelected);
  else mount(content, h('p', { class: 'muted', text: methods.length + ' methods. Select one to build a call.' }));
}
