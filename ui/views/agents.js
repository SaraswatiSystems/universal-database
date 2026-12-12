// Agent console (UI2-8g), route #/agents. Built against fixtures for the UI2-8e/8f contract; a 404 says
// "not available on this server". Decisions (TODO UI2-8, WEB_UI_V2.md section 11): tokens are shown once,
// held only in a closure, cleared from the DOM after copy or 60 s, never stored in browser storage, app
// state or the URL. Approvals are decided by the agent's human owner or an admin, never the agent.
//
// Assumed response shapes (gateway routes not built yet):
//   GET  /ui-api/agents -> {agents:[{agent_id, user, owner, created, token_prefix, expires_at, revoked_at,
//        last_used_at, usage:{today, total}, scope, guardrails}]}
//   POST /ui-api/agents {user, owner, ttl_days, scope, guardrails} -> {agent, token}
//   POST /ui-api/agents/<id>/rotate {confirm:<user>} -> {agent, token}
//   POST /ui-api/agents/<id>/revoke {confirm:<user>} -> {agent}
//   PUT  /ui-api/agents/<id>/scope {scope, guardrails} -> {agent}
//   GET  /ui-api/agents/<id>/activity?offset=&limit= -> {entries:[{ts, request_id, tool, statement, params,
//        outcome, reason?, rows?}], next_offset:int|null}
//   GET  /ui-api/agents/approvals -> {approvals:[{id, agent_id, agent_user, statement, params,
//        preview:{affected}, status, created, expires_at, decided_by, statement_hash}]}
//   POST /ui-api/agents/approvals/<id>/approve|reject -> {approval}
import { h, mount, cellText, errorPanel, copyText } from '../render.js';
import { request } from '../api.js';

export const NOT_AVAILABLE = 'not available on this server';
const enc = encodeURIComponent;
export const PATHS = {
  agents: '/ui-api/agents',
  agent: (id) => '/ui-api/agents/' + enc(id),
  approvals: '/ui-api/agents/approvals',
  decide: (id, d) => '/ui-api/agents/approvals/' + enc(id) + '/' + d,
};

// Mirrors ui_agent.py (OPS, WRITE_OPS, SCOPE_FIELDS, TABLE_SCOPE_FIELDS, SAFE_FUNCTIONS, GUARDRAIL_FIELDS).
export const OPS = ['select', 'insert', 'update', 'delete'];
export const WRITE_OPS = new Set(['insert', 'update', 'delete']);
export const SCOPE_FIELDS = new Set(['tables', 'read_only', 'functions']);
export const TABLE_SCOPE_FIELDS = new Set(['ops', 'columns', 'deny_columns']);
export const SAFE_FUNCTIONS = ['count', 'sum', 'avg', 'min', 'max',
  'upper', 'lower', 'length', 'abs', 'round', 'substr', 'coalesce', 'ifnull', 'nullif',
  'len', 'substring', 'trim', 'ltrim', 'rtrim', 'concat', 'reverse',
  'ceil', 'ceiling', 'floor', 'mod', 'pow', 'power', 'sqrt', 'sign', 'trunc',
  'greatest', 'least', 'nvl', 'iif', 'cast',
  'year', 'month', 'day', 'dayofmonth', 'hour', 'minute', 'second'].sort();
export const GUARDRAIL_FIELDS = {
  max_rows: ['int', 1, 100000, 1000],
  max_affected_rows: ['int', 0, 10000, 100],
  require_where: ['bool', 0, 0, true],
  rate_per_minute: ['num', 0.001, 6000, 60],
  burst: ['int', 1, 1000, 10],
  statement_timeout_ms: ['int', 1, 60000, 5000],
  max_statement_len: ['int', 1, 65536, 8192],
};
export const LIMITS = { MAX_IDENT_LEN: 128, MAX_TABLES: 256, MAX_COLUMNS: 1024, TTL_MIN: 1, TTL_MAX: 90, TTL_DEFAULT: 30,
  TOKEN_CLEAR_MS: 60000, PAGE: 50 };

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;
const identOk = (s) => typeof s === 'string' && s.length <= LIMITS.MAX_IDENT_LEN && IDENT.test(s);
const isObj = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const arr = (v) => (Array.isArray(v) ? v : []);
const own = (o, k) => Object.prototype.hasOwnProperty.call(o, k);

function nameList(raw, what) {
  if (!Array.isArray(raw) || raw.length > LIMITS.MAX_COLUMNS) throw new Error(what + ' must be a list');
  const out = [];
  for (const c of raw) {
    if (!identOk(c)) throw new Error('invalid ' + what + ' name: ' + cellText(c));
    if (!out.includes(c)) out.push(c);
  }
  return out;
}

/** Client mirror of ui_agent.validate_scope. Returns {ok, error, value} (value normalised). */
export function validateScope(scope) {
  try {
    if (!isObj(scope)) throw new Error('scope must be an object');
    const unknown = Object.keys(scope).filter((k) => !SCOPE_FIELDS.has(k));
    if (unknown.length) throw new Error('unknown scope field(s): ' + unknown.join(', '));
    const tables = scope.tables;
    if (!isObj(tables) || Object.keys(tables).length > LIMITS.MAX_TABLES) throw new Error('scope.tables must be an object');
    const readOnly = own(scope, 'read_only') ? scope.read_only : true;
    if (typeof readOnly !== 'boolean') throw new Error('scope.read_only must be a boolean');
    const out = {}; const seen = new Set();
    for (const [name, spec] of Object.entries(tables)) {
      if (!identOk(name) || name.startsWith('__')) throw new Error('invalid table name: ' + name);
      if (seen.has(name.toLowerCase())) throw new Error('duplicate table: ' + name);
      seen.add(name.toLowerCase());
      if (!isObj(spec)) throw new Error('table ' + name + ' spec must be an object');
      const unk = Object.keys(spec).filter((k) => !TABLE_SCOPE_FIELDS.has(k));
      if (unk.length) throw new Error('unknown table field(s): ' + unk.join(', '));
      if (!Array.isArray(spec.ops) || !spec.ops.length) throw new Error('table ' + name + ' needs at least one op');
      const ops = [];
      for (const op of spec.ops) {
        if (!OPS.includes(op)) throw new Error('unknown op: ' + cellText(op));
        if (!ops.includes(op)) ops.push(op);
      }
      if (readOnly && ops.some((o) => WRITE_OPS.has(o))) throw new Error('write op in a read-only scope');
      const entry = { ops };
      if (own(spec, 'columns')) entry.columns = nameList(spec.columns, 'columns');
      entry.deny_columns = nameList(own(spec, 'deny_columns') ? spec.deny_columns : [], 'deny_columns');
      out[name] = entry;
    }
    let funcs = SAFE_FUNCTIONS.slice();
    if (own(scope, 'functions')) {
      const raw = scope.functions;
      if (!Array.isArray(raw) || raw.length > SAFE_FUNCTIONS.length) throw new Error('scope.functions must be a list');
      funcs = [];
      for (const f of raw) {
        if (typeof f !== 'string' || !SAFE_FUNCTIONS.includes(f.toLowerCase())) throw new Error('function not allowed in scope: ' + cellText(f));
        if (!funcs.includes(f.toLowerCase())) funcs.push(f.toLowerCase());
      }
    }
    return { ok: true, error: null, value: { tables: out, read_only: readOnly, functions: funcs } };
  } catch (e) {
    return { ok: false, error: e.message, value: null };
  }
}

/** Client mirror of ui_agent.validate_guardrails (defaults filled). Returns {ok, error, value}. */
export function validateGuardrails(g) {
  if (g === null || g === undefined) g = {};
  if (!isObj(g)) return { ok: false, error: 'guardrails must be an object', value: null };
  const unknown = Object.keys(g).filter((k) => !own(GUARDRAIL_FIELDS, k));
  if (unknown.length) return { ok: false, error: 'unknown guardrail field(s): ' + unknown.join(', '), value: null };
  const out = {};
  for (const [key, [kind, lo, hi, def]] of Object.entries(GUARDRAIL_FIELDS)) {
    let v = own(g, key) ? g[key] : def;
    if (kind === 'bool') {
      if (typeof v !== 'boolean') return { ok: false, error: key + ' must be a boolean', value: null };
    } else {
      if (typeof v !== 'number') return { ok: false, error: key + ' must be a number', value: null };
      if (!Number.isFinite(v)) return { ok: false, error: key + ' must be finite', value: null };
      if (kind === 'int' && !Number.isInteger(v)) return { ok: false, error: key + ' must be an integer', value: null };
      if (v < lo || v > hi) return { ok: false, error: key + ' out of range [' + lo + ', ' + hi + ']', value: null };
    }
    out[key] = v;
  }
  return { ok: true, error: null, value: out };
}

/** Validate the whole create form: {user, owner, ttl_days, scope, guardrails}. Returns {ok, error, body}. */
export function validateCreate(f) {
  const bad = (error) => ({ ok: false, error, body: null });
  if (!f || !identOk(f.user) || f.user.startsWith('__')) return bad('agent user must be an identifier');
  if (!identOk(f.owner)) return bad('owner must be an existing user name');
  if (f.owner === f.user) return bad('an agent cannot own itself');
  const ttl = f.ttl_days;
  if (!Number.isInteger(ttl) || ttl < LIMITS.TTL_MIN || ttl > LIMITS.TTL_MAX) return bad('expiry must be ' + LIMITS.TTL_MIN + '..' + LIMITS.TTL_MAX + ' days');
  const s = validateScope(f.scope); if (!s.ok) return bad(s.error);
  if (!Object.keys(s.value.tables).length) return bad('pick at least one table');
  const g = validateGuardrails(f.guardrails); if (!g.ok) return bad(g.error);
  return { ok: true, error: null, body: { user: f.user, owner: f.owner, ttl_days: ttl, scope: s.value, guardrails: g.value } };
}

/** Typed-name confirm: exact match of the agent user name. */
export const typedConfirmOk = (typed, name) => typeof typed === 'string' && typeof name === 'string' && name !== '' && typed === name;

function flatten(v, prefix, out) {
  if (isObj(v)) {
    for (const k of Object.keys(v).sort()) flatten(v[k], prefix ? prefix + '.' + k : k, out);
  } else {
    out[prefix] = Array.isArray(v) ? JSON.stringify(v.slice().map(String).sort()) : JSON.stringify(v);
  }
  return out;
}

/** Scope/guardrail diff: [{path, kind:'added'|'removed'|'changed', old, new}] sorted by path. */
export function scopeDiff(oldV, newV) {
  const a = flatten(oldV || {}, '', {}); const b = flatten(newV || {}, '', {});
  const keys = [...new Set([...Object.keys(a), ...Object.keys(b)])].sort();
  const out = [];
  for (const k of keys) {
    if (!(k in a)) out.push({ path: k, kind: 'added', old: null, new: b[k] });
    else if (!(k in b)) out.push({ path: k, kind: 'removed', old: a[k], new: null });
    else if (a[k] !== b[k]) out.push({ path: k, kind: 'changed', old: a[k], new: b[k] });
  }
  return out;
}

export function renderDiff(diff) {
  if (!diff.length) return h('p', { class: 'muted agents-diff-none', text: 'No changes.' });
  return h('table', { class: 'agents-diff' }, [
    h('thead', {}, [h('tr', {}, ['Field', 'Change', 'Old', 'New'].map((t) => h('th', { text: t })))]),
    h('tbody', {}, diff.map((d) => h('tr', { class: 'agents-diff-' + d.kind }, [
      h('td', {}, [h('code', { text: d.path })]), h('td', { text: d.kind }),
      h('td', { text: d.old === null ? '' : d.old }), h('td', { text: d.new === null ? '' : d.new })]))),
  ]);
}

/** Redact params for the activity view: type and size only, never the value. */
export function redactParam(p) {
  if (p === null || p === undefined) return 'NULL';
  if (typeof p === 'string') return /^‹redacted/.test(p) ? p : '‹redacted str(' + p.length + ')›';
  if (typeof p === 'number') return '‹redacted num›';
  if (typeof p === 'boolean') return '‹redacted bool›';
  return '‹redacted ' + (Array.isArray(p) ? 'list' : 'object') + '›';
}
export const redactParams = (ps) => (Array.isArray(ps) ? ps.map(redactParam) : isObj(ps)
  ? Object.fromEntries(Object.entries(ps).map(([k, v]) => [k, redactParam(v)])) : []);

/** Agent status from its record at `now` (ms). */
export function agentStatus(a, now) {
  if (a && a.revoked_at) return 'revoked';
  const exp = a && a.expires_at ? Date.parse(a.expires_at) : NaN;
  if (Number.isFinite(exp) && exp <= now) return 'expired';
  return 'active';
}
function expiryText(a, now) {
  const exp = a && a.expires_at ? Date.parse(a.expires_at) : NaN;
  if (!Number.isFinite(exp)) return 'unknown';
  const d = Math.round((exp - now) / 86400000);
  return cellText(a.expires_at) + (d >= 0 ? ' (in ' + d + ' d)' : ' (expired)');
}

/**
 * One-time token reveal. The token lives only in this closure; it is removed from the DOM and dropped
 * after a successful copy or after LIMITS.TOKEN_CLEAR_MS. Returns {node, clear, copy, cleared()}.
 */
export function tokenReveal(token, opts = {}) {
  const copy = opts.copy || copyText;
  const setT = opts.setTimeout || setTimeout; const clearT = opts.clearTimeout || clearTimeout;
  let secret = String(token);
  let done = false;
  const code = h('code', { class: 'agents-token', text: secret });
  const msg = h('p', { class: 'muted', role: 'status', text: 'Copy this token now. It will not be shown again and disappears in 60 seconds.' });
  const btn = h('button', { type: 'button', text: 'Copy token', on: { click: () => doCopy() } });
  const node = h('div', { class: 'agents-reveal tile', role: 'region', 'aria-label': 'New agent token' }, [msg, code, ' ', btn]);
  const timer = setT(() => clear('Token hidden after 60 seconds. Rotate the agent to get a new one.'), opts.ms || LIMITS.TOKEN_CLEAR_MS);
  function clear(why) {
    if (done) return;
    done = true; secret = null; clearT(timer);
    mount(node, [h('p', { class: 'muted', role: 'status', text: why || 'Token hidden.' })]);
  }
  async function doCopy() {
    if (done) return false;
    const ok = await copy(secret);
    if (ok) clear('Token copied and hidden. It cannot be shown again.');
    else msg.textContent = 'Copy failed; select the token and copy it manually.';
    return ok;
  }
  return { node, clear, copy: doCopy, cleared: () => done };
}

function typedConfirm(agent, action, onConfirm) {
  const name = cellText(agent.user);
  const input = h('input', { type: 'text', 'aria-label': 'Type the agent name to confirm', autocomplete: 'off' });
  const go = h('button', { type: 'button', class: 'danger', text: action === 'revoke' ? 'Revoke agent' : 'Rotate token', disabled: true,
    on: { click: () => { if (typedConfirmOk(input.value, agent.user)) onConfirm(input.value); } } });
  input.addEventListener('input', () => { go.disabled = !typedConfirmOk(input.value, agent.user); });
  return h('div', { class: 'agents-confirm tile', role: 'group' }, [
    h('p', {}, ['Type ', h('code', { text: name }), ' to ' + action + ' this agent. ',
      action === 'revoke' ? 'The token stops working immediately.' : 'The old token stops working immediately.']),
    input, ' ', go,
  ]);
}

function num(label, key, value) {
  const [kind, lo, hi] = GUARDRAIL_FIELDS[key];
  const input = h('input', { type: 'number', min: String(lo), max: String(hi), step: kind === 'int' ? '1' : 'any', value: String(value), 'aria-label': label });
  return { input, node: h('label', { class: 'agents-field' }, [label + ' ', input, h('span', { class: 'muted', text: ' ' + lo + '..' + hi })]) };
}

/**
 * Scope + guardrail form (create wizard, and edit with diff). opts: {tables:[{name, columns?}], initial?{scope, guardrails},
 * create:bool}. Returns {node, read() -> {scope, guardrails, user?, owner?, ttl_days?}, controls}.
 */
export function scopeForm(opts) {
  const init = opts.initial || {};
  const iScope = isObj(init.scope) ? init.scope : { tables: {}, read_only: true };
  const iG = { ...Object.fromEntries(Object.entries(GUARDRAIL_FIELDS).map(([k, v]) => [k, v[3]])), ...(isObj(init.guardrails) ? init.guardrails : {}) };
  const controls = { tables: {} };
  const parts = [];
  if (opts.create) {
    controls.user = h('input', { type: 'text', maxlength: String(LIMITS.MAX_IDENT_LEN), 'aria-label': 'Agent user', placeholder: 'agent_reporting' });
    controls.owner = h('input', { type: 'text', maxlength: String(LIMITS.MAX_IDENT_LEN), 'aria-label': 'Owner', value: opts.owner || '' });
    controls.ttl = h('input', { type: 'number', min: '1', max: '90', step: '1', value: String(LIMITS.TTL_DEFAULT), 'aria-label': 'Expiry (days)' });
    parts.push(h('fieldset', {}, [h('legend', { text: '1. Identity' }),
      h('label', { class: 'agents-field' }, ['Agent user ', controls.user]),
      h('label', { class: 'agents-field' }, ['Owner ', controls.owner]),
      h('label', { class: 'agents-field' }, ['Expiry (days, 1..90) ', controls.ttl])]));
  }
  controls.readOnly = h('input', { type: 'checkbox', checked: iScope.read_only !== false, 'aria-label': 'Read only' });
  const rows = arr(opts.tables).filter((t) => t && identOk(t.name) && !t.name.startsWith('__')).map((t) => {
    const spec = isObj(iScope.tables) && isObj(iScope.tables[t.name]) ? iScope.tables[t.name] : null;
    const on = h('input', { type: 'checkbox', checked: !!spec, 'aria-label': 'Include ' + t.name });
    const ops = Object.fromEntries(OPS.map((o) => [o, h('input', { type: 'checkbox', checked: spec ? arr(spec.ops).includes(o) : o === 'select', 'aria-label': t.name + ' ' + o })]));
    const cols = h('input', { type: 'text', 'aria-label': t.name + ' columns', placeholder: 'all columns', value: spec && Array.isArray(spec.columns) ? spec.columns.join(', ') : '' });
    const deny = h('input', { type: 'text', 'aria-label': t.name + ' deny columns', value: spec ? arr(spec.deny_columns).join(', ') : '' });
    controls.tables[t.name] = { on, ops, cols, deny };
    const known = arr(t.columns).map((c) => (isObj(c) ? c.name : c)).filter((c) => typeof c === 'string');
    return h('tr', {}, [h('td', {}, [h('label', {}, [on, ' ', h('code', { text: t.name })])]),
      h('td', {}, OPS.map((o) => h('label', { class: 'agents-op' }, [ops[o], ' ' + o]))),
      h('td', {}, [cols, known.length ? h('div', { class: 'muted', text: 'known: ' + known.join(', ') }) : null]),
      h('td', {}, [deny])]);
  });
  parts.push(h('fieldset', {}, [h('legend', { text: (opts.create ? '2' : '1') + '. Scope' }),
    h('label', { class: 'agents-field' }, [controls.readOnly, ' Read only (writes always go through the approval queue)']),
    rows.length ? h('table', { class: 'agents-scope' }, [
      h('thead', {}, [h('tr', {}, ['Table', 'Ops', 'Columns (comma separated)', 'Deny columns'].map((x) => h('th', { text: x })))]),
      h('tbody', {}, rows)]) : h('p', { class: 'muted', text: 'No tables in the data dictionary.' })]));
  controls.guard = {};
  const gNodes = [];
  for (const key of Object.keys(GUARDRAIL_FIELDS)) {
    if (GUARDRAIL_FIELDS[key][0] === 'bool') {
      const sel = h('select', { 'aria-label': key }, [h('option', { value: 'true', text: 'yes' }), h('option', { value: 'false', text: 'no' })]);
      sel.value = iG[key] ? 'true' : 'false';
      controls.guard[key] = sel;
      gNodes.push(h('label', { class: 'agents-field' }, [key + ' ', sel]));
    } else {
      const n = num(key, key, iG[key]); controls.guard[key] = n.input; gNodes.push(n.node);
    }
  }
  parts.push(h('fieldset', {}, [h('legend', { text: (opts.create ? '3' : '2') + '. Guardrails' }), ...gNodes]));
  const hasFuncs = isObj(init.scope) && Array.isArray(init.scope.functions) && init.scope.functions.length < SAFE_FUNCTIONS.length;
  controls.restrictFuncs = h('input', { type: 'checkbox', checked: hasFuncs, 'aria-label': 'Restrict functions' });
  controls.funcs = Object.fromEntries(SAFE_FUNCTIONS.map((f) => [f, h('input', { type: 'checkbox', checked: hasFuncs ? init.scope.functions.includes(f) : true, 'aria-label': f })]));
  parts.push(h('fieldset', {}, [h('legend', { text: (opts.create ? '4' : '3') + '. Functions (optional)' }),
    h('label', { class: 'agents-field' }, [controls.restrictFuncs, ' Restrict to a subset of the safe built-ins']),
    h('div', { class: 'agents-funcs' }, SAFE_FUNCTIONS.map((f) => h('label', { class: 'agents-op' }, [controls.funcs[f], ' ' + f])))]));

  const splitNames = (s) => String(s || '').split(',').map((x) => x.trim()).filter(Boolean);
  function read() {
    const tables = {};
    for (const [name, c] of Object.entries(controls.tables)) {
      if (!c.on.checked) continue;
      const spec = { ops: OPS.filter((o) => c.ops[o].checked) };
      const cols = splitNames(c.cols.value); if (cols.length) spec.columns = cols;
      spec.deny_columns = splitNames(c.deny.value);
      tables[name] = spec;
    }
    const scope = { tables, read_only: !!controls.readOnly.checked };
    if (controls.restrictFuncs.checked) scope.functions = SAFE_FUNCTIONS.filter((f) => controls.funcs[f].checked);
    const guardrails = {};
    for (const [k, el] of Object.entries(controls.guard)) {
      guardrails[k] = GUARDRAIL_FIELDS[k][0] === 'bool' ? el.value === 'true' : (el.value === '' ? NaN : Number(el.value));
    }
    const out = { scope, guardrails };
    if (opts.create) { out.user = controls.user.value.trim(); out.owner = controls.owner.value.trim(); out.ttl_days = Number(controls.ttl.value); }
    return out;
  }
  return { node: h('div', { class: 'agents-form' }, parts), read, controls };
}

/** Approval queue. Hidden entirely for an agent principal; approve/reject hidden on the viewer's own proposals. */
export function renderApprovals(list, info, onDecide) {
  if (info && (info.is_agent || info.principal_type === 'agent')) return null;
  const me = info && info.principal;
  const items = arr(list).filter(isObj);
  return h('section', { class: 'tile agents-approvals' }, [h('h3', { class: 'tile-title', text: 'Approval queue' }),
    items.length ? h('ul', { class: 'agents-queue' }, items.map((a) => {
      const pending = a.status === 'pending';
      const affected = isObj(a.preview) && Number.isInteger(a.preview.affected) ? a.preview.affected : null;
      const self = me && (a.agent_user === me || a.agent_id === me);
      return h('li', { class: 'agents-proposal', 'data-id': cellText(a.id) }, [
        h('div', {}, [h('strong', { text: cellText(a.agent_user ?? a.agent_id) }), ' ',
          h('span', { class: 'chip', text: cellText(a.status) }), ' ',
          h('span', { class: 'muted', text: 'expires ' + cellText(a.expires_at) })]),
        h('pre', { class: 'agents-stmt' }, [h('code', { text: cellText(a.statement) })]),
        h('div', { class: 'muted', text: 'params: ' + cellText(a.params ?? []) }),
        h('div', { text: 'Preview: ' + (affected === null ? 'unknown' : affected + ' row' + (affected === 1 ? '' : 's') + ' affected') }),
        a.decided_by ? h('div', { class: 'muted', text: 'decided by ' + cellText(a.decided_by) }) : null,
        pending && !self ? h('div', { class: 'agents-actions' }, [
          h('button', { type: 'button', text: 'Approve', on: { click: () => onDecide(a, 'approve') } }), ' ',
          h('button', { type: 'button', class: 'danger', text: 'Reject', on: { click: () => onDecide(a, 'reject') } })]) : null,
      ]);
    })) : h('p', { class: 'muted', text: 'No proposals waiting.' })]);
}

/** Activity replay timeline (read-only; params always redacted client side too). */
export function renderActivity(entries) {
  const xs = arr(entries).filter(isObj);
  if (!xs.length) return h('p', { class: 'muted', text: 'No activity.' });
  return h('ol', { class: 'agents-timeline' }, xs.map((e) => h('li', { class: 'agents-event agents-' + (e.outcome === 'ok' ? 'ok' : 'denied') }, [
    h('div', {}, [h('span', { class: 'muted', text: cellText(e.ts) }), ' ', h('strong', { text: cellText(e.tool ?? e.action ?? '') }), ' ',
      h('span', { class: 'chip', text: cellText(e.outcome) + (e.reason ? ': ' + cellText(e.reason) : '') }),
      e.request_id ? h('span', { class: 'muted', text: ' req ' + cellText(e.request_id) }) : null]),
    e.statement ? h('pre', { class: 'agents-stmt' }, [h('code', { text: cellText(e.statement) })]) : null,
    h('div', { class: 'muted', text: 'params: ' + cellText(redactParams(e.params)) + (Number.isInteger(e.rows) ? ' · rows ' + e.rows : '') }),
  ])));
}

const notAvail = (what) => h('p', { class: 'placeholder', role: 'status', text: what + ' ' + NOT_AVAILABLE + '.' });
const errNode = (err, what) => (err && err.status === 404 ? notAvail(what) : errorPanel(err));

/**
 * Render the console. ctx: {req, now, copy, setTimeout, clearTimeout}. Returns {ready, ...handles for tests}.
 */
export function renderAgents(root, info, ctx = {}) {
  const req = ctx.req || request;
  const now = () => (ctx.now ? ctx.now() : Date.now());
  const isAgent = !!(info && (info.is_agent || info.principal_type === 'agent'));
  const status = h('p', { class: 'muted', role: 'status' });
  const listBox = h('div', { class: 'agents-list' });
  const panel = h('div', { class: 'agents-panel' });
  const queueBox = h('div', {});
  let tables = []; let agents = [];
  const handle = { reveal: null, form: null };

  function showReveal(token, agent) {
    if (handle.reveal) handle.reveal.clear();
    handle.reveal = tokenReveal(token, ctx);
    mount(panel, [h('h3', { text: 'Token for ' + cellText(agent && agent.user) }), handle.reveal.node]);
  }

  function openCreate() {
    const f = scopeForm({ tables, create: true, owner: info && info.principal });
    handle.form = f;
    const err = h('p', { class: 'error-text', role: 'alert' });
    const diffBox = h('div', {});
    const refresh = () => { const r = f.read(); mount(diffBox, [h('h4', { text: 'Scope preview' }), renderDiff(scopeDiff({}, { scope: r.scope, guardrails: r.guardrails }))]); };
    const submit = async () => {
      const v = validateCreate(f.read());
      if (!v.ok) { err.textContent = v.error; return false; }
      err.textContent = '';
      try {
        const r = await req('POST', PATHS.agents, v.body);
        if (!r || typeof r.token !== 'string') { err.textContent = 'Unexpected response.'; return false; }
        showReveal(r.token, r.agent || { user: v.body.user });
        await loadList();
        return true;
      } catch (e) { mount(diffBox, [errNode(e, 'Agent management')]); return false; }
    };
    handle.submitCreate = submit;
    mount(panel, [h('h3', { text: 'New agent' }), f.node,
      h('button', { type: 'button', text: 'Preview scope', on: { click: refresh } }), ' ',
      h('button', { type: 'button', text: 'Create agent', on: { click: submit } }), err, diffBox]);
    refresh();
  }

  function openEdit(a) {
    const f = scopeForm({ tables, initial: { scope: a.scope, guardrails: a.guardrails } });
    handle.form = f;
    const err = h('p', { class: 'error-text', role: 'alert' });
    const diffBox = h('div', {});
    const compute = () => {
      const r = f.read();
      const s = validateScope(r.scope); const g = validateGuardrails(r.guardrails);
      if (!s.ok || !g.ok) { err.textContent = s.error || g.error; return null; }
      err.textContent = '';
      const oldS = validateScope(a.scope); const oldG = validateGuardrails(a.guardrails);
      mount(diffBox, [h('h4', { text: 'Scope diff (old vs new)' }), renderDiff(scopeDiff(
        { scope: oldS.ok ? oldS.value : a.scope, guardrails: oldG.ok ? oldG.value : a.guardrails }, { scope: s.value, guardrails: g.value }))]);
      return { scope: s.value, guardrails: g.value };
    };
    const save = async () => {
      const body = compute(); if (!body) return false;
      try { await req('PUT', PATHS.agent(a.agent_id) + '/scope', body); status.textContent = 'Scope saved.'; await loadList(); return true; } catch (e) { mount(diffBox, [errNode(e, 'Agent management')]); return false; }
    };
    handle.preview = compute; handle.saveScope = save;
    mount(panel, [h('h3', { text: 'Edit scope of ' + cellText(a.user) }), f.node,
      h('button', { type: 'button', text: 'Preview diff', on: { click: compute } }), ' ',
      h('button', { type: 'button', text: 'Save scope', on: { click: save } }), err, diffBox]);
    compute();
  }

  function openConfirm(a, action) {
    const node = typedConfirm(a, action, async (typed) => {
      try {
        const r = await req('POST', PATHS.agent(a.agent_id) + '/' + action, { confirm: typed });
        if (action === 'rotate' && r && typeof r.token === 'string') showReveal(r.token, r.agent || a);
        else { mount(panel, []); status.textContent = 'Agent revoked.'; }
        await loadList();
      } catch (e) { mount(panel, [errNode(e, 'Agent management')]); }
    });
    mount(panel, [node]);
  }

  async function openActivity(a, offset = 0) {
    try {
      const d = await req('GET', PATHS.agent(a.agent_id) + '/activity?offset=' + offset + '&limit=' + LIMITS.PAGE);
      const next = d && Number.isInteger(d.next_offset) ? d.next_offset : null;
      mount(panel, [h('h3', { text: 'Activity of ' + cellText(a.user) }), renderActivity(d && d.entries),
        h('div', { class: 'agents-pager' }, [
          offset > 0 ? h('button', { type: 'button', text: 'Newer', on: { click: () => openActivity(a, Math.max(0, offset - LIMITS.PAGE)) } }) : null, ' ',
          next !== null ? h('button', { type: 'button', text: 'Older', on: { click: () => openActivity(a, next) } }) : null])]);
    } catch (e) { mount(panel, [errNode(e, 'Agent activity')]); }
  }

  function renderList() {
    const t = now();
    if (!agents.length) { mount(listBox, [h('p', { class: 'muted', text: 'No agents yet.' })]); return; }
    mount(listBox, [h('table', { class: 'agents-table' }, [
      h('thead', {}, [h('tr', {}, ['Agent', 'Owner', 'Token', 'Status', 'Expires', 'Last used', 'Usage', ''].map((x) => h('th', { text: x })))]),
      h('tbody', {}, agents.map((a) => {
        const st = agentStatus(a, t);
        const u = isObj(a.usage) ? a.usage : {};
        return h('tr', { class: 'agents-row agents-' + st }, [
          h('td', { text: cellText(a.user) }), h('td', { text: cellText(a.owner) }),
          h('td', {}, [h('code', { text: a.token_prefix ? cellText(a.token_prefix) + '…' : '' })]),
          h('td', { text: st }), h('td', { text: expiryText(a, t) }),
          h('td', { text: a.last_used_at ? cellText(a.last_used_at) : 'never' }),
          h('td', { text: (Number.isInteger(u.today) ? u.today : 0) + ' today / ' + (Number.isInteger(u.total) ? u.total : 0) + ' total' }),
          h('td', { class: 'agents-actions' }, [
            h('button', { type: 'button', text: 'Activity', on: { click: () => openActivity(a) } }),
            st !== 'revoked' ? h('button', { type: 'button', text: 'Edit scope', on: { click: () => openEdit(a) } }) : null,
            st !== 'revoked' ? h('button', { type: 'button', text: 'Rotate', on: { click: () => openConfirm(a, 'rotate') } }) : null,
            st !== 'revoked' ? h('button', { type: 'button', class: 'danger', text: 'Revoke', on: { click: () => openConfirm(a, 'revoke') } }) : null]),
        ]);
      }))])]);
  }

  async function loadList() {
    const d = await req('GET', PATHS.agents);
    agents = arr(d && d.agents).filter(isObj);
    renderList();
  }

  async function loadQueue() {
    if (isAgent) { mount(queueBox, []); return; }
    try {
      const d = await req('GET', PATHS.approvals);
      mount(queueBox, [renderApprovals(d && d.approvals, info, decide)]);
    } catch (e) { mount(queueBox, [errNode(e, 'Approval queue')]); }
  }
  async function decide(a, d) {
    try { await req('POST', PATHS.decide(a.id, d), {}); status.textContent = 'Proposal ' + (d === 'approve' ? 'approved' : 'rejected') + '.'; } catch (e) { status.textContent = ''; mount(queueBox, [errNode(e, 'Approval queue')]); return; }
    await loadQueue();
  }

  mount(root, [h('section', { class: 'content agents' }, [
    h('h2', { text: 'Agent console' }),
    h('p', { class: 'muted', text: 'Scoped agent identities. Tokens are shown once; writes need approval by the owner or an admin.' }),
    h('button', { type: 'button', text: 'New agent', on: { click: () => openCreate() } }),
    status, listBox, panel, queueBox,
  ])]);

  const ready = (async () => {
    try {
      const d = await req('GET', '/ui-api/dictionary');
      tables = arr(d && d.tables).filter((x) => x && typeof x.name === 'string');
    } catch (_) { tables = []; }
    try { await loadList(); } catch (e) { mount(listBox, [errNode(e, 'Agent console')]); }
    await loadQueue();
  })();
  Object.assign(handle, { ready, openCreate, openEdit, openConfirm, openActivity, decide, panel });
  return handle;
}
