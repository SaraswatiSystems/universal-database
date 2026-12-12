// Server-side saved queries (UI2-1h, shell): "My queries" / "Shared with me",
// a save dialog with visibility, and the one-time localStorage -> server
// migration. Everything is gated on /ui-api/info features.assets; while that is
// false or missing the panel says so and the v1 localStorage list (console.js)
// keeps working unchanged.
// Assumed contract (UI2-1e, docs/TODO.md): asset {id, kind:'query', name, owner,
// visibility:'private'|'roles'|'authenticated', roles:[...], body:{sql}, version}.
import { h, mount, errorPanel } from '../render.js';
import { assets } from '../api.js';
import { sessionGeneration } from '../state.js';
import { savedKey, SAVED_KEY, CLAIM_KEY } from '../sqlassist.js';

export const NOT_AVAILABLE = 'Server-side saved queries not available yet';
export const SHARE_WARNING = 'Shared queries run with the viewer’s rights: each viewer sees only what their own permissions (RLS, masking, ACLs) allow.';
export const VISIBILITIES = [['private', 'Private (only me)'], ['roles', 'Roles'], ['authenticated', 'All signed-in users']];
const MIGRATED_PREFIX = 'dbui.migrated.';
const IMPORT_MAX = 100;

/** True only when the server advertises the asset routes (features.assets === true). */
export function assetsEnabled(info) {
  return !!(info && info.features && typeof info.features === 'object' && info.features.assets === true);
}

const str = (v) => (typeof v === 'string' ? v : v === null || v === undefined ? '' : String(v));

/** Normalise a list response ({assets:[...]} or a bare array) to well-formed query assets. */
export function normalizeList(r) {
  const list = Array.isArray(r) ? r : r && Array.isArray(r.assets) ? r.assets : [];
  return list.filter((a) => a && typeof a === 'object' && (a.id !== undefined && a.id !== null)
    && (a.kind === undefined || a.kind === 'query'));
}

/** SQL text of a query asset (body.sql), '' if absent. */
export const assetSql = (a) => str(a && a.body && typeof a.body === 'object' ? a.body.sql : a && a.sql);

/** Split into the caller's own assets and those shared with them. */
export function splitAssets(list, principal) {
  const mine = [];
  const shared = [];
  for (const a of list) (principal && str(a.owner) === principal ? mine : shared).push(a);
  const byName = (x, y) => str(x.name).localeCompare(str(y.name));
  return { mine: mine.sort(byName), shared: shared.sort(byName) };
}

/** Parse "a, b" into a role list (trimmed, deduped). */
export function parseRoles(text) {
  return [...new Set(str(text).split(/[\s,]+/).map((r) => r.trim()).filter(Boolean))];
}

/**
 * Save dialog: name, visibility (private default / roles / authenticated), roles, and the warning
 * that shared queries run with the viewer's rights. onSubmit({name, visibility, roles}) may throw.
 */
export function buildSaveDialog({ name = '', onSubmit, onCancel } = {}) {
  const nameIn = h('input', { type: 'text', value: name, 'aria-label': 'Query name', placeholder: 'Query name', maxlength: '200' });
  const vis = h('select', { 'aria-label': 'Visibility' }, VISIBILITIES.map(([v, t]) => h('option', { value: v, text: t })));
  vis.value = 'private';
  const rolesIn = h('input', { type: 'text', 'aria-label': 'Roles', placeholder: 'role1, role2' });
  const rolesField = h('label', { class: 'field', hidden: true }, [h('span', { text: 'Roles' }), rolesIn]);
  const warn = h('p', { class: 'banner share-warning', role: 'note', text: SHARE_WARNING });
  const msg = h('div', { role: 'status' });
  vis.addEventListener('change', () => { rolesField.hidden = vis.value !== 'roles'; });
  const form = h('form', { class: 'save-dialog', 'aria-label': 'Save query', on: { submit: async (ev) => {
    ev.preventDefault();
    const n = nameIn.value.trim();
    const roles = vis.value === 'roles' ? parseRoles(rolesIn.value) : [];
    if (!n) { mount(msg, errorPanel({ type: 'validation', message: 'A name is required.' })); return; }
    if (vis.value === 'roles' && !roles.length) { mount(msg, errorPanel({ type: 'validation', message: 'List at least one role.' })); return; }
    try { await onSubmit({ name: n, visibility: vis.value, roles }); } catch (err) { mount(msg, errorPanel(err)); }
  } } }, [
    h('h3', { text: 'Save query' }),
    h('label', { class: 'field' }, [h('span', { text: 'Name' }), nameIn]),
    h('label', { class: 'field' }, [h('span', { text: 'Visibility' }), vis]),
    rolesField, warn,
    h('div', { class: 'toolbar' }, [
      h('button', { type: 'submit', text: 'Save' }),
      h('button', { type: 'button', class: 'secondary', text: 'Cancel', on: { click: () => { if (onCancel) onCancel(); } } }),
    ]),
    msg,
  ]);
  return form;
}

// ── localStorage -> server migration (UI2-1h decision: claim, never auto-import) ──
export { SAVED_KEY, CLAIM_KEY };
/** Storage key of the per-principal "migration decided" flag. */
export const migrationFlagKey = (principal) => MIGRATED_PREFIX + str(principal);

const defaultStorage = () => { try { return globalThis.localStorage || null; } catch (_) { return null; } };
const sget = (st, k) => { try { return st ? st.getItem(k) : null; } catch (_) { return null; } };
const sset = (st, k, v) => { try { st.setItem(k, v); return true; } catch (_) { return false; } };
const principalOf = (info) => (info && typeof info.principal === 'string' ? info.principal : '');

function localItems(st) {
  try {
    const v = JSON.parse(sget(st, SAVED_KEY) || '[]');
    return Array.isArray(v) ? v.filter((q) => q && typeof q.name === 'string' && typeof q.sql === 'string') : [];
  } catch (_) { return []; }
}

/**
 * v1 fallback key for this principal: the shared `dbui.saved` until someone else has claimed it,
 * then `dbui.saved.<principal>` (the v1 store in sqlassist.js uses the same rule).
 */
export function localSavedKey(principal, storage = defaultStorage()) {
  return savedKey(str(principal), storage || undefined);
}

/**
 * Should the import banner be offered? Only when features.assets is true, `dbui.saved` has entries,
 * nobody has claimed it, and this principal has not decided yet. Returns {offer, count, reason}.
 */
export function migrationOffer(info, storage = defaultStorage()) {
  if (!assetsEnabled(info)) return { offer: false, count: 0, reason: 'disabled' };
  const p = principalOf(info);
  if (!p) return { offer: false, count: 0, reason: 'no_principal' };
  if (!storage) return { offer: false, count: 0, reason: 'storage_blocked' };
  if (sget(storage, CLAIM_KEY)) return { offer: false, count: 0, reason: 'claimed' };
  if (sget(storage, migrationFlagKey(p))) return { offer: false, count: 0, reason: 'decided' };
  const n = localItems(storage).length;
  return n ? { offer: true, count: Math.min(n, IMPORT_MAX) } : { offer: false, count: 0, reason: 'empty' };
}

/** Import (click only). Claim + flag are set only after a 2xx. Never throws; returns {ok, error?}. */
export async function importLocal(info, { storage = defaultStorage(), importFn = assets.import } = {}) {
  const o = migrationOffer(info, storage);
  if (!o.offer) return { ok: false, reason: o.reason };
  const p = principalOf(info);
  const items = localItems(storage).slice(0, IMPORT_MAX)
    .map((q) => ({ kind: 'query', name: q.name, visibility: 'private', body: { sql: q.sql } }));
  try { await importFn(items); } catch (err) { return { ok: false, reason: 'import_failed', error: err }; }
  sset(storage, CLAIM_KEY, p);
  sset(storage, migrationFlagKey(p), new Date().toISOString());
  return { ok: true, imported: items.length };
}

/** "Never": remember the decision for this principal only (no claim). */
export function declineImport(info, storage = defaultStorage()) {
  const p = principalOf(info);
  return !!(p && storage && sset(storage, migrationFlagKey(p), 'never'));
}

/** Only the claimant may remove the shared local copy. */
export const canRemoveLocal = (info, storage = defaultStorage()) =>
  !!(principalOf(info) && sget(storage, CLAIM_KEY) === principalOf(info) && sget(storage, SAVED_KEY) !== null);

/** Non-blocking banner (Import / Not now / Never), or null when there is nothing to offer. */
export function buildMigrationBanner(info, { storage = defaultStorage(), importFn = assets.import, onDone } = {}) {
  const o = migrationOffer(info, storage);
  if (!o.offer) return null;
  const msg = h('span', { role: 'status' });
  const done = (r) => { banner.hidden = true; if (onDone) onDone(r); };
  const banner = h('div', { class: 'banner migrate-banner', role: 'region', 'aria-label': 'Import saved queries' }, [
    h('span', { text: 'Import ' + o.count + ' queries saved in this browser into your account? (they will be private)' }),
    h('button', { type: 'button', text: 'Import', on: { click: async () => {
      const r = await importLocal(info, { storage, importFn });
      if (r.ok) done(r);
      else mount(msg, errorPanel(r.error || { type: 'import', message: 'Import failed; your local queries are unchanged.' }));
    } } }),
    h('button', { type: 'button', class: 'secondary', text: 'Not now', on: { click: () => done({ ok: false, reason: 'later' }) } }),
    h('button', { type: 'button', class: 'secondary', text: 'Never', on: { click: () => { declineImport(info, storage); done({ ok: false, reason: 'never' }); } } }),
    msg,
  ]);
  return banner;
}

// ── panel ───────────────────────────────────────────────────────────────
const isConflict = (err) => !!(err && err.status === 409);
const currentVersion = (err) => (err && err.body && Number.isInteger(err.body.current_version) ? err.body.current_version : null);

/** Version-conflict choice: Reload (discard mine) or Overwrite (retry with the server's version). */
export function buildConflictChoice(err, { onReload, onOverwrite } = {}) {
  const cv = currentVersion(err);
  return h('div', { class: 'banner', role: 'alert' }, [
    h('span', { text: 'This query was changed elsewhere' + (cv !== null ? ' (now version ' + cv + ')' : '') + '. ' }),
    h('button', { type: 'button', class: 'secondary', text: 'Reload', on: { click: () => onReload && onReload() } }),
    cv !== null ? h('button', { type: 'button', class: 'secondary', text: 'Overwrite', on: { click: () => onOverwrite && onOverwrite(cv) } }) : null,
  ]);
}

/**
 * Server saved-query panel for the console sidebar.
 * opts: {info, getSql() -> string, onOpen(sql), storage}. Shows NOT_AVAILABLE when features.assets is off.
 */
export async function renderServerSaved(container, { info, getSql, onOpen, storage = defaultStorage() } = {}) {
  if (!assetsEnabled(info)) {
    mount(container, h('p', { class: 'muted placeholder', role: 'status', text: NOT_AVAILABLE }));
    return;
  }
  const gen = sessionGeneration();
  const principal = str(info.principal);
  const dialogBox = h('div');
  const migrateBox = h('div');
  const mineList = h('ul');
  const sharedList = h('ul');
  const msg = h('div', { role: 'status' });

  async function openAsset(a) {
    try { const full = await assets.get(a.id); if (onOpen) onOpen(assetSql(full)); } catch (err) { mount(msg, errorPanel(err)); }
  }
  async function withConflict(op) {
    try { await op(); await refresh(); } catch (err) {
      if (!isConflict(err)) { mount(msg, errorPanel(err)); return; }
      mount(msg, buildConflictChoice(err, {
        onReload: () => { mount(msg, []); refresh(); },
        onOverwrite: (cv) => { mount(msg, []); withConflict(() => op(cv)); },
      }));
    }
  }
  const item = (a, own) => h('li', { class: 'saved-item' }, [
    h('button', { type: 'button', class: 'saved-name', text: str(a.name) || '(unnamed)', on: { click: () => openAsset(a) } }),
    h('button', { type: 'button', class: 'secondary', text: 'Run', on: { click: async () => {
      try {
        const r = await assets.run(a.id);
        mount(msg, h('span', { class: 'muted', text: (Array.isArray(r && r.rows) ? r.rows.length : 0) + ' row(s)'
          + (r && r.truncated ? ' (truncated)' : '') + (r && Number.isFinite(r.elapsed_ms) ? ' in ' + r.elapsed_ms + ' ms' : '') }));
      } catch (err) { mount(msg, errorPanel(err)); }
    } } }),
    own ? h('button', { type: 'button', class: 'secondary', text: 'Rename', on: { click: () => {
      const n = window.prompt('New name', str(a.name));
      if (n && n.trim()) withConflict((v) => assets.put(a.id, v === undefined ? a.version : v, { name: n.trim() }));
    } } }) : null,
    own ? h('button', { type: 'button', class: 'secondary', text: 'Delete', on: { click: () => {
      if (window.confirm('Delete saved query "' + str(a.name) + '"?')) withConflict((v) => assets.delete(a.id, v === undefined ? a.version : v));
    } } }) : h('span', { class: 'muted', text: str(a.owner) }),
  ]);

  async function refresh() {
    let list;
    try { list = normalizeList(await assets.list('query')); } catch (err) {
      if (gen === sessionGeneration()) mount(msg, errorPanel(err));
      return;
    }
    if (gen !== sessionGeneration()) return;
    const { mine, shared } = splitAssets(list, principal);
    mount(mineList, mine.length ? mine.map((a) => item(a, true)) : [h('li', { class: 'muted', text: 'None yet.' })]);
    mount(sharedList, shared.length ? shared.map((a) => item(a, false)) : [h('li', { class: 'muted', text: 'Nothing shared with you.' })]);
  }

  function drawMigrate() {
    const banner = buildMigrationBanner(info, { storage, onDone: (r) => { drawMigrate(); if (r && r.ok) refresh(); } });
    const removeBtn = canRemoveLocal(info, storage)
      ? h('button', { type: 'button', class: 'secondary', text: 'Remove local copy', on: { click: () => {
        if (!window.confirm('Remove the queries saved in this browser? Your server copies stay.')) return;
        try { storage.removeItem(SAVED_KEY); } catch (_) { /* storage blocked */ }
        drawMigrate();
      } } })
      : null;
    mount(migrateBox, [banner, removeBtn]);
  }

  const saveBtn = h('button', { type: 'button', class: 'secondary', text: 'Save to server', on: { click: () => {
    const sql = str(getSql && getSql()).trim();
    if (!sql) { mount(msg, h('span', { class: 'muted', text: 'The editor is empty.' })); return; }
    mount(dialogBox, buildSaveDialog({
      onCancel: () => mount(dialogBox, []),
      onSubmit: async ({ name, visibility, roles }) => {
        await assets.create({ kind: 'query', name, visibility, roles, body: { sql } });
        mount(dialogBox, []);
        await refresh();
      },
    }));
  } } });

  mount(container, [
    migrateBox,
    h('div', { class: 'toolbar' }, [h('strong', { text: 'My queries' }), saveBtn]),
    dialogBox, msg, mineList,
    h('div', { class: 'toolbar' }, [h('strong', { text: 'Shared with me' })]),
    sharedList,
  ]);
  drawMigrate();
  await refresh();
}
