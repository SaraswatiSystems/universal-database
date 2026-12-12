// Data dictionary (UI2-1f): browse, classification badges, table detail with a
// column grid, inline annotation edit (admin or the table's annotation owner),
// name-based suggestion chips that only fill the form, "Copy for agent".
// Annotations are advisory: they never change access control; the server checks every write.
// Backend contract (UI2-1d): /ui-api/dictionary, /tables/<t>, /tables/<t>/columns/<c>, /suggest, /agent.
import { h, mount, append, errorPanel, copyText, cellText } from '../render.js';
import { dictionary } from '../api.js';
import { kvBadge, sortKvLast, invalidateDictTable } from '../governance.js';

export const CLASSIFICATIONS = ['pii', 'confidential', 'internal', 'public'];
export const NOT_AVAILABLE = 'Data dictionary not available on this server';
const CLASS_LABEL = { pii: 'PII', confidential: 'Confidential', internal: 'Internal', public: 'Public' };
const TAG_RE = /^[a-z0-9_:-]{1,48}$/;

/** True for the dictionary shape ({tables: [...]}). */
export function isDictionary(r) {
  return !!(r && typeof r === 'object' && Array.isArray(r.tables));
}

const str = (v) => (typeof v === 'string' ? v : v === null || v === undefined ? '' : String(v));
const tagsOf = (a) => (a && Array.isArray(a.tags) ? a.tags.map(str) : []);
const ann = (x) => (x && x.annotation && typeof x.annotation === 'object' ? x.annotation : {});

/** Editing is shown only to admins or to the table's annotation owner (the server still decides). */
export function canEdit(info, table) {
  if (!info) return false;
  if (info.is_admin) return true;
  const owner = ann(table).owner;
  return !!(info.principal && owner && owner === info.principal);
}

/** Classification badge: colour class plus text, never colour alone. */
export function classBadge(cls) {
  if (!CLASSIFICATIONS.includes(cls)) return h('span', { class: 'badge cls cls-none', text: 'Unclassified' });
  return h('span', { class: 'badge cls cls-' + cls, text: CLASS_LABEL[cls], title: 'Classification: ' + cls });
}

/** Client-side filter over dictionary tables: q (name/description/columns/tags), tag, classification, owner. */
export function filterTables(tables, f = {}) {
  const q = str(f.q).trim().toLowerCase();
  return (Array.isArray(tables) ? tables : []).filter((t) => {
    const a = ann(t);
    const cols = Array.isArray(t.columns) ? t.columns : [];
    if (f.classification) {
      const hit = f.classification === 'none'
        ? !CLASSIFICATIONS.includes(a.classification)
        : a.classification === f.classification || cols.some((c) => ann(c).classification === f.classification);
      if (!hit) return false;
    }
    if (f.tag && !tagsOf(a).includes(f.tag) && !cols.some((c) => tagsOf(ann(c)).includes(f.tag))) return false;
    if (f.owner && str(a.owner) !== f.owner && str(a.steward) !== f.owner) return false;
    if (!q) return true;
    const hay = [t.name, a.description, ...tagsOf(a), a.owner, a.steward,
      ...cols.flatMap((c) => [c.name, ann(c).description, ...tagsOf(ann(c))])];
    return hay.some((x) => str(x).toLowerCase().includes(q));
  });
}

/** Distinct tags / owners across the dictionary (for filter selects). */
export function facets(tables) {
  const tags = new Set();
  const owners = new Set();
  for (const t of Array.isArray(tables) ? tables : []) {
    const a = ann(t);
    tagsOf(a).forEach((x) => tags.add(x));
    for (const c of Array.isArray(t.columns) ? t.columns : []) tagsOf(ann(c)).forEach((x) => tags.add(x));
    if (a.owner) owners.add(str(a.owner));
    if (a.steward) owners.add(str(a.steward));
  }
  return { tags: [...tags].sort(), owners: [...owners].sort() };
}

/**
 * Normalise /ui-api/dictionary/suggest to {column: {suggestion, reason, confidence}} for one table.
 * Accepts {suggestions:[{table, column, ...}]}, a bare list, or {tables:{t:{col:{...}}}}.
 */
export function suggestionsFor(r, table) {
  const out = {};
  const ok = (s) => s && typeof s === 'object' && CLASSIFICATIONS.includes(s.suggestion);
  const list = Array.isArray(r) ? r : r && Array.isArray(r.suggestions) ? r.suggestions : null;
  if (list) {
    for (const s of list) {
      if (ok(s) && typeof s.column === 'string' && (s.table === undefined || s.table === table)) out[s.column] = s;
    }
  } else if (r && r.tables && typeof r.tables === 'object' && !Array.isArray(r.tables)) {
    const t = r.tables[table];
    if (t && typeof t === 'object') for (const [c, s] of Object.entries(t)) if (ok(s)) out[c] = s;
  }
  return out;
}

/** One table from a {tables:[...]} response (dictionary list or agent export). */
export function pickTable(r, name) {
  return r && Array.isArray(r.tables) ? r.tables.find((t) => t && t.name === name) || null : null;
}

/** GET tables/<t> returns the entry directly. */
const asEntry = (r, name) => (r && typeof r === 'object' && r.name === name ? r : null);

/** Parse "a, b c" into tags (lowercased, deduped). Returns {tags, bad}. */
export function parseTags(text) {
  const tags = [];
  const bad = [];
  for (const raw of str(text).split(/[\s,]+/)) {
    const t = raw.trim().toLowerCase();
    if (!t) continue;
    if (!TAG_RE.test(t)) bad.push(raw);
    else if (!tags.includes(t)) tags.push(t);
  }
  return { tags, bad };
}

/** Fields that differ from the current annotation (partial update; '' clears to null). */
export function changedFields(current, form) {
  const out = {};
  for (const [k, v] of Object.entries(form)) {
    const cur = current ? current[k] : undefined;
    if (k === 'tags') {
      if (JSON.stringify([...v].sort()) !== JSON.stringify(tagsOf(current).sort())) out.tags = v;
    } else {
      const nv = v === '' ? null : v;
      if ((cur === undefined ? null : cur) !== nv) out[k] = nv;
    }
  }
  return out;
}

const tagChips = (tags) => tags.map((t) => h('span', { class: 'chip', text: t }));
const notFound = (err) => err && err.status === 404;

/**
 * Render the dictionary. table: null for the list, or a table name for its detail.
 * nav(name|null) changes the route (deep link #/catalog/<table>).
 */
export async function renderCatalog(root, info, table, nav) {
  const box = h('section', { class: 'content catalog' }, [h('p', { class: 'muted', text: 'Loading data dictionary…' })]);
  mount(root, [box]);
  if (table) { await renderDetail(box, info, table, nav); return; }
  let dict;
  try {
    dict = await dictionary.list();
  } catch (err) {
    mount(box, [h('h2', { text: 'Data dictionary' }), notFound(err) ? h('p', { class: 'placeholder', role: 'status', text: NOT_AVAILABLE }) : errorPanel(err)]);
    return;
  }
  if (!isDictionary(dict)) {
    mount(box, [h('h2', { text: 'Data dictionary' }), h('p', { class: 'placeholder', role: 'status', text: NOT_AVAILABLE })]);
    return;
  }
  renderList(box, info, dict, nav);
}

const ADVISORY = 'Annotations are advisory metadata: they never change who can read or write data (RLS, masking and ACLs do).';

function renderList(box, info, dict, nav) {
  const tables = dict.tables;
  const fc = facets(tables);
  const q = h('input', { type: 'search', placeholder: 'Search tables, columns, descriptions, tags', 'aria-label': 'Search the data dictionary' });
  const opt = (v, t) => h('option', { value: v, text: t });
  const tagSel = h('select', { 'aria-label': 'Filter by tag' }, [opt('', 'Any tag'), ...fc.tags.map((t) => opt(t, t))]);
  const clsSel = h('select', { 'aria-label': 'Filter by classification' }, [opt('', 'Any classification'),
    ...CLASSIFICATIONS.map((c) => opt(c, CLASS_LABEL[c])), opt('none', 'Unclassified')]);
  const ownSel = h('select', { 'aria-label': 'Filter by owner or steward' }, [opt('', 'Any owner'), ...fc.owners.map((o) => opt(o, o))]);
  const count = h('p', { class: 'muted', role: 'status' });
  const list = h('div', { class: 'cards' });
  const draw = () => {
    const rows = sortKvLast(filterTables(tables, { q: q.value, tag: tagSel.value, classification: clsSel.value, owner: ownSel.value }));
    count.textContent = rows.length + ' of ' + tables.length + ' tables';
    mount(list, rows.map((t) => {
      const a = ann(t);
      const cols = Array.isArray(t.columns) ? t.columns : [];
      const pii = cols.filter((c) => ['pii', 'confidential'].includes(ann(c).classification)).length;
      return h('div', { class: 'card' }, [
        h('button', { type: 'button', class: 'link', text: str(t.name), on: { click: () => nav(t.name) } }),
        ' ', classBadge(a.classification), kvBadge(t) ? ' ' : null, kvBadge(t),
        h('p', { class: a.description ? '' : 'muted', text: a.description ? str(a.description) : 'No description' }),
        h('p', { class: 'muted', text: cols.length + ' columns' + (pii ? ' · ' + pii + ' sensitive' : '') +
          (a.owner ? ' · owner ' + str(a.owner) : '') + (a.steward ? ' · steward ' + str(a.steward) : '') }),
        tagsOf(a).length ? h('div', { class: 'chips' }, tagChips(tagsOf(a))) : null,
      ]);
    }));
    if (!rows.length) append(list, h('p', { class: 'muted', text: tables.length ? 'No tables match.' : 'No tables visible.' }));
  };
  for (const el of [q, tagSel, clsSel, ownSel]) el.addEventListener(el === q ? 'input' : 'change', draw);
  mount(box, [
    h('h2', { text: 'Data dictionary' }),
    h('p', { class: 'muted', text: ADVISORY }),
    h('div', { class: 'toolbar' }, [q, tagSel, clsSel, ownSel]),
    count, list,
  ]);
  draw();
}

function field(label, control) {
  return h('label', { class: 'field' }, [h('span', { text: label }), control]);
}

function classSelect(value) {
  const sel = h('select', {}, [h('option', { value: '', text: 'Unclassified' }),
    ...CLASSIFICATIONS.map((c) => h('option', { value: c, text: CLASS_LABEL[c] }))]);
  sel.value = CLASSIFICATIONS.includes(value) ? value : '';
  return sel;
}

/** Annotation form. kind 'table' | 'column'. onSave(fields) / onClear(). Returns {el, setClassification, msg}. */
function annotationForm(kind, current, info, onSave, onClear) {
  const a = current || {};
  const desc = h('textarea', { rows: '3', maxlength: '2000', value: str(a.description) });
  const tags = h('input', { type: 'text', value: tagsOf(a).join(', '), placeholder: 'tag_a, tag-b' });
  const cls = classSelect(a.classification);
  const owner = kind === 'table' ? h('input', { type: 'text', value: str(a.owner), disabled: !(info && info.is_admin),
    title: info && info.is_admin ? null : 'Only an admin can change the owner' }) : null;
  const steward = kind === 'table' ? h('input', { type: 'text', value: str(a.steward) }) : null;
  const msg = h('div', { role: 'status' });
  const save = h('button', { type: 'submit', text: 'Save' });
  const clearBtn = h('button', { type: 'button', class: 'secondary', text: 'Clear annotation' });
  const form = h('form', { class: 'annot-form' }, [
    field('Description', desc), field('Tags', tags), field('Classification', cls),
    owner ? field('Owner', owner) : null, steward ? field('Steward', steward) : null,
    h('div', { class: 'toolbar' }, [save, clearBtn]), msg,
  ]);
  form.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const pt = parseTags(tags.value);
    if (pt.bad.length) { mount(msg, errorPanel({ type: 'bad_request', message: 'Invalid tag(s): ' + pt.bad.join(', ') + ' (use a-z 0-9 _ : -, at most 48 chars)' })); return; }
    const values = { description: desc.value, tags: pt.tags, classification: cls.value };
    if (steward) values.steward = steward.value.trim();
    if (owner && !owner.disabled) values.owner = owner.value.trim();
    const fields = changedFields(a, values);
    if (!Object.keys(fields).length) { mount(msg, h('p', { class: 'muted', text: 'Nothing changed.' })); return; }
    save.disabled = true;
    try { await onSave(fields); } catch (err) { mount(msg, errorPanel(err)); } finally { save.disabled = false; }
  });
  clearBtn.addEventListener('click', async () => {
    if (!window.confirm('Clear this ' + kind + ' annotation?')) return;
    try { await onClear(); } catch (err) { mount(msg, errorPanel(err)); }
  });
  return { el: form, setClassification: (c) => { cls.value = c; cls.focus(); }, msg };
}

async function renderDetail(box, info, name, nav) {
  const back = h('button', { type: 'button', class: 'secondary', text: '← All tables', on: { click: () => nav(null) } });
  let t;
  try {
    t = asEntry(await dictionary.table(name), name);
  } catch (err) {
    if (!notFound(err)) { mount(box, [back, errorPanel(err)]); return; }
    t = null;
  }
  if (!t) {
    mount(box, [back, h('h2', { text: str(name) }), h('p', { class: 'placeholder', role: 'status',
      text: 'Table not found in the data dictionary (or the data dictionary is not available on this server).' })]);
    back.focus();
    return;
  }
  const editable = canEdit(info, t);
  const reload = () => renderCatalog(box.parentNode || box, info, name, nav);
  let sugg = {};
  if (editable) {
    try { sugg = suggestionsFor(await dictionary.suggest(name), name); } catch (_) { sugg = {}; }
  }
  const a = ann(t);
  const copyMsg = h('span', { class: 'muted', role: 'status' });
  const copyBtn = h('button', { type: 'button', class: 'secondary', text: 'Copy for agent', on: { click: async () => {
    let payload;
    try {
      const r = await dictionary.agent(name);
      const at = pickTable(r, name);
      payload = { schema_version: r && r.schema_version, tables: at ? [at] : [] };
    } catch (err) {
      copyMsg.textContent = err && err.message ? 'Failed: ' + err.message : 'Failed';
      return;
    }
    copyMsg.textContent = (await copyText(JSON.stringify(payload, null, 2))) ? 'Copied' : 'Clipboard unavailable';
  } } });

  const colEdit = h('div');
  const openColumn = (c, presetClass) => {
    const f = annotationForm('column', ann(c), info,
      async (fields) => { await dictionary.setColumn(name, c.name, fields); invalidateDictTable(name); reload(); },
      async () => { await dictionary.clearColumn(name, c.name); invalidateDictTable(name); reload(); });
    mount(colEdit, [h('h3', { text: 'Column ' + str(c.name) }), f.el]);
    if (presetClass) {
      f.setClassification(presetClass);
      append(f.msg, h('p', { class: 'hint', text: 'Suggestion filled in; review and press Save to apply.' }));
    }
  };
  const cols = Array.isArray(t.columns) ? t.columns : [];
  const head = ['Column', 'Type', 'Keys', 'Null', 'Classification', 'Description', 'Tags'];
  if (editable) head.push('');
  const grid = h('table', { class: 'meta-table col-grid' }, [
    h('thead', {}, [h('tr', {}, head.map((x) => h('th', { scope: 'col', text: x })))]),
    h('tbody', {}, cols.map((c) => {
      const ca = ann(c);
      const keys = [c.pk ? 'PK' : null, c.unique && !c.pk ? 'UNIQUE' : null,
        c.fk ? 'FK → ' + str(c.fk.table) + (c.fk.column ? '.' + str(c.fk.column) : '') : null,
        c.indexed ? 'indexed' : null].filter(Boolean).join(' · ');
      const s = sugg[c.name];
      const chip = editable && s && !CLASSIFICATIONS.includes(ca.classification)
        ? h('button', { type: 'button', class: 'chip suggest', title: 'Fills the form only; nothing is saved until you press Save',
          text: 'Looks like ' + CLASS_LABEL[s.suggestion] + ': ' + str(s.reason) + ' (' + str(s.confidence) + '), apply?',
          on: { click: () => openColumn(c, s.suggestion) } })
        : null;
      return h('tr', {}, [
        h('th', { scope: 'row', text: str(c.name) }),
        h('td', { text: cellText(c.type) }),
        h('td', { text: keys }),
        h('td', { text: c.nullable ? 'yes' : 'no' }),
        h('td', {}, [classBadge(ca.classification), chip ? ' ' : null, chip]),
        h('td', { class: ca.description ? '' : 'muted', text: ca.description ? str(ca.description) : '—' }),
        h('td', {}, tagChips(tagsOf(ca))),
        editable ? h('td', {}, [h('button', { type: 'button', class: 'secondary', text: 'Edit',
          'aria-label': 'Edit column ' + str(c.name), on: { click: () => openColumn(c, null) } })]) : null,
      ]);
    })),
  ]);
  const idx = Array.isArray(t.indexes) ? t.indexes : [];
  const tableForm = editable
    ? annotationForm('table', a, info,
      async (fields) => { await dictionary.setTable(name, fields); invalidateDictTable(name); reload(); },
      async () => { await dictionary.clearTable(name); invalidateDictTable(name); reload(); })
    : null;
  mount(box, [
    back,
    h('h2', {}, [str(t.name) + ' ', classBadge(a.classification)]),
    h('p', { class: 'muted', text: 'Engine: ' + cellText(t.engine) +
      ' · Rows (estimate): ' + (typeof t.row_count_estimate === 'number' ? t.row_count_estimate : 'unknown') +
      ' · Owner: ' + (a.owner ? str(a.owner) : '—') + ' · Steward: ' + (a.steward ? str(a.steward) : '—') }),
    h('p', { class: a.description ? '' : 'muted', text: a.description ? str(a.description) : 'No description yet.' }),
    tagsOf(a).length ? h('div', { class: 'chips' }, tagChips(tagsOf(a))) : null,
    h('div', { class: 'toolbar' }, [copyBtn, copyMsg]),
    h('p', { class: 'muted', text: ADVISORY }),
    h('h3', { text: 'Columns' }),
    cols.length ? grid : h('p', { class: 'muted', text: 'No visible columns.' }),
    colEdit,
    idx.length ? h('h3', { text: 'Indexes' }) : null,
    idx.length ? h('ul', {}, idx.map((i) => h('li', { text: str(i.name) + ' (' + (Array.isArray(i.columns) ? i.columns.map(str).join(', ') : '') + ')' + (i.unique ? ' unique' : '') }))) : null,
    editable ? h('h3', { text: 'Edit table annotation' }) : null,
    tableForm ? tableForm.el : h('p', { class: 'muted', text: 'Read only: only an admin or this table\'s owner can edit its annotation.' }),
  ]);
  back.focus();
}
