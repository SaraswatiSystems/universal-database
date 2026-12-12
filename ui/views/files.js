// Admin data-files viewer (UI-3): metadata only (D3), never file contents.
import { h, mount, errorPanel } from '../render.js';
import { getFiles } from '../api.js';

export const CATEGORIES = ['catalog', 'wal', 'undo_journal', 'audit_log', 'column_store', 'lsm_sstable',
  'btree_snapshot', 'backup', 'blob', 'mvcc', 'config', 'secret', 'other'];

/** Human-readable byte size. */
export function humanSize(n) {
  if (typeof n !== 'number' || !isFinite(n)) return '';
  const u = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let i = 0; let v = n;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i += 1; }
  return (i ? v.toFixed(1) : String(v)) + ' ' + u[i];
}

const catOf = (e) => (CATEGORIES.includes(e.category) ? e.category : 'other');
const badge = (cat) => h('span', { class: 'badge cat cat-' + cat, text: cat });

/** Build a tree {name, path, entry, children: Map, size, count} from flat entries. */
export function buildTree(entries) {
  const root = { name: '.', path: '', entry: null, children: new Map(), size: 0, count: 0 };
  for (const e of entries) {
    if (!e || typeof e.path !== 'string') continue;
    const parts = e.path.split('/').filter(Boolean);
    let node = root;
    parts.forEach((p, i) => {
      if (!node.children.has(p)) {
        node.children.set(p, { name: p, path: parts.slice(0, i + 1).join('/'), entry: null, children: new Map(), size: 0, count: 0 });
      }
      node = node.children.get(p);
    });
    node.entry = e;
  }
  const total = (n) => {
    let s = 0; let c = 0;
    for (const ch of n.children.values()) {
      total(ch);
      if (ch.entry && ch.entry.kind === 'file') { s += typeof ch.entry.size === 'number' ? ch.entry.size : 0; c += 1; }
      s += ch.size; c += ch.count;
    }
    n.size = s; n.count = c;
  };
  total(root);
  return root;
}

function sorter(key) {
  return (a, b) => {
    const ad = a.children.size > 0 || (a.entry && a.entry.kind === 'dir');
    const bd = b.children.size > 0 || (b.entry && b.entry.kind === 'dir');
    if (ad !== bd) return ad ? -1 : 1;
    if (key === 'size') {
      const sa = ad ? a.size : (a.entry && a.entry.size) || 0;
      const sb = bd ? b.size : (b.entry && b.entry.size) || 0;
      if (sa !== sb) return sb - sa;
    } else if (key === 'mtime') {
      const ma = (a.entry && a.entry.mtime) || ''; const mb = (b.entry && b.entry.mtime) || '';
      if (ma !== mb) return ma < mb ? 1 : -1;
    }
    return a.name.localeCompare(b.name);
  };
}

/** Does node (or a descendant) match the filter text? */
function matches(node, q) {
  if (!q) return true;
  if (node.path.toLowerCase().includes(q) || (node.entry && String(node.entry.category).toLowerCase() === q)) return true;
  for (const ch of node.children.values()) if (matches(ch, q)) return true;
  return false;
}

function renderNode(node, opts) {
  const kids = [...node.children.values()].filter((c) => matches(c, opts.q)).sort(sorter(opts.sort));
  return h('ul', { class: 'file-tree' }, kids.map((c) => {
    const e = c.entry || { kind: 'dir' };
    const isDir = e.kind === 'dir' || c.children.size > 0;
    const red = !!e.redacted;
    const meta = [];
    if (red) meta.push(h('span', { class: 'badge danger', text: '\u{1F512} redacted', title: 'Metadata withheld (secret or symlink)' }));
    if (c.entry && !isDir) meta.push(badge(catOf(e)));
    if (e.kind === 'symlink') meta.push(h('span', { class: 'muted', text: 'symlink' }));
    if (isDir) meta.push(h('span', { class: 'muted', text: humanSize(c.size) + ' in ' + c.count + ' file' + (c.count === 1 ? '' : 's') }));
    else if (!red) meta.push(h('span', { class: 'muted', text: humanSize(e.size) }));
    if (!red && e.mtime) meta.push(h('span', { class: 'muted', text: String(e.mtime) }));
    const label = [h('span', { class: 'file-name', text: c.name + (isDir ? '/' : '') }), ' ', ...meta.flatMap((m) => [m, ' '])];
    if (!isDir) return h('li', {}, label);
    return h('li', {}, [h('details', { open: opts.q || opts.depth < 1 ? true : false }, [
      h('summary', {}, label), renderNode(c, { ...opts, depth: opts.depth + 1 })])]);
  }));
}

/** Render the Files view into root. */
export async function renderFiles(root) {
  const box = h('div', { class: 'content' });
  mount(root, box);
  mount(box, h('div', { class: 'muted', text: 'Loading…' }));
  let data;
  try { data = await getFiles(); } catch (err) {
    if (err && err.status === 403) mount(box, h('div', { class: 'banner', role: 'alert', text: 'The files viewer is admin-only.' }));
    else if (err && err.status === 404) mount(box, h('div', { class: 'banner', text: 'This storage has no data directory (memory storage).' }));
    else mount(box, errorPanel(err));
    return;
  }
  const entries = Array.isArray(data && data.entries) ? data.entries : [];
  const tree = buildTree(entries);
  const filter = h('input', { type: 'search', placeholder: 'Filter by path or category', 'aria-label': 'filter' });
  const sort = h('select', { 'aria-label': 'sort' }, [['name', 'Name'], ['size', 'Size'], ['mtime', 'Modified']].map(([v, t]) => h('option', { value: v, text: 'Sort: ' + t })));
  const out = h('div');
  const draw = () => mount(out, renderNode(tree, { q: filter.value.trim().toLowerCase(), sort: sort.value, depth: 0 }));
  filter.addEventListener('input', draw);
  sort.addEventListener('change', draw);
  mount(box, [
    h('h2', { text: 'Data files' }),
    h('p', { class: 'muted', text: 'Metadata only; file contents are never shown. ' + entries.length + ' entries, ' + humanSize(tree.size) + ' total.' }),
    data && data.truncated ? h('div', { class: 'banner', role: 'status', text: 'Listing truncated at ' + data.cap + ' entries.' }) : null,
    h('div', { class: 'legend' }, CATEGORIES.map(badge)),
    h('div', { class: 'toolbar' }, [filter, sort, h('button', { class: 'secondary', text: 'Refresh', on: { click: () => renderFiles(root) } })]),
    out]);
  draw();
}
