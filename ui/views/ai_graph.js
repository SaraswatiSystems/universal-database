// Knowledge graph + semantic cache panels (UI2-7g), route #/ai-graph. READ-ONLY views over the AI-layer
// stores (services/data_plane/optional/ai/knowledge_graph.py, semantic_cache.py).
// Backend routes do NOT exist yet, so each panel FEATURE-GATES on /ui-api/info features and sends no
// request while gated. A 404 or {available:false} from any route renders "not available".
// ASSUMED route contract (all GET, run as the viewer, admin-only or viewer-scoped is the server's call):
//   features.knowledge_graph === true gates the graph panel; features.semantic_cache === true the cache panel.
//   GET /ui-api/ai/graph/stats -> {entities, relations, by_kind:{kind:n}, by_relation:{kind:n}, unresolved}
//   GET /ui-api/ai/graph/find?name=<s> -> {entities:[Entity], truncated?}  (KnowledgeGraph.find: EXACT match on
//       name or qualname, not a substring search)
//   GET /ui-api/ai/graph/neighbourhood?id=<entity id>&depth=<1..3>
//       -> {entity: Entity, entities:[Entity], relations:[Relation], truncated?}
//       KnowledgeGraph.neighbourhood returns entities only: the ROUTE must add the centre `entity` and the
//       `relations` among the returned ids, and the SERVER must bound depth and entity/relation counts
//       (the UI also dedupes relations and caps nodes at MAX_NODES and edges at MAX_EDGES).
//   GET /ui-api/ai/cache/stats -> SemanticCache.stats(): {hits, misses, evictions, expired, stale, entries,
//       namespaces, hit_rate, threshold, ...}
//   Entity = {id, kind, name, qualname, path, line, end_line, signature, docstring}
//   Relation = {source, target, kind, line, resolved}
// No cache entries (prompts/responses) are shown: stats only. Every value is rendered as text.
import { h, svg, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';

export const GRAPH_NOT_AVAILABLE = 'Knowledge graph is not available on this server.';
export const CACHE_NOT_AVAILABLE = 'Semantic cache is not available on this server.';
export const GRAPH_PATHS = {
  stats: '/ui-api/ai/graph/stats',
  find: (name) => '/ui-api/ai/graph/find?name=' + encodeURIComponent(name),
  hood: (id, depth) => '/ui-api/ai/graph/neighbourhood?id=' + encodeURIComponent(id) + '&depth=' + depth,
};
export const CACHE_PATHS = { stats: '/ui-api/ai/cache/stats' };
export const MAX_NODES = 60;
export const MAX_QUERY_CHARS = 200;
export const MAX_EDGES = 4 * MAX_NODES;

const arr = (v) => (Array.isArray(v) ? v : []);
const obj = (v) => (v && typeof v === 'object' && !Array.isArray(v) ? v : {});
const num = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : null);

export const graphAvailable = (info) => !!(info && info.features && info.features.knowledge_graph === true);
export const cacheAvailable = (info) => !!(info && info.features && info.features.semantic_cache === true);

/** Clamp a depth to 1..3 (default 1). */
export function clampDepth(d) {
  const n = Number(d);
  return Number.isInteger(n) ? Math.min(3, Math.max(1, n)) : 1;
}

const isNA = (d) => d && d.available === false;

/** Stats table from a {name: number} map. */
function countTable(title, m) {
  const rows = Object.keys(obj(m)).sort().map((k) => h('tr', {}, [h('td', { text: cellText(k) }), h('td', { text: String(num(m[k]) ?? '') })]));
  return h('table', { class: 'grid' }, [h('thead', {}, [h('tr', {}, [h('th', { text: title }), h('th', { text: 'Count' })])]), h('tbody', {}, rows)]);
}

/** Graph stats block. Exported for tests. */
export function renderGraphStats(s) {
  const d = obj(s);
  return h('div', { class: 'aigraph-stats' }, [
    h('p', {}, [['Entities', d.entities], ['Relations', d.relations], ['Unresolved', d.unresolved]]
      .map(([k, v]) => h('span', { class: 'chip', text: k + ' ' + (num(v) ?? '–') + ' ' }))),
    countTable('Entity kind', d.by_kind), countTable('Relation kind', d.by_relation),
  ]);
}

/**
 * Neighbourhood as an SVG: centre entity in the middle, others on a circle, relations as lines.
 * Node count capped at MAX_NODES. Exported for tests.
 */
export function renderNeighbourhood(d, onPick) {
  const centre = obj(d && d.entity);
  const ents = arr(d && d.entities).filter((e) => e && typeof e.id === 'string' && e.id !== centre.id).slice(0, MAX_NODES - 1);
  if (typeof centre.id !== 'string') return h('p', { class: 'muted', text: 'Entity not found.' });
  const W = 420; const H = 320; const R = 120; const cx = W / 2; const cy = H / 2;
  const pos = new Map([[centre.id, [cx, cy]]]);
  ents.forEach((e, i) => { const a = (2 * Math.PI * i) / Math.max(1, ents.length); pos.set(e.id, [cx + R * Math.cos(a), cy + R * Math.sin(a)]); });
  const seen = new Set(); const rels = [];
  for (const r of arr(d && d.relations)) {
    if (rels.length >= MAX_EDGES) break;
    if (!r || !pos.has(r.source) || !pos.has(r.target)) continue;
    const key = r.source + '|' + r.target + '|' + String(r.kind);
    if (seen.has(key)) continue;
    seen.add(key); rels.push(r);
  }
  const kids = [];
  for (const r of rels) {
    const [x1, y1] = pos.get(r.source); const [x2, y2] = pos.get(r.target);
    kids.push(svg('line', { class: 'aigraph-edge', x1: x1.toFixed(1), y1: y1.toFixed(1), x2: x2.toFixed(1), y2: y2.toFixed(1), stroke: '#888', 'stroke-width': 1 }));
  }
  for (const e of [centre, ...ents]) {
    const [x, y] = pos.get(e.id);
    kids.push(svg('circle', { class: 'aigraph-node' + (e.id === centre.id ? ' centre' : ''), cx: x.toFixed(1), cy: y.toFixed(1), r: e.id === centre.id ? 7 : 5,
      fill: e.id === centre.id ? '#D55E00' : '#0072B2' }, [svg('title', { text: cellText(e.qualname || e.name || e.id) })]));
    kids.push(svg('text', { class: 'aigraph-label', x: (x + 8).toFixed(1), y: (y + 4).toFixed(1), 'font-size': 10, text: cellText(e.name || e.id) }));
  }
  const list = h('table', { class: 'grid' }, [
    h('thead', {}, [h('tr', {}, ['Name', 'Kind', 'Path', 'Line'].map((t) => h('th', { text: t })))]),
    h('tbody', {}, [centre, ...ents].map((e) => h('tr', {}, [
      h('td', {}, [onPick && e.id !== centre.id
        ? h('button', { type: 'button', class: 'link', text: cellText(e.qualname || e.name || e.id), on: { click: () => onPick(e.id) } })
        : h('span', { text: cellText(e.qualname || e.name || e.id) })]),
      h('td', { text: cellText(e.kind ?? '') }), h('td', { text: cellText(e.path ?? '') }), h('td', { text: String(num(e.line) ?? '') }),
    ]))),
  ]);
  return h('div', { class: 'aigraph-hood' }, [
    svg('svg', { viewBox: '0 0 ' + W + ' ' + H, width: String(W), height: String(H), role: 'img',
      'aria-label': 'neighbourhood of ' + cellText(centre.name || centre.id) + ': ' + ents.length + ' entities, ' + rels.length + ' relations' }, kids),
    d && d.truncated ? h('p', { class: 'muted', text: 'Result truncated by the server.' }) : null,
    centre.docstring ? h('p', { class: 'muted', text: cellText(centre.docstring) }) : null,
    list,
  ]);
}

/** Cache stats block. Exported for tests. */
export function renderCacheStats(s) {
  const d = obj(s);
  const hr = num(d.hit_rate);
  const rows = Object.keys(d).filter((k) => num(d[k]) !== null).sort()
    .map((k) => h('tr', {}, [h('td', { text: cellText(k) }), h('td', { text: k === 'hit_rate' ? (hr * 100).toFixed(1) + '%' : String(d[k]) })]));
  const W = 200; const bar = hr === null ? 0 : Math.max(0, Math.min(1, hr)) * W;
  return h('div', { class: 'aicache-stats' }, [
    svg('svg', { viewBox: '0 0 ' + W + ' 12', width: String(W), height: '12', role: 'img', 'aria-label': 'hit rate ' + (hr === null ? 'unknown' : (hr * 100).toFixed(1) + '%') }, [
      svg('rect', { x: 0, y: 0, width: W, height: 12, fill: '#ddd' }),
      svg('rect', { class: 'aicache-hit', x: 0, y: 0, width: bar.toFixed(1), height: 12, fill: '#009E73' }),
    ]),
    h('table', { class: 'grid' }, [h('thead', {}, [h('tr', {}, [h('th', { text: 'Counter' }), h('th', { text: 'Value' })])]), h('tbody', {}, rows)]),
  ]);
}

const na = (text) => h('p', { class: 'placeholder', role: 'status', text });

/**
 * Render the page. ctx: {req} (defaults to api.request).
 * Returns {ready, graph:{available, find, open}, cache:{available, refresh}, controls}.
 */
export function renderAiGraph(root, info, ctx = {}) {
  const req = ctx.req || request;
  const gOk = graphAvailable(info); const cOk = cacheAvailable(info);
  const gStats = h('div', {}); const gOut = h('div', {}); const status = h('p', { class: 'muted', role: 'status' });
  const cOut = h('div', {});
  const nameBox = h('input', { type: 'text', 'aria-label': 'Entity name', maxlength: String(MAX_QUERY_CHARS), placeholder: 'name' });
  const depthBox = h('select', { 'aria-label': 'Depth' }, [1, 2, 3].map((n) => h('option', { value: String(n), text: String(n) })));
  const gFail = (err, out) => { status.textContent = '';
    mount(out, [err && err.status === 404 ? na(GRAPH_NOT_AVAILABLE) : errorPanel(err)]); };

  let gSeq = 0; let cSeq = 0; // per-panel request tokens: only the latest response may mount
  async function open(id) {
    if (!gOk) return false;
    const my = ++gSeq;
    try {
      const d = await req('GET', GRAPH_PATHS.hood(id, clampDepth(depthBox.value)));
      if (my !== gSeq) return false;
      if (isNA(d)) { mount(gOut, [na(GRAPH_NOT_AVAILABLE)]); return false; }
      mount(gOut, [renderNeighbourhood(d, open)]); return true;
    } catch (err) { if (my === gSeq) gFail(err, gOut); return false; }
  }

  async function find() {
    if (!gOk) return false;
    const q = nameBox.value.trim();
    if (!q || q.length > MAX_QUERY_CHARS) { status.textContent = 'Enter a name (1-' + MAX_QUERY_CHARS + ' chars).'; return false; }
    status.textContent = 'Searching...';
    const my = ++gSeq;
    try {
      const d = await req('GET', GRAPH_PATHS.find(q));
      if (my !== gSeq) return false;
      if (isNA(d)) { status.textContent = ''; mount(gOut, [na(GRAPH_NOT_AVAILABLE)]); return false; }
      const ents = arr(d && d.entities).filter((e) => e && typeof e.id === 'string');
      status.textContent = ents.length ? '' : 'No entities named ' + q + '.';
      mount(gOut, ents.length ? [h('ul', { class: 'aigraph-matches' }, ents.slice(0, MAX_NODES).map((e) => h('li', {}, [
        h('button', { type: 'button', class: 'link', text: cellText(e.qualname || e.name || e.id), on: { click: () => open(e.id) } }),
        h('span', { class: 'muted', text: ' ' + cellText(e.kind ?? '') + ' ' + cellText(e.path ?? '') }),
      ])))] : []);
      return ents.length > 0;
    } catch (err) { if (my === gSeq) gFail(err, gOut); return false; }
  }

  async function refresh() {
    if (!cOk) return false;
    const my = ++cSeq;
    try {
      const d = await req('GET', CACHE_PATHS.stats);
      if (my !== cSeq) return false;
      if (isNA(d)) { mount(cOut, [na(CACHE_NOT_AVAILABLE)]); return false; }
      mount(cOut, [renderCacheStats(d)]); return true;
    } catch (err) { if (my !== cSeq) return false; mount(cOut, [err && err.status === 404 ? na(CACHE_NOT_AVAILABLE) : errorPanel(err)]); return false; }
  }

  async function loadGraph() {
    if (!gOk) return;
    try {
      const d = await req('GET', GRAPH_PATHS.stats);
      mount(gStats, [isNA(d) ? na(GRAPH_NOT_AVAILABLE) : renderGraphStats(d)]);
    } catch (err) { gFail(err, gStats); }
  }

  const graphSec = gOk
    ? h('section', { class: 'aigraph' }, [h('h3', { text: 'Knowledge graph' }), gStats,
      h('form', { on: { submit: (e) => { e.preventDefault(); find(); } } }, [h('label', {}, ['Find ', nameBox]), ' ',
        h('label', {}, ['Depth ', depthBox]), ' ', h('button', { type: 'submit', text: 'Find' })]), status, gOut])
    : h('section', { class: 'aigraph' }, [h('h3', { text: 'Knowledge graph' }), na(GRAPH_NOT_AVAILABLE)]);
  const cacheSec = cOk
    ? h('section', { class: 'aicache' }, [h('h3', { text: 'Semantic cache' }),
      h('button', { type: 'button', text: 'Refresh', on: { click: () => refresh() } }), cOut])
    : h('section', { class: 'aicache' }, [h('h3', { text: 'Semantic cache' }), na(CACHE_NOT_AVAILABLE)]);
  mount(root, [h('section', { class: 'content ai-graph' }, [h('h2', { text: 'Knowledge graph & semantic cache' }),
    h('p', { class: 'muted', text: 'Read-only views of the AI-layer stores.' }), graphSec, cacheSec])]);
  const ready = Promise.all([loadGraph(), refresh()]).then(() => undefined);
  return { ready, graph: { available: gOk, find, open }, cache: { available: cOk, refresh },
    controls: { nameBox, depthBox } };
}
