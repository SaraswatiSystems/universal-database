// Personas (WEB_UI_V2.md section 3) and workspaces. A persona is a lens only:
// it picks the home page, nav order and defaults. It never grants access;
// admin-only items and server-side authorization are checked independently.

/** Workspaces in default order. phase = WEB_UI_V2.md section 5 phase that fills it. */
export const WORKSPACES = [
  { id: 'data', label: 'Data', phase: 1 },
  { id: 'build', label: 'Build', phase: 9 },
  { id: 'search_ai', label: 'Search & AI', phase: 7 },
  { id: 'stream', label: 'Stream', phase: 6 },
  { id: 'quality', label: 'Quality & Governance', phase: 3 },
  { id: 'observe', label: 'Observe', phase: 4 },
  { id: 'operate', label: 'Operate', phase: 10 },
  { id: 'secure', label: 'Secure', phase: 11 },
  { id: 'agents', label: 'Agents', phase: 8 },
];

/**
 * Items per workspace. kind 'page' = a built v1 route; kind 'planned' = not built yet.
 * feature: /ui-api/info features key gating it (aliases allowed); admin: hidden for non-admins;
 * needsDataDir: hidden on memory storage (server has no data_dir).
 */
export const ITEMS = [
  { id: 'browser', ws: 'data', kind: 'page', route: 'browser', label: 'Table browser', desc: 'Browse tables, schema, indexes and rows.' },
  { id: 'models', ws: 'data', kind: 'page', route: 'models', label: 'Models', desc: 'Key/value, documents, time series, column store, vectors, blobs.' },
  { id: 'files', ws: 'data', kind: 'page', route: 'files', label: 'Files', desc: 'Data directory files.', admin: true, needsDataDir: true },
  { id: 'dictionary', ws: 'data', kind: 'page', route: 'catalog', label: 'Data dictionary', desc: 'Descriptions, owners, tags, classification.' },
  { id: 'console', ws: 'build', kind: 'page', route: 'console', label: 'SQL console', desc: 'Run SQL, EXPLAIN, transactions, saved queries.' },
  { id: 'builder', ws: 'build', kind: 'page', route: 'builder', label: 'Query builder', desc: 'Build a query without SQL: pick columns, filters and aggregates; preview, run, chart.' },
  { id: 'explorer', ws: 'build', kind: 'page', route: 'explorer', label: 'API explorer', desc: 'Call allowlisted engine methods with typed forms.', admin: true },
  { id: 'schema_studio', ws: 'build', kind: 'planned', phase: 9, label: 'Schema studio', desc: 'Constraints, triggers, procedures, deploy requests.', feature: 'constraints' },
  { id: 'schema_evo', ws: 'build', kind: 'planned', phase: 9, label: 'Online schema changes', desc: 'ALTER TABLE and migrations.', feature: 'schema_evolution' },
  { id: 'fts', ws: 'search_ai', kind: 'planned', phase: 7, label: 'Full-text search', desc: 'Search indexes and suggestions.', feature: 'fts' },
  { id: 'rag', ws: 'search_ai', kind: 'page', route: 'ai', label: 'RAG playground', desc: 'Compare FTS, vector and fused (RRF) retrieval side by side, run with your own permissions.' },
  { id: 'evals', ws: 'search_ai', kind: 'page', route: 'evals', label: 'Retrieval evals', desc: 'Eval sets, runs, recall/MRR/nDCG trends and run comparison, run with your own permissions.' },
  { id: 'ai_graph', ws: 'search_ai', kind: 'page', route: 'ai-graph', label: 'Knowledge graph & semantic cache', desc: 'Read-only knowledge-graph neighbourhoods and semantic-cache stats.' },
  { id: 'vector', ws: 'search_ai', kind: 'planned', phase: 7, label: 'Vector map & RAG playground', desc: 'Embeddings, neighbours, retrieval evals.', feature: 'vector' },
  { id: 'cdc', ws: 'stream', kind: 'planned', phase: 6, label: 'CDC tail', desc: 'Change data capture feed.', feature: 'cdc' },
  { id: 'ingest', ws: 'stream', kind: 'planned', phase: 6, label: 'Ingest & streaming', desc: 'Resumable uploads and real-time ingestion.', feature: 'streaming' },
  { id: 'lineage', ws: 'stream', kind: 'planned', phase: 6, label: 'Lineage', desc: 'Feeds, views, FKs, replicas.' },
  { id: 'quality', ws: 'quality', kind: 'page', route: 'quality', label: 'Data quality', desc: 'Column profiles (nulls, distinct, ranges, distributions) and freshness.' },
  { id: 'scorecard', ws: 'quality', kind: 'page', route: 'scorecard', label: 'Quality rules & scorecard', desc: 'Observing rules, scores, trends and incidents; rules run with your own rights.', feature: 'quality_rules' },
  { id: 'retention', ws: 'quality', kind: 'planned', phase: 1, label: 'Retention & TTL', desc: 'Row and key TTL policies.', feature: 'ttl' },
  { id: 'governance', ws: 'quality', kind: 'page', route: 'catalog', label: 'Governance catalog', desc: 'Classification, owners and stewards (data dictionary).' },
  { id: 'dashboard', ws: 'observe', kind: 'page', route: 'dashboard', label: 'Dashboard', desc: 'Engine overview and metrics.' },
  { id: 'dashboards', ws: 'observe', kind: 'page', route: 'dashboards', label: 'Dashboards', desc: 'Tiles of saved queries, each run with your own rights.', feature: 'assets' },
  { id: 'analytics', ws: 'observe', kind: 'page', route: 'observe', label: 'Health, SLOs & alerts', desc: 'Health, latency, errors, trends, slow queries and alerts.' },
  { id: 'usage', ws: 'observe', kind: 'page', route: 'usage', label: 'Cost & usage', desc: 'Storage per table and engine, growth, idle tables, query volume (since process start; proxy units, not money).' },
  { id: 'replication', ws: 'operate', kind: 'planned', phase: 10, label: 'Replication & failover', desc: 'Replicas, lag, failover.', feature: 'replication', admin: true },
  { id: 'mpp', ws: 'operate', kind: 'planned', phase: 10, label: 'Cluster & MPP', desc: 'Shards, rebalance, MPP queries.', feature: 'mpp', admin: true },
  { id: 'backups', ws: 'operate', kind: 'planned', phase: 10, label: 'Backups & maintenance', desc: 'Backups, compaction, vacuum.', admin: true },
  { id: 'mvcc', ws: 'operate', kind: 'planned', phase: 10, label: 'MVCC snapshots', desc: 'Snapshot stats.', feature: 'mvcc' },
  { id: 'security', ws: 'secure', kind: 'planned', phase: 11, label: 'Security center', desc: 'Users, roles, RLS, masking, audit log.', feature: 'security', admin: true },
  { id: 'agents', ws: 'agents', kind: 'page', route: 'agents', label: 'Agent console', desc: 'Agent identities, scoped tokens, guardrails, approvals and activity replay.', admin: true },
];

const ALL_WS = WORKSPACES.map((w) => w.id);
/** Put the listed workspaces first, then the rest in default order (every workspace stays reachable). */
const order = (...first) => [...first, ...ALL_WS.filter((w) => !first.includes(w))];

/** The 16 personas. home: route ('home' = persona home page, or a v1 route). */
export const PERSONAS = [
  { id: 'business_analyst', label: 'Business analyst', home: 'home', nav: order('data', 'observe', 'quality'), defaults: { detail: 'plain' } },
  { id: 'analyst', label: 'Analyst', home: 'console', nav: order('build', 'data', 'observe'), defaults: { detail: 'normal' } },
  { id: 'data_scientist', label: 'Data scientist', home: 'home', nav: order('data', 'search_ai', 'build'), defaults: { detail: 'normal' } },
  { id: 'data_engineer', label: 'Data engineer', home: 'home', nav: order('stream', 'data', 'quality', 'build'), defaults: { detail: 'full' } },
  { id: 'backend_engineer', label: 'Backend engineer', home: 'home', nav: order('build', 'data', 'observe'), defaults: { detail: 'full' } },
  { id: 'frontend_engineer', label: 'Frontend engineer', home: 'home', nav: order('build', 'data', 'search_ai'), defaults: { detail: 'normal' } },
  { id: 'sre', label: 'SRE', home: 'home', nav: order('observe', 'operate', 'secure'), defaults: { detail: 'full' } },
  { id: 'platform_engineer', label: 'Platform engineer', home: 'home', nav: order('operate', 'observe', 'stream'), defaults: { detail: 'full' } },
  { id: 'devops', label: 'DevOps', home: 'home', nav: order('operate', 'build', 'observe'), defaults: { detail: 'full' } },
  { id: 'admin', label: 'Admin', home: 'home', nav: order('secure', 'operate', 'observe'), defaults: { detail: 'full' } },
  { id: 'director', label: 'Director', home: 'home', nav: order('observe', 'quality', 'data'), defaults: { detail: 'plain' } },
  { id: 'finops', label: 'FinOps', home: 'home', nav: order('observe', 'operate', 'data'), defaults: { detail: 'plain' } },
  { id: 'data_governance', label: 'Data governance', home: 'home', nav: order('quality', 'secure', 'data', 'stream'), defaults: { detail: 'normal' } },
  { id: 'data_quality', label: 'Data quality', home: 'home', nav: order('quality', 'data', 'stream'), defaults: { detail: 'normal' } },
  { id: 'ai_team', label: 'AI team', home: 'home', nav: order('search_ai', 'data', 'agents'), defaults: { detail: 'normal' } },
  { id: 'agent_team', label: 'Agent team', home: 'home', nav: order('agents', 'search_ai', 'secure'), defaults: { detail: 'normal' } },
];

/** Home cards per persona: item ids, most relevant first. */
export const PERSONA_TOOLS = {
  business_analyst: ['dashboards', 'dashboard', 'builder', 'browser', 'dictionary', 'console'],
  analyst: ['console', 'builder', 'browser', 'dashboard'],
  data_scientist: ['rag', 'browser', 'quality', 'models', 'vector', 'console', 'fts'],
  data_engineer: ['cdc', 'ingest', 'lineage', 'browser', 'retention', 'console'],
  backend_engineer: ['console', 'schema_studio', 'schema_evo', 'browser', 'models'],
  frontend_engineer: ['console', 'explorer', 'browser', 'models'],
  sre: ['analytics', 'dashboard', 'replication', 'mvcc'],
  platform_engineer: ['analytics', 'usage', 'mpp', 'replication', 'dashboard', 'files'],
  devops: ['backups', 'schema_evo', 'dashboard', 'files'],
  admin: ['security', 'agents', 'files', 'backups', 'dashboard'],
  director: ['dashboards', 'analytics', 'usage', 'dashboard', 'quality'],
  finops: ['usage', 'dashboards', 'dashboard', 'browser', 'files'],
  data_governance: ['governance', 'dictionary', 'lineage', 'retention', 'security'],
  data_quality: ['quality', 'scorecard', 'dictionary', 'browser', 'retention', 'lineage'],
  ai_team: ['rag', 'vector', 'fts', 'models', 'console'],
  agent_team: ['agents', 'dictionary', 'vector', 'console'],
};

export const DEFAULT_PERSONA = 'analyst';

// /ui-api/info key aliases (older gateways report vector_index).
const FEATURE_ALIASES = { vector: ['vector', 'vector_index'] };

/**
 * Feature state from /ui-api/info: 'on', 'off' (with hint) or 'unknown' (key missing).
 * Returns {state, hint}. Never throws on a missing/odd info shape.
 */
export function featureState(info, feature) {
  if (!feature) return { state: 'on', hint: null };
  const feats = info && info.features && typeof info.features === 'object' ? info.features : {};
  const keys = FEATURE_ALIASES[feature] || [feature];
  let seen = false;
  let on = false;
  for (const k of keys) {
    if (Object.prototype.hasOwnProperty.call(feats, k)) { seen = true; if (feats[k]) on = true; }
  }
  if (on) return { state: 'on', hint: null };
  if (!seen) return { state: 'unknown', hint: null };
  const hints = info && info.hints && typeof info.hints === 'object' ? info.hints : {};
  let hint = null;
  for (const k of keys) if (typeof hints[k] === 'string' && hints[k]) { hint = hints[k]; break; }
  return { state: 'off', hint: hint || 'This feature is not enabled on this engine.' };
}

/** Is an item visible for this info? Admin-only and data_dir checks; persona plays no part. */
export function itemVisible(info, item) {
  if (item.admin && !(info && info.is_admin)) return false;
  if (item.needsDataDir && !(info && info.storage_type && info.storage_type !== 'memory')) return false;
  return true;
}

export function getPersona(id) {
  return PERSONAS.find((p) => p.id === id) || PERSONAS.find((p) => p.id === DEFAULT_PERSONA);
}

export function workspaceItems(info, wsId) {
  return ITEMS.filter((it) => it.ws === wsId && itemVisible(info, it));
}

/** Home cards for a persona: its tools that are visible to this principal. */
export function personaTools(info, personaId) {
  const ids = PERSONA_TOOLS[getPersona(personaId).id] || [];
  return ids.map((id) => ITEMS.find((it) => it.id === id)).filter((it) => it && itemVisible(info, it));
}

/** Visible workspaces in the persona's nav order (a workspace with no visible items is hidden). */
export function navWorkspaces(info, personaId) {
  const p = getPersona(personaId);
  return p.nav.map((id) => WORKSPACES.find((w) => w.id === id))
    .filter((w) => w && workspaceItems(info, w.id).length > 0);
}

// Preference: localStorage keyed per principal; every access guarded (storage may be blocked).
const PREF_PREFIX = 'dbui.persona.';
const prefKey = (principal) => PREF_PREFIX + encodeURIComponent(principal || '(trusted)');

export function loadPersona(principal) {
  let v = null;
  try { v = localStorage.getItem(prefKey(principal)); } catch (_) { v = null; }
  return PERSONAS.some((p) => p.id === v) ? v : DEFAULT_PERSONA;
}

export function savePersona(principal, id) {
  if (!PERSONAS.some((p) => p.id === id)) return false;
  try { localStorage.setItem(prefKey(principal), id); return true; } catch (_) { return false; }
}
