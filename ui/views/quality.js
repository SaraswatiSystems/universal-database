// Data quality: column profile tab (UI2-3d), route #/quality/<table>.
// Contract (UI2-3a/3b/3c): GET /ui-api/quality/profile/<table>?sample=1 ->
//   {table, row_count_sampled, truncated, sampled?, notice?, columns:[{name, type, null_count,
//    null_pct, distinct_count, distinct_capped, min, max, mean, top_values:[{value,count}],
//    histogram?:[{lo,hi,count}|{label,count}], masked}]}
// GET /ui-api/quality/freshness?table=<t> -> {status: fresh|stale|unknown, last_write?, column?,
//    age_s?, row_growth?, growth_label?, ttl?}.
// Values are display text only. Masked or pii/confidential columns show "aggregates only" and the
// client drops min/max/mean/top values/histogram even if the server sent them (defence in depth).
import { h, mount, cellText, errorPanel } from '../render.js';
import { request } from '../api.js';
import { getClassifications, govBadge } from '../governance.js';
import { getPersona } from '../personas.js';
import { buildChart, specToNode, formatNumber } from '../chart.js';

export const NOT_AVAILABLE = 'not available on this server';
export const AGG_ONLY = 'aggregates only';
const CLASSIFIED = ['pii', 'confidential'];
const MAX_BARS = 20;

const enc = encodeURIComponent;
export const profilePath = (t, sample) => '/ui-api/quality/profile/' + enc(String(t)) + (sample ? '?sample=1' : '');
export const freshnessPath = (t) => '/ui-api/quality/freshness?table=' + enc(String(t));

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const num = (v, d = 2) => (isNum(v) ? (Math.abs(v) >= 1e15 ? formatNumber(v) : String(Number(v.toFixed(d)))) : 'n/a');

/** True when a column must show aggregates only (masked, or classified pii/confidential). */
export function aggregatesOnly(col, cls) {
  return !!(col && col.masked) || CLASSIFIED.includes(cls);
}

/** Bars [{label, count}] from histogram (preferred) or top_values; [] when none or restricted. */
export function columnBars(col, cls) {
  if (!col || aggregatesOnly(col, cls)) return [];
  const out = [];
  if (Array.isArray(col.histogram) && col.histogram.length) {
    for (const b of col.histogram.slice(0, MAX_BARS)) {
      if (!b || !isNum(b.count)) continue;
      const label = b.label !== undefined ? cellText(b.label) : cellText(b.lo) + '–' + cellText(b.hi);
      out.push({ label, count: b.count });
    }
  } else if (Array.isArray(col.top_values)) {
    for (const t of col.top_values.slice(0, MAX_BARS)) if (t && isNum(t.count)) out.push({ label: cellText(t.value), count: t.count });
  }
  return out;
}

/**
 * Display model of one column: {name, type, restricted, stats:[[label, text]], bars, plain}.
 * mode 'plain' gives a sentence and no bars.
 */
export function columnModel(col, cls, mode) {
  const restricted = aggregatesOnly(col, cls);
  const nullPct = isNum(col.null_pct) ? col.null_pct : null;
  const distinct = isNum(col.distinct_count) ? String(col.distinct_count) + (col.distinct_capped ? '+' : '') : 'n/a';
  const stats = [['Nulls', (nullPct === null ? 'n/a' : num(nullPct) + '%') + (isNum(col.null_count) ? ' (' + col.null_count + ')' : '')]];
  if (!col.masked) stats.push(['Distinct', distinct]);
  if (!restricted) {
    if (col.min !== null && col.min !== undefined) stats.push(['Min', cellText(col.min)]);
    if (col.max !== null && col.max !== undefined) stats.push(['Max', cellText(col.max)]);
    if (isNum(col.mean)) stats.push(['Mean', num(col.mean)]);
  }
  const plain = (nullPct === null ? 'Unknown share' : num(nullPct, 1) + '%') + ' empty'
    + (col.masked ? '' : ', ' + distinct + ' different values');
  return { name: cellText(col.name), type: cellText(col.type), restricted, stats,
    bars: mode === 'plain' ? [] : columnBars(col, cls), plain };
}

/** Freshness chip model {text, cls} from the 3c response (unknown never reads as fresh). */
export function freshnessChip(fr) {
  const s = fr && typeof fr.status === 'string' ? fr.status : 'unknown';
  const known = s === 'fresh' || s === 'stale';
  let text = known ? (s === 'fresh' ? 'Fresh' : 'Stale') : 'Freshness unknown';
  if (known && isNum(fr.age_s)) text += ' · last write ' + ageText(fr.age_s) + ' ago';
  if (known && fr.column) text += ' (' + cellText(fr.column) + ')';
  return { text, cls: 'chip fresh-' + (known ? s : 'unknown') };
}

function ageText(s) {
  if (s < 90) return Math.round(s) + ' s';
  if (s < 5400) return Math.round(s / 60) + ' min';
  if (s < 172800) return Math.round(s / 3600) + ' h';
  return Math.round(s / 86400) + ' d';
}

/** True when an error says the table is too big to profile without sample=1. */
export function needsSample(err) {
  if (!err || err.status === 404) return false;
  const t = String(err.type || '') + ' ' + String(err.message || '');
  return /sample/i.test(t);
}

function barsChart(bars) {
  const res = buildChart(['value', 'count'], bars.map((b) => [b.label, b.count]), { type: 'bar', x: 'value', y: ['count'] });
  return res.spec ? h('div', { class: 'quality-chart' }, [specToNode(res.spec)]) : null;
}

function columnCard(col, cls, mode) {
  const m = columnModel(col, cls, mode);
  return h('section', { class: 'card quality-col', 'data-col': m.name }, [
    h('h3', {}, [h('code', { text: m.name }), ' ', h('span', { class: 'muted', text: m.type }), ' ', govBadge(cls),
      m.restricted ? h('span', { class: 'badge agg-only', text: AGG_ONLY,
        title: col.masked ? 'Values are masked for you' : 'Classified column: only counts are shown' }) : null]),
    mode === 'plain'
      ? h('p', { text: m.plain })
      : h('dl', { class: 'quality-stats' }, m.stats.flatMap(([k, v]) => [h('dt', { text: k }), h('dd', { text: v })])),
    m.bars.length ? barsChart(m.bars) : null,
  ]);
}

/**
 * Render the quality tab for a table. ctx: {persona, mode ('plain'|'detailed'), req, classify, tables, nav}.
 * Returns {ready} (a promise for tests).
 */
export function renderQuality(root, info, table, ctx = {}) {
  const req = ctx.req || request;
  const classify = ctx.classify || getClassifications;
  const p = getPersona(ctx.persona);
  let mode = ctx.mode || (p.defaults && p.defaults.detail === 'plain' ? 'plain' : 'detailed');
  const nav = typeof ctx.nav === 'function' ? ctx.nav : () => {};

  if (!table) {
    const names = Array.isArray(ctx.tables) ? ctx.tables : [];
    mount(root, [h('h2', { text: 'Data quality' }),
      names.length
        ? h('ul', { class: 'quality-tables' }, names.map((t) => h('li', {}, [
          h('button', { type: 'button', class: 'link', text: String(t), on: { click: () => nav(String(t)) } })])))
        : h('p', { class: 'muted', text: 'Pick a table from the table browser to profile it.' })]);
    return { ready: Promise.resolve() };
  }

  let sample = !!ctx.sample;
  let profile = null;
  let classes = null;
  const chip = h('span', { class: 'chip fresh-unknown', text: 'Freshness …' });
  const notice = h('p', { class: 'muted quality-notice', role: 'status' });
  const body = h('div', { class: 'quality-cols' }, [h('p', { class: 'muted', text: 'Loading...' })]);
  const sampleBox = h('input', { type: 'checkbox', 'aria-label': 'Profile a sample', checked: sample });
  const modeBtn = h('button', { type: 'button', class: 'secondary' });
  const tableBadge = h('span');

  function draw() {
    modeBtn.textContent = mode === 'plain' ? 'Show details' : 'Plain language';
    if (!profile) return;
    const cols = Array.isArray(profile.columns) ? profile.columns : [];
    const colCls = (classes && classes.columns) || {};
    const n = isNum(profile.row_count_sampled) ? profile.row_count_sampled : 0;
    const srvNotice = typeof profile.notice === 'string' ? profile.notice
      : typeof profile.sample_notice === 'string' ? profile.sample_notice : '';
    notice.textContent = srvNotice || ((profile.truncated || profile.sampled) ? 'Profiled a sample of ' + n + ' rows.' : 'Profiled ' + n + ' rows.');
    mount(body, cols.length ? cols.map((c) => columnCard(c || {}, colCls[c && c.name], mode))
      : [h('p', { class: 'muted', text: 'No visible columns.' })]);
  }

  async function loadProfile() {
    mount(body, [h('p', { class: 'muted', text: 'Loading...' })]);
    profile = null;
    try {
      profile = await req('GET', profilePath(table, sample));
      draw();
    } catch (err) {
      if (err && err.status === 404) {
        notice.textContent = '';
        mount(body, [h('p', { class: 'placeholder', role: 'status', text: 'Profiling ' + NOT_AVAILABLE + ' (or unknown table).' })]);
      } else if (needsSample(err) && !sample) {
        notice.textContent = cellText(err.message);
        mount(body, [h('p', { class: 'muted', text: 'This table is large: turn on "Profile a sample" to profile the first rows only.' })]);
      } else mount(body, [errorPanel(err)]);
    }
  }

  async function loadFreshness() {
    try {
      const fr = await req('GET', freshnessPath(table));
      const c = freshnessChip(fr);
      chip.className = c.cls; chip.textContent = c.text;
      chip.setAttribute('title', fr && fr.growth_label ? 'Row growth ' + cellText(fr.growth_label) : 'Freshness from the latest timestamp column');
    } catch (err) {
      chip.className = 'chip fresh-unknown';
      chip.textContent = err && err.status === 404 ? 'Freshness ' + NOT_AVAILABLE : 'Freshness unknown';
    }
  }

  sampleBox.addEventListener('change', () => { sample = !!sampleBox.checked; loadProfile(); });
  modeBtn.addEventListener('click', () => { mode = mode === 'plain' ? 'detailed' : 'plain'; draw(); });

  mount(root, [
    h('div', { class: 'toolbar' }, [h('h2', {}, ['Quality: ', h('code', { text: String(table) })]), tableBadge, chip]),
    h('div', { class: 'toolbar' }, [h('label', { class: 'chart-field' }, [sampleBox, ' Profile a sample (large tables)']), modeBtn]),
    notice, body,
  ]);
  draw();
  const clsP = Promise.resolve().then(() => classify(table)).catch(() => null).then((c) => {
    classes = c;
    mount(tableBadge, [govBadge(c && c.table, 'table')]);
  });
  const ready = Promise.all([clsP.then(loadProfile), loadFreshness()]).then(() => draw());
  return { ready, setMode: (m) => { mode = m; draw(); } };
}
