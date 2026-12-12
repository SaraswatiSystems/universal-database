// SQL console charts (UI2-2a): bar, line, scatter, pie from a {columns, rows} result.
// Pure logic builds a spec tree {tag, attrs, children|text}; the DOM is built only via
// render.js svg()/h(), and SVG export serialises the same tree with XML escaping.
// Data labels are always text (textContent / escaped), never markup.
import { h, svg, mount } from './render.js';
import { download } from './grid.js';

export const MAX_POINTS = 2000;
export const MAX_SLICES = 12;
// Okabe-Ito colour-blind-safe palette. Hex goes into fill/stroke attributes so an
// exported SVG keeps its colours; app.css overrides them per theme via .series-N classes.
export const PALETTE = ['#0072B2', '#E69F00', '#009E73', '#CC79A7', '#56B4E9', '#D55E00', '#F0E442', '#000000'];
export const CHART_TYPES = ['bar', 'line', 'scatter', 'pie'];
const DATE_RX = /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$/;

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const isNull = (v) => v === null || v === undefined;

/** True for a date string whose Y-M-D survives a parse round trip (rejects 2026-02-30 rollover). */
export function isValidDate(v) {
  if (typeof v !== 'string' || !DATE_RX.test(v)) return false;
  const ms = Date.parse(v);
  if (Number.isNaN(ms)) return false;
  const y = +v.slice(0, 4), m = +v.slice(5, 7), d = +v.slice(8, 10);
  const c = new Date(Date.UTC(y, m - 1, d));
  return c.getUTCFullYear() === y && c.getUTCMonth() === m - 1 && c.getUTCDate() === d;
}

/** Shorten s to at most n chars keeping the start and the end ("abcd…wxyz"). */
export function truncateMiddle(s, n = 14) {
  s = String(s);
  if (s.length <= n) return s;
  const head = Math.ceil((n - 1) / 2), tail = n - 1 - head;
  return s.slice(0, head) + '…' + (tail ? s.slice(-tail) : '');
}

/** Middle-truncated labels; duplicates after truncation get " (i)" suffixes (i = position). */
export function legendLabels(names, n = 14) {
  const out = names.map((x) => truncateMiddle(x, n));
  const count = new Map();
  for (const l of out) count.set(l, (count.get(l) || 0) + 1);
  return out.map((l, i) => (count.get(l) > 1 ? truncateMiddle(names[i], n - 4) + ' (' + (i + 1) + ')' : l));
}

/** True when every numeric-looking attribute of the spec tree is finite. */
export function specIsFinite(spec) {
  for (const v of Object.values(spec.attrs || {})) {
    const t = String(v);
    if (/NaN|Infinity/.test(t) && !(spec.tag === 'text' || spec.tag === 'title')) return false;
  }
  return (spec.children || []).every(specIsFinite);
}

/** Classify each column: 'number' | 'date' | 'string' | 'empty' (all NULL). */
export function columnKinds(columns, rows) {
  return columns.map((_, i) => {
    let seen = 0, nums = 0, dates = 0;
    for (const r of rows) {
      const v = r[i];
      if (isNull(v)) continue;
      seen++;
      if (isNum(v)) nums++;
      else if (isValidDate(v)) dates++;
    }
    if (!seen) return 'empty';
    if (nums === seen) return 'number';
    if (dates === seen) return 'date';
    return 'string';
  });
}

/** Suggest {type, x, y[], series} (column names) or {message} when nothing is chartable. */
export function suggestChart(columns, rows) {
  if (!columns.length || !rows.length) return { message: 'No rows to chart.' };
  const kinds = columnKinds(columns, rows);
  const nums = columns.filter((_, i) => kinds[i] === 'number');
  const date = columns.find((_, i) => kinds[i] === 'date');
  const str = columns.find((_, i) => kinds[i] === 'string');
  if (!nums.length) return { message: 'No numeric columns to chart.' };
  if (date) return { type: 'line', x: date, y: nums, series: null };
  if (str) return { type: 'bar', x: str, y: nums, series: null };
  if (nums.length >= 2) return { type: 'scatter', x: nums[0], y: [nums[1]], series: null };
  return { type: 'bar', x: null, y: nums, series: null }; // x = row number
}

/** "Nice" tick values covering [min, max] (about `count` ticks). */
export function niceTicks(min, max, count = 5) {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return [];
  if (min === max) { const d = Math.abs(min) || 1; min -= d / 2; max += d / 2; }
  if (min > max) [min, max] = [max, min];
  // Halve before subtracting so +/-1e308 does not overflow to Infinity.
  const raw = ((max / 2 - min / 2) / Math.max(1, count)) * 2;
  if (!Number.isFinite(raw) || raw <= 0) return [];
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  const norm = raw / mag;
  const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10) * mag;
  const out = [];
  const start = Math.floor(min / step) * step;
  for (let v = start; out.length < 1000; v += step) {
    const r = Number((Math.round(v / step) * step).toPrecision(12));
    if (!Number.isFinite(r)) break;
    out.push(r === 0 ? 0 : r);
    if (r >= max) break;
  }
  return out;
}

/** Powers of ten covering [min, max] (both > 0) for a log axis. */
export function logTicks(min, max) {
  if (!(min > 0) || !(max > 0)) return [];
  const out = [];
  for (let e = Math.floor(Math.log10(min)); e <= Math.ceil(Math.log10(max)); e++) out.push(Number(('1e' + e)));
  return out;
}

/** Compact number text: 1234567 -> "1.23M", 0.000123 -> "1.23e-4". */
export function formatNumber(v) {
  if (!isNum(v)) return String(v);
  const a = Math.abs(v);
  if (a === 0) return '0';
  if (a >= 1e15 || a < 1e-3) return v.toExponential(2).replace(/\.?0+e/, 'e').replace('e+', 'e');
  for (const [d, s] of [[1e12, 'T'], [1e9, 'B'], [1e6, 'M'], [1e3, 'k']]) {
    if (a >= d) return Number((v / d).toPrecision(3)) + s;
  }
  return String(Number(v.toPrecision(4)));
}

function formatDate(ms, spanMs) {
  const iso = new Date(ms).toISOString();
  return spanMs < 2 * 86400000 ? iso.slice(0, 16).replace('T', ' ') : iso.slice(0, 10);
}

/** Pie slices: sum per category, drop NULL/<=0, keep the largest, group the rest as "Other". */
export function pieSlices(cats, values, max = MAX_SLICES) {
  const sums = new Map();
  let skipped = 0;
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (!isNum(v) || v <= 0) { skipped++; continue; }
    const k = isNull(cats[i]) ? 'NULL' : String(cats[i]);
    sums.set(k, (sums.get(k) || 0) + v);
  }
  let slices = [...sums].map(([label, value]) => ({ label, value })).sort((a, b) => b.value - a.value);
  if (slices.length > max) {
    const rest = slices.slice(max - 1).reduce((s, x) => s + x.value, 0);
    slices = slices.slice(0, max - 1).concat([{ label: 'Other', value: rest, other: true }]);
  }
  return { slices, skipped };
}

/**
 * Extract plottable series from rows (first MAX_POINTS rows only).
 * Returns {series:[{name, points:[{x, y, label}]}], xKind, skipped, capped, total}.
 */
export function prepareData(columns, rows, cfg) {
  const idx = (c) => (c === null || c === undefined ? -1 : columns.indexOf(c));
  const xi = idx(cfg.x), si = idx(cfg.series);
  const yis = (cfg.y || []).map(idx).filter((i) => i >= 0);
  const kinds = columnKinds(columns, rows);
  const xKind = xi < 0 ? 'index' : kinds[xi] === 'number' ? 'number' : kinds[xi] === 'date' ? 'date' : 'category';
  const total = rows.length;
  const used = rows.slice(0, MAX_POINTS);
  let skipped = 0;
  const groups = new Map();
  const group = (name) => { if (!groups.has(name)) groups.set(name, { name, points: [] }); return groups.get(name); };
  used.forEach((r, n) => {
    let x, label;
    if (xi < 0) { x = n + 1; label = String(n + 1); } else {
      const raw = r[xi];
      if (isNull(raw)) { skipped += yis.length; return; }
      label = String(raw);
      if (xKind === 'number') x = raw;
      else if (xKind === 'date') x = Date.parse(raw);
      else x = label;
    }
    for (const yi of yis) {
      const y = r[yi];
      if (!isNum(y) || (cfg.log && y <= 0)) { skipped++; continue; }
      const name = si >= 0 ? (isNull(r[si]) ? 'NULL' : String(r[si])) + (yis.length > 1 ? ' · ' + columns[yi] : '') : columns[yi];
      group(name).points.push({ x, y, label });
    }
  });
  return { series: [...groups.values()], xKind, skipped, capped: total > MAX_POINTS, total };
}

// ---- spec tree -------------------------------------------------------------
const el = (tag, attrs = {}, children = []) => ({ tag, attrs, children });
const txt = (attrs, text) => ({ tag: 'text', attrs, text: String(text) });
const tip = (text) => ({ tag: 'title', attrs: {}, text: String(text) });
const LABEL_FILL = '#5f6b7a';
const W = 720, HT = 360, M = { l: 64, r: 16, t: 16, b: 56 };

function linearScale(d0, d1, r0, r1, log) {
  if (log) { const a = Math.log10(d0), b = Math.log10(d1); return (v) => r0 + (Math.log10(v) - a) / ((b - a) || 1) * (r1 - r0); }
  // Halved differences keep +/-1e308 domains finite.
  return (v) => r0 + (v / 2 - d0 / 2) / ((d1 / 2 - d0 / 2) || 1) * (r1 - r0);
}

function yAxis(values, log) {
  let lo = Math.min(...values), hi = Math.max(...values);
  if (!log) { lo = Math.min(0, lo); hi = Math.max(0, hi); }
  const ticks = log ? logTicks(lo, hi) : niceTicks(lo, hi);
  if (ticks.length < 2) return { ticks: [lo, hi], lo, hi };
  return { ticks, lo: ticks[0], hi: ticks[ticks.length - 1] };
}

function frame(ax, sy) {
  const parts = [];
  for (const t of ax.ticks) {
    const y = sy(t).toFixed(1);
    parts.push(el('line', { x1: M.l, x2: W - M.r, y1: y, y2: y, class: 'chart-grid', stroke: '#d9dee5' }));
    parts.push(txt({ x: M.l - 6, y, 'text-anchor': 'end', 'dominant-baseline': 'middle', class: 'chart-label', fill: LABEL_FILL, 'font-size': 11 }, formatNumber(t)));
  }
  parts.push(el('line', { x1: M.l, x2: M.l, y1: M.t, y2: HT - M.b, class: 'chart-axis', stroke: LABEL_FILL }));
  parts.push(el('line', { x1: M.l, x2: W - M.r, y1: HT - M.b, y2: HT - M.b, class: 'chart-axis', stroke: LABEL_FILL }));
  return parts;
}

const seriesAttrs = (i, kind) => ({ class: 'series-' + (i % PALETTE.length) + ' ' + kind, [kind === 'chart-mark-line' ? 'stroke' : 'fill']: PALETTE[i % PALETTE.length] });

function barChart(data, cfg) {
  const cats = [];
  const seen = new Set();
  for (const s of data.series) for (const p of s.points) if (!seen.has(p.label)) { seen.add(p.label); cats.push(p.label); }
  const vals = data.series.flatMap((s) => s.points.map((p) => p.y));
  const ax = yAxis(vals, cfg.log);
  const sy = linearScale(ax.lo, ax.hi, HT - M.b, M.t, cfg.log);
  const base = cfg.log ? HT - M.b : sy(0);
  const band = (W - M.l - M.r) / Math.max(1, cats.length);
  const bw = Math.max(1, (band * 0.8) / Math.max(1, data.series.length));
  const pos = new Map(cats.map((c, i) => [c, i]));
  const marks = [];
  data.series.forEach((s, si) => {
    const g = s.points.map((p) => {
      const x = M.l + pos.get(p.label) * band + band * 0.1 + si * bw;
      const y = sy(p.y);
      return el('rect', { x: x.toFixed(1), y: Math.min(y, base).toFixed(1), width: bw.toFixed(1), height: Math.abs(base - y).toFixed(1), ...seriesAttrs(si, 'chart-mark') },
        [tip(p.label + ' — ' + s.name + ': ' + formatNumber(p.y))]);
    });
    marks.push(el('g', { 'aria-label': s.name }, g));
  });
  const every = Math.ceil(cats.length / 24);
  const labels = cats.map((c, i) => (i % every ? null : txt({ x: (M.l + i * band + band / 2).toFixed(1), y: HT - M.b + 14, 'text-anchor': 'middle', class: 'chart-label', fill: LABEL_FILL, 'font-size': 11 },
    c.length > 14 ? c.slice(0, 13) + '…' : c))).filter(Boolean);
  return [...frame(ax, sy), ...marks, ...labels];
}

function xyChart(data, cfg, kind) {
  const xs = data.series.flatMap((s) => s.points.map((p) => p.x));
  const ys = data.series.flatMap((s) => s.points.map((p) => p.y));
  const ax = yAxis(ys, cfg.log);
  const sy = linearScale(ax.lo, ax.hi, HT - M.b, M.t, cfg.log);
  const xlo = Math.min(...xs), xhi = Math.max(...xs);
  const isDate = data.xKind === 'date';
  let xt = isDate ? niceTicks(xlo, xhi, 6).filter((t) => t >= xlo && t <= xhi) : niceTicks(xlo, xhi, 6);
  if (xt.length < 2) xt = [xlo, xhi];
  const x0 = isDate ? xlo : xt[0], x1 = isDate ? xhi : xt[xt.length - 1];
  const sx = linearScale(x0, x1 === x0 ? x0 + 1 : x1, M.l, W - M.r, false);
  const parts = frame(ax, sy);
  for (const t of xt) parts.push(txt({ x: sx(t).toFixed(1), y: HT - M.b + 14, 'text-anchor': 'middle', class: 'chart-label', fill: LABEL_FILL, 'font-size': 11 },
    isDate ? formatDate(t, xhi - xlo) : formatNumber(t)));
  data.series.forEach((s, si) => {
    const pts = kind === 'line' ? s.points.slice().sort((a, b) => a.x - b.x) : s.points;
    const ch = [];
    if (kind === 'line' && pts.length > 1) {
      ch.push(el('polyline', { points: pts.map((p) => sx(p.x).toFixed(1) + ',' + sy(p.y).toFixed(1)).join(' '), fill: 'none', 'stroke-width': 1.5, ...seriesAttrs(si, 'chart-mark-line') }));
    }
    for (const p of pts) {
      ch.push(el('circle', { cx: sx(p.x).toFixed(1), cy: sy(p.y).toFixed(1), r: kind === 'line' ? 2.5 : 3.5, ...seriesAttrs(si, 'chart-mark') },
        [tip(s.name + ' — ' + (isDate ? p.label : formatNumber(p.x)) + ': ' + formatNumber(p.y))]));
    }
    parts.push(el('g', { 'aria-label': s.name }, ch));
  });
  return parts;
}

function pieChart(slices) {
  // Scale by the largest slice so the total of huge values stays finite.
  const big = Math.max(...slices.map((x) => x.value)) || 1;
  const total = slices.reduce((s, x) => s + x.value / big, 0);
  const cx = W / 2, cy = HT / 2, r = Math.min(W, HT) / 2 - 24;
  let a = -Math.PI / 2;
  return slices.map((s, i) => {
    const frac = s.value / big / total;
    const label = s.label + ': ' + formatNumber(s.value) + ' (' + (frac * 100).toFixed(1) + '%)';
    const attrs = seriesAttrs(i, 'chart-mark');
    if (frac >= 0.999999) return el('circle', { cx, cy, r, ...attrs }, [tip(label)]);
    const b = a + frac * 2 * Math.PI;
    const p = (t) => (cx + r * Math.cos(t)).toFixed(2) + ' ' + (cy + r * Math.sin(t)).toFixed(2);
    const d = 'M ' + cx + ' ' + cy + ' L ' + p(a) + ' A ' + r + ' ' + r + ' 0 ' + (b - a > Math.PI ? 1 : 0) + ' 1 ' + p(b) + ' Z';
    a = b;
    return el('path', { d, stroke: '#ffffff', 'stroke-width': 1, ...attrs }, [tip(label)]);
  });
}

/**
 * Build a chart spec. cfg: {type, x, y[], series, log}.
 * Returns {spec, legend:[{name, color}], notes:[string]} or {message}.
 */
export function buildChart(columns, rows, cfg) {
  if (!rows.length) return { message: 'No rows to chart.' };
  if (!cfg || !cfg.y || !cfg.y.length) return { message: 'No numeric columns to chart.' };
  const notes = [];
  let body, legend;
  if (cfg.type === 'pie') {
    const used = rows.slice(0, MAX_POINTS);
    const xi = columns.indexOf(cfg.x), yi = columns.indexOf(cfg.y[0]);
    const { slices, skipped } = pieSlices(used.map((r, n) => (xi < 0 ? String(n + 1) : r[xi])), used.map((r) => r[yi]));
    if (rows.length > MAX_POINTS) notes.push('Showing first ' + MAX_POINTS + ' of ' + rows.length + ' rows.');
    if (skipped) notes.push(skipped + ' NULL, non-numeric or non-positive value(s) skipped.');
    if (!slices.length) return { message: 'No positive numeric values to chart.', notes };
    body = pieChart(slices);
    legend = slices.map((s, i) => ({ name: s.label, color: PALETTE[i % PALETTE.length], index: i }));
  } else {
    const data = prepareData(columns, rows, cfg);
    if (data.capped) notes.push('Showing first ' + MAX_POINTS + ' of ' + data.total + ' rows.');
    if (data.skipped) notes.push(data.skipped + ' NULL or non-numeric value(s) skipped' + (cfg.log ? ' (log scale also skips values <= 0).' : '.'));
    if (!data.series.length) return { message: 'No numeric values to chart.', notes };
    if ((cfg.type === 'line' || cfg.type === 'scatter') && data.xKind === 'category') {
      return { message: 'Line and scatter charts need a numeric or date x column.', notes };
    }
    body = cfg.type === 'bar' ? barChart(data, cfg) : xyChart(data, cfg, cfg.type === 'scatter' ? 'scatter' : 'line');
    legend = data.series.map((s, i) => ({ name: s.name, color: PALETTE[i % PALETTE.length], index: i }));
  }
  const legendY = HT - 18;
  const shown = legend.slice(0, 12);
  const labels = legendLabels(shown.map((l) => l.name));
  const lg = shown.map((l, i) => el('g', {}, [
    tip(l.name),
    el('rect', { x: M.l + i * 110, y: legendY - 8, width: 10, height: 10, ...seriesAttrs(l.index, 'chart-mark') }),
    txt({ x: M.l + i * 110 + 14, y: legendY, 'dominant-baseline': 'middle', class: 'chart-label', fill: LABEL_FILL, 'font-size': 11 },
      labels[i]),
  ]));
  const spec = el('svg', { viewBox: '0 0 ' + W + ' ' + HT, width: W, height: HT, class: 'chart', role: 'img', 'aria-label': cfg.type + ' chart' },
    [...body, el('g', { class: 'chart-legend' }, lg)]);
  if (!specIsFinite(spec)) return { message: 'values too large to chart', notes };
  return { spec, legend, notes };
}

/** Build DOM from a spec via render.js svg() (attribute allowlist). */
export function specToNode(spec) {
  if (spec.text !== undefined) return svg(spec.tag, { ...spec.attrs, text: spec.text });
  return svg(spec.tag, spec.attrs, (spec.children || []).map(specToNode));
}

const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const SPEC_TAGS = new Set(['svg', 'g', 'rect', 'circle', 'line', 'polyline', 'path', 'text', 'title']);

/** Serialise a spec to standalone SVG text (escaped; only chart tags; never script/foreignObject). */
export function specToSvgString(spec) {
  const walk = (n) => {
    if (!SPEC_TAGS.has(n.tag)) throw new Error('chart: unexpected tag ' + n.tag);
    let a = n.tag === 'svg' ? ' xmlns="http://www.w3.org/2000/svg"' : '';
    for (const [k, v] of Object.entries(n.attrs || {})) {
      if (!/^[a-zA-Z][\w:-]*$/.test(k) || /^on/i.test(k) || /href|style/i.test(k)) throw new Error('chart: bad attribute ' + k);
      a += ' ' + k + '="' + esc(v) + '"';
    }
    const inner = n.text !== undefined ? esc(n.text) : (n.children || []).map(walk).join('');
    return '<' + n.tag + a + '>' + inner + '</' + n.tag + '>';
  };
  return '<?xml version="1.0" encoding="UTF-8"?>\n' + walk(spec);
}

/**
 * Render the chart panel (selectors + chart) into container.
 * opts.onCopyCsv: callback reusing the console's CSV path.
 */
export function renderChartPanel(container, columns, rows, opts = {}) {
  const sug = suggestChart(columns, rows);
  if (sug.message) { mount(container, h('p', { class: 'muted chart-message', text: sug.message })); return null; }
  const cfg = { ...sug, log: false };
  const kinds = columnKinds(columns, rows);
  const numeric = columns.filter((_, i) => kinds[i] === 'number');
  const opt = (v, label, sel) => h('option', { value: v, text: label, selected: sel || undefined });
  const typeSel = h('select', { 'aria-label': 'Chart type' }, CHART_TYPES.map((t) => opt(t, t, t === cfg.type)));
  const xSel = h('select', { 'aria-label': 'X / category column' }, [opt('', '(row number)', cfg.x === null), ...columns.map((c) => opt(c, c, c === cfg.x))]);
  const ySel = h('select', { 'aria-label': 'Y / value columns', multiple: true, size: Math.min(4, Math.max(2, numeric.length)) },
    numeric.map((c) => opt(c, c, cfg.y.includes(c))));
  const sSel = h('select', { 'aria-label': 'Series column' }, [opt('', '(none)', true), ...columns.filter((_, i) => kinds[i] !== 'number').map((c) => opt(c, c, false))]);
  const logBox = h('input', { type: 'checkbox', 'aria-label': 'Log scale' });
  const notes = h('div', { class: 'muted chart-notes', role: 'status' });
  const area = h('div', { class: 'chart-area' });
  let current = null;
  const svgBtn = h('button', { type: 'button', class: 'secondary', text: 'Download SVG', on: { click: () => {
    if (current) download('chart.svg', 'image/svg+xml', specToSvgString(current));
  } } });
  const csvBtn = h('button', { type: 'button', class: 'secondary', text: 'Copy data as CSV', hidden: !opts.onCopyCsv,
    on: { click: () => opts.onCopyCsv && opts.onCopyCsv() } });

  function draw() {
    cfg.type = typeSel.value;
    cfg.x = xSel.value || null;
    cfg.y = [...ySel.options].filter((o) => o.selected).map((o) => o.value);
    cfg.series = sSel.value || null;
    cfg.log = !!logBox.checked && cfg.type !== 'pie';
    const res = buildChart(columns, rows, cfg);
    mount(notes, (res.notes || []).map((n) => h('div', { text: n })));
    current = res.spec || null;
    svgBtn.disabled = !current;
    if (res.message) { mount(area, h('p', { class: 'muted chart-message', text: res.message })); return; }
    mount(area, specToNode(res.spec));
  }
  for (const s of [typeSel, xSel, ySel, sSel, logBox]) s.addEventListener('change', draw);
  const lab = (t, c) => h('label', { class: 'chart-field' }, [h('span', { class: 'muted', text: t }), c]);
  mount(container, [
    h('div', { class: 'toolbar chart-controls' }, [lab('Type', typeSel), lab('X', xSel), lab('Y', ySel), lab('Series', sSel), lab('Log', logBox), svgBtn, csvBtn]),
    notes, area,
  ]);
  draw();
  return { cfg, redraw: draw, getSvg: () => (current ? specToSvgString(current) : null) };
}
