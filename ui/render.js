// All DOM writes go through this module: createElement + textContent only.

// Refuse any *HTML property, srcdoc, and on* attributes (use attrs.on instead).
const isForbidden = (k) => /html$/i.test(k) || k.toLowerCase() === 'srcdoc' || (/^on/i.test(k) && k !== 'on');

// URL-bearing attributes: only http(s), blob:, relative or fragment URLs.
const URL_ATTRS = new Set(['href', 'src', 'action', 'formaction', 'xlink:href']);
const SAFE_URL = /^(https?:|blob:|[./?#]|[^:]*$)/i;

/** True if a URL is safe for href/src (refuses javascript:, data:, vbscript:, ...). */
export function safeUrl(v) {
  const s = String(v).replace(/[\u0000-\u0020]/g, '');
  return SAFE_URL.test(s);
}

/** Create an element. attrs: {class, text, on:{event:fn}, ...attributes}; children: nodes/strings. */
export function h(tag, attrs = {}, children = []) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (isForbidden(k)) {
      throw new Error('render: forbidden attribute ' + k);
    }
    if (URL_ATTRS.has(k.toLowerCase()) && !safeUrl(v)) {
      throw new Error('render: unsafe URL for ' + k);
    }
    if (k === 'class') el.className = v;
    else if (k === 'text') el.textContent = String(v);
    else if (k === 'on') for (const [ev, fn] of Object.entries(v)) el.addEventListener(ev, fn);
    else if (k === 'value' || k === 'checked' || k === 'disabled' || k === 'hidden') el[k] = v;
    else el.setAttribute(k, v === true ? '' : String(v));
  }
  append(el, children);
  return el;
}

/** Append children (nodes or strings rendered as text). */
export function append(el, children) {
  for (const c of [].concat(children)) {
    if (c === null || c === undefined || c === false) continue;
    el.appendChild(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}

/** Remove all children. */
export function clear(el) {
  while (el.firstChild) el.removeChild(el.firstChild);
  return el;
}

/** Replace all children of el. */
export function mount(el, children) {
  clear(el);
  return append(el, children);
}

/** Set text content. */
export function setText(el, text) {
  el.textContent = text === null || text === undefined ? '' : String(text);
}

/** Format any cell value as display text (never HTML). */
export function cellText(v) {
  if (v === null || v === undefined) return 'NULL';
  if (typeof v === 'object') {
    try { return JSON.stringify(v); } catch (_) { return String(v); }
  }
  return String(v);
}

/** Typed error panel. */
export function errorPanel(err) {
  const type = err && err.type ? err.type : 'error';
  const status = err && err.status ? ' (HTTP ' + err.status + ')' : '';
  return h('div', { class: 'error-panel', role: 'alert' }, [
    h('strong', { text: type + status + ': ' }),
    err && err.message ? err.message : String(err),
  ]);
}

// SVG: presentation attributes only. No href/xlink:href/on*/style, so data can never become a URL or script.
const SVG_NS = 'http://www.w3.org/2000/svg';
const SVG_ATTRS = new Set(['viewBox', 'width', 'height', 'x', 'y', 'x1', 'y1', 'x2', 'y2', 'cx', 'cy', 'r',
  'd', 'points', 'class', 'fill', 'stroke', 'stroke-width', 'text-anchor', 'dominant-baseline',
  'font-size', 'role', 'aria-label', 'preserveAspectRatio']);

/** Create an SVG element. attrs from SVG_ATTRS only; {text} sets textContent; children nodes/strings. */
export function svg(tag, attrs = {}, children = []) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null) continue;
    if (k === 'text') { el.textContent = String(v); continue; }
    if (!SVG_ATTRS.has(k)) throw new Error('render: forbidden SVG attribute ' + k);
    el.setAttribute(k, String(v));
  }
  for (const c of [].concat(children)) {
    if (c === null || c === undefined || c === false) continue;
    el.appendChild(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}

/** Copy text to the clipboard. Resolves true on success, false if unavailable or refused. */
export async function copyText(text) {
  try {
    const cb = typeof navigator !== 'undefined' && navigator.clipboard;
    if (!cb || typeof cb.writeText !== 'function') return false;
    await cb.writeText(String(text));
    return true;
  } catch (_) {
    return false;
  }
}
