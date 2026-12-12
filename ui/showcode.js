// Reusable "Show code" button + panel (TODO UI2-0g). Calls POST /ui-api/showcode
// with an action dict; the server returns placeholders ($TOKEN / TOKEN), never
// the real token. As a second guard, any occurrence of the session token in a
// snippet is replaced with TOKEN before display.
import { h, mount, copyText } from './render.js';
import { showCodeFor } from './api.js';
import { getToken } from './state.js';

/** Tabs in display order: [label, response key]. */
export const CODE_TABS = [['SQL', 'sql'], ['Python', 'python'], ['curl', 'curl'], ['fetch', 'fetch']];

/** Tabs present in a /ui-api/showcode response (sql is optional). */
export function codeTabs(res) {
  if (!res || typeof res !== 'object') return [];
  return CODE_TABS.filter(([, k]) => typeof res[k] === 'string');
}

/** Replace a secret (if non-empty) in text with the TOKEN placeholder. */
export function redactSecret(text, secret) {
  const s = String(text ?? '');
  if (!secret || typeof secret !== 'string' || secret.length < 8) return s;
  return s.split(secret).join('TOKEN');
}

/** Message for a failed show-code request (404 = backend not wired). */
export function showCodeError(err) {
  if (err && err.status === 404) return 'Show code is not available on this server.';
  if (err && (err.type === 'network' || err.type === 'timeout')) return 'Show code is unavailable (offline or timed out).';
  return 'Could not generate code: ' + (err && err.message ? err.message : String(err));
}

/**
 * Build a "Show code" button and its panel.
 * getAction: () => action dict (may throw {message} for invalid input).
 * Returns {button, panel}; the caller places both.
 */
export function showCode(getAction) {
  const panel = h('div', { class: 'showcode', hidden: true, role: 'region', 'aria-label': 'Show code' });
  const button = h('button', { type: 'button', class: 'secondary', text: 'Show code', 'aria-expanded': 'false' });
  let seq = 0;

  function close() {
    panel.hidden = true;
    button.setAttribute('aria-expanded', 'false');
    mount(panel, []);
  }

  function renderTabs(res) {
    const tabs = codeTabs(res);
    if (!tabs.length) { mount(panel, h('p', { class: 'muted', text: 'No code returned.' })); return; }
    const token = getToken();
    const pre = h('pre', { class: 'showcode-code' });
    const status = h('span', { class: 'muted', 'aria-live': 'polite' });
    let current = tabs[0][1];
    const btns = tabs.map(([label, key]) => h('button', {
      type: 'button', class: 'tab', role: 'tab', text: label,
      on: { click: () => select(key) },
    }));
    function select(key) {
      current = key;
      tabs.forEach(([, k], i) => {
        btns[i].classList.toggle('active', k === key);
        btns[i].setAttribute('aria-selected', k === key ? 'true' : 'false');
      });
      pre.textContent = redactSecret(res[key], token);
      status.textContent = '';
    }
    const copy = h('button', { type: 'button', class: 'secondary', text: 'Copy', on: { click: async () => {
      const ok = await copyText(pre.textContent);
      status.textContent = ok ? 'Copied.' : 'Copy failed: select the text and copy manually.';
    } } });
    const closeBtn = h('button', { type: 'button', class: 'secondary', text: 'Close', on: { click: close } });
    mount(panel, [
      h('div', { class: 'toolbar', role: 'tablist' }, [...btns, copy, closeBtn, status]),
      pre,
      h('p', { class: 'muted', text: 'The token is a placeholder: set TOKEN yourself, never commit it.' }),
    ]);
    select(current);
  }

  button.addEventListener('click', async () => {
    if (!panel.hidden) { close(); return; }
    panel.hidden = false;
    button.setAttribute('aria-expanded', 'true');
    let action;
    try { action = getAction(); } catch (e) {
      mount(panel, h('p', { class: 'muted', role: 'alert', text: e && e.message ? e.message : 'Nothing to show.' }));
      return;
    }
    const mine = ++seq;
    mount(panel, h('p', { class: 'muted', text: 'Generating…' }));
    try {
      const res = await showCodeFor(action);
      if (mine !== seq || panel.hidden) return;
      renderTabs(res);
    } catch (err) {
      if (mine !== seq || panel.hidden) return;
      mount(panel, h('p', { class: 'muted', role: 'alert', text: showCodeError(err) }));
    }
  });
  return { button, panel };
}
