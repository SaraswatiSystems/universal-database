// Global keyboard shortcuts and the '?' help dialog.
import { h, mount } from './render.js';
import { togglePalette, isPaletteOpen } from './palette.js';

// The active view registers its actions here: {run, runSelection, explain}.
let actions = {};
export function setViewActions(a) { actions = a || {}; }

export const SHORTCUTS = [
  ['Ctrl/Cmd + K', 'Open the command palette (in a text field on macOS: Cmd + K)'],
  ['Ctrl/Cmd + Enter', 'Run the whole editor (console)'],
  ['Ctrl/Cmd + Shift + Enter', 'Run the selection (console)'],
  ['Ctrl/Cmd + E', 'EXPLAIN the selection or editor (console)'],
  ['/', 'Focus the table search (browser)'],
  ['?', 'Show this help'],
  ['Esc', 'Close dialogs'],
  ['Ctrl/Cmd + C (grid cell selected)', 'Copy the selected cell'],
];

const IS_MAC = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/i.test(navigator.platform || navigator.userAgent || '');

/**
 * Palette shortcut. Outside text fields Ctrl+K and Cmd+K both open it. In a text field
 * (SQL editor, search boxes) only the platform command key does: on macOS Ctrl+K is the
 * native kill-to-end-of-line, so it is left to the editor. Never during IME composition,
 * and not over another modal dialog (help).
 */
function isPaletteKey(ev) {
  if (ev.key !== 'k' && ev.key !== 'K') return false;
  if (ev.shiftKey || ev.altKey || ev.isComposing) return false;
  if (!(ev.ctrlKey || ev.metaKey)) return false;
  if (isPaletteOpen()) return true; // toggles closed from the palette input
  if (document.querySelector('dialog[open]')) return false;
  if (isTyping(ev.target)) return IS_MAC ? (ev.metaKey && !ev.ctrlKey) : (ev.ctrlKey && !ev.metaKey);
  return true;
}

function isTyping(t) {
  if (!t || !t.tagName) return false;
  const tag = t.tagName.toLowerCase();
  return tag === 'input' || tag === 'textarea' || tag === 'select' || t.isContentEditable;
}

let helpDialog = null;
export function showHelp() {
  if (!helpDialog) {
    helpDialog = h('dialog', { class: 'dialog', 'aria-label': 'Keyboard shortcuts' });
    document.body.appendChild(helpDialog);
  }
  mount(helpDialog, [
    h('h2', { text: 'Keyboard shortcuts' }),
    h('table', { class: 'meta-table' }, [h('tbody', {}, SHORTCUTS.map(([k, d]) => h('tr', {}, [
      h('td', {}, [h('kbd', { text: k })]), h('td', { text: d }),
    ])))]),
    h('form', { method: 'dialog' }, [h('button', { type: 'submit', text: 'Close' })]),
  ]);
  if (!helpDialog.open) helpDialog.showModal();
}

/** Install the document-level key handler (once). */
export function installShortcuts() {
  document.addEventListener('keydown', (ev) => {
    const mod = ev.ctrlKey || ev.metaKey;
    if (isPaletteKey(ev)) { ev.preventDefault(); togglePalette(); return; }
    if (isPaletteOpen()) return; // palette owns the keyboard while open
    if (mod && ev.key === 'Enter') {
      const fn = ev.shiftKey ? actions.runSelection : actions.run;
      if (fn) { ev.preventDefault(); fn(); }
      return;
    }
    if (mod && !ev.shiftKey && !ev.altKey && (ev.key === 'e' || ev.key === 'E')) {
      if (actions.explain) { ev.preventDefault(); actions.explain(); }
      return;
    }
    if (mod || ev.altKey || isTyping(ev.target)) return;
    if (ev.key === '?') { ev.preventDefault(); showHelp(); return; }
    if (ev.key === '/') {
      const s = document.getElementById('table-search');
      if (s) { ev.preventDefault(); s.focus(); s.select(); }
    }
  });
}
