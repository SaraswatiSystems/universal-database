// Stats dashboard (UI-3): /ui-api/stats cards, manual + optional 10s auto refresh.
import { h, mount, errorPanel, cellText } from '../render.js';
import { getStats } from '../api.js';

let timer = null;
let autoOn = false;

function fmtUptime(s) {
  if (typeof s !== 'number') return cellText(s);
  const d = Math.floor(s / 86400); const hr = Math.floor((s % 86400) / 3600);
  const m = Math.floor((s % 3600) / 60); const sec = Math.floor(s % 60);
  return (d ? d + 'd ' : '') + (d || hr ? hr + 'h ' : '') + m + 'm ' + sec + 's';
}

function kvTable(obj) {
  if (obj === null || obj === undefined) return h('div', { class: 'muted', text: 'not enabled' });
  if (typeof obj !== 'object') return h('div', { text: cellText(obj) });
  const keys = Object.keys(obj);
  if (!keys.length) return h('div', { class: 'muted', text: '(empty)' });
  return h('table', { class: 'meta-table' }, [h('tbody', {}, keys.map((k) => h('tr', {}, [
    h('th', { text: k }),
    h('td', {}, [obj[k] && typeof obj[k] === 'object' ? kvTable(obj[k]) : cellText(obj[k])])])))]);
}

const card = (title, body) => h('section', { class: 'card' }, [h('h3', { text: title }), body]);

async function load(out, stamp) {
  try {
    const s = await getStats();
    const cards = [
      card('Status', kvTable({ uptime: fmtUptime(s.uptime_s), tables: s.table_count, admin: !!s.is_admin, poisoned: !!s.poisoned })),
    ];
    if (s.is_admin) {
      for (const [k, t] of [['engine', 'Engine'], ['cache', 'Cache'], ['compaction', 'Compaction'], ['mvcc', 'MVCC']]) cards.push(card(t, kvTable(s[k])));
    }
    mount(out, [
      s.poisoned ? h('div', { class: 'error-panel', role: 'alert', text: 'Engine POISONED: a durability failure occurred. The database is read-only until it is closed and reopened.' }) : null,
      s.is_admin ? null : h('p', { class: 'muted', text: 'Detailed engine statistics are admin-only.' }),
      h('div', { class: 'cards' }, cards)]);
    stamp.textContent = 'Updated ' + new Date().toLocaleTimeString();
  } catch (err) {
    mount(out, errorPanel(err));
  }
}

function stop() { if (timer) { clearInterval(timer); timer = null; } }

/** Render the dashboard into root. */
export function renderDashboard(root) {
  stop();
  const out = h('div');
  const stamp = h('span', { class: 'muted' });
  const auto = h('input', { type: 'checkbox', checked: autoOn });
  const box = h('div', { class: 'content' }, [h('h2', { text: 'Dashboard' }),
    h('div', { class: 'toolbar' }, [h('button', { text: 'Refresh', on: { click: () => load(out, stamp) } }),
      h('label', {}, [auto, ' Auto-refresh (10s)']), stamp]), out]);
  mount(root, box);
  const tick = () => {
    if (!box.isConnected) { stop(); return; }
    if (!document.hidden) load(out, stamp);
  };
  const arm = () => { stop(); autoOn = auto.checked; if (autoOn) timer = setInterval(tick, 10000); };
  auto.addEventListener('change', arm);
  arm();
  load(out, stamp);
}
