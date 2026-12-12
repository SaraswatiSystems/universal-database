// EXPLAIN plan view: nested h() tree of optimizer nodes; raw text fallback.
import { h } from '../render.js';
import { parsePlan } from '../sqlassist.js';

function nodeEl(n) {
  const head = [h('strong', { class: 'plan-op', text: n.op })];
  if (n.table) head.push(' on ', h('code', { text: n.table }));
  if (n.index) head.push(' ', h('span', { class: 'badge plan-index', text: 'index: ' + n.index }));
  else if (/INDEX/.test(n.op)) head.push(' ', h('span', { class: 'badge plan-index', text: 'index scan' }));
  if (n.cost !== null) head.push(' ', h('span', { class: 'badge cat', text: 'cost ' + n.cost.toFixed(2) }));
  if (n.rows !== null) head.push(' ', h('span', { class: 'badge cat', text: 'rows ≈ ' + n.rows }));
  const props = n.props.length
    ? h('dl', { class: 'plan-props' }, n.props.flatMap(([k, v]) => [h('dt', { text: k }), h('dd', { text: v })]))
    : null;
  const kids = n.children.length ? h('ul', { class: 'plan-tree' }, n.children.map(nodeEl)) : null;
  return h('li', {}, [h('div', { class: 'plan-node' }, head), props, kids]);
}

/** Render EXPLAIN lines as a tree (or <pre> if the format is not recognised). */
export function renderPlan(lines) {
  const raw = h('pre', { class: 'plan-raw', text: lines.join('\n') });
  const root = parsePlan(lines);
  if (!root) {
    return h('div', { class: 'plan' }, [
      h('p', { class: 'muted', text: 'Plan (raw; enable the optimizer for a structured plan):' }), raw]);
  }
  return h('div', { class: 'plan' }, [
    h('h3', { text: 'Query plan' }),
    h('ul', { class: 'plan-tree plan-root' }, [nodeEl(root)]),
    h('details', {}, [h('summary', { text: 'Raw EXPLAIN text' }), raw]),
  ]);
}
