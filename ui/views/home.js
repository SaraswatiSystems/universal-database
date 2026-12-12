// Persona home and workspace pages: cards linking to tools, greyed when a feature is off.
import { h, mount } from '../render.js';
import { WORKSPACES, getPersona, personaTools, workspaceItems, featureState } from '../personas.js';

/** One card. go(route) navigates to a built page; planned items are inert. */
function card(info, item, go) {
  const fs = featureState(info, item.feature);
  const off = fs.state === 'off';
  const planned = item.kind !== 'page';
  const cls = 'card' + (off ? ' card-off' : '') + (planned ? ' card-planned' : '');
  const notes = [];
  if (planned) notes.push(h('span', { class: 'badge cat', text: 'coming in phase ' + item.phase }));
  if (off) notes.push(h('p', { class: 'hint', text: fs.hint }));
  if (fs.state === 'unknown') notes.push(h('p', { class: 'muted', text: 'Feature status not reported by the server.' }));
  const title = planned || off
    ? h('strong', { text: item.label })
    : h('button', { type: 'button', class: 'link', text: item.label, on: { click: () => go(item.route) } });
  return h('div', { class: cls, 'aria-disabled': off ? 'true' : null }, [
    title, h('p', { class: 'muted', text: item.desc }), ...notes,
  ]);
}

/** Persona home: that persona's tools as cards. */
export function renderHome(root, info, personaId, go) {
  const p = getPersona(personaId);
  const tools = personaTools(info, p.id);
  mount(root, [h('section', { class: 'content home' }, [
    h('h2', { text: p.label + ' home' }),
    h('p', { class: 'muted', text: 'The persona only changes this page and the nav order; it never changes what you are allowed to do.' }),
    tools.length
      ? h('div', { class: 'cards' }, tools.map((it) => card(info, it, go)))
      : h('p', { class: 'muted', text: 'No tools for this persona yet.' }),
  ])]);
}

/** Workspace page: all its items; a workspace with nothing built shows a phase placeholder. */
export function renderWorkspace(root, info, wsId, go) {
  const ws = WORKSPACES.find((w) => w.id === wsId);
  if (!ws) { mount(root, [h('section', { class: 'content' }, [h('p', { text: 'Unknown workspace.' })])]); return; }
  const items = workspaceItems(info, ws.id);
  const built = items.some((it) => it.kind === 'page');
  mount(root, [h('section', { class: 'content home' }, [
    h('h2', { text: ws.label }),
    built ? null : h('p', { class: 'placeholder', text: 'Coming in phase ' + ws.phase + '. Nothing is built in this workspace yet.' }),
    h('div', { class: 'cards' }, items.map((it) => card(info, it, go))),
  ])]);
}
