// Theme: light / dark / system, persisted in localStorage (best effort).
const THEME_KEY = 'dbui.theme';
export const THEMES = ['system', 'light', 'dark'];

export function loadTheme() {
  try {
    const v = localStorage.getItem(THEME_KEY);
    return THEMES.includes(v) ? v : 'system';
  } catch (_) { return 'system'; }
}

/** Apply a theme via the data-theme attribute on <html> (CSS custom properties do the rest). */
export function applyTheme(theme) {
  const t = THEMES.includes(theme) ? theme : 'system';
  if (t === 'system') document.documentElement.removeAttribute('data-theme');
  else document.documentElement.setAttribute('data-theme', t);
  try { localStorage.setItem(THEME_KEY, t); } catch (_) { /* storage blocked */ }
  return t;
}

/** Cycle system -> light -> dark -> system; returns the new theme. */
export function cycleTheme() {
  const cur = loadTheme();
  return applyTheme(THEMES[(THEMES.indexOf(cur) + 1) % THEMES.length]);
}
