// The console's theme (Admin_Console §10). Auto follows the system; Light or Dark is kept in this
// browser's local storage. `/ui/assets/theme.js` applies the kept one before the page draws, and
// this module reads, changes and follows it.

export type Theme = 'auto' | 'light' | 'dark';

export const THEMES: { id: Theme; label: string }[] = [
  { id: 'auto', label: 'Auto' },
  { id: 'light', label: 'Light' },
  { id: 'dark', label: 'Dark' },
];

export const THEME_KEY = 'data-avalanche.theme';

/** The kept theme: Auto when none is kept, what is kept isn't a theme, or the browser refuses. */
export function readTheme(): Theme {
  try {
    const kept = localStorage.getItem(THEME_KEY);
    return kept === 'light' || kept === 'dark' ? kept : 'auto';
  } catch {
    return 'auto';
  }
}

/** The theme the page is marked with, Auto when it has no mark. This is what the page shows: the
 * kept choice, or one made while storage is refused, or one another tab made. */
export function markedTheme(): Theme {
  const mark = document.documentElement.getAttribute('data-theme');
  return mark === 'light' || mark === 'dark' ? mark : 'auto';
}

/** Marks the page with the theme; Auto removes the mark, and the system decides. */
export function applyTheme(theme: Theme): void {
  const root = document.documentElement;
  if (theme === 'auto') root.removeAttribute('data-theme');
  else root.setAttribute('data-theme', theme);
}

/** Keeps the theme in this browser (Auto keeps nothing) and draws it. A refused store is ignored. */
export function chooseTheme(theme: Theme): void {
  try {
    if (theme === 'auto') localStorage.removeItem(THEME_KEY);
    else localStorage.setItem(THEME_KEY, theme);
  } catch {
    // The choice still applies to this page.
  }
  applyTheme(theme);
}

/** Calls `f` when the colours change: the system switches, or the page is marked another theme.
 * Returns the unsubscribe. */
export function onThemeChange(f: () => void): () => void {
  const scheme = typeof matchMedia === 'function' ? matchMedia('(prefers-color-scheme: dark)') : null;
  scheme?.addEventListener('change', f);
  const marks = new MutationObserver(f);
  marks.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
  return () => {
    scheme?.removeEventListener('change', f);
    marks.disconnect();
  };
}

/** Follows a theme chosen in another tab. Returns the unsubscribe. */
export function followOtherTabs(): () => void {
  const on = (e: StorageEvent) => {
    if (e.key === THEME_KEY || e.key === null) applyTheme(readTheme());
  };
  window.addEventListener('storage', on);
  return () => window.removeEventListener('storage', on);
}
