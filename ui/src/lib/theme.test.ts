import { afterEach, describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { THEME_KEY, applyTheme, chooseTheme, followOtherTabs, markedTheme, onThemeChange, readTheme } from './theme';

/** A file of the repository, by its path from `ui/` (where the tests run). Read from disk: Vitest
 * hands a test an empty stylesheet. */
const source = (path: string) => readFileSync(resolve(process.cwd(), path), 'utf8');

/** `theme.js` as the server sends it, run as a page's head runs it. */
const SCRIPT = source('../crates/data-avalanche-api/assets/theme.js');
const runScript = () => new Function(SCRIPT)();

/** A stylesheet's dark colours: the declarations of the block under `selector`. */
function darkBlock(css: string, selector: string): string[] {
  const at = css.indexOf(`${selector} {`);
  expect(at, selector).toBeGreaterThanOrEqual(0);
  const body = css.slice(css.indexOf('{', at) + 1, css.indexOf('}', at));
  return body
    .split(';')
    .map((d) => d.trim())
    .filter((d) => d.startsWith('--'))
    .sort();
}

const mark = () => document.documentElement.getAttribute('data-theme');

describe('the theme', () => {
  afterEach(() => {
    localStorage.clear();
    document.documentElement.removeAttribute('data-theme');
    vi.restoreAllMocks();
  });

  it('is Auto until one is chosen, and when what is kept is not a theme', () => {
    expect(readTheme()).toBe('auto');
    localStorage.setItem(THEME_KEY, 'purple');
    expect(readTheme()).toBe('auto');
    localStorage.setItem(THEME_KEY, 'dark');
    expect(readTheme()).toBe('dark');
  });

  it('keeps Light and Dark and marks the page; Auto keeps nothing and removes the mark', () => {
    chooseTheme('dark');
    expect(localStorage.getItem(THEME_KEY)).toBe('dark');
    expect(mark()).toBe('dark');
    chooseTheme('light');
    expect(localStorage.getItem(THEME_KEY)).toBe('light');
    expect(mark()).toBe('light');
    chooseTheme('auto');
    expect(localStorage.getItem(THEME_KEY)).toBeNull();
    expect(mark()).toBeNull();
  });

  it('still marks the page when the browser refuses storage', () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new DOMException('refused', 'SecurityError');
    });
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new DOMException('refused', 'SecurityError');
    });
    chooseTheme('dark');
    expect(mark()).toBe('dark');
    expect(readTheme()).toBe('auto');
  });

  it("theme.js marks the page with the kept theme, and nothing for Auto, junk or refused storage", () => {
    localStorage.setItem(THEME_KEY, 'dark');
    runScript();
    expect(mark()).toBe('dark');
    document.documentElement.removeAttribute('data-theme');
    localStorage.setItem(THEME_KEY, 'purple');
    runScript();
    expect(mark()).toBeNull();
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new DOMException('refused', 'SecurityError');
    });
    expect(runScript).not.toThrow();
    expect(mark()).toBeNull();
  });

  it('tells its followers when the page is marked again, and stops when they go', async () => {
    const f = vi.fn();
    const stop = onThemeChange(f);
    applyTheme('dark');
    await Promise.resolve();
    expect(f).toHaveBeenCalledTimes(1);
    stop();
    applyTheme('light');
    await Promise.resolve();
    expect(f).toHaveBeenCalledTimes(1);
  });

  it('reads the theme the page is marked with: Auto without a mark or with one that is not a theme', () => {
    expect(markedTheme()).toBe('auto');
    document.documentElement.setAttribute('data-theme', 'dark');
    expect(markedTheme()).toBe('dark');
    document.documentElement.setAttribute('data-theme', 'purple');
    expect(markedTheme()).toBe('auto');
    document.documentElement.removeAttribute('data-theme');
  });

  it("follows a theme another tab chose", () => {
    const stop = followOtherTabs();
    localStorage.setItem(THEME_KEY, 'dark');
    window.dispatchEvent(new StorageEvent('storage', { key: THEME_KEY, newValue: 'dark' }));
    expect(mark()).toBe('dark');
    localStorage.removeItem(THEME_KEY);
    window.dispatchEvent(new StorageEvent('storage', { key: THEME_KEY, newValue: null }));
    expect(mark()).toBeNull();
    stop();
  });

  it("draws Dark and the system's dark in the same colours, in the app and in the server's pages", () => {
    for (const [file, css] of [
      ['app.css', source('src/app.css')],
      ['console.css', source('../crates/data-avalanche-api/assets/console.css')],
    ]) {
      const chosen = darkBlock(css, ":root[data-theme='dark']");
      expect(chosen.length, file).toBeGreaterThan(5);
      expect(darkBlock(css, ":root:not([data-theme='light'])"), file).toEqual(chosen);
    }
  });
});
