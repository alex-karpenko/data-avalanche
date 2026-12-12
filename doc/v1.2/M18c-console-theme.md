---
updated: 2026-12-12
domain: Architecture
tags: [v1.2, implementation-plan, m18c, admin-console, theme, dark-mode, csp, ui]
---

# M18c — The Console's Theme Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the console offers Auto, Light and Dark in its user menu. The choice is kept in the
browser's local storage and set before any page draws, the server's sign-in and error pages
included (`doc/v1.2/README.md`, "For 1.2.0" item 3; Oleksii, 2026-12-12).

**Architecture:**
- **The mark.** Light or Dark chosen marks the page `<html data-theme="light|dark">`. Auto (nothing
  kept) leaves no mark, and the stylesheets' `prefers-color-scheme` query decides as today, with
  or without scripts (D-M18c.1).
- **`theme.js`.** A ten-line classic script, served by the node at `/ui/assets/theme.js` like
  `sign-in.js`. Every page loads it in its head, ahead of its stylesheet: the app's `index.html`
  and the server's pages. It reads the kept choice and sets the mark before the first paint. The
  CSP stays `script-src 'self'` (D-M18c.2).
- **The app.** `ui/src/lib/theme.ts` reads, keeps and follows the choice. The user menu gains a
  "Theme" radio group above "Console status" (D-M18c.4). The uPlot charts, drawn on a canvas CSS
  doesn't reach, draw again when the mark or the system changes (D-M18c.5). A choice made in
  another tab is followed.

**Tech Stack:** Svelte 5.60.2, Vite 8.4.2, Vitest 5.1.2, Playwright 1.66.0 (`ui/`, as today);
Rust 1.100.1, axum (`data-avalanche-api`). Nothing is added to either.

**Spec:**
- **No spec covers the console's theme.** `doc/specs/` says nothing of light, dark or a theme
  (checked 2026-12-12), so there's no spec patch.
- **Design:** `doc/research/Admin_Console.md` §10 ("Light and dark themes following the system
  setting"; "contrast in both themes"). Task 3 extends that line with the choice.
- **Scope:** `doc/v1.2/README.md`, "For 1.2.0" item 3.

## Global Constraints

- **The storage key:** `data-avalanche.theme`. Values: `light` and `dark`. Auto removes the key.
  Anything else, or storage the browser refuses, reads as Auto.
- **The mark:** the attribute `data-theme` on `<html>`, `light` or `dark`, set only for a choice.
  There's no attribute for Auto.
- **The control's copy:** a `<fieldset class="theme">` with `<legend>Theme</legend>` and three
  radio inputs, `name="theme"`, values `auto`, `light` and `dark`, labelled `Auto`, `Light` and
  `Dark`, in that order.
- **The script's address:** `/ui/assets/theme.js`, `text/javascript; charset=utf-8`,
  `Cache-Control: no-cache` (as `sign-in.js`). The app loads it as
  `<script vite-ignore src="/ui/assets/theme.js"></script>`. `vite-ignore` keeps Vite from
  warning that a classic script can't be bundled, and the attribute is dropped from the build.
- **The CSP is unchanged:** `script-src 'self'; style-src 'self'`, with nothing inline.
- **The dark colours are the ones in force today**, unchanged. Each stylesheet writes them twice
  (D-M18c.1), and the two copies stay the same.
- **Gates:** `npm test`, `npm run check` (svelte-check `--fail-on-warnings`) and `npm run build`
  in `ui/`. Also the workspace gates (fmt, clippy `-D warnings`, the hermetic `cargo test
  --workspace`) before every commit, and one commit per task.

## Review Focus

1. **Storage the browser refuses** (a privacy mode, site data blocked). `localStorage` throws.
   The page must still draw, in Auto, and a choice must still take effect until the page
   reloads. Task 2's `still marks the page when the browser refuses storage`, and `theme.js`'s
   own test, pin it.
2. **A value the browser kept that isn't a theme**, from a later version or typed by hand. It
   reads as Auto, in `theme.js` and in the app alike. Task 2's tests pin both.
3. **Two tabs open.** A choice made in one is followed by the other, and the other's menu shows
   it when it opens again. Task 2's `follows a theme another tab chose` and the Frame test's last
   part pin it.
4. **The charts drawn on a canvas** keep their old colours after a switch unless they draw
   again. Task 2's Chart test pins that a new mark repaints them, and that an unmounted chart
   stops following. The SVG charts (sparkline, histogram, timeline) follow by CSS.
5. **The two copies of the dark colours drift apart.** A colour changed in one copy only would
   make Dark and the system's dark differ. Task 2's
   `draws Dark and the system's dark in the same colours…` compares them in both stylesheets.

## Decisions and rulings

- **D-M18c.1 — An attribute for a choice; Auto is the media query, unchanged.**
  - `:root:not([data-theme='light'])` inside `@media (prefers-color-scheme: dark)` holds the dark
    colours: the system's dark, unless Light is chosen.
  - `:root[data-theme='dark']` holds them again, with `color-scheme: dark`, and
    `:root[data-theme='light']` sets `color-scheme: light`, so native controls and scrollbars
    follow the choice.
  - A page whose scripts don't run still follows the system. The server's basic sign-in works
    without scripts.
  - Considered: CSS `light-dark()` would hold each colour once. Rejected: the chart reads
    `--grey`, `--text-2`, `--accent` and `--border` with `getComputedStyle` to stroke its canvas,
    and an unregistered custom property returns `light-dark(…)` unresolved there.
- **D-M18c.2 — `theme.js` is the node's, not the app bundle's.**
  - The server's pages don't load the app's files.
  - The app's files are hashed and cached for a year (`/ui/app/`, `immutable`). An unhashed
    `theme.js` there wouldn't reach a browser after an upgrade.
  - So it sits beside `sign-in.js` in `crates/data-avalanche-api/assets/`, at `no-cache`, and is
    built into the binary.
  - It's a blocking classic script in the head, ahead of the stylesheet, so it runs before the
    first paint.
- **D-M18c.3 — Per browser, no API (Oleksii).**
  - The choice lives in the console origin's local storage, so every user of one browser
    profile shares it.
  - Auto keeps nothing, so clearing the site's data returns to Auto.
- **D-M18c.4 — The control is a radio group at the top of the user menu's popup**, above "Console
  status". It is read again each time the menu opens, since another tab may have chosen. Radios
  rather than buttons: a fieldset with a legend is labelled and keyboard-navigable as it is.
- **D-M18c.5 — One follower for every change of colours.**
  - `onThemeChange` calls back when the system switches (`matchMedia` change) and when the mark
    changes (a `MutationObserver` on `data-theme`).
  - It replaces the chart's own `matchMedia` listener, so a choice made in the menu or in
    another tab repaints too.
  - `followOtherTabs` (the `storage` event) is installed once, in `main.ts`.
- **D-M18c.6 — The server's pages gain `color-scheme: light dark`** in `console.css`'s `:root`.
  They had none, so their inputs stayed light on a dark page.

## File map

| File | Task | Change |
|---|---|---|
| `crates/data-avalanche-api/assets/theme.js` | 1 | new: the script |
| `crates/data-avalanche-api/assets/console.css` | 1 | `color-scheme`; the dark colours under the mark |
| `crates/data-avalanche-api/src/console.rs` | 1 | `asset` serves `theme.js`; the test |
| `crates/data-avalanche-api/src/pages.rs` | 1 | `page_with`'s head loads `theme.js` first |
| `ui/src/lib/theme.ts`, `ui/src/lib/theme.test.ts` | 2 | new: the choice, its tests |
| `ui/src/app.css` | 2 | the dark colours under the mark |
| `ui/index.html`, `ui/src/main.ts` | 2 | the script in the head; `followOtherTabs()` |
| `ui/src/Frame.svelte`, `ui/src/Frame.test.ts` | 2 | the menu's "Theme" |
| `ui/src/lib/Chart.svelte`, `ui/src/lib/Chart.test.ts` | 2 | `onThemeChange` |
| `ui/e2e/theme.spec.ts`, `crates/data-avalanche/tests/e2e/console_app.rs` | 3 | the flows in a browser |
| `docs/src/content/docs/deployment/console.md` | 3 | the theme in the user menu |
| `doc/research/Admin_Console.md`, `doc/v1.2/README.md` | 3 | §10's line; the release notes |

## Verification (where the code came from)

Every block below was replayed on `dda466a` in a scratch worktree on 2026-12-12:
- **`ui/`:** `npm test` 389 passed, against 380 before: 7 in `theme.test.ts`, 1 in the Frame and 1
  in the Chart. svelte-check: 0 errors, 0 warnings. `vite build` clean with `vite-ignore`;
  without it Vite warns `<script src="/ui/assets/theme.js"> in "/index.html" can't be bundled
  without type="module" attribute`.
- **RED:** the new Chart test fails on `dda466a`'s `Chart.svelte`, and passes with the change.
  The new theme tests fail there for want of `theme.ts`, and the Rust test on `theme.js`'s 404.
- **`data-avalanche-api`:** `console::` 23 passed, the new test included. fmt and clippy
  `-D warnings` are clean (the api crate, and the E2E crate with `e2e-hooks`).
- **In a browser** (`DATA_AVALANCHE_IT=1 DATA_AVALANCHE_BROWSER=1`, the app built into the
  binary): `basic_sign_in_and_the_live_overview_in_a_browser` ran `basic.spec.ts` 3/3 and
  `theme.spec.ts` 2/2. `no_authentication_and_the_console_off_in_a_browser` passed too.
- **Found in the replay:** Vitest hands a test an empty string for a `.css` import, even with
  `?raw`. So the test reads the stylesheets, and `theme.js`, from disk by their path from `ui/`.

## Tasks

### Task 1: The node serves `theme.js`, and its own pages load it (D-M18c.2, D-M18c.6)

**Files:**
- Create: `crates/data-avalanche-api/assets/theme.js`
- Modify: `crates/data-avalanche-api/assets/console.css`, `src/console.rs` (`asset`), `src/pages.rs` (`page_with`)
- Test: `crates/data-avalanche-api/src/console.rs` (its `tests` module)

**Interfaces:**
- Produces: `GET /ui/assets/theme.js`. It is the script Task 2's `index.html` loads and its test
  runs. Also `console.css`'s blocks under `:root[data-theme='dark']` and
  `:root:not([data-theme='light'])`, which Task 2's test compares.

- [ ] **Step 1: The failing test.** In `console.rs`'s tests, before `static APP`:

```rust
    /// Admin_Console §10: the theme chosen in the app is set before a page draws, by a script
    /// from the console's own origin that the server's pages load ahead of their stylesheet.
    #[tokio::test]
    async fn the_theme_script_is_served_and_every_server_page_loads_it_first() {
        let addr = node(&basic_api("s3cret"), &sessions(HOUR)).await;
        let (code, head, js) = request(addr, "GET", "/ui/assets/theme.js", &[], "").await;
        assert_eq!(code, 200);
        assert_eq!(
            header_of(&head, "content-type"),
            ["text/javascript; charset=utf-8"]
        );
        assert_eq!(header_of(&head, "cache-control"), ["no-cache"]);
        assert!(js.contains("data-avalanche.theme"), "{js}");
        let (code, _, page) = request(addr, "GET", "/ui/sign-in", &[], "").await;
        assert_eq!(code, 200);
        let script = page.find(r#"<script src="/ui/assets/theme.js"></script>"#);
        let style = page.find(r#"<link rel="stylesheet" href="/ui/assets/console.css">"#);
        assert!(
            matches!((script, style), (Some(j), Some(c)) if j < c && page[..j].contains("<head>")),
            "{page}"
        );
        let (_, _, css) = request(addr, "GET", "/ui/assets/console.css", &[], "").await;
        assert!(css.contains(":root[data-theme='dark']"), "the chosen dark");
    }
```

- [ ] **Step 2: Run it.**
`cargo test -p data-avalanche-api --lib console::tests::the_theme_script` fails with
`assertion left == right failed`: the script is a 404.

- [ ] **Step 3: The script.** `crates/data-avalanche-api/assets/theme.js`, exact:

```js
// The console's theme (Admin_Console §10), set before the page draws: every page loads this in
// its head. Light or Dark, chosen in the user menu, is kept in this browser's local storage under
// `data-avalanche.theme` and marks the page `data-theme`; Auto (nothing kept) leaves the page to
// follow the system. Storage the browser refuses reads as Auto.
(function () {
  try {
    var theme = localStorage.getItem('data-avalanche.theme');
    if (theme === 'light' || theme === 'dark') document.documentElement.setAttribute('data-theme', theme);
  } catch (e) {
    // Auto.
  }
})();
```

- [ ] **Step 4: Serve it and load it.**
  - **`console.rs`:** `asset` gains a `"theme.js"` arm beside `"sign-in.js"`
    (`include_str!("../assets/theme.js")`, `text/javascript; charset=utf-8`). Its doc comment
    becomes "The pages' stylesheet and scripts, built into the binary; `theme.js` is the app's
    too."
  - **`pages.rs`:** `page_with`'s head gets `<script src="/ui/assets/theme.js"></script>` between
    `<title>` and the stylesheet's `<link>`. The module comment says each page loads
    `/ui/assets/theme.js` (the theme chosen in the app, set before the page draws) and
    `/ui/assets/console.css`.
  - **`console.css`:**
    - `:root` gains `color-scheme: light dark;` (D-M18c.6).
    - The media block's selector `:root` becomes `:root:not([data-theme='light'])`.
    - After the media block, `:root[data-theme='light'] { color-scheme: light; }`, then
      `:root[data-theme='dark'] { color-scheme: dark; …the media block's nine colours, the
      same… }`.
    - The header comment names the theme chosen in the app's user menu, which `theme.js` marks
      `data-theme`.

- [ ] **Step 5: Run it.** The test passes. So do the rest of `console::`, among them
  `the_stylesheet_is_served_and_nothing_else`, whose `prefers-color-scheme: dark` check still
  holds. The workspace gates are green.

- [ ] **Step 6: Commit.**

```bash
git add crates/data-avalanche-api
git commit -m "feat(api): the console's theme script, loaded first by every server page (M18c)"
```

### Task 2: The app: the choice, the menu, the charts (D-M18c.1, .3, .4, .5)

**Files:**
- Create: `ui/src/lib/theme.ts`, `ui/src/lib/theme.test.ts`
- Modify: `ui/src/app.css`, `ui/index.html`, `ui/src/main.ts`, `ui/src/Frame.svelte`, `ui/src/lib/Chart.svelte`
- Test: `ui/src/Frame.test.ts`, `ui/src/lib/Chart.test.ts`

**Interfaces:**
- Consumes: Task 1's `/ui/assets/theme.js` and `console.css`.
- Produces, in `ui/src/lib/theme.ts`:
  - `export type Theme = 'auto' | 'light' | 'dark'`;
  - `export const THEMES: { id: Theme; label: string }[]`, Auto, Light and Dark in order;
  - `export const THEME_KEY = 'data-avalanche.theme'`;
  - `export function readTheme(): Theme`: the kept theme, or Auto when none is kept, the value
    isn't a theme, or `getItem` throws;
  - `export function applyTheme(theme: Theme): void`: sets `data-theme` on
    `document.documentElement`; Auto removes it;
  - `export function chooseTheme(theme: Theme): void`: keeps the theme (Auto: `removeItem`),
    with a throw ignored, then `applyTheme`;
  - `export function onThemeChange(f: () => void): () => void`: `matchMedia('(prefers-color-scheme:
    dark)')`'s `change` when `matchMedia` exists, plus a `MutationObserver` on
    `document.documentElement` with `attributeFilter: ['data-theme']`; returns the unsubscribe;
  - `export function followOtherTabs(): () => void`: on `window`'s `storage` event with
    `key === THEME_KEY` or `key === null`, `applyTheme(readTheme())`; returns the unsubscribe.
  - The menu's markup for Task 3's flows: `.who summary` opens it, and
    `fieldset.theme input[value="…"]` holds the choices.

- [ ] **Step 1: The failing tests.**
  - **`ui/src/lib/theme.test.ts`:**

```ts
import { afterEach, describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { THEME_KEY, applyTheme, chooseTheme, followOtherTabs, onThemeChange, readTheme } from './theme';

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
```

  - **`ui/src/Frame.test.ts`**, before `'says how old the page is once the updates stop'`:
    `it('offers Auto, Light and Dark in the user menu: the one kept is checked, a choice is kept
    and drawn', …)`. It asserts:
    - With `light` kept, opening the menu (`open = true` and a `toggle` event, as the status
      test does) shows the legend `Theme` and the choices `[['Auto', false], ['Light', true],
      ['Dark', false]]`. That's each radio's label text and `checked`.
    - Clicking `input[value="dark"]` keeps `dark` and marks the page `dark`. Clicking
      `input[value="auto"]` removes both.
    - Closed, then `dark` kept (as another tab would), then opened again: the checked states are
      `[false, false, true]`.
    - It ends with `localStorage.clear()` and the mark removed.
  - **`ui/src/lib/Chart.test.ts`**, after
    `'draws again, paths and all, when the system switches between light and dark'`:

```ts
  it('draws again, paths and all, when another theme is chosen, and stops following when it goes', async () => {
    await render({});
    made[0].redraws.length = 0;
    document.documentElement.setAttribute('data-theme', 'dark');
    await Promise.resolve();
    expect(made[0].redraws).toEqual([true]);
    unmount(mounted!);
    mounted = undefined;
    document.documentElement.removeAttribute('data-theme');
    await Promise.resolve();
    expect(made[0].redraws).toEqual([true]);
  });
```

- [ ] **Step 2: Run them.** `npx vitest run src/lib/theme.test.ts src/Frame.test.ts
  src/lib/Chart.test.ts` in `ui/` fails. `theme.test.ts` can't resolve `./theme`. The Frame test
  finds no `fieldset.theme`. The Chart test records no redraw (`[]`).

- [ ] **Step 3: The code.**
  - **`ui/src/lib/theme.ts`**, by the Interfaces above. Its header comment: Auto follows the
    system; Light or Dark is kept in this browser's local storage; `/ui/assets/theme.js` applies
    the kept one before the page draws, and this module reads, changes and follows it.
  - **`ui/src/app.css`:**
    - The media block's `:root` becomes `:root:not([data-theme='light'])`.
    - After it, `:root[data-theme='light'] { color-scheme: light; }` and
      `:root[data-theme='dark'] { color-scheme: dark; …the media block's twelve colours, the
      same… }`.
    - The header comment says the dark colours are written twice, the same, and that
      `theme.test.ts` keeps them alike.
  - **`ui/index.html`:** after the `color-scheme` meta, a comment
    `<!-- The theme kept in this browser, set before the page draws (Admin_Console §10). -->`,
    then `<script vite-ignore src="/ui/assets/theme.js"></script>`.
  - **`ui/src/main.ts`:** `import { followOtherTabs } from './lib/theme';`. After `mount`, the
    comment `// A theme chosen in another tab is followed here.` and `followOtherTabs();`.
  - **`ui/src/Frame.svelte`:**
    - `let theme = $state<Theme>(readTheme())`.
    - The `details`' `ontoggle`, when it opens, sets `theme = readTheme()` before `onStatus()`.
    - Inside `<div class="status">`, ahead of its `h3`, the `fieldset.theme` of the Global
      Constraints, from `THEMES`. Each radio has `checked={theme === t.id}`, and its `onchange`
      sets `theme` and calls `chooseTheme(t.id)`.
    - Styles: `.theme` is a flex row with a 12 px gap, no border but a bottom
      `1px solid var(--border)`, 8 px under it and 10 px below. Its `legend` floats left in bold.
      Its labels are inline-flex with a 4 px gap.
    - The header comment says the user menu holds the theme and the console's own status.
  - **`ui/src/lib/Chart.svelte`:** `onMount`'s own `matchMedia` listener becomes
    `const stopFollowing = onThemeChange(() => plot?.redraw(true));`, and the cleanup calls
    `stopFollowing()`. The comment says the system switching, or another theme chosen, changes
    the colours. The existing system test keeps passing unchanged: `onThemeChange` listens to
    `matchMedia` the same way.

- [ ] **Step 4: Run them.** In `ui/`, `npm test` passes 389, `npm run check` reports 0 errors
  and 0 warnings, and `npm run build` is clean, with no "can't be bundled" warning.
  `dist/index.html` has `<script  src="/ui/assets/theme.js"></script>` before the module script.
  The workspace gates are green.

- [ ] **Step 5: Commit.**

```bash
git add ui/src ui/index.html
git commit -m "feat(ui): Auto, Light or Dark in the user menu, kept in the browser; the charts follow (M18c)"
```

### Task 3: In a browser, and the docs

**Files:**
- Create: `ui/e2e/theme.spec.ts`
- Modify: `crates/data-avalanche/tests/e2e/console_app.rs`
- Modify: `docs/src/content/docs/deployment/console.md`, `doc/research/Admin_Console.md`, `doc/v1.2/README.md`

**Interfaces:**
- Consumes: Task 2's menu markup (`.who summary`, `fieldset.theme input[value=…]`), the mark,
  and `common.ts`'s `env`, `signIn` and `overview`.

- [ ] **Step 1: The flows.** `ui/e2e/theme.spec.ts`:

```ts
import { expect, test, type Page } from '@playwright/test';
import { env, overview, signIn } from './common';

const user = env('DA_USER');
const password = env('DA_PASSWORD');

/** The page's background as drawn: light `rgb(245, 245, 247)`, dark `rgb(29, 29, 31)`. */
const LIGHT = 'rgb(245, 245, 247)';
const DARK = 'rgb(29, 29, 31)';
const background = (page: Page) => page.evaluate(() => getComputedStyle(document.body).backgroundColor);

test('Auto follows the system, on the sign-in and in the app', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'dark' });
  await page.goto('/ui/');
  await expect(page).toHaveURL(/\/ui\/sign-in/);
  expect(await background(page)).toBe(DARK);
  await signIn(page, user, password);
  await overview(page, user, 'admin');
  expect(await background(page)).toBe(DARK);
  await page.emulateMedia({ colorScheme: 'light' });
  expect(await background(page)).toBe(LIGHT);
});

test('a theme chosen in the user menu is kept in the browser and set before the app runs', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await page.goto('/ui/');
  await signIn(page, user, password);
  await overview(page, user, 'admin');
  await page.click('.who summary');
  await expect(page.locator('fieldset.theme input[value="auto"]')).toBeChecked();
  await page.check('fieldset.theme input[value="dark"]');
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  expect(await background(page)).toBe(DARK);
  // Reloaded with the app's script refused (its stylesheet still loads): theme.js alone draws
  // the page dark.
  await page.route('**/ui/app/*.js', (r) => r.abort());
  await page.reload();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  expect(await background(page)).toBe(DARK);
  await page.unroute('**/ui/app/*.js');
  // Signed out, the sign-in keeps the choice.
  await page.reload();
  await overview(page, user, 'admin');
  await page.click('text=Sign out');
  await expect(page).toHaveURL(/\/ui\/sign-in\?signed_out$/);
  expect(await background(page)).toBe(DARK);
  // Light chosen wins over a dark system; Auto follows it again.
  await signIn(page, user, password);
  await overview(page, user, 'admin');
  await page.emulateMedia({ colorScheme: 'dark' });
  await page.click('.who summary');
  await page.check('fieldset.theme input[value="light"]');
  expect(await background(page)).toBe(LIGHT);
  await page.check('fieldset.theme input[value="auto"]');
  await expect(page.locator('html')).not.toHaveAttribute('data-theme');
  expect(await background(page)).toBe(DARK);
});
```

- [ ] **Step 2: Run them from the E2E suite.**
  - In `console_app.rs`, `basic_sign_in_and_the_live_overview_in_a_browser` runs
    `playwright("theme.spec.ts", p.port(), &env).await;` after `basic.spec.ts`, on the same node.
  - Its doc comment adds: "And the theme (M18c): Auto as the system says, a choice in the user
    menu kept in the browser and set before the page draws, the sign-in's too."
  - Run, with the app built into the binary (`npm run build` in `ui/` first):
    `DATA_AVALANCHE_IT=1 DATA_AVALANCHE_BROWSER=1 cargo test -p data-avalanche --features
    e2e-hooks --test e2e -- --test-threads=1 --exact
    console_app::basic_sign_in_and_the_live_overview_in_a_browser`.
  - Expected: `basic.spec.ts` 3 passed, then `theme.spec.ts` 2 passed.
  - It fails on Task 1's tree alone (no `fieldset.theme`), so it proves Task 2.

- [ ] **Step 3: The docs.**
  - **`docs/src/content/docs/deployment/console.md`**, "The console's status": before the
    table, the paragraph becomes "The user menu (a click on your name) holds the theme and shows
    the console's own state."
  - **The same page**, after the table, a paragraph: **Theme**: Auto follows the system's light or
    dark setting; Light or Dark holds whatever the system says. The choice is kept in this
    browser (its local storage, so per browser, not per user, and nothing is sent to the
    cluster), and the sign-in page follows it too. Clearing the site's data returns to Auto.
  - **`doc/research/Admin_Console.md` §10:** the bullet becomes "**Light and dark** themes: Auto
    follows the system setting; Light or Dark can be chosen in the user menu, kept in the
    browser's local storage (per browser, no API) and set before the page draws by
    `/ui/assets/theme.js`, the sign-in pages too (1.2.0, M18c)." Bump `updated:`.
  - **`doc/v1.2/README.md`**, "For the 1.2.0 release notes": **The console's theme** (M18c).
    Auto, Light or Dark in the user menu, kept in the browser; the charts and the sign-in pages
    follow it.
  - **The same file's index:** this plan's row reads Done, with the deviations in the plan.

- [ ] **Step 4: Verify.** `cargo xtask docs --check` passes. Record the counts in "Deviations".

- [ ] **Step 5: Commit.**

```bash
git add ui/e2e crates/data-avalanche/tests docs doc/research/Admin_Console.md doc/v1.2
git commit -m "test(ui): the console's theme in a browser; the docs (M18c)"
```

## After the last task

The whole-branch review, then the PR. CI's browser job runs every flow, `budget.spec.ts`'s
first-page budget included: `theme.js` is one more request in the head: the asset handler sends no `ETag` or
`Last-Modified`, so the ~600-byte script is fetched whole on each page load.
After the merge, `doc/v1.2/README.md`'s index row reads "Merged". No tracker gap is opened or
closed: this is a feature asked for, not a gap.

## Deviations during execution

- **Approved** with no changes (Oleksii, 2026-12-12).
- **Task 1** (`791bc56`): the implementer's first run was a compile error, not the 404 RED; the RED
  was measured in the plan's replay.
- **Task 2** (`5f9500e`): as planned; Vitest 389 passed, `svelte-check` clean, the build clean.
- **Task 3**: the browser E2E (`console_app::basic_sign_in_and_the_live_overview_in_a_browser`)
  ran `basic.spec.ts` 3 passed, then `theme.spec.ts` 2 passed, test result ok;
  `cargo xtask docs --check` passes.
- **Whole-branch review** (Opus): ready to merge, 0 Critical / 0 Important / 5 Minor. Oleksii chose
  1, 3 and 4, fixed: the menu reads the page's mark and follows it (so it shows what the page is
  drawn in when storage is refused or another tab chose); the plan's `304` sentence; the choice is
  kept per browser and per address. Skipped: 2 (marginal; no flash seen in Oleksii's manual test on
  k3s) and 5 (`import.meta.url` isn't a file URL under Vitest's jsdom, measured in the plan's
  replay). Oleksii tested the milestone by hand on the manual k3s setup (image at `ef5ffc3`): good.
