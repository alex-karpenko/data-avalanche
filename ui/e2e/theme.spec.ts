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
