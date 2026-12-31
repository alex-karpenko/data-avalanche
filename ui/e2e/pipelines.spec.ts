import { expect, test, type Page } from '@playwright/test';
import { env, signIn } from './common';

const user = env('DA_USER');
const password = env('DA_PASSWORD');
const pipeline = env('DA_PIPELINE');
// The source's name in the console: the suite runs on PostgreSQL or on MySQL.
const source = env('DA_SOURCE');

/** Signs in on the way to `path`, and waits for the page to be live. */
async function signedIn(page: Page, path: string): Promise<void> {
  await page.goto(path);
  await signIn(page, user, password);
  await expect(page.locator('.conn')).toHaveText('live', { timeout: 15_000 });
}

/** The page doesn't scroll sideways. */
const fits = (page: Page) =>
  expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)).toBeLessThanOrEqual(0);

const dialog = (page: Page) => page.locator('[role="dialog"]');

test('the list keeps its filters in the address, opens a row from the keyboard, and Back keeps them', async ({
  page,
}) => {
  await signedIn(page, '/ui/pipelines');
  await expect(page.locator('h2')).toHaveText('Pipelines');
  const row = page.locator('tbody tr', { has: page.locator(`a.open[href="/ui/pipelines/${pipeline}"]`) });
  // Its source and sink, named without their addresses.
  await expect(row.locator('.end').nth(0)).toHaveText(new RegExp(`^${source} \\S+$`));
  await expect(row.locator('.end').nth(1)).toHaveText(/^Delta /);
  await page.selectOption('select[name="sink"]', 'delta');
  await expect(page).toHaveURL(/\/ui\/pipelines\?sink=delta$/);
  await expect(row).toBeVisible();
  await page.selectOption('select[name="sink"]', '');
  await expect(row.locator('.chip')).toHaveText('running', { timeout: 15_000 });
  await fits(page);
  await page.click('.chips >> text=Paused');
  await expect(page).toHaveURL(/\/ui\/pipelines\?show=paused$/);
  await expect(page.locator('tbody')).toContainText('No pipeline shown');
  await page.click('.chips >> text=Running');
  await expect(page).toHaveURL(/\/ui\/pipelines\?show=running$/);
  await row.locator('a.open').focus();
  await page.keyboard.press('Enter');
  await expect(page).toHaveURL(new RegExp(`/ui/pipelines/${pipeline}$`));
  await expect(page.locator('h2')).toContainText(pipeline);
  await page.goBack();
  await expect(page).toHaveURL(/\/ui\/pipelines\?show=running$/);
  await expect(page.locator('.chips [aria-current="true"]')).toContainText('Running');
});

test("a pipeline's page: its tables, source and lag chart; paused and resumed through their dialogs, each recorded with its note", async ({
  page,
}) => {
  await signedIn(page, `/ui/pipelines/${pipeline}`);
  await expect(page.locator('.where')).toContainText(source);
  await expect(page.locator(`a[href^="/ui/tables/${pipeline}/"]`).first()).toBeVisible();
  // The worker reads its slot, or its binlogs, at its first heartbeat (60 s by default): until then
  // the page says so.
  await expect(page.locator('aside')).toContainText(/Slot|Binlogs kept|Not read yet/);
  // uPlot draws under the console's Content-Security-Policy.
  await expect(page.locator('figure.chart canvas')).toBeVisible();
  await fits(page);
  await expect(page.locator('aside h3').nth(0)).toHaveText(`Source · ${source}`);
  await expect(page.locator('aside h3').nth(1)).toHaveText('Sink · Delta');
  await page.click('.actions >> text=Pause');
  await expect(dialog(page)).toContainText(`Recorded as: paused by ${user} (admin)`);
  await page.fill('[role="dialog"] textarea', 'maintenance window');
  await page.click('[role="dialog"] button.go');
  await expect(dialog(page)).toHaveCount(0);
  await expect(page.locator('h2 .chip')).toHaveText('paused', { timeout: 15_000 });
  await expect(page.locator('.activity')).toContainText('"maintenance window"');
  await page.click('.actions >> text=Resume');
  await page.click('[role="dialog"] button.go');
  await expect(page.locator('h2 .chip')).toHaveText('running', { timeout: 15_000 });
  // The server recorded the resume, by whom (the activity's line is the server's event).
  await expect(page.locator('.activity')).toContainText(new RegExp(`resume ${pipeline}\\s*· ${user} \\(admin\\)`), { timeout: 15_000 });
});

// The test servers' names are short; these are as long as real ones. Only the config's are
// lengthened: the live stream sends figures, so the names stay.
const DB = 'commerce_production_orders_replica';
const HOST = 'commerce-production.cluster-c1xyzabcdefg.eu-west-1.rds.amazonaws.com';
const BUCKET = 'acme-analytics-lakehouse-production-eu-west-1';
const PREFIX = 'teams/commerce/replicas/shop';

interface Ends {
  source: { db: string | null; host: string | null };
  sink: { bucket: string | null; prefix: string };
}

const lengthen = (p: Ends) => {
  Object.assign(p.source, { db: DB, host: HOST });
  Object.assign(p.sink, { bucket: BUCKET, prefix: PREFIX });
};

test("with names as long as real ones, neither the list nor the pipeline's page scrolls sideways", async ({ page }) => {
  await page.route(
    (url) => url.pathname === '/v1/pipelines' || url.pathname === `/v1/pipelines/${pipeline}`,
    async (route) => {
      const response = await route.fetch();
      const json = await response.json();
      for (const p of (json.pipelines ?? [json]) as Ends[]) lengthen(p);
      await route.fulfill({ response, json });
    },
  );
  await signedIn(page, '/ui/pipelines');
  const row = page.locator('tbody tr', { has: page.locator(`a.open[href="/ui/pipelines/${pipeline}"]`) });
  await expect(row.locator('.chip')).toHaveText('running', { timeout: 15_000 });
  const from = row.locator('.end').first();
  await expect(from).toHaveAttribute('title', `${source} ${DB}`);
  expect(await from.evaluate((e) => e.scrollWidth > e.clientWidth)).toBe(true);
  await fits(page);
  // At this width the lag is under its line, and a row is as tall whatever the value: the live one
  // is replaced, so the check doesn't depend on it.
  const lag = await row.evaluate((tr) => {
    const now = tr.querySelector('.now')!;
    const heights = ['21 s / 60 s', '1h 12m / 60 s'].map((value) => {
      now.textContent = value;
      return tr.getBoundingClientRect().height;
    });
    const under = now.getBoundingClientRect().top >= tr.querySelector('.spark')!.getBoundingClientRect().bottom;
    return { heights, under };
  });
  expect(lag.under).toBe(true);
  expect(lag.heights[1]).toBe(lag.heights[0]);
  await row.locator('a.open').click();
  await expect(page.locator('aside')).toContainText(`${DB} at ${HOST}`);
  await expect(page.locator('figure.chart canvas')).toBeVisible();
  await fits(page);
  // A re-read still in the route when the test ends doesn't fail it.
  await page.unrouteAll({ behavior: 'ignoreErrors' });
});

test('a busy list fits: long ids, an away, a running snapshot and a note at once, with nodes named as pods', async ({ page }) => {
  // The page's own reads get two more pipelines, held by pods: one paused, by a long name, and one
  // copying. The live stream has no figures for them, so they stay as they are here.
  const [paused, copying] = ['commerce-orders-postgres-to-lakehouse', 'billing_invoices_mysql_prod_to_kafka'];
  const actor = 'oleksii.karpenko@platform.eu-west-1.example.internal';
  const at = new Date().toISOString();
  const add = (path: string, more: (json: any) => void) =>
    page.route(
      (url) => url.pathname === path,
      async (route) => {
        const response = await route.fetch();
        const json = await response.json();
        more(json);
        await route.fulfill({ response, json });
      },
    );
  await add('/v1/pipelines', (json) => {
    for (const p of json.pipelines as Ends[]) lengthen(p);
    const of = (id: string, state: string) => ({ ...json.pipelines[0], id, name: id, desired_state: state, actual_state: state, holder: 'data-avalanche-0' });
    json.pipelines.push(of(paused, 'paused'), of(copying, 'running'));
  });
  await add('/v1/cluster/status', (json) => {
    for (const id of [paused, copying]) json.pipelines.push({ ...json.pipelines[0], id, holder: 'data-avalanche-0', ring_owner: 'data-avalanche-1' });
  });
  await add('/v1/snapshots', (json) =>
    json.jobs.push({ job_id: `${copying}~019ab5d07c3a7d5e8f0a1b2c6e1d2c3b`, pipeline: copying, status: 'running', tables: [], rows_done: 41, estimate: 100, rate: null, eta_seconds: 1320, requested_at: at, requested_by: actor, requested_role: 'operator', note: null, retry_of: null, truncate: false, cancel: null, finished_at: null, error: null }),
  );
  await add('/v1/events', (json) =>
    json.events.unshift({ key: `${at}-pause`, at, kind: 'action.pipeline.pause', node: 'data-avalanche-0', severity: 'info', pipeline: paused, text: `pause ${paused}`, actor: { name: actor, role: 'operator' }, outcome: 'accepted' }),
  );
  await signedIn(page, '/ui/pipelines');
  const row = (id: string) => page.locator('tbody tr', { has: page.locator(`a.open[href="/ui/pipelines/${id}"]`) });
  await expect(row(paused).locator('.away')).toBeVisible();
  await expect(row(copying)).toContainText('41% · ETA');
  const note = page.locator('tbody tr', { hasText: `by ${actor}` });
  await expect(note).toBeVisible();
  // In a system font as wide as Linux's too, and in a wider window.
  for (const font of ['system-ui', 'Verdana, "DejaVu Sans", sans-serif']) {
    await page.evaluate((f) => (document.body.style.fontFamily = f), font);
    for (const width of [1280, 1440]) {
      await page.setViewportSize({ width, height: 720 });
      await fits(page);
    }
  }
  // The note has a line of its own, and a click on it opens the pipeline.
  expect(await note.locator('a').count()).toBe(0);
  await note.getByText(actor).click();
  await expect(page).toHaveURL(new RegExp(`/ui/pipelines/${paused}$`));
  await page.unrouteAll({ behavior: 'ignoreErrors' });
});

test('an action on the pipelines selected', async ({ page }) => {
  await signedIn(page, '/ui/pipelines');
  await page.check(`input[aria-label="Select ${pipeline}"]`);
  await page.click('.acting >> text=Flush…');
  await expect(dialog(page).locator('h3')).toHaveText(`Flush ${pipeline}?`);
  await page.click('[role="dialog"] button.go');
  await expect(dialog(page)).toHaveCount(0);
  await expect(page.locator('.acting')).toHaveCount(0);
  // The server recorded the flush, by whom: the pipeline's page shows the event it wrote.
  await page.click(`a.open[href="/ui/pipelines/${pipeline}"]`);
  await expect(page.locator('.activity')).toContainText(new RegExp(`flush ${pipeline}\\s*· ${user} \\(admin\\)`), { timeout: 15_000 });
});
