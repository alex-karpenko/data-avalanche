import { readFileSync, writeFileSync } from 'node:fs';
import { expect, test } from '@playwright/test';
import { act, env, signIn } from './common';

const user = env('DA_USER');
const password = env('DA_PASSWORD');
const pipeline = env('DA_PIPELINE');
/** The node's config file, its flush changed by the suite (1 s → 2 s) after the node started. */
const file = env('DA_CONFIG_FILE');

test('the timeline: a pause arrives live, is opened, filtered, narrowed and exported', async ({ page }) => {
  await page.goto('/ui/events');
  await signIn(page, user, password);
  await expect(page.locator('.conn')).toHaveText('live', { timeout: 15_000 });
  await expect(page.locator('h2')).toHaveText('Events');
  await expect(page.locator('button.row').first()).toBeVisible({ timeout: 15_000 });

  // A pause through the API: its event waits above the list, which doesn't move, until asked.
  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/pause`)).toBe(202);
  const fresh = page.locator('button.fresh');
  await expect(fresh).toHaveText(/^↑ \d+ new events?$/, { timeout: 15_000 });
  const pause = page.locator('button.row', { hasText: `pause ${pipeline}` });
  await expect(pause).toHaveCount(0);
  await fresh.click();
  await expect(pause.locator('.chip')).toHaveText('action · pipeline');
  await expect(pause.locator('.actor')).toHaveText(`${user} (admin)`);

  // People's actions: the chip in the address; the pause opened, its pipeline linked.
  await page.click(".chips >> text=People's actions");
  await expect(page).toHaveURL(/\/ui\/events\?show=people$/);
  await pause.click();
  await expect(page).toHaveURL(/[?&]event=/);
  await expect(page.locator('.detail dt')).toContainText(['Recorded by']);
  await expect(page.locator(`.detail a[href="/ui/pipelines/${pipeline}"]`)).toBeVisible();

  // Exported as CSV: what the page lists, a line an event.
  const [download] = await Promise.all([page.waitForEvent('download'), page.click('text=Export CSV')]);
  expect(download.suggestedFilename()).toMatch(/^events-\d{8}T\d{4}Z-\d{8}T\d{4}Z\.csv$/);
  const csv = readFileSync((await download.path())!, 'utf8').split('\r\n');
  expect(csv[0]).toBe('at,kind,severity,node,pipeline,object,actor,role,note,outcome,text,detail');
  expect(csv.some((l) => l.includes(',action.pipeline.pause,') && l.includes(`,${user},admin,`))).toBe(true);

  // A drag across the histogram's last tenth narrows the list; the address keeps it until cleared.
  // It ends past the right edge, so at the last bar's end: ended short of it, at 99.9% of a day's
  // width, it stopped 87 s before the next quarter-hour and left out a pause made in those 87 s.
  const box = (await page.locator('svg.histogram').boundingBox())!;
  await page.mouse.move(box.x + box.width * 0.9, box.y + box.height / 3);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width + 10, box.y + box.height / 3, { steps: 5 });
  await page.mouse.up();
  await expect(page).toHaveURL(/[?&]from=.+&to=/);
  await expect(pause).toBeVisible();
  await page.click('text=Show the whole range');
  await expect(page).not.toHaveURL(/from=/);
  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/resume`)).toBe(202);
});

test("the config: the running generation; a node's changed file checked and reloaded, one changed in between shown again", async ({
  page,
}) => {
  await page.goto('/ui/config');
  await signIn(page, user, password);
  await expect(page.locator('h2')).toHaveText('Config');
  await expect(page.locator('.panel h3')).toHaveText(/^Generation 1 · /, { timeout: 15_000 });
  // The session key, a literal, is masked.
  await expect(page.locator('pre.text')).toContainText('••••••');

  // The node's file differs from the generation: its check is a click away.
  await page.click('.tabs >> text=Nodes');
  const node = page.locator('.nodes tbody tr').first();
  await expect(node).toContainText('differs from 1', { timeout: 15_000 });
  await node.locator('text=check it').click();
  await expect(page).toHaveURL(/\/ui\/config\/validate\?node=/);
  await page.click('button[type="submit"] >> text=Validate');
  await expect(page.locator('.validate h3')).toHaveText(/'s file against generation 1 · 0 errors/);
  const would = page.locator('.would tbody tr');
  await expect(would).toHaveText([new RegExp(`${pipeline} · sink\\.flush\\.seconds\\s*applied in place`)]);
  await page.fill('.note textarea', 'faster flush');
  await expect(page.locator('.recorded')).toHaveText(`Recorded as: generation 2 published by ${user} (admin), from ${await page.locator('select[name="node"]').inputValue()}'s file`);

  // A value the check listed changes after it: the reload checks it again, shows it, publishes nothing.
  writeFileSync(file, readFileSync(file, 'utf8').replace('flush: { seconds: 2 }', 'flush: { seconds: 3 }'));
  await page.click('text=Reload as generation 2');
  await expect(page.locator('.validate .notice.failing')).toContainText('changed since it was checked');
  await expect(would).toHaveCount(1);
  await expect(page.locator('.validate .notice[role="status"]')).toHaveCount(0);

  // Reloaded as checked now: generation 2, its diff a click away.
  await page.click('text=Reload as generation 2');
  await expect(page.locator('.validate .notice[role="status"]')).toHaveText('Published generation 2. See what changed');
  await page.click('text=See what changed');
  await expect(page).toHaveURL(/\/ui\/config\/generations\?to=2$/);
  await expect(page.locator('.diff h3')).toHaveText('1 → 2 · 1 change · highest class: applied in place', { timeout: 15_000 });
  await expect(page.locator('.list li.picked')).toHaveCount(2);
  await expect(page.locator('.list li').first()).toContainText(`2 · `);
  await expect(page.locator('.list li').first()).toContainText('"faster flush"');
});
