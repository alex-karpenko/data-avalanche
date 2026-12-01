import { expect, test, type Page } from '@playwright/test';
import { act, env, signIn } from './common';

const user = env('DA_USER');
const password = env('DA_PASSWORD');
const pipeline = env('DA_PIPELINE');
/** The table the suite halted (dropped and created again), as the API names it. */
const table = env('DA_TABLE');

const dialog = (page: Page) => page.locator('[role="dialog"]');
const tableAt = `/ui/tables/${encodeURIComponent(pipeline)}/${encodeURIComponent(table)}`;
const jobAt = /\/ui\/snapshots\/[^/?]+$/;

test("a halted table copied again from its page; the job cancelled, then retried, through their dialogs", async ({
  page,
}) => {
  // Two copies of the table, ten rows a chunk, outlast the default 60 s.
  test.setTimeout(240_000);
  await page.goto('/ui/tables');
  await signIn(page, user, password);
  await expect(page.locator('.conn')).toHaveText('live', { timeout: 15_000 });
  await expect(page.locator('h2')).toHaveText('Tables');

  // The list: the halted table under Halted, its filter in the address; opened from its row.
  await page.click('.chips >> text=Halted');
  await expect(page).toHaveURL(/\/ui\/tables\?show=halted$/);
  const row = page.locator('tbody tr', { has: page.locator(`a.open[href="${tableAt}"]`) });
  await expect(row.locator('.chip')).toHaveText('halted TABLE_DROPPED', { timeout: 15_000 });
  await row.locator('a.open').click();
  await expect(page).toHaveURL(tableAt);

  // Its page: the halt and what fixes it, its columns.
  await expect(page.locator('.halt h3')).toContainText('TABLE_DROPPED');
  await expect(page.locator('table.columns tbody tr').first()).toContainText('id');

  // Copied again: the new job's page opens, and the copy runs.
  await page.click('.actions >> text=Copy again…');
  await expect(dialog(page)).toContainText(`Recorded as: snapshot started by ${user} (admin)`);
  await page.click('[role="dialog"] button.go');
  await expect(page).toHaveURL(jobAt);
  const first = page.url();
  await expect(page.locator('h2 .chip')).toHaveText(/^running/, { timeout: 30_000 });
  // Paused, the copy stops partway, so the cancel below finds it running.
  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/pause`)).toBe(202);

  // Cancelled through its dialog, which says the table halts again; recorded with its note.
  await page.click('.actions >> text=Cancel…');
  await expect(dialog(page)).toContainText('halts again (COPY_CANCELLED): the job was bringing it back from a halt.');
  await expect(dialog(page)).toContainText(`Recorded as: cancelled by ${user} (admin)`);
  await page.fill('[role="dialog"] textarea', 'the wrong table');
  await page.click('[role="dialog"] button.go');
  await expect(dialog(page)).toHaveCount(0);
  await expect(page.locator('h2 .chip')).toHaveText('cancelled', { timeout: 60_000 });
  await expect(page.locator('.events')).toContainText('"the wrong table"', { timeout: 15_000 });

  // Resumed, then retried through its dialog: the new job's page opens, links the first, and
  // copies the table.
  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/resume`)).toBe(202);
  await page.click('.actions >> text=Retry…');
  await expect(dialog(page).locator('input[name="tables"][value="not_copied"]')).toBeChecked();
  await page.click('[role="dialog"] button.go');
  await expect(page).not.toHaveURL(first);
  await expect(page).toHaveURL(jobAt);
  await expect(page.locator(`.parameters a[href="${new URL(first).pathname}"]`)).toBeVisible();
  await expect(page.locator('h2 .chip')).toHaveText('completed', { timeout: 180_000 });

  // The Snapshots page lists both jobs; the table's halt is gone.
  await page.click('nav a[href="/ui/snapshots"]');
  await expect(page.locator('table.jobs tbody a.open')).toHaveCount(2);
  await expect(page.locator('table.jobs tbody')).toContainText('cancelled');
  await expect(page.locator('table.jobs tbody')).toContainText('completed');
  await page.goto(tableAt);
  await expect(page.locator('h2 .chip')).not.toHaveText(/halted/, { timeout: 15_000 });
  await expect(page.locator('.halt')).toHaveCount(0);
  await expect(page.locator('.copies li')).toHaveCount(2);
});
