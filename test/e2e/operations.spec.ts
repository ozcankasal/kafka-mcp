import type { Page } from '@playwright/test';
import { expect, PASSWORD, test, unique } from './fixtures.ts';

test('a form for every operation: plan, confirmation, result', async ({ as, mcp }) => {
  const elif = await as('elif');
  const reader = await mcp('elif');
  const latest = async () => {
    const { partitions } = await reader('kafka_get_offsets', { topic: 'orders.dev.test', at: 'latest' });
    return partitions.reduce((sum: number, p: any) => sum + Number(p.offset), 0);
  };
  const before = await latest();
  await elif.goto('/clusters/operations?cluster=dev&run=kafka_produce_records');
  await elif.getByRole('button', { name: 'Edit as JSON' }).click();
  await elif
    .getByLabel('Input')
    .fill(JSON.stringify({ topic: 'orders.dev.test', records: [{ key: 'e2e', value: { id: 'e2e' } }] }));
  await elif.getByRole('button', { name: 'Show the plan' }).click();
  await expect(elif.getByText('This is the plan. Nothing has changed.')).toBeVisible();

  const produce = elif.getByRole('button', { name: 'Produce records', exact: true });
  await produce.click();
  await elif.getByRole('dialog').getByRole('button', { name: 'Leave it as it is' }).click();
  expect(await latest()).toBe(before);
  await produce.click();
  await elif.getByRole('dialog').getByRole('button', { name: 'Produce records' }).click();
  await expect(elif.getByText('Done, and read back to check.')).toBeVisible();
  expect(await latest()).toBe(before + 1);
});

test('records from Kafka are shown as text, marked as unchecked', async ({ as }) => {
  const elif = await as('elif');
  await elif.goto('/clusters/operations?cluster=dev&run=kafka_read_records');
  await elif.getByLabel('topic', { exact: true }).fill('orders.created');
  await elif.getByRole('button', { name: 'Read records', exact: true }).click();
  await expect(elif.getByText('The gateway has not checked it.')).toBeVisible();
  await elif.getByLabel('topic', { exact: true }).fill('payments.settled');
  await elif.getByRole('button', { name: 'Read records', exact: true }).click();
  await expect(elif.getByRole('status').getByText(/payments\.settled/)).toBeVisible();
});

test('a new SCRAM password needs two people, and only the one who asked sees it, once', async ({ as }) => {
  const user = unique('e2e').replace('.', '-');
  const aylin = await as('aylin');
  const second = await secondAdmin(aylin);
  const run = async (change: string) => {
    await aylin.goto('/clusters/operations?cluster=dev&run=kafka_alter_scram_user');
    await aylin.getByRole('button', { name: 'Edit as JSON' }).click();
    await aylin.getByLabel('Input').fill(JSON.stringify({ user, change }));
    const button = aylin.getByRole('button', { name: 'Change SCRAM user', exact: true });
    await button.click();
    const link = aylin.getByRole('link', { name: 'Open the request' });
    await second.goto((await link.getAttribute('href'))!);
    const word = second.getByLabel(/^This cannot be undone/);
    if (await word.isVisible()) await word.fill(user);
    await second.getByRole('button', { name: 'Approve one run' }).click();
    await expect(second.getByRole('article')).toContainText('Approved, has not run yet');
    await button.click();
    await expect(aylin.getByText('Done, and read back to check.')).toBeVisible();
  };
  await run('set_password');
  const secret = aylin.getByRole('link', { name: 'Show the secret once' });
  const path = (await secret.getAttribute('href'))!;
  await second.goto(path);
  await expect(second.getByRole('alert')).toBeVisible();
  await secret.click();
  await aylin.getByRole('button', { name: 'Show it once' }).click();
  await expect(aylin.locator('.once pre')).toHaveText(/^\S{20,}$/);
  await aylin.reload();
  await expect(aylin.getByRole('alert')).toBeVisible();
  await expect(aylin.locator('.once pre')).toHaveCount(0);
  await run('delete');
  await second.context().close();
});

/** Signs the built-in administrator in, with a link that the given one makes. */
async function secondAdmin(first: Page): Promise<Page> {
  await first.goto('/people');
  await first.getByRole('button', { name: 'Sign-in link for admin' }).click();
  const link = await first.getByRole('dialog').locator('pre').innerText();
  const context = await first
    .context()
    .browser()!
    .newContext({ baseURL: new URL(link).origin });
  const page = await context.newPage();
  await page.goto(link);
  await page.getByLabel('Password', { exact: true }).fill(PASSWORD);
  await page.getByLabel('The same password again').fill(PASSWORD);
  await page.getByRole('button', { name: 'Save and sign in' }).click();
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible();
  return page;
}

test('topics, groups and nodes can be browsed', async ({ as }) => {
  const deniz = await as('deniz');
  await deniz.getByRole('link', { name: 'Clusters' }).click();
  await deniz.getByLabel('Topics whose name contains').fill('settled');
  await expect(deniz.getByRole('row')).toHaveCount(2);
  await deniz.getByRole('link', { name: 'payments.settled' }).click();
  await expect(deniz.getByText('retention.ms').first()).toBeVisible();
  await deniz.getByRole('link', { name: 'Groups' }).click();
  await expect(deniz.getByText('billing-service').first()).toBeVisible();
  await deniz.getByRole('link', { name: 'Nodes' }).click();
  await expect(deniz.getByText('localhost:19092').first()).toBeVisible();
  await deniz.getByRole('link', { name: 'Kafka coverage' }).click();
  await expect(deniz.getByText('AlterPartitionReassignments').first()).toBeVisible();
});
