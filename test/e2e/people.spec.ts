import { expect, test } from './fixtures.ts';

test('an agent gets a role and a token, and stops working when the token is revoked', async ({ as, mcp }) => {
  const aylin = await as('aylin');
  await aylin.getByRole('link', { name: 'People and agents' }).click();
  await aylin.getByRole('button', { name: 'Add an agent' }).click();
  await aylin.getByLabel('Name').fill('lag-watcher');
  await aylin.getByLabel('Who answers for it?').selectOption('Deniz');
  await aylin.getByLabel('viewer').check();
  await aylin.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(aylin.getByText('Deniz answers for it')).toHaveCount(2);

  await aylin.getByRole('button', { name: 'New token for lag-watcher' }).click();
  await aylin.getByLabel('Where will it be used?').fill('nightly job');
  await aylin.getByLabel('Valid for').selectOption('7 days');
  await aylin.getByRole('button', { name: 'Create the token' }).click();
  const token = await aylin.getByRole('dialog').locator('pre').innerText();
  await aylin.getByRole('button', { name: 'Done' }).click();
  await expect(aylin.getByText(token)).toHaveCount(0);

  const agent = await mcp('bot', token);
  expect((await agent('kafka_check_health')).status).toBe('healthy');
  await aylin.reload();
  await expect(aylin.getByRole('listitem').filter({ hasText: /^nightly job .*used now/ })).toBeVisible();
  await aylin.getByRole('button', { name: 'Revoke nightly job' }).click();
  await expect(aylin.getByRole('button', { name: 'Revoke nightly job' })).toHaveCount(0);
  await expect(agent('kafka_check_health')).rejects.toThrow();
});

test('the connect page fills in a working token', async ({ as, mcp }) => {
  const elif = await as('elif');
  await elif
    .getByRole('navigation', { name: 'Pages' })
    .getByRole('link', { name: 'Connect a client' })
    .click();
  await elif.getByRole('button', { name: 'Cursor' }).click();
  await elif.getByRole('button', { name: 'Create a token and fill it in' }).click();
  const snippet = elif.locator('pre');
  await expect(snippet).not.toContainText('<your token>');
  const token = /Bearer ([\w.-]+)/.exec(await snippet.innerText())![1]!;
  const client = await mcp('elif', token);
  expect((await client('kafka_read_records', { topic: 'orders.created', limit: 5 })).records).toHaveLength(5);
});
