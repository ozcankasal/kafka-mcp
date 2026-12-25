import { expect, test } from './fixtures.ts';

test('a changed role shows its effect on real calls before it is saved', async ({ as, mcp }) => {
  const elif = await mcp('elif');
  await elif('kafka_read_records', { topic: 'orders.created', limit: 1 });
  const aylin = await as('aylin');
  await aylin.goto('/roles/orders-developer');
  await aylin.getByRole('button', { name: 'Change rule 1' }).click();
  await aylin.getByLabel('Read records, after masking').uncheck();
  await aylin.getByRole('button', { name: 'Done' }).click();
  await aylin.getByRole('button', { name: 'See the effect' }).click();
  await expect(aylin.getByRole('heading', { name: /would have ended differently$/ })).toBeVisible();
  await expect(aylin.getByRole('row', { name: /Elif kafka_read_records/ }).first()).toContainText(
    /allowed\s*refused/,
  );
  // Nothing is saved yet.
  expect((await elif('kafka_read_records', { topic: 'orders.created', limit: 1 })).records).toHaveLength(1);

  await aylin.getByRole('button', { name: 'Save the role' }).click();
  await expect(aylin.getByRole('button', { name: 'See the effect' })).toHaveCount(0);
  expect(await elif.refused('kafka_read_records', { topic: 'orders.created', limit: 1 })).toMatchObject({
    code: 'denied',
  });

  await aylin.getByRole('button', { name: 'Change rule 1' }).click();
  await aylin.getByText('Records', { exact: true }).click();
  await aylin.getByLabel('Read records, after masking').check();
  await aylin.getByRole('button', { name: 'Done' }).click();
  await aylin.getByRole('button', { name: 'See the effect' }).click();
  await aylin.getByRole('button', { name: 'Save the role' }).click();
  await expect(aylin.getByRole('button', { name: 'See the effect' })).toHaveCount(0);
  expect((await elif('kafka_read_records', { topic: 'orders.created', limit: 1 })).records).toHaveLength(1);
});

test('the last role that manages roles cannot lock everybody out', async ({ as }) => {
  const aylin = await as('aylin');
  await aylin.goto('/roles/platform-admin');
  await aylin.getByRole('button', { name: 'Delete' }).click();
  await aylin.getByRole('button', { name: 'Delete the role' }).click();
  await expect(aylin.getByRole('dialog').getByRole('alert')).toBeVisible();
  await aylin.getByRole('button', { name: 'Keep it' }).click();
});

test('somebody without the permission reads their own roles and changes nothing', async ({ as }) => {
  const mert = await as('mert');
  await mert.getByRole('link', { name: 'Roles' }).click();
  await expect(mert.getByText('at most 100 records at a time')).toBeVisible();
  await expect(mert.getByRole('button', { name: /Change|Delete|Add/ })).toHaveCount(0);
});
