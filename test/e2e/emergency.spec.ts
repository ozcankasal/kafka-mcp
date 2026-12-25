import { expect, test } from './fixtures.ts';

test('emergency access skips the approval, shows it all the time, and ends in a review', async ({
  as,
  mcp,
}) => {
  const group = `test-e2e-${Date.now().toString(36)}`;
  const oncall = await mcp('deniz');
  const reset = { group, topic: 'orders.shipped', to: 'latest', reason: 'The backlog blocks the warehouse.' };
  expect(await oncall('kafka_alter_group_offsets', reset)).toMatchObject({ status: 'approval_required' });

  const deniz = await as('deniz');
  await deniz.getByRole('button', { name: 'Emergency access' }).click();
  await deniz.getByLabel('What is the emergency?').fill('The warehouse stands still, and nobody answers.');
  await deniz.getByRole('button', { name: 'Start for 30 minutes' }).click();
  await expect(deniz.getByText('Emergency access is on for 30 minutes.')).toBeVisible();
  expect((await oncall('kafka_alter_group_offsets', reset)).status).toBe('verified');
  // An agent never gets this access, not even one of the same person.
  const bot = await mcp('bot');
  const asked = await bot('kafka_alter_topic_configs', {
    topic: 'orders.dev.test',
    set: { 'retention.ms': '7200000' },
  });
  expect(asked).toMatchObject({ status: 'approval_required' });

  await deniz.getByRole('button', { name: 'End it now' }).click();
  await expect(deniz.getByText(/Emergency access is on/)).toHaveCount(0);
  await deniz.goto('/');
  await expect(deniz.getByText('Another person has to review this.')).toBeVisible();

  const aylin = await as('aylin');
  await aylin.getByRole('link', { name: 'What happened' }).click();
  await aylin.getByRole('button', { name: 'kafka_alter_group_offsets' }).first().click();
  await expect(aylin.getByText('Ran without approval, under emergency access.')).toBeVisible();
  await aylin.getByRole('link', { name: 'Overview' }).click();
  await aylin.getByRole('button', { name: 'Review' }).click();
  await aylin.getByLabel('What did you find?').fill('Justified. The runbook now names a second approver.');
  await aylin.getByRole('button', { name: 'Close the review' }).click();
  await expect(aylin.getByRole('heading', { name: 'Emergency access to review' })).toHaveCount(0);
});

test('people whose roles do not allow it are not offered emergency access', async ({ as }) => {
  const mert = await as('mert');
  await expect(mert.getByRole('button', { name: 'Emergency access' })).toHaveCount(0);
});
