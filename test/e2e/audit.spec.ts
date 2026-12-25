import { readFileSync } from 'node:fs';
import { expect, test } from './fixtures.ts';

test('an auditor finds, checks and exports entries, and sees nothing of Kafka', async ({ as, mcp }) => {
  const elif = await mcp('elif');
  await elif.refused('kafka_read_records', { topic: 'payments.settled', limit: 5 });
  await elif('kafka_read_records', { topic: 'orders.created', limit: 5 });

  const ines = await as('ines');
  await expect(ines.getByRole('link', { name: 'Clusters' })).toHaveCount(0);
  await expect(ines.getByRole('link', { name: 'Assistant' })).toHaveCount(0);
  await ines.getByRole('link', { name: 'Audit' }).click();
  await ines.getByLabel('Who').selectOption('Elif');
  await ines.getByLabel('Decision', { exact: true }).selectOption('Refused');
  const rows = ines.getByRole('row').filter({ hasText: 'topic:payments.settled' });
  await expect(rows.first()).toContainText('refused');
  await expect(ines.getByRole('row').filter({ hasText: 'allowed' })).toHaveCount(0);
  await rows.first().getByRole('button').click();
  await expect(ines.getByText(/None of the roles "orders-developer".* allow records\.read/)).toBeVisible();

  const download = ines.waitForEvent('download');
  await ines.getByRole('link', { name: 'Export these entries' }).click();
  const lines = readFileSync(await (await download).path(), 'utf8')
    .trim()
    .split('\n')
    .map(line => JSON.parse(line));
  expect(lines.length).toBeGreaterThan(0);
  expect(new Set(lines.map(l => l.decision))).toEqual(new Set(['refused']));

  await ines.getByRole('button', { name: 'Clear the filters' }).click();
  await ines.getByRole('button', { name: 'Check that nothing was altered' }).click();
  await expect(ines.getByText(/All \d+ entries fit together/)).toBeVisible();
});

test('the tape is a way in with the keyboard', async ({ as, mcp }) => {
  const aylin = await as('aylin');
  const elif = await mcp('elif');
  await elif('kafka_list_topics', {});
  const tape = aylin.getByRole('listbox', { name: 'Latest decisions, newest last' });
  await expect(tape.getByRole('option', { name: 'Elif, kafka_list_topics, allowed' }).last()).toBeAttached();
  await tape.focus();
  await aylin.keyboard.press('End');
  await expect(tape.getByRole('option', { selected: true })).toHaveCount(1);
  await aylin.keyboard.press('Enter');
  await expect(aylin).toHaveURL(/\/audit\?entry=\d+/);
  await expect(aylin.getByText('Seal')).toBeVisible();
});
