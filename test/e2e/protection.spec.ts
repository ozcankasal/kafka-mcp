import { expect, test } from './fixtures.ts';

test('choosing a value of a record protects it everywhere', async ({ as, mcp }) => {
  const mert = await mcp('mert');
  const cities = async () => {
    const { records } = await mert('kafka_read_records', { topic: 'customers.profile', limit: 5 });
    return records.map((r: any) => r.value.data?.address?.city ?? r.value.data?.city);
  };
  const aylin = await as('aylin');
  await aylin.getByRole('link', { name: 'Data protection' }).click();
  await expect(aylin.locator('.record').last()).toContainText('hash:');
  await expect(aylin.locator('.record').last()).not.toContainText('ada.17@example.com');
  await aylin.getByRole('button', { name: /^Protect name:/ }).click();
  await expect(aylin.getByLabel('Field', { exact: true })).toHaveValue('name');
  await aylin.getByRole('textbox', { name: 'Name' }).fill('Customer name');
  await aylin.getByRole('button', { name: 'Save' }).click();
  await expect(aylin.locator('.record').last()).toContainText('[Customer name]');

  const { records } = await mert('kafka_read_records', { topic: 'customers.profile', limit: 5 });
  const text = JSON.stringify(records);
  expect(text).toContain('[Customer name]');
  expect(text).not.toMatch(/@example/);
  expect(await cities()).toBeTruthy();

  await aylin.getByRole('button', { name: 'Change Customer name' }).click();
  await aylin.getByRole('button', { name: 'Delete the rule' }).click();
  await expect(aylin.locator('.record').last()).toContainText('"Ada"');
});

test('a record that the rules cannot look into is held back', async ({ as }) => {
  const aylin = await as('aylin');
  await aylin.getByRole('link', { name: 'Data protection' }).click();
  await aylin.getByRole('button', { name: 'Paste another record' }).click();
  await aylin.getByLabel('A record').fill('{"email": "ada@example.com"');
  await expect(aylin.locator('.record').last()).not.toContainText('ada@example.com');
});
