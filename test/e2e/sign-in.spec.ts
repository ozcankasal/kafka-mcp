import { expect, PASSWORD, test, watch } from './fixtures.ts';

test('a new person gets a link that works once, and signs in with a password after that', async ({
  as,
  browser,
  gateway,
  problems,
}) => {
  const aylin = await as('aylin');
  await aylin.getByRole('link', { name: 'People and agents' }).click();
  await aylin.getByRole('button', { name: 'Add a person' }).click();
  await aylin.getByLabel('Name').fill('Kaya');
  await aylin.getByLabel('viewer').check();
  await aylin.getByRole('button', { name: 'Add', exact: true }).click();
  await aylin.getByRole('button', { name: 'Sign-in link for Kaya' }).click();
  const link = await aylin.getByRole('dialog').locator('pre').innerText();

  const context = await browser.newContext({ baseURL: gateway.url });
  const kaya = await context.newPage();
  watch(kaya, problems);
  await kaya.goto(link);
  await expect(kaya.getByRole('heading', { name: 'Welcome, Kaya' })).toBeVisible();
  // The code does not stay in the address or the history.
  expect(kaya.url()).toBe(`${gateway.url}/welcome`);
  await kaya.getByLabel('Password', { exact: true }).fill(PASSWORD);
  await kaya.getByLabel('The same password again').fill('something else entirely');
  await kaya.getByRole('button', { name: 'Save and sign in' }).click();
  await expect(kaya.getByRole('alert')).toHaveText('The two passwords are not the same.');
  await kaya.getByLabel('The same password again').fill(PASSWORD);
  await kaya.getByRole('button', { name: 'Save and sign in' }).click();
  await expect(kaya.getByRole('heading', { name: 'Overview' })).toBeVisible();
  // A viewer has no reason to see how data protection is set up.
  await expect(kaya.getByRole('link', { name: 'Data protection' })).toHaveCount(0);

  await kaya.getByRole('button', { name: 'Sign out' }).click();
  await kaya.getByLabel('Name').fill('Kaya');
  await kaya.getByLabel('Password').fill('not the password');
  await kaya.getByRole('button', { name: 'Sign in' }).click();
  await expect(kaya.getByRole('alert')).toBeVisible();
  await kaya.getByLabel('Password').fill(PASSWORD);
  await kaya.getByRole('button', { name: 'Sign in' }).click();
  await expect(kaya.getByRole('heading', { name: 'Overview' })).toBeVisible();

  await kaya.goto(link);
  await expect(kaya.getByRole('heading', { name: 'This link does not work' })).toBeVisible();
  await context.close();
});

test('a disabled person is out at once', async ({ as }) => {
  const [aylin, elif] = [await as('aylin'), await as('elif')];
  await aylin.getByRole('link', { name: 'People and agents' }).click();
  await aylin.getByRole('button', { name: 'Change Elif' }).click();
  await aylin.getByRole('button', { name: 'Disable' }).click();
  await expect(aylin.getByText('disabled')).toBeVisible();
  await elif.getByRole('link', { name: 'Audit' }).click();
  await expect(elif.getByRole('button', { name: 'Sign in' })).toBeVisible();
  await aylin.getByRole('button', { name: 'Change Elif' }).click();
  await aylin.getByRole('button', { name: 'Enable again' }).click();
  await expect(aylin.getByText('disabled')).toHaveCount(0);
});
