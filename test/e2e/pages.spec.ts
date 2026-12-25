import { AxeBuilder } from '@axe-core/playwright';
import { expect, type Person, test } from './fixtures.ts';

const PAGES = [
  '/',
  '/approvals',
  '/audit',
  '/people',
  '/roles',
  '/protection',
  '/clusters',
  '/clusters/groups',
  '/clusters/nodes',
  '/clusters/operations?run=kafka_read_records',
  '/clusters/coverage',
  '/assistant',
  '/connect',
];

const LOOKS = [
  { name: 'light, wide', colorScheme: 'light', width: 1360 },
  { name: 'dark, wide', colorScheme: 'dark', width: 1360 },
  { name: 'light, a phone', colorScheme: 'light', width: 390 },
] as const;

for (const { name, colorScheme, width } of LOOKS) {
  test(`every page is accessible and fits: ${name}`, async ({ as }) => {
    test.setTimeout(60_000);
    const page = await as('aylin', { colorScheme, viewport: { width, height: 900 } });
    for (const path of PAGES) {
      await page.goto(path);
      await expect(page.locator('main h1')).toBeVisible();
      await expect(page.locator('main').getByText(/^Loading /)).toHaveCount(0);
      const { violations } = await new AxeBuilder({ page }).analyze();
      expect
        .soft(
          violations.map(v => `${v.id}: ${v.nodes[0]?.target} ${v.nodes[0]?.failureSummary}`),
          path,
        )
        .toEqual([]);
      const wider = await page
        .locator('html')
        .evaluate(html => (html as any).scrollWidth - (html as any).clientWidth);
      expect.soft(wider, `${path} is wider than the screen`).toBeLessThanOrEqual(0);
    }
  });
}

test('nobody sees an error on the pages that the console offers them', async ({ as }) => {
  test.setTimeout(60_000);
  for (const who of ['deniz', 'elif', 'ines', 'mert'] satisfies Person[]) {
    const page = await as(who);
    const links = await page
      .getByRole('navigation', { name: 'Pages' })
      .getByRole('link')
      .evaluateAll(all => all.map(a => a.getAttribute('href')!));
    for (const path of links) {
      await page.goto(path);
      await expect(page.locator('main h1')).toBeVisible();
      await expect(page.locator('main').getByText(/^Loading /)).toHaveCount(0);
      await expect.soft(page.getByRole('alert'), `${who} on ${path}`).toHaveCount(0);
    }
    // Looking around leaves no refusals behind that nobody asked for.
    await page.goto('/audit?decision=refused');
    await expect(page.locator('main').getByText(/^Loading /)).toHaveCount(0);
    if (who !== 'ines') await expect.soft(page.getByText('No entry fits these filters.')).toBeVisible();
  }
});

test('moving to another page moves the focus, and "/" finds the search', async ({ as }) => {
  const page = await as('aylin');
  await page.getByRole('link', { name: 'Clusters' }).click();
  await expect(page.locator('main')).toBeFocused();
  await expect(page).toHaveTitle('Clusters, Kafka MCP');
  await page.keyboard.press('/');
  await expect(page.getByLabel('Topics whose name contains')).toBeFocused();
});
