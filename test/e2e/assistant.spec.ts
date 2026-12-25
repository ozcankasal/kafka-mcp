import { expect, test } from './fixtures.ts';

test('the assistant answers from the live cluster with the rights of the person', async ({ as }) => {
  const deniz = await as('deniz');
  await deniz.getByRole('link', { name: 'Assistant' }).click();
  await expect(deniz.getByText('No language model is involved.')).toBeVisible();
  await deniz.getByRole('button', { name: 'Is the cluster healthy?' }).click();
  await expect(deniz.locator('.answer')).toContainText(/healthy/i);
  await expect(deniz.locator('.call summary').first()).toContainText('done');

  // The next question goes to the same conversation. It asks for more than Deniz may do.
  await deniz.getByLabel('Your question').fill('Keep payments.settled for 14 days');
  await deniz.keyboard.press('Enter');
  await expect(deniz.locator('.answer').last()).toContainText(/topics\.configs\.alter|may not|not allowed/i);
  // The end of the answer is not hidden behind the question box.
  const bottom = async (selector: string) => {
    const box = (await deniz.locator(selector).last().boundingBox())!;
    return { top: box.y, end: box.y + box.height };
  };
  await expect.poll(async () => (await bottom('.answer')).end <= (await bottom('.composer')).top).toBe(true);
  await deniz.getByRole('button', { name: 'New conversation' }).click();
  await expect(deniz.getByRole('heading', { name: 'Good first questions' })).toBeVisible();
});
