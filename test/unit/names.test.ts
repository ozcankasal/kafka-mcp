import { expect, it } from 'vitest';
import { isLeftover, RUN, unique } from '../support/names.ts';

it('cleans up after its own run and after old ones, never under a run that is still going', () => {
  const mine = unique('test.topics');
  const other = mine.replace(RUN, RUN === 'aaaa' ? 'bbbb' : 'aaaa');
  expect(isLeftover(mine)).toBe(true);
  expect(isLeftover(`${mine}-changelog`)).toBe(true);
  expect(isLeftover(other)).toBe(false);
  expect(isLeftover(`${other}-changelog`)).toBe(false);
  expect(isLeftover(other, Date.now() + 2 * 3_600_000)).toBe(true);
});
