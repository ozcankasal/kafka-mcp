import { mkdirSync, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { afterAll, beforeAll, expect } from 'vitest';
import { restCalls } from '../../src/external/rest.ts';
import { kafkaCalls } from '../../src/kafka/client.ts';

export const CALLS = join(import.meta.dirname, '../../.local/calls');

/**
 * Writes down which APIs a test file really called, for test/coverage.
 * One file per test file, so a new run replaces its own record and nothing else.
 */
const calls = new Set<string>();
const kafka = (message: unknown) => calls.add(`kafka ${(message as { key: number }).key}`);
const rest = (message: unknown) => {
  const { service, method, path } = message as Record<string, string>;
  calls.add(`${service}\t${method}\t${path}`);
};

beforeAll(() => {
  kafkaCalls.subscribe(kafka);
  restCalls.subscribe(rest);
});
afterAll(() => {
  kafkaCalls.unsubscribe(kafka);
  restCalls.unsubscribe(rest);
  mkdirSync(CALLS, { recursive: true });
  const file = basename(expect.getState().testPath ?? 'unknown', '.test.ts');
  writeFileSync(join(CALLS, `${file}.json`), JSON.stringify([...calls].sort(), null, 1));
});
