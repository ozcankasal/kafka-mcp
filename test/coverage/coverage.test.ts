import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  CONNECT_ENDPOINTS,
  endpointOf,
  KAFKA_APIS,
  type RestEndpoint,
  SCHEMA_REGISTRY_ENDPOINTS,
} from '../../src/ops/coverage.ts';
import { operations } from '../../src/ops/registry.ts';
import { CALLS } from '../support/record-calls.ts';

/** Compares docs and code with what the live tests really called. Run them first: npm run test:cluster */
const liveTests = ['cluster', 'disruptive']
  .flatMap(folder => readdirSync(join(import.meta.dirname, '..', folder)))
  .map(f => basename(f, '.test.ts'));
const recorded = liveTests.filter(f => existsSync(join(CALLS, `${f}.json`)));
const calls = recorded.flatMap(f => JSON.parse(readFileSync(join(CALLS, `${f}.json`), 'utf8')) as string[]);

it('has a record of every live test file', () => {
  expect(recorded).toEqual(liveTests);
});

it('calls every Kafka API that the coverage list claims, and no other', () => {
  const called = new Set(calls.filter(c => c.startsWith('kafka ')).map(c => Number(c.slice(6))));
  const claimed = KAFKA_APIS.filter(a => a.support === 'yes' || a.support === 'part');
  expect(claimed.filter(a => !called.has(a.key)).map(a => a.name)).toEqual([]);
  const denied = KAFKA_APIS.filter(a => a.support === 'no');
  expect(denied.filter(a => called.has(a.key)).map(a => a.name)).toEqual([]);
  expect([...called].filter(key => !KAFKA_APIS.some(a => a.key === key))).toEqual([]);
});

describe.each<[string, RestEndpoint[]]>([
  ['Kafka Connect', CONNECT_ENDPOINTS],
  ['Schema Registry', SCHEMA_REGISTRY_ENDPOINTS],
])('%s', (service, rows) => {
  const requests = calls.filter(c => c.startsWith(`${service}\t`)).map(c => c.split('\t').slice(1));

  it('calls every endpoint that the coverage list claims, and no other', () => {
    const used = new Set(requests.map(([method, path]) => endpointOf(rows, method!, path!)));
    expect(requests.filter(([method, path]) => !endpointOf(rows, method!, path!))).toEqual([]);
    expect(
      rows.filter(r => (r.support === 'yes') !== used.has(r)).map(r => `${r.support} ${r.method} ${r.path}`),
    ).toEqual([]);
  });
});

it('names only operations that exist', () => {
  const names = new Set(
    [...KAFKA_APIS, ...CONNECT_ENDPOINTS, ...SCHEMA_REGISTRY_ENDPOINTS].flatMap(r => r.operations),
  );
  expect([...names].filter(n => !operations.has(n))).toEqual([]);
});
