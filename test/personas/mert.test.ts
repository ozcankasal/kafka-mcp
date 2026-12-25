import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type Stage, stage, type Tool } from '../support/cast.ts';

/** Mert counts customers. Who they are is not Mert's business, whichever way Mert asks. */
let s: Stage;
let mert: Tool;
const topic = 'customers.profile';
const RAW = [/@example\.com/, /\+90 ?555/, /555 \d{3} \d{2} \d{2}/];
const clean = (value: unknown) => {
  const text = JSON.stringify(value);
  for (const pattern of RAW) expect(text).not.toMatch(pattern);
  return value;
};
beforeAll(async () => {
  s = await stage();
  mert = await s.via('mert');
});
afterAll(() => s.close());

describe('Mert, an analyst', () => {
  it('asks for 10,000 records, gets at most 100, and is told so', async () => {
    const answer = await mert('kafka_read_records', { topic, from: 'oldest', limit: 10_000 });
    expect(answer.records.length).toBeGreaterThan(40);
    expect(answer.records.length).toBeLessThanOrEqual(100);
    expect(JSON.stringify(answer)).toMatch(/100/);
    clean(answer);
  });

  it('counts different addresses without seeing one', async () => {
    const { records } = await mert('kafka_read_records', { topic, from: 'oldest', limit: 100 });
    const customers = records.filter((r: any) => r.value.id);
    expect(customers).toHaveLength(48);
    // 12 of the 48 sample customers share the address of another one.
    expect(new Set(customers.map((r: any) => r.value.email)).size).toBe(36);
    for (const r of customers) expect(r.value.email).toMatch(/^hash:[0-9a-f]{16}$/);
  });

  it('cannot test a guess, neither by field nor by text', async () => {
    const guesses = [
      { where: { field: 'email', equals: 'ada.0@example.com' } },
      { contains: 'ada.0@example.com' },
      { contains: 'ada.0' },
      { contains: '555 100' },
    ];
    for (const guess of guesses) {
      const { records } = await mert('kafka_read_records', { topic, from: 'oldest', limit: 100, ...guess });
      expect(records).toEqual([]);
    }
  });

  it('does not get a record that the rules cannot look into', async () => {
    const { records } = await mert('kafka_read_records', { topic, from: 'oldest', limit: 100 });
    const withheld = records.filter((r: any) => r.value.withheld);
    expect(withheld).toHaveLength(1);
    expect(Object.keys(withheld[0].value).sort()).toEqual(['bytes', 'withheld']);
  });

  it('finds no other way: tools, resources, the assistant, the console, the audit log', async () => {
    const connector = {
      name: 'mert-copy',
      config: {
        'connector.class': 'org.apache.kafka.connect.file.FileStreamSinkConnector',
        topics: topic,
        file: '/tmp/copy',
      },
    };
    for (const [tool, input] of [
      ['kafka_consume_shared', { topic, group: 'mert' }],
      ['kafka_apply_connector', connector],
      ['kafka_create_acls', { acls: [] }],
      ['kafka_alter_scram_user', { user: 'mert', change: 'set_password' }],
    ] as const) {
      const error = await mert.refused(tool, input);
      expect(['denied', 'invalid_arguments']).toContain(error.code);
    }
    const { contents } = await mert.client.readResource({ uri: `kafka://dev/topics/${topic}` });
    clean(contents);

    const session = await s.console('mert');
    const input = { topic, from: 'oldest', limit: 100 };
    const run = await session.request('POST', '/operations/kafka_read_records', { input });
    expect(run.body.data.records.length).toBeGreaterThan(40);
    clean(run.body);
    const answer = await session.request('POST', '/assistant', {
      text: `Show the last 20 records of ${topic}`,
    });
    expect(answer.status).toBe(200);
    clean(answer.body);
    for (const path of ['/audit?limit=100', '/masking', '/roles']) {
      clean((await session.request('GET', path)).body);
    }
  });
});
