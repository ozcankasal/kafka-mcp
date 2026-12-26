import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import type { KafkaClient } from '../../src/kafka/client.ts';
import { openTransaction } from '../support/clients.ts';
import { allow, eventually, type TestGateway, testGateway, unique } from '../support/harness.ts';

let gateway: TestGateway;
let admin: Caller;
let analyst: Caller;
const name = unique('test.records');

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
  analyst = gateway.caller('Analyst', [
    allow(['records.read', 'topics.read'], ['topic:*'], { maxRecords: 100 }),
  ]);
  await gateway.ok(admin, 'kafka_create_topic', { topic: name, partitions: 2, replication: 3 });
});
afterAll(async () => {
  await gateway.approved(admin, 'kafka_delete_topic', { topic: name });
  await gateway.close();
});

const read = (caller: Caller, input: object) => gateway.ok(caller, 'kafka_read_records', input);

describe('writing', () => {
  it('writes text, JSON, headers and chosen partitions, and stores only a digest in the audit log', async () => {
    const written = await gateway.ok(admin, 'kafka_produce_records', {
      topic: name,
      records: [
        {
          key: 'a',
          value: { id: 'a', secret: 'do-not-audit-me' },
          headers: { source: 'test' },
          partition: 0,
        },
        { key: 'b', value: 'plain text', partition: 1 },
        { value: 42, partition: 1 },
      ],
    });
    expect(written.status).toBe('verified');
    const { records } = await read(admin, { topic: name, from: 'oldest' });
    expect(records).toHaveLength(3);
    expect(records.find((r: { key: string }) => r.key === 'a')).toMatchObject({
      value: { id: 'a', secret: 'do-not-audit-me' },
      headers: { source: 'test' },
      partition: 0,
    });
    const audited = JSON.stringify(gateway.audit.query({ operation: 'kafka_produce_records' }));
    expect(audited).toContain('content_sha256');
    expect(audited).not.toContain('do-not-audit-me');
  });

  it('puts keys where the Java client puts them', async () => {
    // The seed wrote with the same function, so ask Kafka: every order id must be in one partition only.
    const { result } = await gateway.ok(admin, 'kafka_produce_records', {
      topic: name,
      records: [
        { key: 'order-1000', value: '1' },
        { key: 'order-1000', value: '2' },
      ],
    });
    expect(result.written).toHaveLength(1);
    expect(result.written[0].records).toBe(2);
  });

  it('writes atomically across partitions', async () => {
    const before = await read(admin, { topic: name, from: 'oldest', limit: 100 });
    const written = await gateway.ok(admin, 'kafka_produce_records', {
      topic: name,
      atomic: true,
      records: [
        { key: 'tx', value: 1, partition: 0 },
        { key: 'tx', value: 2, partition: 1 },
      ],
    });
    expect(written.result.written).toHaveLength(2);
    const after = await eventually(async () => {
      const found = await read(admin, { topic: name, from: 'oldest', limit: 100 });
      return found.returned === before.returned + 2 && found;
    });
    expect(after.records.filter((r: { key: string }) => r.key === 'tx')).toHaveLength(2);
  });

  it('shows aborted records only when asked for uncommitted ones', async () => {
    const writer = gateway.pool.kafka(gateway.pool.clusters[0]!, 'operator');
    await abortedTransaction(writer, name, 'rolled back');
    const committed = await read(admin, { topic: name, from: 'oldest', limit: 100 });
    expect(JSON.stringify(committed)).not.toContain('rolled back');
    const everything = await read(admin, { topic: name, from: 'oldest', limit: 100, uncommitted: true });
    expect(JSON.stringify(everything)).toContain('rolled back');
  });
});

async function abortedTransaction(writer: KafkaClient, topic: string, value: string): Promise<void> {
  const { id, node, producerId, producerEpoch } = await openTransaction(writer, topic, value);
  await writer.call('EndTxn', [id, producerId, producerEpoch, false], { node, operation: 'abort' });
}

describe('reading', () => {
  it('returns the newest records first and continues forward with a cursor', async () => {
    const newest = await read(admin, { topic: 'orders.created', limit: 5 });
    expect(newest.records.map((r: { key: string }) => r.key)).toEqual([
      'order-2199',
      'order-2198',
      'order-2197',
      'order-2196',
      'order-2195',
    ]);
    const keys: string[] = [];
    let cursor: string | undefined;
    do {
      const page = await read(admin, { topic: 'orders.created', from: 'oldest', limit: 500, cursor });
      keys.push(...page.records.map((r: { key: string }) => r.key));
      cursor = page.next_cursor;
    } while (cursor);
    // Every record exactly once, and in the order they were written.
    expect(keys).toEqual(Array.from({ length: 1_200 }, (_, i) => `order-${1_000 + i}`));
  });

  it('starts at a time or an offset', async () => {
    // Asks the data for a time, because the cluster may have been up for days.
    const newest = await read(admin, { topic: 'orders.created', limit: 200 });
    const times: string[] = newest.records.map((r: { time: string }) => r.time).sort();
    const since = times[100]!;
    const { records } = await read(admin, { topic: 'orders.created', from: since, limit: 500 });
    expect(records.map((r: { time: string }) => r.time).sort()).toEqual(times.filter(t => t >= since));
    const exact = await read(admin, { topic: 'orders.created', from: '7', partitions: [2], limit: 1 });
    expect(exact.records[0]).toMatchObject({ partition: 2, offset: 7 });
  });

  it('filters by field and by text', async () => {
    const rejected = await read(admin, {
      topic: 'orders.created',
      where: { field: 'status', equals: 'rejected' },
      limit: 4,
    });
    expect(rejected.records.map((r: { value: { status: string } }) => r.value.status)).toEqual(
      Array(4).fill('rejected'),
    );
    const found = await read(admin, {
      topic: 'orders.created',
      from: 'oldest',
      contains: 'ORDER-1777',
      limit: 5,
    });
    expect(found.returned).toBe(1);
  });

  it('caps the number of records and says so', async () => {
    const page = await read(analyst, { topic: 'orders.created', limit: 10_000 });
    expect(page.returned).toBe(100);
    expect(page.note).toContain('100');
  });

  it('says that a limit cut something off only when it did', async () => {
    expect((await read(analyst, { topic: 'customers.profile', from: 'oldest', limit: 10_000 })).note).toBe(
      undefined,
    );
  });

  it('returns only the wanted fields', async () => {
    const { records } = await read(admin, { topic: 'orders.created', limit: 3, fields: ['id', 'nope'] });
    for (const r of records) expect(Object.keys(r.value)).toEqual(['id']);
  });

  it('counts by a field instead of returning records', async () => {
    const by = (field: string, extra: object = {}) =>
      read(admin, { topic: 'orders.created', from: 'oldest', count_by: field, ...extra });
    const status = await by('status');
    expect(status).toMatchObject({ count_by: 'status', total: 1_200 });
    expect(status.records).toBeUndefined();
    expect(status.counts.reduce((n: number, c: { records: number }) => n + c.records, 0)).toBe(1_200);
    const rejected = status.counts.find((c: { value: string }) => c.value === 'rejected').records;
    expect((await by('status', { where: { field: 'status', equals: 'rejected' } })).total).toBe(rejected);
    expect((await by('id')).other_values).toBe(1_150);
    expect(await by('nope')).toMatchObject({ counts: [], without_field: 1_200 });
  });

  it('misses nothing when one answer of a broker is too small for all partitions', async () => {
    const big = unique('test.big');
    await gateway.ok(admin, 'kafka_create_topic', { topic: big, assignment: Array(8).fill([1]) });
    // Eight partitions of 900 KB on one broker, which answers with at most 4 MiB at a time.
    const text = 'x'.repeat(900_000);
    for (let partition = 0; partition < 8; partition++) {
      const records = [{ partition, value: { partition, text } }];
      await gateway.ok(admin, 'kafka_produce_records', { topic: big, records });
    }
    const all = await read(admin, { topic: big, from: 'oldest', count_by: 'partition' });
    expect(all.total).toBe(8);
    expect(all.counts.map((c: { value: number }) => c.value).sort()).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
    await gateway.approved(admin, 'kafka_delete_topic', { topic: big });
  });

  it('moves no offset and joins no group', async () => {
    const lag = async () =>
      (await gateway.ok(admin, 'kafka_describe_groups', { groups: ['billing-service'] })).groups[0].total_lag;
    const before = await lag();
    await read(admin, { topic: 'orders.created', limit: 50 });
    expect(await lag()).toBe(before);
    expect(before).toBeGreaterThan(300);
  });
});

describe('personal data', () => {
  const raw = /@example\.com|\+90 555|4242 4242/;

  it('never leaves the gateway in clear, whatever field, key or nested string it is in', async () => {
    const customers = await read(analyst, { topic: 'customers.profile', from: 'oldest', limit: 100 });
    expect(customers.returned).toBe(49);
    expect(JSON.stringify(customers)).not.toMatch(raw);
    const payments = await read(analyst, { topic: 'payments.settled', from: 'oldest', limit: 100 });
    expect(JSON.stringify(payments)).not.toMatch(raw);
    expect(payments.records[0].value.card).toBe('***4242');
  });

  it('lets an analyst count distinct customers by hash', async () => {
    const { records } = await read(analyst, { topic: 'customers.profile', from: 'oldest', limit: 100 });
    const hashes = new Set(records.map((r: { value: { email?: string } }) => r.value.email).filter(Boolean));
    expect(hashes.size).toBe(new Set(Array.from({ length: 48 }, (_, i) => `${i % 12}.${i % 36}`)).size);
  });

  it('withholds what it cannot look into', async () => {
    const { records } = await read(analyst, { topic: 'customers.profile', from: 'oldest', limit: 100 });
    const broken = records.find((r: { key: string }) => r.key === 'cust-broken');
    expect(broken.value.withheld).toContain('schema 7');
  });

  it('finds nothing when searching for a known address, and refuses protected fields', async () => {
    const guess = await read(analyst, {
      topic: 'customers.profile',
      from: 'oldest',
      contains: 'ada.0@example.com',
    });
    expect(guess.returned).toBe(0);
    gateway.directory.saveMaskingRule({ name: 'Customer name', topics: ['customers.*'], field: 'name' });
    const refused = await gateway.refused(analyst, 'kafka_read_records', {
      topic: 'customers.profile',
      where: { field: 'name', equals: 'Ada' },
    });
    expect(refused).toMatchObject({ code: 'denied' });
    expect(JSON.stringify(gateway.audit.query({}))).not.toContain('ada.0@example.com');
  });

  it('explains why a masked field cannot be compared, and compares hashes', async () => {
    const find = (equals: string) =>
      read(analyst, {
        topic: 'customers.profile',
        from: 'oldest',
        limit: 100,
        where: { field: 'email', equals },
      });
    const nothing = await find('ada.0@example.com');
    expect(nothing).toMatchObject({ returned: 0, note: expect.stringContaining('"email" is masked in') });
    const { records } = await read(analyst, { topic: 'customers.profile', from: 'oldest', limit: 1 });
    expect((await find(records[0].value.email)).returned).toBeGreaterThan(0);
  });

  it('is counted by hash, so equal values can be found without seeing one', async () => {
    const page = await read(analyst, { topic: 'customers.profile', from: 'oldest', count_by: 'email' });
    expect(page.counts).toHaveLength(36);
    expect(page.counts[0]).toEqual({ value: expect.stringMatching(/^hash:/), records: 2 });
    expect(JSON.stringify(page)).not.toMatch(raw);
  });

  it('is readable only with the explicit permission, which no wildcard includes', async () => {
    expect(JSON.stringify(await read(admin, { topic: 'customers.profile', limit: 5 }))).not.toMatch(raw);
    const officer = gateway.caller('Data Officer', [
      allow(['records.read', 'records.read_unmasked'], ['topic:customers.*']),
    ]);
    expect(JSON.stringify(await read(officer, { topic: 'customers.profile', limit: 5 }))).toMatch(raw);
    // The assistant passes on what it reads to a model provider, so it never gets more than masked records.
    const assistant = await read({ ...officer, via: 'assistant' }, { topic: 'customers.profile', limit: 5 });
    expect(JSON.stringify(assistant)).not.toMatch(raw);
    expect(assistant.masking_note).toContain('hidden from the assistant');
  });
});

describe('share groups', () => {
  it('takes, releases and accepts records', async () => {
    const queue = unique('test.queue');
    const group = unique('test-workers');
    await gateway.ok(admin, 'kafka_create_topic', { topic: queue, partitions: 1 });
    await gateway.approved(admin, 'kafka_alter_cluster_configs', {
      type: 'group',
      name: group,
      set: { 'share.auto.offset.reset': 'earliest' },
    });
    await gateway.ok(admin, 'kafka_produce_records', {
      topic: queue,
      records: ['one', 'two', 'three'].map(value => ({ value })),
    });
    const take = async (limit: number, settle: string) =>
      (
        await gateway.ok(admin, 'kafka_consume_shared', { group, topic: queue, limit, settle })
      ).result.records.map((r: { value: string }) => r.value);
    expect(await take(2, 'release')).toEqual(['one', 'two']);
    expect(await take(2, 'accept')).toEqual(['one', 'two']);
    expect(await take(5, 'accept')).toEqual(['three']);
    const { groups } = await gateway.ok(admin, 'kafka_describe_groups', { groups: [group] });
    expect(groups[0]).toMatchObject({ type: 'share', state: 'Empty' });
    const reset = await gateway.approved(admin, 'kafka_alter_group_offsets', {
      group,
      topic: queue,
      to: 'earliest',
    });
    expect(reset.status).toBe('verified');
    expect(await take(1, 'reject')).toEqual(['one']);
    expect(
      (await gateway.approved(admin, 'kafka_delete_group_offsets', { group, topic: queue })).status,
    ).toBe('verified');
    expect((await gateway.approved(admin, 'kafka_delete_group', { group })).status).toBe('verified');
    await gateway.approved(admin, 'kafka_delete_topic', { topic: queue });
  });

  it('finds the records of a queue wherever they are', async () => {
    const queue = unique('test.queue');
    const group = unique('test-workers');
    // One partition per broker, and only the last one has anything.
    await gateway.ok(admin, 'kafka_create_topic', { topic: queue, assignment: [[1], [2], [3]] });
    await gateway.approved(admin, 'kafka_alter_cluster_configs', {
      type: 'group',
      name: group,
      set: { 'share.auto.offset.reset': 'earliest' },
    });
    for (const partition of [2, 0]) {
      await gateway.ok(admin, 'kafka_produce_records', {
        topic: queue,
        records: [{ partition, value: 'x' }],
      });
      const { result } = await gateway.ok(admin, 'kafka_consume_shared', {
        group,
        topic: queue,
        limit: 5,
        settle: 'accept',
      });
      expect(result.records.map((r: { partition: number }) => r.partition)).toEqual([partition]);
    }
    await gateway.approved(admin, 'kafka_delete_group', { group });
    await gateway.approved(admin, 'kafka_delete_topic', { topic: queue });
  });
});

describe('deleting records', () => {
  it('cuts at an offset, shows who falls behind and verifies the result', async () => {
    const input = { topic: name, before: '1', partitions: [0] };
    const done = await gateway.approved(admin, 'kafka_delete_records', input);
    expect(done).toMatchObject({ status: 'verified', plan: { type_to_confirm: name } });
    const { partitions } = await gateway.ok(admin, 'kafka_get_offsets', { topic: name, at: 'earliest' });
    expect(partitions[0].offset).toBe(1);
    const compacted = await gateway.refused(admin, 'kafka_delete_records', {
      topic: 'customers.profile',
      before: 'latest',
    });
    expect(compacted.message).toContain('tombstones');
  });
});
