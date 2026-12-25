import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { openTransaction, startConsumer } from '../support/clients.ts';
import { allow, eventually, type TestGateway, testGateway, unique } from '../support/harness.ts';

let gateway: TestGateway;
let admin: Caller;
const topic = unique('test.groups');

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
  await gateway.ok(admin, 'kafka_create_topic', { topic, partitions: 2, replication: 3 });
  await gateway.ok(admin, 'kafka_produce_records', {
    topic,
    records: Array.from({ length: 20 }, (_, i) => ({ value: `v${i}`, partition: i % 2 })),
  });
});
afterAll(async () => {
  await gateway.approved(admin, 'kafka_delete_topic', { topic });
  await gateway.close();
});

const describeGroup = async (group: string) =>
  (await gateway.ok(admin, 'kafka_describe_groups', { groups: [group] })).groups[0];

describe.each(['classic', 'consumer'] as const)('a %s group', groupProtocol => {
  const group = unique(`test-${groupProtocol}`);

  it('shows members, partitions and lag while it runs', async () => {
    const consumer = await startConsumer(group, topic, { groupProtocol });
    try {
      const running = await eventually(async () => {
        const g = await describeGroup(group).catch(() => undefined);
        return g?.state === 'Stable' && g.offsets.length === 2 && g.total_lag === 0 && g;
      });
      expect(running).toMatchObject({ type: groupProtocol, members: [{ client_id: `${group}-client` }] });
      expect(running.members[0].partitions).toEqual([{ topic, partitions: [0, 1] }]);
      const { groups } = await gateway.ok(admin, 'kafka_list_groups', { contains: group });
      expect(groups).toEqual([{ group, type: groupProtocol, state: 'Stable', lag: 0, topics: [topic] }]);
      // Kafka would overwrite the change, so the gateway refuses while members are connected.
      const busy = await gateway.refused(admin, 'kafka_alter_group_offsets', {
        group,
        topic,
        to: 'earliest',
      });
      expect(busy).toMatchObject({ code: 'precondition_failed' });
      expect(busy.message).toContain('1 active member');
      expect((await gateway.refused(admin, 'kafka_delete_group', { group })).code).toBe(
        'precondition_failed',
      );
    } finally {
      await consumer.stop();
    }
  });

  it('is reset after it stopped, by position, shift, time and exact offsets', async () => {
    await eventually(async () => (await describeGroup(group)).members.length === 0);
    const reset = async (input: object) => {
      const reply = await gateway.approved(admin, 'kafka_alter_group_offsets', { group, topic, ...input });
      expect(reply.status).toBe('verified');
      return reply;
    };
    const first = await reset({ to: 'earliest' });
    expect(first.plan!.warnings![0]).toBe('20 records will be processed again.');
    expect(first.plan!.rollback!.arguments).toEqual({ group, topic, offsets: { '0': '10', '1': '10' } });
    expect((await describeGroup(group)).diagnosis[0]).toContain('Nothing is consuming');
    expect((await describeGroup(group)).total_lag).toBe(20);
    await reset({ to: '+3' });
    expect((await describeGroup(group)).total_lag).toBe(14);
    const outside = await reset({ to: '-100', partitions: [0] });
    expect(outside.plan!.warnings![0]).toContain('outside 0 to 10');
    await reset({ to: new Date(Date.now() + 3_600_000).toISOString() });
    expect((await describeGroup(group)).total_lag).toBe(0);
    await reset(first.plan!.rollback!.arguments);
    const skip = await gateway.ok(admin, 'kafka_alter_group_offsets', {
      group,
      topic,
      to: '4',
      dry_run: true,
    });
    expect(skip.plan.changes[0]).toEqual({ what: 'partition 0', before: '10', after: '4' });
  });

  it('forgets offsets and is deleted', async () => {
    const gone = await gateway.approved(admin, 'kafka_delete_group_offsets', { group, topic });
    expect(gone.status).toBe('verified');
    const { groups } = await gateway.ok(admin, 'kafka_list_groups', { contains: group });
    if (groups.length)
      expect((await gateway.approved(admin, 'kafka_delete_group', { group })).status).toBe('verified');
    expect((await gateway.ok(admin, 'kafka_list_groups', { contains: group })).groups).toEqual([]);
  });
});

it('removes a static member', async () => {
  const group = unique('test-static');
  const consumer = await startConsumer(group, topic, { groupInstanceId: 'pod-1' });
  try {
    await eventually(
      async () => (await describeGroup(group).catch(() => undefined))?.members[0]?.instance_id === 'pod-1',
    );
    const removed = await gateway.ok(admin, 'kafka_remove_group_members', { group, members: ['pod-1'] });
    expect(removed).toMatchObject({
      status: 'verified',
      plan: { changes: [{ what: 'pod-1', after: null }] },
    });
    expect(
      (await gateway.refused(admin, 'kafka_remove_group_members', { group, members: ['nobody'] })).code,
    ).toBe('not_found_or_denied');
  } finally {
    await consumer.stop();
  }
});

it('prepares where a group starts that does not exist yet', async () => {
  const group = unique('test-new');
  const input = { group, topic, offsets: { '0': '4', '1': '6' } };
  const { plan } = await gateway.ok(admin, 'kafka_alter_group_offsets', { ...input, dry_run: true });
  expect(plan.changes[0]).toEqual({ what: 'partition 0', before: null, after: '4' });
  expect(plan.warnings[0]).toContain('does not exist yet');
  expect(plan.rollback).toEqual({
    tool: 'kafka_delete_group',
    arguments: { group },
    needs_approval: true,
  });
  expect((await gateway.approved(admin, 'kafka_alter_group_offsets', input)).status).toBe('verified');
  expect(await describeGroup(group)).toMatchObject({ state: 'Empty', total_lag: 10 });
  await gateway.approved(admin, 'kafka_delete_group', { group });
});

describe('a group that reads several topics', () => {
  const group = unique('test-many');
  const second = unique('test.groups-second');
  beforeAll(async () => {
    await gateway.ok(admin, 'kafka_create_topic', { topic: second, partitions: 1 });
    await gateway.ok(admin, 'kafka_produce_records', {
      topic: second,
      records: [{ value: 'a' }, { value: 'b' }],
    });
    for (const name of [topic, second])
      await gateway.approved(admin, 'kafka_alter_group_offsets', { group, topic: name, to: 'latest' });
  });
  afterAll(async () => {
    await gateway.approved(admin, 'kafka_delete_group', { group });
    await gateway.approved(admin, 'kafka_delete_topic', { topic: second });
  });

  it('goes back in all of them with one call, and one call undoes it', async () => {
    const input = { group, to: 'earliest' };
    const moved = await gateway.approved(admin, 'kafka_alter_group_offsets', input);
    expect(moved.status).toBe('verified');
    expect(moved.plan!.changes).toEqual(
      [
        { what: `${topic}/0`, before: '10', after: '0' },
        { what: `${topic}/1`, before: '10', after: '0' },
        { what: `${second}/0`, before: '2', after: '0' },
      ].sort((a, b) => (a.what < b.what ? -1 : 1)),
    );
    const { tool, arguments: undo } = moved.plan!.rollback!;
    expect(tool).toBe('kafka_alter_group_offsets');
    expect(undo).toEqual({
      group,
      offsets: { [`${topic}/0`]: '10', [`${topic}/1`]: '10', [`${second}/0`]: '2' },
    });
    expect((await gateway.approved(admin, tool, undo)).status).toBe('verified');
    expect((await describeGroup(group)).total_lag).toBe(0);
  });

  it('is told since when it is behind, by the oldest record that waits', async () => {
    await gateway.approved(admin, 'kafka_alter_group_offsets', { group, offsets: { [`${second}/0`]: '1' } });
    const view = await describeGroup(group);
    const { records } = await gateway.ok(admin, 'kafka_read_records', { topic: second, from: '1', limit: 1 });
    expect(view.behind_since).toBe(records[0].time);
    expect(view.diagnosis.join(' ')).toContain(`oldest record that waits was written at ${records[0].time}`);
    expect(view.offsets.find((o: any) => o.topic === second)).toMatchObject({
      lag: 1,
      waiting_since: records[0].time,
    });
  });

  it('is told when the records it waits for are deleted already', async () => {
    await gateway.approved(admin, 'kafka_alter_group_offsets', { group, topic: second, to: 'earliest' });
    await gateway.approved(admin, 'kafka_delete_records', { topic: second, before: '1', partitions: [0] });
    expect((await describeGroup(group)).diagnosis.join(' ')).toContain(`${second}/0 are already deleted`);
  });

  it('refuses the whole call when one of the topics may not be seen', async () => {
    const half = gateway.caller('Half', [
      allow(['groups.*'], ['group:*']),
      allow(['topics.read'], [`topic:${topic}`]),
    ]);
    const error = await gateway.refused(half, 'kafka_alter_group_offsets', { group, to: 'latest' });
    expect(error.message).toContain('1 topic that you may not see');
  });
});

describe('transactions', () => {
  it('lists, describes and fences an open transaction', async () => {
    const writer = gateway.pool.kafka(gateway.pool.clusters[0]!, 'operator');
    const { id, producerId } = await openTransaction(writer, topic, 'open');
    const { transactions } = await gateway.ok(admin, 'kafka_list_transactions', {
      contains: id,
      states: ['Ongoing'],
    });
    expect(transactions).toEqual([{ id, state: 'Ongoing', producer_id: Number(producerId) }]);
    const described = await gateway.ok(admin, 'kafka_describe_transactions', { ids: [id] });
    expect(described.transactions[0]).toMatchObject({
      state: 'Ongoing',
      partitions: [{ topic, partitions: [0] }],
    });
    const producers = await gateway.ok(admin, 'kafka_describe_producers', { topic });
    const producer = producers.partitions[0].producers.find(
      (p: { producer_id: number }) => p.producer_id === Number(producerId),
    );
    expect(producer.open_transaction_from).toBeGreaterThanOrEqual(10);
    const aborted = await gateway.approved(admin, 'kafka_abort_transaction', { id });
    expect(aborted).toMatchObject({
      status: 'verified',
      plan: { losses: ['Uncommitted records in 1 partition.'] },
    });
  });

  it('writes no abort marker by hand while a coordinator still knows the transaction', async () => {
    const writer = gateway.pool.kafka(gateway.pool.clusters[0]!, 'operator');
    const { id, producerId } = await openTransaction(writer, topic, 'not hanging');
    const input = { topic, partition: 0, producer_id: String(producerId) };
    const refused = await gateway.refused(admin, 'kafka_abort_hanging_transaction', input);
    expect(refused).toMatchObject({
      message: expect.stringContaining('still knows'),
      next: { tool: 'kafka_abort_transaction', arguments: { id } },
    });
    expect(
      await gateway.ok(admin, 'kafka_find_hanging_transactions', { topics: [topic], min_age_seconds: 0 }),
    ).toMatchObject({ hanging: [], still_known_to_a_coordinator: 1, topics_searched: 1 });
    await gateway.approved(admin, 'kafka_abort_transaction', { id });
    expect((await gateway.refused(admin, 'kafka_abort_hanging_transaction', input)).message).toContain(
      'no open transaction',
    );
  });
});
