import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { topic as describeTopic } from '../../src/ops/shared.ts';
import { allow, type TestGateway, testGateway, unique } from '../support/harness.ts';

let gateway: TestGateway;
let admin: Caller;
const name = unique('test.topics');

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
});
afterAll(async () => {
  await gateway.approved(admin, 'kafka_delete_topic', { topic: name }).catch(() => {});
  await gateway.close();
});

describe('cluster', () => {
  it('describes brokers, quorum, features and APIs', async () => {
    const cluster = await gateway.ok(admin, 'kafka_describe_cluster', { include_apis: true });
    expect(cluster.brokers.map((b: { id: number }) => b.id)).toEqual([1, 2, 3]);
    expect(cluster.quorum.voters).toHaveLength(3);
    expect(
      cluster.features.find((f: { name: string }) => f.name === 'metadata.version').level,
    ).toBeGreaterThan(20);
    expect(cluster.apis.length).toBeGreaterThan(60);
  });

  it('reports a healthy cluster as healthy', async () => {
    const health = await gateway.ok(admin, 'kafka_check_health');
    expect(health).toMatchObject({ status: 'healthy', problems: [], brokers: { up: [1, 2, 3], down: [] } });
  });

  it('names feature levels the way releases are named, and shows every disk', async () => {
    const { features } = await gateway.ok(admin, 'kafka_describe_cluster');
    const { release } = features.find((f: { name: string }) => f.name === 'metadata.version');
    expect(release).toMatch(/^4\.\d-IV\d$/);
    const { disks } = await gateway.ok(admin, 'kafka_check_health');
    expect(disks.map((d: { broker: number }) => d.broker).sort()).toEqual([1, 2, 3]);
    for (const disk of disks) expect(disk).toMatchObject({ online: true, free_percent: expect.any(Number) });
  });

  it('shows every replica of one topic', async () => {
    const { brokers } = await gateway.ok(admin, 'kafka_describe_log_dirs', { topic: 'orders.created' });
    const replicas = brokers.flatMap((b: any) => b.directories.flatMap((d: any) => d.replicas));
    const { topics } = await gateway.ok(admin, 'kafka_describe_topics', { topics: ['orders.created'] });
    const expected = topics[0].partitions.reduce((n: number, p: any) => n + p.replicas.length, 0);
    expect(replicas).toHaveLength(expected);
    expect(replicas[0]).toMatchObject({ bytes: expect.any(Number), behind: 0 });
  });

  it('shows disk use per broker', async () => {
    const { brokers } = await gateway.ok(admin, 'kafka_describe_log_dirs', { brokers: [1], top: 3 });
    expect(brokers).toHaveLength(1);
    expect(brokers[0].directories[0]).toMatchObject({ online: true, path: '/var/lib/kafka/data' });
    expect(brokers[0].directories[0].largest_topics).toHaveLength(3);
  });
});

describe('topic life cycle', () => {
  it('validates with the broker without creating anything', async () => {
    const plan = await gateway.ok(admin, 'kafka_create_topic', {
      topic: name,
      partitions: 3,
      replication: 3,
      dry_run: true,
    });
    expect(plan).toMatchObject({ status: 'dry_run', plan: { validated_by: 'broker' } });
    expect((await gateway.refused(admin, 'kafka_describe_topics', { topics: [name] })).code).toBe(
      'not_found_or_denied',
    );
    const bad = await gateway.refused(admin, 'kafka_create_topic', {
      topic: name,
      replication: 9,
      dry_run: true,
    });
    expect(bad.message).toContain('INVALID_REPLICATION_FACTOR');
  });

  it('creates and describes a topic', async () => {
    const created = await gateway.ok(admin, 'kafka_create_topic', {
      topic: name,
      partitions: 3,
      replication: 3,
      settings: { 'retention.ms': '3600000' },
    });
    expect(created.status).toBe('verified');
    const { topics } = await gateway.ok(admin, 'kafka_describe_topics', {
      topics: [name],
      include_groups: true,
    });
    expect(topics[0]).toMatchObject({
      name,
      approximate_records: 0,
      changed_settings: { 'retention.ms': '3600000' },
      groups: [],
      groups_complete: true,
    });
    expect(topics[0].partitions).toHaveLength(3);
    expect(topics[0].partitions[0].in_sync).toHaveLength(3);
    expect((await gateway.refused(admin, 'kafka_create_topic', { topic: name })).code).toBe('conflict');
  });

  it('changes settings, names the risk and undoes the change with its rollback', async () => {
    const changed = await gateway.ok(admin, 'kafka_alter_topic_configs', {
      topic: name,
      set: { 'retention.ms': '60000', 'min.insync.replicas': '3' },
    });
    expect(changed.status).toBe('verified');
    // The topic is empty, so a shorter retention loses nothing.
    expect(changed.plan.losses ?? []).toEqual([]);
    expect(changed.plan.warnings).toEqual([
      expect.stringContaining('The topic is empty'),
      expect.stringContaining('one stopped broker blocks writes'),
    ]);
    const { tool, arguments: back } = changed.plan.rollback;
    expect(back).toEqual({ topic: name, set: { 'retention.ms': '3600000' }, reset: ['min.insync.replicas'] });
    expect((await gateway.ok(admin, tool, back)).status).toBe('verified');
    const { settings } = await gateway.ok(admin, 'kafka_describe_configs', { type: 'topic', name });
    expect(settings.find((s: { name: string }) => s.name === 'retention.ms')).toMatchObject({
      value: '3600000',
      source: 'topic',
    });
    expect(settings.find((s: { name: string }) => s.name === 'min.insync.replicas').source).not.toBe('topic');
  });

  it('adds partitions but never removes them', async () => {
    expect((await gateway.ok(admin, 'kafka_add_partitions', { topic: name, total: 4 })).status).toBe(
      'verified',
    );
    expect((await gateway.refused(admin, 'kafka_add_partitions', { topic: name, total: 2 })).code).toBe(
      'precondition_failed',
    );
  });

  it('moves partitions between brokers and elects the preferred leader', async () => {
    const { topics } = await gateway.ok(admin, 'kafka_describe_topics', { topics: [name] });
    const [first] = topics[0].partitions;
    const replicas = [...first.replicas.slice(1), first.replicas[0]];
    const moved = await gateway.approved(admin, 'kafka_reassign_partitions', {
      topic: name,
      replicas: { '0': replicas },
    });
    expect(moved.status).toBe('verified');
    expect((await gateway.ok(admin, 'kafka_list_reassignments')).reassignments).toEqual([]);
    const elected = await gateway.ok(admin, 'kafka_elect_leaders', { topic: name, partitions: [0] });
    expect(elected.status).toBe('verified');
    const after = await gateway.ok(admin, 'kafka_describe_topics', { topics: [name] });
    expect(after.topics[0].partitions[0]).toMatchObject({ leader: replicas[0], replicas });
    expect(
      (await gateway.refused(admin, 'kafka_elect_leaders', { topic: name, type: 'unclean' })).message,
    ).toContain('only do harm');
  });

  it('empties a broker of one topic, and says how to undo it', async () => {
    const drained = unique('test.drain');
    const before = { 0: [1, 2], 1: [2, 3], 2: [3, 1] };
    await gateway.ok(admin, 'kafka_create_topic', { topic: drained, assignment: Object.values(before) });
    const input = { topic: drained, drain: [1] };
    const moved = await gateway.approved(admin, 'kafka_reassign_partitions', input);
    expect(moved).toMatchObject({
      status: 'verified',
      plan: {
        title: 'Move 2 partitions off broker 1',
        changes: [
          { what: 'partition 0', before: '1, 2', after: '3, 2' },
          { what: 'partition 2', before: '3, 1', after: '3, 2' },
        ],
        rollback: { arguments: { topic: drained, replicas: { '0': [1, 2], '2': [3, 1] } } },
      },
    });
    const again = await gateway.refused(admin, 'kafka_reassign_partitions', input);
    expect(again.message).toContain('holds nothing');
    await gateway.approved(admin, 'kafka_delete_topic', { topic: drained });
  });

  it('refuses to empty a broker when there is no room for the copies, or a topic is out of reach', async () => {
    const full = await gateway.refused(admin, 'kafka_reassign_partitions', { drain: [1] });
    expect(full.message).toContain('not enough other brokers');
    const few = gateway.caller('Few', [allow(['topics.*'], ['topic:test.*'])]);
    const own = unique('test.drain-own');
    await gateway.ok(admin, 'kafka_create_topic', { topic: own, assignment: [[1]] });
    const denied = await gateway.refused(few, 'kafka_reassign_partitions', {
      topic: 'orders.created',
      drain: [1],
    });
    expect(denied.code).toBe('denied');
    expect(
      (await gateway.ok(few, 'kafka_reassign_partitions', { topic: own, drain: [1], dry_run: true })).status,
    ).toBe('dry_run');
    await gateway.approved(admin, 'kafka_delete_topic', { topic: own });
  });

  it('takes exactly one of the ways to move partitions', async () => {
    const both = await gateway.refused(admin, 'kafka_reassign_partitions', {
      topic: name,
      drain: [1],
      cancel: [0],
    });
    expect(both.message).toContain('exactly one of');
  });

  it('refuses reassignments that would silently change durability', async () => {
    const error = await gateway.refused(admin, 'kafka_reassign_partitions', {
      topic: name,
      replicas: { '0': [1] },
    });
    expect(error.message).toContain('allow_replication_change');
    const cancel = await gateway.refused(admin, 'kafka_reassign_partitions', { topic: name, cancel: [0] });
    expect(cancel.message).toContain('not being moved');
  });

  it('moves a replica to a log directory of its broker', async () => {
    const input = { broker: 1, topic: name, partitions: [0] };
    expect(
      (await gateway.ok(admin, 'kafka_move_log_dirs', { ...input, path: '/var/lib/kafka/data' })).status,
    ).toBe('verified');
    expect((await gateway.refused(admin, 'kafka_move_log_dirs', { ...input, path: '/tmp' })).code).toBe(
      'precondition_failed',
    );
  });

  /** When record 100 of a partition was written. A time from the data works however old the data is. */
  const halfway = async () => {
    const { records } = await gateway.ok(admin, 'kafka_read_records', {
      topic: 'orders.created',
      partitions: [0],
      from: '100',
      limit: 1,
    });
    return Date.parse(records[0].time);
  };

  it('counts what a shorter retention deletes, and names who has not read it', async () => {
    const plan = async (topic: string, ms: number) =>
      (
        await gateway.ok(admin, 'kafka_alter_topic_configs', {
          topic,
          set: { 'retention.ms': String(ms) },
          dry_run: true,
        })
      ).plan;
    const cut = await halfway();
    const half = await plan('orders.created', Date.now() - cut);
    const [, old] = /^About ([\d,]+) records of 1,200/.exec(half.losses[0])!;
    const { partitions } = await gateway.ok(admin, 'kafka_get_offsets', {
      topic: 'orders.created',
      at: new Date(cut).toISOString(),
    });
    const kept = partitions.reduce((n: number, p: { offset: number }) => n + p.offset, 0);
    expect(Math.abs(Number(old!.replace(',', '')) - kept)).toBeLessThan(5);
    const hour = await plan('orders.created', 3_600_000);
    expect(hour.warnings.join(' ')).toMatch(/billing-service has not read \d+ records of them yet/);
  });

  it('finds offsets by position, time and leader epoch', async () => {
    const at = async (input: object) =>
      (await gateway.ok(admin, 'kafka_get_offsets', { topic: 'orders.created', ...input })).partitions;
    const latest = await at({ at: 'latest' });
    const middle = await at({ at: new Date(await halfway()).toISOString() });
    expect(middle[0].offset).toBe(100);
    expect(latest[0].offset).toBeGreaterThan(100);
    expect((await at({ at: 'earliest' }))[0].offset).toBe(0);
    expect((await at({ at: 'max_timestamp' }))[0].time).toMatch(/^20/);
    expect((await at({ at: 'earliest_local' }))[0].offset).toBe(0);
    expect((await at({ at: '2099-01-01T00:00:00Z' }))[0].offset).toBeNull();
    const { topics } = await gateway.ok(admin, 'kafka_describe_topics', { topics: ['orders.created'] });
    const { leader_epoch } = topics[0].partitions[0];
    expect((await at({ leader_epoch }))[0]).toMatchObject({
      epoch: leader_epoch,
      end_offset: latest[0].offset,
    });
  });

  it('lists page by page with a cursor that only works for its owner', async () => {
    const first = await gateway.ok(admin, 'kafka_list_topics', { limit: 2 });
    expect(first.topics).toHaveLength(2);
    const second = await gateway.ok(admin, 'kafka_list_topics', { limit: 2, cursor: first.next_cursor });
    expect(second.topics[0].name > first.topics[1].name).toBe(true);
    const other = gateway.caller('Other', [allow(['topics.read'])]);
    expect((await gateway.refused(other, 'kafka_list_topics', { cursor: first.next_cursor })).code).toBe(
      'invalid_arguments',
    );
  });

  it('deletes exactly the topic that was approved, not a namesake', async () => {
    const doomed = unique('test.doomed');
    await gateway.ok(admin, 'kafka_create_topic', { topic: doomed, partitions: 1 });
    const asked = await gateway.ok(admin, 'kafka_delete_topic', { topic: doomed });
    expect(asked).toMatchObject({
      status: 'approval_required',
      plan: { type_to_confirm: doomed, irreversible: true },
    });
    gateway.changes.decide(asked.change_request.id, true, gateway.approver.principal.id, undefined);
    // Somebody else deletes and creates it again while the approval is open.
    const other = gateway.caller('Second Admin', [allow(['*'])]);
    await gateway.approved(other, 'kafka_delete_topic', { topic: doomed });
    await gateway.ok(other, 'kafka_create_topic', { topic: doomed, partitions: 1 });
    const error = await gateway.refused(admin, 'kafka_delete_topic', { topic: doomed });
    expect(error).toMatchObject({ code: 'precondition_failed' });
    expect(gateway.changes.get(asked.change_request.id)!.status).toBe('void');
    expect((await gateway.approved(admin, 'kafka_delete_topic', { topic: doomed })).status).toBe('verified');
  });

  it('never touches internal topics', async () => {
    const internal = await gateway.refused(
      gateway.caller('Internals', [allow(['*'], ['topic:__*', 'topic:*'])]),
      'kafka_delete_topic',
      { topic: '__consumer_offsets' },
    );
    expect(internal.message).toContain('internal to Kafka');
    expect((await gateway.refused(admin, 'kafka_delete_topic', { topic: '__consumer_offsets' })).code).toBe(
      'denied',
    );
  });
});

describe('settings', () => {
  it('changes and restores broker, logger, group and client-metrics settings', async () => {
    const change = async (input: object) => {
      const reply = await gateway.approved(admin, 'kafka_alter_cluster_configs', input);
      expect(reply.status).toBe('verified');
      expect(
        (await gateway.approved(admin, 'kafka_alter_cluster_configs', reply.plan!.rollback!.arguments))
          .status,
      ).toBe('verified');
    };
    const id = unique('metrics');
    await change({ type: 'broker', name: '2', set: { 'log.cleaner.backoff.ms': '15001' } });
    await change({ type: 'broker', name: '', set: { 'log.cleaner.backoff.ms': '15002' } });
    await change({ type: 'broker_logger', name: '1', set: { 'kafka.request.logger': 'ERROR' } });
    await change({ type: 'group', name: id, set: { 'consumer.session.timeout.ms': '50000' } });
    await gateway.ok(admin, 'kafka_alter_cluster_configs', {
      type: 'client_metrics',
      name: id,
      set: { 'interval.ms': '60000' },
    });
    const listed = await gateway.ok(admin, 'kafka_describe_configs', { type: 'client_metrics' });
    expect(listed.configured).toContain(id);
    await gateway.ok(admin, 'kafka_alter_cluster_configs', {
      type: 'client_metrics',
      name: id,
      reset: ['interval.ms'],
    });
  });

  it('refuses settings that decide who may connect', async () => {
    for (const key of [
      'ssl.client.auth',
      'listener.name.host.ssl.keystore.location',
      'super.users',
      'sasl.enabled.mechanisms',
    ]) {
      const error = await gateway.refused(admin, 'kafka_alter_cluster_configs', {
        type: 'broker',
        name: '',
        set: { [key]: 'x' },
      });
      expect(error.code, key).toBe('denied');
    }
  });

  it('never shows sensitive values', async () => {
    const { settings } = await gateway.ok(admin, 'kafka_describe_configs', {
      type: 'broker',
      name: '1',
      all: true,
    });
    const secret = settings.find((s: { name: string }) => s.name === 'delegation.token.secret.key');
    expect(secret).toMatchObject({ value: null, sensitive: true });
  });
});

describe('settings that delete records', () => {
  const HOUR = 3_600_000;
  const YEARS = 3 * 365 * 24 * HOUR;
  const old = unique('test.old');
  const compacted = unique('test.compacted');
  const waiting = unique('test.waiting');

  const write = async (topic: string, age: number, records = 10) => {
    const writer = gateway.pool.kafka(gateway.pool.clusters[0]!, 'operator');
    const { leaderId: node } = (await describeTopic(writer, topic)).partitions[0]!;
    const batch = Array.from({ length: records }, (_, i) => ({
      topic,
      partition: 0,
      key: Buffer.from(`k${i}`),
      value: Buffer.from('x'.repeat(100)),
      timestamp: BigInt(Date.now() - age),
    }));
    await writer.call('Produce', [-1, 5_000, batch, { compression: 'none' }], {
      node,
      operation: 'writing old records',
    });
  };
  const create = (topic: string, settings: Record<string, string>) =>
    gateway.ok(admin, 'kafka_create_topic', { topic, partitions: 1, settings });
  const planned = (topic: string, change: object) =>
    gateway.ok(admin, 'kafka_alter_topic_configs', { topic, ...change, dry_run: true });

  beforeAll(async () => {
    await Promise.all([
      create(old, { 'retention.ms': '-1' }),
      create(compacted, { 'cleanup.policy': 'compact', 'retention.bytes': '5000', 'segment.ms': '60000' }),
      create(waiting, { 'retention.ms': '-1' }),
    ]);
    await Promise.all([write(old, YEARS), write(compacted, YEARS)]);
  });
  afterAll(async () => {
    for (const topic of [old, compacted, waiting])
      await gateway.approved(admin, 'kafka_delete_topic', { topic }).catch(() => {});
  });

  it('needs a second person even when the role asks for nothing', async () => {
    const change = { topic: old, set: { 'retention.ms': String(24 * HOUR) } };
    const asked = await gateway.ok(admin, 'kafka_alter_topic_configs', change);
    expect(asked).toMatchObject({ status: 'approval_required', requires: 'approval' });
    expect(asked.plan.losses).toEqual([expect.stringMatching(/^About 10 records of 10/)]);
    const { settings } = await gateway.ok(admin, 'kafka_describe_configs', { type: 'topic', name: old });
    expect(settings.find((s: { name: string }) => s.name === 'retention.ms').value).toBe('-1');
    // Keeping records longer than the oldest one loses nothing.
    expect(await planned(old, { set: { 'retention.ms': String(2 * YEARS) } })).toMatchObject({
      requires: 'none',
      plan: { losses: [], warnings: [expect.stringContaining('No record is older')] },
    });
  });

  it('counts what goes when a setting falls back to the cluster default', async () => {
    const { plan, requires } = await planned(old, { reset: ['retention.ms'] });
    expect(requires).toBe('approval');
    expect(plan.changes[0]).toMatchObject({ before: '-1', after: `${7 * 24 * HOUR} (cluster default)` });
    expect(plan.losses).toEqual([expect.stringMatching(/^About 10 records of 10/)]);
  });

  it('asks nobody when the cluster default keeps as much or more', async () => {
    const { plan, requires } = await planned(compacted, { reset: ['retention.bytes', 'segment.ms'] });
    expect(requires).toBe('none');
    expect(plan.losses).toEqual([]);
    expect(plan.changes.map((c: { after: string }) => c.after)).toEqual([
      '-1 (cluster default)',
      `${7 * 24 * HOUR} (cluster default)`,
    ]);
  });

  it('counts what goes when a compacted topic starts to delete', async () => {
    const { plan, requires } = await planned(compacted, { set: { 'cleanup.policy': 'delete' } });
    expect(requires).toBe('approval');
    expect(plan.losses).toEqual([expect.stringMatching(/^About 10 records of 10/)]);
    expect((await planned(old, { set: { 'cleanup.policy': 'compact' } })).plan.losses).toEqual([
      expect.stringContaining('Compaction keeps only the newest record'),
    ]);
  });

  it('compares a size limit with what the partitions hold', async () => {
    const small = await planned(old, { set: { 'retention.bytes': '100' } });
    expect(small.requires).toBe('approval');
    expect(small.plan.losses).toEqual([
      expect.stringMatching(/^Up to [\d,]+ bytes of records beyond the new retention\.bytes/),
    ]);
    expect(await planned(old, { set: { 'retention.bytes': '1000000000' } })).toMatchObject({
      requires: 'none',
      plan: { losses: [], warnings: [expect.stringContaining('No partition is larger')] },
    });
  });

  it('does not let an earlier confirmation cover a loss that came later', async () => {
    const dev = gateway.caller('Confirming Developer', [allow(['topics.*'], ['*'], { requires: 'confirm' })]);
    const change = { topic: waiting, set: { 'retention.ms': String(HOUR) } };
    const first = await gateway.ok(dev, 'kafka_alter_topic_configs', change);
    expect(first).toMatchObject({ status: 'confirmation_required', plan: { losses: [] } });
    gateway.changes.decide(first.change_request.id, true, dev.principal.id, undefined);
    await write(waiting, YEARS);
    const second = await gateway.ok(dev, 'kafka_alter_topic_configs', change);
    expect(second.status).toBe('approval_required');
    expect(second.change_request.id).not.toBe(first.change_request.id);
    expect(gateway.changes.get(first.change_request.id)!.status).toBe('void');
  });
});
