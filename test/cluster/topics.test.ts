import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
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
    expect(changed.plan.losses[0]).toContain('retention.ms');
    expect(changed.plan.warnings[0]).toContain('one stopped broker blocks writes');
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

  it('finds offsets by position, time and leader epoch', async () => {
    const at = async (input: object) =>
      (await gateway.ok(admin, 'kafka_get_offsets', { topic: 'orders.created', ...input })).partitions;
    const latest = await at({ at: 'latest' });
    const middle = await at({ at: new Date(Date.now() - 20 * 3_600_000).toISOString() });
    expect(middle[0].offset).toBeGreaterThan(0);
    expect(middle[0].offset).toBeLessThan(latest[0].offset);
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
