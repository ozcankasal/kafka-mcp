import { execFile } from 'node:child_process';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { allow, eventually, type TestGateway, testGateway, unique } from '../support/harness.ts';

/**
 * A fourth node joins the cluster, votes in the quorum, stops and is removed.
 * Runs alone: other tests would place replicas on the node that is about to leave.
 */
const NODE = 4;
const service = `kafka-${NODE}`;
const root = resolve(import.meta.dirname, '../..');
const compose = (...args: string[]) =>
  promisify(execFile)('docker', ['compose', '--profile', 'spare', ...args], { cwd: root });

const topic = unique('test.nodes');
const single = unique('test.nodes-single');
let gateway: TestGateway;
let admin: Caller;
const cluster = () => gateway.ok(admin, 'kafka_describe_cluster');
const node = async () => (await cluster()).brokers.find((b: { id: number }) => b.id === NODE);

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
  await compose('up', '-d', '--no-deps', service);
  await eventually(async () => (await node())?.state === 'up', 60_000);
}, 90_000);
afterAll(async () => {
  for (const name of [topic, single])
    await gateway.approved(admin, 'kafka_delete_topic', { topic: name }).catch(() => {});
  await compose('stop', service);
  await gateway.close();
}, 60_000);

describe('a node that joins and leaves', () => {
  it('becomes a voter once it has caught up, and stops being one', async () => {
    const observer = await eventually(async () =>
      (await cluster()).quorum.observers.find(
        (o: { id: number; lag: number }) => o.id === NODE && o.lag < 100,
      ),
    );
    const voter = { id: NODE, directory_id: observer.directory_id };
    const added = await gateway.approved(admin, 'kafka_alter_quorum_voters', {
      change: 'add',
      ...voter,
      listeners: [{ name: 'CONTROLLER', host: service, port: 9093 }],
    });
    expect(added).toMatchObject({
      status: 'verified',
      plan: { changes: [{ before: '1, 2, 3', after: '1, 2, 3, 4' }] },
    });
    const votes = await gateway.refused(admin, 'kafka_unregister_node', { kind: 'controller', id: NODE });
    expect(votes.message).toContain('still votes');
    const removed = await gateway.approved(admin, 'kafka_alter_quorum_voters', {
      change: 'remove',
      ...voter,
    });
    expect(removed.status).toBe('verified');
    expect((await cluster()).quorum.voters.map((v: { id: number }) => v.id)).toEqual([1, 2, 3]);
  });

  it('gets partitions at a limited speed, and the limit goes away again', async () => {
    await gateway.ok(admin, 'kafka_create_topic', { topic, assignment: [[1, 2]] });
    await gateway.ok(admin, 'kafka_create_topic', { topic: single, assignment: [[NODE]] });
    const moved = await gateway.approved(admin, 'kafka_reassign_partitions', {
      topic,
      replicas: { '0': [1, NODE] },
      throttle: 10_000_000,
    });
    expect(moved.status).toBe('verified');
    expect(await gateway.ok(admin, 'kafka_list_reassignments')).toMatchObject({
      reassignments: [],
      throttle: null,
    });
    const settings = await gateway.ok(admin, 'kafka_describe_configs', { type: 'topic', name: topic });
    expect(JSON.stringify(settings)).not.toMatch(/throttled.replicas","value":"\*/);
  });

  it('has a throttle that somebody forgot reported and removed', async () => {
    await gateway.approved(admin, 'kafka_alter_cluster_configs', {
      type: 'broker',
      name: '1',
      set: { 'leader.replication.throttled.rate': '1000000' },
    });
    const left = await eventually(async () => {
      const now = await gateway.ok(admin, 'kafka_list_reassignments');
      return now.throttle && now;
    });
    expect(left.throttle.brokers).toEqual([{ broker: 1, bytes_per_second: 1_000_000 }]);
    expect(left.note).toContain('remove_throttle');
    const second = await gateway.refused(admin, 'kafka_reassign_partitions', {
      topic,
      replicas: { '0': [1, 2] },
      throttle: 10_000_000,
    });
    expect(second.message).toContain('a throttle already');
    const removed = await gateway.approved(admin, 'kafka_reassign_partitions', { remove_throttle: true });
    expect(removed.status).toBe('verified');
    expect((await gateway.ok(admin, 'kafka_list_reassignments')).throttle).toBeNull();
  });

  it('is reported when it stops, can be emptied although it is gone, and is then unregistered', async () => {
    const running = await gateway.refused(admin, 'kafka_unregister_node', { kind: 'broker', id: NODE });
    expect(running.message).toContain('is running');
    await compose('stop', service);
    await eventually(async () => (await node())?.state === 'down', 30_000);
    const health = await gateway.ok(admin, 'kafka_check_health');
    // Critical, because the only copy of one topic was there.
    expect(health).toMatchObject({
      status: 'critical',
      brokers: { down: [NODE] },
      leaderless: { partitions: [{ topic: single }] },
    });
    expect(health.problems[0]).toBe(`Broker ${NODE} is not answering.`);
    const holding = await gateway.refused(admin, 'kafka_unregister_node', { kind: 'broker', id: NODE });
    expect(holding.message).toContain(`drain: [${NODE}]`);
    // The only copy is on the broker that is gone. Nobody can move that.
    const lost = await gateway.refused(admin, 'kafka_reassign_partitions', { drain: [NODE] });
    expect(lost.message).toContain(`No replica of ${single}/0 is running`);
    await gateway.approved(admin, 'kafka_delete_topic', { topic: single });
    const emptied = await eventually(async () => {
      const reply = await gateway.pipeline.execute(admin, 'kafka_reassign_partitions', {
        drain: [NODE],
        dry_run: true,
      });
      return reply.ok && (reply.data as any).plan;
    });
    expect(emptied).toMatchObject({
      changes: [{ what: `${topic}/0`, before: `1, ${NODE}`, after: expect.stringMatching(/^1, [23]$/) }],
      warnings: expect.arrayContaining([expect.stringContaining(`Broker ${NODE} is down`)]),
    });
    expect((await gateway.approved(admin, 'kafka_reassign_partitions', { drain: [NODE] })).status).toBe(
      'verified',
    );
    const broker = await gateway.approved(admin, 'kafka_unregister_node', { kind: 'broker', id: NODE });
    expect(broker.status).toBe('verified');
    const controller = await gateway.approved(admin, 'kafka_unregister_node', {
      kind: 'controller',
      id: NODE,
    });
    expect(controller.status).toBe('accepted_pending');
    expect(await node()).toBeUndefined();
    expect((await gateway.ok(admin, 'kafka_check_health')).brokers).toEqual({ up: [1, 2, 3], down: [] });
    const again = await gateway.refused(admin, 'kafka_unregister_node', { kind: 'broker', id: NODE });
    expect(again.code).toBe('not_found_or_denied');
  });
});
