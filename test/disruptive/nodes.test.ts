import { execFile } from 'node:child_process';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { allow, eventually, type TestGateway, testGateway } from '../support/harness.ts';

/**
 * A fourth node joins the cluster, votes in the quorum, stops and is removed.
 * Runs alone: other tests would place replicas on the node that is about to leave.
 */
const NODE = 4;
const service = `kafka-${NODE}`;
const root = resolve(import.meta.dirname, '../..');
const compose = (...args: string[]) =>
  promisify(execFile)('docker', ['compose', '--profile', 'spare', ...args], { cwd: root });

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

  it('is reported when it stops, and can then be unregistered', async () => {
    const running = await gateway.refused(admin, 'kafka_unregister_node', { kind: 'broker', id: NODE });
    expect(running.message).toContain('is running');
    await compose('stop', service);
    await eventually(async () => (await node())?.state === 'down', 30_000);
    const health = await gateway.ok(admin, 'kafka_check_health');
    expect(health).toMatchObject({ status: 'degraded', brokers: { down: [NODE] } });
    expect(health.problems[0]).toBe(`Broker ${NODE} is not answering.`);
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
