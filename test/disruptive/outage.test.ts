import { execFile } from 'node:child_process';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { type Stage, stage, type Tool } from '../support/cast.ts';
import { allow, eventually, type TestGateway, testGateway, unique } from '../support/harness.ts';

/** One of three brokers stops while Deniz is on call. Deniz only has the gateway to find out. */
const compose = (...args: string[]) =>
  promisify(execFile)('docker', ['compose', ...args], { cwd: resolve(import.meta.dirname, '../..') });
const topic = 'orders.created';

let s: Stage;
let deniz: Tool;
/** Runs what the last test needs, with a role that may do everything. */
let gateway: TestGateway;
let admin: Caller;
const busy = unique('test.outage');
/** Enough groups to have some on every coordinator. */
const groups = Array.from({ length: 12 }, (_, i) => `${unique('test-outage')}-${i}`);
const PARTITIONS = 6;

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*']), allow(['*'], ['topic:__consumer_offsets'])]);
  s = await stage();
  deniz = await s.via('deniz');
  await eventually(async () => (await deniz('kafka_check_health')).status === 'healthy', 60_000);
  await gateway.ok(admin, 'kafka_create_topic', {
    topic: busy,
    partitions: PARTITIONS,
    replication: 3,
  });
  await Promise.all(
    groups.map(group =>
      gateway.approved(admin, 'kafka_alter_group_offsets', { group, topic: busy, to: 'earliest' }),
    ),
  );
}, 90_000);
afterAll(async () => {
  await compose('up', '-d', '--no-deps', '--wait', 'kafka-3');
  await Promise.all(groups.map(group => gateway.approved(admin, 'kafka_delete_group', { group })));
  await gateway.approved(admin, 'kafka_delete_topic', { topic: busy });
  await Promise.all([gateway.close(), s.close()]);
}, 60_000);

describe('one broker stops', () => {
  it('is named, together with what it affects, while everything else keeps working', async () => {
    await compose('stop', 'kafka-3');
    const health = await eventually(async () => {
      const now = await deniz('kafka_check_health');
      return now.brokers.down.includes(3) && now.under_replicated.count > 0 && now;
    }, 60_000);
    expect(health.status).toBe('degraded');
    expect(health.problems[0]).toBe('Broker 3 is not answering.');
    expect(health.leaderless.count).toBe(0);
    // Topics with three copies and a minimum of two have none to spare now.
    expect(health.at_min_isr.count).toBeGreaterThan(0);
    expect(health.below_min_isr.count).toBe(0);
    expect(health.problems.join(' ')).toContain('one more lost replica blocks producers');
    const affected = health.under_replicated.partitions.filter((p: any) => p.topic === topic);
    expect(affected.length).toBeGreaterThan(0);
    for (const partition of affected) expect(partition.in_sync).not.toContain(3);

    const { records } = await deniz('kafka_read_records', { topic, limit: 5 });
    expect(records).toHaveLength(5);
    const lag = await deniz('kafka_describe_groups', { groups: ['billing-service'] });
    expect(lag.groups[0].total_lag).toBeGreaterThan(0);
  });

  it('is healthy again once the broker is back', async () => {
    await compose('start', 'kafka-3');
    const health = await eventually(async () => {
      const now = await deniz('kafka_check_health');
      return now.status === 'healthy' && now;
    }, 80_000);
    // The spare node may be there or not.
    expect(health.brokers).toMatchObject({ up: expect.arrayContaining([1, 2, 3]), down: [] });
  });

  it('gives complete answers and loses no write while the broker takes its partitions back', async () => {
    let done = false;
    let answers = 0;
    let sent = 0;
    const until = async (work: () => Promise<void>) => {
      while (!done) await work();
    };
    const work = Promise.all([
      ...groups.map(group =>
        until(async () => {
          const { groups: found } = await gateway.ok(admin, 'kafka_describe_groups', { groups: [group] });
          expect([group, found[0].offsets.length]).toEqual([group, PARTITIONS]);
          answers++;
        }),
      ),
      until(async () => {
        await gateway.ok(admin, 'kafka_describe_producers', { topic: busy });
        await gateway.ok(admin, 'kafka_read_records', { topic: busy, from: 'oldest', limit: 50 });
      }),
      until(async () => {
        const records = Array.from({ length: PARTITIONS }, (_, partition) => ({
          partition,
          value: { n: sent + partition },
        }));
        await gateway.ok(admin, 'kafka_produce_records', { topic: busy, records });
        sent += PARTITIONS;
      }),
    ]);
    const away = async () => (await gateway.ok(admin, 'kafka_check_health')).not_on_preferred_leader.count;
    try {
      const before = await away();
      for (const topic of ['__consumer_offsets', busy]) {
        await gateway.ok(admin, 'kafka_elect_leaders', { topic });
      }
      expect(await away()).toBeLessThan(before);
      await new Promise(resolve => setTimeout(resolve, 2_000));
    } finally {
      done = true;
    }
    await work;
    expect(answers).toBeGreaterThan(50);

    // The rest of the cluster, with one call.
    expect((await gateway.ok(admin, 'kafka_elect_leaders')).status).toBe('verified');
    await eventually(async () => {
      const { not_on_preferred_leader: left } = await gateway.ok(admin, 'kafka_check_health');
      // Internal topics are out of reach for a role that does not name them.
      return left.partitions.length === 0;
    });

    const seen: number[] = [];
    let cursor: string | undefined;
    do {
      const page = await gateway.ok(admin, 'kafka_read_records', {
        topic: busy,
        ...(cursor ? { cursor } : { from: 'oldest' }),
        limit: 200,
      });
      seen.push(...page.records.map((r: any) => r.value.n));
      cursor = page.next_cursor;
    } while (cursor);
    expect(seen.length).toBe(sent);
    expect(new Set(seen).size).toBe(sent);
  });
});
