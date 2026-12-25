import { afterAll, beforeAll, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { allow, eventually, type TestGateway, testGateway } from '../support/harness.ts';

/** Needs the word-count service: docker compose --profile streams up */
const group = 'streams-word-count';
const input = 'streams-plaintext-input';
let gateway: TestGateway;
let admin: Caller;

beforeAll(() => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
});
afterAll(() => gateway.close());

it('shows the topology, tasks and lag of a Kafka Streams application', async () => {
  await gateway.ok(admin, 'kafka_produce_records', {
    topic: input,
    records: [{ value: 'all streams lead to kafka' }, { value: 'hello kafka streams' }],
  });
  const { groups } = await gateway.ok(admin, 'kafka_list_groups', { types: ['streams'] });
  expect(groups.map((g: { group: string }) => g.group)).toContain(group);
  const running = await eventually(async () => {
    const described = await gateway.ok(admin, 'kafka_describe_groups', { groups: [group] });
    const [g] = described.groups;
    return g.state === 'Stable' && g.offsets.length > 0 && g.total_lag === 0 && g;
    // A member that was killed keeps its tasks until its session ends after 45 seconds.
  }, 55_000);
  expect(running).toMatchObject({ type: 'streams', topology: [{ reads: [input] }, { repartitions: [] }] });
  const [split, count] = running.topology;
  expect(split.repartitions).toEqual(count.reads);
  expect(count.state).toHaveLength(1);
  const tasks = running.members.flatMap((m: { tasks: { active: string[] } }) => m.tasks.active);
  expect(tasks.toSorted()).toEqual(['0_0', '0_1', '0_2', '1_0', '1_1', '1_2']);
});

it('names only the topics that the caller may see', async () => {
  const narrow = gateway.caller('Narrow', [
    allow(['groups.read'], ['group:streams-*']),
    allow(['topics.read'], [`topic:${input}`]),
  ]);
  const { groups } = await gateway.ok(narrow, 'kafka_describe_groups', { groups: [group] });
  const topics = new Set(JSON.stringify(groups).match(/streams-word-count-[A-Z][\w-]+/g));
  expect([...topics].filter(t => t.includes('repartition') || t.includes('changelog'))).toEqual([]);
});
