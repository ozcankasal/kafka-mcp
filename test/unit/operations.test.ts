import { describe, expect, it } from 'vitest';
import { requestedToolsets, TOOLSETS } from '../../src/core/directory.ts';
import type { MetadataTopic } from '../../src/kafka/client.ts';
import { releaseOf } from '../../src/ops/cluster.ts';
import { drainPlan } from '../../src/ops/partitions.ts';

const topicWith = (name: string, ...replicas: number[][]) =>
  ({
    name,
    partitions: replicas.map((replicaNodes, partitionIndex) => ({ partitionIndex, replicaNodes })),
  }) as MetadataTopic;
const broker = (id: number, rack: string | null = null) => ({ id, rack });

describe('emptying brokers', () => {
  it('keeps the order of the replicas, so that the leaders stay where they are', () => {
    const [move] = drainPlan([topicWith('a', [1, 2, 3])], [2], [broker(1), broker(3), broker(4)]);
    expect(move).toEqual({ topic: 'a', partition: 0, before: [1, 2, 3], after: [1, 4, 3] });
  });
  it('leaves alone what is not on them', () => {
    expect(drainPlan([topicWith('a', [1, 2], [2, 3])], [1], [broker(2), broker(3)])).toHaveLength(1);
  });
  it('spreads the load evenly', () => {
    const topics = [topicWith('a', ...Array.from({ length: 30 }, () => [1]))];
    const moves = drainPlan(topics, [1], [broker(2), broker(3), broker(4)]);
    const to = Map.groupBy(moves, m => m.after![0]);
    expect([...to.values()].map(list => list.length)).toEqual([10, 10, 10]);
  });
  it('prefers a rack that has no copy yet, even when a busier broker is there', () => {
    const topics = [topicWith('a', [1, 2]), topicWith('b', [4], [4], [4])];
    const [move] = drainPlan(topics, [1], [broker(2, 'x'), broker(3, 'x'), broker(4, 'y')]);
    expect(move!.after).toEqual([4, 2]);
  });
  it('empties several brokers without putting two copies on one', () => {
    const [move] = drainPlan([topicWith('a', [1, 2])], [1, 2], [broker(3), broker(4)]);
    expect(new Set(move!.after)).toEqual(new Set([3, 4]));
  });
  it('refuses when there are not enough brokers left', () => {
    expect(() => drainPlan([topicWith('a', [1, 2])], [1], [broker(2)])).toThrow(/not enough other brokers/);
  });
});

describe('toolsets in the address', () => {
  const from = (query: string) => requestedToolsets(new URL(`http://localhost/mcp${query}`));
  it('are all, some, or left to the settings of the person', () => {
    expect(from('')).toBeUndefined();
    expect(from('?toolsets=all')).toEqual([...TOOLSETS]);
    expect(from('?toolsets=topics,%20security')).toEqual(['topics', 'security']);
  });
  it('are refused with the list of names when one does not exist', () => {
    expect(() => from('?toolsets=topics,secrets')).toThrow(/no toolset "secrets".*security/);
  });
});

it('knows feature levels by release', () => {
  expect(releaseOf('metadata.version', 7)).toBe('3.3-IV3');
  expect(releaseOf('metadata.version', 33)).toBe('4.4-IV2');
  expect(releaseOf('metadata.version', 99)).toBeUndefined();
  expect(releaseOf('transaction.version', 2)).toBeUndefined();
});
