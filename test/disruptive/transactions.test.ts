import { produceV11 } from '@platformatic/kafka/apis';
import { afterAll, beforeAll, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import type { KafkaClient } from '../../src/kafka/client.ts';
import { topic as describeTopic } from '../../src/ops/shared.ts';
import { allow, eventually, type TestGateway, testGateway, unique } from '../support/harness.ts';

/**
 * A transaction that no coordinator knows, as brokers before Kafka 4 could leave behind.
 * Kafka refuses to make one, so the check that prevents it is off while the record is written.
 */
const topic = unique('test.hanging');
let gateway: TestGateway;
let admin: Caller;
let writer: KafkaClient;

const verification = (value: string | null) =>
  gateway.pool.kafka(gateway.pool.clusters[0]!, 'admin').call(
    'IncrementalAlterConfigs',
    [
      [
        {
          resourceType: 4,
          resourceName: '',
          configs: [
            { name: 'transaction.partition.verification.enable', configOperation: value ? 0 : 1, value },
          ],
        },
      ],
      false,
    ],
    { operation: 'switching the check of transactions' },
  );

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
  writer = gateway.pool.kafka(gateway.pool.clusters[0]!, 'operator');
  await gateway.ok(admin, 'kafka_create_topic', { topic, partitions: 1, replication: 3 });
  await verification('false');
});
afterAll(async () => {
  await verification(null);
  await gateway.approved(admin, 'kafka_delete_topic', { topic });
  await gateway.close();
});

it('is found, blocks careful readers, and is ended by hand', async () => {
  const id = unique('kafka-mcp-test');
  const { producerId, producerEpoch } = await writer.call<{ producerId: bigint; producerEpoch: number }>(
    'InitProducerId',
    [id, 60_000, -1n, -1],
    { node: writer.coordinatorOf('TRANSACTION', id), operation: 'getting a producer id' },
  );
  const write = async (value: string, options: object = {}) => {
    const target = await describeTopic(writer, topic);
    const record = { topic, partition: 0, value: Buffer.from(value), timestamp: BigInt(Date.now()) };
    await writer.call(produceV11.api, [-1, 5_000, [record], { compression: 'none', ...options }] as never, {
      node: target.partitions[0]!.leaderId,
      operation: 'writing a record',
    });
  };
  // The setting reaches every broker by itself, a moment later.
  await eventually(async () => {
    try {
      await write('left behind', { producerId, producerEpoch, transactionalId: id });
      return true;
    } catch {
      return false;
    }
  });
  await write('after it');

  const values = async (uncommitted: boolean) => {
    const input = { topic, from: 'oldest', limit: 10, uncommitted };
    const { records } = await gateway.ok(admin, 'kafka_read_records', input);
    return records.map((r: { value: string }) => r.value);
  };
  expect(await values(true)).toEqual(['left behind', 'after it']);
  expect(await values(false)).toEqual([]);

  const find = () =>
    gateway.ok(admin, 'kafka_find_hanging_transactions', { topics: [topic], min_age_seconds: 0 });
  const { hanging } = await find();
  expect(hanging).toMatchObject([
    { topic, partition: 0, producer_id: Number(producerId), epoch: producerEpoch, open_since_offset: 0 },
  ]);
  const input = { topic, partition: 0, producer_id: String(producerId) };
  const aborted = await gateway.approved(admin, 'kafka_abort_hanging_transaction', input);
  expect(aborted).toMatchObject({ status: 'verified', plan: { type_to_confirm: topic } });
  expect((await find()).hanging).toEqual([]);
  expect(await values(false)).toEqual(['after it']);
});
