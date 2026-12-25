import { readFileSync } from 'node:fs';
import { Consumer, type ConsumerOptions } from '@platformatic/kafka';
import type { KafkaClient } from '../../src/kafka/client.ts';
import { topic as describeTopic } from '../../src/ops/shared.ts';
import { developmentCluster, unique } from './harness.ts';

const admin = developmentCluster.tls.ca_file.replace('gateway-reader/ca.crt', 'platform-admin');

/** An application that consumes a topic, as any Kafka client would. */
export async function startConsumer(
  groupId: string,
  topic: string,
  options: Partial<ConsumerOptions<Buffer, Buffer, Buffer, Buffer>> = {},
): Promise<{ stop(): Promise<void> }> {
  const consumer = new Consumer({
    groupId,
    clientId: `${groupId}-client`,
    bootstrapBrokers: developmentCluster.bootstrap,
    tls: {
      ca: readFileSync(`${admin}/ca.crt`),
      cert: readFileSync(`${admin}/tls.crt`),
      key: readFileSync(`${admin}/tls.key`),
    },
    sessionTimeout: 10_000,
    heartbeatInterval: 500,
    ...options,
  } as ConsumerOptions<Buffer, Buffer, Buffer, Buffer>);
  // Being removed from the group is an error for the application, and expected here.
  consumer.on('error', () => {});
  const stream = await consumer.consume({ topics: [topic], mode: 'earliest', autocommit: 100 });
  stream.on('error', () => {});
  stream.on('data', () => {});
  const stop = async () => {
    await stream.close().catch(() => {});
    await consumer.close(true).catch(() => {});
  };
  return { stop };
}

/** Opens a transaction, writes one record and leaves it open. */
export async function openTransaction(
  writer: KafkaClient,
  topic: string,
  value: string,
  id = unique('kafka-mcp-test'),
  timeoutMs = 60_000,
) {
  const target = await describeTopic(writer, topic);
  const node = await writer.coordinator('TRANSACTION', id);
  const { producerId, producerEpoch } = await writer.call<{ producerId: bigint; producerEpoch: number }>(
    'InitProducerId',
    [id, timeoutMs, -1n, -1],
    { node, operation: 'starting a test transaction' },
  );
  await writer.call(
    'AddPartitionsToTxn',
    [
      [
        {
          transactionalId: id,
          producerId,
          producerEpoch,
          verifyOnly: false,
          topics: [{ name: topic, partitions: [0] }],
        },
      ],
    ],
    { node, operation: 'adding a partition' },
  );
  await writer.call(
    'Produce',
    [
      -1,
      5_000,
      [
        {
          topic,
          partition: 0,
          key: Buffer.from('k'),
          value: Buffer.from(value),
          timestamp: BigInt(Date.now()),
        },
      ],
      { compression: 'none', producerId, producerEpoch, transactionalId: id },
    ],
    { node: target.partitions[0]!.leaderId, operation: 'writing in a test transaction' },
  );
  return { id, node, producerId, producerEpoch };
}
