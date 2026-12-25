import { z } from 'zod';
import type { KafkaClient } from '../kafka/client.ts';
import { writeTxnMarkersV1 } from '../kafka/codecs/admin.ts';
import { GatewayError, missing, on, paginate, precondition, read, until, write } from './define.ts';
import {
  type ActiveProducer,
  activeProducers,
  check,
  count,
  page,
  partitionId,
  pickPartitions,
  topic,
  topicName,
  topics,
} from './shared.ts';

const transactionalId = z.string().min(1).max(249);
const time = (ms: bigint) => (ms > 0n ? new Date(Number(ms)).toISOString() : null);

export const listTransactions = read({
  name: 'kafka_list_transactions',
  title: 'List transactions',
  description:
    'List transactional ids and their state. Transactions that run too long: states ["Ongoing"] with min_age_seconds. Transactions that block readers although their coordinator forgot them: kafka_find_hanging_transactions.',
  toolset: 'transactions',
  action: 'transactions.read',
  input: z.object({
    contains: z.string().optional(),
    states: z
      .array(z.enum(['Empty', 'Ongoing', 'PrepareCommit', 'PrepareAbort', 'CompleteCommit', 'CompleteAbort']))
      .optional(),
    min_age_seconds: z
      .number()
      .int()
      .min(0)
      .optional()
      .describe('Only ids whose producer has been in use for at least this long. Combine it with states.'),
    ...page,
  }),
  example: { states: ['Ongoing'] },
  needs: () => [],
  run: async (context, input) => {
    const { kafka } = context;
    const lists = await Promise.all(
      (await kafka.brokerIds()).map(node =>
        kafka.call<{
          transactionStates: { transactionalId: string; producerId: bigint; transactionState: string }[];
        }>(
          'ListTransactions',
          [
            input.states ?? [],
            [],
            input.min_age_seconds === undefined ? -1n : BigInt(input.min_age_seconds) * 1000n,
            null,
          ],
          { node, operation: 'listing transactions' },
        ),
      ),
    );
    const visible = lists
      .flatMap(l => l.transactionStates)
      .filter(t => !input.contains || t.transactionalId.includes(input.contains))
      .filter(t => context.can('transactions.read', 'transactional_id', t.transactionalId));
    const { items, ...rest } = paginate(context, visible, t => t.transactionalId, input);
    return {
      transactions: items.map(t => ({
        id: t.transactionalId,
        state: t.transactionState,
        producer_id: t.producerId,
      })),
      ...rest,
    };
  },
});

interface TransactionState {
  errorCode: number;
  transactionalId: string;
  transactionState: string;
  transactionTimeoutMs: number;
  transactionStartTimeMs: bigint;
  producerId: bigint;
  producerEpoch: number;
  topics: { topic: string; partitions: number[] }[];
}

async function describe(kafka: KafkaClient, id: string): Promise<TransactionState> {
  const response = await kafka.call<{ transactionStates: TransactionState[] }>(
    'DescribeTransactions',
    [[id]],
    {
      node: kafka.coordinatorOf('TRANSACTION', id),
      operation: `describing transaction ${id}`,
      partial: true,
    },
  );
  const found = response.transactionStates[0];
  if (!found || found.errorCode === 105) throw missing('Transactional id', id, 'kafka_list_transactions');
  check(found.errorCode, null, `describing transaction ${id}`);
  return found;
}

export const describeTransactions = read({
  name: 'kafka_describe_transactions',
  title: 'Describe transactions',
  description: 'Show state, age, timeout, producer and partitions of transactional ids.',
  toolset: 'transactions',
  action: 'transactions.read',
  input: z.object({ ids: z.array(transactionalId).min(1).max(20) }),
  example: { ids: ['payments-exactly-once-0'] },
  needs: input => input.ids.map(id => on('transactions.read', 'transactional_id', id)),
  run: async ({ kafka, can }, input) => ({
    transactions: await Promise.all(
      input.ids.map(async id => {
        const t = await describe(kafka, id);
        return {
          id,
          state: t.transactionState,
          producer_id: t.producerId,
          producer_epoch: t.producerEpoch,
          timeout_ms: t.transactionTimeoutMs,
          started: time(t.transactionStartTimeMs),
          running_ms: t.transactionStartTimeMs > 0n ? Date.now() - Number(t.transactionStartTimeMs) : null,
          partitions: t.topics.filter(x => can('topics.read', 'topic', x.topic)),
        };
      }),
    ),
  }),
});

async function producers(kafka: KafkaClient, name: string, wanted: number[] | undefined) {
  const target = await topic(kafka, name);
  return { target, partitions: await activeProducers(kafka, target, pickPartitions(target, wanted)) };
}

export const describeProducers = read({
  name: 'kafka_describe_producers',
  title: 'Describe producers',
  description:
    'Show the idempotent and transactional producers that wrote to a topic, and open transactions that block read_committed consumers.',
  toolset: 'transactions',
  action: 'topics.read',
  input: z.object({ topic: topicName, partitions: z.array(partitionId).max(200).optional() }),
  example: { topic: 'payments.settled' },
  needs: input => [on('topics.read', 'topic', input.topic)],
  run: async ({ kafka }, input) => ({
    topic: input.topic,
    partitions: (await producers(kafka, input.topic, input.partitions)).partitions.map(p => ({
      partition: p.partition,
      producers: p.producers.map(a => ({
        producer_id: a.producerId,
        epoch: a.producerEpoch,
        last_sequence: a.lastSequence,
        last_write: time(a.lastTimestamp),
        open_transaction_from: a.currentTxnStartOffset < 0n ? null : a.currentTxnStartOffset,
      })),
    })),
  }),
});

interface OpenTransaction {
  topic: string;
  partition: number;
  producer: ActiveProducer;
}

/** Transactional ids that the coordinators have in progress, by producer. Everybody else hangs. */
async function transactionsInProgress(
  kafka: KafkaClient,
  producerIds: bigint[],
): Promise<Map<bigint, { id: string; state: string }>> {
  const lists = await Promise.all(
    (await kafka.brokerIds()).map(node =>
      kafka.call<{
        transactionStates: { transactionalId: string; producerId: bigint; transactionState: string }[];
      }>('ListTransactions', [[], producerIds, -1n, null], {
        node,
        operation: 'looking for the coordinator of a transaction',
      }),
    ),
  );
  return new Map(
    lists
      .flatMap(l => l.transactionStates)
      .filter(t => ['Ongoing', 'PrepareCommit', 'PrepareAbort'].includes(t.transactionState))
      .map(t => [t.producerId, { id: t.transactionalId, state: t.transactionState }]),
  );
}

const MOST_TOPICS = 200;

export const findHangingTransactions = read({
  name: 'kafka_find_hanging_transactions',
  title: 'Find hanging transactions',
  description:
    'Find open transactions that no coordinator knows any more. They block read_committed consumers and compaction until somebody aborts them.',
  toolset: 'transactions',
  action: 'topics.read',
  input: z.object({
    topics: z.array(topicName).min(1).max(MOST_TOPICS).optional().describe('Every topic when left out.'),
    min_age_seconds: z
      .number()
      .int()
      .min(0)
      .default(900)
      .describe(
        'Leave out transactions that wrote more recently. 900 is the longest that Kafka allows by default.',
      ),
  }),
  example: { topics: ['payments.settled'] },
  needs: input => (input.topics ?? []).map(name => on('topics.read', 'topic', name)),
  run: async ({ kafka, can }, input) => {
    const all = input.topics
      ? [...(await topics(kafka, input.topics)).values()]
      : (await kafka.metadata(null)).topics.filter(t => can('topics.read', 'topic', t.name));
    const searched = all.slice(0, MOST_TOPICS);
    const before = BigInt(Date.now() - input.min_age_seconds * 1_000);
    const open: OpenTransaction[] = [];
    for (let from = 0; from < searched.length; from += 20) {
      const found = await Promise.all(
        searched
          .slice(from, from + 20)
          .map(async t =>
            (await activeProducers(kafka, t)).flatMap(p =>
              p.producers
                .filter(a => a.currentTxnStartOffset >= 0n && a.lastTimestamp <= before)
                .map(producer => ({ topic: t.name, partition: p.partition, producer })),
            ),
          ),
      );
      open.push(...found.flat());
    }
    const known = open.length
      ? await transactionsInProgress(kafka, [...new Set(open.map(o => o.producer.producerId))])
      : new Map();
    return {
      hanging: open
        .filter(o => !known.has(o.producer.producerId))
        .map(o => ({
          topic: o.topic,
          partition: o.partition,
          producer_id: o.producer.producerId,
          epoch: o.producer.producerEpoch,
          open_since_offset: o.producer.currentTxnStartOffset,
          last_write: time(o.producer.lastTimestamp),
        })),
      still_known_to_a_coordinator: open.filter(o => known.has(o.producer.producerId)).length,
      topics_searched: searched.length,
      ...(all.length > searched.length
        ? { note: `Only the first ${MOST_TOPICS} of ${all.length} topics were searched. Name the others.` }
        : {}),
      ...(open.length > known.size
        ? { next: 'Abort one with kafka_abort_hanging_transaction, partition by partition.' }
        : {}),
    };
  },
});

export const abortTransaction = write({
  name: 'kafka_abort_transaction',
  title: 'Abort transaction',
  description:
    'Fence the producer of a transactional id. Its open transaction is aborted and the running application instance fails and must restart.',
  toolset: 'transactions',
  action: 'transactions.abort',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({ id: transactionalId }),
  example: { id: 'payments-exactly-once-0' },
  needs: input => [on('transactions.abort', 'transactional_id', input.id)],
  plan: async ({ kafka }, input) => {
    const t = await describe(kafka, input.id);
    const partitions = t.topics.reduce((n, x) => n + x.partitions.length, 0);
    return {
      plan: {
        title: `Fence producer ${input.id}`,
        changes: [
          {
            what: 'transaction',
            before: t.transactionState,
            after: t.transactionState === 'Ongoing' ? 'aborted' : 'none',
          },
          { what: 'producer epoch', before: String(t.producerEpoch), after: 'a newer one' },
        ],
        ...(t.transactionState === 'Ongoing'
          ? { losses: [`Uncommitted records in ${count(partitions, 'partition')}.`] }
          : {}),
        warnings: ['The application using this id gets a fatal error and has to restart.'],
        irreversible: true,
        validated_by: 'gateway' as const,
      },
      binds: { producerId: t.producerId, epoch: t.producerEpoch, state: t.transactionState },
      state: null,
    };
  },
  apply: async ({ kafka, writer }, input) => {
    await writer.call('InitProducerId', [input.id, 60_000, -1n, -1], {
      node: writer.coordinatorOf('TRANSACTION', input.id),
      operation: `fencing ${input.id}`,
    });
    const done = await until(async () =>
      ['Empty', 'CompleteAbort', 'CompleteCommit'].includes(
        (await describe(kafka, input.id)).transactionState,
      ),
    );
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Producer ${input.id} is fenced${done ? ' and has no open transaction' : ''}.`,
    };
  },
});

export const abortHangingTransaction = write({
  name: 'kafka_abort_hanging_transaction',
  title: 'Abort hanging transaction',
  description:
    'Last resort: write an abort marker into one partition for a transaction that its coordinator no longer knows. Find it with kafka_find_hanging_transactions. Otherwise use kafka_abort_transaction.',
  toolset: 'transactions',
  action: 'transactions.abort',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ topic: topicName, partition: partitionId, producer_id: z.string().regex(/^\d+$/) }),
  example: { topic: 'orders.dev.scratch', partition: 0, producer_id: '4021' },
  needs: input => [on('transactions.abort', 'topic', input.topic)],
  plan: async ({ kafka, can }, input) => {
    const { target, partitions } = await producers(kafka, input.topic, [input.partition]);
    const producer = partitions[0]?.producers.find(p => String(p.producerId) === input.producer_id);
    precondition(
      producer && producer.currentTxnStartOffset >= 0n,
      `Producer ${input.producer_id} has no open transaction in ${input.topic}/${input.partition}.`,
    );
    const known = (await transactionsInProgress(kafka, [producer.producerId])).get(producer.producerId);
    if (known) {
      throw new GatewayError(
        'precondition_failed',
        `The coordinator still knows this transaction (${known.state}). A marker written by hand would corrupt it.`,
        {
          next: can('transactions.read', 'transactional_id', known.id)
            ? { tool: 'kafka_abort_transaction', arguments: { id: known.id } }
            : { tool: 'kafka_abort_transaction' },
        },
      );
    }
    return {
      plan: {
        title: `Abort the hanging transaction of producer ${input.producer_id} in ${input.topic}/${input.partition}`,
        changes: [
          {
            what: 'open transaction from offset',
            before: String(producer.currentTxnStartOffset),
            after: null,
          },
        ],
        losses: ['Records of this transaction become invisible to read_committed consumers.'],
        warnings: ['No coordinator knows this transaction any more, so nothing else will end it.'],
        irreversible: true,
        type_to_confirm: input.topic,
        validated_by: 'gateway' as const,
      },
      binds: { topicId: target.topicId, producer: [producer.producerEpoch, producer.currentTxnStartOffset] },
      state: producer,
    };
  },
  apply: async ({ kafka, writer }, input, { state: producer }) => {
    const leader = async () => {
      const { partitions } = await topic(writer, input.topic);
      return partitions.find(p => p.partitionIndex === input.partition)!.leaderId;
    };
    await writer.call(
      writeTxnMarkersV1,
      [
        [
          {
            producerId: producer.producerId,
            producerEpoch: producer.producerEpoch,
            commit: false,
            topics: [{ name: input.topic, partitionIndexes: [input.partition] }],
            coordinatorEpoch: Math.max(producer.coordinatorEpoch, 0),
          },
        ],
      ],
      { node: leader, operation: `aborting the transaction in ${input.topic}` },
    );
    const done = await until(async () => {
      const { partitions } = await producers(kafka, input.topic, [input.partition]);
      const now = partitions[0]?.producers.find(p => p.producerId === producer.producerId);
      return !now || now.currentTxnStartOffset < 0n;
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `The hanging transaction in ${input.topic}/${input.partition} ${done ? 'is closed' : 'is being closed'}.`,
    };
  },
});
