import { z } from 'zod';
import { ElectionType, electLeadersV2 } from '../kafka/codecs/admin.ts';
import { errorName } from '../kafka/protocol-errors.ts';
import { GatewayError, on, onCluster, precondition, read, until, write } from './define.ts';
import {
  brokersDown,
  check,
  count,
  partitionId,
  pickPartitions,
  reassignments,
  topic,
  topicName,
} from './shared.ts';

export const listReassignments = read({
  name: 'kafka_list_reassignments',
  title: 'List reassignments',
  description: 'List partitions that are being moved between brokers right now.',
  toolset: 'partitions',
  action: 'cluster.read',
  input: z.object({}),
  example: {},
  needs: () => [onCluster('cluster.read')],
  run: async ({ kafka, can }) => ({
    reassignments: (await reassignments(kafka)).filter(r => can('topics.read', 'topic', r.topic)),
  }),
});

const brokers = (ids: number[]) => ids.join(', ');

export const reassignPartitions = write({
  name: 'kafka_reassign_partitions',
  title: 'Reassign partitions',
  description:
    'Move partitions of a topic to other brokers, or cancel a move that is running. Kafka copies the data in the background: check kafka_list_reassignments.',
  toolset: 'partitions',
  action: 'topics.partitions.reassign',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({
    topic: topicName,
    replicas: z
      .record(z.string().regex(/^\d+$/), z.array(z.number().int().min(0)).min(1))
      .optional()
      .describe('Broker ids per partition, preferred leader first. For example {"0": [2, 3, 1]}.'),
    cancel: z
      .array(partitionId)
      .optional()
      .describe('Partitions whose running move is cancelled, instead of replicas.'),
    allow_replication_change: z.boolean().default(false),
  }),
  example: { topic: 'orders.created', replicas: { '0': [2, 3, 1] } },
  needs: input => [on('topics.partitions.reassign', 'topic', input.topic)],
  plan: async ({ kafka }, input) => {
    precondition(
      (input.replicas === undefined) !== (input.cancel === undefined),
      'Give either replicas or cancel.',
    );
    const target = await topic(kafka, input.topic);
    const running = (await reassignments(kafka)).filter(r => r.topic === input.topic);
    const before = new Map(target.partitions.map(p => [p.partitionIndex, p.replicaNodes]));
    if (input.cancel) {
      const moving = new Map(running.map(r => [r.partition, r]));
      for (const p of input.cancel) precondition(moving.has(p), `Partition ${p} is not being moved.`);
      return {
        plan: {
          title: `Cancel moving ${count(input.cancel.length, 'partition')} of ${input.topic}`,
          changes: input.cancel.map(p => ({
            what: `partition ${p}`,
            before: `adding ${brokers(moving.get(p)!.adding) || 'none'}, removing ${brokers(moving.get(p)!.removing) || 'none'}`,
            after: 'stays where it was',
          })),
          validated_by: 'gateway' as const,
        },
        binds: { topicId: target.topicId, cancel: input.cancel },
        state: input.cancel.map(p => ({ partitionIndex: p, replicas: null as number[] | null })),
      };
    }
    const wanted = Object.entries(input.replicas!).map(([p, ids]) => ({
      partitionIndex: Number(p),
      replicas: ids,
    }));
    pickPartitions(
      target,
      wanted.map(w => w.partitionIndex),
    );
    const down = await brokersDown(kafka);
    precondition(down.length === 0, `Broker ${brokers(down)} is down. Restore it before moving data.`);
    precondition(running.length === 0, `${input.topic} is already being moved. Wait or cancel that first.`);
    const live = await kafka.brokerIds();
    const warnings = ['Copying uses network and disk of the brokers until it is finished.'];
    for (const { partitionIndex, replicas } of wanted) {
      const unknown = replicas.filter(id => !live.includes(id));
      precondition(unknown.length === 0, `Broker ${brokers(unknown)} does not exist or is down.`);
      precondition(
        new Set(replicas).size === replicas.length,
        `Partition ${partitionIndex} names a broker twice.`,
      );
      const now = before.get(partitionIndex)!.length;
      if (replicas.length !== now) {
        precondition(
          input.allow_replication_change,
          `Partition ${partitionIndex} has ${count(now, 'replica')}, the request has ${replicas.length}. Set allow_replication_change if you mean it.`,
        );
        if (replicas.length < now) warnings.push(`Partition ${partitionIndex} ends up with fewer copies.`);
      }
    }
    return {
      plan: {
        title: `Move ${count(wanted.length, 'partition')} of ${input.topic}`,
        changes: wanted.map(w => ({
          what: `partition ${w.partitionIndex}`,
          before: brokers(before.get(w.partitionIndex)!),
          after: brokers(w.replicas),
        })),
        warnings,
        rollback: {
          tool: 'kafka_reassign_partitions',
          arguments: {
            topic: input.topic,
            replicas: Object.fromEntries(
              wanted.map(w => [String(w.partitionIndex), before.get(w.partitionIndex)!]),
            ),
            ...(input.allow_replication_change ? { allow_replication_change: true } : {}),
          },
        },
        validated_by: 'gateway' as const,
      },
      binds: {
        topicId: target.topicId,
        before: wanted.map(w => [w.partitionIndex, before.get(w.partitionIndex)]),
      },
      state: wanted as { partitionIndex: number; replicas: number[] | null }[],
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    const response = await writer.call<{
      responses: {
        partitions: { partitionIndex: number; errorCode: number; errorMessage: string | null }[];
      }[];
    }>(
      'AlterPartitionReassignments',
      [15_000, input.allow_replication_change, [{ name: input.topic, partitions: state }]],
      { operation: `moving partitions of ${input.topic}` },
    );
    for (const p of response.responses.flatMap(r => r.partitions)) {
      check(p.errorCode, p.errorMessage, `moving ${input.topic}/${p.partitionIndex}`);
    }
    const settled = await until(async () => {
      const running = (await reassignments(kafka)).filter(r => r.topic === input.topic);
      if (running.some(r => state.some(s => s.partitionIndex === r.partition))) return false;
      const now = await topic(kafka, input.topic);
      return state.every(
        s =>
          s.replicas === null ||
          now.partitions.find(p => p.partitionIndex === s.partitionIndex)?.replicaNodes.join() ===
            s.replicas.join(),
      );
    });
    return {
      status: settled ? 'verified' : 'accepted_pending',
      summary: settled
        ? `The partitions of ${input.topic} are where the plan put them.`
        : `Kafka is copying the data. Follow it with kafka_list_reassignments.`,
    };
  },
});

export const moveLogDirs = write({
  name: 'kafka_move_log_dirs',
  title: 'Move to another log directory',
  description:
    'Move replicas on one broker to another of its log directories, for example to even out disks.',
  toolset: 'partitions',
  action: 'topics.partitions.reassign',
  identity: 'admin',
  destructive: false,
  idempotent: true,
  input: z.object({
    broker: z.number().int().min(0),
    path: z.string().startsWith('/').describe('A log directory of that broker, see kafka_describe_log_dirs.'),
    topic: topicName,
    partitions: z.array(partitionId).min(1).max(500),
  }),
  example: { broker: 1, path: '/var/lib/kafka/data', topic: 'orders.created', partitions: [0] },
  needs: input => [on('topics.partitions.reassign', 'topic', input.topic)],
  plan: async ({ kafka }, input) => {
    const target = await topic(kafka, input.topic);
    pickPartitions(target, input.partitions);
    const response = await kafka.call<{
      results: {
        logDir: string;
        errorCode: number;
        topics: { name: string; partitions: { partitionIndex: number }[] }[];
      }[];
    }>('DescribeLogDirs', [null], {
      node: input.broker,
      operation: `reading log directories of ${input.broker}`,
    });
    const paths = response.results.filter(r => r.errorCode === 0).map(r => r.logDir);
    precondition(
      paths.includes(input.path),
      `Broker ${input.broker} has ${paths.join(', ')}, not ${input.path}.`,
    );
    const where = new Map(
      response.results.flatMap(r =>
        r.topics
          .filter(t => t.name === input.topic)
          .flatMap(t => t.partitions.map(p => [p.partitionIndex, r.logDir] as const)),
      ),
    );
    for (const p of input.partitions)
      precondition(where.has(p), `Broker ${input.broker} has no replica of partition ${p}.`);
    return {
      plan: {
        title: `Move ${count(input.partitions.length, 'replica')} of ${input.topic} on broker ${input.broker}`,
        changes: input.partitions.map(p => ({
          what: `partition ${p}`,
          before: where.get(p)!,
          after: input.path,
        })),
        validated_by: 'gateway' as const,
      },
      binds: { topicId: target.topicId, where: input.partitions.map(p => [p, where.get(p)]) },
      state: null,
    };
  },
  apply: async ({ kafka, writer }, input) => {
    await writer.call(
      'AlterReplicaLogDirs',
      [[{ path: input.path, topics: [{ name: input.topic, partitions: input.partitions }] }]],
      { node: input.broker, operation: `moving replicas of ${input.topic}` },
    );
    const done = await until(async () => {
      const response = await kafka.call<{
        results: {
          logDir: string;
          topics: { name: string; partitions: { partitionIndex: number; isFutureKey: boolean }[] }[];
        }[];
      }>('DescribeLogDirs', [[{ name: input.topic, partitions: input.partitions }]], {
        node: input.broker,
        operation: 'checking the move',
      });
      const there = response.results
        .find(r => r.logDir === input.path)
        ?.topics.flatMap(t => t.partitions.filter(p => !p.isFutureKey).map(p => p.partitionIndex));
      return input.partitions.every(p => there?.includes(p));
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: done
        ? `The replicas are in ${input.path}.`
        : `Broker ${input.broker} is copying the replicas.`,
    };
  },
});

export const electLeaders = write({
  name: 'kafka_elect_leaders',
  title: 'Elect leaders',
  description:
    'Give leadership back to the preferred replicas after a broker returned. unclean brings back a partition that has no leader, and can lose records.',
  toolset: 'partitions',
  action: 'topics.leaders.elect',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: input => input.type === 'unclean',
  input: z.object({
    topic: topicName,
    partitions: z.array(partitionId).max(500).optional(),
    type: z.enum(['preferred', 'unclean']).default('preferred'),
  }),
  example: { topic: 'orders.dev.scratch' },
  needs: input => [on('topics.leaders.elect', 'topic', input.topic)],
  plan: async ({ kafka }, input) => {
    const target = await topic(kafka, input.topic);
    const picked = pickPartitions(target, input.partitions).map(
      p => target.partitions.find(x => x.partitionIndex === p)!,
    );
    const eligible =
      input.type === 'unclean'
        ? picked.filter(p => p.leaderId < 0)
        : picked.filter(p => p.leaderId !== p.replicaNodes[0] && p.isrNodes.includes(p.replicaNodes[0]!));
    precondition(
      eligible.length > 0,
      input.type === 'unclean'
        ? 'Every partition has a leader, so an unclean election would only do harm.'
        : 'Every partition is already led by its preferred replica, or that replica is not in sync yet.',
    );
    return {
      plan: {
        title: `Elect ${input.type} leaders for ${count(eligible.length, 'partition')} of ${input.topic}`,
        changes: eligible.map(p => ({
          what: `partition ${p.partitionIndex} leader`,
          before: p.leaderId < 0 ? 'none' : String(p.leaderId),
          after: input.type === 'unclean' ? 'any living replica' : String(p.replicaNodes[0]),
        })),
        ...(input.type === 'unclean'
          ? { losses: ['Records that the new leader had not copied yet.'], irreversible: true }
          : {}),
        validated_by: 'gateway' as const,
      },
      binds: { topicId: target.topicId, leaders: eligible.map(p => [p.partitionIndex, p.leaderId]) },
      state: eligible.map(p => p.partitionIndex),
    };
  },
  apply: async ({ writer }, input, { state }) => {
    const response = await writer.call(
      electLeadersV2,
      [
        input.type === 'unclean' ? ElectionType.UNCLEAN : ElectionType.PREFERRED,
        [{ topic: input.topic, partitions: state }],
        15_000,
      ],
      { operation: `electing leaders of ${input.topic}`, partial: true },
    );
    check(response.errorCode, null, `electing leaders of ${input.topic}`);
    // 84: another election already did the work.
    const failed = response.results
      .flatMap(r => r.partitions)
      .filter(p => p.errorCode !== 0 && p.errorCode !== 84);
    if (failed.length) {
      throw new GatewayError(
        'kafka_error',
        `${count(failed.length, 'partition')} could not elect a leader (${errorName(failed[0]!.errorCode)}).`,
      );
    }
    return {
      status: 'verified',
      summary: `${count(state.length, 'partition')} of ${input.topic} elected a leader.`,
    };
  },
});
