import { z } from 'zod';
import type { KafkaClient, MetadataTopic } from '../kafka/client.ts';
import { ElectionType, electLeadersV2 } from '../kafka/codecs/admin.ts';
import { errorName } from '../kafka/protocol-errors.ts';
import { GatewayError, on, onCluster, precondition, read, until, write } from './define.ts';
import {
  brokers,
  CONFIG_TYPE,
  check,
  configs,
  count,
  logDirs,
  partitionId,
  pickPartitions,
  reassignments,
  settingOfTopics,
  topic,
  topicName,
  topics,
} from './shared.ts';

export const listReassignments = read({
  name: 'kafka_list_reassignments',
  title: 'List reassignments',
  description:
    'List partitions that are being moved between brokers right now, and any replication throttle that is set.',
  toolset: 'partitions',
  action: 'cluster.read',
  input: z.object({}),
  example: {},
  needs: () => [onCluster('cluster.read')],
  run: async ({ kafka, can }) => {
    const [running, throttle] = await Promise.all([reassignments(kafka), throttles(kafka)]);
    const visible = (name: string) => can('topics.read', 'topic', name);
    const limited = throttle.brokers.length + throttle.topics.length > 0;
    return {
      reassignments: running.filter(r => visible(r.topic)),
      throttle: limited ? { ...throttle, topics: throttle.topics.filter(visible) } : null,
      ...(limited && running.length === 0
        ? {
            note: 'Nothing is moving, so the throttle only slows down replication. Remove it with kafka_reassign_partitions and remove_throttle: true.',
          }
        : {}),
    };
  },
});

const brokerList = (ids: number[]) => ids.join(', ');

type Moves = { topic: string; partition: number; before: number[]; after: number[] | null }[];

/** Kafka limits the traffic of these settings only. They stay until somebody removes them. */
const RATES = ['leader.replication.throttled.rate', 'follower.replication.throttled.rate'];
const THROTTLED = ['leader.replication.throttled.replicas', 'follower.replication.throttled.replicas'];

interface Throttle {
  brokers: { broker: number; bytes_per_second: number }[];
  topics: string[];
}

async function throttles(kafka: KafkaClient): Promise<Throttle> {
  const [ids, { topics: all }] = await Promise.all([kafka.brokerIds(), kafka.metadata(null)]);
  const [rates, limited] = await Promise.all([
    configs(
      kafka,
      ids.map(id => ({ type: 'broker' as const, name: String(id), node: id, keys: RATES })),
    ),
    Promise.all(
      THROTTLED.map(setting =>
        settingOfTopics(
          kafka,
          all.map(t => t.name),
          setting,
        ),
      ),
    ),
  ]);
  return {
    brokers: ids.flatMap((broker, i) => {
      const set = rates[i]!.find(c => c.source === 'broker' && c.value);
      return set ? [{ broker, bytes_per_second: Number(set.value) }] : [];
    }),
    topics: [
      ...new Set(limited.flatMap(m => [...m].filter(([, value]) => value !== '').map(([name]) => name))),
    ].sort(),
  };
}

const unthrottled = async (kafka: KafkaClient): Promise<boolean> => {
  const now = await throttles(kafka);
  return now.brokers.length + now.topics.length === 0;
};

/** Sets or, without a rate, removes the throttle of these brokers and topics. */
async function setThrottle(writer: KafkaClient, ids: number[], topics: string[], rate: number | undefined) {
  const change = (type: 'broker' | 'topic', name: string, settings: string[], value: string) => ({
    resourceType: CONFIG_TYPE[type],
    resourceName: name,
    configs: settings.map(setting => ({
      name: setting,
      configOperation: rate === undefined ? 1 : 0,
      value: rate === undefined ? null : value,
    })),
  });
  const operation = rate === undefined ? 'removing the throttle' : 'setting the throttle';
  // The topics first: a rate without topics limits nothing, and must not be left behind either.
  if (topics.length)
    await writer.call(
      'IncrementalAlterConfigs',
      [topics.map(name => change('topic', name, THROTTLED, '*')), false],
      { operation },
    );
  // Brokers only accept changes of their own settings.
  await Promise.all(
    ids.map(node =>
      writer.call('IncrementalAlterConfigs', [[change('broker', String(node), RATES, String(rate))], false], {
        node,
        operation,
      }),
    ),
  );
}

/** Puts what these brokers hold on others: the least loaded one, in a rack of its own when possible. */
export function drainPlan(
  topics: MetadataTopic[],
  drained: number[],
  candidates: { id: number; rack: string | null }[],
): Moves {
  const load = new Map(candidates.map(c => [c.id, 0]));
  for (const t of topics)
    for (const p of t.partitions)
      for (const id of p.replicaNodes) if (load.has(id)) load.set(id, load.get(id)! + 1);
  const rackOf = new Map(candidates.map(c => [c.id, c.rack]));
  const moves: Moves = [];
  for (const t of topics.toSorted((a, b) => (a.name < b.name ? -1 : 1))) {
    for (const p of t.partitions.toSorted((a, b) => a.partitionIndex - b.partitionIndex)) {
      if (!p.replicaNodes.some(id => drained.includes(id))) continue;
      const after = [...p.replicaNodes];
      for (const [at, id] of after.entries()) {
        if (!drained.includes(id)) continue;
        const racks = new Set(after.filter(x => x !== id).map(x => rackOf.get(x)));
        const [next] = candidates
          .filter(c => !after.includes(c.id))
          .sort(
            (a, b) =>
              Number(racks.has(a.rack)) - Number(racks.has(b.rack)) ||
              load.get(a.id)! - load.get(b.id)! ||
              a.id - b.id,
          );
        precondition(
          next,
          `${t.name}/${p.partitionIndex} has ${count(after.length, 'replica')}, and there are not enough other brokers for them.`,
        );
        after[at] = next.id;
        load.set(next.id, load.get(next.id)! + 1);
      }
      moves.push({ topic: t.name, partition: p.partitionIndex, before: p.replicaNodes, after });
    }
  }
  return moves;
}

export const reassignPartitions = write({
  name: 'kafka_reassign_partitions',
  title: 'Reassign partitions',
  description:
    'Move partitions of a topic to brokers of your choice, or drain brokers: the gateway finds new places for everything they hold, also when they are lost for good. Cancels moves and removes the throttle too. Kafka copies in the background: follow it with kafka_list_reassignments.',
  toolset: 'partitions',
  action: 'topics.partitions.reassign',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: input => !input.remove_throttle,
  input: z.object({
    topic: topicName.optional().describe('May be left out with drain and remove_throttle.'),
    replicas: z
      .record(z.string().regex(/^\d+$/), z.array(z.number().int().min(0)).min(1))
      .optional()
      .describe('Broker ids per partition, preferred leader first. For example {"0": [2, 3, 1]}.'),
    drain: z
      .array(z.number().int().min(0))
      .min(1)
      .max(20)
      .optional()
      .describe('Move everything off these brokers, or only the given topic.'),
    cancel: z
      .array(partitionId)
      .min(1)
      .optional()
      .describe('Partitions of the topic whose running move is cancelled.'),
    remove_throttle: z
      .boolean()
      .optional()
      .describe('Remove what throttle left behind, once nothing moves any more.'),
    throttle: z
      .number()
      .int()
      .min(1_000)
      .optional()
      .describe('Copy at most this many bytes per second and broker. Together with replicas or drain.'),
    allow_replication_change: z.boolean().default(false),
  }),
  example: { topic: 'orders.dev.scratch', replicas: { '0': [3, 1, 2] }, throttle: 50_000_000 },
  needs: input => (input.topic ? [on('topics.partitions.reassign', 'topic', input.topic)] : []),
  plan: async ({ kafka, can }, input) => {
    const modes = [input.replicas, input.drain, input.cancel, input.remove_throttle || undefined];
    precondition(
      modes.filter(m => m !== undefined).length === 1,
      'Give exactly one of replicas, drain, cancel and remove_throttle.',
    );
    precondition(input.topic || input.drain || input.remove_throttle, 'Name the topic.');
    precondition(
      input.throttle === undefined || input.replicas || input.drain,
      'A throttle belongs to replicas or drain.',
    );
    const allowed = (names: string[]) => {
      const refused = names.filter(name => !can('topics.partitions.reassign', 'topic', name));
      if (refused.length === 0) return names.map(n => on('topics.partitions.reassign', 'topic', n));
      const seen = refused.filter(name => can('topics.read', 'topic', name)).slice(0, 5);
      throw new GatewayError(
        'denied',
        `This touches ${count(refused.length, 'topic')} that you may not move${seen.length ? `, such as ${seen.join(', ')}` : ''}.`,
        { details: { missing_permission: 'topics.partitions.reassign' } },
      );
    };
    const running = await reassignments(kafka);
    if (input.remove_throttle) {
      precondition(
        running.length === 0,
        `${count(running.length, 'partition')} still moving. Without the throttle, copying could overload the brokers.`,
      );
      const now = await throttles(kafka);
      precondition(now.brokers.length + now.topics.length > 0, 'There is no throttle.');
      return {
        plan: {
          title: 'Remove the replication throttle',
          changes: [
            ...now.brokers.map(b => ({
              what: `broker ${b.broker}`,
              before: `${b.bytes_per_second} bytes per second`,
              after: 'no limit',
            })),
            ...now.topics.map(name => ({ what: name, before: 'throttled', after: 'not throttled' })),
          ],
          validated_by: 'gateway' as const,
        },
        binds: now,
        needs: allowed(now.topics),
        state: { moves: [] as Moves, throttle: now as Throttle | undefined, leaving: [] as number[] },
      };
    }
    if (input.cancel) {
      const target = await topic(kafka, input.topic!);
      const moving = new Map(running.filter(r => r.topic === input.topic).map(r => [r.partition, r]));
      for (const p of input.cancel) precondition(moving.has(p), `Partition ${p} is not being moved.`);
      return {
        plan: {
          title: `Cancel moving ${count(input.cancel.length, 'partition')} of ${input.topic}`,
          changes: input.cancel.map(p => ({
            what: `partition ${p}`,
            before: `adding ${brokerList(moving.get(p)!.adding) || 'none'}, removing ${brokerList(moving.get(p)!.removing) || 'none'}`,
            after: 'stays where it was',
          })),
          validated_by: 'gateway' as const,
        },
        binds: { topicId: target.topicId, cancel: input.cancel },
        state: {
          moves: input.cancel.map(partition => ({
            topic: input.topic!,
            partition,
            before: [],
            after: null,
          })) as Moves,
          throttle: undefined,
          leaving: [],
        },
      };
    }
    const nodes = await brokers(kafka);
    const live = nodes.filter(b => b.state === 'up');
    const down = nodes.filter(b => b.state === 'down').map(b => b.id);
    const warnings = ['Copying uses network and disk of the brokers until it is finished.'];
    let moves: Moves;
    if (input.drain) {
      const unknown = input.drain.filter(id => !nodes.some(b => b.id === id));
      precondition(unknown.length === 0, `Broker ${brokerList(unknown)} is not registered.`);
      const { topics } = input.topic
        ? { topics: [await topic(kafka, input.topic)] }
        : await kafka.metadata(null);
      moves = drainPlan(
        topics,
        input.drain,
        live.filter(b => !input.drain!.includes(b.id)),
      );
      precondition(
        moves.length > 0,
        `Broker ${brokerList(input.drain)} holds nothing${input.topic ? ` of ${input.topic}` : ''}.`,
      );
      warnings.push(
        'The brokers stay registered and can get new partitions again. Stop them when nothing moves any more.',
      );
    } else {
      const target = await topic(kafka, input.topic!);
      const wanted = Object.entries(input.replicas!).map(([p, ids]) => [Number(p), ids] as const);
      pickPartitions(
        target,
        wanted.map(([p]) => p),
      );
      moves = wanted.map(([partition, after]) => {
        const before = target.partitions.find(p => p.partitionIndex === partition)!.replicaNodes;
        const missing = after.filter(id => !live.some(b => b.id === id));
        precondition(missing.length === 0, `Broker ${brokerList(missing)} does not exist or is down.`);
        precondition(new Set(after).size === after.length, `Partition ${partition} names a broker twice.`);
        if (after.length !== before.length) {
          precondition(
            input.allow_replication_change,
            `Partition ${partition} has ${count(before.length, 'replica')}, the request has ${after.length}. Set allow_replication_change if you mean it.`,
          );
          if (after.length < before.length)
            warnings.push(`Partition ${partition} ends up with fewer copies.`);
        }
        return { topic: target.name, partition, before, after };
      });
    }
    const names = [...new Set(moves.map(m => m.topic))];
    const needs = input.topic ? [] : allowed(names);
    const busy = names.filter(name => running.some(r => r.topic === name));
    precondition(
      busy.length === 0,
      `${busy.slice(0, 5).join(', ')} is already being moved. Wait or cancel that first.`,
    );
    // A partition whose replicas are all gone has nobody to copy from.
    const stuck = moves.filter(m => m.before.every(id => down.includes(id)));
    precondition(
      stuck.length === 0,
      `No replica of ${stuck
        .slice(0, 5)
        .map(m => `${m.topic}/${m.partition}`)
        .join(', ')} is running, so there is nothing to copy from.`,
    );
    if (down.length) {
      warnings.push(
        `Broker ${brokerList(down)} is down. If it comes back soon, that is cheaper than copying its data.`,
      );
    }
    if (input.throttle) {
      const now = await throttles(kafka);
      precondition(
        now.brokers.length + now.topics.length === 0,
        'There is a throttle already. Remove it with remove_throttle, or move without one of your own.',
      );
      warnings.push(
        'The throttle also slows down replicas that catch up. It goes away by itself when the move finishes at once. Otherwise remove it with remove_throttle.',
      );
    } else warnings.push('There is no throttle, so copying takes all the network it gets.');
    const back = moves.every(m => m.before.every(id => !down.includes(id)));
    return {
      plan: {
        title: input.drain
          ? `Move ${count(moves.length, 'partition')} off broker ${brokerList(input.drain)}`
          : `Move ${count(moves.length, 'partition')} of ${input.topic}`,
        changes: moves.slice(0, MOST_SHOWN).map(m => ({
          what: input.topic ? `partition ${m.partition}` : `${m.topic}/${m.partition}`,
          before: brokerList(m.before),
          after: brokerList(m.after!),
        })),
        warnings: [
          ...(moves.length > MOST_SHOWN
            ? [
                `Shown are the first ${MOST_SHOWN} of ${count(moves.length, 'partition')} in ${count(names.length, 'topic')}.`,
              ]
            : []),
          ...warnings,
        ],
        // One call can put back one topic, and only onto brokers that are there.
        ...(back && names.length === 1
          ? {
              rollback: {
                tool: 'kafka_reassign_partitions',
                arguments: {
                  topic: names[0],
                  replicas: Object.fromEntries(moves.map(m => [String(m.partition), m.before])),
                  ...(input.allow_replication_change ? { allow_replication_change: true } : {}),
                },
              },
            }
          : {}),
        validated_by: 'gateway' as const,
      },
      needs,
      binds: moves,
      state: {
        moves,
        throttle: input.throttle
          ? {
              brokers: live.map(b => ({ broker: b.id, bytes_per_second: input.throttle! })),
              topics: names,
            }
          : undefined,
        leaving: input.drain ?? [],
      },
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    const { moves, throttle } = state;
    const ids = throttle?.brokers.map(b => b.broker) ?? [];
    if (input.remove_throttle) {
      await setThrottle(writer, ids, throttle!.topics, undefined);
      const gone = await until(() => unthrottled(kafka));
      return {
        status: gone ? 'verified' : 'accepted_pending',
        summary: `The throttle is ${gone ? 'gone' : 'being removed'}.`,
      };
    }
    if (throttle) await setThrottle(writer, ids, throttle.topics, input.throttle);
    const byTopic = [...Map.groupBy(moves, m => m.topic)];
    const operation = `moving ${count(moves.length, 'partition')}`;
    try {
      const response = await writer.call<{
        responses: {
          name: string;
          partitions: { partitionIndex: number; errorCode: number; errorMessage: string | null }[];
        }[];
      }>(
        'AlterPartitionReassignments',
        [
          15_000,
          input.allow_replication_change,
          byTopic.map(([name, list]) => ({
            name,
            partitions: list.map(m => ({ partitionIndex: m.partition, replicas: m.after })),
          })),
        ],
        { operation, partial: true },
      );
      for (const t of response.responses)
        for (const p of t.partitions)
          check(p.errorCode, p.errorMessage, `moving ${t.name}/${p.partitionIndex}`);
    } catch (error) {
      // Nothing moves, so nothing needs a throttle.
      if (throttle && (await reassignments(kafka).catch(() => undefined))?.length === 0)
        await setThrottle(writer, ids, throttle.topics, undefined).catch(() => {});
      throw error;
    }
    const settled = await until(async () => {
      const running = await reassignments(kafka);
      if (running.some(r => moves.some(m => m.topic === r.topic && m.partition === r.partition)))
        return false;
      const now = await topics(
        kafka,
        byTopic.map(([name]) => name),
      );
      return moves.every(
        m =>
          m.after === null ||
          now
            .get(m.topic)!
            .partitions.find(p => p.partitionIndex === m.partition)
            ?.replicaNodes.join() === m.after.join(),
      );
    });
    if (settled && throttle) {
      await setThrottle(writer, ids, throttle.topics, undefined);
      await until(() => unthrottled(kafka));
    }
    return {
      status: settled ? 'verified' : 'accepted_pending',
      summary: settled
        ? 'The partitions are where the plan put them.'
        : `Kafka is copying the data. Follow it with kafka_list_reassignments${throttle ? ', and remove the throttle with remove_throttle when it is done' : ''}.`,
    };
  },
});

const MOST_SHOWN = 100;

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
    const directories = await logDirs(kafka, input.broker, [
      { name: input.topic, partitions: input.partitions },
    ]);
    const paths = directories.filter(d => d.online).map(d => d.path);
    precondition(
      paths.includes(input.path),
      `Broker ${input.broker} has ${paths.join(', ')}, not ${input.path}.`,
    );
    const where = new Map(
      directories.flatMap(d => d.replicas.filter(r => !r.future).map(r => [r.partition, d.path] as const)),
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
      const directories = await logDirs(kafka, input.broker, [
        { name: input.topic, partitions: input.partitions },
      ]);
      const there = directories
        .find(d => d.path === input.path)
        ?.replicas.filter(r => !r.future)
        .map(r => r.partition);
      return input.partitions.every(p => there?.includes(p));
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: done
        ? `The replicas are in ${input.path}.`
        : `Broker ${input.broker} is copying the replicas. Follow it with kafka_describe_log_dirs and this topic.`,
    };
  },
});

export const electLeaders = write({
  name: 'kafka_elect_leaders',
  title: 'Elect leaders',
  description:
    'Give leadership back to the preferred replicas after a broker returned, in one topic or in all. unclean brings back a partition that has no leader, and can lose records.',
  toolset: 'partitions',
  action: 'topics.leaders.elect',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: input => input.type === 'unclean',
  input: z.object({
    topic: topicName.optional().describe('Every topic where it helps when left out. Needed for unclean.'),
    partitions: z.array(partitionId).max(500).optional(),
    type: z.enum(['preferred', 'unclean']).default('preferred'),
  }),
  example: { topic: 'orders.dev.scratch' },
  needs: input => (input.topic ? [on('topics.leaders.elect', 'topic', input.topic)] : []),
  plan: async ({ kafka, can }, input) => {
    precondition(input.topic || input.type === 'preferred', 'An unclean election needs one topic.');
    precondition(input.topic || !input.partitions, 'To choose partitions, name the topic.');
    const all = input.topic ? [await topic(kafka, input.topic)] : (await kafka.metadata(null)).topics;
    const places = all.flatMap(t => {
      const picked = pickPartitions(t, input.partitions);
      return t.partitions.filter(p => picked.includes(p.partitionIndex)).map(p => ({ topic: t.name, ...p }));
    });
    const eligible = places.filter(p =>
      input.type === 'unclean'
        ? p.leaderId < 0
        : p.leaderId !== p.replicaNodes[0] && p.isrNodes.includes(p.replicaNodes[0]!),
    );
    const mine = eligible.filter(p => input.topic || can('topics.leaders.elect', 'topic', p.topic));
    precondition(
      mine.length > 0,
      input.type === 'unclean'
        ? 'Every partition has a leader, so an unclean election would only do harm.'
        : 'Every partition is already led by its preferred replica, or that replica is not in sync yet.',
    );
    const names = [...new Set(mine.map(p => p.topic))].sort();
    const left = new Set(eligible.map(p => p.topic)).size - names.length;
    return {
      plan: {
        title: `Elect ${input.type} leaders for ${count(mine.length, 'partition')} of ${names.length > 3 ? count(names.length, 'topic') : names.join(', ')}`,
        changes: mine.slice(0, MOST_SHOWN).map(p => ({
          what: input.topic
            ? `partition ${p.partitionIndex} leader`
            : `${p.topic}/${p.partitionIndex} leader`,
          before: p.leaderId < 0 ? 'none' : String(p.leaderId),
          after: input.type === 'unclean' ? 'any living replica' : String(p.replicaNodes[0]),
        })),
        ...(input.type === 'unclean'
          ? { losses: ['Records that the new leader had not copied yet.'], irreversible: true }
          : {}),
        warnings: [
          ...(mine.length > MOST_SHOWN ? [`Shown are the first ${MOST_SHOWN}.`] : []),
          ...(left ? [`${count(left, 'topic')} that you may not change stay as they are.`] : []),
        ],
        validated_by: 'gateway' as const,
      },
      needs: input.topic ? [] : names.map(name => on('topics.leaders.elect', 'topic', name)),
      binds: mine.map(p => [p.topic, p.partitionIndex, p.leaderId]),
      state: [...Map.groupBy(mine, p => p.topic)].map(([name, list]) => ({
        topic: name,
        partitions: list.map(p => p.partitionIndex),
      })),
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    const response = await writer.call(
      electLeadersV2,
      [input.type === 'unclean' ? ElectionType.UNCLEAN : ElectionType.PREFERRED, state, 15_000],
      { operation: 'electing leaders', partial: true },
    );
    check(response.errorCode, null, 'electing leaders');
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
    // Brokers learn about new leaders one after another, and the next call may reach any of them.
    const names = state.map(t => t.topic);
    const nodes = await kafka.brokerIds();
    const known = await until(async () => {
      const views = await Promise.all(nodes.map(node => kafka.metadata(names, node)));
      return views.every(view => {
        const found = new Map(view.topics.map(t => [t.name, t]));
        return state.every(t =>
          t.partitions.every(id => {
            const p = found.get(t.topic)?.partitions.find(x => x.partitionIndex === id);
            return p && (input.type === 'unclean' ? p.leaderId >= 0 : p.leaderId === p.replicaNodes[0]);
          }),
        );
      });
    });
    const partitions = count(
      state.reduce((n, t) => n + t.partitions.length, 0),
      'partition',
    );
    return {
      status: known ? 'verified' : 'accepted_pending',
      summary: known
        ? `${partitions} elected a leader, and every broker knows it.`
        : `Kafka elected leaders for ${partitions}, but not every broker shows them yet.`,
    };
  },
});
