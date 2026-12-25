import { z } from 'zod';
import type { KafkaClient } from '../kafka/client.ts';
import {
  type StreamsAssignment,
  type StreamsTasks,
  streamsGroupDescribeV0,
} from '../kafka/codecs/streams-group.ts';
import { errorName } from '../kafka/protocol-errors.ts';
import { GatewayError, missing, on, paginate, precondition, read, until, write } from './define.ts';
import { committedRecords, type FetchedPartition } from './records.ts';
import {
  askLeaders,
  bounds,
  check,
  count,
  GROUP_TYPES,
  type GroupListing,
  groupName,
  groupOffsets,
  key,
  LATEST,
  listGroups,
  listOffsets,
  page,
  partitionId,
  pickPartitions,
  topicName,
  topics,
} from './shared.ts';

interface Member {
  id: string;
  instance_id: string | null;
  client_id: string;
  host: string;
  /** Behind the epoch of the group while a rebalance is under way. */
  epoch?: number;
  partitions: { topic: string; partitions: number[] }[];
  /** Where the coordinator wants the partitions, while it is not there yet. */
  target?: { topic: string; partitions: number[] }[];
  /** Streams groups only. */
  tasks?: Tasks;
  target_tasks?: Tasks;
}

type Tasks = Record<'active' | 'standby' | 'warmup', string[]>;

/** One part of a streams application, which runs once per partition of what it reads. */
interface Subtopology {
  id: string;
  reads: string[];
  repartitions: string[];
  state: string[];
}

interface GroupView {
  state: string;
  assignor: string | null;
  epoch: number | null;
  members: Member[];
  topology?: Subtopology[];
}

/** Partition assignment of a classic member: version, topics with partitions, user data. */
export function decodeAssignment(data: Buffer): { topic: string; partitions: number[] }[] {
  if (data.length < 6) return [];
  try {
    let at = 2;
    const result = [];
    const total = data.readInt32BE(at);
    at += 4;
    for (let i = 0; i < total; i++) {
      const length = data.readInt16BE(at);
      at += 2;
      const name = data.toString('utf8', at, at + length);
      at += length;
      const size = data.readInt32BE(at);
      at += 4;
      const partitions = [];
      for (let j = 0; j < size; j++, at += 4) partitions.push(data.readInt32BE(at));
      result.push({ topic: name, partitions });
    }
    return result;
  } catch {
    // Other protocols, such as Connect, put their own structure here.
    return [];
  }
}

type Assigned = { topicPartitions: { topicName: string; partitions: number[] }[] };
const assigned = (a: Assigned) =>
  a.topicPartitions.map(t => ({ topic: t.topicName, partitions: t.partitions }));

const sortedPlaces = (a: Assigned) =>
  a.topicPartitions.flatMap(t => t.partitions.map(p => key(t.topicName, p))).sort();
const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);

/** Each group type has its own describe API, and the wrong one reports the group as dead. */
async function describe(kafka: KafkaClient, group: GroupListing): Promise<GroupView> {
  const options = {
    node: kafka.coordinatorOf('GROUP', group.group),
    operation: `describing group ${group.group}`,
    partial: true,
  };
  if (group.type === 'classic') {
    const { groups } = await kafka.call<{
      groups: {
        errorCode: number;
        groupState: string;
        protocolData: string;
        members: {
          memberId: string;
          groupInstanceId: string | null;
          clientId: string;
          clientHost: string;
          memberAssignment: Buffer;
        }[];
      }[];
    }>('DescribeGroups', [[group.group], false], options);
    const found = groups[0]!;
    check(found.errorCode, null, options.operation);
    return {
      state: found.groupState,
      assignor: found.protocolData || null,
      epoch: null,
      members: found.members.map(m => ({
        id: m.memberId,
        instance_id: m.groupInstanceId,
        client_id: m.clientId,
        host: m.clientHost,
        partitions: decodeAssignment(m.memberAssignment),
      })),
    };
  }
  if (group.type === 'streams') {
    const { groups } = await kafka.call(streamsGroupDescribeV0, [[group.group]], options);
    const found = groups[0]!;
    check(found.errorCode, found.errorMessage, options.operation);
    const topology = (found.topology?.subtopologies ?? []).map(s => ({
      id: s.id,
      reads: [...s.sourceTopics, ...s.repartitionSourceTopics.map(t => t.name)],
      repartitions: s.repartitionSinkTopics,
      state: s.stateChangelogTopics.map(t => t.name),
    }));
    const names = (tasks: StreamsTasks[]) =>
      tasks.flatMap(t => t.partitions.map(p => `${t.subtopologyId}_${p}`)).sort();
    const tasksOf = (a: StreamsAssignment): Tasks => ({
      active: names(a.active),
      standby: names(a.standby),
      warmup: names(a.warmup),
    });
    return {
      state: found.groupState,
      assignor: null,
      epoch: found.groupEpoch,
      topology,
      members: found.members.map(m => ({
        id: m.memberId,
        instance_id: m.instanceId,
        client_id: m.clientId,
        host: m.clientHost,
        epoch: m.memberEpoch,
        partitions: m.assignment.active.flatMap(task =>
          (topology.find(s => s.id === task.subtopologyId)?.reads ?? []).map(name => ({
            topic: name,
            partitions: task.partitions,
          })),
        ),
        tasks: tasksOf(m.assignment),
        ...(same(tasksOf(m.assignment), tasksOf(m.targetAssignment))
          ? {}
          : { target_tasks: tasksOf(m.targetAssignment) }),
      })),
    };
  }
  const { groups } = await kafka.call<{
    groups: {
      errorCode: number;
      errorMessage: string | null;
      groupState: string;
      groupEpoch: number;
      assignorName: string;
      members: {
        memberId: string;
        instanceId?: string | null;
        clientId: string;
        clientHost: string;
        memberEpoch: number;
        assignment: Assigned;
        /** Share groups have none: their partitions are not exclusive. */
        targetAssignment?: Assigned;
      }[];
    }[];
  }>(
    group.type === 'share' ? 'ShareGroupDescribe' : 'ConsumerGroupDescribe',
    [[group.group], false],
    options,
  );
  const found = groups[0]!;
  check(found.errorCode, found.errorMessage, options.operation);
  return {
    state: found.groupState,
    assignor: found.assignorName,
    epoch: found.groupEpoch,
    members: found.members.map(m => ({
      id: m.memberId,
      instance_id: m.instanceId ?? null,
      client_id: m.clientId,
      host: m.clientHost,
      epoch: m.memberEpoch,
      partitions: assigned(m.assignment),
      ...(m.targetAssignment && !same(sortedPlaces(m.assignment), sortedPlaces(m.targetAssignment))
        ? { target: assigned(m.targetAssignment) }
        : {}),
    })),
  };
}

interface Position {
  topic: string;
  partition: number;
  /** Next offset the group reads. */
  committed: bigint;
  end: bigint | null;
  lag: bigint | null;
}

async function sharePositions(kafka: KafkaClient, group: GroupListing): Promise<Position[]> {
  const { groups } = await kafka.call<{
    groups: {
      errorCode: number;
      errorMessage: string | null;
      topics: {
        topicName: string;
        partitions: { partitionIndex: number; startOffset: bigint; lag?: bigint }[];
      }[];
    }[];
  }>('DescribeShareGroupOffsets', [[{ groupId: group.group, topics: null }]], {
    node: kafka.coordinatorOf('GROUP', group.group),
    operation: `reading offsets of ${group.group}`,
    partial: true,
  });
  check(groups[0]!.errorCode, groups[0]!.errorMessage, `reading offsets of ${group.group}`);
  return groups[0]!.topics.flatMap(t =>
    t.partitions
      .filter(p => p.startOffset >= 0n)
      .map(p => ({
        topic: t.topicName,
        partition: p.partitionIndex,
        committed: p.startOffset,
        end: null,
        lag: p.lag === undefined || p.lag < 0n ? null : p.lag,
      })),
  );
}

async function positions(kafka: KafkaClient, group: GroupListing): Promise<Position[]> {
  if (group.type === 'share') return await sharePositions(kafka, group);
  const committed = (await groupOffsets(kafka, [group.group])).get(group.group)!;
  if (committed.length === 0) return [];
  // A group can hold offsets of a topic that no longer exists.
  const metadata = await kafka.metadata([...new Set(committed.map(c => c.topic))]);
  const existing = new Map(metadata.topics.filter(t => t.errorCode === 0).map(t => [t.name, t]));
  const ends = await listOffsets(
    kafka,
    committed
      .filter(c => existing.has(c.topic))
      .map(c => ({ topic: existing.get(c.topic)!, partition: c.partition, at: LATEST })),
  );
  return committed.map(c => {
    const end = ends.get(key(c.topic, c.partition));
    const known = end && end.errorCode === 0 ? end.offset : null;
    return {
      topic: c.topic,
      partition: c.partition,
      committed: c.offset,
      end: known,
      lag: known === null ? null : known > c.offset ? known - c.offset : 0n,
    };
  });
}

const MOST_ASKED = 200;

/**
 * When the first record that the group has not read yet was written: how long it is behind, in time.
 * null means that this record is already deleted.
 */
async function waitingSince(kafka: KafkaClient, list: Position[]): Promise<Map<string, string | null>> {
  const behind = list.filter(p => p.lag !== null && p.lag > 0n && p.end !== null).slice(0, MOST_ASKED);
  if (behind.length === 0) return new Map();
  const { topics } = await kafka.metadata([...new Set(behind.map(p => p.topic))]);
  const existing = new Map(topics.filter(t => t.errorCode === 0).map(t => [t.name, t]));
  const answers = await askLeaders(
    kafka,
    behind
      .filter(p => existing.has(p.topic))
      .map(p => ({ topic: existing.get(p.topic)!, partition: p.partition, from: p.committed })),
    async (node, places) => {
      const { responses } = await kafka.call<{
        responses: { topicId: string; partitions: FetchedPartition[] }[];
      }>(
        'Fetch',
        [
          0,
          0,
          4 * 1_048_576,
          0,
          0,
          -1,
          [...Map.groupBy(places, p => p.topic)].map(([topic, wanted]) => ({
            topicId: topic.topicId,
            partitions: wanted.map(p => ({
              partition: p.partition,
              currentLeaderEpoch: -1,
              fetchOffset: p.from,
              lastFetchedEpoch: -1,
              partitionMaxBytes: 65_536,
            })),
          })),
          [],
          '',
        ],
        { node, operation: 'reading the time of unread records', partial: true },
      );
      const names = new Map(places.map(p => [p.topic.topicId, p.topic.name]));
      const from = new Map(places.map(p => [key(p.topic.name, p.partition), p.from]));
      return responses.flatMap(t =>
        t.partitions.map(p => {
          const place = key(names.get(t.topicId)!, p.partitionIndex);
          const [first] = committedRecords(p, from.get(place)!, false);
          return [place, { errorCode: p.errorCode, time: first?.timestamp }] as [
            string,
            { errorCode: number; time: bigint | undefined },
          ];
        }),
      );
    },
  );
  const result = new Map<string, string | null>();
  for (const [place, { errorCode, time }] of answers) {
    if (errorCode === OFFSET_OUT_OF_RANGE) result.set(place, null);
    else if (time !== undefined) result.set(place, new Date(Number(time)).toISOString());
  }
  return result;
}

const OFFSET_OUT_OF_RANGE = 1;

function diagnose(view: GroupView, list: Position[], since: Map<string, string | null>): string[] {
  const notes: string[] = [];
  const total = list.reduce((n, p) => n + (p.lag ?? 0n), 0n);
  if (view.members.length === 0) {
    notes.push(
      total > 0n
        ? 'Nothing is consuming: no member is connected, so the lag keeps growing.'
        : 'No member is connected.',
    );
  }
  if (/rebalanc|reconcil|assigning/i.test(view.state))
    notes.push('A rebalance is in progress. Check again in a moment.');
  const idle = view.members.filter(m => m.partitions.length === 0).length;
  if (view.members.length > 0 && idle > 0 && idle < view.members.length) {
    notes.push(`${count(idle, 'member')} without partitions: more members than partitions do not help.`);
  }
  const worst = list.toSorted((a, b) => Number((b.lag ?? 0n) - (a.lag ?? 0n)))[0];
  if (worst?.lag && total > 100n && list.length > 1 && worst.lag * 2n > total) {
    notes.push(
      `${worst.topic}/${worst.partition} holds more than half of the lag: look for a hot key or a stuck consumer.`,
    );
  }
  const oldest = earliest(since);
  if (oldest) notes.push(`The oldest record that waits was written at ${oldest}.`);
  const lost = [...since].filter(([, time]) => time === null).map(([place]) => place);
  if (lost.length) {
    notes.push(
      `The next records for ${lost.slice(0, 5).join(', ')} are already deleted. The group will continue where auto.offset.reset says.`,
    );
  }
  const orphans = [...new Set(list.filter(p => p.end === null && p.lag === null).map(p => p.topic))];
  if (orphans.length && view.assignor !== 'simple')
    notes.push(`No end offset known for ${orphans.join(', ')}.`);
  return notes;
}

const earliest = (since: Map<string, string | null>): string | null =>
  [...since.values()].filter(time => time !== null).sort()[0] ?? null;

async function findGroup(kafka: KafkaClient, name: string): Promise<GroupListing> {
  const listed = async () => (await listGroups(kafka)).find(g => g.group === name);
  let found = await listed();
  if (!found) {
    // No broker lists a group that is just moving. Its coordinator answers once it has loaded it.
    await kafka.call('DescribeGroups', [[name], false], {
      node: kafka.coordinatorOf('GROUP', name),
      operation: `finding group ${name}`,
      partial: true,
    });
    found = await listed();
  }
  if (!found) throw missing('Group', name, 'kafka_list_groups');
  return found;
}

export const listGroupsOperation = read({
  name: 'kafka_list_groups',
  title: 'List groups',
  description: 'List consumer, share and streams groups you may see, with state and total lag.',
  toolset: 'groups',
  action: 'groups.read',
  input: z.object({
    contains: z.string().optional().describe('Only groups whose name contains this text.'),
    types: z.array(z.enum(GROUP_TYPES)).optional(),
    lag: z.boolean().default(true).describe('Work out the total lag of every group on the page.'),
    ...page,
  }),
  example: { contains: 'billing' },
  needs: () => [],
  run: async (context, input) => {
    const all = await listGroups(context.kafka, input.types);
    const visible = all
      .filter(g => !input.contains || g.group.toLowerCase().includes(input.contains.toLowerCase()))
      .filter(g => context.can('groups.read', 'group', g.group));
    const { items, ...rest } = paginate(context, visible, g => g.group, input);
    return {
      groups: await Promise.all(
        items.map(async g => {
          const list = input.lag ? await positions(context.kafka, g) : undefined;
          return {
            group: g.group,
            type: g.type,
            state: g.state,
            ...(list
              ? {
                  lag: list.some(p => p.lag !== null) ? list.reduce((n, p) => n + (p.lag ?? 0n), 0n) : null,
                  topics: [...new Set(list.map(p => p.topic))].filter(t =>
                    context.can('topics.read', 'topic', t),
                  ),
                }
              : {}),
          };
        }),
      ),
      ...rest,
    };
  },
});

export const describeGroups = read({
  name: 'kafka_describe_groups',
  title: 'Describe groups',
  description:
    'Show members, assigned partitions, committed offsets and lag of groups, since when they are behind, and a diagnosis of what looks wrong.',
  toolset: 'groups',
  action: 'groups.read',
  input: z.object({ groups: z.array(groupName).min(1).max(10) }),
  example: { groups: ['billing-service'] },
  needs: input => input.groups.map(g => on('groups.read', 'group', g)),
  run: async ({ kafka, can }, input) => {
    const listed = new Map((await listGroups(kafka)).map(g => [g.group, g]));
    return {
      groups: await Promise.all(
        [...new Set(input.groups)].map(async name => {
          const group = listed.get(name) ?? (await findGroup(kafka, name));
          const [view, list] = await Promise.all([describe(kafka, group), positions(kafka, group)]);
          const since = await waitingSince(kafka, list);
          const seen = (t: { topic: string }) => can('topics.read', 'topic', t.topic);
          const names = (topics: string[]) => topics.filter(t => can('topics.read', 'topic', t));
          return {
            group: name,
            type: group.type,
            state: view.state,
            coordinator: group.coordinator,
            assignor: view.assignor,
            epoch: view.epoch,
            total_lag: list.some(p => p.lag !== null) ? list.reduce((n, p) => n + (p.lag ?? 0n), 0n) : null,
            behind_since: earliest(since),
            diagnosis: diagnose(view, list, since),
            members: view.members.map(m => ({
              ...m,
              partitions: m.partitions.filter(seen),
              ...(m.target ? { target: m.target.filter(seen) } : {}),
            })),
            ...(view.topology
              ? {
                  topology: view.topology.map(s => ({
                    id: s.id,
                    reads: names(s.reads),
                    repartitions: names(s.repartitions),
                    state: names(s.state),
                  })),
                }
              : {}),
            offsets: list
              .filter(seen)
              .sort((a, b) => (a.topic < b.topic ? -1 : a.topic > b.topic ? 1 : a.partition - b.partition))
              .map(p => {
                const waiting = since.get(key(p.topic, p.partition));
                return waiting ? { ...p, waiting_since: waiting } : p;
              }),
          };
        }),
      ),
    };
  },
});

async function mustBeEmpty(kafka: KafkaClient, name: string): Promise<GroupListing> {
  const group = await findGroup(kafka, name);
  const view = await describe(kafka, group);
  precondition(
    view.members.length === 0,
    `Group "${name}" has ${count(view.members.length, 'active member')} (${view.state}). Kafka would overwrite the change.`,
    'Stop every consumer of the group, wait for the session timeout, then try again.',
  );
  return group;
}

/** Like Kafka's own tools, this accepts a group that does not exist yet, to prepare where it starts. */
async function emptyOrNew(kafka: KafkaClient, name: string): Promise<GroupListing & { isNew?: true }> {
  try {
    return await mustBeEmpty(kafka, name);
  } catch (error) {
    if (!(error instanceof GatewayError && error.code === 'not_found_or_denied')) throw error;
    const coordinator = await kafka.coordinator('GROUP', name);
    return { group: name, type: 'classic', state: 'Dead', protocol: '', coordinator, isNew: true };
  }
}

const TARGET = /^(earliest|latest|[+-]\d+|\d+)$/;

interface Move {
  topic: string;
  partition: number;
  before: bigint | undefined;
  after: bigint;
}

export const alterGroupOffsets = write({
  name: 'kafka_alter_group_offsets',
  title: 'Reset group offsets',
  description:
    'Move the position of a stopped group in one topic or in all of its topics: replay by going back, skip by going forward. Or prepare where a new consumer group starts. The plan shows old and new offsets and the call that undoes it.',
  toolset: 'groups',
  action: 'groups.offsets.alter',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({
    group: groupName,
    topic: topicName.optional().describe('Every topic of the group when left out.'),
    to: z
      .union([z.string().regex(TARGET), z.iso.datetime({ offset: true })], {
        error:
          'use earliest, latest, a time such as 2026-12-24T18:00:00Z, an offset, or a shift such as -100',
      })
      .optional()
      .describe(
        'earliest, latest, an ISO time, an offset such as "1200", or a shift such as "-100" or "+50".',
      ),
    partitions: z
      .array(partitionId)
      .max(500)
      .optional()
      .describe('All partitions when left out. Needs a topic.'),
    offsets: z
      .record(z.string().regex(/^([a-zA-Z0-9._-]+\/)?\d+$/), z.string().regex(/^\d+$/))
      .optional()
      .describe(
        'Exact offsets instead of to: per partition, as in {"0": "120"}, or without a topic as in {"orders.created/0": "120"}.',
      ),
  }),
  example: { group: 'billing-service', topic: 'orders.created', to: '2026-12-24T18:00:00Z' },
  needs: input => [
    on('groups.offsets.alter', 'group', input.group),
    ...topicsNamed(input).map(name => on('topics.read', 'topic', name)),
  ],
  plan: async ({ kafka, can }, input) => {
    precondition((input.to === undefined) !== (input.offsets === undefined), 'Give either to or offsets.');
    precondition(input.topic || !input.partitions, 'To choose partitions, name the topic.');
    const exact = new Map(
      Object.entries(input.offsets ?? {}).map(([place, offset]) => {
        precondition(
          place.includes('/') !== (input.topic !== undefined),
          input.topic
            ? 'With a topic, name the partitions by number only.'
            : 'Without a topic, write offsets as topic/partition.',
        );
        return [input.topic ? key(input.topic, Number(place)) : place, BigInt(offset)];
      }),
    );
    const group = await emptyOrNew(kafka, input.group);
    const current = await positions(kafka, group);
    const before = new Map(current.map(c => [key(c.topic, c.partition), c.committed]));
    const named = topicsNamed(input);
    const names = named.length ? named : [...new Set(current.map(c => c.topic))].sort();
    precondition(names.length > 0, `Group "${input.group}" has no offsets yet. Name a topic.`);
    const hidden = names.filter(name => !can('topics.read', 'topic', name)).length;
    precondition(
      hidden === 0,
      `The group reads ${count(hidden, 'topic')} that you may not see. Reset the others one by one.`,
    );
    const found = await topics(kafka, names);
    const to = input.to ?? '';
    const moves: Move[] = [];
    const warnings = group.isNew
      ? [`Group "${input.group}" does not exist yet. Consumers that use this name will start here.`]
      : [];
    for (const name of names) {
      const target = found.get(name)!;
      const chosen = [...exact.keys()]
        .filter(p => p.startsWith(`${name}/`))
        .map(p => Number(p.split('/')[1]));
      const partitions = pickPartitions(target, chosen.length ? chosen : input.partitions);
      const range = await bounds(kafka, target, partitions);
      const atTime =
        to && !TARGET.test(to)
          ? await listOffsets(
              kafka,
              partitions.map(partition => ({ topic: target, partition, at: BigInt(Date.parse(to)) })),
            )
          : undefined;
      for (const partition of partitions) {
        const place = key(name, partition);
        const { earliest, latest } = range.get(partition)!;
        const now = before.get(place);
        const wanted = (): bigint => {
          if (exact.size) return exact.get(place)!;
          if (atTime) {
            const { offset } = atTime.get(place)!;
            return offset < 0n ? latest : offset;
          }
          if (to === 'earliest') return earliest;
          if (to === 'latest') return latest;
          return /^[+-]/.test(to) ? (now ?? earliest) + BigInt(to) : BigInt(to);
        };
        const offset = wanted();
        const capped = offset > latest ? latest : offset;
        const after = capped < earliest ? earliest : capped;
        if (after !== offset) {
          const where = names.length > 1 ? place : `Partition ${partition}`;
          warnings.push(`${where}: ${offset} is outside ${earliest} to ${latest}, so ${after} is used.`);
        }
        moves.push({ topic: name, partition, before: now, after });
      }
    }
    const known = moves.filter(m => m.before !== undefined);
    const sum = (list: Move[]) => list.reduce((n, m) => n + m.after - m.before!, 0n);
    const replayed = -sum(known.filter(m => m.after < m.before!));
    const skipped = sum(known.filter(m => m.after > m.before!));
    if (replayed) warnings.push(`${count(replayed, 'record')} will be processed again.`);
    if (to === 'latest') {
      warnings.push(
        'The end is looked up again when the change runs, so records that arrive until then are skipped too.',
      );
    }
    const placeOf = (m: Move) => (input.topic ? String(m.partition) : key(m.topic, m.partition));
    return {
      plan: {
        title: `Reset ${input.group} on ${names.length > 3 ? count(names.length, 'topic') : names.join(', ')}`,
        changes: moves.map(m => ({
          what: input.topic ? `partition ${m.partition}` : key(m.topic, m.partition),
          before: m.before?.toString() ?? null,
          after: String(m.after),
        })),
        ...(skipped
          ? { losses: [`${count(skipped, 'record')} will never be processed by this group.`] }
          : {}),
        warnings,
        ...(known.length
          ? {
              rollback: {
                tool: 'kafka_alter_group_offsets',
                arguments: {
                  group: input.group,
                  ...(input.topic ? { topic: input.topic } : {}),
                  offsets: Object.fromEntries(known.map(m => [placeOf(m), String(m.before)])),
                },
              },
            }
          : group.isNew
            ? { rollback: { tool: 'kafka_delete_group', arguments: { group: input.group } } }
            : {}),
        validated_by: 'gateway' as const,
      },
      // "latest" moves while an approval is pending. What was approved is the committed position it starts from.
      binds: {
        topics: names.map(name => found.get(name)!.topicId),
        type: group.isNew ? 'new' : group.type,
        moves: moves.map(m => [m.topic, m.partition, m.before, ...(to === 'latest' ? [] : [m.after])]),
      },
      state: { group, moves },
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    const { group, moves } = state;
    const byTopic = [...Map.groupBy(moves, m => m.topic)];
    const options = {
      node: writer.coordinatorOf('GROUP', input.group),
      operation: `resetting ${input.group}`,
    };
    if (group.type === 'share') {
      const response = await writer.call<{
        errorCode: number;
        errorMessage: string | null;
        responses: { partitions: { errorCode: number; errorMessage: string | null }[] }[];
      }>(
        'AlterShareGroupOffsets',
        [
          input.group,
          byTopic.map(([topicName, list]) => ({
            topicName,
            partitions: list.map(m => ({ partitionIndex: m.partition, startOffset: m.after })),
          })),
        ],
        options,
      );
      check(response.errorCode, response.errorMessage, options.operation);
    } else {
      await writer.call(
        'OffsetCommit',
        [
          input.group,
          -1,
          '',
          null,
          byTopic.map(([name, list]) => ({
            name,
            partitions: list.map(m => ({
              partitionIndex: m.partition,
              committedOffset: m.after,
              committedLeaderEpoch: -1,
              committedMetadata: '',
            })),
          })),
        ],
        options,
      );
    }
    const done = await until(async () => {
      const now = new Map((await positions(kafka, group)).map(c => [key(c.topic, c.partition), c.committed]));
      return moves.every(m => now.get(key(m.topic, m.partition)) === m.after);
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Offsets of ${input.group} on ${byTopic.length === 1 ? moves[0]!.topic : count(byTopic.length, 'topic')} ${done ? 'were read back and match the plan' : 'were accepted but do not show yet'}.`,
      data: { offsets: moves.map(m => ({ topic: m.topic, partition: m.partition, offset: m.after })) },
    };
  },
});

/** Topics that the call itself names. */
const topicsNamed = (input: { topic?: string | undefined; offsets?: Record<string, string> | undefined }) =>
  input.topic
    ? [input.topic]
    : [
        ...new Set(
          Object.keys(input.offsets ?? {}).flatMap(p => (p.includes('/') ? [p.split('/')[0]!] : [])),
        ),
      ].sort();

export const deleteGroupOffsets = write({
  name: 'kafka_delete_group_offsets',
  title: 'Delete group offsets',
  description:
    'Forget the position of a group in one topic, for example after it stopped reading that topic.',
  toolset: 'groups',
  action: 'groups.offsets.alter',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({ group: groupName, topic: topicName }),
  example: { group: 'billing-service-old', topic: 'orders.dev.scratch' },
  needs: input => [on('groups.offsets.alter', 'group', input.group), on('topics.read', 'topic', input.topic)],
  plan: async ({ kafka }, input) => {
    const group = await findGroup(kafka, input.group);
    const current = (await positions(kafka, group)).filter(p => p.topic === input.topic);
    precondition(current.length > 0, `Group "${input.group}" has no offsets for ${input.topic}.`);
    return {
      plan: {
        title: `Delete offsets of ${input.group} for ${input.topic}`,
        changes: current.map(p => ({
          what: `partition ${p.partition}`,
          before: String(p.committed),
          after: null,
        })),
        warnings: ['If the group reads this topic again, it starts where auto.offset.reset says.'],
        ...(group.type === 'share'
          ? {}
          : {
              rollback: {
                tool: 'kafka_alter_group_offsets',
                arguments: {
                  group: input.group,
                  topic: input.topic,
                  offsets: Object.fromEntries(current.map(p => [String(p.partition), String(p.committed)])),
                },
              },
            }),
        validated_by: 'gateway' as const,
      },
      binds: { type: group.type, current: current.map(p => [p.partition, p.committed]) },
      state: { group, partitions: current.map(p => p.partition) },
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    const { group, partitions } = state;
    const options = {
      node: writer.coordinatorOf('GROUP', input.group),
      operation: `deleting offsets of ${input.group}`,
    };
    if (group.type === 'share') {
      await writer.call('DeleteShareGroupOffsets', [input.group, [input.topic]], options);
    } else {
      await writer.call(
        'OffsetDelete',
        [
          input.group,
          [{ name: input.topic, partitions: partitions.map(partitionIndex => ({ partitionIndex })) }],
        ],
        options,
      );
    }
    // Deleting the last offset can remove an empty group altogether.
    const done = await until(async () => {
      const still = (await listGroups(kafka)).find(g => g.group === input.group);
      return !still || (await positions(kafka, still)).every(p => p.topic !== input.topic);
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Offsets of ${input.group} for ${input.topic} ${done ? 'are gone' : 'are being deleted'}.`,
    };
  },
});

export const removeGroupMembers = write({
  name: 'kafka_remove_group_members',
  title: 'Remove group members',
  description:
    'Remove members from a group and trigger a rebalance, for example a static member that is gone for good. Running clients rejoin.',
  toolset: 'groups',
  action: 'groups.members.remove',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  input: z.object({
    group: groupName,
    members: z
      .array(z.string().min(1))
      .min(1)
      .max(100)
      .describe('Member ids, or instance ids of static members.'),
  }),
  example: { group: 'shipping-service', members: ['shipping-pod-3'] },
  needs: input => [on('groups.members.remove', 'group', input.group)],
  plan: async ({ kafka }, input) => {
    const group = await findGroup(kafka, input.group);
    precondition(
      group.type === 'classic',
      `Kafka has no call to remove members from ${group.type} groups. They leave when their session times out.`,
    );
    const view = await describe(kafka, group);
    const found = input.members.map(wanted => {
      const member = view.members.find(m => m.id === wanted || m.instance_id === wanted);
      if (!member) throw missing('Member', wanted, 'kafka_describe_groups');
      return member;
    });
    return {
      plan: {
        title: `Remove ${count(found.length, 'member')} from ${input.group}`,
        changes: found.map(m => ({
          what: m.instance_id ?? m.id,
          before: `${m.client_id} at ${m.host}, ${count(
            m.partitions.reduce((n, p) => n + p.partitions.length, 0),
            'partition',
          )}`,
          after: null,
        })),
        warnings: ['The remaining members pause while partitions are assigned again.'],
        validated_by: 'gateway' as const,
      },
      binds: found.map(m => m.id).sort(),
      state: { group, members: found },
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    const { group, members } = state;
    const operation = `removing members of ${input.group}`;
    const response = await writer.call<{
      errorCode: number;
      members: { memberId: string; errorCode: number }[];
    }>(
      'LeaveGroup',
      [
        input.group,
        members.map(m => ({
          memberId: m.instance_id ? '' : m.id,
          groupInstanceId: m.instance_id,
          reason: 'Removed by an administrator',
        })),
      ],
      { node: writer.coordinatorOf('GROUP', input.group), operation, partial: true },
    );
    check(response.errorCode, null, operation);
    const failed = response.members.filter(m => m.errorCode !== 0);
    if (failed.length) {
      throw new GatewayError(
        'kafka_error',
        `Kafka removed ${members.length - failed.length} of ${members.length} members (${errorName(failed[0]!.errorCode)}).`,
      );
    }
    const done = await until(async () => {
      const now = await describe(kafka, group);
      return members.every(m => now.members.every(x => x.id !== m.id));
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Removed ${count(members.length, 'member')} from ${input.group}.`,
    };
  },
});

export const deleteGroup = write({
  name: 'kafka_delete_group',
  title: 'Delete group',
  description: 'Delete a stopped group with all its offsets.',
  toolset: 'groups',
  action: 'groups.delete',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ group: groupName }),
  example: { group: 'billing-service-old' },
  needs: input => [on('groups.delete', 'group', input.group)],
  plan: async ({ kafka }, input) => {
    const group = await mustBeEmpty(kafka, input.group);
    const current = await positions(kafka, group);
    return {
      plan: {
        title: `Delete ${group.type} group ${input.group}`,
        changes: current.map(p => ({
          what: `${p.topic}/${p.partition}`,
          before: String(p.committed),
          after: null,
        })),
        losses: ['Every position of the group. Copy the offsets above if you may need them again.'],
        irreversible: true,
        type_to_confirm: input.group,
        validated_by: 'gateway' as const,
      },
      binds: { type: group.type, current: current.map(p => [p.topic, p.partition, p.committed]) },
      state: group,
    };
  },
  apply: async ({ kafka, writer }, input) => {
    await writer.call('DeleteGroups', [[input.group]], {
      node: writer.coordinatorOf('GROUP', input.group),
      operation: `deleting group ${input.group}`,
    });
    const done = await until(async () => (await listGroups(kafka)).every(g => g.group !== input.group));
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Group ${input.group} ${done ? 'no longer exists' : 'is being deleted'}.`,
    };
  },
});
