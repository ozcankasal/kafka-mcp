import { z } from 'zod';
import type { KafkaClient, MetadataTopic } from '../kafka/client.ts';
import { describeClusterV2 } from '../kafka/codecs/admin.ts';
import { errorMessage, errorName, mayPass } from '../kafka/protocol-errors.ts';
import { GatewayError, missing } from './define.ts';

export const topicName = z
  .string()
  .regex(/^[a-zA-Z0-9._-]{1,249}$/, 'use letters, digits, ".", "_" and "-"')
  .refine(name => name !== '.' && name !== '..', 'not a legal topic name');
export const groupName = z.string().min(1).max(249);
export const partitionId = z.number().int().min(0);
export const page = {
  limit: z.number().int().min(1).max(200).default(50).describe('Entries per page.'),
  cursor: z.string().optional().describe('next_cursor of the previous page.'),
};

export const LATEST = -1n;
export const EARLIEST = -2n;
export const MAX_TIMESTAMP = -3n;
export const EARLIEST_LOCAL = -4n;
export const LATEST_TIERED = -5n;

export const CONFIG_TYPE = { topic: 2, broker: 4, broker_logger: 8, client_metrics: 16, group: 32 } as const;
export type ConfigResource = keyof typeof CONFIG_TYPE;

const CONFIG_SOURCE: Record<number, string> = {
  1: 'topic',
  2: 'broker',
  3: 'cluster default',
  4: 'server.properties',
  5: 'kafka default',
  6: 'broker logger',
  7: 'client metrics',
  8: 'group',
};

export interface ConfigEntry {
  name: string;
  value: string | null;
  source: string;
  sensitive: boolean;
  read_only: boolean;
  documentation?: string;
}

/** Throws the first broker error found in a partially successful response. */
export function check(errorCode: number, message: string | null | undefined, doing: string): void {
  if (errorCode === 0) return;
  throw new GatewayError(
    'kafka_error',
    `Kafka refused ${doing}: ${errorMessage(errorCode, message)} (${errorName(errorCode)})`,
    { retryable: mayPass(errorCode), details: { broker_errors: [errorName(errorCode)] } },
  );
}

/** Topics by name. Fails with one clear message when any of them does not exist. */
export async function topics(kafka: KafkaClient, names: string[]): Promise<Map<string, MetadataTopic>> {
  const metadata = await kafka.metadata(names);
  const found = new Map<string, MetadataTopic>();
  for (const topic of metadata.topics) {
    if (topic.errorCode === 3) throw missing('Topic', topic.name, 'kafka_list_topics');
    check(topic.errorCode, null, `reading topic ${topic.name}`);
    topic.partitions.sort((a, b) => a.partitionIndex - b.partitionIndex);
    found.set(topic.name, topic);
  }
  return found;
}

export async function topic(kafka: KafkaClient, name: string): Promise<MetadataTopic> {
  return (await topics(kafka, [name])).get(name)!;
}

/**
 * Whether every broker says the same about a topic. Brokers learn about changes one after
 * another, and the next call may reach any of them.
 */
export async function everyBroker(
  kafka: KafkaClient,
  name: string,
  agrees: (topic: MetadataTopic | undefined) => boolean | undefined,
): Promise<boolean> {
  const nodes = await kafka.brokerIds();
  const views = await Promise.all(nodes.map(node => kafka.metadata([name], node)));
  return views.every(({ topics: [found] }) => agrees(found?.errorCode === 0 ? found : undefined) === true);
}

export function pickPartitions(target: MetadataTopic, wanted: number[] | undefined): number[] {
  const all = target.partitions.map(p => p.partitionIndex);
  const unknown = wanted?.filter(p => !all.includes(p)) ?? [];
  if (unknown.length) {
    throw new GatewayError(
      'invalid_arguments',
      `Topic "${target.name}" has partitions 0 to ${all.length - 1}, so ${unknown.join(', ')} does not exist.`,
    );
  }
  return wanted ?? all;
}

export interface OffsetAt {
  offset: bigint;
  timestamp: bigint;
  leaderEpoch: number;
  errorCode: number;
}

export const key = (topicName: string, partition: number): string => `${topicName}/${partition}`;

const pause = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
/** How long to wait for a leader or a coordinator that is just moving, before each further question. */
const PAUSES = [100, 250, 500, 1_000];

/**
 * Answers of a broker that does not lead the partition, or only just started to: not leader (6),
 * fenced epoch (74), unknown epoch (75), offset not available (78).
 */
export const LEADER_MOVED = new Set([6, 74, 75, 78]);
/** Answers of a broker that does not coordinate the group, or is still loading it. */
const COORDINATOR_MOVED = new Set([14, 15, 16]);
const LEADER_NOT_AVAILABLE = 5;
const GROUP_ID_NOT_FOUND = 69;

interface Place {
  topic: MetadataTopic;
  partition: number;
}

/**
 * Asks the leader of each partition. When a partition is just changing its leader, the new
 * one is asked. Partitions without a leader have no answer.
 */
export async function askLeaders<P extends Place, A extends { errorCode: number }>(
  kafka: KafkaClient,
  wanted: P[],
  ask: (node: number, places: P[]) => Promise<[place: string, answer: A][]>,
): Promise<Map<string, A>> {
  const answers = new Map<string, A>();
  let open = wanted;
  for (let attempt = 0; open.length > 0; attempt++) {
    const byLeader = Map.groupBy(
      open,
      w => w.topic.partitions.find(p => p.partitionIndex === w.partition)?.leaderId ?? -1,
    );
    byLeader.delete(-1);
    const lists = await Promise.all([...byLeader].map(([node, places]) => ask(node, places)));
    for (const [place, answer] of lists.flat()) answers.set(place, answer);
    const moved = open.filter(w =>
      LEADER_MOVED.has(answers.get(key(w.topic.name, w.partition))?.errorCode ?? 0),
    );
    if (moved.length === 0 || attempt === PAUSES.length) break;
    await pause(PAUSES[attempt]!);
    const { topics: found } = await kafka.metadata([...new Set(moved.map(m => m.topic.name))]);
    const current = new Map(found.map(t => [t.name, t]));
    open = moved.map(m => ({ ...m, topic: current.get(m.topic.name) ?? m.topic }));
  }
  return answers;
}

/** Offsets for any mix of topics, partitions and points in time. */
export async function listOffsets(
  kafka: KafkaClient,
  wanted: (Place & { at: bigint })[],
  isolation: 0 | 1 = 0,
): Promise<Map<string, OffsetAt>> {
  const answers = await askLeaders<(typeof wanted)[number], OffsetAt>(kafka, wanted, async (node, places) => {
    const { topics: found } = await kafka.call<{
      topics: { name: string; partitions: (OffsetAt & { partitionIndex: number })[] }[];
    }>(
      'ListOffsets',
      [
        -1,
        isolation,
        [...Map.groupBy(places, i => i.topic.name)].map(([name, list]) => ({
          name,
          partitions: list.map(i => ({
            partitionIndex: i.partition,
            currentLeaderEpoch: -1,
            timestamp: i.at,
          })),
        })),
      ],
      { node, operation: 'reading offsets', partial: true },
    );
    return found.flatMap(t =>
      t.partitions.map(p => [key(t.name, p.partitionIndex), p] as [string, OffsetAt]),
    );
  });
  for (const { topic: at, partition } of wanted) {
    const place = key(at.name, partition);
    if (answers.has(place)) continue;
    answers.set(place, { offset: -1n, timestamp: -1n, leaderEpoch: -1, errorCode: LEADER_NOT_AVAILABLE });
  }
  return answers;
}

export interface ActiveProducer {
  producerId: bigint;
  producerEpoch: number;
  lastSequence: number;
  lastTimestamp: bigint;
  coordinatorEpoch: number;
  currentTxnStartOffset: bigint;
}

/** Producers that the leaders of these partitions know. Partitions without a leader are left out. */
export async function activeProducers(
  kafka: KafkaClient,
  target: MetadataTopic,
  partitions = target.partitions.map(p => p.partitionIndex),
): Promise<{ partition: number; producers: ActiveProducer[] }[]> {
  type Answer = { partitionIndex: number; errorCode: number; activeProducers: ActiveProducer[] };
  const operation = `reading producers of ${target.name}`;
  const answers = await askLeaders<Place, Answer>(
    kafka,
    partitions.map(partition => ({ topic: target, partition })),
    async (node, places) => {
      const { topics: found } = await kafka.call<{ topics: { partitions: Answer[] }[] }>(
        'DescribeProducers',
        [[{ name: target.name, partitionIndexes: places.map(p => p.partition) }]],
        { node, operation, partial: true },
      );
      return found.flatMap(t =>
        t.partitions.map(p => [key(target.name, p.partitionIndex), p] as [string, Answer]),
      );
    },
  );
  return [...answers.values()]
    .sort((a, b) => a.partitionIndex - b.partitionIndex)
    .map(p => {
      check(p.errorCode, null, operation);
      return { partition: p.partitionIndex, producers: p.activeProducers };
    });
}

export async function bounds(
  kafka: KafkaClient,
  target: MetadataTopic,
  partitions = target.partitions.map(p => p.partitionIndex),
): Promise<Map<number, { earliest: bigint; latest: bigint }>> {
  const at = (time: bigint) =>
    listOffsets(
      kafka,
      partitions.map(partition => ({ topic: target, partition, at: time })),
    );
  const [earliest, latest] = await Promise.all([at(EARLIEST), at(LATEST)]);
  return new Map(
    partitions.map(p => {
      const low = earliest.get(key(target.name, p));
      const high = latest.get(key(target.name, p));
      check(low?.errorCode ?? 0, null, `reading offsets of ${target.name}/${p}`);
      check(high?.errorCode ?? 0, null, `reading offsets of ${target.name}/${p}`);
      return [p, { earliest: low!.offset, latest: high!.offset }];
    }),
  );
}

export async function configs(
  kafka: KafkaClient,
  resources: { type: ConfigResource; name: string; keys?: string[] | undefined; node?: number | undefined }[],
  documentation = false,
): Promise<ConfigEntry[][]> {
  return await Promise.all(
    resources.map(async ({ type, name, keys, node }) => {
      const response = await kafka.call<{
        results: {
          errorCode: number;
          errorMessage: string | null;
          configs: {
            name: string;
            value: string | null;
            readOnly: boolean;
            configSource: number;
            isSensitive: boolean;
            documentation: string | null;
          }[];
        }[];
      }>(
        'DescribeConfigs',
        [
          [{ resourceType: CONFIG_TYPE[type], resourceName: name, configurationKeys: keys ?? null }],
          false,
          documentation,
        ],
        { node, operation: `reading settings of ${type} ${name || 'default'}`, partial: true },
      );
      const result = response.results[0]!;
      check(result.errorCode, result.errorMessage, `reading settings of ${type} ${name || 'default'}`);
      return result.configs.map(c => ({
        name: c.name,
        value: c.isSensitive ? null : c.value,
        source: CONFIG_SOURCE[c.configSource] ?? 'unknown',
        sensitive: c.isSensitive,
        read_only: c.readOnly,
        ...(documentation && c.documentation ? { documentation: c.documentation } : {}),
      }));
    }),
  );
}

/** One setting of many topics, in few requests. */
export async function settingOfTopics(
  kafka: KafkaClient,
  names: string[],
  setting: string,
): Promise<Map<string, string>> {
  const result = new Map<string, string>();
  for (let from = 0; from < names.length; from += 500) {
    const { results } = await kafka.call<{
      results: { errorCode: number; resourceName: string; configs: { value: string | null }[] }[];
    }>(
      'DescribeConfigs',
      [
        names.slice(from, from + 500).map(resourceName => ({
          resourceType: CONFIG_TYPE.topic,
          resourceName,
          configurationKeys: [setting],
        })),
        false,
        false,
      ],
      { operation: `reading ${setting}`, partial: true },
    );
    for (const r of results) {
      const value = r.configs[0]?.value;
      if (r.errorCode === 0 && value != null) result.set(r.resourceName, value);
    }
  }
  return result;
}

/** Broker settings behind these topic settings, first match wins. The number turns the value into milliseconds. */
const BROKER_TIMES: Record<string, [string, number][]> = {
  'retention.ms': [
    ['log.retention.ms', 1],
    ['log.retention.minutes', 60_000],
    ['log.retention.hours', 3_600_000],
  ],
  'segment.ms': [
    ['log.roll.ms', 1],
    ['log.roll.hours', 3_600_000],
  ],
  'segment.jitter.ms': [
    ['log.roll.jitter.ms', 1],
    ['log.roll.jitter.hours', 3_600_000],
  ],
};

/** What settings of a topic fall back to once they are reset. Leaves out what Kafka does not tell. */
export async function inheritedConfigs(
  kafka: KafkaClient,
  target: MetadataTopic,
  names: string[],
): Promise<Map<string, string>> {
  if (!names.length) return new Map();
  const response = await kafka.call<{
    results: {
      errorCode: number;
      errorMessage: string | null;
      configs: {
        name: string;
        value: string | null;
        configSource: number;
        synonyms: { value: string | null; source: number }[];
      }[];
    }[];
  }>(
    'DescribeConfigs',
    [[{ resourceType: CONFIG_TYPE.topic, resourceName: target.name, configurationKeys: names }], true, false],
    { operation: `reading the defaults of ${target.name}`, partial: true },
  );
  const result = response.results[0]!;
  check(result.errorCode, result.errorMessage, `reading the defaults of ${target.name}`);
  const isOwn = (source: number) => CONFIG_SOURCE[source] === 'topic';
  const found = new Map<string, string>();
  for (const { name, value, configSource, synonyms } of result.configs) {
    // Kafka lists them in the order in which they apply.
    const next = isOwn(configSource) ? synonyms.find(s => !isOwn(s.source))?.value : value;
    if (next != null) found.set(name, next);
  }
  // Defaults that a broker keeps in another unit are missing from that list.
  const node = target.partitions.find(p => p.leaderId >= 0)?.leaderId;
  const times = names.filter(name => !found.has(name) && BROKER_TIMES[name]);
  if (node === undefined || !times.length) return found;
  const keys = times.flatMap(name => BROKER_TIMES[name]!.map(([key]) => key));
  const [entries = []] = await configs(kafka, [{ type: 'broker', name: String(node), keys, node }]);
  for (const name of times) {
    for (const [key, unit] of BROKER_TIMES[name]!) {
      const value = entries.find(e => e.name === key)?.value;
      if (value == null || value === '') continue;
      found.set(name, Number(value) < 0 ? '-1' : String(Number(value) * unit));
      break;
    }
  }
  return found;
}

export interface LogDir {
  path: string;
  online: boolean;
  total: bigint;
  free: bigint;
  replicas: { topic: string; partition: number; size: bigint; lag: bigint; future: boolean }[];
}

/** Log directories of one broker. Replicas are only listed for the topics that are asked for. */
export async function logDirs(
  kafka: KafkaClient,
  broker: number,
  wanted: { name: string; partitions: number[] }[] | null,
): Promise<LogDir[]> {
  const response = await kafka.call<{
    results: {
      errorCode: number;
      logDir: string;
      totalBytes: bigint;
      usableBytes: bigint;
      topics: {
        name: string;
        partitions: {
          partitionIndex: number;
          partitionSize: bigint;
          offsetLag: bigint;
          isFutureKey: boolean;
        }[];
      }[];
    }[];
  }>('DescribeLogDirs', [wanted], {
    node: broker,
    operation: `reading log directories of broker ${broker}`,
    partial: true,
  });
  return response.results.map(d => ({
    path: d.logDir,
    online: d.errorCode === 0,
    total: d.totalBytes,
    free: d.usableBytes,
    replicas: d.topics.flatMap(t =>
      t.partitions.map(p => ({
        topic: t.name,
        partition: p.partitionIndex,
        size: p.partitionSize,
        lag: p.offsetLag,
        future: p.isFutureKey,
      })),
    ),
  }));
}

export async function configValue(kafka: KafkaClient, topicName: string, name: string): Promise<string> {
  const [entries] = await configs(kafka, [{ type: 'topic', name: topicName, keys: [name] }]);
  return entries?.[0]?.value ?? '';
}

export const GROUP_TYPES = ['classic', 'consumer', 'share', 'streams'] as const;
export type GroupType = (typeof GROUP_TYPES)[number];

export interface GroupListing {
  group: string;
  type: GroupType;
  state: string;
  protocol: string;
  coordinator: number;
}

/** Every group on every broker. A broker only lists the groups it coordinates. */
export async function listGroups(
  kafka: KafkaClient,
  types: readonly string[] = GROUP_TYPES,
): Promise<GroupListing[]> {
  const lists = await Promise.all(
    (await kafka.brokerIds()).map(async node => {
      const response = await kafka.call<{
        groups: { groupId: string; protocolType: string; groupState: string; groupType: string }[];
      }>('ListGroups', [[], [...types]], { node, operation: 'listing groups' });
      return response.groups.map(g => ({
        group: g.groupId,
        type: g.groupType.toLowerCase() as GroupType,
        state: g.groupState,
        protocol: g.protocolType,
        coordinator: node,
      }));
    }),
  );
  return [...new Map(lists.flat().map(g => [g.group, g])).values()];
}

export interface GroupOffset {
  topic: string;
  partition: number;
  offset: bigint;
  leaderEpoch: number;
  metadata: string | null;
}

interface FetchedOffsets {
  groupId: string;
  errorCode: number;
  topics: {
    name: string;
    partitions: {
      partitionIndex: number;
      committedOffset: bigint;
      committedLeaderEpoch: number;
      metadata: string | null;
    }[];
  }[];
}

/**
 * Committed offsets of classic, consumer and streams groups. A group whose coordinator is just
 * moving is asked for again: "no offsets" has to mean that there are none.
 */
export async function groupOffsets(
  kafka: KafkaClient,
  groups: string[],
): Promise<Map<string, GroupOffset[]>> {
  const operation = 'reading committed offsets';
  const result = new Map<string, GroupOffset[]>(groups.map(g => [g, []]));
  let open = groups;
  for (let attempt = 0; open.length > 0; attempt++) {
    const byNode = await kafka.coordinators('GROUP', open);
    const answers = await Promise.all(
      [...byNode].map(([node, members]) =>
        kafka.call<{ groups: FetchedOffsets[] }>(
          'OffsetFetch',
          [members.map(groupId => ({ groupId, memberId: null, memberEpoch: -1, topics: null })), true],
          { node, operation, partial: true },
        ),
      ),
    );
    open = [];
    for (const group of answers.flatMap(a => a.groups)) {
      if (COORDINATOR_MOVED.has(group.errorCode) && attempt < PAUSES.length) {
        open.push(group.groupId);
        continue;
      }
      if (group.errorCode !== GROUP_ID_NOT_FOUND) {
        check(group.errorCode, null, `${operation} of ${group.groupId}`);
      }
      result.set(
        group.groupId,
        group.topics.flatMap(t =>
          t.partitions
            .filter(p => p.committedOffset >= 0n)
            .map(p => ({
              topic: t.name,
              partition: p.partitionIndex,
              offset: p.committedOffset,
              leaderEpoch: p.committedLeaderEpoch,
              metadata: p.metadata,
            })),
        ),
      );
    }
    if (open.length > 0) await pause(PAUSES[attempt]!);
  }
  return result;
}

const MAX_GROUPS_SEARCHED = 500;

/** Groups with committed offsets on a topic. */
export async function groupsUsing(
  kafka: KafkaClient,
  topicName: string,
): Promise<{ groups: string[]; complete: boolean }> {
  const listed = await listGroups(kafka, ['classic', 'consumer', 'streams']);
  const searched = listed.slice(0, MAX_GROUPS_SEARCHED).map(g => g.group);
  if (searched.length === 0) return { groups: [], complete: true };
  const offsets = await groupOffsets(kafka, searched);
  return {
    groups: searched.filter(g => offsets.get(g)!.some(o => o.topic === topicName)).sort(),
    complete: listed.length === searched.length,
  };
}

/** Brokers that should exist, because the quorum or a partition refers to them, but do not answer. */
export interface Broker {
  id: number;
  address: string | null;
  rack: string | null;
  state: 'up' | 'down';
}

/** Every broker that is registered, whether it runs or not. */
export async function brokers(kafka: KafkaClient): Promise<Broker[]> {
  if (await kafka.supports(describeClusterV2.key, 2)) {
    const response = await kafka.call(describeClusterV2, [], { operation: 'listing brokers' });
    return response.brokers
      .map(b => ({
        id: b.brokerId,
        address: b.port > 0 ? `${b.host}:${b.port}` : null,
        rack: b.rack,
        state: b.isFenced ? ('down' as const) : ('up' as const),
      }))
      .sort((a, b) => a.id - b.id);
  }
  // Before Kafka 4.0 only running brokers are listed. The others show up as replicas and observers.
  const [metadata, quorum] = await Promise.all([
    kafka.metadata(null),
    describeQuorum(kafka).catch(() => undefined),
  ]);
  const running = new Map(metadata.brokers.map(b => [b.nodeId, b]));
  const expected = new Set([
    ...running.keys(),
    ...metadata.topics.flatMap(t => t.partitions.flatMap(p => p.replicaNodes)),
    ...(quorum?.observers.map(o => o.id) ?? []),
  ]);
  return [...expected]
    .sort((a, b) => a - b)
    .map(id => {
      const b = running.get(id);
      return {
        id,
        address: b ? `${b.host}:${b.port}` : null,
        rack: b?.rack ?? null,
        state: b ? ('up' as const) : ('down' as const),
      };
    });
}

export const brokersDown = async (kafka: KafkaClient): Promise<number[]> =>
  (await brokers(kafka)).filter(b => b.state === 'down').map(b => b.id);

export interface QuorumNode {
  id: number;
  directory_id: string;
  lag: number;
  last_caught_up_ms_ago: number | null;
}

export interface Quorum {
  leader: number;
  epoch: number;
  high_watermark: bigint;
  voters: QuorumNode[];
  observers: QuorumNode[];
}

export async function describeQuorum(kafka: KafkaClient): Promise<Quorum> {
  type Node = {
    replicaId: number;
    replicaDirectoryId: string;
    logEndOffset: bigint;
    lastCaughtUpTimestamp: bigint;
  };
  const response = await kafka.call<{
    topics: {
      partitions: {
        leaderId: number;
        leaderEpoch: number;
        highWatermark: bigint;
        currentVoters: Node[];
        observers: Node[];
      }[];
    }[];
  }>('DescribeQuorum', [[{ topicName: '__cluster_metadata', partitions: [{ partitionIndex: 0 }] }]], {
    operation: 'reading the controller quorum',
  });
  const state = response.topics[0]!.partitions[0]!;
  const end =
    state.currentVoters.find(v => v.replicaId === state.leaderId)?.logEndOffset ?? state.highWatermark;
  const view = (node: Node): QuorumNode => ({
    id: node.replicaId,
    directory_id: node.replicaDirectoryId,
    lag: Math.max(0, Number(end - node.logEndOffset)),
    last_caught_up_ms_ago:
      node.lastCaughtUpTimestamp < 0n ? null : Math.max(0, Date.now() - Number(node.lastCaughtUpTimestamp)),
  });
  return {
    leader: state.leaderId,
    epoch: state.leaderEpoch,
    high_watermark: state.highWatermark,
    voters: state.currentVoters.map(view).sort((a, b) => a.id - b.id),
    observers: state.observers.map(view).sort((a, b) => a.id - b.id),
  };
}

export async function reassignments(
  kafka: KafkaClient,
): Promise<{ topic: string; partition: number; replicas: number[]; adding: number[]; removing: number[] }[]> {
  const response = await kafka.call<{
    topics: {
      name: string;
      partitions: {
        partitionIndex: number;
        replicas: number[];
        addingReplicas: number[];
        removingReplicas: number[];
      }[];
    }[];
  }>('ListPartitionReassignments', [10_000, null], { operation: 'listing reassignments' });
  return response.topics.flatMap(t =>
    t.partitions.map(p => ({
      topic: t.name,
      partition: p.partitionIndex,
      replicas: p.replicas,
      adding: p.addingReplicas,
      removing: p.removingReplicas,
    })),
  );
}

export const count = (n: number | bigint, singular: string, plural = `${singular}s`): string =>
  `${n.toLocaleString('en-US')} ${n === 1 || n === 1n ? singular : plural}`;
