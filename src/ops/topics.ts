import { z } from 'zod';
import type { PlanChange } from '../core/changes.ts';
import type { KafkaClient, MetadataTopic } from '../kafka/client.ts';
import { errorMessage } from '../kafka/protocol-errors.ts';
import { GatewayError, on, paginate, precondition, type ReadContext, read, until, write } from './define.ts';
import {
  activeProducers,
  askLeaders,
  bounds,
  check,
  configs,
  count,
  EARLIEST,
  EARLIEST_LOCAL,
  everyBroker,
  groupOffsets,
  groupsUsing,
  inheritedConfigs,
  key,
  LATEST,
  LATEST_TIERED,
  listOffsets,
  logDirs,
  MAX_TIMESTAMP,
  page,
  partitionId,
  pickPartitions,
  topic,
  topicName,
  topics,
} from './shared.ts';

const settings = z.record(z.string().regex(/^[a-z0-9.]+$/), z.string().max(10_000));

export const listTopics = read({
  name: 'kafka_list_topics',
  title: 'List topics',
  description:
    'List the topics you may see, with partition count, replication and health. Filter by part of the name.',
  toolset: 'topics',
  action: 'topics.read',
  input: z.object({
    contains: z.string().optional().describe('Only names containing this text.'),
    include_internal: z.boolean().default(false),
    ...page,
  }),
  example: { contains: 'orders' },
  needs: () => [],
  run: async (context, input) => {
    const metadata = await context.kafka.metadata(null);
    const visible = metadata.topics
      .filter(t => input.include_internal || !t.isInternal)
      .filter(t => !input.contains || t.name.toLowerCase().includes(input.contains.toLowerCase()))
      .filter(t => context.can('topics.read', 'topic', t.name));
    const { items, ...rest } = paginate(context, visible, t => t.name, input);
    return {
      topics: items.map(t => ({
        name: t.name,
        partitions: t.partitions.length,
        replication: t.partitions[0]?.replicaNodes.length ?? 0,
        under_replicated: t.partitions.filter(p => p.isrNodes.length < p.replicaNodes.length).length,
        ...(t.isInternal ? { internal: true } : {}),
      })),
      ...rest,
    };
  },
});

export const describeTopics = read({
  name: 'kafka_describe_topics',
  title: 'Describe topics',
  description:
    'Show partitions, leaders, in-sync replicas, approximate record counts and changed settings of topics.',
  toolset: 'topics',
  action: 'topics.read',
  input: z.object({
    topics: z.array(topicName).min(1).max(20),
    include_groups: z
      .boolean()
      .default(false)
      .describe('Also find the consumer groups that read each topic.'),
  }),
  example: { topics: ['orders.created'], include_groups: true },
  needs: input => input.topics.map(name => on('topics.read', 'topic', name)),
  run: async ({ kafka, can }, input) => {
    const names = [...new Set(input.topics)];
    const found = await topics(kafka, names);
    const settingsOf = await configs(
      kafka,
      names.map(name => ({ type: 'topic' as const, name })),
    );
    const eligible = await eligibleLeaders(kafka, names);
    return {
      topics: await Promise.all(
        names.map(async (name, i) => {
          const target = found.get(name)!;
          const online = target.partitions.filter(p => p.leaderId >= 0).map(p => p.partitionIndex);
          const offsets = await bounds(kafka, target, online);
          const using = input.include_groups ? await groupsUsing(kafka, name) : undefined;
          return {
            name,
            id: target.topicId,
            internal: target.isInternal,
            approximate_records: [...offsets.values()].reduce((n, o) => n + o.latest - o.earliest, 0n),
            partitions: target.partitions.map(p => ({
              partition: p.partitionIndex,
              leader: p.leaderId < 0 ? null : p.leaderId,
              leader_epoch: p.leaderEpoch,
              replicas: p.replicaNodes,
              in_sync: p.isrNodes,
              ...eligible.get(key(name, p.partitionIndex)),
              earliest: offsets.get(p.partitionIndex)?.earliest ?? null,
              latest: offsets.get(p.partitionIndex)?.latest ?? null,
            })),
            changed_settings: Object.fromEntries(
              settingsOf[i]!.filter(c => c.source === 'topic').map(c => [
                c.name,
                c.sensitive ? '(hidden)' : c.value,
              ]),
            ),
            effective: Object.fromEntries(
              settingsOf[i]!.filter(c =>
                ['cleanup.policy', 'retention.ms', 'min.insync.replicas'].includes(c.name),
              ).map(c => [c.name, c.value]),
            ),
            ...(using
              ? {
                  groups: using.groups.filter(g => can('groups.read', 'group', g)),
                  groups_complete: using.complete,
                }
              : {}),
          };
        }),
      ),
    };
  },
});

/**
 * Replicas that are out of sync but safe to lead, and the last ones that were, which is what
 * matters before an unclean election. Only this newer, paged API has them.
 */
async function eligibleLeaders(
  kafka: KafkaClient,
  names: string[],
): Promise<Map<string, { eligible_leaders?: number[]; last_known_eligible_leaders?: number[] }>> {
  type Partition = { partitionIndex: number; eligibleLeaderReplicas: number[]; lastKnownElr: number[] };
  type Cursor = { topicName: string; partitionIndex: number };
  const found = new Map<string, { eligible_leaders?: number[]; last_known_eligible_leaders?: number[] }>();
  // Kafka wants the topics in order, so that the cursor makes sense.
  let open = names.toSorted();
  let cursor: Cursor | null = null;
  do {
    const page: { nextCursor: Cursor | null; topics: { name: string; partitions: Partition[] }[] } =
      await kafka.call('DescribeTopicPartitions', [open.map(name => ({ name })), 2_000, cursor], {
        operation: 'describing topics',
        partial: true,
      });
    for (const t of page.topics) {
      for (const p of t.partitions) {
        found.set(key(t.name, p.partitionIndex), {
          ...(p.eligibleLeaderReplicas.length ? { eligible_leaders: p.eligibleLeaderReplicas } : {}),
          ...(p.lastKnownElr.length ? { last_known_eligible_leaders: p.lastKnownElr } : {}),
        });
      }
    }
    cursor = page.nextCursor;
    if (cursor) open = open.filter(name => name >= cursor!.topicName);
  } while (cursor);
  return found;
}

const POINTS: Record<string, bigint> = {
  earliest: EARLIEST,
  latest: LATEST,
  max_timestamp: MAX_TIMESTAMP,
  earliest_local: EARLIEST_LOCAL,
  latest_tiered: LATEST_TIERED,
};

export const getOffsets = read({
  name: 'kafka_get_offsets',
  title: 'Get offsets',
  description:
    'Find offsets per partition: earliest, latest, the record with the highest timestamp, tiered-storage boundaries, the first record at or after a time, or the end of a leader epoch.',
  toolset: 'topics',
  action: 'topics.read',
  input: z.object({
    topic: topicName,
    partitions: z.array(partitionId).max(500).optional(),
    at: z
      .union([
        z.enum(['earliest', 'latest', 'max_timestamp', 'earliest_local', 'latest_tiered']),
        z.iso.datetime({ offset: true }),
      ])
      .default('latest')
      .describe('A named position or an ISO time.'),
    leader_epoch: z
      .number()
      .int()
      .min(0)
      .optional()
      .describe('Return where this leader epoch ended instead.'),
  }),
  example: { topic: 'orders.created', at: '2026-12-01T00:00:00Z' },
  needs: input => [on('topics.read', 'topic', input.topic)],
  run: async ({ kafka }, input) => {
    const target = await topic(kafka, input.topic);
    const partitions = pickPartitions(target, input.partitions);
    if (input.leader_epoch !== undefined)
      return await epochEnds(kafka, target, partitions, input.leader_epoch);
    const at = POINTS[input.at] ?? BigInt(Date.parse(input.at));
    const offsets = await listOffsets(
      kafka,
      partitions.map(partition => ({ topic: target, partition, at })),
    );
    return {
      topic: input.topic,
      at: input.at,
      partitions: partitions.map(p => {
        const found = offsets.get(key(input.topic, p))!;
        return {
          partition: p,
          // -1 means there is no such record, for example nothing newer than the given time.
          offset: found.errorCode === 0 && found.offset >= 0n ? found.offset : null,
          time: found.timestamp > 0n ? new Date(Number(found.timestamp)).toISOString() : null,
          ...(found.errorCode
            ? { error: found.errorCode === 5 ? NO_LEADER : errorMessage(found.errorCode) }
            : {}),
        };
      }),
    };
  },
});

const NO_LEADER = 'The partition has no leader.';

async function epochEnds(kafka: KafkaClient, target: MetadataTopic, partitions: number[], epoch: number) {
  type End = { partition: number; errorCode: number; leaderEpoch: number; endOffset: bigint };
  const operation = `reading leader epochs of ${target.name}`;
  const ends = await askLeaders(
    kafka,
    partitions.map(partition => ({ topic: target, partition })),
    async (node, places) => {
      const { topics: found } = await kafka.call<{ topics: { partitions: End[] }[] }>(
        'OffsetForLeaderEpoch',
        [
          -1,
          [
            {
              name: target.name,
              partitions: places.map(p => ({
                partitionIndex: p.partition,
                currentLeaderEpoch: -1,
                leaderEpoch: epoch,
              })),
            },
          ],
        ],
        { node, operation, partial: true },
      );
      return found.flatMap(t => t.partitions.map(p => [key(target.name, p.partition), p] as [string, End]));
    },
  );
  return {
    topic: target.name,
    leader_epoch: epoch,
    partitions: partitions.map(partition => {
      const end = ends.get(key(target.name, partition));
      check(end?.errorCode ?? 0, null, operation);
      return {
        partition,
        epoch: end?.leaderEpoch ?? null,
        end_offset: end && end.endOffset >= 0n ? end.endOffset : null,
        ...(end ? {} : { error: NO_LEADER }),
      };
    }),
  };
}

export const createTopic = write({
  name: 'kafka_create_topic',
  title: 'Create topic',
  description:
    'Create a topic. Kafka checks the request during dry_run. Partitions can be added later but not removed.',
  toolset: 'topics',
  action: 'topics.create',
  identity: 'operator',
  destructive: false,
  idempotent: false,
  input: z.object({
    topic: topicName,
    partitions: z.number().int().min(1).max(10_000).optional().describe('Broker default when left out.'),
    replication: z.number().int().min(1).max(10).optional().describe('Broker default when left out.'),
    assignment: z
      .array(z.array(z.number().int()).min(1))
      .optional()
      .describe('Broker ids per partition, instead of partitions and replication.'),
    settings: settings.default({}).describe('For example {"retention.ms": "604800000"}.'),
  }),
  example: {
    topic: 'orders.returns',
    partitions: 6,
    replication: 3,
    settings: { 'retention.ms': '604800000' },
  },
  needs: input => [on('topics.create', 'topic', input.topic)],
  plan: async ({ kafka, validate }, input) => {
    precondition(
      !input.assignment || (!input.partitions && !input.replication),
      'Give either an assignment or partitions and replication.',
    );
    const request = [
      {
        name: input.topic,
        numPartitions: input.assignment ? -1 : (input.partitions ?? -1),
        replicationFactor: input.assignment ? -1 : (input.replication ?? -1),
        assignments: (input.assignment ?? []).map((brokerIds, partitionIndex) => ({
          partitionIndex,
          brokerIds,
        })),
        configs: Object.entries(input.settings).map(([name, value]) => ({ name, value })),
      },
    ];
    const response = await validate('CreateTopics', [request, 10_000], `checking topic ${input.topic}`);
    const result = response.topics[0];
    if (result.errorCode === 36) throw new GatewayError('conflict', `Topic "${input.topic}" already exists.`);
    check(result.errorCode, result.errorMessage, `creating topic ${input.topic}`);
    const brokers = (await kafka.brokerIds()).length;
    const minimum = Number(
      result.configs?.find((c: { name: string }) => c.name === 'min.insync.replicas')?.value ?? 1,
    );
    const warnings: string[] = [];
    if (result.replicationFactor < 3 && brokers >= 3) {
      warnings.push(`Only ${count(result.replicationFactor, 'replica')}: losing a broker can lose data.`);
    }
    if (minimum >= result.replicationFactor && result.replicationFactor > 1) {
      warnings.push(
        'min.insync.replicas equals the replication factor, so one stopped broker blocks writes.',
      );
    }
    return {
      plan: {
        title: `Create topic ${input.topic}`,
        changes: [
          { what: 'partitions', before: null, after: String(result.numPartitions) },
          { what: 'replication', before: null, after: String(result.replicationFactor) },
          ...Object.entries(input.settings).map(([what, after]) => ({ what, before: null, after })),
        ],
        warnings,
        rollback: { tool: 'kafka_delete_topic', arguments: { topic: input.topic } },
        validated_by: 'broker' as const,
      },
      binds: { absent: true },
      state: request,
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('CreateTopics', [state, 15_000, false], { operation: `creating topic ${input.topic}` });
    const ready = await until(() =>
      everyBroker(kafka, input.topic, created => created?.partitions.every(p => p.leaderId >= 0)),
    );
    return {
      status: ready ? 'verified' : 'accepted_pending',
      summary: ready
        ? `Topic ${input.topic} exists and every partition has a leader.`
        : `Kafka accepted topic ${input.topic}, but not every partition has a leader yet.`,
    };
  },
});

export const addPartitions = write({
  name: 'kafka_add_partitions',
  title: 'Add partitions',
  description:
    'Increase the number of partitions of a topic. Cannot be undone, and changes which partition a key goes to.',
  toolset: 'topics',
  action: 'topics.partitions.add',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  input: z.object({
    topic: topicName,
    total: z.number().int().min(2).max(10_000).describe('The new total, not the number to add.'),
  }),
  example: { topic: 'orders.created', total: 12 },
  needs: input => [on('topics.partitions.add', 'topic', input.topic)],
  plan: async ({ kafka, validate }, input) => {
    const target = await topic(kafka, input.topic);
    const before = target.partitions.length;
    precondition(!target.isInternal, `${input.topic} is internal to Kafka.`);
    precondition(input.total > before, `Topic "${input.topic}" already has ${count(before, 'partition')}.`);
    const request = [{ name: input.topic, count: input.total }];
    const response = await validate(
      'CreatePartitions',
      [request, 10_000],
      `checking partitions of ${input.topic}`,
    );
    check(
      response.results[0].errorCode,
      response.results[0].errorMessage,
      `adding partitions to ${input.topic}`,
    );
    const [policy] = await configs(kafka, [{ type: 'topic', name: input.topic, keys: ['cleanup.policy'] }]);
    const compacted = policy?.[0]?.value?.includes('compact');
    return {
      plan: {
        title: `Add ${count(input.total - before, 'partition')} to ${input.topic}`,
        changes: [{ what: 'partitions', before: String(before), after: String(input.total) }],
        irreversible: true,
        warnings: [
          'Records with the same key go to a different partition from now on, so their order is no longer guaranteed.',
          ...(compacted
            ? ['The topic is compacted: old values of moved keys stay in the old partition.']
            : []),
        ],
        validated_by: 'broker' as const,
      },
      binds: { topicId: target.topicId, partitions: before },
      state: request,
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('CreatePartitions', [state, 15_000, false], {
      operation: `adding partitions to ${input.topic}`,
    });
    const ready = await until(async () => {
      const now = await topic(kafka, input.topic);
      return now.partitions.length === input.total && now.partitions.every(p => p.leaderId >= 0);
    });
    return {
      status: ready ? 'verified' : 'accepted_pending',
      summary: `Topic ${input.topic} ${ready ? 'has' : 'is getting'} ${input.total} partitions.`,
    };
  },
});

export const alterTopicConfigs = write({
  name: 'kafka_alter_topic_configs',
  title: 'Change topic settings',
  description: 'Set or reset settings of a topic, such as retention.ms. Other settings stay as they are.',
  toolset: 'topics',
  action: 'topics.configs.alter',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  risky: 'losses',
  input: z.object({
    topic: topicName,
    set: settings.default({}).describe('Settings to change, for example {"retention.ms": "86400000"}.'),
    reset: z.array(z.string()).default([]).describe('Settings to return to the cluster default.'),
  }),
  example: { topic: 'orders.created', set: { 'retention.ms': '259200000' } },
  needs: input => [on('topics.configs.alter', 'topic', input.topic)],
  plan: async (context, input) => {
    const { kafka, validate } = context;
    const names = [...Object.keys(input.set), ...input.reset];
    precondition(names.length > 0, 'Name at least one setting to set or reset.');
    precondition(new Set(names).size === names.length, 'A setting cannot be set and reset in the same call.');
    const target = await topic(kafka, input.topic);
    precondition(!target.isInternal, `${input.topic} is internal to Kafka.`);
    const request = [
      {
        resourceType: 2,
        resourceName: input.topic,
        configs: [
          ...Object.entries(input.set).map(([name, value]) => ({ name, configOperation: 0, value })),
          ...input.reset.map(name => ({ name, configOperation: 1, value: null })),
        ],
      },
    ];
    const response = await validate(
      'IncrementalAlterConfigs',
      [request],
      `checking settings of ${input.topic}`,
    );
    check(response.responses[0].errorCode, response.responses[0].errorMessage, `changing ${input.topic}`);
    const [current = []] = await configs(kafka, [{ type: 'topic', name: input.topic }]);
    const before = new Map(current.map(c => [c.name, c]));
    const inherited = await inheritedConfigs(kafka, target, input.reset);
    const { losses, warnings } = await deletions(
      context,
      target,
      name => before.get(name)?.value ?? undefined,
      name => input.set[name] ?? inherited.get(name) ?? before.get(name)?.value ?? undefined,
    );
    for (const name of input.reset) {
      if (DELETES.includes(name) && !inherited.has(name))
        losses.push(`Unknown, because Kafka does not say what ${name} falls back to.`);
    }
    const inheritedText = (name: string) =>
      inherited.has(name) ? `${inherited.get(name)} (cluster default)` : '(cluster default)';
    const changes: PlanChange[] = names.map(name => ({
      what: name,
      before: before.get(name)?.value ?? null,
      after: input.set[name] ?? inheritedText(name),
    }));
    return {
      plan: {
        title: `Change ${count(names.length, 'setting')} of ${input.topic}`,
        changes,
        losses,
        warnings: [...warnings, ...durability(input.set, target)],
        rollback: {
          tool: 'kafka_alter_topic_configs',
          arguments: rollback(input.topic, names, before),
        },
        validated_by: 'broker' as const,
      },
      binds: {
        topicId: target.topicId,
        before: names.map(n => [n, before.get(n)?.value, before.get(n)?.source]),
        inherited: [...inherited],
      },
      state: request,
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('IncrementalAlterConfigs', [state, false], { operation: `changing ${input.topic}` });
    const done = await until(async () => {
      const [now = []] = await configs(kafka, [{ type: 'topic', name: input.topic }]);
      const values = new Map(now.map(c => [c.name, c]));
      return (
        Object.entries(input.set).every(([name, value]) => values.get(name)?.value === value) &&
        input.reset.every(name => values.get(name)?.source !== 'topic')
      );
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Settings of ${input.topic} ${done ? 'were read back and match' : 'were accepted but are not visible yet'}.`,
    };
  },
});

type Settings = Map<string, { value: string | null; source: string }>;

function rollback(topicName: string, names: string[], before: Settings): Record<string, unknown> {
  const own = names.filter(n => before.get(n)?.source === 'topic');
  const inherited = names.filter(n => before.get(n)?.source !== 'topic');
  return {
    topic: topicName,
    ...(own.length ? { set: Object.fromEntries(own.map(n => [n, before.get(n)?.value ?? ''])) } : {}),
    ...(inherited.length ? { reset: inherited } : {}),
  };
}

/** Settings that decide what Kafka deletes. */
const DELETES = ['cleanup.policy', 'retention.ms', 'retention.bytes'];

/** What Kafka deletes once the settings change. Compares what applies before and after, inherited values included. */
async function deletions(
  context: ReadContext,
  target: MetadataTopic,
  before: (name: string) => string | undefined,
  after: (name: string) => string | undefined,
): Promise<{ losses: string[]; warnings: string[] }> {
  const losses: string[] = [];
  const warnings: string[] = [];
  // -1 means unlimited. Without the policy "delete" the limits do not apply at all.
  const limit = (value: typeof before, name: string) =>
    value('cleanup.policy')?.includes('delete') ? Number(value(name) ?? -1) : -1;
  const shorter = (name: string) => {
    const [now, next] = [limit(before, name), limit(after, name)];
    return next >= 0 && (now < 0 || next < now);
  };
  const compacts =
    !before('cleanup.policy')?.includes('compact') && after('cleanup.policy')?.includes('compact');
  const leavesRemote =
    before('remote.storage.enable') === 'true' &&
    after('remote.storage.enable') === 'false' &&
    after('remote.log.delete.on.disable') === 'true';
  if (leavesRemote) losses.push('Everything that is only in remote storage.');
  if (!compacts && !shorter('retention.ms') && !shorter('retention.bytes')) return { losses, warnings };

  const online = target.partitions.filter(p => p.leaderId >= 0);
  const offline = target.partitions.length - online.length;
  const range = await bounds(
    context.kafka,
    target,
    online.map(p => p.partitionIndex),
  );
  if (offline) {
    losses.push(`Unknown for ${count(offline, 'partition')} without a leader.`);
  } else if ([...range.values()].every(r => r.earliest === r.latest)) {
    return { losses, warnings: ['The topic is empty, so nothing is lost now.'] };
  }
  if (shorter('retention.ms')) {
    const expired = await expiringRecords(context, target, range, Number(after('retention.ms')));
    losses.push(...expired.losses);
    warnings.push(...expired.warnings);
  }
  if (shorter('retention.bytes')) {
    const most = Number(after('retention.bytes'));
    const beyond = await bytesBeyond(context.kafka, target, most).catch(() => undefined);
    if (beyond === 0) warnings.push('No partition is larger than the new retention.bytes yet.');
    else {
      const amount =
        beyond === undefined ? 'Records' : `Up to ${beyond.toLocaleString('en-US')} bytes of records`;
      losses.push(`${amount} beyond the new retention.bytes. ${SOON}`);
    }
  }
  if (compacts) losses.push('Compaction keeps only the newest record of every key.');
  return { losses, warnings };
}

const SOON = 'Kafka deletes them soon, one closed log segment after the other.';

/** How much the partitions hold beyond a size. */
async function bytesBeyond(kafka: KafkaClient, target: MetadataTopic, most: number): Promise<number> {
  const leaders = Map.groupBy(target.partitions, p => p.leaderId);
  const sizes = await Promise.all(
    [...leaders].map(async ([node, partitions]) => {
      const wanted = [{ name: target.name, partitions: partitions.map(p => p.partitionIndex) }];
      return (await logDirs(kafka, node, wanted)).flatMap(d => d.replicas.filter(r => !r.future));
    }),
  );
  return sizes.flat().reduce((n, r) => n + Math.max(0, Number(r.size) - most), 0);
}

/** Records older than a new retention, and the groups that still have to read them. */
async function expiringRecords(
  { kafka, can }: ReadContext,
  target: MetadataTopic,
  range: Awaited<ReturnType<typeof bounds>>,
  retention: number,
): Promise<{ losses: string[]; warnings: string[] }> {
  const at = BigInt(Date.now() - retention);
  const [kept, using] = await Promise.all([
    listOffsets(
      kafka,
      [...range.keys()].map(partition => ({ topic: target, partition, at })),
    ),
    groupsUsing(kafka, target.name),
  ]);
  const cut = new Map<number, bigint>();
  let old = 0n;
  let all = 0n;
  for (const [p, { earliest, latest }] of range) {
    const first = kept.get(key(target.name, p))!.offset;
    const until = first < 0n ? latest : first;
    cut.set(p, until);
    old += until - earliest;
    all += latest - earliest;
  }
  if (old === 0n) return { losses: [], warnings: ['No record is older than the new retention.ms yet.'] };
  const losses = [
    `About ${count(old, 'record')} of ${all.toLocaleString('en-US')}: they are older than the new retention.ms. ${SOON}`,
  ];
  const warnings: string[] = [];
  const positions = await groupOffsets(kafka, using.groups);
  let hidden = 0;
  for (const group of using.groups) {
    const unread = positions
      .get(group)!
      .filter(o => o.topic === target.name && cut.has(o.partition))
      .reduce((n, o) => {
        const from =
          o.offset > range.get(o.partition)!.earliest ? o.offset : range.get(o.partition)!.earliest;
        return cut.get(o.partition)! > from ? n + cut.get(o.partition)! - from : n;
      }, 0n);
    if (unread === 0n) continue;
    if (can('groups.read', 'group', group))
      warnings.push(`${group} has not read ${count(unread, 'record')} of them yet.`);
    else hidden++;
  }
  if (hidden)
    warnings.push(
      `${count(hidden, 'group')} that you may not see still ${hidden === 1 ? 'has' : 'have'} to read some of them.`,
    );
  if (!using.complete) warnings.push('Not every consumer group could be checked.');
  return { losses, warnings };
}

function durability(set: Record<string, string>, target: MetadataTopic): string[] {
  const warnings: string[] = [];
  const minimum = Number(set['min.insync.replicas']);
  const replicas = Math.min(...target.partitions.map(p => p.replicaNodes.length));
  if (minimum >= replicas) warnings.push('With this min.insync.replicas, one stopped broker blocks writes.');
  if (minimum === 1 && replicas > 1) warnings.push('Acknowledged records can be lost when one broker fails.');
  if (set['unclean.leader.election.enable'] === 'true') {
    warnings.push('An out-of-sync replica may become leader, which loses acknowledged records.');
  }
  return warnings;
}

export const deleteTopic = write({
  name: 'kafka_delete_topic',
  title: 'Delete topic',
  description:
    'Delete a topic with all its records. Cannot be undone. Run with dry_run first to see who still uses it.',
  toolset: 'topics',
  action: 'topics.delete',
  identity: 'operator',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ topic: topicName }),
  example: { topic: 'orders.dev.scratch' },
  needs: input => [on('topics.delete', 'topic', input.topic)],
  plan: async ({ kafka, can }, input) => {
    const target = await topic(kafka, input.topic);
    precondition(!target.isInternal && !input.topic.startsWith('__'), `${input.topic} is internal to Kafka.`);
    const [offsets, using, producing] = await Promise.all([
      bounds(
        kafka,
        target,
        target.partitions.filter(p => p.leaderId >= 0).map(p => p.partitionIndex),
      ),
      groupsUsing(kafka, input.topic),
      recentProducers(kafka, target),
    ]);
    const records = [...offsets.values()].reduce((n, o) => n + o.latest - o.earliest, 0n);
    const named = using.groups.filter(g => can('groups.read', 'group', g));
    const hidden = using.groups.length - named.length;
    const readers = [...named, ...(hidden ? [`${count(hidden, 'group')} that you may not see`] : [])];
    return {
      plan: {
        title: `Delete topic ${input.topic}`,
        changes: [{ what: input.topic, before: count(target.partitions.length, 'partition'), after: null }],
        losses: [
          `About ${count(records, 'record')}, in all partitions and replicas.`,
          'The topic settings and every consumer position in it.',
        ],
        warnings: [
          ...(readers.length ? [`Read by ${readers.join(', ')}.`] : []),
          ...(using.complete ? [] : ['Not every consumer group could be checked.']),
          ...(producing ? [`Written to by ${count(producing, 'producer')} in the last 10 minutes.`] : []),
        ],
        irreversible: true,
        type_to_confirm: input.topic,
        validated_by: 'gateway' as const,
      },
      // A topic that was deleted and created again has another id, so an old approval cannot hit it.
      binds: { topicId: target.topicId, partitions: target.partitions.length, groups: using.groups },
      state: target.topicId,
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('DeleteTopics', [[{ topicId: state }], 15_000], {
      operation: `deleting topic ${input.topic}`,
    });
    const gone = await until(() => everyBroker(kafka, input.topic, left => left === undefined));
    return {
      status: gone ? 'verified' : 'accepted_pending',
      summary: gone ? `Topic ${input.topic} no longer exists.` : `Kafka is still deleting ${input.topic}.`,
    };
  },
});

async function recentProducers(kafka: KafkaClient, target: MetadataTopic): Promise<number> {
  const since = BigInt(Date.now() - 600_000);
  const found = (await activeProducers(kafka, target)).flatMap(p => p.producers);
  return new Set(found.filter(p => p.lastTimestamp > since).map(p => p.producerId)).size;
}
