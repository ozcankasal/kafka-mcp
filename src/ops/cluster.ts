import { z } from 'zod';
import { on, onCluster, type ReadContext, read, write } from './define.ts';
import {
  brokers,
  brokersDown,
  check,
  count,
  describeQuorum,
  type LogDir,
  logDirs,
  reassignments,
  settingOfTopics,
  topic,
  topicName,
} from './shared.ts';

interface ApiVersions {
  apiKeys: { apiKey: number; name: string; minVersion: number; maxVersion: number }[];
  supportedFeatures?: { name: string; minVersion: number; maxVersion: number }[];
  finalizedFeatures?: { name: string; maxVersionLevel: number; minVersionLevel: number }[];
}

export function apiVersions(kafka: {
  call: <T>(a: string, b: unknown[], c: { operation: string }) => Promise<T>;
}) {
  return kafka.call<ApiVersions>('ApiVersions', ['kafka-mcp', '1.0'], {
    operation: 'reading supported APIs',
  });
}

/** metadata.version is a plain number. Everybody else knows it by its release. */
const METADATA_VERSIONS =
  '3.3-IV3 3.4-IV0 3.5-IV0 3.5-IV1 3.5-IV2 3.6-IV0 3.6-IV1 3.6-IV2 3.7-IV0 3.7-IV1 3.7-IV2 3.7-IV3 3.7-IV4 3.8-IV0 3.9-IV0 4.0-IV0 4.0-IV1 4.0-IV2 4.0-IV3 4.1-IV0 4.1-IV1 4.2-IV0 4.2-IV1 4.3-IV0 4.4-IV0 4.4-IV1 4.4-IV2'.split(
    ' ',
  );
const FIRST_METADATA_VERSION = 7;

export const releaseOf = (feature: string, level: number): string | undefined =>
  feature === 'metadata.version' ? METADATA_VERSIONS[level - FIRST_METADATA_VERSION] : undefined;

const named = (feature: string, level: number): string => {
  const release = releaseOf(feature, level);
  return release ? `${level} (${release})` : String(level);
};

export const describeCluster = read({
  name: 'kafka_describe_cluster',
  title: 'Describe cluster',
  description:
    'Describe brokers, the controller quorum and feature levels. For problems use kafka_check_health.',
  toolset: 'cluster',
  action: 'cluster.read',
  input: z.object({
    include_apis: z.boolean().default(false).describe('Also list the protocol APIs the brokers support.'),
  }),
  example: {},
  needs: () => [onCluster('cluster.read')],
  run: async ({ kafka, cluster }, input) => {
    const [metadata, nodes, quorum, versions] = await Promise.all([
      kafka.metadata([]),
      brokers(kafka),
      describeQuorum(kafka),
      apiVersions(kafka),
    ]);
    const finalized = new Map(versions.finalizedFeatures?.map(f => [f.name, f.maxVersionLevel]));
    return {
      id: cluster.id,
      kafka_cluster_id: metadata.clusterId,
      environment: cluster.environment,
      brokers: nodes,
      quorum,
      features: (versions.supportedFeatures ?? []).map(f => {
        const level = finalized.get(f.name) ?? 0;
        const release = releaseOf(f.name, level);
        return {
          name: f.name,
          level,
          ...(release ? { release } : {}),
          supported: [f.minVersion, f.maxVersion],
        };
      }),
      ...(input.include_apis
        ? {
            apis: versions.apiKeys.map(a => ({
              key: a.apiKey,
              name: a.name,
              versions: [a.minVersion, a.maxVersion],
            })),
          }
        : {}),
    };
  },
});

export const checkHealth = read({
  name: 'kafka_check_health',
  title: 'Check health',
  description:
    'Find what is wrong right now: brokers down, partitions without a leader, below or at min.insync.replicas, under-replicated partitions, failed or nearly full disks, running reassignments, a lagging quorum. Start here in an incident.',
  toolset: 'cluster',
  action: 'cluster.read',
  input: z.object({}),
  example: {},
  needs: () => [onCluster('cluster.read')],
  run: async ({ kafka, can }) => {
    const [metadata, down, quorum, moving] = await Promise.all([
      kafka.metadata(null),
      brokersDown(kafka),
      describeQuorum(kafka),
      reassignments(kafka),
    ]);
    const disks = await Promise.all(
      metadata.brokers.map(async ({ nodeId }) => ({
        broker: nodeId,
        // An empty list of topics leaves out the replicas, of which there can be very many.
        directories: await logDirs(kafka, nodeId, []).catch(() => undefined),
      })),
    );
    const unhealthy = metadata.topics.flatMap(t =>
      t.partitions
        .filter(p => p.leaderId < 0 || p.isrNodes.length < p.replicaNodes.length)
        .map(p => ({ topic: t.name, ...p })),
    );
    const names = [...new Set(unhealthy.map(p => p.topic))];
    const minimums = await settingOfTopics(kafka, names, 'min.insync.replicas');
    const minimum = (name: string) => Number(minimums.get(name) ?? 1);
    const view = (list: typeof unhealthy) => {
      const visible = list.filter(p => can('topics.read', 'topic', p.topic));
      const hidden = list.length - visible.length;
      return {
        count: list.length,
        ...(hidden ? { in_topics_you_may_not_see: hidden } : {}),
        partitions: visible.slice(0, 50).map(p => ({
          topic: p.topic,
          partition: p.partitionIndex,
          leader: p.leaderId < 0 ? null : p.leaderId,
          in_sync: p.isrNodes,
          replicas: p.replicaNodes,
        })),
      };
    };
    const leaderless = unhealthy.filter(p => p.leaderId < 0);
    const led = unhealthy.filter(p => p.leaderId >= 0);
    const belowMinimum = led.filter(p => p.isrNodes.length < minimum(p.topic));
    const atMinimum = led.filter(p => p.isrNodes.length === minimum(p.topic));
    const notPreferred = metadata.topics.flatMap(t =>
      t.partitions
        .filter(p => p.leaderId >= 0 && p.leaderId !== p.replicaNodes[0])
        .map(p => ({ topic: t.name, ...p })),
    );
    const laggingVoters = quorum.voters.filter(
      v => v.id !== quorum.leader && (v.last_caught_up_ms_ago ?? 0) > 10_000,
    );
    const problems = [
      ...down.map(id => `Broker ${id} is not answering.`),
      ...(leaderless.length
        ? [`${count(leaderless.length, 'partition')} without a leader: unavailable.`]
        : []),
      ...(belowMinimum.length
        ? [
            `${count(belowMinimum.length, 'partition')} below min.insync.replicas: producers with acks=all fail.`,
          ]
        : []),
      ...(atMinimum.length
        ? [
            `${count(atMinimum.length, 'partition')} at min.insync.replicas: one more lost replica blocks producers with acks=all.`,
          ]
        : []),
      ...(unhealthy.length ? [`${count(unhealthy.length, 'partition')} under-replicated.`] : []),
      ...disks.flatMap(({ broker, directories }) =>
        directories === undefined
          ? [`The disks of broker ${broker} could not be checked.`]
          : directories.flatMap(d =>
              d.online
                ? d.total > 0n && d.free * 10n < d.total
                  ? [
                      `Broker ${broker} has ${Number((d.free * 100n) / d.total)}% of the disk of ${d.path} left.`,
                    ]
                  : []
                : [`Broker ${broker} cannot use its log directory ${d.path}: the disk failed.`],
            ),
      ),
      ...laggingVoters.map(
        v => `Controller ${v.id} has not caught up with the quorum for 10 seconds or more.`,
      ),
    ];
    return {
      status:
        leaderless.length || belowMinimum.length ? 'critical' : problems.length ? 'degraded' : 'healthy',
      problems,
      brokers: { up: metadata.brokers.map(b => b.nodeId).sort((a, b) => a - b), down },
      partitions: metadata.topics.reduce((sum, t) => sum + t.partitions.length, 0),
      leaderless: view(leaderless),
      below_min_isr: view(belowMinimum),
      at_min_isr: view(atMinimum),
      under_replicated: view(unhealthy),
      // Harmless by itself, but uneven load. kafka_elect_leaders puts it right.
      not_on_preferred_leader: view(notPreferred),
      disks: disks.flatMap(({ broker, directories }) =>
        (directories ?? []).map(d => ({
          broker,
          path: d.path,
          online: d.online,
          free_percent: d.total > 0n ? Number((d.free * 100n) / d.total) : null,
        })),
      ),
      reassignments_running: moving.length,
      quorum: { leader: quorum.leader, voters: quorum.voters },
    };
  },
});

export const describeLogDirs = read({
  name: 'kafka_describe_log_dirs',
  title: 'Describe log directories',
  description:
    'Show disk use per broker and log directory, and the largest topics on each. With a topic, every replica of it: size, how far it is behind and whether it is moving in.',
  toolset: 'cluster',
  action: 'cluster.read',
  input: z.object({
    brokers: z.array(z.number().int()).optional().describe('Broker ids. All when left out.'),
    top: z.number().int().min(1).max(100).default(10).describe('How many topics to list per broker.'),
    topic: topicName.optional().describe('Show the replicas of this topic instead of the largest topics.'),
  }),
  example: { brokers: [1], top: 5 },
  needs: input => [
    onCluster('cluster.read'),
    ...(input.topic ? [on('topics.read', 'topic', input.topic)] : []),
  ],
  run: async ({ kafka, can }, input) => {
    const live = await kafka.brokerIds();
    const indexes = input.topic
      ? (await topic(kafka, input.topic)).partitions.map(p => p.partitionIndex)
      : [];
    return {
      brokers: await Promise.all(
        live
          .filter(id => input.brokers?.includes(id) ?? true)
          .map(async id => {
            const wanted = input.topic ? [{ name: input.topic, partitions: indexes }] : null;
            return {
              id,
              directories: (await logDirs(kafka, id, wanted)).map(d => ({
                path: d.path,
                online: d.online,
                disk_bytes: d.total,
                free_bytes: d.free,
                partitions: d.replicas.filter(r => !r.future).length,
                moving_in: d.replicas.filter(r => r.future).length,
                ...(input.topic
                  ? {
                      replicas: d.replicas.map(r => ({
                        partition: r.partition,
                        bytes: r.size,
                        behind: r.lag,
                        ...(r.future ? { moving_in: true } : {}),
                      })),
                    }
                  : { largest_topics: largest(d.replicas, input.top, can) }),
              })),
            };
          }),
      ),
    };
  },
});

function largest(replicas: LogDir['replicas'], top: number, can: ReadContext['can']) {
  const sizes = new Map<string, bigint>();
  for (const r of replicas) sizes.set(r.topic, (sizes.get(r.topic) ?? 0n) + r.size);
  return [...sizes]
    .filter(([name]) => can('topics.read', 'topic', name))
    .map(([name, bytes]) => ({ topic: name, bytes }))
    .sort((a, b) => Number(b.bytes - a.bytes))
    .slice(0, top);
}

const UPGRADE = { upgrade: 1, safe_downgrade: 2, unsafe_downgrade: 3 } as const;

export const updateFeatures = write({
  name: 'kafka_update_features',
  title: 'Update feature levels',
  description:
    'Raise or lower a finalized feature level, such as metadata.version. Many upgrades cannot be undone.',
  toolset: 'nodes',
  action: 'cluster.features.alter',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({
    feature: z.string().min(1).describe('For example metadata.version, share.version or streams.version.'),
    level: z.number().int().min(0),
    mode: z.enum(['upgrade', 'safe_downgrade', 'unsafe_downgrade']).default('upgrade'),
  }),
  example: { feature: 'transaction.version', level: 1, mode: 'safe_downgrade' },
  needs: () => [onCluster('cluster.features.alter')],
  plan: async ({ kafka, validate }, input) => {
    const versions = await apiVersions(kafka);
    const current = versions.finalizedFeatures?.find(f => f.name === input.feature)?.maxVersionLevel ?? 0;
    const update = [
      { feature: input.feature, maxVersionLevel: input.level, upgradeType: UPGRADE[input.mode] },
    ];
    const response = await validate('UpdateFeatures', [10_000, update], `checking feature ${input.feature}`);
    check(response.errorCode, response.errorMessage, `changing ${input.feature}`);
    return {
      plan: {
        title: `Set feature ${input.feature} to level ${input.level}`,
        changes: [
          {
            what: input.feature,
            before: named(input.feature, current),
            after: named(input.feature, input.level),
          },
        ],
        warnings:
          input.feature === 'metadata.version'
            ? ['Every broker and controller must already run a version that supports this level.']
            : [],
        ...(input.mode === 'unsafe_downgrade'
          ? { losses: ['Metadata that the lower level cannot represent.'] }
          : {}),
        validated_by: 'broker' as const,
      },
      binds: { current },
      state: update,
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('UpdateFeatures', [30_000, state, false], {
      operation: `updating feature ${input.feature}`,
    });
    const versions = await apiVersions(kafka);
    const now = versions.finalizedFeatures?.find(f => f.name === input.feature)?.maxVersionLevel ?? 0;
    return {
      status: now === input.level ? 'verified' : 'accepted_pending',
      summary: `Feature ${input.feature} is at level ${now}.`,
    };
  },
});
