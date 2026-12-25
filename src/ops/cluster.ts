import { z } from 'zod';
import { onCluster, read, write } from './define.ts';
import { brokersDown, check, configs, count, describeQuorum, reassignments } from './shared.ts';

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
    const [metadata, quorum, versions] = await Promise.all([
      kafka.metadata([]),
      describeQuorum(kafka),
      apiVersions(kafka),
    ]);
    const finalized = new Map(versions.finalizedFeatures?.map(f => [f.name, f.maxVersionLevel]));
    return {
      id: cluster.id,
      kafka_cluster_id: metadata.clusterId,
      environment: cluster.environment,
      brokers: metadata.brokers
        .toSorted((a, b) => a.nodeId - b.nodeId)
        .map(b => ({ id: b.nodeId, address: `${b.host}:${b.port}`, rack: b.rack })),
      quorum,
      features: (versions.supportedFeatures ?? []).map(f => ({
        name: f.name,
        level: finalized.get(f.name) ?? 0,
        supported: [f.minVersion, f.maxVersion],
      })),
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
    'Find what is wrong right now: brokers down, partitions without a leader or below min.insync.replicas, under-replicated partitions, running reassignments, a lagging quorum. Start here in an incident.',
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
    const unhealthy = metadata.topics.flatMap(t =>
      t.partitions
        .filter(p => p.leaderId < 0 || p.isrNodes.length < p.replicaNodes.length)
        .map(p => ({ topic: t.name, ...p })),
    );
    const names = [...new Set(unhealthy.map(p => p.topic))];
    const minimums = new Map<string, number>();
    if (names.length) {
      const read = await configs(
        kafka,
        names.slice(0, 200).map(name => ({ type: 'topic' as const, name, keys: ['min.insync.replicas'] })),
      );
      for (const [i, entries] of read.entries()) minimums.set(names[i]!, Number(entries[0]?.value ?? 1));
    }
    const view = (list: typeof unhealthy) => ({
      count: list.length,
      // Topics the caller may not see are counted but not named.
      partitions: list
        .filter(p => can('topics.read', 'topic', p.topic))
        .slice(0, 50)
        .map(p => ({
          topic: p.topic,
          partition: p.partitionIndex,
          in_sync: p.isrNodes,
          replicas: p.replicaNodes,
        })),
    });
    const leaderless = unhealthy.filter(p => p.leaderId < 0);
    const belowMinimum = unhealthy.filter(
      p => p.leaderId >= 0 && p.isrNodes.length < (minimums.get(p.topic) ?? 1),
    );
    const notPreferred = metadata.topics.flatMap(t =>
      t.partitions.filter(p => p.leaderId >= 0 && p.leaderId !== p.replicaNodes[0]),
    ).length;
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
      ...(unhealthy.length ? [`${count(unhealthy.length, 'partition')} under-replicated.`] : []),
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
      under_replicated: view(unhealthy),
      not_on_preferred_leader: notPreferred,
      reassignments_running: moving.length,
      quorum: { leader: quorum.leader, voters: quorum.voters },
    };
  },
});

export const describeLogDirs = read({
  name: 'kafka_describe_log_dirs',
  title: 'Describe log directories',
  description: 'Show disk use per broker and log directory, and the largest topics on each.',
  toolset: 'cluster',
  action: 'cluster.read',
  input: z.object({
    brokers: z.array(z.number().int()).optional().describe('Broker ids. All when left out.'),
    top: z.number().int().min(1).max(100).default(10).describe('How many topics to list per broker.'),
  }),
  example: { brokers: [1], top: 5 },
  needs: () => [onCluster('cluster.read')],
  run: async ({ kafka, can }, input) => {
    const live = await kafka.brokerIds();
    return {
      brokers: await Promise.all(
        live
          .filter(id => input.brokers?.includes(id) ?? true)
          .map(async id => {
            const response = await kafka.call<{
              results: {
                errorCode: number;
                logDir: string;
                totalBytes: bigint;
                usableBytes: bigint;
                topics: { name: string; partitions: { partitionSize: bigint; isFutureKey: boolean }[] }[];
              }[];
            }>('DescribeLogDirs', [null], { node: id, operation: `reading log directories of broker ${id}` });
            return {
              id,
              directories: response.results.map(d => ({
                path: d.logDir,
                online: d.errorCode === 0,
                disk_bytes: d.totalBytes,
                free_bytes: d.usableBytes,
                partitions: d.topics.reduce((n, t) => n + t.partitions.length, 0),
                moving_in: d.topics.reduce((n, t) => n + t.partitions.filter(p => p.isFutureKey).length, 0),
                largest_topics: d.topics
                  .filter(t => can('topics.read', 'topic', t.name))
                  .map(t => ({
                    topic: t.name,
                    bytes: t.partitions.reduce((n, p) => n + p.partitionSize, 0n),
                  }))
                  .sort((a, b) => Number(b.bytes - a.bytes))
                  .slice(0, input.top),
              })),
            };
          }),
      ),
    };
  },
});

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
  example: { feature: 'share.version', level: 1 },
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
        changes: [{ what: input.feature, before: String(current), after: String(input.level) }],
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
