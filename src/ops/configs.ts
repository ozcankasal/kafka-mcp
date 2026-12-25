import { listConfigResourcesV1 } from '@platformatic/kafka/apis';
import { z } from 'zod';
import { GatewayError, type Need, on, onCluster, precondition, read, until, write } from './define.ts';
import { CONFIG_TYPE, type ConfigResource, check, configs, count, topicName } from './shared.ts';

const RESOURCES = ['topic', 'broker', 'broker_logger', 'group', 'client_metrics'] as const;

const target = {
  type: z.enum(RESOURCES),
  name: z
    .string()
    .default('')
    .describe(
      'Topic, group or subscription name, or broker id. Empty with type broker means the cluster-wide default.',
    ),
};

function needs(type: ConfigResource, name: string, action: 'read' | 'alter'): Need[] {
  if (type === 'topic')
    return [on(action === 'read' ? 'topics.read' : 'topics.configs.alter', 'topic', name)];
  const permission = action === 'read' ? 'cluster.configs.read' : 'cluster.configs.alter';
  if (type === 'group') return [on(permission, 'group', name)];
  return [onCluster(permission)];
}

function nodeOf(type: ConfigResource, name: string): number | undefined {
  if (type !== 'broker' && type !== 'broker_logger') return undefined;
  if (type === 'broker' && name === '') return undefined;
  const id = Number(name);
  if (name === '' || !Number.isInteger(id) || id < 0) {
    throw new GatewayError('invalid_arguments', 'For brokers the name is the broker id, for example "1".');
  }
  return id;
}

export const describeConfigs = read({
  name: 'kafka_describe_configs',
  title: 'Describe settings',
  description:
    'Show settings of a topic, broker, broker logger, group or client-metrics subscription, and where each value comes from. By default only changed values.',
  toolset: 'configs',
  action: 'cluster.configs.read',
  input: z.object({
    ...target,
    contains: z.string().optional().describe('Only settings whose name contains this text.'),
    all: z.boolean().default(false).describe('Include values that are still at the Kafka default.'),
    documentation: z.boolean().default(false).describe('Include what each setting does.'),
  }),
  example: { type: 'topic', name: 'orders.created', contains: 'retention', all: true },
  needs: input => (input.name === '' && input.type === 'topic' ? [] : needs(input.type, input.name, 'read')),
  run: async ({ kafka, can }, input) => {
    if (input.name === '' && (input.type === 'group' || input.type === 'client_metrics')) {
      const response = await kafka.call(listConfigResourcesV1.api, [[CONFIG_TYPE[input.type]]], {
        operation: `listing ${input.type} settings`,
      });
      return {
        type: input.type,
        configured: response.configResources
          .map(r => r.resourceName)
          .filter(name => input.type !== 'group' || can('cluster.configs.read', 'group', name)),
      };
    }
    precondition(input.name !== '' || input.type === 'broker', `Say which ${input.type} you mean.`);
    if (input.type === 'topic') topicName.parse(input.name);
    const node = nodeOf(input.type, input.name);
    const [entries = []] = await configs(
      kafka,
      [{ type: input.type, name: input.name, node }],
      input.documentation,
    );
    const wanted = entries
      .filter(c => input.all || c.source !== 'kafka default')
      .filter(c => !input.contains || c.name.includes(input.contains))
      .sort((a, b) => (a.name < b.name ? -1 : 1));
    return {
      type: input.type,
      name: input.name || '(cluster-wide default)',
      settings: wanted.map(({ sensitive, read_only, ...c }) => ({
        ...c,
        ...(sensitive ? { sensitive } : {}),
        ...(read_only ? { read_only } : {}),
      })),
      hidden_defaults: input.all ? 0 : entries.filter(c => c.source === 'kafka default').length,
    };
  },
});

/** Listeners, credentials, authorization and code loading belong to whoever deploys the brokers. */
const NOT_THROUGH_THE_GATEWAY =
  /(^|\.)(ssl|sasl|jaas|authorizer|security|password|principal|listeners?|advertised|metric\.reporters|interceptor|class|classes|remote\.log\.(storage|metadata)\.manager)(\.|$)|^super\.users$|^listener/;

export const alterClusterConfigs = write({
  name: 'kafka_alter_cluster_configs',
  title: 'Change cluster settings',
  description:
    'Change dynamic settings of a broker, all brokers (empty name), a broker logger, a group or a client-metrics subscription. Security settings are refused. For topics use kafka_alter_topic_configs.',
  toolset: 'configs',
  action: 'cluster.configs.alter',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: input => input.type === 'broker',
  input: z.object({
    ...target,
    type: z.enum(['broker', 'broker_logger', 'group', 'client_metrics']),
    set: z.record(z.string(), z.string().max(10_000)).default({}),
    reset: z.array(z.string()).default([]).describe('Settings to return to their default.'),
  }),
  example: { type: 'group', name: 'billing-service', set: { 'consumer.session.timeout.ms': '50000' } },
  needs: input => needs(input.type, input.name, 'alter'),
  plan: async ({ kafka, validate }, input) => {
    const names = [...Object.keys(input.set), ...input.reset];
    precondition(names.length > 0, 'Name at least one setting to set or reset.');
    precondition(input.name !== '' || input.type === 'broker', `Say which ${input.type} you mean.`);
    const refused = input.type === 'broker_logger' ? [] : names.filter(n => NOT_THROUGH_THE_GATEWAY.test(n));
    if (refused.length) {
      throw new GatewayError(
        'denied',
        `${refused.join(', ')} can only be changed where the brokers are deployed, not through the gateway.`,
      );
    }
    const node = nodeOf(input.type, input.name);
    const request = [
      {
        resourceType: CONFIG_TYPE[input.type],
        resourceName: input.name,
        configs: [
          ...Object.entries(input.set).map(([name, value]) => ({ name, configOperation: 0, value })),
          ...input.reset.map(name => ({ name, configOperation: 1, value: null })),
        ],
      },
    ];
    const where = input.name ? `${input.type.replace('_', ' ')} ${input.name}` : 'all brokers';
    const response = await validate(
      'IncrementalAlterConfigs',
      [request],
      `checking settings of ${where}`,
      node,
    );
    check(response.responses[0].errorCode, response.responses[0].errorMessage, `changing ${where}`);
    const [current = []] = await configs(kafka, [{ type: input.type, name: input.name, node }]);
    const before = new Map(current.map(c => [c.name, c]));
    const own = names.filter(n => before.has(n) && before.get(n)!.source !== 'kafka default');
    return {
      plan: {
        title: `Change ${count(names.length, 'setting')} of ${where}`,
        changes: names.map(name => ({
          what: name,
          before: before.get(name)?.value ?? null,
          after: input.set[name] ?? '(default)',
        })),
        warnings: input.type === 'broker' && !input.name ? ['Applies to every broker at once.'] : [],
        rollback: {
          tool: 'kafka_alter_cluster_configs',
          arguments: {
            type: input.type,
            name: input.name,
            set: Object.fromEntries(own.map(n => [n, before.get(n)!.value ?? ''])),
            reset: names.filter(n => !own.includes(n)),
          },
        },
        validated_by: 'broker' as const,
      },
      binds: names.map(n => [n, before.get(n)?.value ?? null]),
      state: { request, node, where },
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('IncrementalAlterConfigs', [state.request, false], {
      node: state.node,
      operation: `changing ${state.where}`,
    });
    const done = await until(async () => {
      const [now = []] = await configs(kafka, [{ type: input.type, name: input.name, node: state.node }]);
      const values = new Map(now.map(c => [c.name, c.value]));
      return Object.entries(input.set).every(([name, value]) => values.get(name) === value);
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Settings of ${state.where} ${done ? 'were read back and match' : 'were accepted but are not visible yet'}.`,
    };
  },
});
