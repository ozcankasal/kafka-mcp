import { z } from 'zod';
import { canonicalJson } from '../core/canonical.ts';
import {
  GatewayError,
  on,
  onCluster,
  paginate,
  precondition,
  type ReadContext,
  read,
  until,
  write,
} from './define.ts';
import { count, page } from './shared.ts';

const connectorName = z
  .string()
  .min(1)
  .max(200)
  .regex(/^[^/\p{Cc}]+$/u);

interface Status {
  name: string;
  connector: { state: string; worker_id: string };
  tasks: { id: number; state: string; worker_id: string; trace?: string }[];
  type: string;
}
interface Info {
  name: string;
  config: Record<string, string>;
  tasks: { connector: string; task: number }[];
  type: string;
}

/** Settings that never hold a secret. Any other value is hidden, because its name may be the only hint. */
const VISIBLE =
  /^(name|connector\.class|tasks\.max|topics|topics\.regex|topic|file|batch\.size|poll\.interval\.ms|exactly\.once\.support|transaction\.boundary|offsets\.storage\.topic|(key|value|header)\.converter(\.schemas\.enable)?|errors\.[a-z.]+|transforms|transforms\.[^.]+\.(type|negate|predicate|field|fields|regex|replacement|topic\.format|timestamp\.format)|predicates|predicates\.[^.]+\.(type|name|pattern)|topic\.creation\.[a-zA-Z.]+)$/;

/** References that Connect resolves on the worker, such as ${file:/run/secrets/db:password}. */
const REFERENCE = /^\$\{[a-z]+:[^}]+\}$/;

function visible(
  context: Pick<ReadContext, 'cluster'>,
  config: Record<string, string>,
): Record<string, string> {
  const extra = new Set(context.cluster.connect?.visible_config_keys);
  return Object.fromEntries(
    Object.entries(config)
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .map(([k, v]) => [k, VISIBLE.test(k) || extra.has(k) || REFERENCE.test(v) ? v : '(hidden)']),
  );
}

const redactConfig = (config: Record<string, string | null>) =>
  Object.fromEntries(
    Object.entries(config).map(([k, v]) => [
      k,
      v === null || VISIBLE.test(k) || REFERENCE.test(v) ? v : '(hidden)',
    ]),
  );

export const describeConnect = read({
  name: 'kafka_describe_connect',
  title: 'Describe Connect cluster',
  description: 'Show the Kafka Connect version, worker health and log levels.',
  toolset: 'connect',
  action: 'connectors.read',
  input: z.object({ loggers: z.boolean().default(false).describe('Include the configured log levels.') }),
  example: { loggers: true },
  needs: () => [onCluster('connectors.read')],
  run: async context => {
    const rest = context.connect();
    const [info, health, loggers] = await Promise.all([
      rest.get<{ version: string; kafka_cluster_id: string }>([]),
      rest.find<{ status: string; message: string }>(['health']),
      rest.find<Record<string, { level: string }>>(['admin', 'loggers']),
    ]);
    return {
      version: info.version,
      kafka_cluster_id: info.kafka_cluster_id,
      health: health ?? null,
      loggers: loggers ? Object.fromEntries(Object.entries(loggers).map(([k, v]) => [k, v.level])) : null,
    };
  },
});

export const listConnectors = read({
  name: 'kafka_list_connectors',
  title: 'List connectors',
  description: 'List connectors you may see, with type, state and failed tasks.',
  toolset: 'connect',
  action: 'connectors.read',
  input: z.object({ contains: z.string().optional(), ...page }),
  example: {},
  needs: () => [],
  run: async (context, input) => {
    const all = await context
      .connect()
      .get<Record<string, { status: Status; info: Info }>>(['connectors'], { expand: ['status', 'info'] });
    const found = Object.values(all)
      .filter(c => !input.contains || c.info.name.includes(input.contains))
      .filter(c => context.can('connectors.read', 'connector', c.info.name));
    const { items, ...rest } = paginate(context, found, c => c.info.name, input);
    return {
      connectors: items.map(({ info, status }) => ({
        name: info.name,
        type: info.type,
        class: info.config['connector.class'],
        state: status.connector.state,
        tasks: status.tasks.length,
        failed_tasks: status.tasks.filter(t => t.state === 'FAILED').map(t => t.id),
      })),
      ...rest,
    };
  },
});

export const describeConnector = read({
  name: 'kafka_describe_connector',
  title: 'Describe connector',
  description:
    'Show state, tasks with their errors, settings, topics and offsets of a connector. Values that could be secrets are hidden.',
  toolset: 'connect',
  action: 'connectors.read',
  untrusted: true,
  input: z.object({ connector: connectorName }),
  example: { connector: 'shipped-to-file' },
  needs: input => [on('connectors.read', 'connector', input.connector)],
  run: async (context, { connector }) => {
    const rest = context.connect();
    const at = ['connectors', connector];
    const [info, status, topics, offsets] = await Promise.all([
      rest.get<Info>(at),
      rest.find<Status>([...at, 'status']),
      rest.find<Record<string, { topics: string[] }>>([...at, 'topics']),
      rest.find<{ offsets: unknown[] }>([...at, 'offsets']).catch(() => undefined),
    ]);
    return {
      name: connector,
      type: info.type,
      state: status?.connector.state ?? 'UNASSIGNED',
      worker: status?.connector.worker_id ?? null,
      tasks: status?.tasks.map(t => ({
        id: t.id,
        state: t.state,
        worker: t.worker_id,
        // The first lines name the cause. The rest is a Java stack trace.
        ...(t.trace ? { error: t.trace.split('\n').slice(0, 3).join('\n').slice(0, 1_000) } : {}),
      })),
      config: visible(context, info.config),
      topics: topics?.[connector]?.topics ?? [],
      offsets: offsets?.offsets ?? null,
    };
  },
});

export const listConnectorPlugins = read({
  name: 'kafka_list_connector_plugins',
  title: 'List connector plugins',
  description:
    'List installed connector plugins and which of them may be used, or the settings of one plugin.',
  toolset: 'connect',
  action: 'connectors.read',
  input: z.object({ plugin: z.string().optional().describe('Class name, to see its settings.') }),
  example: { plugin: 'org.apache.kafka.connect.file.FileStreamSinkConnector' },
  needs: () => [onCluster('connectors.read')],
  run: async (context, input) => {
    const rest = context.connect();
    if (input.plugin) {
      const settings = await rest.get<
        {
          name: string;
          type: string;
          required: boolean;
          default_value: string | null;
          importance: string;
          documentation: string;
        }[]
      >(['connector-plugins', input.plugin, 'config']);
      return {
        plugin: input.plugin,
        settings: settings.map(s => ({
          name: s.name,
          type: s.type,
          required: s.required,
          default: s.default_value,
          importance: s.importance,
          documentation: s.documentation,
        })),
      };
    }
    const allowed = new Set(context.cluster.connect?.allowed_plugins);
    const plugins = await rest.get<{ class: string; type: string; version: string }[]>(
      ['connector-plugins'],
      {
        connectorsOnly: false,
      },
    );
    return {
      plugins: plugins.map(p => ({
        ...p,
        ...(p.type === 'source' || p.type === 'sink' ? { may_be_used: allowed.has(p.class) } : {}),
      })),
    };
  },
});

interface Validation {
  error_count: number;
  configs: { value: { name: string; errors: string[] } }[];
}

export const applyConnector = write({
  name: 'kafka_apply_connector',
  title: 'Create or change connector',
  description:
    'Create a connector, replace its settings, or merge changes into them. Connect validates everything during dry_run. Refer to secrets as ${file:path:key} instead of writing them.',
  toolset: 'connect',
  action: 'connectors.alter',
  identity: 'none',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({
    connector: connectorName,
    config: z.record(z.string(), z.string().nullable()).describe('With merge, null removes a setting.'),
    merge: z.boolean().default(false).describe('Change only the given settings of an existing connector.'),
    initial_state: z
      .enum(['RUNNING', 'PAUSED', 'STOPPED'])
      .default('RUNNING')
      .describe('For a new connector.'),
  }),
  example: {
    connector: 'orders-to-file',
    config: {
      'connector.class': 'org.apache.kafka.connect.file.FileStreamSinkConnector',
      topics: 'orders.created',
      file: '/tmp/orders.txt',
    },
  },
  needs: input => [on('connectors.alter', 'connector', input.connector)],
  redact: input => ({ ...input, config: redactConfig(input.config) }),
  plan: async (context, input) => {
    const rest = context.connect();
    const current = await rest.find<Info>(['connectors', input.connector]);
    precondition(
      !input.merge || current,
      `Connector "${input.connector}" does not exist, so there is nothing to merge into.`,
    );
    const merged: Record<string, string | null> = {
      ...(input.merge ? current!.config : {}),
      ...input.config,
    };
    const config = Object.fromEntries(
      Object.entries(merged).filter((e): e is [string, string] => e[1] !== null),
    );
    const plugin = config['connector.class'];
    precondition(plugin, 'The setting connector.class is required.');
    // A connector class is code that runs with the rights of the Connect worker.
    if (!context.cluster.connect?.allowed_plugins.includes(plugin)) {
      throw new GatewayError(
        'denied',
        `The connector class ${plugin} is not in the allowed_plugins of this gateway.`,
        {
          next: { tool: 'kafka_list_connector_plugins' },
        },
      );
    }
    const overrides = Object.keys(config).filter(k => /^(producer|consumer|admin)\.override\./.test(k));
    precondition(
      overrides.length === 0,
      `${overrides.join(', ')}: a connector must use the identity of its worker.`,
    );
    config.name = input.connector;
    const result = await rest.check<Validation>(['connector-plugins', plugin, 'config', 'validate'], config);
    const errors = result?.configs.flatMap(c => c.value.errors.map(e => `${c.value.name}: ${e}`)) ?? [];
    if (errors.length) {
      throw new GatewayError(
        'invalid_arguments',
        `Connect refused the settings. ${errors.join(' ')}`.slice(0, 2_000),
      );
    }
    const before = current ? visible(context, current.config) : {};
    const after = visible(context, config);
    const names = [...new Set([...Object.keys(before), ...Object.keys(after)])].sort();
    const changed = names.filter(n => current?.config[n] !== config[n] && n !== 'name');
    precondition(changed.length > 0, `Connector "${input.connector}" has these settings already.`);
    const plainSecrets = Object.entries(config).filter(
      ([k, v]) => /pass|secret|token|credential|key$/i.test(k) && !REFERENCE.test(v),
    );
    return {
      plan: {
        title: `${current ? 'Change' : 'Create'} connector ${input.connector}`,
        changes: changed.map(n => ({ what: n, before: before[n] ?? null, after: after[n] ?? null })),
        warnings: [
          ...(current ? ['The connector restarts with the new settings.'] : []),
          ...(plainSecrets.length
            ? [
                `${plainSecrets.map(([k]) => k).join(', ')} looks like a secret in plain text. Connect stores it readable.`,
              ]
            : []),
        ],
        ...(current
          ? {}
          : { rollback: { tool: 'kafka_delete_connector', arguments: { connector: input.connector } } }),
        validated_by: 'gateway' as const,
      },
      binds: { before: current?.config ?? null, after: config },
      state: { config, exists: current !== undefined },
    };
  },
  apply: async (context, input, { state }) => {
    const rest = context.connectWriter();
    if (!state.exists) {
      await rest.send('POST', ['connectors'], {
        body: { name: input.connector, config: state.config, initial_state: input.initial_state },
      });
    } else if (input.merge) {
      await rest.send('PATCH', ['connectors', input.connector, 'config'], { body: input.config });
    } else {
      await rest.send('PUT', ['connectors', input.connector, 'config'], { body: state.config });
    }
    let status: Status | undefined;
    const wanted = state.exists ? undefined : input.initial_state;
    const done = await until(async () => {
      status = await context.connect().find<Status>(['connectors', input.connector, 'status']);
      return status !== undefined && (wanted === undefined || status.connector.state === wanted);
    }, 10_000);
    const failed = status?.tasks.filter(t => t.state === 'FAILED').length ?? 0;
    return {
      status: failed ? 'failed' : done ? 'verified' : 'accepted_pending',
      summary: failed
        ? `Connect took the settings, but ${count(failed, 'task')} failed. See kafka_describe_connector.`
        : `Connector ${input.connector} is ${status?.connector.state ?? 'starting'}.`,
    };
  },
});

export const controlConnector = write({
  name: 'kafka_control_connector',
  title: 'Control connector',
  description:
    'Pause, resume, stop or restart a connector, restart one task, or forget which topics it used. stop also releases its tasks.',
  toolset: 'connect',
  action: 'connectors.control',
  identity: 'none',
  destructive: false,
  idempotent: true,
  input: z.object({
    connector: connectorName,
    command: z.enum(['pause', 'resume', 'stop', 'restart', 'restart_failed', 'restart_task', 'reset_topics']),
    task: z.number().int().min(0).optional().describe('For restart_task.'),
  }),
  example: { connector: 'shipped-to-file', command: 'restart_failed' },
  needs: input => [on('connectors.control', 'connector', input.connector)],
  plan: async (context, input) => {
    precondition(
      (input.command === 'restart_task') === (input.task !== undefined),
      'A task goes with restart_task only.',
    );
    const status = await context.connect().get<Status>(['connectors', input.connector, 'status']);
    const goal = { pause: 'PAUSED', resume: 'RUNNING', stop: 'STOPPED' }[input.command as 'pause'];
    if (input.task !== undefined) {
      precondition(
        status.tasks.some(t => t.id === input.task),
        `Connector ${input.connector} has no task ${input.task}.`,
      );
    }
    return {
      plan: {
        title:
          `${input.command.replace('_', ' ').replace(/^./, c => c.toUpperCase())} ${input.task ?? ''} of ${input.connector}`.replace(
            '  ',
            ' ',
          ),
        changes: [{ what: 'state', before: status.connector.state, after: goal ?? 'RUNNING' }],
        validated_by: 'gateway' as const,
      },
      binds: { command: input.command },
      state: goal,
    };
  },
  apply: async (context, input, { state: goal }) => {
    const rest = context.connectWriter();
    const at = ['connectors', input.connector];
    if (goal) await rest.send('PUT', [...at, input.command]);
    else if (input.command === 'restart_task')
      await rest.send('POST', [...at, 'tasks', String(input.task), 'restart']);
    else if (input.command === 'reset_topics') await rest.send('PUT', [...at, 'topics', 'reset']);
    else {
      await rest.send('POST', [...at, 'restart'], {
        query: { includeTasks: true, onlyFailed: input.command === 'restart_failed' },
      });
    }
    let status: Status | undefined;
    const done = await until(async () => {
      status = await context.connect().get<Status>([...at, 'status']);
      return goal
        ? status.connector.state === goal
        : status.connector.state === 'RUNNING' && status.tasks.every(t => t.state === 'RUNNING');
    }, 10_000);
    return {
      status: done || input.command === 'reset_topics' ? 'verified' : 'accepted_pending',
      summary: `Connector ${input.connector} is ${status?.connector.state ?? 'unknown'}.`,
    };
  },
});

interface ConnectorOffsets {
  offsets: { partition: unknown; offset: unknown }[];
}
/** By partition, whatever order its fields are in. */
const byPartition = ({ offsets }: ConnectorOffsets) =>
  new Map(offsets.map(o => [canonicalJson(o.partition), o.offset]));

export const alterConnectorOffsets = write({
  name: 'kafka_alter_connector_offsets',
  title: 'Change connector offsets',
  description:
    'Set or reset the offsets of a stopped connector, so that it reads some of its input again or skips it. Read the current ones with kafka_describe_connector.',
  toolset: 'connect',
  action: 'connectors.offsets.alter',
  identity: 'none',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({
    connector: connectorName,
    offsets: z
      .array(
        z.object({
          partition: z.record(z.string(), z.unknown()),
          offset: z.record(z.string(), z.unknown()).nullable(),
        }),
      )
      .min(1)
      .max(500)
      .optional()
      .describe(
        'Exact entries, as kafka_describe_connector returns them. A null offset forgets the partition.',
      ),
    reset_all: z.boolean().default(false).describe('Forget every offset, instead of offsets.'),
  }),
  example: {
    connector: 'shipped-archive',
    offsets: [
      { partition: { kafka_topic: 'orders.shipped', kafka_partition: 0 }, offset: { kafka_offset: 100 } },
    ],
  },
  needs: input => [on('connectors.offsets.alter', 'connector', input.connector)],
  plan: async (context, input) => {
    precondition(input.reset_all !== (input.offsets !== undefined), 'Give either offsets or reset_all.');
    const rest = context.connect();
    const at = ['connectors', input.connector];
    const [status, current] = await Promise.all([
      rest.get<Status>([...at, 'status']),
      rest.get<ConnectorOffsets>([...at, 'offsets']),
    ]);
    precondition(
      status.connector.state === 'STOPPED',
      `Connector ${input.connector} is ${status.connector.state}. Stop it first.`,
      'Use kafka_control_connector with command stop.',
    );
    const text = (v: unknown) => (v === null ? null : JSON.stringify(v));
    const before = byPartition(current);
    return {
      plan: {
        title: `${input.reset_all ? 'Forget all' : 'Change'} offsets of connector ${input.connector}`,
        changes: input.reset_all
          ? current.offsets.map(o => ({
              what: JSON.stringify(o.partition),
              before: text(o.offset),
              after: null,
            }))
          : input.offsets!.map(o => ({
              what: JSON.stringify(o.partition),
              before: text(before.get(canonicalJson(o.partition)) ?? null),
              after: text(o.offset),
            })),
        warnings: ['Going back writes data to the target again. Going forward skips it.'],
        ...(current.offsets.length
          ? {
              rollback: {
                tool: 'kafka_alter_connector_offsets',
                arguments: { connector: input.connector, offsets: current.offsets },
              },
            }
          : {}),
        validated_by: 'gateway' as const,
      },
      binds: { current: current.offsets },
      state: null,
    };
  },
  apply: async (context, input) => {
    const { body } = await context
      .connectWriter()
      .send<{ message: string }>(
        input.reset_all ? 'DELETE' : 'PATCH',
        ['connectors', input.connector, 'offsets'],
        {
          ...(input.reset_all ? {} : { body: { offsets: input.offsets } }),
        },
      );
    const done = await until(async () => {
      const now = byPartition(
        await context.connect().get<ConnectorOffsets>(['connectors', input.connector, 'offsets']),
      );
      const left = [...now.values()].filter(offset => offset !== null);
      if (input.reset_all) return left.length === 0;
      return input.offsets!.every(
        o => canonicalJson(now.get(canonicalJson(o.partition)) ?? null) === canonicalJson(o.offset),
      );
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: body?.message ?? 'Connect changed the offsets.',
    };
  },
});

export const deleteConnector = write({
  name: 'kafka_delete_connector',
  title: 'Delete connector',
  description: 'Delete a connector and stop its tasks.',
  toolset: 'connect',
  action: 'connectors.delete',
  identity: 'none',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ connector: connectorName }),
  example: { connector: 'shipped-to-file' },
  needs: input => [on('connectors.delete', 'connector', input.connector)],
  plan: async (context, input) => {
    const info = await context.connect().get<Info>(['connectors', input.connector]);
    return {
      plan: {
        title: `Delete connector ${input.connector}`,
        changes: Object.entries(visible(context, info.config)).map(([what, before]) => ({
          what,
          before,
          after: null,
        })),
        losses: ['The settings, including those hidden here.'],
        warnings: ['A new connector with the same name continues from the old offsets.'],
        irreversible: true,
        type_to_confirm: input.connector,
        validated_by: 'gateway' as const,
      },
      binds: { config: info.config },
      state: null,
    };
  },
  apply: async (context, input) => {
    await context.connectWriter().send('DELETE', ['connectors', input.connector]);
    const done = await until(
      async () => (await context.connect().find(['connectors', input.connector])) === undefined,
    );
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Connector ${input.connector} ${done ? 'no longer exists' : 'is being deleted'}.`,
    };
  },
});

export const alterConnectLogger = write({
  name: 'kafka_alter_connect_logger',
  title: 'Change Connect log level',
  description:
    'Change a log level on every Connect worker until they restart, for example to debug a connector.',
  toolset: 'connect',
  action: 'connectors.control',
  identity: 'none',
  destructive: false,
  idempotent: true,
  input: z.object({
    logger: z.string().min(1).max(200),
    level: z.enum(['ERROR', 'WARN', 'INFO', 'DEBUG', 'TRACE']),
  }),
  example: { logger: 'org.apache.kafka.connect.file', level: 'DEBUG' },
  needs: () => [onCluster('connectors.control')],
  plan: async (context, input) => {
    const loggers = await context.connect().get<Record<string, { level: string }>>(['admin', 'loggers']);
    const before = loggers[input.logger]?.level ?? null;
    return {
      plan: {
        title: `Set log level of ${input.logger} to ${input.level}`,
        changes: [{ what: input.logger, before, after: input.level }],
        warnings: ['DEBUG', 'TRACE'].includes(input.level)
          ? ['Detailed logs can contain record content.']
          : [],
        validated_by: 'gateway' as const,
      },
      binds: { before },
      state: null,
    };
  },
  apply: async (context, input) => {
    await context.connectWriter().send('PUT', ['admin', 'loggers', input.logger], {
      query: { scope: 'cluster' },
      body: { level: input.level },
    });
    return {
      status: 'accepted_pending',
      summary: `The workers were told to log ${input.logger} at ${input.level}.`,
    };
  },
});
