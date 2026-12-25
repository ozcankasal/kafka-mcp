import { z } from 'zod';
import { ACTION_NAMES, type Action, RESOURCE_TYPES, type ResourceType } from '../core/policy.ts';
import { GatewayError, missing, read } from './define.ts';

export const listClusters = read({
  name: 'kafka_list_clusters',
  title: 'List clusters',
  description: 'List the Kafka clusters you may use. Start here when you do not know the cluster id.',
  toolset: 'core',
  global: true,
  action: 'cluster.read',
  input: z.object({}),
  example: {},
  needs: () => [],
  run: async ({ gateway }) => ({
    clusters: gateway.clusters().map(c => ({
      id: c.id,
      name: c.name,
      environment: c.environment,
      read_only: c.read_only,
      connect: c.connect !== undefined,
      schema_registry: c.schema_registry !== undefined,
    })),
  }),
});

export const accessExplain = read({
  name: 'kafka_access_explain',
  title: 'Explain access',
  description:
    'Explain whether you may do something, which rule decides it, and who can change that. Use it after a denied call. The answer never reveals whether the resource exists.',
  toolset: 'core',
  global: true,
  action: 'cluster.read',
  input: z.object({
    action: z.string().describe('Permission name, for example topics.create.'),
    resource: z
      .string()
      .describe('type:name, for example topic:orders.created. Cluster-wide actions use cluster:kafka.'),
    cluster: z.string().optional().describe('Cluster id. May be left out when there is only one.'),
  }),
  example: { action: 'topics.create', resource: 'topic:orders.returns' },
  needs: () => [],
  run: async ({ gateway }, input) => {
    if (!ACTION_NAMES.includes(input.action as Action)) {
      throw new GatewayError('invalid_arguments', `"${input.action}" is not a permission.`, {
        details: { permissions: ACTION_NAMES },
      });
    }
    const separator = input.resource.indexOf(':');
    const type = input.resource.slice(0, separator) as ResourceType;
    if (!RESOURCE_TYPES.includes(type)) {
      throw new GatewayError('invalid_arguments', 'Write the resource as type:name.', {
        details: { types: RESOURCE_TYPES },
      });
    }
    const visible = gateway.clusters();
    const cluster = input.cluster ?? (visible.length === 1 ? visible[0]!.id : undefined);
    if (!cluster) {
      throw new GatewayError('invalid_arguments', 'Say which cluster you mean.', {
        details: { clusters: visible.map(c => c.id) },
      });
    }
    const decision = gateway.explain(
      { action: input.action as Action, resource: { type, name: input.resource.slice(separator + 1) } },
      cluster,
    );
    return {
      allowed: decision.allowed,
      requires: decision.allowed ? decision.requires : null,
      reason: decision.reason,
      decided_by: decision.matched
        ? { role: decision.matched.role, grant: decision.matched.index + 1 }
        : null,
      ...(decision.allowed ? {} : { can_be_granted_by: gateway.grantors() }),
    };
  },
});

export const getChangeRequest = read({
  name: 'kafka_get_change_request',
  title: 'Get change request',
  description:
    'Check a change request you made. When it is approved, repeat the original call with identical arguments to apply it once.',
  toolset: 'core',
  global: true,
  action: 'cluster.read',
  input: z.object({ id: z.string().describe('The id from change_request.id.') }),
  example: { id: 'chg_8Fq2LkVx0aBd' },
  needs: () => [],
  run: async ({ gateway }, { id }) => {
    const change = gateway.change(id);
    if (!change) throw missing('Change request', id);
    const next = {
      pending: 'Wait for a decision.',
      approved: `Repeat ${change.operation} with the same arguments before it expires.`,
      rejected: 'Refused. Read the note before asking again.',
      expired: 'Nobody decided in time. Repeat the call to ask again.',
      void: 'No longer valid. Repeat the call to ask again.',
      executing: 'Being applied right now.',
      succeeded: 'Done.',
      failed: 'It was tried and failed.',
      unknown: 'The result is unknown. Read the current state before you do anything else.',
    }[change.status];
    return {
      id: change.id,
      status: change.status,
      next,
      tool: change.operation,
      cluster: change.cluster,
      arguments: change.input,
      requires: change.requirement,
      plan: change.plan,
      url: change.url,
      expires_at: new Date(change.expires_at).toISOString(),
      note: change.decision_note,
      result: change.result,
    };
  },
});
