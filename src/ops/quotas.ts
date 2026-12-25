import { z } from 'zod';
import type { KafkaClient } from '../kafka/client.ts';
import { on, onCluster, precondition, read, until, write } from './define.ts';
import { check } from './shared.ts';

const LIMITS = [
  'producer_byte_rate',
  'consumer_byte_rate',
  'request_percentage',
  'controller_mutation_rate',
  'connection_creation_rate',
] as const;

type Entity = { user?: string | undefined; client_id?: string | undefined; ip?: string | undefined };
const TYPES = [
  ['user', 'user'],
  ['client_id', 'client-id'],
  ['ip', 'ip'],
] as const;

const entity = {
  user: z.string().optional().describe('User name without "User:", or <default>.'),
  client_id: z.string().optional().describe('Client id, or <default>.'),
  ip: z.string().optional().describe('IP address, or <default>. Not together with user or client_id.'),
};

const nameOf = (value: string) => (value === '<default>' ? null : value);

async function quotas(kafka: KafkaClient): Promise<{ entity: Entity; limits: Record<string, number> }[]> {
  const response = await kafka.call<{
    entries:
      | {
          entity: { entityType: string; entityName: string | null }[];
          values: { key: string; value: number }[];
        }[]
      | null;
  }>('DescribeClientQuotas', [[], false], { operation: 'reading quotas' });
  return (response.entries ?? []).map(e => ({
    entity: Object.fromEntries(
      e.entity.map(x => [
        TYPES.find(([, wire]) => wire === x.entityType)?.[0] ?? x.entityType,
        x.entityName ?? '<default>',
      ]),
    ),
    limits: Object.fromEntries(e.values.map(v => [v.key, v.value])),
  }));
}

const same = (a: Entity, b: Entity) => TYPES.every(([k]) => a[k] === b[k]);
const describe = (e: Entity) =>
  TYPES.filter(([k]) => e[k] !== undefined)
    .map(([k]) => `${k.replace('_', ' ')} ${e[k]}`)
    .join(' and ');

export const describeQuotas = read({
  name: 'kafka_describe_quotas',
  title: 'Describe quotas',
  description: 'Show client quotas per user, client id and IP address.',
  toolset: 'quotas',
  action: 'quotas.read',
  input: z.object(entity),
  example: { user: 'orders-service' },
  needs: () => [onCluster('quotas.read')],
  run: async ({ kafka }, input) => ({
    quotas: (await quotas(kafka)).filter(q =>
      TYPES.every(([k]) => input[k] === undefined || q.entity[k] === input[k]),
    ),
  }),
});

export const alterQuotas = write({
  name: 'kafka_alter_quotas',
  title: 'Change quotas',
  description:
    'Set or remove limits for a user, a client id, both together, or an IP address. Byte rates count per broker.',
  toolset: 'quotas',
  action: 'quotas.alter',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  input: z.object({
    ...entity,
    set: z.partialRecord(z.enum(LIMITS), z.number().positive()).default({}),
    remove: z.array(z.enum(LIMITS)).default([]),
  }),
  example: { user: 'orders-service', set: { producer_byte_rate: 10485760 } },
  needs: input => {
    const names = TYPES.filter(([k]) => input[k] !== undefined).map(([k]) =>
      on('quotas.alter', 'principal', k === 'user' ? `User:${input.user}` : `${k}:${input[k]}`),
    );
    return names.length ? names : [onCluster('quotas.alter')];
  },
  plan: async ({ kafka, validate }, input) => {
    const who: Entity = { user: input.user, client_id: input.client_id, ip: input.ip };
    const named = TYPES.filter(([k]) => who[k] !== undefined);
    precondition(named.length > 0, 'Name a user, a client id or an IP address.');
    precondition(
      input.ip === undefined || named.length === 1,
      'An IP address cannot be combined with other names.',
    );
    const limits = [...Object.keys(input.set), ...input.remove];
    precondition(limits.length > 0, 'Name at least one limit to set or remove.');
    const request = [
      {
        entities: named.map(([k, wire]) => ({ entityType: wire, entityName: nameOf(who[k]!) })),
        ops: [
          ...Object.entries(input.set).map(([key, value]) => ({ key, value, remove: false })),
          ...input.remove.map(key => ({ key, value: 0, remove: true })),
        ],
      },
    ];
    const response = await validate('AlterClientQuotas', [request], `checking quotas of ${describe(who)}`);
    check(
      response.entries[0].errorCode,
      response.entries[0].errorMessage,
      `changing quotas of ${describe(who)}`,
    );
    const before = (await quotas(kafka)).find(q => same(q.entity, who))?.limits ?? {};
    const restore = Object.fromEntries(limits.filter(l => l in before).map(l => [l, before[l]!]));
    return {
      plan: {
        title: `Change quotas of ${describe(who)}`,
        changes: limits.map(l => ({
          what: l,
          before: before[l]?.toString() ?? null,
          after: input.set[l as keyof typeof input.set]?.toString() ?? null,
        })),
        warnings: [
          'Byte rates apply per broker. With three brokers a client can reach three times the number.',
        ],
        rollback: {
          tool: 'kafka_alter_quotas',
          arguments: {
            ...Object.fromEntries(named.map(([k]) => [k, who[k]])),
            set: restore,
            remove: limits.filter(l => !(l in before)),
          },
        },
        validated_by: 'broker' as const,
      },
      binds: { who, before },
      state: { request, who },
    };
  },
  apply: async ({ kafka, writer }, input, { state }) => {
    await writer.call('AlterClientQuotas', [state.request, false], {
      operation: `changing quotas of ${describe(state.who)}`,
    });
    const done = await until(async () => {
      const now = (await quotas(kafka)).find(q => same(q.entity, state.who))?.limits ?? {};
      return (
        Object.entries(input.set).every(([k, v]) => now[k] === v) && input.remove.every(k => !(k in now))
      );
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Quotas of ${describe(state.who)} ${done ? 'were read back and match' : 'were accepted'}.`,
    };
  },
});
