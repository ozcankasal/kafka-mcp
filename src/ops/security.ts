import { pbkdf2Sync, randomBytes } from 'node:crypto';
import { AclOperations, AclPermissionTypes, ResourcePatternTypes, ResourceTypes } from '@platformatic/kafka';
import { z } from 'zod';
import type { KafkaClient } from '../kafka/client.ts';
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
import { check, count, page } from './shared.ts';

const RESOURCE = ['topic', 'group', 'cluster', 'transactional_id', 'delegation_token', 'user'] as const;
const OPERATION = [
  'all',
  'read',
  'write',
  'create',
  'delete',
  'alter',
  'describe',
  'cluster_action',
  'describe_configs',
  'alter_configs',
  'idempotent_write',
  'create_tokens',
  'describe_tokens',
  'two_phase_commit',
] as const;
const PATTERN = ['literal', 'prefixed'] as const;

interface Acl {
  resource_type: (typeof RESOURCE)[number];
  resource_name: string;
  pattern: (typeof PATTERN)[number];
  principal: string;
  host: string;
  operation: (typeof OPERATION)[number];
  permission: 'allow' | 'deny';
}

const code = <T extends Record<string, number>>(table: T, name: string): number => table[name.toUpperCase()]!;
const label = (table: Record<string, number>, value: number): string =>
  (Object.entries(table).find(([, v]) => v === value)?.[0] ?? `unknown_${value}`).toLowerCase();

const wire = (acl: Acl) => ({
  resourceType: code(ResourceTypes, acl.resource_type),
  resourceName: acl.resource_name,
  resourcePatternType: code(ResourcePatternTypes, acl.pattern),
  principal: acl.principal,
  host: acl.host,
  operation: code(AclOperations, acl.operation),
  permissionType: code(AclPermissionTypes, acl.permission),
});

const aclKey = (acl: Acl): string =>
  [
    acl.resource_type,
    acl.resource_name,
    acl.pattern,
    acl.principal,
    acl.host,
    acl.operation,
    acl.permission,
  ].join('\0');

const sentence = (acl: Acl): string =>
  `${acl.permission === 'allow' ? 'Allow' : 'Deny'} ${acl.principal} to ${acl.operation} ${acl.resource_type} ${acl.resource_name}${acl.pattern === 'prefixed' ? '*' : ''} from ${acl.host === '*' ? 'any host' : acl.host}`;

async function allAcls(kafka: KafkaClient): Promise<Acl[]> {
  const any = 1;
  const response = await kafka.call<{
    resources: {
      resourceType: number;
      resourceName: string;
      patternType?: number;
      resourcePatternType?: number;
      acls: { principal: string; host: string; operation: number; permissionType: number }[];
    }[];
  }>(
    'DescribeAcls',
    [
      {
        resourceType: any,
        resourceName: null,
        resourcePatternType: any,
        principal: null,
        host: null,
        operation: any,
        permissionType: any,
      },
    ],
    { operation: 'listing ACLs' },
  );
  return response.resources.flatMap(r =>
    r.acls.map(a => ({
      resource_type: label(ResourceTypes, r.resourceType) as Acl['resource_type'],
      resource_name: r.resourceName,
      pattern: label(ResourcePatternTypes, (r.patternType ?? r.resourcePatternType)!) as Acl['pattern'],
      principal: a.principal,
      host: a.host,
      operation: label(AclOperations, a.operation) as Acl['operation'],
      permission: label(AclPermissionTypes, a.permissionType) as Acl['permission'],
    })),
  );
}

const filter = {
  principal: z.string().optional().describe('For example User:billing-service.'),
  resource_type: z.enum(RESOURCE).optional(),
  resource_name: z.string().optional(),
  operation: z.enum(OPERATION).optional(),
};
type Filter = { [K in keyof typeof filter]?: string | undefined };

/** Whether a rule applies to what is asked for: "*", prefixes, User:* and "all" count too. */
const applies = (acl: Acl, f: Filter): boolean =>
  (!f.principal || acl.principal === f.principal || acl.principal === 'User:*') &&
  (!f.resource_type || acl.resource_type === f.resource_type) &&
  (!f.resource_name ||
    acl.resource_name === f.resource_name ||
    (acl.pattern === 'literal' && acl.resource_name === '*') ||
    (acl.pattern === 'prefixed' && f.resource_name.startsWith(acl.resource_name))) &&
  (!f.operation || acl.operation === f.operation || acl.operation === 'all' || implied(acl, f.operation));

/** Kafka lets whoever may read, write, delete or alter something describe it as well. */
const implied = (acl: Acl, operation: string): boolean =>
  acl.permission === 'allow' &&
  ((operation === 'describe' && ['read', 'write', 'delete', 'alter'].includes(acl.operation)) ||
    (operation === 'describe_configs' && acl.operation === 'alter_configs'));

const named = (acl: Acl, f: Filter): boolean =>
  (!f.principal || acl.principal === f.principal) &&
  (!f.resource_type || acl.resource_type === f.resource_type) &&
  (!f.resource_name || acl.resource_name === f.resource_name) &&
  (!f.operation || acl.operation === f.operation);

export const listAcls = read({
  name: 'kafka_list_acls',
  title: 'List ACLs',
  description:
    'Find the Kafka ACLs that apply to a principal, a resource or an operation, for example who can write to a topic. Prefix, wildcard and "all" rules count. A deny rule beats every allow rule. These are the rules of the brokers, not of this gateway.',
  toolset: 'security',
  action: 'acls.read',
  input: z.object({
    ...filter,
    exact: z
      .boolean()
      .default(false)
      .describe('Only rules that name exactly this, without wildcards and prefixes.'),
    ...page,
  }),
  example: { resource_type: 'topic', resource_name: 'orders.created', operation: 'write' },
  needs: () => [onCluster('acls.read')],
  run: async (context, input) => {
    const found = (await allAcls(context.kafka)).filter(a =>
      input.exact ? named(a, input) : applies(a, input),
    );
    const { items, ...rest } = paginate(context, found, aclKey, input);
    return {
      acls: items,
      ...rest,
      note: 'Super users of the brokers may do everything and do not appear here.',
    };
  },
});

/** The gateway must not be able to widen its own access, or that of whoever protects the cluster. */
function guardPrincipal(context: ReadContext, principal: string): void {
  const { protected_principals, identities } = context.cluster;
  const own = [identities.reader, identities.operator, identities.admin].map(i => i?.principal);
  if (protected_principals.includes(principal) || own.includes(principal)) {
    throw new GatewayError(
      'denied',
      `${principal} is protected in the gateway configuration and cannot be changed here.`,
    );
  }
}

const aclInput = z.object({
  resource_type: z.enum(RESOURCE),
  resource_name: z.string().min(1).max(249).describe('Use kafka-cluster for the cluster.'),
  pattern: z.enum(PATTERN).default('literal'),
  principal: z.string().regex(/^User:.+/, 'use User:name'),
  host: z.string().default('*'),
  operation: z.enum(OPERATION),
  permission: z.enum(['allow', 'deny']).default('allow'),
});

export const createAcls = write({
  name: 'kafka_create_acls',
  title: 'Create ACLs',
  description:
    'Allow or deny a Kafka principal something on the brokers. Needs approval, whatever your role.',
  toolset: 'security',
  action: 'acls.create',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ acls: z.array(aclInput).min(1).max(50) }),
  example: {
    acls: [
      {
        resource_type: 'topic',
        resource_name: 'orders.',
        pattern: 'prefixed',
        principal: 'User:reporting',
        operation: 'read',
      },
      { resource_type: 'group', resource_name: 'reporting', principal: 'User:reporting', operation: 'read' },
    ],
  },
  needs: () => [onCluster('acls.create')],
  plan: async (context, input) => {
    const warnings: string[] = [];
    for (const acl of input.acls) {
      guardPrincipal(context, acl.principal);
      if (acl.permission === 'allow') {
        precondition(acl.principal !== 'User:*', 'Allowing everybody is not possible through the gateway.');
        precondition(
          !(acl.resource_type === 'cluster' && ['all', 'alter', 'cluster_action'].includes(acl.operation)),
          'Cluster-wide alter, all and cluster_action would let this principal grant itself anything.',
        );
        precondition(
          !(acl.resource_type === 'user' && acl.operation !== 'describe_tokens'),
          'Letting a principal create tokens for others is not possible through the gateway.',
        );
      }
      if (acl.resource_name === '*')
        warnings.push(`${sentence(acl)}: this covers every ${acl.resource_type}.`);
      if (acl.permission === 'deny')
        warnings.push('A deny rule wins over every allow rule. Running clients lose access at once.');
    }
    const existing = new Set((await allAcls(context.kafka)).map(aclKey));
    const fresh = input.acls.filter(a => !existing.has(aclKey(a)));
    precondition(fresh.length > 0, 'All of these ACLs exist already.');
    return {
      plan: {
        title: `Create ${count(fresh.length, 'ACL')} for ${[...new Set(fresh.map(a => a.principal))].join(', ')}`,
        changes: fresh.map(a => ({ what: 'ACL', before: null, after: sentence(a) })),
        warnings: [...new Set(warnings)],
        rollback: { tool: 'kafka_delete_acls', arguments: { acls: fresh } },
        validated_by: 'gateway' as const,
      },
      binds: { fresh },
      state: fresh as Acl[],
    };
  },
  apply: async ({ kafka, writer }, _input, { state }) => {
    await writer.call('CreateAcls', [state.map(wire)], { operation: 'creating ACLs' });
    const done = await until(async () => {
      const now = new Set((await allAcls(kafka)).map(aclKey));
      return state.every(a => now.has(aclKey(a)));
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Created ${count(state.length, 'ACL')}.`,
    };
  },
});

export const deleteAcls = write({
  name: 'kafka_delete_acls',
  title: 'Delete ACLs',
  description:
    'Delete exactly the ACLs you list, as kafka_list_acls returns them. There is no wildcard. Needs approval.',
  toolset: 'security',
  action: 'acls.delete',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ acls: z.array(aclInput).min(1).max(50) }),
  example: {
    acls: [
      {
        resource_type: 'group',
        resource_name: 'reporting-old',
        principal: 'User:reporting-old',
        operation: 'read',
      },
    ],
  },
  needs: () => [onCluster('acls.delete')],
  plan: async (context, input) => {
    for (const acl of input.acls) guardPrincipal(context, acl.principal);
    const existing = new Set((await allAcls(context.kafka)).map(aclKey));
    const missingAcl = input.acls.find(a => !existing.has(aclKey(a)));
    if (missingAcl) {
      throw new GatewayError('not_found_or_denied', `There is no such ACL: ${sentence(missingAcl)}.`, {
        next: { tool: 'kafka_list_acls' },
      });
    }
    return {
      plan: {
        title: `Delete ${count(input.acls.length, 'ACL')} of ${[...new Set(input.acls.map(a => a.principal))].join(', ')}`,
        changes: input.acls.map(a => ({ what: 'ACL', before: sentence(a), after: null })),
        warnings: input.acls.some(a => a.permission === 'deny')
          ? ['Removing a deny rule can open access that an allow rule elsewhere still grants.']
          : ['Running clients lose this access at once.'],
        rollback: { tool: 'kafka_create_acls', arguments: { acls: input.acls } },
        validated_by: 'gateway' as const,
      },
      binds: { acls: input.acls },
      state: input.acls as Acl[],
    };
  },
  apply: async ({ kafka, writer }, _input, { state }) => {
    await writer.call('DeleteAcls', [state.map(wire)], { operation: 'deleting ACLs' });
    const done = await until(async () => {
      const now = new Set((await allAcls(kafka)).map(aclKey));
      return state.every(a => !now.has(aclKey(a)));
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Deleted ${count(state.length, 'ACL')}.`,
    };
  },
});

const MECHANISM = { 'SCRAM-SHA-256': 1, 'SCRAM-SHA-512': 2 } as const;
type Mechanism = keyof typeof MECHANISM;

async function scramUsers(kafka: KafkaClient, name?: string) {
  const response = await kafka.call<{
    results: {
      user: string;
      errorCode: number;
      credentialInfos: { mechanism: number; iterations: number }[];
    }[];
  }>('DescribeUserScramCredentials', [name === undefined ? null : [{ name }]], {
    operation: 'listing SCRAM users',
    partial: true,
  });
  return response.results
    .filter(r => r.errorCode === 0)
    .map(r => ({
      user: r.user,
      credentials: r.credentialInfos.map(c => ({
        mechanism: (Object.entries(MECHANISM).find(([, v]) => v === c.mechanism)?.[0] ??
          'unknown') as Mechanism,
        iterations: c.iterations,
      })),
    }));
}

interface DelegationToken {
  principalType: string;
  principalName: string;
  issueTimestamp: bigint;
  expiryTimestamp: bigint;
  maxTimestamp: bigint;
  tokenId: string;
  hmac: Buffer;
  renewers: { principalType: string; principalName: string }[];
}

const delegationTokens = async (kafka: KafkaClient): Promise<DelegationToken[]> =>
  (
    await kafka.call<{ tokens: DelegationToken[] }>('DescribeDelegationToken', [null], {
      operation: 'listing delegation tokens',
    })
  ).tokens;

/** Waits until the brokers show the new expiry of a token, or no longer show the token. */
const tokenExpires = (kafka: KafkaClient, id: string, at: bigint | undefined): Promise<boolean> =>
  until(async () => (await delegationTokens(kafka)).find(t => t.tokenId === id)?.expiryTimestamp === at);

const iso = (ms: bigint) => new Date(Number(ms)).toISOString();

export const listCredentials = read({
  name: 'kafka_list_credentials',
  title: 'List credentials',
  description:
    'List SCRAM users and delegation tokens of the brokers. Never returns a password, hash or token secret.',
  toolset: 'security',
  action: 'credentials.read',
  input: z.object({}),
  example: {},
  needs: () => [onCluster('credentials.read')],
  run: async ({ kafka }) => {
    const [users, tokens] = await Promise.all([
      scramUsers(kafka),
      // Clusters without delegation.token.secret.key do not support tokens.
      delegationTokens(kafka).catch(() => undefined),
    ]);
    return {
      scram_users: users,
      delegation_tokens:
        tokens?.map(t => ({
          id: t.tokenId,
          owner: `${t.principalType}:${t.principalName}`,
          issued: iso(t.issueTimestamp),
          expires: iso(t.expiryTimestamp),
          renewable_until: iso(t.maxTimestamp),
          renewers: t.renewers.map(r => `${r.principalType}:${r.principalName}`),
        })) ?? null,
    };
  },
});

export const alterScramUser = write({
  name: 'kafka_alter_scram_user',
  title: 'Change SCRAM user',
  description:
    'Create a SCRAM user, give it a new password, or delete it. The gateway generates the password and shows it once to a person in the console. It never appears here.',
  toolset: 'security',
  action: 'credentials.scram.alter',
  identity: 'admin',
  destructive: true,
  idempotent: false,
  risky: true,
  noBreakGlass: true,
  input: z.object({
    user: z.string().regex(/^[A-Za-z0-9._-]{1,100}$/),
    change: z.enum(['set_password', 'delete']),
    mechanism: z.enum(['SCRAM-SHA-256', 'SCRAM-SHA-512']).default('SCRAM-SHA-512'),
  }),
  example: { user: 'reporting', change: 'set_password' },
  needs: input => [on('credentials.scram.alter', 'principal', `User:${input.user}`)],
  plan: async (context, input) => {
    guardPrincipal(context, `User:${input.user}`);
    const current = (await scramUsers(context.kafka, input.user))[0]?.credentials.find(
      c => c.mechanism === input.mechanism,
    );
    precondition(
      input.change !== 'delete' || current,
      `User ${input.user} has no ${input.mechanism} password.`,
    );
    return {
      plan: {
        title:
          input.change === 'delete'
            ? `Delete the ${input.mechanism} password of ${input.user}`
            : `${current ? 'Replace' : 'Create'} the ${input.mechanism} password of ${input.user}`,
        changes: [
          {
            what: `${input.user} (${input.mechanism})`,
            before: current ? 'has a password' : null,
            after: input.change === 'delete' ? null : 'new password, shown once in the console',
          },
        ],
        warnings: current
          ? [
              'Clients with the old password cannot connect again. Open connections end at the next re-authentication.',
            ]
          : ['The user can do nothing until ACLs allow it.'],
        irreversible: current !== undefined,
        validated_by: 'gateway' as const,
      },
      binds: { current: current ?? null },
      state: null,
    };
  },
  apply: async ({ kafka, writer, sealSecret }, input) => {
    const mechanism = MECHANISM[input.mechanism];
    if (input.change === 'delete') {
      await writer.call('AlterUserScramCredentials', [[{ name: input.user, mechanism }], []], {
        operation: `deleting the password of ${input.user}`,
      });
    } else {
      const password = randomBytes(24).toString('base64url');
      const salt = randomBytes(24);
      const iterations = 8_192;
      const [hash, length] =
        input.mechanism === 'SCRAM-SHA-512' ? (['sha512', 64] as const) : (['sha256', 32] as const);
      await writer.call(
        'AlterUserScramCredentials',
        [
          [],
          [
            {
              name: input.user,
              mechanism,
              iterations,
              salt,
              saltedPassword: pbkdf2Sync(password, salt, iterations, length, hash),
            },
          ],
        ],
        { operation: `setting the password of ${input.user}` },
      );
      const secret = sealSecret(`${input.mechanism} password of ${input.user}`, password);
      const stored = await until(async () =>
        Boolean(
          (await scramUsers(kafka, input.user))[0]?.credentials.some(
            c => c.mechanism === input.mechanism && c.iterations === iterations,
          ),
        ),
      );
      return {
        status: stored ? 'verified' : 'accepted_pending',
        summary: `User ${input.user} has a new password. A person can reveal it once in the console.`,
        data: { user: input.user, secret },
      };
    }
    const done = await until(
      async () =>
        !(await scramUsers(kafka, input.user))[0]?.credentials.some(c => c.mechanism === input.mechanism),
    );
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `The ${input.mechanism} password of ${input.user} is ${done ? 'gone' : 'being deleted'}.`,
    };
  },
});

export const manageDelegationToken = write({
  name: 'kafka_manage_delegation_token',
  title: 'Manage delegation token',
  description:
    'Create a delegation token for a principal, renew it, or expire it at once. The secret of a new token is shown once to a person in the console.',
  toolset: 'security',
  action: 'credentials.tokens.alter',
  identity: 'admin',
  destructive: true,
  idempotent: false,
  risky: true,
  noBreakGlass: true,
  input: z.object({
    change: z.enum(['create', 'renew', 'expire']),
    owner: z
      .string()
      .regex(/^User:.+/)
      .optional()
      .describe('For create. For example User:nightly-export.'),
    id: z.string().optional().describe('Token id, for renew and expire.'),
    hours: z.number().int().min(1).max(168).default(24).describe('Lifetime for create and renew.'),
  }),
  example: { change: 'create', owner: 'User:nightly-export', hours: 12 },
  needs: input => [on('credentials.tokens.alter', 'principal', input.owner ?? '*')],
  plan: async (context, input) => {
    // Kafka lets only the owner and named renewers renew or expire a token.
    precondition(
      context.cluster.identities.admin?.principal,
      'Delegation tokens need identities.admin.principal in the gateway configuration.',
    );
    if (input.change === 'create') {
      precondition(input.owner && !input.id, 'Creating a token needs an owner and no id.');
      guardPrincipal(context, input.owner);
      return {
        plan: {
          title: `Create a delegation token for ${input.owner}`,
          changes: [
            {
              what: 'token',
              before: null,
              after: `valid for ${count(input.hours, 'hour')}, renewable for 7 days`,
            },
          ],
          warnings: [`Whoever holds the token acts as ${input.owner}.`],
          validated_by: 'gateway' as const,
        },
        binds: { owner: input.owner },
        state: null,
      };
    }
    precondition(input.id, 'Say which token by its id.');
    const token = (await delegationTokens(context.kafka)).find(t => t.tokenId === input.id);
    precondition(token, `There is no delegation token ${input.id}.`, 'See kafka_list_credentials.');
    const owner = `${token.principalType}:${token.principalName}`;
    guardPrincipal(context, owner);
    const mine = context.cluster.identities.admin.principal;
    precondition(
      token.renewers.some(r => `${r.principalType}:${r.principalName}` === mine),
      `Kafka lets only ${owner} and the renewers of a token ${input.change} it, and ${mine} is neither. Tokens made here have it as their renewer.`,
      input.change === 'expire'
        ? `To lock the token out at once, deny ${owner} with kafka_create_acls. Its other clients lose access too.`
        : undefined,
    );
    return {
      plan: {
        title: `${input.change === 'renew' ? 'Renew' : 'Expire'} delegation token ${input.id} of ${owner}`,
        changes: [
          {
            what: 'expires',
            before: iso(token.expiryTimestamp),
            after: input.change === 'renew' ? `in ${count(input.hours, 'hour')}` : 'now',
          },
        ],
        warnings: input.change === 'expire' ? ['Clients that use this token lose access.'] : [],
        irreversible: input.change === 'expire',
        validated_by: 'gateway' as const,
      },
      binds: { id: input.id, expiry: token.expiryTimestamp },
      state: null,
    };
  },
  apply: async ({ cluster, kafka, writer, sealSecret }, input) => {
    const period = BigInt(input.hours) * 3_600_000n;
    if (input.change === 'create') {
      const owner = input.owner!.slice('User:'.length);
      const renewer = {
        principalType: 'User',
        principalName: cluster.identities.admin!.principal!.slice('User:'.length),
      };
      const token = await writer.call<{
        errorCode: number;
        tokenId: string;
        hmac: Buffer;
        expiryTimestampMs: bigint;
      }>('CreateDelegationToken', ['User', owner, [renewer], 7n * 86_400_000n], {
        operation: `creating a token for ${input.owner}`,
      });
      // Tokens start with the lifetime from the broker settings. Renewing sets the one that was asked for,
      // once the new token has reached the brokers.
      await until(async () => (await delegationTokens(kafka)).some(t => t.tokenId === token.tokenId));
      const renewed = await writer.call<{ expiryTimestampMs: bigint }>(
        'RenewDelegationToken',
        [token.hmac, period],
        {
          operation: 'setting the lifetime',
        },
      );
      const done = await tokenExpires(kafka, token.tokenId, renewed.expiryTimestampMs);
      const secret = sealSecret(
        `Delegation token of ${input.owner}`,
        JSON.stringify({ username: token.tokenId, password: token.hmac.toString('base64') }),
      );
      return {
        status: done ? 'verified' : 'accepted_pending',
        summary: `Created token ${token.tokenId}. A person can reveal its secret once in the console.`,
        data: { id: token.tokenId, secret },
      };
    }
    const token = (await delegationTokens(kafka)).find(t => t.tokenId === input.id);
    precondition(token, `There is no delegation token ${input.id}.`);
    const response = await writer.call<{ errorCode: number; expiryTimestampMs: bigint }>(
      input.change === 'renew' ? 'RenewDelegationToken' : 'ExpireDelegationToken',
      [token.hmac, input.change === 'renew' ? period : -1n],
      { operation: `changing token ${input.id}` },
    );
    check(response.errorCode, null, `changing token ${input.id}`);
    const done = await tokenExpires(
      kafka,
      token.tokenId,
      input.change === 'renew' ? response.expiryTimestampMs : undefined,
    );
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary:
        input.change === 'renew'
          ? `Token ${input.id} is valid until ${iso(response.expiryTimestampMs)}.`
          : `Token ${input.id} is no longer valid.`,
    };
  },
});
