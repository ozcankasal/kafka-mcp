import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { KafkaClient } from '../../src/kafka/client.ts';
import {
  allow,
  developmentCluster,
  eventually,
  type TestGateway,
  testGateway,
  unique,
} from '../support/harness.ts';

let gateway: TestGateway;
let admin: Caller;

beforeAll(() => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
});
afterAll(() => gateway.close());

/** Reads a sealed secret the way the console does. */
function reveal(url: string): string {
  const id = url.split('/').at(-1)!;
  const row = gateway.db.get<{ ciphertext: string; owner_id: string }>(
    'SELECT * FROM sealed_secrets WHERE id = ?',
    id,
  )!;
  return gateway.keys.unseal(row.ciphertext, `${id}:${row.owner_id}`);
}

const scramClient = (username: string, password: string, mechanism: 'SCRAM-SHA-512' = 'SCRAM-SHA-512') =>
  new KafkaClient(
    'test-scram',
    {
      bootstrap: ['localhost:19191', 'localhost:19192', 'localhost:19193'],
      tls: { caFile: developmentCluster.tls.ca_file },
      sasl: { mechanism, username, password },
    },
    false,
  );

describe('ACLs', () => {
  const user = `User:${unique('app')}`;
  const acl = {
    resource_type: 'topic',
    resource_name: 'orders.',
    pattern: 'prefixed',
    principal: user,
    operation: 'read',
  };

  it('creates, lists and deletes exactly what was asked for', async () => {
    const created = await gateway.approved(admin, 'kafka_create_acls', { acls: [acl] });
    expect(created.status).toBe('verified');
    const { acls } = await gateway.ok(admin, 'kafka_list_acls', { principal: user });
    expect(acls).toEqual([{ ...acl, host: '*', permission: 'allow' }]);
    expect((await gateway.refused(admin, 'kafka_create_acls', { acls: [acl] })).message).toContain(
      'exist already',
    );
    const { arguments: undo } = created.plan!.rollback!;
    expect((await gateway.approved(admin, 'kafka_delete_acls', undo)).status).toBe('verified');
    expect((await gateway.ok(admin, 'kafka_list_acls', { principal: user })).acls).toEqual([]);
  });

  it('finds the rules that apply, not only those that name the thing', async () => {
    const app = `User:${unique('app')}`;
    await gateway.approved(admin, 'kafka_create_acls', { acls: [{ ...acl, principal: app }] });
    const who = async (input: object) =>
      (await gateway.ok(admin, 'kafka_list_acls', { resource_type: 'topic', ...input })).acls.map(
        (a: { principal: string }) => a.principal,
      );
    expect(await who({ resource_name: 'orders.created', operation: 'read' })).toContain(app);
    // Who may read may also describe.
    expect(await who({ resource_name: 'orders.created', operation: 'describe' })).toContain(app);
    expect(await who({ resource_name: 'orders.created', operation: 'write' })).not.toContain(app);
    expect(await who({ resource_name: 'payments.settled', operation: 'read' })).not.toContain(app);
    expect(await who({ resource_name: 'orders.created', exact: true })).not.toContain(app);
    expect(await who({ resource_name: 'orders.', exact: true })).toContain(app);
    await gateway.approved(admin, 'kafka_delete_acls', { acls: [{ ...acl, principal: app }] });
  });

  it.each([
    ['the gateway itself', { ...acl, principal: 'User:gateway-reader' }],
    ['the bootstrap administrator', { ...acl, principal: 'User:platform-admin' }],
    ['everybody', { ...acl, principal: 'User:*' }],
    [
      'cluster alter',
      {
        ...acl,
        resource_type: 'cluster',
        resource_name: 'kafka-cluster',
        pattern: 'literal',
        operation: 'alter',
      },
    ],
    [
      'cluster all',
      {
        ...acl,
        resource_type: 'cluster',
        resource_name: 'kafka-cluster',
        pattern: 'literal',
        operation: 'all',
      },
    ],
    [
      'tokens for others',
      {
        ...acl,
        resource_type: 'user',
        resource_name: 'User:platform-admin',
        pattern: 'literal',
        operation: 'create_tokens',
      },
    ],
  ])('refuses rights for %s even as a request', async (_what, forbidden) => {
    const error = await gateway.refused(admin, 'kafka_create_acls', { acls: [forbidden] });
    expect(['denied', 'precondition_failed']).toContain(error.code);
    expect(gateway.changes.list({ principalId: admin.principal.id, status: 'pending' })).toEqual([]);
  });
});

describe('SCRAM users', () => {
  it('gets a generated password that works, is never returned, and stops working after deletion', async () => {
    const user = unique('scram').replaceAll('.', '-');
    const made = await gateway.approved(admin, 'kafka_alter_scram_user', { user, change: 'set_password' });
    const password = reveal(made.result.secret.reveal_in_console);
    expect(JSON.stringify([made, gateway.audit.query({}), gateway.changes.list()])).not.toContain(password);
    // Any broker may answer, and the news travels between them.
    const listed = await eventually(async () => {
      const { scram_users } = await gateway.ok(admin, 'kafka_list_credentials');
      return scram_users.find((u: { user: string }) => u.user === user);
    });
    expect(listed.credentials).toEqual([{ mechanism: 'SCRAM-SHA-512', iterations: 8192 }]);
    const client = scramClient(user, password);
    await eventually(async () => (await client.metadata([])).brokers.length === 3);
    await client.close();
    const wrong = scramClient(user, 'wrong');
    await expect(wrong.metadata([])).rejects.toThrow();
    await wrong.close();
    expect((await gateway.approved(admin, 'kafka_alter_scram_user', { user, change: 'delete' })).status).toBe(
      'verified',
    );
  });

  it('refuses protected principals', async () => {
    const error = await gateway.refused(admin, 'kafka_alter_scram_user', {
      user: 'gateway-admin',
      change: 'set_password',
    });
    expect(error).toMatchObject({ code: 'denied' });
  });
});

describe('delegation tokens', () => {
  it('creates, renews and expires a token without showing its secret', async () => {
    const owner = `User:${unique('export')}`;
    const made = await gateway.approved(admin, 'kafka_manage_delegation_token', {
      change: 'create',
      owner,
      hours: 2,
    });
    const { id } = made.result;
    const secret = JSON.parse(reveal(made.result.secret.reveal_in_console));
    expect(JSON.stringify([made, gateway.audit.query({})])).not.toContain(secret.password);
    const find = async () => {
      const { delegation_tokens } = await gateway.ok(admin, 'kafka_list_credentials');
      return delegation_tokens.find((t: { id: string }) => t.id === id);
    };
    const token = await eventually(find);
    expect(token).toMatchObject({ owner });
    expect(Date.parse(token.expires) - Date.now()).toBeLessThan(2 * 3_600_000 + 1_000);
    expect(JSON.stringify(token)).not.toContain(secret.password);
    const renewed = await gateway.approved(admin, 'kafka_manage_delegation_token', {
      change: 'renew',
      id,
      hours: 5,
    });
    expect(renewed.status).toBe('verified');
    await gateway.approved(admin, 'kafka_manage_delegation_token', { change: 'expire', id });
    await eventually(async () => (await find()) === undefined);
    const self = await gateway.refused(admin, 'kafka_manage_delegation_token', {
      change: 'create',
      owner: 'User:platform-admin',
    });
    expect(self.code).toBe('denied');
  });
});

it('says beforehand that Kafka lets nobody else expire a token', async () => {
  const kafka = gateway.pool.kafka(gateway.pool.clusters[0]!, 'admin');
  const { tokenId: id, hmac } = await kafka.call<{ tokenId: string; hmac: Buffer }>(
    'CreateDelegationToken',
    ['User', unique('export'), [], 3_600_000n],
    { operation: 'creating a token that has no renewer' },
  );
  const refused = await eventually(async () => {
    const error = await gateway.refused(admin, 'kafka_manage_delegation_token', { change: 'expire', id });
    return !error.message.includes('no delegation token') && error;
  });
  expect(refused.message).toContain('neither');
  expect(refused.next).toMatchObject({ hint: expect.stringContaining('kafka_create_acls') });
  // It ends by itself after an hour.
  hmac.fill(0);
});

describe('quotas', () => {
  it('sets, combines, restores and removes limits', async () => {
    const user = unique('quota');
    const both = { user, client_id: 'reports' };
    const first = await gateway.approved(admin, 'kafka_alter_quotas', {
      ...both,
      set: { producer_byte_rate: 1_000_000 },
    });
    expect(first).toMatchObject({ status: 'verified', plan: { validated_by: 'broker' } });
    const second = await gateway.approved(admin, 'kafka_alter_quotas', {
      ...both,
      set: { producer_byte_rate: 2_000_000, request_percentage: 50 },
    });
    expect(second.plan!.rollback!.arguments).toEqual({
      ...both,
      set: { producer_byte_rate: 1_000_000 },
      remove: ['request_percentage'],
    });
    const { quotas } = await gateway.ok(admin, 'kafka_describe_quotas', { user });
    expect(quotas).toEqual([
      { entity: both, limits: { producer_byte_rate: 2_000_000, request_percentage: 50 } },
    ]);
    await gateway.approved(admin, 'kafka_alter_quotas', {
      ...both,
      remove: ['producer_byte_rate', 'request_percentage'],
    });
    expect((await gateway.ok(admin, 'kafka_describe_quotas', { user })).quotas).toEqual([]);
  });
});

describe('cluster membership and features', () => {
  it('lets Kafka check a feature change', async () => {
    const { features } = await gateway.ok(admin, 'kafka_describe_cluster');
    const share = features.find((f: { name: string }) => f.name === 'share.version');
    const same = await gateway.ok(admin, 'kafka_update_features', {
      feature: 'share.version',
      level: share.level,
      dry_run: true,
    });
    expect(same.requires).toBe('approval');
    const bad = await gateway.refused(admin, 'kafka_update_features', {
      feature: 'metadata.version',
      level: 9_999,
    });
    expect(bad.code).toBe('kafka_error');
  });

  it('refuses to unregister running nodes and to break the quorum', async () => {
    expect(
      (await gateway.refused(admin, 'kafka_unregister_node', { kind: 'broker', id: 1 })).message,
    ).toContain('running');
    expect(
      (await gateway.refused(admin, 'kafka_unregister_node', { kind: 'controller', id: 1 })).message,
    ).toContain('votes');
    const { quorum } = await gateway.ok(admin, 'kafka_describe_cluster');
    const wrong = await gateway.refused(admin, 'kafka_alter_quorum_voters', {
      change: 'remove',
      id: 1,
      directory_id: '00000000-0000-0000-0000-000000000001',
    });
    expect(wrong.code).toBe('precondition_failed');
    const plan = await gateway.ok(admin, 'kafka_alter_quorum_voters', {
      change: 'remove',
      id: 1,
      directory_id: quorum.voters[0].directory_id,
      dry_run: true,
    });
    expect(plan.plan.warnings[0]).toContain('2 voters tolerate no more failures than 1');
  });
});
