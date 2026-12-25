import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { allow, unique } from '../support/harness.ts';
import { type ConsoleSession, call, type TestServer, testServer } from '../support/mcp.ts';

const headers = {
  'content-type': 'application/json',
  accept: 'application/json, text/event-stream',
};
const listTools = JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' });

describe('the MCP endpoint', () => {
  let server: TestServer;
  let token: string;
  beforeAll(async () => {
    server = await testServer({ server: { allowed_origins: ['https://inspector.example'] } });
    token = server.token(server.caller('Reader', [allow(['topics.read'])]).principal.id);
  });
  afterAll(() => server.close());
  const post = (extra: Record<string, string> = {}, body = listTools) =>
    fetch(`${server.url}/mcp`, {
      method: 'POST',
      headers: { ...headers, authorization: `Bearer ${token}`, ...extra },
      body,
    });

  it('answers a valid token', async () => {
    expect((await post()).status).toBe(200);
  });

  it.each([
    ['no token', { authorization: '' }],
    ['an unknown token', { authorization: 'Bearer kmcp_wrong' }],
    ['a token in the wrong scheme', { authorization: 'Basic abc' }],
  ])('refuses %s with a challenge', async (_name, extra) => {
    const response = await post(extra);
    expect(response.status).toBe(401);
    expect(response.headers.get('www-authenticate')).toMatch(/^Bearer /);
  });

  it('refuses pages of other sites, and lets configured ones in', async () => {
    expect((await post({ origin: 'https://evil.example' })).status).toBe(403);
    expect((await post({ origin: 'null' })).status).toBe(403);
    const allowed = await post({ origin: 'https://inspector.example' });
    expect(allowed.status).toBe(200);
    expect(allowed.headers.get('access-control-allow-origin')).toBe('https://inspector.example');
  });

  it('refuses requests that reached it under a foreign host name', async () => {
    const response = await server.app.fetch(
      new Request('http://attacker.example/mcp', {
        method: 'POST',
        headers: { ...headers, host: 'attacker.example', authorization: `Bearer ${token}` },
        body: listTools,
      }),
    );
    expect(response.status).toBe(403);
  });

  it.each(['GET', 'DELETE', 'PUT'])('does not offer %s', async method => {
    const response = await fetch(`${server.url}/mcp`, {
      method,
      headers: { authorization: `Bearer ${token}` },
    });
    expect(response.status).toBe(405);
    expect(response.headers.get('allow')).toBe('POST');
  });

  it('refuses bodies above the limit', async () => {
    const response = await post({}, JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'x'.repeat(5_000_000) }));
    expect(response.status).toBe(413);
    expect(await response.json()).toMatchObject({
      error: { code: 'invalid_arguments', message: 'The request is larger than 4 MiB.' },
    });
  });

  it('blocks an address that keeps guessing tokens', async () => {
    const guessed = await testServer();
    const guess = () =>
      fetch(`${guessed.url}/mcp`, {
        method: 'POST',
        headers: { ...headers, authorization: 'Bearer kmcp_x' },
        body: listTools,
      });
    for (let i = 0; i < 30; i++) expect((await guess()).status).toBe(401);
    const blocked = await guess();
    expect(blocked.status).toBe(429);
    expect(Number(blocked.headers.get('retry-after'))).toBeGreaterThan(0);
    await guessed.close();
  });
});

describe('OAuth access tokens', () => {
  let server: TestServer;
  let issuer: string;
  let provider: Server;
  let sign: (
    claims: Record<string, unknown>,
    options?: { audience?: string; issuer?: string; key?: any; expires?: string },
  ) => Promise<string>;

  beforeAll(async () => {
    const { publicKey, privateKey } = await generateKeyPair('ES256', { extractable: true });
    const jwk = { ...(await exportJWK(publicKey)), kid: 'k1', alg: 'ES256', use: 'sig' };
    provider = createServer((request, response) => {
      const body = request.url === '/keys' ? { keys: [jwk] } : { issuer, jwks_uri: `${issuer}/keys` };
      const known = request.url === '/keys' || request.url === '/.well-known/openid-configuration';
      response.writeHead(known ? 200 : 404, { 'content-type': 'application/json' }).end(JSON.stringify(body));
    });
    await new Promise<void>(resolve => provider.listen(0, '127.0.0.1', resolve));
    issuer = `http://127.0.0.1:${(provider.address() as AddressInfo).port}`;
    server = await testServer({ auth: { oidc: { issuer, roles_claim: 'groups' } } });
    server.directory.saveRole({ name: 'topic-writer', grants: [{ actions: ['topics.*'] }] });
    sign = (claims, options = {}) =>
      new SignJWT({ client_id: 'some-client', ...claims })
        .setProtectedHeader({ alg: 'ES256', kid: 'k1' })
        .setIssuer(options.issuer ?? issuer)
        .setAudience(options.audience ?? `${server.url}/mcp`)
        .setIssuedAt()
        .setExpirationTime(options.expires ?? '5m')
        .sign(options.key ?? privateKey);
  });
  afterAll(async () => {
    await server.close();
    provider.close();
  });
  const post = (token: string, body: object) =>
    fetch(`${server.url}/mcp`, {
      method: 'POST',
      headers: { ...headers, authorization: `Bearer ${token}` },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, ...body }),
    });

  it('publishes where to get one', async () => {
    const refused = await fetch(`${server.url}/mcp`, { method: 'POST', headers, body: listTools });
    const metadata = refused.headers.get('www-authenticate')!.match(/resource_metadata="([^"]+)"/)![1]!;
    expect(metadata).toBe(`${server.url}/.well-known/oauth-protected-resource/mcp`);
    expect(await (await fetch(metadata)).json()).toMatchObject({
      resource: `${server.url}/mcp`,
      authorization_servers: [issuer],
      scopes_supported: ['kafka:read', 'kafka:write', 'kafka:admin'],
    });
  });

  it('creates the person on first use, with the roles the identity provider names', async () => {
    const token = await sign({
      sub: 'u1',
      name: 'Elif',
      groups: ['viewer', 'not-a-role'],
      scope: 'kafka:read',
    });
    const client = await server.client(token, 'modern');
    expect((await client.listTools()).tools.map(t => t.name)).toContain('kafka_list_topics');
    expect(server.directory.principals().find(p => p.name === 'Elif')!.roles).toEqual(['viewer']);
    expect(server.audit.query({ operation: 'principal.sync_roles' })).toHaveLength(1);
  });

  it('follows role changes at the identity provider', async () => {
    const first = await sign({ sub: 'u2', name: 'Mert', groups: ['viewer'], scope: 'kafka:read' });
    await post(first, { method: 'tools/list' });
    const second = await sign({ sub: 'u2', name: 'Mert', groups: [], scope: 'kafka:read' });
    const client = await server.client(second, 'modern');
    expect((await call(client, 'kafka_list_topics')).error.code).toBe('denied');
  });

  it('never matches a person by name, because names are not unique', async () => {
    const token = await sign({ sub: 'someone-else', name: 'admin', scope: 'kafka:admin' });
    await post(token, { method: 'tools/list' });
    const people = server.directory.principals().filter(p => p.name.startsWith('admin'));
    expect(people).toHaveLength(2);
    expect(people.find(p => p.name !== 'admin')!.roles).toEqual([]);
  });

  it('asks for a stronger scope instead of failing the call', async () => {
    const token = await sign({ sub: 'u3', name: 'Writer', groups: ['topic-writer'], scope: 'kafka:read' });
    const response = await post(token, {
      method: 'tools/call',
      params: { name: 'kafka_create_topic', arguments: { topic: unique('test.scope') } },
    });
    expect(response.status).toBe(403);
    expect(response.headers.get('www-authenticate')).toMatch(
      /error="insufficient_scope".*scope="kafka:write"/,
    );
  });

  it.each([
    ['for another service', () => sign({ sub: 'u1' }, { audience: 'https://other.example/mcp' })],
    ['from another issuer', () => sign({ sub: 'u1' }, { issuer: 'https://other.example' })],
    ['that has expired', () => sign({ sub: 'u1' }, { expires: '-5m' })],
    ['without a subject', () => sign({})],
    [
      'signed with another key',
      async () => sign({ sub: 'u1' }, { key: (await generateKeyPair('ES256')).privateKey }),
    ],
    [
      'without a signature',
      async () => {
        const [, payload] = (await sign({ sub: 'u1' })).split('.');
        return `${Buffer.from('{"alg":"none"}').toString('base64url')}.${payload}.`;
      },
    ],
  ])('refuses a token %s', async (_name, make) => {
    expect((await post(await make(), { method: 'tools/list' })).status).toBe(401);
  });
});

describe('the console API', () => {
  let server: TestServer;
  let admin: ConsoleSession;
  beforeAll(async () => {
    server = await testServer();
    admin = await server.signedIn('admin');
  });
  afterAll(() => server.close());

  it('needs a session for everything but signing in', async () => {
    for (const path of ['/session', '/audit', '/principals', '/overview', '/operations']) {
      expect((await fetch(`${server.url}/api${path}`)).status).toBe(401);
    }
  });

  it('sets a cookie that scripts and other sites cannot use', async () => {
    const { code } = server.directory.createInvite(server.approver.principal.id);
    const response = await fetch(`${server.url}/api/invite/accept`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ code, password: 'a long enough password' }),
    });
    expect(response.headers.get('set-cookie')).toMatch(/HttpOnly; SameSite=Strict/);
    expect(response.headers.get('content-security-policy')).toContain("frame-ancestors 'none'");
    expect(response.headers.get('cache-control')).toBe('no-store');
  });

  it('refuses changes without the CSRF token or from another origin', async () => {
    const send = (extra: Record<string, string>) =>
      fetch(`${server.url}/api/session`, { method: 'DELETE', headers: { cookie: admin.cookie, ...extra } });
    expect((await send({})).status).toBe(403);
    expect((await send({ 'x-csrf-token': admin.csrf, origin: 'https://evil.example' })).status).toBe(403);
    expect((await admin.request('GET', '/session')).status).toBe(200);
  });

  it('does not use a sign-in link twice and does not say which names exist', async () => {
    const { code } = server.directory.createInvite(server.approver.principal.id);
    const accept = () =>
      fetch(`${server.url}/api/invite/accept`, {
        method: 'POST',
        body: JSON.stringify({ code, password: 'a long enough password' }),
      });
    expect((await accept()).status).toBe(200);
    expect((await accept()).status).toBe(403);
    const attempt = async (name: string) =>
      (
        await fetch(`${server.url}/api/session`, {
          method: 'POST',
          body: JSON.stringify({ name, password: 'wrong' }),
        })
      ).json();
    const [known, unknown] = [await attempt('admin'), await attempt('nobody')] as any[];
    expect(known.error.message).toBe(unknown.error.message);
  });

  it('stops password guessing', async () => {
    const target = await testServer();
    await target.signedIn('admin');
    const attempt = () =>
      fetch(`${target.url}/api/session`, {
        method: 'POST',
        body: JSON.stringify({ name: 'admin', password: 'wrong' }),
      });
    const statuses = [];
    for (let i = 0; i < 11; i++) statuses.push((await attempt()).status);
    expect(statuses).toEqual([...Array(10).fill(403), 429]);
    await target.close();
  });

  it('gives nobody a token that speaks for another person', async () => {
    const reply = await admin.request('POST', '/tokens', {
      principal_id: server.approver.principal.id,
      name: 'x',
    });
    expect(reply.status).toBe(403);
  });

  it('shows a token once and never again', async () => {
    const created = await admin.request('POST', '/principals', {
      kind: 'agent',
      name: 'bot',
      owner_id: server.directory.principals().find(p => p.name === 'admin')!.id,
      roles: ['viewer'],
    });
    expect(created.status).toBe(201);
    const issued = await admin.request('POST', '/tokens', {
      principal_id: created.body.id,
      name: 'laptop',
      days: 7,
    });
    expect(issued.body.token).toMatch(/^kmcp_/);
    const listed = await admin.request('GET', '/principals');
    expect(JSON.stringify(listed.body)).not.toContain(issued.body.token);
    expect(JSON.stringify(server.audit.query({ limit: 100 }))).not.toContain(issued.body.token);
    expect((await admin.request('DELETE', `/tokens/${issued.body.info.id}`)).status).toBe(204);
    const refused = await fetch(`${server.url}/mcp`, {
      method: 'POST',
      headers: { ...headers, authorization: `Bearer ${issued.body.token}` },
      body: listTools,
    });
    expect(refused.status).toBe(401);
  });

  it('lets only those who manage roles hand out administration', async () => {
    server.caller('Helpdesk', [allow(['gateway.principals.manage'], ['gateway:*'])]);
    const helpdesk = await server.signedIn('Helpdesk');
    const create = (roles: string[]) =>
      helpdesk.request('POST', '/principals', { kind: 'human', name: unique('p'), roles });
    expect((await create(['viewer'])).status).toBe(201);
    expect((await create(['platform-admin'])).status).toBe(403);
    expect((await helpdesk.request('PUT', '/roles/viewer', { grants: [] })).status).toBe(403);
  });

  it('shows people their own activity, and everything only to auditors', async () => {
    const plain = server.caller('Plain', [allow(['topics.read'])]);
    await server.ok(plain, 'kafka_list_topics');
    const session = await server.signedIn('Plain');
    const { body } = await session.request('GET', '/audit?limit=500');
    expect(body.complete).toBe(false);
    expect(new Set(body.entries.map((e: any) => e.principal_id))).toEqual(new Set([plain.principal.id]));
    expect((await session.request('GET', '/audit/export')).status).toBe(403);
    expect((await session.request('GET', '/audit/verify')).status).toBe(403);
    const [foreign] = server.audit.query({ operation: 'token.create' });
    expect((await session.request('GET', `/audit/${foreign!.seq}`)).status).toBe(404);
  });

  it('exports exactly what the filter counts', async () => {
    const { body: listed } = await admin.request('GET', '/audit?decision=refused');
    const { body, headers: reply } = await admin.request('GET', '/audit/export?decision=refused');
    const lines = body
      .trim()
      .split('\n')
      .map((l: string) => JSON.parse(l));
    expect(lines).toHaveLength(listed.total);
    expect(reply.get('x-total-entries')).toBe(String(listed.total));
  });

  it('simulates a role with the code that enforces it, and replays past calls', async () => {
    const who = server.caller('Replayed', [allow(['topics.read'])]);
    await server.ok(who, 'kafka_describe_topics', { topics: ['orders.created'] });
    const role = {
      name: 'replayed-role',
      grants: [{ actions: ['topics.read'], resources: ['topic:payments.*'] }],
    };
    const simulated = await admin.request('POST', '/roles/simulate', {
      role,
      action: 'topics.read',
      resource: 'topic:orders.created',
      cluster: 'dev',
    });
    expect(simulated.body.allowed).toBe(false);
    const { body } = await admin.request('POST', '/roles/replay', role);
    expect(body.differences).toMatchObject([
      { principal: 'Replayed', operation: 'kafka_describe_topics', today: 'allowed', draft: 'refused' },
    ]);
  });

  it('previews data protection with the code that applies it', async () => {
    const { body } = await admin.request('POST', '/masking/preview', {
      cluster: 'dev',
      topic: 'customers.profile',
      value: JSON.stringify({ email: 'elif@example.com', note: 'call elif@example.com' }),
    });
    expect(JSON.stringify(body)).not.toContain('elif@example.com');
    expect(body.masked_by.length).toBeGreaterThan(0);
  });

  it('reveals a generated secret once, to its owner alone', async () => {
    const owner = server.caller('Owner', [allow(['credentials.*'])]);
    const created = await server.approved(owner, 'kafka_alter_scram_user', {
      user: unique('svc'),
      change: 'set_password',
    });
    const link: string = JSON.stringify(created.result).match(/\/secrets\/([\w]+)/)![1]!;
    expect(JSON.stringify(created)).not.toMatch(/password":/);
    expect((await admin.request('GET', `/secrets/${link}`)).status).toBe(404);
    const session = await server.signedIn('Owner');
    const revealed = await session.request('POST', `/secrets/${link}/reveal`);
    expect(revealed.body.value.length).toBeGreaterThan(20);
    expect((await session.request('POST', `/secrets/${link}/reveal`)).status).toBe(404);
    expect(JSON.stringify(server.audit.query({ limit: 500 }))).not.toContain(revealed.body.value);
  });
});

describe('deciding about a change', () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await testServer();
  });
  afterAll(() => server.close());

  const pending = async (who: Parameters<TestServer['ok']>[0], topic = unique('test.decide')) =>
    (await server.ok(who, 'kafka_create_topic', { topic, partitions: 1, reason: 'needed' })).change_request
      .id as string;
  const operator = [
    allow(['topics.*'], ['*'], { requires: 'approval' }),
    allow(['gateway.approvals.decide'], ['gateway:*']),
  ];

  it('is refused to the requester and to the owner of the requesting agent', async () => {
    const owner = server.caller('Deniz', operator);
    const bot = server.caller('deniz-bot', [operator[0]!], { agentOf: owner });
    const session = await server.signedIn('Deniz');
    for (const id of [await pending(owner), await pending(bot)]) {
      const reply = await session.request('POST', `/changes/${id}/decision`, { approve: true });
      expect(reply.status).toBe(403);
      expect(server.changes.get(id)!.status).toBe('pending');
      expect(server.audit.query({ change: id, decision: 'refused' })).toHaveLength(1);
    }
  });

  it('is refused without the permission, and the request stays invisible', async () => {
    const asker = server.caller('Asker', operator);
    server.caller('Bystander', [allow(['topics.read'])]);
    const session = await server.signedIn('Bystander');
    const id = await pending(asker);
    expect((await session.request('GET', `/changes/${id}`)).status).toBe(404);
    expect((await session.request('POST', `/changes/${id}/decision`, { approve: true })).status).toBe(404);
  });

  it('needs a recent password, and a reason for refusing', async () => {
    const asker = server.caller('Asker Two', operator);
    const session = await server.signedIn('Test Approver');
    const id = await pending(asker);
    server.db.run('UPDATE sessions SET authenticated_at = 0');
    const stale = await session.request('POST', `/changes/${id}/decision`, { approve: true });
    expect(stale).toMatchObject({ status: 403, body: { error: { details: { reauthenticate: true } } } });
    expect((await session.request('POST', '/session/reauthenticate', { password: 'wrong' })).status).toBe(
      403,
    );
    await session.request('POST', '/session/reauthenticate', { password: 'password of Test Approver' });
    expect((await session.request('POST', `/changes/${id}/decision`, { approve: false })).status).toBe(400);
    const approved = await session.request('POST', `/changes/${id}/decision`, { approve: true });
    expect(approved.body.change).toMatchObject({ status: 'approved', decided_by_name: 'Test Approver' });
    expect((await session.request('POST', `/changes/${id}/decision`, { approve: true })).status).toBe(409);
  });

  it('needs the name typed out when a change cannot be undone', async () => {
    const maker = server.caller('Maker', [allow(['topics.*'])]);
    const topic = unique('test.delete');
    await server.ok(maker, 'kafka_create_topic', { topic, partitions: 1 });
    const { change_request: request } = await server.ok(maker, 'kafka_delete_topic', { topic });
    const session = await server.signedIn('Test Approver');
    const decide = (typed?: string) =>
      session.request('POST', `/changes/${request.id}/decision`, { approve: true, typed });
    expect((await decide()).status).toBe(400);
    expect((await decide('something')).status).toBe(400);
    expect((await decide(topic)).status).toBe(200);
    expect((await server.ok(maker, 'kafka_delete_topic', { topic })).status).toBe('verified');
  });

  it('shows the approver what the requester did before', async () => {
    const asker = server.caller('Asker Three', operator);
    await server.ok(asker, 'kafka_describe_topics', { topics: ['orders.created'] }).catch(() => {});
    const id = await pending(asker);
    const session = await server.signedIn('Test Approver');
    const { body } = await session.request('GET', `/changes/${id}`);
    expect(body.before.map((e: any) => e.operation)).toEqual(['kafka_describe_topics']);
    expect(body.grant).toMatchObject({ role: 'asker-three-role', number: 1 });
    expect(body.change).toMatchObject({
      requester: { name: 'Asker Three' },
      reason: 'needed',
      why_not: null,
    });
  });
});
