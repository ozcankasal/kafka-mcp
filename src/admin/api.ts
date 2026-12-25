import { type Context, Hono } from 'hono';
import { deleteCookie, getCookie, setCookie } from 'hono/cookie';
import { streamSSE } from 'hono/streaming';
import { z } from 'zod';
import { AttemptLimiter, auditSignIn } from '../auth/authenticator.ts';
import { publicUrl } from '../config.ts';
import type { AuditFilter, AuditRecord } from '../core/audit.ts';
import type { Change } from '../core/changes.ts';
import { grantSchema, type Principal, type Session, TOOLSETS } from '../core/directory.ts';
import { GatewayError } from '../core/errors.ts';
import { DETECTORS, Masker, type MaskingRule } from '../core/masking.ts';
import { type Caller, describeCaller, inputSchema } from '../core/pipeline.ts';
import {
  ACTIONS,
  type Action,
  decide,
  decideFor,
  type Holder,
  RESOURCE_TYPES,
  type Resource,
  type ResourceType,
  type Role,
} from '../core/policy.ts';
import { safeEqual } from '../core/secrets.ts';
import type { Gateway } from '../gateway.ts';
import { Assistant, conversationSchema } from '../llm/assistant.ts';
import { VERSION } from '../mcp/server.ts';
import {
  CONNECT_ENDPOINTS,
  compareWithBroker,
  KAFKA_APIS,
  SCHEMA_REGISTRY_ENDPOINTS,
} from '../ops/coverage.ts';
import { decideChange, mayRead, visiblePrincipals, whyNot } from './approvals.ts';

interface Env {
  Variables: { caller: Caller; session: Session };
}

const GATEWAY_ACTIONS = (Object.keys(ACTIONS) as Action[]).filter(a => a.startsWith('gateway.'));
const SAFE = new Set(['GET', 'HEAD']);

export function adminApi(gateway: Gateway, clientAddress: (c: Context) => string): Hono<Env> {
  const { config, directory, changes, audit, pipeline, keys, db, pool } = gateway;
  const app = new Hono<Env>();
  const url = publicUrl(config);
  const secure = url.startsWith('https:');
  // The prefix makes browsers refuse the cookie unless it is Secure and belongs to this host alone.
  const cookie = secure ? '__Host-kafka-mcp' : 'kafka-mcp-session';
  const attempts = new AttemptLimiter(10, 15 * 60_000);
  const assistant = new Assistant(gateway);

  const body = async <S extends z.ZodType>(c: Context, schema: S): Promise<z.output<S>> =>
    schema.parse(await c.req.json().catch(() => ({})));
  const may = (caller: Caller, action: Action): boolean =>
    pipeline.decide(caller, { action, resource: { type: 'gateway', name: action.split('.')[1]! } }, 'gateway')
      .allowed;
  const guard = (c: Context<Env>, action: Action, operation: string): Caller => {
    const caller = c.get('caller');
    pipeline.authorizeGateway(caller, action, operation);
    return caller;
  };

  // Signing in. These are the only routes that work without a session.

  const signIn = (c: Context, person: Principal) => {
    const { secret, csrf } = directory.createSession(person.id);
    setCookie(c, cookie, secret, { httpOnly: true, sameSite: 'Strict', secure, path: '/' });
    const caller: Caller = { ...directory.access(person.id)!, via: 'console', credentialId: 'password' };
    auditSignIn(gateway, caller, person.name);
    return c.json({ csrf });
  };

  /** Checks a password without letting anybody guess it, per address and per account. */
  const checked = async (c: Context, name: string, password: string): Promise<Principal> => {
    const buckets = [`address:${clientAddress(c)}`, `account:${name.toLowerCase()}`];
    const wait = Math.max(...buckets.map(b => attempts.blocked(b)));
    if (wait) {
      throw new GatewayError(
        'rate_limited',
        `Too many attempts. Try again in ${Math.ceil(wait / 60)} minutes.`,
        {
          retryable: true,
          retryAfterMs: wait * 1_000,
        },
      );
    }
    const person = await directory.checkPassword(name, password);
    if (!person) {
      for (const bucket of buckets) attempts.failed(bucket);
      auditSignIn(gateway, undefined, name, 'Wrong name or password.');
      throw new GatewayError('denied', 'The name or the password is wrong.');
    }
    attempts.succeeded(buckets[1]!);
    return person;
  };

  app.post('/session', async c => {
    const input = await body(c, z.strictObject({ name: z.string().max(200), password: z.string().max(200) }));
    return signIn(c, await checked(c, input.name, input.password));
  });

  app.post('/invite/check', async c => {
    const { code } = await body(c, z.strictObject({ code: z.string().max(200) }));
    const person = directory.invitee(code);
    if (!person)
      throw new GatewayError('denied', 'This link has expired or was already used. Ask for a new one.');
    return c.json({ name: person.name });
  });

  app.post('/invite/accept', async c => {
    const input = await body(c, z.strictObject({ code: z.string().max(200), password: z.string() }));
    return signIn(c, await directory.acceptInvite(input.code, input.password));
  });

  app.use(async (c, next) => {
    const secret = getCookie(c, cookie);
    const session = secret ? directory.session(secret) : undefined;
    const access = session && directory.access(session.principalId);
    if (!session || access?.principal.kind !== 'human') {
      return c.json({ error: { code: 'signed_out', message: 'Sign in to continue.' } }, 401);
    }
    if (!SAFE.has(c.req.method) && !safeEqual(c.req.header('x-csrf-token') ?? '', session.csrf)) {
      return c.json({ error: { code: 'denied', message: 'Reload the page and try again.' } }, 403);
    }
    c.set('session', session);
    c.set('caller', { ...access, via: 'console', credentialId: `session:${session.hash.slice(0, 12)}` });
    return await next();
  });

  /** Asked before the console looks by itself, so that opening a page is never written down as refused. */
  const seesHealth = (caller: Caller, cluster: string): boolean =>
    decide(caller.roles, {
      action: 'cluster.read',
      cluster,
      resource: { type: 'cluster', name: 'kafka' },
    }).allowed;

  app.get('/session', c => {
    const caller = c.get('caller');
    const { principal, roles } = caller;
    const usable = new Set(pipeline.visibleClusters(caller).map(k => k.id));
    // Whoever writes rules or reads the log has to know the clusters that these name.
    const knowsAll = (['gateway.roles.manage', 'gateway.masking.manage', 'gateway.audit.read'] as const).some(
      a => may(caller, a),
    );
    const session = c.get('session');
    return c.json({
      csrf: session.csrf,
      version: VERSION,
      url,
      person: {
        id: principal.id,
        name: principal.name,
        email: principal.email,
        roles: roles.map(r => r.name),
      },
      permissions: GATEWAY_ACTIONS.filter(a => may(caller, a)),
      clusters: config.clusters
        .filter(k => knowsAll || usable.has(k.id))
        .map(k => ({
          id: k.id,
          name: k.name,
          environment: k.environment,
          read_only: k.read_only,
          connect: Boolean(k.connect),
          schema_registry: Boolean(k.schema_registry),
          usable: usable.has(k.id),
        })),
      emergency: directory.activeBreakGlass(principal.id) ?? null,
      may_use_emergency: roles.some(r => r.grants.some(g => g.breakGlass)),
      assistant: assistant.describe(),
      oauth: config.auth.oidc ? { issuer: config.auth.oidc.issuer } : null,
    });
  });

  app.delete('/session', c => {
    directory.endSession(c.get('session').hash);
    deleteCookie(c, cookie, { path: '/', secure });
    return c.body(null, 204);
  });

  app.post('/session/reauthenticate', async c => {
    const { password } = await body(c, z.strictObject({ password: z.string().max(200) }));
    const { principal } = c.get('caller');
    await checked(c, principal.name, password);
    directory.reauthenticated(c.get('session'));
    return c.body(null, 204);
  });

  // Audit

  const visible = (caller: Caller): AuditFilter =>
    may(caller, 'gateway.audit.read') ? {} : { among: visiblePrincipals(gateway, caller) };

  const number = z.coerce.number().int().optional();
  const auditQuery = z.object({
    principal: z.string().optional(),
    cluster: z.string().optional(),
    operation: z.string().optional(),
    decision: z.string().optional(),
    change: z.string().optional(),
    request: z.string().optional(),
    resource: z.string().optional(),
    since: number,
    until: number,
    before: number,
    limit: z.coerce.number().int().min(1).max(500).optional(),
    decisions: z.enum(['1']).optional(),
  });
  const auditFilter = (c: Context<Env>): AuditFilter => {
    const { decisions, ...filter } = auditQuery.parse(c.req.query());
    return { ...filter, ...(decisions ? { decisionsOnly: true } : {}), ...visible(c.get('caller')) };
  };

  app.get('/audit', c => {
    const filter = auditFilter(c);
    return c.json({
      entries: audit.query(filter),
      total: audit.count(filter),
      complete: filter.among === undefined,
    });
  });

  app.get('/audit/verify', c => {
    guard(c, 'gateway.audit.read', 'audit.verify');
    return c.json(audit.verify());
  });

  app.get('/audit/export', c => {
    const caller = guard(c, 'gateway.audit.read', 'audit.export');
    const filter = auditFilter(c);
    const total = audit.count(filter);
    pipeline.recordAdmin(caller, 'audit.export', 'gateway.audit.read', `Exported ${total} audit entries.`);
    const rows = audit.export({ ...filter, until: filter.until ?? Date.now() });
    const encoder = new TextEncoder();
    let left = total;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        const next = left-- > 0 ? rows.next() : { done: true as const, value: undefined };
        if (next.done) controller.close();
        else controller.enqueue(encoder.encode(`${JSON.stringify(next.value)}\n`));
      },
    });
    c.header('content-type', 'application/x-ndjson');
    c.header(
      'content-disposition',
      `attachment; filename="audit-${new Date().toISOString().slice(0, 10)}.ndjson"`,
    );
    c.header('x-total-entries', String(total));
    return c.body(stream);
  });

  app.get('/audit/:seq', c => {
    const entry = audit.get(Number(c.req.param('seq')));
    const { among } = visible(c.get('caller'));
    if (!entry || (among && !among.includes(entry.principal_id ?? ''))) {
      throw new GatewayError('not_found_or_denied', 'That entry does not exist.');
    }
    return c.json({
      entry,
      related: audit
        .query({ request: entry.request_id, ...(among ? { among } : {}) })
        .filter(e => e.seq !== entry.seq),
    });
  });

  app.get('/events', c =>
    streamSSE(c, async stream => {
      const caller = c.get('caller');
      const secret = getCookie(c, cookie)!;
      const send = (record: AuditRecord) => {
        const { among } = visible(caller);
        if (among && !among.includes(record.principal_id ?? '')) return;
        void stream.writeSSE({ event: 'audit', data: JSON.stringify(record) });
      };
      const stop = audit.onAppend(send);
      stream.onAbort(stop);
      try {
        await stream.writeSSE({ event: 'ready', data: '{}' });
        // An open stream must not outlive the session or the permissions it started with.
        while (!stream.aborted) {
          await stream.sleep(15_000);
          const access = directory.session(secret) && directory.access(caller.principal.id);
          if (!access) break;
          Object.assign(caller, access);
          await stream.writeSSE({ event: 'ping', data: '{}' });
        }
      } finally {
        stop();
      }
    }),
  );

  // Overview

  app.get('/overview', async c => {
    const caller = c.get('caller');
    const { among } = visible(caller);
    const people = directory.principals();
    const since = Math.floor(Date.now() / 3_600_000 - 23) * 3_600_000;
    const health = await Promise.all(
      pipeline.visibleClusters(caller).map(async cluster => {
        if (!seesHealth(caller, cluster.id)) return { cluster: cluster.id };
        const reply = await pipeline.execute(caller, 'kafka_check_health', { cluster: cluster.id });
        return {
          cluster: cluster.id,
          ...(reply.ok ? { report: reply.data } : { error: reply.error }),
        };
      }),
    );
    return c.json({
      waiting: changes
        .list({ status: 'pending' })
        .filter(change => mayRead(gateway, caller, change))
        .map(change => presentChange(caller, change)),
      reviews: directory
        .breakGlasses()
        .filter(
          b =>
            !b.reviewed_at &&
            (may(caller, 'gateway.approvals.decide') || b.principal_id === caller.principal.id),
        )
        .map(b => ({ ...b, person: people.find(p => p.id === b.principal_id)?.name })),
      health,
      since,
      activity: audit
        .activity(since)
        .filter(a => !among || among.includes(a.principal_id))
        .map(a => ({ ...a, name: people.find(p => p.id === a.principal_id)?.name ?? a.principal_id })),
    });
  });

  // Change requests

  const presentChange = (caller: Caller, change: Change) => {
    const requester = directory.principal(change.principal_id);
    const owner = requester?.owner_id ? directory.principal(requester.owner_id) : undefined;
    const decider = change.decided_by ? directory.principal(change.decided_by) : undefined;
    const { fingerprint, input_digest, ...rest } = change;
    return {
      ...rest,
      title: pipeline.operations.get(change.operation)?.title ?? change.operation,
      requester: requester && { id: requester.id, name: requester.name, kind: requester.kind },
      owner: owner && { id: owner.id, name: owner.name },
      decided_by_name: decider?.name ?? null,
      why_not: change.status === 'pending' ? (whyNot(gateway, caller, change) ?? null) : null,
    };
  };

  app.get('/changes', c => {
    const caller = c.get('caller');
    const { status } = z.object({ status: z.string().optional() }).parse(c.req.query());
    return c.json({
      changes: changes
        .list(status ? { status: status as Change['status'] } : {})
        .filter(change => mayRead(gateway, caller, change))
        .map(change => presentChange(caller, change)),
    });
  });

  app.get('/changes/:id', c => {
    const caller = c.get('caller');
    const change = changes.get(c.req.param('id'));
    if (!change || !mayRead(gateway, caller, change)) {
      throw new GatewayError('not_found_or_denied', 'That request does not exist.');
    }
    const [asked] = audit.query({ change: change.id, limit: 200 }).toReversed();
    const access = directory.access(change.principal_id);
    const grant = asked?.body.grant;
    return c.json({
      change: presentChange(caller, change),
      grant: grant && {
        role: grant.role,
        number: grant.index + 1,
        text:
          [...(access?.roles ?? []), ...(access?.ownerRoles ?? [])].find(r => r.name === grant.role)?.grants[
            grant.index
          ] ?? null,
      },
      // What the requester did before it asked is often the best explanation.
      before: asked
        ? audit.query({ principal: change.principal_id, before: asked.seq, decisionsOnly: true, limit: 10 })
        : [],
      history: audit.query({ change: change.id, limit: 200 }).toReversed(),
    });
  });

  app.post('/changes/:id/decision', async c => {
    const caller = c.get('caller');
    const verdict = await body(
      c,
      z.strictObject({
        approve: z.boolean(),
        note: z.string().max(1_000).optional(),
        typed: z.string().max(300).optional(),
      }),
    );
    const decided = decideChange(
      gateway,
      caller,
      c.get('session').authenticatedAt,
      c.req.param('id'),
      verdict,
    );
    return c.json({ change: presentChange(caller, decided) });
  });

  // Emergency access

  app.post('/emergency', async c => {
    const caller = c.get('caller');
    const { reason } = await body(c, z.strictObject({ reason: z.string() }));
    if (!caller.roles.some(r => r.grants.some(g => g.breakGlass))) {
      throw new GatewayError('denied', 'None of your roles allow emergency access.');
    }
    if (c.get('session').authenticatedAt < Date.now() - 10 * 60_000) {
      throw new GatewayError('denied', 'Enter your password again to start this.', {
        details: { reauthenticate: true },
      });
    }
    const started = directory.startBreakGlass(caller.principal.id, reason);
    audit.append({
      kind: 'admin',
      operation: 'emergency.start',
      decision: 'allowed',
      outcome: 'succeeded',
      requestId: started.id,
      body: {
        ...describeCaller(caller),
        stated_reason: reason,
        break_glass: started.id,
        summary: 'Started emergency access for 30 minutes.',
      },
    });
    return c.json(started);
  });

  app.delete('/emergency', c => {
    const caller = c.get('caller');
    const active = directory.activeBreakGlass(caller.principal.id);
    if (!active) throw new GatewayError('conflict', 'Emergency access is not active.');
    directory.endBreakGlass(caller.principal.id);
    audit.append({
      kind: 'admin',
      operation: 'emergency.end',
      decision: 'allowed',
      outcome: 'succeeded',
      requestId: active.id,
      body: { ...describeCaller(caller), break_glass: active.id, summary: 'Ended emergency access.' },
    });
    return c.body(null, 204);
  });

  app.post('/emergency/:id/review', async c => {
    const caller = guard(c, 'gateway.approvals.decide', 'emergency.review');
    const { note } = await body(
      c,
      z.strictObject({ note: z.string().trim().min(1, 'Write down what you found.').max(1_000) }),
    );
    directory.reviewBreakGlass(c.req.param('id'), caller.principal.id, note);
    pipeline.recordAdmin(
      caller,
      'emergency.review',
      'gateway.approvals.decide',
      'Reviewed emergency access.',
      {
        body: { break_glass: c.req.param('id'), stated_reason: note },
      },
    );
    return c.body(null, 204);
  });

  // People, agents and tokens

  const presentTokens = (caller: Caller) => {
    const all = may(caller, 'gateway.principals.manage');
    const mine = visiblePrincipals(gateway, caller);
    return directory.tokens().filter(t => all || mine.includes(t.principal_id));
  };

  app.get('/principals', c => {
    const caller = c.get('caller');
    const all = may(caller, 'gateway.principals.manage') || may(caller, 'gateway.audit.read');
    const mine = visiblePrincipals(gateway, caller);
    const people = directory.principals();
    return c.json({
      principals: people
        .filter(p => all || mine.includes(p.id))
        .map(p => ({ ...p, owner: people.find(o => o.id === p.owner_id)?.name ?? null })),
      tokens: presentTokens(caller),
      toolsets: TOOLSETS,
      role_names: directory.roles().map(r => r.name),
    });
  });

  /** Handing out a role that administers the gateway takes the right to manage roles. */
  const checkRoles = (caller: Caller, roles: string[] | undefined) => {
    const powerful = roles?.find(name =>
      directory
        .role(name)
        ?.grants.some(g => g.effect === 'allow' && g.actions.some(a => a.startsWith('gateway.'))),
    );
    if (powerful && !may(caller, 'gateway.roles.manage')) {
      throw new GatewayError(
        'denied',
        `Assigning "${powerful}" needs gateway.roles.manage, because it administers the gateway.`,
      );
    }
  };
  const toolsets = z.array(z.enum(TOOLSETS));

  app.post('/principals', async c => {
    const caller = guard(c, 'gateway.principals.manage', 'principal.create');
    const input = await body(
      c,
      z.strictObject({
        kind: z.enum(['human', 'agent']),
        name: z.string(),
        email: z.email().optional(),
        owner_id: z.string().optional(),
        roles: z.array(z.string()).default([]),
        toolsets: toolsets.optional(),
      }),
    );
    checkRoles(caller, input.roles);
    const created = directory.createPrincipal({ ...input, ownerId: input.owner_id });
    pipeline.recordAdmin(
      caller,
      'principal.create',
      'gateway.principals.manage',
      `Added ${input.kind === 'human' ? 'person' : 'agent'} ${created.name} with ${input.roles.join(', ') || 'no role'}.`,
      { body: { input: { ...input, email: undefined }, resources: [`principal:${created.id}`] } },
    );
    return c.json(created, 201);
  });

  app.patch('/principals/:id', async c => {
    const caller = guard(c, 'gateway.principals.manage', 'principal.update');
    const id = c.req.param('id');
    const change = await body(
      c,
      z.strictObject({
        roles: z.array(z.string()).optional(),
        toolsets: toolsets.optional(),
        disabled: z.boolean().optional(),
      }),
    );
    checkRoles(caller, change.roles);
    if (id === caller.principal.id && change.disabled) {
      throw new GatewayError('conflict', 'You cannot disable yourself.');
    }
    const updated = directory.updatePrincipal(
      id,
      JSON.parse(JSON.stringify(change)) as typeof change & object,
    );
    pipeline.recordAdmin(
      caller,
      'principal.update',
      'gateway.principals.manage',
      `Changed ${updated.name}.`,
      {
        body: { input: change, resources: [`principal:${id}`] },
      },
    );
    return c.json(updated);
  });

  app.post('/principals/:id/invite', c => {
    const caller = guard(c, 'gateway.principals.manage', 'principal.invite');
    const person = directory.principal(c.req.param('id'));
    if (!person) throw new GatewayError('not_found_or_denied', 'That person does not exist.');
    const { code, expiresAt } = directory.createInvite(person.id);
    pipeline.recordAdmin(
      caller,
      'principal.invite',
      'gateway.principals.manage',
      `Created a sign-in link for ${person.name}.`,
      {
        body: { resources: [`principal:${person.id}`] },
      },
    );
    // The part after # never leaves the browser, so the code stays out of every server log.
    return c.json({ link: `${url}/welcome#${code}`, expires_at: expiresAt });
  });

  app.post('/tokens', async c => {
    const caller = c.get('caller');
    const input = await body(
      c,
      z.strictObject({
        principal_id: z.string(),
        name: z.string(),
        days: z.number().int().min(1).max(365).default(90),
      }),
    );
    const target = directory.principal(input.principal_id);
    const own = target?.id === caller.principal.id || target?.owner_id === caller.principal.id;
    // Nobody gets a token that speaks in the name of another person.
    if (!own && target?.kind === 'human') {
      throw new GatewayError('denied', `Only ${target.name} can create a token for ${target.name}.`);
    }
    if (!own) guard(c, 'gateway.principals.manage', 'token.create');
    const { token, info } = directory.issueToken({
      principalId: input.principal_id,
      name: input.name,
      days: input.days,
      createdBy: caller.principal.id,
    });
    pipeline.recordAdmin(
      caller,
      'token.create',
      'gateway.principals.manage',
      `Created token "${info.name}" for ${target!.name}, valid for ${input.days} days.`,
      {
        body: { resources: [`principal:${target!.id}`, `token:${info.id}`] },
      },
    );
    return c.json({ token, info }, 201);
  });

  app.delete('/tokens/:id', c => {
    const caller = c.get('caller');
    const token = presentTokens(caller).find(t => t.id === c.req.param('id'));
    if (!token) throw new GatewayError('not_found_or_denied', 'That token does not exist.');
    directory.revokeToken(token.id);
    pipeline.recordAdmin(
      caller,
      'token.revoke',
      'gateway.principals.manage',
      `Revoked token "${token.name}".`,
      {
        body: { resources: [`principal:${token.principal_id}`, `token:${token.id}`] },
      },
    );
    return c.body(null, 204);
  });

  // Roles

  app.get('/roles', c => {
    const caller = c.get('caller');
    const all = may(caller, 'gateway.roles.manage') || may(caller, 'gateway.principals.manage');
    return c.json({
      roles: directory.roles().filter(r => all || caller.roles.some(own => own.name === r.name)),
      actions: ACTIONS,
      resource_types: RESOURCE_TYPES,
    });
  });

  app.put('/roles/:name', async c => {
    const caller = guard(c, 'gateway.roles.manage', 'role.save');
    const before = directory.role(c.req.param('name'));
    const role = directory.saveRole({ ...(await body(c, z.looseObject({}))), name: c.req.param('name') });
    pipeline.recordAdmin(
      caller,
      'role.save',
      'gateway.roles.manage',
      `${before ? 'Changed' : 'Created'} role ${role.name}.`,
      {
        body: {
          input: { before: before?.grants ?? null, after: role.grants },
          resources: [`role:${role.name}`],
        },
      },
    );
    return c.json(role);
  });

  app.delete('/roles/:name', c => {
    const caller = guard(c, 'gateway.roles.manage', 'role.delete');
    const name = c.req.param('name');
    directory.deleteRole(name);
    pipeline.recordAdmin(caller, 'role.delete', 'gateway.roles.manage', `Deleted role ${name}.`, {
      body: { resources: [`role:${name}`] },
    });
    return c.body(null, 204);
  });

  const draftRole = z.object({ name: z.string(), grants: z.array(grantSchema) });

  app.post('/roles/simulate', async c => {
    guard(c, 'gateway.roles.manage', 'role.simulate');
    const input = await body(
      c,
      z.object({ role: draftRole, action: z.string(), resource: z.string(), cluster: z.string() }),
    );
    const resource = parseResource(input.resource);
    return c.json(
      decide([{ description: '', ...input.role } as Role], {
        action: input.action as Action,
        cluster: input.cluster,
        resource,
      }),
    );
  });

  /** What the last calls would have been answered with this version of a role. */
  app.post('/roles/replay', async c => {
    guard(c, 'gateway.roles.manage', 'role.replay');
    const draft = { description: '', ...(await body(c, draftRole)) } as Role;
    const calls = audit
      .query({ limit: 5_000 })
      .filter(e => (e.kind === 'call' || e.kind === 'intent') && e.body.action && e.body.resources?.length)
      .slice(0, 500);
    const access = new Map<string, Holder | undefined>();
    const differences = [];
    let affected = 0;
    for (const call of calls) {
      const id = call.principal_id ?? '';
      if (!access.has(id)) access.set(id, directory.access(id));
      const holder = access.get(id);
      if (![...(holder?.roles ?? []), ...(holder?.ownerRoles ?? [])].some(r => r.name === draft.name))
        continue;
      affected += 1;
      const drafted = (roles: Role[]) => roles.map(r => (r.name === draft.name ? draft : r));
      const with_draft: Holder = {
        roles: drafted(holder!.roles),
        ownerRoles: holder!.ownerRoles && drafted(holder!.ownerRoles),
      };
      const verdict = (given: Holder) => {
        const all = call.body.resources!.map(r =>
          decideFor(given, {
            action: call.body.action as Action,
            cluster: call.cluster ?? '',
            resource: parseResource(r),
          }),
        );
        return all.find(d => !d.allowed)
          ? 'refused'
          : all.some(d => d.requires === 'approval')
            ? 'approval'
            : all.some(d => d.requires === 'confirm')
              ? 'confirm'
              : 'allowed';
      };
      const [now, then] = [verdict(holder!), verdict(with_draft)];
      if (now !== then) {
        differences.push({
          seq: call.seq,
          at: call.at,
          principal: call.body.principal?.name,
          operation: call.operation,
          resources: call.body.resources,
          today: now,
          draft: then,
        });
      }
    }
    return c.json({ replayed: calls.length, affected, differences });
  });

  // Data protection

  app.get('/masking', c => {
    guard(c, 'gateway.masking.manage', 'masking.read');
    return c.json({ rules: directory.maskingRules(), detectors: DETECTORS });
  });

  const saveRule = async (c: Context<Env>, id?: string) => {
    const caller = guard(c, 'gateway.masking.manage', 'masking.save');
    const before = directory.maskingRules().find(r => r.id === id);
    if (id && !before) throw new GatewayError('not_found_or_denied', 'That rule does not exist.');
    const rule = directory.saveMaskingRule(await c.req.json(), id);
    pipeline.recordAdmin(
      caller,
      'masking.save',
      'gateway.masking.manage',
      `${before ? 'Changed' : 'Added'} data protection rule "${rule.name}".`,
      {
        body: { input: { before: before ?? null, after: rule }, resources: [`masking:${rule.id}`] },
      },
    );
    return c.json(rule);
  };
  app.post('/masking', c => saveRule(c));
  app.put('/masking/:id', c => saveRule(c, c.req.param('id')));
  app.delete('/masking/:id', c => {
    const caller = guard(c, 'gateway.masking.manage', 'masking.delete');
    const rule = directory.maskingRules().find(r => r.id === c.req.param('id'));
    directory.deleteMaskingRule(c.req.param('id'));
    pipeline.recordAdmin(
      caller,
      'masking.delete',
      'gateway.masking.manage',
      `Deleted data protection rule "${rule?.name}".`,
      {
        body: { input: { before: rule }, resources: [`masking:${rule?.id}`] },
      },
    );
    return c.body(null, 204);
  });

  /** Shows what an agent would get for a pasted sample. Nothing is read from Kafka and nothing is stored. */
  app.post('/masking/preview', async c => {
    guard(c, 'gateway.masking.manage', 'masking.preview');
    const input = await body(
      c,
      z.object({
        cluster: z.string(),
        topic: z.string(),
        value: z.string().max(100_000),
        key: z.string().max(1_000).optional(),
      }),
    );
    const masker = new Masker(directory.maskingRules() as MaskingRule[], input.cluster, input.topic, value =>
      // Not the hashes of real records, or a sample would be a way to find a person in them.
      keys.hmac('masking', `preview\n${value}`),
    );
    return c.json(
      masker.mask({
        key: input.key === undefined ? null : Buffer.from(input.key),
        value: Buffer.from(input.value),
        headers: [],
      }),
    );
  });

  // Operations and coverage

  const describeOperation = (caller: Caller, op: Parameters<typeof inputSchema>[0]) => ({
    name: op.name,
    title: op.title,
    description: op.description,
    toolset: op.toolset,
    kind: op.kind,
    action: op.action,
    destructive: op.kind === 'write' && op.destructive,
    example: op.example,
    schema: z.toJSONSchema(inputSchema(op), { io: 'input' }),
    offered: pipeline.offers({ ...caller, principal: { ...caller.principal, toolsets: [...TOOLSETS] } }, op),
  });

  app.get('/operations', c =>
    c.json({
      operations: [...pipeline.operations.values()].map(op => describeOperation(c.get('caller'), op)),
    }),
  );

  app.post('/operations/:name', async c => {
    const { input, confirmed } = await body(
      c,
      z.object({ input: z.record(z.string(), z.unknown()).default({}), confirmed: z.string().optional() }),
    );
    const reply = await pipeline.execute(c.get('caller'), c.req.param('name'), input, {
      canConfirm: true,
      confirmed,
    });
    return c.json(reply);
  });

  app.get('/coverage', async c => {
    const caller = c.get('caller');
    const reports = await Promise.all(
      pipeline.visibleClusters(caller).map(async cluster => {
        if (!seesHealth(caller, cluster.id))
          return { cluster: cluster.id, error: 'Your roles do not let you see the cluster itself.' };
        const reply = await pipeline.execute(caller, 'kafka_describe_cluster', {
          cluster: cluster.id,
          include_apis: true,
        });
        if (!reply.ok) return { cluster: cluster.id, error: reply.error.message };
        const { apis } = reply.data as { apis?: { key: number; name?: string }[] };
        return {
          cluster: cluster.id,
          ...compareWithBroker(
            (apis ?? []).map(a => ({ apiKey: a.key, ...(a.name ? { name: a.name } : {}) })),
          ),
        };
      }),
    );
    return c.json({
      kafka: KAFKA_APIS,
      connect: CONNECT_ENDPOINTS,
      schema_registry: SCHEMA_REGISTRY_ENDPOINTS,
      reports,
    });
  });

  app.get('/status', c => c.json({ clusters: pool.clusters.map(k => k.id) }));

  // Secrets that a change produced

  const sealed = (c: Context<Env>) => {
    const row = db.get<{
      id: string;
      label: string;
      ciphertext: string;
      created_at: number;
      expires_at: number;
    }>(
      'SELECT id, label, ciphertext, created_at, expires_at FROM sealed_secrets WHERE id = ? AND owner_id = ? AND expires_at > ?',
      c.req.param('id') ?? '',
      c.get('caller').principal.id,
      Date.now(),
    );
    if (!row)
      throw new GatewayError(
        'not_found_or_denied',
        'This secret was already shown, has expired, or belongs to somebody else.',
      );
    return row;
  };

  app.get('/secrets/:id', c => {
    const { ciphertext, ...info } = sealed(c);
    return c.json(info);
  });

  app.post('/secrets/:id/reveal', c => {
    const caller = c.get('caller');
    const row = sealed(c);
    const value = keys.unseal(row.ciphertext, `${row.id}:${caller.principal.id}`);
    // Whoever deletes the row gets to see it, so it can never be shown twice.
    if (!db.run('DELETE FROM sealed_secrets WHERE id = ?', row.id)) {
      throw new GatewayError('not_found_or_denied', 'This secret was already shown.');
    }
    audit.append({
      kind: 'admin',
      operation: 'secret.reveal',
      decision: 'allowed',
      outcome: 'succeeded',
      requestId: row.id,
      body: { ...describeCaller(caller), summary: `Revealed ${row.label}.` },
    });
    return c.json({ label: row.label, value });
  });

  // Assistant

  app.post('/assistant', async c => {
    const conversation = await body(c, conversationSchema);
    const caller = c.get('caller');
    return streamSSE(c, async stream => {
      const abort = new AbortController();
      stream.onAbort(() => abort.abort());
      for await (const event of assistant.answer(caller, conversation, abort.signal)) {
        await stream.writeSSE({ event: event.type, data: JSON.stringify(event) });
      }
    });
  });

  return app;
}

function parseResource(text: string): Resource {
  const separator = text.indexOf(':');
  const type = text.slice(0, separator) as ResourceType;
  if (!RESOURCE_TYPES.includes(type)) {
    throw new GatewayError(
      'invalid_arguments',
      'Write the resource as type:name, for example topic:orders.created.',
    );
  }
  return { type, name: text.slice(separator + 1) };
}
