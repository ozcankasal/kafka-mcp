import { z } from 'zod';
import { type ClusterConfig, type Config, publicUrl } from '../config.ts';
import { RestReader } from '../external/rest.ts';
import type { ClusterPool } from '../kafka/pool.ts';
import type {
  ApplyContext,
  Need,
  Operation,
  Outcome,
  PlanResult,
  ReadContext,
  WriteOperation,
} from '../ops/define.ts';
import type { Database } from '../store/db.ts';
import type { AuditBody, AuditEntry, AuditLog } from './audit.ts';
import { digest, plain } from './canonical.ts';
import type { Change, Changes, Plan } from './changes.ts';
import type { Access, Directory, Principal } from './directory.ts';
import { type ErrorBody, GatewayError, toErrorBody } from './errors.ts';
import { Limiter } from './limiter.ts';
import { Masker } from './masking.ts';
import {
  type Action,
  combine,
  type Decision,
  decide,
  decideFor,
  type Holder,
  mayEverFor,
  type Requirement,
  type Role,
  stricter,
} from './policy.ts';
import { type Keyring, newId, safeEqual } from './secrets.ts';

export type Via = 'mcp' | 'console' | 'assistant';
export const SCOPES = ['kafka:read', 'kafka:write', 'kafka:admin'] as const;
export type Scope = (typeof SCOPES)[number];

export interface Caller extends Access {
  via: Via;
  credentialId: string;
  client?: string | undefined;
  /** Set for OAuth access tokens. Gateway tokens and sessions are limited by their roles alone. */
  scopes?: string[] | undefined;
  /** A role that narrows this caller further. Both have to allow a request. */
  narrowedTo?: Role | undefined;
}

export interface ChangeRef {
  id: string;
  status: Change['status'];
  requires: Change['requirement'];
  url: string;
  expires_at: string;
}

export type WriteStatus =
  'dry_run' | 'confirmation_required' | 'approval_required' | 'verified' | 'accepted_pending' | 'failed';

export interface WriteReply {
  status: WriteStatus;
  summary: string;
  requires?: Requirement;
  /** People who could approve this right now. */
  can_be_approved_by?: string[];
  plan?: Plan;
  change_request?: ChangeRef;
  result?: unknown;
}

export type Reply =
  | { ok: true; kind: 'read'; requestId: string; data: unknown; untrusted: boolean }
  | { ok: true; kind: 'write'; requestId: string; data: WriteReply; untrusted: boolean; fingerprint: string }
  | { ok: false; requestId: string; error: ErrorBody };

export interface ExecuteOptions {
  /** The client can show the plan to its user and come back with an answer. */
  canConfirm?: boolean;
  /** The user accepted the plan with this fingerprint. */
  confirmed?: string | undefined;
}

const commonRead = {
  cluster: z.string().optional().describe('Cluster id. May be left out when there is only one.'),
};
const commonWrite = {
  ...commonRead,
  dry_run: z.boolean().default(false).describe('Return the plan without changing anything.'),
  reason: z.string().max(1_000).optional().describe('Why this is needed. Shown to the approver.'),
};

export function inputSchema(op: Operation): z.ZodObject {
  const common = op.kind === 'write' ? commonWrite : op.global ? {} : commonRead;
  return z.strictObject({ ...(op.input as z.ZodObject).shape, ...common });
}

export function requiredScope(op: Operation): Scope {
  if (op.kind === 'read') return 'kafka:read';
  return op.identity === 'admin' ? 'kafka:admin' : 'kafka:write';
}

export function coversScope(granted: string[], needed: Scope): boolean {
  return SCOPES.slice(SCOPES.indexOf(needed)).some(scope => granted.includes(scope));
}

export interface PipelineDeps {
  config: Config;
  db: Database;
  pool: ClusterPool;
  directory: Directory;
  changes: Changes;
  audit: AuditLog;
  keys: Keyring;
  operations: ReadonlyMap<string, Operation>;
  log?: (event: Record<string, unknown>) => void;
}

/**
 * The single way to Kafka. MCP clients, the console and the assistant all come through
 * execute(), and nothing else in the process holds a Kafka connection.
 */
export class Pipeline {
  readonly #deps: PipelineDeps;
  readonly #limiter: Limiter;
  readonly #url: string;

  constructor(deps: PipelineDeps) {
    this.#deps = deps;
    this.#limiter = new Limiter(
      deps.config.limits.requests_per_minute,
      deps.config.limits.concurrent_requests,
    );
    this.#url = publicUrl(deps.config);
  }

  get operations(): ReadonlyMap<string, Operation> {
    return this.#deps.operations;
  }

  /** Marks everything that was cut off by a crash, so that nobody mistakes it for done. */
  recover(): number {
    const { audit, changes } = this.#deps;
    const intents = audit.unresolvedIntents();
    for (const intent of intents) {
      audit.append({
        kind: 'outcome',
        operation: intent.operation,
        cluster: intent.cluster ?? undefined,
        decision: 'none',
        outcome: 'unknown',
        requestId: intent.request_id,
        changeId: intent.change_id ?? undefined,
        body: {
          principal: intent.body.principal,
          reason: 'The gateway stopped before the result was known.',
        },
      });
    }
    changes.recover();
    return intents.length;
  }

  decide(caller: Holder & { owner?: Principal | undefined }, need: Need, cluster: string): Decision {
    const question = { ...need, cluster };
    const decision = decideFor(caller, question);
    if (decision.allowed || !caller.ownerRoles || decide(caller.ownerRoles, question).allowed)
      return decision;
    if (!decide(caller.roles, question).allowed) return decision;
    // An agent hears that its owner is the limit, but not which roles the owner has.
    const { matched, ...rest } = decision;
    return {
      ...rest,
      reason: `${caller.owner?.name ?? 'The owner'} answers for this agent and may not do ${need.action} on ${need.resource.type} "${need.resource.name}" on ${cluster}, so the agent may not either.`,
    };
  }

  /** Whether an operation belongs in the tool list of this caller. */
  offers(caller: Holder & Pick<Caller, 'principal'>, op: Operation): boolean {
    return (
      op.toolset === 'core' || (caller.principal.toolsets.includes(op.toolset) && this.usable(caller, op))
    );
  }

  /** Whether an operation makes sense for this caller at all, listed or not. */
  usable(caller: Holder, op: Operation): boolean {
    if (op.toolset === 'core') return true;
    const clusters = this.#deps.config.clusters
      .filter(c => op.kind === 'read' || !c.read_only)
      .filter(c => op.toolset !== 'connect' || c.connect)
      .filter(c => op.toolset !== 'schemas' || c.schema_registry)
      .map(c => c.id);
    return mayEverFor(caller, op.action, clusters);
  }

  /** Permission for the gateway's own administration. Refusals are audited here, successes by the caller. */
  authorizeGateway(caller: Caller, action: Action, operation: string): void {
    const need: Need = { action, resource: { type: 'gateway', name: action.split('.')[1]! } };
    const decision = this.decide(caller, need, 'gateway');
    if (decision.allowed) return;
    this.#deps.audit.append({
      kind: 'admin',
      operation,
      decision: 'refused',
      requestId: newId('req'),
      body: { ...describeCaller(caller), action, reason: decision.reason },
    });
    throw new GatewayError('denied', `You do not have permission to do this (${action}).`);
  }

  recordAdmin(
    caller: Caller,
    operation: string,
    action: Action,
    summary: string,
    extra: Partial<AuditEntry> = {},
  ): void {
    this.#deps.audit.append({
      kind: 'admin',
      operation,
      decision: 'allowed',
      outcome: 'succeeded',
      requestId: newId('req'),
      ...extra,
      body: { ...describeCaller(caller), action, summary, ...extra.body },
    });
  }

  async execute(caller: Caller, name: string, raw: unknown, options: ExecuteOptions = {}): Promise<Reply> {
    const requestId = newId('req');
    const trace: Trace = { started: Date.now(), decided: false, body: describeCaller(caller) };
    let release: (() => void) | undefined;
    try {
      release = this.#limiter.enter(caller.principal.id);
      const op = this.#deps.operations.get(name);
      if (!op) throw new GatewayError('not_found_or_denied', `There is no operation called "${name}".`);
      return await this.#run(caller, op, raw, options, requestId, trace);
    } catch (error) {
      return this.#fail(caller, name, error, requestId, trace);
    } finally {
      release?.();
    }
  }

  /** Records calls that failed before they reached an operation, such as malformed arguments. */
  recordRejected(caller: Caller, operation: string, message: string): string {
    const requestId = newId('req');
    this.#deps.audit.append({
      kind: 'call',
      operation: operation.slice(0, 100),
      decision: 'none',
      outcome: 'invalid',
      requestId,
      body: { ...describeCaller(caller), error: 'invalid_arguments', reason: message.slice(0, 500) },
    });
    return requestId;
  }

  async #run(
    caller: Caller,
    op: Operation,
    raw: unknown,
    options: ExecuteOptions,
    requestId: string,
    trace: Trace,
  ): Promise<Reply> {
    if (caller.scopes && !coversScope(caller.scopes, requiredScope(op))) {
      throw new GatewayError('insufficient_scope', `The access token lacks the scope ${requiredScope(op)}.`);
    }
    const parsed = inputSchema(op).safeParse(raw ?? {});
    if (!parsed.success) throw new GatewayError('invalid_arguments', z.prettifyError(parsed.error));
    const { cluster: clusterId, dry_run: dryRun, reason, ...input } = parsed.data as Record<string, unknown>;
    const cluster = this.#cluster(caller, clusterId as string | undefined, op);
    trace.cluster = cluster.id;
    trace.body.action = op.action;
    trace.body.stated_reason = reason as string | undefined;

    const needs = op.needs(input);
    trace.body.resources = needs.map(n => `${n.resource.type}:${n.resource.name}`);
    trace.body.input = plain(op.redact ? op.redact(input) : input);
    const decision = this.#authorize(caller, op, needs, cluster);
    trace.decided = true;
    if (decision.matched) trace.body.grant = { role: decision.matched.role, index: decision.matched.index };

    const context = this.#readContext(caller, op, cluster, decision);
    if (op.kind === 'read') {
      const data = plain(await op.run(context, input));
      this.#record(op.name, { kind: 'call', decision: 'allowed', outcome: 'succeeded', requestId }, trace);
      return { ok: true, kind: 'read', requestId, data, untrusted: op.untrusted ?? false };
    }
    return await this.#change(caller, op, input, {
      decision,
      cluster,
      context,
      requestId,
      trace,
      options,
      dryRun: dryRun === true,
      reason: reason as string | undefined,
    });
  }

  #cluster(caller: Caller, id: string | undefined, op: Operation): ClusterConfig {
    const { config } = this.#deps;
    if (op.kind === 'read' && op.global) return config.clusters[0]!;
    if (id === undefined && config.clusters.length === 1) return config.clusters[0]!;
    const visible = this.visibleClusters(caller);
    const found = visible.find(c => c.id === id);
    if (found) return found;
    throw new GatewayError(
      id === undefined ? 'invalid_arguments' : 'not_found_or_denied',
      id === undefined
        ? 'Say which cluster you mean.'
        : `Cluster "${id}" does not exist or is not visible to you.`,
      { next: { tool: 'kafka_list_clusters' }, details: { clusters: visible.map(c => c.id) } },
    );
  }

  /** The clusters on which the caller may do anything at all. */
  visibleClusters(caller: Caller): ClusterConfig[] {
    const actions = new Set([...this.#deps.operations.values()].map(op => op.action));
    return this.#deps.config.clusters.filter(c => [...actions].some(a => mayEverFor(caller, a, [c.id])));
  }

  #authorize(caller: Caller, op: Operation, needs: Need[], cluster: ClusterConfig): Decision {
    if (op.toolset === 'core') {
      return { allowed: true, requires: 'none', breakGlass: false, reason: 'Available to everyone.' };
    }
    if (needs.length === 0) {
      if (mayEverFor(caller, op.action, [cluster.id])) {
        return {
          allowed: true,
          requires: 'none',
          breakGlass: false,
          reason: 'Entries are filtered one by one.',
        };
      }
      throw this.#denied(`You do not have ${op.action} on ${cluster.id}.`, op.action, undefined);
    }
    const decisions = needs.map(need => this.decide(caller, need, cluster.id));
    const failed = decisions.findIndex(d => !d.allowed);
    if (failed !== -1) {
      const need = needs[failed]!;
      throw this.#denied(decisions[failed]!.reason, need.action, need);
    }
    return combine(decisions);
  }

  #denied(reason: string, action: Action, need: Need | undefined): GatewayError {
    const grantors = this.#grantors();
    return new GatewayError('denied', reason, {
      details: { missing_permission: action, ...(grantors.length ? { can_be_granted_by: grantors } : {}) },
      ...(need
        ? {
            next: {
              tool: 'kafka_access_explain',
              arguments: { action, resource: `${need.resource.type}:${need.resource.name}` },
            },
          }
        : {}),
    });
  }

  /** People who can change roles. */
  #grantors(): string[] {
    return this.#peopleWho('gateway.roles.manage', 'roles').map(p => p.name);
  }

  /** People who can approve what this caller asks for. Nobody approves for themselves or their agents. */
  approvers(caller: Pick<Caller, 'principal'>): string[] {
    const { id, owner_id } = caller.principal;
    return this.#peopleWho('gateway.approvals.decide', 'approvals')
      .filter(p => p.id !== id && p.id !== owner_id)
      .map(p => p.name);
  }

  #peopleWho(action: Action, name: string): Principal[] {
    const { directory } = this.#deps;
    return directory
      .principals()
      .filter(p => p.kind === 'human' && !p.disabled)
      .filter(p => {
        const access = directory.access(p.id);
        return (
          access && this.decide(access, { action, resource: { type: 'gateway', name } }, 'gateway').allowed
        );
      });
  }

  #readContext(caller: Caller, op: Operation, cluster: ClusterConfig, decision: Decision): ReadContext {
    const { config, pool, directory, changes, keys } = this.#deps;
    const cursorKey = `${caller.principal.id}\n${op.name}\n${cluster.id}\n`;
    return {
      cluster,
      limits: config.limits,
      // Resolved lazily, so that operations about the gateway itself work while Kafka is down.
      get kafka() {
        return pool.kafka(cluster, 'reader');
      },
      can: (action, type, name) =>
        this.decide(caller, { action, resource: { type, name } }, cluster.id).allowed,
      maxRecords: Math.min(decision.maxRecords ?? config.limits.max_records, config.limits.max_records),
      masker: topic => {
        const raw = this.decide(
          caller,
          { action: 'records.read_unmasked', resource: { type: 'topic', name: topic } },
          cluster.id,
        );
        // The assistant sends what it reads to a model provider. A right to see a value is not that.
        if (raw.allowed && caller.via !== 'assistant') return undefined;
        return new Masker(directory.maskingRules(), cluster.id, topic, value => keys.hmac('masking', value));
      },
      cursor: {
        sign: value => {
          const json = Buffer.from(JSON.stringify(value)).toString('base64url');
          return `${json}.${keys.hmac('cursor', cursorKey + json).slice(0, 32)}`;
        },
        open: cursor => {
          const [json = '', mac = ''] = cursor.split('.');
          if (!safeEqual(mac, keys.hmac('cursor', cursorKey + json).slice(0, 32))) {
            throw new GatewayError(
              'invalid_arguments',
              'This cursor is not valid here. Start again without one.',
            );
          }
          return JSON.parse(Buffer.from(json, 'base64url').toString('utf8'));
        },
      },
      connect: () => new RestReader(pool.rest(cluster, 'connect')),
      schemas: () => new RestReader(pool.rest(cluster, 'schema_registry')),
      validate: async (api, args, operation, node) => {
        const identity = op.kind === 'write' && op.identity !== 'none' ? op.identity : 'reader';
        // validateOnly is the last argument of all of these, and it is always true here.
        return await pool
          .kafka(cluster, identity)
          .call(api, [...args, true], { operation, node, partial: true });
      },
      gateway: {
        clusters: () => this.visibleClusters(caller),
        explain: (need, id) => this.decide(caller, need, id),
        grantors: () => this.#grantors(),
        approvers: () => this.approvers(caller),
        change: id => {
          const change = changes.get(id);
          return change?.principal_id === caller.principal.id
            ? { ...change, url: this.changeUrl(id) }
            : undefined;
        },
      },
    };
  }

  changeUrl(id: string): string {
    return `${this.#url}/approvals/${id}`;
  }

  async #change(
    caller: Caller,
    op: WriteOperation,
    input: Record<string, unknown>,
    run: {
      decision: Decision;
      cluster: ClusterConfig;
      context: ReadContext;
      requestId: string;
      trace: Trace;
      options: ExecuteOptions;
      dryRun: boolean;
      reason: string | undefined;
    },
  ): Promise<Reply> {
    const { cluster, context, requestId, trace, options } = run;
    const { changes, directory } = this.#deps;
    if (cluster.read_only && !run.dryRun) {
      trace.decided = false;
      throw new GatewayError('denied', `Cluster "${cluster.id}" is read-only in the gateway configuration.`);
    }

    const planned = await op.plan(context, input);
    let { decision } = run;
    if (planned.needs?.length) {
      const found = this.#authorize(caller, op, planned.needs, cluster);
      // Without a need of its own, the operation was only let through to look at the cluster.
      decision = decision.matched ? combine([decision, found]) : found;
    }
    // What deletes data is risky even if the operation as a whole is not.
    const risky = isRisky(op, input) || Boolean(planned.plan.losses?.length);
    let requires = risky ? stricter(decision.requires, cluster.risky_changes) : decision.requires;
    if (
      requires === 'approval' &&
      decision.breakGlass &&
      !op.noBreakGlass &&
      caller.principal.kind === 'human'
    ) {
      const emergency = directory.activeBreakGlass(caller.principal.id);
      if (emergency) {
        requires = 'none';
        trace.body.break_glass = emergency.id;
      }
    }

    const plan = plain(planned.plan) as Plan;
    if (plan.rollback) {
      const undo = this.#deps.operations.get(plan.rollback.tool);
      if (
        undo?.kind === 'write' &&
        isRisky(undo, plan.rollback.arguments) &&
        cluster.risky_changes === 'approval'
      )
        plan.rollback.needs_approval = true;
    }
    const approvers = requires === 'approval' ? { can_be_approved_by: this.approvers(caller) } : {};
    const fingerprint = digest(planned.binds);
    trace.body.summary = plan.title;
    const reply = (data: WriteReply): Reply => ({
      ok: true,
      kind: 'write',
      requestId,
      data: plain(data) as WriteReply,
      untrusted: op.untrusted ?? false,
      fingerprint,
    });

    if (run.dryRun) {
      this.#record(op.name, { kind: 'call', decision: 'allowed', outcome: 'dry_run', requestId }, trace);
      const then = {
        none: 'Repeat the call without dry_run to apply it.',
        confirm: 'Applying it needs your confirmation.',
        approval: 'Applying it needs approval from another person.',
      };
      return reply({
        status: 'dry_run',
        summary: `${plan.title}. Nothing was changed. ${then[requires]}`,
        requires,
        ...approvers,
        plan,
      });
    }

    let change: Change | undefined;
    if (requires === 'confirm' && options.confirmed !== undefined) {
      if (options.confirmed !== fingerprint) {
        throw new GatewayError(
          'precondition_failed',
          'The cluster changed while you were deciding. Look at the new plan.',
          {
            retryable: true,
          },
        );
      }
      trace.body.client_asserted = caller.via !== 'console';
    } else if (requires !== 'none') {
      const inputDigest = digest({ cluster: cluster.id, input });
      change = changes.open(caller.principal.id, op.name, inputDigest);
      if (change?.requirement === 'confirm' && requires === 'approval' && change.status !== 'executing') {
        changes.void(
          change.id,
          'It became risky after it was requested, so another person has to approve it.',
        );
        change = undefined;
      }
      if (!change && requires === 'confirm' && options.canConfirm) {
        this.#record(
          op.name,
          { kind: 'call', decision: 'waiting', outcome: 'confirmation', requestId },
          trace,
        );
        return reply({ status: 'confirmation_required', summary: plan.title, requires, plan });
      }
      change ??= changes.request({
        requirement: requires,
        principalId: caller.principal.id,
        credentialId: caller.credentialId,
        cluster: cluster.id,
        operation: op.name,
        // The digest identifies the call. Payloads and secrets themselves are not kept.
        input: (op.redact ? op.redact(input) : input) as Record<string, unknown>,
        digest: inputDigest,
        plan,
        fingerprint,
        reason: run.reason,
      });
      trace.changeId = change.id;
      if (change.status === 'executing') {
        throw new GatewayError('conflict', 'This change is being applied right now.', {
          retryable: true,
          retryAfterMs: 2_000,
          next: { tool: 'kafka_get_change_request', arguments: { id: change.id } },
        });
      }
      if (change.status === 'pending') {
        this.#record(op.name, { kind: 'call', decision: 'waiting', outcome: 'pending', requestId }, trace);
        const asked = change.requirement === 'approval';
        const who = asked ? 'another person approves it' : 'you or the owner confirm it';
        return reply({
          status: asked ? 'approval_required' : 'confirmation_required',
          summary: `${plan.title}: nothing happens until ${who} in the console. Repeat the identical call afterwards.`,
          requires: change.requirement,
          ...(asked ? approvers : {}),
          plan: change.plan,
          change_request: this.changeRef(change),
        });
      }
      const approver = change.decided_by ? directory.access(change.decided_by) : undefined;
      if (change.fingerprint !== fingerprint || !approver) {
        const why = approver
          ? 'The cluster changed after this request was approved, so the approval no longer applies.'
          : 'The person who approved this request no longer has access.';
        changes.void(change.id, why);
        throw new GatewayError('precondition_failed', `${why} Repeat the call to ask again.`, {
          retryable: true,
        });
      }
      if (!changes.claim(change.id))
        throw new GatewayError('conflict', 'This approval has already been used.');
    }
    return await this.#apply(caller, op, input, { ...run, planned, change, reply, plan });
  }

  async #apply(
    caller: Caller,
    op: WriteOperation,
    input: Record<string, unknown>,
    run: {
      cluster: ClusterConfig;
      context: ReadContext;
      requestId: string;
      trace: Trace;
      planned: PlanResult;
      plan: Plan;
      change: Change | undefined;
      reply(data: WriteReply): Reply;
    },
  ): Promise<Reply> {
    const { changes, pool } = this.#deps;
    const { cluster, change, requestId, trace } = run;
    // If this cannot be written down, it does not happen.
    try {
      this.#record(op.name, { kind: 'intent', decision: 'allowed', requestId }, trace);
    } catch (error) {
      if (change) changes.finish(change.id, 'failed', { error: 'The audit log could not be written.' });
      throw error;
    }
    trace.intent = true;
    let outcome: Outcome;
    try {
      const context: ApplyContext = Object.defineProperties({} as ApplyContext, {
        ...Object.getOwnPropertyDescriptors(run.context),
        writer: { get: () => pool.kafka(cluster, op.identity === 'none' ? 'reader' : op.identity) },
        openWriter: { value: () => pool.open(cluster, op.identity === 'none' ? 'reader' : op.identity) },
        connectWriter: { value: () => pool.rest(cluster, 'connect') },
        schemasWriter: { value: () => pool.rest(cluster, 'schema_registry') },
        sealSecret: { value: (label: string, value: string) => this.#seal(caller, label, value) },
      });
      outcome = await op.apply(context, input, run.planned);
    } catch (error) {
      const unknown = error instanceof GatewayError && error.code === 'outcome_unknown';
      const message = toErrorBody(error, requestId).message;
      if (change) changes.finish(change.id, unknown ? 'unknown' : 'failed', { error: message });
      throw error;
    }
    const data = plain(outcome.data) ?? undefined;
    if (change) {
      changes.finish(change.id, outcome.status === 'failed' ? 'failed' : 'succeeded', {
        summary: outcome.summary,
        data,
      });
    }
    trace.body.summary = outcome.summary;
    this.#record(op.name, { kind: 'outcome', decision: 'none', outcome: outcome.status, requestId }, trace);
    const after = change ? changes.get(change.id) : undefined;
    return run.reply({
      status: outcome.status,
      summary: outcome.summary,
      plan: run.plan,
      ...(after ? { change_request: this.changeRef(after) } : {}),
      ...(data === undefined ? {} : { result: data }),
    });
  }

  #seal(caller: Caller, label: string, value: string): { reveal_in_console: string } {
    const id = newId('sec');
    const owner = caller.owner ?? caller.principal;
    const now = Date.now();
    this.#deps.db.run(
      'INSERT INTO sealed_secrets (id, owner_id, label, ciphertext, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?)',
      id,
      owner.id,
      label,
      this.#deps.keys.seal(value, `${id}:${owner.id}`),
      now,
      now + 86_400_000,
    );
    return { reveal_in_console: `${this.#url}/secrets/${id}` };
  }

  changeRef(change: Change): ChangeRef {
    return {
      id: change.id,
      status: change.status,
      requires: change.requirement,
      url: this.changeUrl(change.id),
      expires_at: new Date(change.expires_at).toISOString(),
    };
  }

  #record(operation: string, entry: Omit<AuditEntry, 'operation' | 'body'>, trace: Trace): void {
    this.#deps.audit.append({
      operation,
      cluster: trace.cluster,
      changeId: trace.changeId,
      ...entry,
      body: { ...trace.body, duration_ms: Date.now() - trace.started },
    });
  }

  #fail(caller: Caller, name: string, error: unknown, requestId: string, trace: Trace): Reply {
    const { log } = this.#deps;
    const body = toErrorBody(error, requestId);
    if (body.code === 'rate_limited') {
      const first = body.details?.first === true;
      delete body.details;
      if (!first) return { ok: false, requestId, error: body };
    }
    if (body.code === 'internal' || body.code === 'kafka_error' || body.code === 'kafka_unavailable') {
      const cause = error instanceof Error ? (error.cause ?? error) : error;
      log?.({
        level: 'error',
        event: 'operation_failed',
        request_id: requestId,
        operation: name,
        principal: caller.principal.id,
        code: body.code,
        cause:
          cause instanceof Error ? (body.code === 'internal' ? cause.stack : cause.message) : String(cause),
      });
    }
    trace.body.error = body.code;
    trace.body.reason = body.message;
    const verdict = (): Pick<AuditEntry, 'kind' | 'decision' | 'outcome'> => {
      if (trace.intent) {
        return {
          kind: 'outcome',
          decision: 'none',
          outcome: body.code === 'outcome_unknown' ? 'unknown' : 'failed',
        };
      }
      if (trace.decided) return { kind: 'call', decision: 'allowed', outcome: 'failed' };
      if (body.code === 'invalid_arguments') return { kind: 'call', decision: 'none', outcome: 'invalid' };
      return { kind: 'call', decision: 'refused' };
    };
    try {
      this.#record(name.slice(0, 100), { ...verdict(), requestId }, trace);
    } catch (auditError) {
      log?.({ level: 'error', event: 'audit_failed', request_id: requestId, cause: String(auditError) });
    }
    return { ok: false, requestId, error: body };
  }
}

function isRisky(op: WriteOperation, input: Record<string, unknown>): boolean {
  return typeof op.risky === 'function' ? op.risky(input) : op.risky === true;
}

interface Trace {
  started: number;
  /** Set once the caller was allowed to try. */
  decided: boolean;
  intent?: boolean;
  cluster?: string;
  changeId?: string;
  body: AuditBody;
}

export function describeCaller(caller: Caller): AuditBody {
  const { principal, owner } = caller;
  return {
    principal: { id: principal.id, name: principal.name, kind: principal.kind, owner: owner?.name },
    via: caller.via,
    credential: caller.credentialId,
    client: caller.client,
  };
}
