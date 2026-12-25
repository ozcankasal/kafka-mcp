import type { z } from 'zod';
import type { ClusterConfig, Config } from '../config.ts';
import type { Change, Plan } from '../core/changes.ts';
import type { Toolset } from '../core/directory.ts';
import { GatewayError } from '../core/errors.ts';
import type { Masker } from '../core/masking.ts';
import type { Action, Decision, Resource, ResourceType } from '../core/policy.ts';
import type { RestClient, RestReader } from '../external/rest.ts';
import type { KafkaClient } from '../kafka/client.ts';

export interface Need {
  action: Action;
  resource: Resource;
}

/** The protocol calls with a validate-only mode. */
export type ValidatingApi =
  'CreateTopics' | 'CreatePartitions' | 'IncrementalAlterConfigs' | 'AlterClientQuotas' | 'UpdateFeatures';

/** Everything a read may touch. The Kafka identity behind `kafka` cannot change anything. */
export interface ReadContext {
  cluster: ClusterConfig;
  limits: Config['limits'];
  kafka: KafkaClient;
  /** Whether the caller may do this. List operations use it to leave out what the caller may not see. */
  can(action: Action, type: ResourceType, name: string): boolean;
  /** Record limit from the caller's grant, when one is set. */
  maxRecords: number;
  masker(topic: string): Masker | undefined;
  cursor: { sign(value: unknown): string; open(cursor: string): unknown };
  connect(): RestReader;
  schemas(): RestReader;
  /** Lets Kafka check a change without making it. */
  validate(api: ValidatingApi, args: unknown[], operation: string, node?: number): Promise<any>;
  gateway: GatewayPort;
}

/** What the few operations about the gateway itself may see. */
export interface GatewayPort {
  /** Clusters on which the caller may do at least one thing. */
  clusters(): ClusterConfig[];
  explain(need: Need, cluster: string): Decision;
  /** People who can change roles. */
  grantors(): string[];
  /** People who can approve a change of this caller. */
  approvers(): string[];
  /** A change request of this caller. */
  change(id: string): (Change & { url: string }) | undefined;
}

/** Handed out only after the decision, with an identity that is allowed to make the change. */
export interface ApplyContext extends ReadContext {
  writer: KafkaClient;
  /** Like writer, but on connections of its own that the operation closes. */
  openWriter(): KafkaClient;
  connectWriter(): RestClient;
  schemasWriter(): RestClient;
  /** Stores a generated secret so that its owner can reveal it once in the console. */
  sealSecret(label: string, value: string): { reveal_in_console: string };
}

export interface PlanResult<State = unknown> {
  plan: Plan;
  /** Cluster state the plan depends on. An approval is void when it differs at execution. */
  binds: unknown;
  /** Carried to apply. Never leaves the process. */
  state: State;
  /** Permissions for resources that only the cluster could name, on top of those from needs(). */
  needs?: Need[];
}

export interface Outcome {
  /** verified: re-read and confirmed. accepted_pending: Kafka accepted it and is still working on it. */
  status: 'verified' | 'accepted_pending' | 'failed';
  summary: string;
  data?: unknown;
}

interface Base<S extends z.ZodObject> {
  name: `kafka_${string}`;
  title: string;
  description: string;
  toolset: Toolset | 'core';
  input: S;
  /** A realistic call, used in the reference documentation and checked by the tests. */
  example: z.input<S>;
  /** Permissions for this exact input. Lists return none and filter each entry instead. */
  needs(input: z.output<S>): Need[];
  /** The permission that decides whether the operation is offered at all. */
  action: Action;
  /** Returns content written by third parties, such as records. */
  untrusted?: boolean;
  /** Removes payloads from what the audit log stores. */
  redact?(input: z.output<S>): unknown;
}

export interface ReadOperation<S extends z.ZodObject = z.ZodObject> extends Base<S> {
  kind: 'read';
  /** Works without a cluster. */
  global?: boolean;
  run(context: ReadContext, input: z.output<S>): Promise<unknown>;
}

export interface WriteOperation<S extends z.ZodObject = z.ZodObject, State = any> extends Base<S> {
  kind: 'write';
  identity: 'operator' | 'admin' | 'none';
  destructive: boolean;
  idempotent: boolean;
  /**
   * Risky enough to need a second person, whatever a role grants. See risky_changes in the configuration.
   * A plan that names losses always is. "losses" says so where nothing else makes the operation risky.
   */
  risky?: boolean | 'losses' | ((input: z.output<S>) => boolean);
  /** Emergency access never covers these. */
  noBreakGlass?: boolean;
  plan(context: ReadContext, input: z.output<S>): Promise<PlanResult<State>>;
  apply(context: ApplyContext, input: z.output<S>, planned: PlanResult<State>): Promise<Outcome>;
}

export type Operation = ReadOperation<any> | WriteOperation<any>;

export function read<S extends z.ZodObject>(operation: Omit<ReadOperation<S>, 'kind'>): ReadOperation<S> {
  return { kind: 'read', ...operation };
}

export function write<S extends z.ZodObject, State>(
  operation: Omit<WriteOperation<S, State>, 'kind'>,
): WriteOperation<S, State> {
  return { kind: 'write', ...operation };
}

export const on = (action: Action, type: ResourceType, name: string): Need => ({
  action,
  resource: { type, name },
});

/** Cluster-wide permissions are asked for the cluster itself. */
export const onCluster = (action: Action): Need => ({ action, resource: { type: 'cluster', name: 'kafka' } });

export function precondition(ok: unknown, message: string, hint?: string): asserts ok {
  if (!ok) throw new GatewayError('precondition_failed', message, hint ? { next: { hint } } : {});
}

export { GatewayError };

export function missing(what: string, name: string, tool?: string): GatewayError {
  return new GatewayError(
    'not_found_or_denied',
    `${what} "${name}" does not exist.`,
    tool ? { next: { tool } } : {},
  );
}

/** Polls until the condition holds. Returns false when it does not within the time limit. */
export async function until(check: () => Promise<boolean>, timeoutMs = 5_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  for (let wait = 50; ; wait = Math.min(wait * 2, 500)) {
    if (await check().catch(() => false)) return true;
    if (Date.now() + wait > deadline) return false;
    await new Promise(resolve => setTimeout(resolve, wait));
  }
}

/** One page of a name-sorted list, with a signed cursor for the next one. */
export function paginate<T>(
  context: ReadContext,
  items: T[],
  name: (item: T) => string,
  input: { limit?: number | undefined; cursor?: string | undefined },
): { items: T[]; total: number; next_cursor?: string } {
  const sorted = items.toSorted((a, b) => (name(a) < name(b) ? -1 : 1));
  const after = input.cursor === undefined ? undefined : String(context.cursor.open(input.cursor));
  const from = after === undefined ? 0 : sorted.findIndex(item => name(item) > after);
  const page = from === -1 ? [] : sorted.slice(from, from + (input.limit ?? 50));
  const last = page.at(-1);
  const more = last !== undefined && from + page.length < sorted.length;
  return {
    items: page,
    total: items.length,
    ...(more ? { next_cursor: context.cursor.sign(name(last)) } : {}),
  };
}
