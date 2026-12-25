/**
 * Pure policy evaluation. The simulator in the console, tools/list filtering and the
 * enforcement pipeline all call this module, so what an administrator previews is
 * exactly what is enforced.
 */

export const ACTIONS = {
  'cluster.read': 'See brokers, quorum, features and health',
  'cluster.configs.read': 'Read broker, logger, group and client-metrics settings',
  'cluster.configs.alter': 'Change broker, logger, group and client-metrics settings',
  'cluster.features.alter': 'Change finalized feature levels',
  'cluster.nodes.alter': 'Unregister nodes and change quorum voters',
  'topics.read': 'List and describe topics, offsets and settings',
  'topics.create': 'Create topics',
  'topics.configs.alter': 'Change topic settings',
  'topics.partitions.add': 'Add partitions',
  'topics.partitions.reassign': 'Move partitions between brokers and log directories',
  'topics.leaders.elect': 'Trigger leader elections',
  'topics.delete': 'Delete topics',
  'records.read': 'Read records, after masking',
  'records.read_unmasked': 'Read records without masking',
  'records.produce': 'Write records',
  'records.consume_shared': 'Acquire and acknowledge records through a share group',
  'records.delete': 'Delete records before an offset',
  'groups.read': 'List and describe groups and their lag',
  'groups.offsets.alter': 'Reset or delete group offsets',
  'groups.members.remove': 'Remove members from a group',
  'groups.delete': 'Delete groups',
  'transactions.read': 'See transactions and producers',
  'transactions.abort': 'Fence producers and abort hanging transactions',
  'acls.read': 'List ACLs',
  'acls.create': 'Create ACLs',
  'acls.delete': 'Delete ACLs',
  'credentials.read': 'List SCRAM users and delegation tokens, never their secrets',
  'credentials.scram.alter': 'Create, rotate and delete SCRAM users',
  'credentials.tokens.alter': 'Create, renew and expire delegation tokens',
  'quotas.read': 'See client quotas',
  'quotas.alter': 'Change client quotas',
  'connectors.read': 'See connectors, plugins and status',
  'connectors.alter': 'Create and reconfigure connectors',
  'connectors.control': 'Pause, resume, stop and restart connectors',
  'connectors.offsets.alter': 'Change or reset connector offsets',
  'connectors.delete': 'Delete connectors',
  'schemas.read': 'Read schemas and compatibility settings',
  'schemas.register': 'Register schemas',
  'schemas.compatibility.alter': 'Change compatibility level and mode',
  'schemas.delete': 'Delete schemas',
  'gateway.principals.manage': 'Manage people, agents and tokens',
  'gateway.roles.manage': 'Manage roles',
  'gateway.masking.manage': 'Manage data protection rules',
  'gateway.approvals.decide': 'Approve or refuse changes requested by others',
  'gateway.audit.read': 'Read and export the audit log',
} as const;

export type Action = keyof typeof ACTIONS;
export const ACTION_NAMES = Object.keys(ACTIONS) as Action[];

export const RESOURCE_TYPES = [
  'cluster',
  'topic',
  'group',
  'transactional_id',
  'principal',
  'connector',
  'subject',
  'gateway',
] as const;
export type ResourceType = (typeof RESOURCE_TYPES)[number];

export interface Resource {
  type: ResourceType;
  name: string;
}

/** none: runs at once. confirm: the caller's own human confirms. approval: a different human decides. */
export type Requirement = 'none' | 'confirm' | 'approval';
const STRICTNESS: Record<Requirement, number> = { none: 0, confirm: 1, approval: 2 };

export interface Grant {
  effect: 'allow' | 'deny';
  actions: string[];
  clusters: string[];
  resources: string[];
  requires?: Requirement;
  breakGlass?: boolean;
  maxRecords?: number;
}

export interface Role {
  name: string;
  description: string;
  grants: Grant[];
}

export interface MatchedGrant {
  role: string;
  index: number;
  grant: Grant;
}

export interface Decision {
  allowed: boolean;
  requires: Requirement;
  breakGlass: boolean;
  maxRecords?: number;
  matched?: MatchedGrant;
  reason: string;
}

export interface Question {
  action: Action;
  cluster: string;
  resource: Resource;
}

/**
 * Matches `*` wildcards anywhere in the pattern. A wildcard never reaches internal
 * names (leading underscore, such as __consumer_offsets or _connect-configs): those
 * need a pattern that starts with an underscore itself.
 */
export function matchesPattern(pattern: string, value: string): boolean {
  if (pattern === value) return true;
  if (!pattern.includes('*')) return false;
  if (value.startsWith('_') && !pattern.startsWith('_')) return false;
  const parts = pattern.split('*');
  const first = parts[0] ?? '';
  const last = parts.at(-1) ?? '';
  if (!value.startsWith(first)) return false;
  let position = first.length;
  for (const part of parts.slice(1, -1)) {
    const found = value.indexOf(part, position);
    if (found === -1) return false;
    position = found + part.length;
  }
  return value.length - last.length >= position && value.endsWith(last);
}

function matchesResource(pattern: string, resource: Resource): boolean {
  if (pattern === '*') return matchesPattern('*', resource.name);
  const separator = pattern.indexOf(':');
  if (separator === -1) return false;
  const type = pattern.slice(0, separator);
  if (type !== resource.type) return false;
  return matchesPattern(pattern.slice(separator + 1), resource.name);
}

function matchesAction(pattern: string, action: Action): boolean {
  if (pattern === action) return true;
  // Reading raw personal data is never implied by a wildcard.
  if (action === 'records.read_unmasked') return false;
  // Kafka wildcards never reach into the gateway's own administration.
  if (action.startsWith('gateway.') && !pattern.startsWith('gateway.')) return false;
  return pattern.includes('*') && matchesPattern(pattern, action);
}

export function grantMatches(grant: Grant, question: Question): boolean {
  return (
    grant.actions.some(a => matchesAction(a, question.action)) &&
    grant.clusters.some(c => matchesPattern(c, question.cluster)) &&
    grant.resources.some(r => matchesResource(r, question.resource))
  );
}

export function decide(roles: Role[], question: Question): Decision {
  const where = `${question.resource.type} "${question.resource.name}" on ${question.cluster}`;
  let best: MatchedGrant | undefined;
  for (const role of roles) {
    for (const [index, grant] of role.grants.entries()) {
      if (!grantMatches(grant, question)) continue;
      if (grant.effect === 'deny') {
        return {
          allowed: false,
          requires: 'none',
          breakGlass: false,
          matched: { role: role.name, index, grant },
          reason: `Role "${role.name}" explicitly denies ${question.action} on ${where}.`,
        };
      }
      if (!best || isMorePermissive(grant, best.grant)) best = { role: role.name, index, grant };
    }
  }
  if (!best) {
    return {
      allowed: false,
      requires: 'none',
      breakGlass: false,
      reason: roles.length
        ? `None of the roles ${roles.map(r => `"${r.name}"`).join(', ')} allow ${question.action} on ${where}.`
        : `No role is assigned, so ${question.action} on ${where} is not allowed.`,
    };
  }
  const requires = best.grant.requires ?? 'none';
  const decision: Decision = {
    allowed: true,
    requires,
    breakGlass: best.grant.breakGlass ?? false,
    matched: best,
    reason: `Role "${best.role}" allows ${question.action} on ${where}${requires === 'none' ? '' : `, with ${requires === 'confirm' ? 'confirmation' : 'approval'}`}.`,
  };
  if (best.grant.maxRecords !== undefined) decision.maxRecords = best.grant.maxRecords;
  return decision;
}

function isMorePermissive(candidate: Grant, current: Grant): boolean {
  const a = STRICTNESS[candidate.requires ?? 'none'];
  const b = STRICTNESS[current.requires ?? 'none'];
  if (a !== b) return a < b;
  return (
    (candidate.maxRecords ?? Number.POSITIVE_INFINITY) > (current.maxRecords ?? Number.POSITIVE_INFINITY)
  );
}

/** The strictest of several decisions: one denial denies the whole operation. */
export function combine(decisions: Decision[]): Decision {
  const denied = decisions.find(d => !d.allowed);
  if (denied) return denied;
  const strictest = decisions.reduce((a, b) => (STRICTNESS[b.requires] > STRICTNESS[a.requires] ? b : a));
  const caps = decisions.map(d => d.maxRecords).filter(n => n !== undefined);
  const combined: Decision = {
    ...strictest,
    breakGlass: decisions.every(d => d.requires !== 'approval' || d.breakGlass),
  };
  if (caps.length) combined.maxRecords = Math.min(...caps);
  return combined;
}

export function stricter(a: Requirement, b: Requirement): Requirement {
  return STRICTNESS[a] >= STRICTNESS[b] ? a : b;
}

/** Whether any grant could allow the action on some resource. Used to decide which tools to list. */
export function mayEver(roles: Role[], action: Action, clusters: string[]): boolean {
  return roles.some(role =>
    role.grants.some(
      grant =>
        grant.effect === 'allow' &&
        grant.actions.some(a => matchesAction(a, action)) &&
        clusters.some(cluster => grant.clusters.some(c => matchesPattern(c, cluster))),
    ),
  );
}

/** Whoever asks, with every set of roles that has to agree. */
export interface Holder {
  roles: Role[];
  /** An agent never gets more than the person who answers for it. */
  ownerRoles?: Role[] | undefined;
  /** A role that narrows the caller further. */
  narrowedTo?: Role | undefined;
}

const layers = (holder: Holder): Role[][] => [
  holder.roles,
  ...(holder.ownerRoles ? [holder.ownerRoles] : []),
  ...(holder.narrowedTo ? [[holder.narrowedTo]] : []),
];

export const decideFor = (holder: Holder, question: Question): Decision =>
  combine(layers(holder).map(roles => decide(roles, question)));

export const mayEverFor = (holder: Holder, action: Action, clusters: string[]): boolean =>
  layers(holder).every(roles => mayEver(roles, action, clusters));
