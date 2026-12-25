import { z } from 'zod';
import type { Database } from '../store/db.ts';
import { GatewayError } from './errors.ts';
import { DEFAULT_RULES, DETECTORS, type MaskingRule } from './masking.ts';
import { ACTION_NAMES, matchesPattern, RESOURCE_TYPES, type Role } from './policy.ts';
import { hashPassword, newId, randomToken, sha256, verifyPassword } from './secrets.ts';

export const TOOLSETS = [
  'cluster',
  'topics',
  'configs',
  'records',
  'groups',
  'partitions',
  'transactions',
  'security',
  'quotas',
  'connect',
  'schemas',
  'nodes',
] as const;
export type Toolset = (typeof TOOLSETS)[number];
export const DEFAULT_TOOLSETS: Toolset[] = ['cluster', 'topics', 'configs', 'records', 'groups'];
/** What each toolset is for, in the few words a model needs to know that it exists. */
export const TOOLSET_USE: Record<Toolset, string> = {
  cluster: 'health, brokers and disks',
  topics: 'topics and their settings',
  configs: 'broker, group and logger settings',
  records: 'reading and writing records, queues',
  groups: 'consumer groups, lag and offsets',
  partitions: 'moving partitions, leader election',
  transactions: 'open and hanging transactions',
  security: 'ACLs, SCRAM users and delegation tokens',
  quotas: 'client quotas',
  connect: 'Kafka Connect',
  schemas: 'Schema Registry',
  nodes: 'feature levels, brokers and voters',
};

/** Reads ?toolsets=all or ?toolsets=topics,security from the address a client was given. */
export function requestedToolsets(url: URL): Toolset[] | undefined {
  const wanted = url.searchParams.get('toolsets');
  if (wanted === null) return undefined;
  if (wanted === 'all') return [...TOOLSETS];
  const names = wanted.split(',').map(name => name.trim());
  const unknown = names.filter(name => !(TOOLSETS as readonly string[]).includes(name));
  if (unknown.length) {
    throw new GatewayError(
      'invalid_arguments',
      `There is no toolset "${unknown[0]}". Use all, or some of ${TOOLSETS.join(', ')}.`,
    );
  }
  return names as Toolset[];
}

export interface Principal {
  id: string;
  kind: 'human' | 'agent';
  name: string;
  email: string | null;
  owner_id: string | null;
  toolsets: Toolset[];
  disabled: boolean;
  created_at: number;
}

export interface Access {
  principal: Principal;
  owner?: Principal | undefined;
  roles: Role[];
  /** For agents: the roles of the person who answers for it, which it never exceeds. */
  ownerRoles?: Role[] | undefined;
}

export interface TokenInfo {
  id: string;
  principal_id: string;
  name: string;
  hint: string;
  created_by: string;
  created_at: number;
  expires_at: number;
  last_used_at: number | null;
  revoked_at: number | null;
}

export interface Session {
  hash: string;
  principalId: string;
  csrf: string;
  authenticatedAt: number;
}

export interface BreakGlass {
  id: string;
  principal_id: string;
  reason: string;
  started_at: number;
  expires_at: number;
  ended_at: number | null;
  reviewed_by: string | null;
  reviewed_at: number | null;
  review_note: string | null;
}

const DAY = 86_400_000;
const SESSION_IDLE = 8 * 3_600_000;
const SESSION_MAX = 7 * DAY;
const BREAK_GLASS_DURATION = 30 * 60_000;

const nameSchema = z
  .string()
  .trim()
  .min(1)
  .max(80)
  .regex(/^[^\p{Cc}<>]+$/u, 'contains characters that are not allowed');

const pattern = z.string().min(1).max(249);

export const grantSchema = z.strictObject({
  effect: z.enum(['allow', 'deny']).default('allow'),
  actions: z
    .array(
      z
        .string()
        .refine(a => ACTION_NAMES.some(name => name === a || (a.includes('*') && matchesPattern(a, name))), {
          error: issue => `"${issue.input}" does not match any known action`,
        }),
    )
    .min(1),
  clusters: z.array(pattern).min(1).default(['*']),
  resources: z
    .array(
      pattern.refine(
        r => r === '*' || RESOURCE_TYPES.some(t => r.startsWith(`${t}:`) && r.length > t.length + 1),
        {
          error: 'use "type:name", for example "topic:orders.*", or "*"',
        },
      ),
    )
    .min(1)
    .default(['*']),
  requires: z.enum(['none', 'confirm', 'approval']).optional(),
  breakGlass: z.boolean().optional(),
  maxRecords: z.number().int().positive().max(1_000).optional(),
});

export const roleSchema = z.strictObject({
  name: z.string().regex(/^[a-z0-9][a-z0-9-]{0,60}$/, 'use lowercase letters, digits and dashes'),
  description: z.string().max(300).default(''),
  grants: z.array(grantSchema).max(200),
});

export const maskingRuleSchema = z
  .strictObject({
    name: nameSchema,
    clusters: z.array(pattern).min(1).default(['*']),
    topics: z.array(pattern).min(1),
    field: z.string().min(1).max(300).optional(),
    detector: z.enum(DETECTORS).optional(),
    mode: z.enum(['redact', 'hash', 'partial']).default('redact'),
    enabled: z.boolean().default(true),
  })
  .refine(r => (r.field === undefined) !== (r.detector === undefined), 'set either a field or a detector');

type PrincipalRow = Omit<Principal, 'toolsets' | 'disabled'> & {
  toolsets: string | null;
  disabled_at: number | null;
};

function toPrincipal(row: PrincipalRow): Principal {
  return {
    id: row.id,
    kind: row.kind,
    name: row.name,
    email: row.email,
    owner_id: row.owner_id,
    toolsets: row.toolsets ? (JSON.parse(row.toolsets) as Toolset[]) : DEFAULT_TOOLSETS,
    disabled: row.disabled_at !== null,
    created_at: row.created_at,
  };
}

const PRINCIPAL_COLUMNS = 'id, kind, name, email, owner_id, toolsets, disabled_at, created_at';

/** People, agents, roles, credentials and data protection rules. Read afresh on every request. */
export class Directory {
  readonly #db: Database;
  readonly #listeners = new Set<() => void>();

  constructor(db: Database) {
    this.#db = db;
  }

  /** Tells listeners that somebody's permissions may have changed. */
  onChange(listener: () => void): void {
    this.#listeners.add(listener);
  }

  #changed(): void {
    for (const listener of this.#listeners) listener();
  }

  // People and agents

  principals(): (Principal & { roles: string[] })[] {
    const roles = this.#db.all<{ principal_id: string; role_name: string }>(
      'SELECT principal_id, role_name FROM principal_roles ORDER BY role_name',
    );
    return this.#db
      .all<PrincipalRow>(`SELECT ${PRINCIPAL_COLUMNS} FROM principals ORDER BY kind DESC, name`)
      .map(row => ({
        ...toPrincipal(row),
        roles: roles.filter(r => r.principal_id === row.id).map(r => r.role_name),
      }));
  }

  principal(id: string): Principal | undefined {
    const row = this.#db.get<PrincipalRow>(`SELECT ${PRINCIPAL_COLUMNS} FROM principals WHERE id = ?`, id);
    return row && toPrincipal(row);
  }

  /** The current access of a principal, or undefined when it or its owner is disabled. */
  access(id: string): Access | undefined {
    const principal = this.principal(id);
    if (!principal || principal.disabled) return undefined;
    const owner = principal.owner_id ? this.principal(principal.owner_id) : undefined;
    if (principal.kind === 'agent' && (!owner || owner.disabled)) return undefined;
    const rolesOf = (principalId: string): Role[] =>
      this.#db
        .all<{ name: string; description: string; grants: string }>(
          `SELECT name, description, grants FROM roles
         WHERE name IN (SELECT role_name FROM principal_roles WHERE principal_id = ?) ORDER BY name`,
          principalId,
        )
        .map(r => ({ ...r, grants: JSON.parse(r.grants) as Role['grants'] }));
    return {
      principal,
      owner,
      roles: rolesOf(id),
      ...(principal.kind === 'agent' ? { ownerRoles: rolesOf(owner!.id) } : {}),
    };
  }

  createPrincipal(input: {
    kind: 'human' | 'agent';
    name: string;
    email?: string | undefined;
    ownerId?: string | undefined;
    externalId?: string | undefined;
    roles?: string[] | undefined;
    toolsets?: Toolset[] | undefined;
  }): Principal {
    const name = nameSchema.parse(input.name);
    if (this.#db.get('SELECT 1 FROM principals WHERE name = ?', name)) {
      throw new GatewayError('conflict', `Somebody named "${name}" already exists.`);
    }
    if (input.kind === 'agent') {
      const owner = input.ownerId ? this.principal(input.ownerId) : undefined;
      if (owner?.kind !== 'human') {
        throw new GatewayError('invalid_arguments', 'An agent needs a person who answers for it.');
      }
    }
    const id = newId(input.kind === 'human' ? 'usr' : 'agt');
    this.#db.transaction(() => {
      this.#db.run(
        `INSERT INTO principals (id, kind, name, email, owner_id, external_id, toolsets, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        id,
        input.kind,
        name,
        input.email ?? null,
        input.kind === 'agent' ? input.ownerId! : null,
        input.externalId ?? null,
        input.toolsets ? JSON.stringify(z.array(z.enum(TOOLSETS)).parse(input.toolsets)) : null,
        Date.now(),
      );
      this.setRoles(id, input.roles ?? []);
    });
    return this.principal(id)!;
  }

  updatePrincipal(
    id: string,
    change: { roles?: string[]; toolsets?: Toolset[]; disabled?: boolean },
  ): Principal {
    if (!this.principal(id))
      throw new GatewayError('not_found_or_denied', 'That person or agent does not exist.');
    this.#db.transaction(() => {
      if (change.roles) this.setRoles(id, change.roles);
      if (change.toolsets) {
        this.#db.run(
          'UPDATE principals SET toolsets = ? WHERE id = ?',
          JSON.stringify(z.array(z.enum(TOOLSETS)).parse(change.toolsets)),
          id,
        );
      }
      if (change.disabled !== undefined) {
        this.#db.run(
          'UPDATE principals SET disabled_at = ? WHERE id = ?',
          change.disabled ? Date.now() : null,
          id,
        );
        if (change.disabled) this.#db.run('DELETE FROM sessions WHERE principal_id = ?', id);
      }
    });
    this.#changed();
    return this.principal(id)!;
  }

  setRoles(id: string, roles: string[]): void {
    this.#db.transaction(() => {
      this.#db.run('DELETE FROM principal_roles WHERE principal_id = ?', id);
      for (const role of new Set(roles)) {
        if (!this.role(role)) throw new GatewayError('invalid_arguments', `Role "${role}" does not exist.`);
        this.#db.run('INSERT INTO principal_roles (principal_id, role_name) VALUES (?, ?)', id, role);
      }
    });
    this.#changed();
  }

  /** Finds or creates the person behind an identity from the configured identity provider. */
  externalPrincipal(externalId: string, name: string, email: string | undefined): Principal {
    const row = this.#db.get<PrincipalRow>(
      `SELECT ${PRINCIPAL_COLUMNS} FROM principals WHERE external_id = ?`,
      externalId,
    );
    if (row) return toPrincipal(row);
    const clean =
      name
        .replace(/[\p{Cc}<>]/gu, '')
        .trim()
        .slice(0, 60) || 'Unnamed';
    const taken = this.#db.get('SELECT 1 FROM principals WHERE name = ?', clean);
    return this.createPrincipal({
      kind: 'human',
      name: taken ? `${clean} (${sha256(externalId).slice(0, 8)})` : clean,
      email,
      externalId,
    });
  }

  // Roles

  roles(): (Role & { updated_at: number; members: string[] })[] {
    const members = this.#db.all<{ role_name: string; name: string }>(
      'SELECT role_name, name FROM principal_roles JOIN principals ON id = principal_id ORDER BY name',
    );
    return this.#db
      .all<{ name: string; description: string; grants: string; updated_at: number }>(
        'SELECT * FROM roles ORDER BY name',
      )
      .map(r => ({
        ...r,
        grants: JSON.parse(r.grants) as Role['grants'],
        members: members.filter(m => m.role_name === r.name).map(m => m.name),
      }));
  }

  role(name: string): Role | undefined {
    const row = this.#db.get<{ name: string; description: string; grants: string }>(
      'SELECT name, description, grants FROM roles WHERE name = ?',
      name,
    );
    return row && { ...row, grants: JSON.parse(row.grants) as Role['grants'] };
  }

  saveRole(input: unknown): Role {
    const role = roleSchema.parse(input);
    this.#db.run(
      `INSERT INTO roles (name, description, grants, updated_at) VALUES (?, ?, ?, ?)
       ON CONFLICT (name) DO UPDATE SET description = excluded.description, grants = excluded.grants, updated_at = excluded.updated_at`,
      role.name,
      role.description,
      JSON.stringify(role.grants),
      Date.now(),
    );
    this.#changed();
    return this.role(role.name)!;
  }

  deleteRole(name: string): void {
    if (this.#db.get('SELECT 1 FROM principal_roles WHERE role_name = ?', name)) {
      throw new GatewayError('conflict', `Role "${name}" is still assigned. Remove it from everyone first.`);
    }
    if (!this.#db.run('DELETE FROM roles WHERE name = ?', name)) {
      throw new GatewayError('not_found_or_denied', `Role "${name}" does not exist.`);
    }
    this.#changed();
  }

  // Tokens for MCP clients

  issueToken(input: { principalId: string; name: string; days: number; createdBy: string }): {
    token: string;
    info: TokenInfo;
  } {
    const token = randomToken('kmcp_');
    const id = newId('tok');
    const now = Date.now();
    this.#db.run(
      `INSERT INTO tokens (id, principal_id, name, hash, hint, created_by, created_at, expires_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      id,
      input.principalId,
      nameSchema.parse(input.name),
      sha256(token),
      token.slice(-4),
      input.createdBy,
      now,
      now + z.number().int().min(1).max(365).parse(input.days) * DAY,
    );
    return { token, info: this.tokens().find(t => t.id === id)! };
  }

  tokens(): TokenInfo[] {
    return this.#db.all<TokenInfo>(
      `SELECT id, principal_id, name, hint, created_by, created_at, expires_at, last_used_at, revoked_at
       FROM tokens ORDER BY created_at DESC`,
    );
  }

  resolveToken(token: string): { id: string; principalId: string; expiresAt: number } | undefined {
    const now = Date.now();
    const row = this.#db.get<{
      id: string;
      principal_id: string;
      expires_at: number;
      last_used_at: number | null;
    }>(
      `SELECT id, principal_id, expires_at, last_used_at FROM tokens
       WHERE hash = ? AND revoked_at IS NULL AND expires_at > ?`,
      sha256(token),
      now,
    );
    if (!row) return undefined;
    if ((row.last_used_at ?? 0) < now - 60_000) {
      this.#db.run('UPDATE tokens SET last_used_at = ? WHERE id = ?', now, row.id);
    }
    return { id: row.id, principalId: row.principal_id, expiresAt: row.expires_at };
  }

  revokeToken(id: string): void {
    if (
      !this.#db.run('UPDATE tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL', Date.now(), id)
    ) {
      throw new GatewayError('not_found_or_denied', 'That token does not exist or is already revoked.');
    }
  }

  // Console sign-in

  createInvite(principalId: string): { code: string; expiresAt: number } {
    if (this.principal(principalId)?.kind !== 'human') {
      throw new GatewayError('invalid_arguments', 'Only people can sign in to the console.');
    }
    const code = randomToken();
    const expiresAt = Date.now() + DAY;
    this.#db.transaction(() => {
      this.#db.run('DELETE FROM invites WHERE principal_id = ?', principalId);
      this.#db.run(
        'INSERT INTO invites (hash, principal_id, expires_at) VALUES (?, ?, ?)',
        sha256(code),
        principalId,
        expiresAt,
      );
    });
    return { code, expiresAt };
  }

  /** The first administrator, as long as nobody has ever chosen a password. */
  unclaimed(): Principal | undefined {
    if (this.#db.get('SELECT 1 FROM principals WHERE password_hash IS NOT NULL')) return undefined;
    return this.principals().find(p => p.kind === 'human' && p.name === 'admin');
  }

  invitee(code: string): Principal | undefined {
    const row = this.#db.get<{ principal_id: string }>(
      'SELECT principal_id FROM invites WHERE hash = ? AND used_at IS NULL AND expires_at > ?',
      sha256(code),
      Date.now(),
    );
    return row && this.principal(row.principal_id);
  }

  async acceptInvite(code: string, password: string): Promise<Principal> {
    const invalid = () =>
      new GatewayError('denied', 'This link has expired or was already used. Ask for a new one.');
    if (!this.invitee(code)) throw invalid();
    const hash = await hashPassword(
      z.string().min(12, 'Use at least 12 characters.').max(200).parse(password),
    );
    return this.#db.transaction(() => {
      const person = this.invitee(code);
      if (!person) throw invalid();
      this.#db.run('UPDATE invites SET used_at = ? WHERE hash = ?', Date.now(), sha256(code));
      this.#db.run('UPDATE principals SET password_hash = ? WHERE id = ?', hash, person.id);
      this.#db.run('DELETE FROM sessions WHERE principal_id = ?', person.id);
      return person;
    });
  }

  async checkPassword(name: string, password: string): Promise<Principal | undefined> {
    const row = this.#db.get<{ id: string; password_hash: string | null }>(
      "SELECT id, password_hash FROM principals WHERE kind = 'human' AND (name = ? OR email = ?)",
      name,
      name,
    );
    const valid = await verifyPassword(password, row?.password_hash ?? null);
    return valid && row ? this.access(row.id)?.principal : undefined;
  }

  createSession(principalId: string): { secret: string; csrf: string } {
    const secret = randomToken();
    const csrf = randomToken();
    const now = Date.now();
    this.#db.run(
      'DELETE FROM sessions WHERE last_seen_at < ? OR created_at < ?',
      now - SESSION_IDLE,
      now - SESSION_MAX,
    );
    this.#db.run(
      `INSERT INTO sessions (hash, principal_id, csrf, created_at, last_seen_at, authenticated_at)
       VALUES (?, ?, ?, ?, ?, ?)`,
      sha256(secret),
      principalId,
      csrf,
      now,
      now,
      now,
    );
    return { secret, csrf };
  }

  session(secret: string): Session | undefined {
    const now = Date.now();
    const hash = sha256(secret);
    const row = this.#db.get<{
      principal_id: string;
      csrf: string;
      last_seen_at: number;
      authenticated_at: number;
    }>(
      `SELECT principal_id, csrf, last_seen_at, authenticated_at FROM sessions
       WHERE hash = ? AND last_seen_at > ? AND created_at > ?`,
      hash,
      now - SESSION_IDLE,
      now - SESSION_MAX,
    );
    if (!row) return undefined;
    if (row.last_seen_at < now - 60_000) {
      this.#db.run('UPDATE sessions SET last_seen_at = ? WHERE hash = ?', now, hash);
    }
    return { hash, principalId: row.principal_id, csrf: row.csrf, authenticatedAt: row.authenticated_at };
  }

  reauthenticated(session: Session): void {
    this.#db.run('UPDATE sessions SET authenticated_at = ? WHERE hash = ?', Date.now(), session.hash);
  }

  endSession(hash: string): void {
    this.#db.run('DELETE FROM sessions WHERE hash = ?', hash);
  }

  // Data protection rules

  maskingRules(): MaskingRule[] {
    return this.#db
      .all<{
        id: string;
        name: string;
        clusters: string;
        topics: string;
        field: string | null;
        detector: string | null;
        mode: MaskingRule['mode'];
        enabled: number;
      }>('SELECT * FROM masking_rules ORDER BY name')
      .map(r => ({
        id: r.id,
        name: r.name,
        clusters: JSON.parse(r.clusters) as string[],
        topics: JSON.parse(r.topics) as string[],
        ...(r.field ? { field: r.field } : {}),
        ...(r.detector ? { detector: r.detector as MaskingRule['detector'] } : {}),
        mode: r.mode,
        enabled: r.enabled === 1,
      }));
  }

  saveMaskingRule(input: unknown, id = newId('msk')): MaskingRule {
    const rule = maskingRuleSchema.parse(input);
    this.#db.run(
      `INSERT INTO masking_rules (id, name, clusters, topics, field, detector, mode, enabled)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (id) DO UPDATE SET name = excluded.name, clusters = excluded.clusters, topics = excluded.topics,
         field = excluded.field, detector = excluded.detector, mode = excluded.mode, enabled = excluded.enabled`,
      id,
      rule.name,
      JSON.stringify(rule.clusters),
      JSON.stringify(rule.topics),
      rule.field ?? null,
      rule.detector ?? null,
      rule.mode,
      rule.enabled ? 1 : 0,
    );
    return this.maskingRules().find(r => r.id === id)!;
  }

  deleteMaskingRule(id: string): void {
    if (!this.#db.run('DELETE FROM masking_rules WHERE id = ?', id)) {
      throw new GatewayError('not_found_or_denied', 'That rule does not exist.');
    }
  }

  // Emergency access

  startBreakGlass(principalId: string, reason: string): BreakGlass {
    if (this.activeBreakGlass(principalId))
      throw new GatewayError('conflict', 'Emergency access is already active.');
    const id = newId('brk');
    const now = Date.now();
    this.#db.run(
      'INSERT INTO break_glass (id, principal_id, reason, started_at, expires_at) VALUES (?, ?, ?, ?, ?)',
      id,
      principalId,
      z.string().trim().min(10, 'Describe the incident in at least 10 characters.').max(1_000).parse(reason),
      now,
      now + BREAK_GLASS_DURATION,
    );
    return this.breakGlasses().find(b => b.id === id)!;
  }

  activeBreakGlass(principalId: string): BreakGlass | undefined {
    return this.#db.get<BreakGlass>(
      'SELECT * FROM break_glass WHERE principal_id = ? AND ended_at IS NULL AND expires_at > ?',
      principalId,
      Date.now(),
    );
  }

  endBreakGlass(principalId: string): void {
    this.#db.run(
      'UPDATE break_glass SET ended_at = ? WHERE principal_id = ? AND ended_at IS NULL',
      Date.now(),
      principalId,
    );
  }

  breakGlasses(): BreakGlass[] {
    return this.#db.all<BreakGlass>('SELECT * FROM break_glass ORDER BY started_at DESC LIMIT 200');
  }

  reviewBreakGlass(id: string, reviewer: string, note: string): void {
    const row = this.breakGlasses().find(b => b.id === id);
    if (!row) throw new GatewayError('not_found_or_denied', 'That emergency access does not exist.');
    if (row.principal_id === reviewer)
      throw new GatewayError('denied', 'Somebody else has to review your own access.');
    this.#db.run(
      'UPDATE break_glass SET reviewed_by = ?, reviewed_at = ?, review_note = ? WHERE id = ? AND reviewed_at IS NULL',
      reviewer,
      Date.now(),
      note,
      id,
    );
  }

  /** First start: sample roles, default data protection and one administrator. */
  seed(): void {
    if (this.#db.get('SELECT 1 FROM principals')) return;
    this.#db.transaction(() => {
      for (const role of SAMPLE_ROLES) this.saveRole(role);
      for (const rule of DEFAULT_RULES) this.saveMaskingRule(rule);
      this.createPrincipal({ kind: 'human', name: 'admin', roles: ['platform-admin'] });
    });
  }
}

/** Starting points. Every one of them can be edited or deleted. */
export const SAMPLE_ROLES = [
  {
    name: 'viewer',
    description: 'Sees topics, groups, settings and health. Reads no records.',
    grants: [
      {
        actions: [
          'cluster.read',
          'cluster.configs.read',
          'topics.read',
          'groups.read',
          'connectors.read',
          'schemas.read',
        ],
      },
    ],
  },
  {
    name: 'operator',
    description: 'Runs the platform day to day. Risky changes need a second person.',
    grants: [
      {
        actions: [
          'cluster.read',
          'cluster.configs.read',
          'topics.read',
          'groups.read',
          'transactions.read',
          'quotas.read',
          'connectors.read',
          'schemas.read',
        ],
      },
      { actions: ['topics.create', 'topics.partitions.add', 'topics.leaders.elect', 'connectors.control'] },
      {
        actions: [
          'topics.configs.alter',
          'topics.partitions.reassign',
          'groups.offsets.alter',
          'groups.members.remove',
          'transactions.abort',
        ],
        requires: 'approval',
        breakGlass: true,
      },
    ],
  },
  {
    name: 'platform-admin',
    description: 'Manages the gateway and may request any Kafka change.',
    grants: [{ actions: ['*'] }, { actions: ['gateway.*'], resources: ['gateway:*'] }],
  },
  {
    name: 'auditor',
    description: 'Reads and exports the audit log. Sees and changes nothing else.',
    grants: [{ actions: ['gateway.audit.read'], resources: ['gateway:*'] }],
  },
];
