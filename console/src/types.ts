/** What the gateway sends to the console. */

export interface Session {
  csrf: string;
  version: string;
  url: string;
  person: { id: string; name: string; email: string | null; roles: string[] };
  permissions: string[];
  clusters: {
    id: string;
    name: string;
    environment: string;
    read_only: boolean;
    connect: boolean;
    schema_registry: boolean;
    /** Whether this person may do anything there. */
    usable: boolean;
  }[];
  emergency: Emergency | null;
  may_use_emergency: boolean;
  assistant: {
    provider: 'recorded' | 'anthropic' | 'openai';
    model: string;
    suggestions: string[];
    roles: { name: string; description: string }[];
  };
  oauth: { issuer: string } | null;
}

export interface Emergency {
  id: string;
  principal_id: string;
  person?: string;
  reason: string;
  started_at: number;
  expires_at: number;
  ended_at: number | null;
}

export interface AuditEntry {
  seq: number;
  at: number;
  kind: string;
  principal_id: string | null;
  cluster: string | null;
  operation: string;
  decision: 'allowed' | 'refused' | 'waiting' | 'none';
  outcome: string | null;
  request_id: string;
  change_id: string | null;
  mac: string;
  body: {
    principal?: { id: string; name: string; kind: string; owner?: string };
    via?: string;
    credential?: string;
    client?: string;
    action?: string;
    resources?: string[];
    grant?: { role: string; index: number };
    reason?: string;
    stated_reason?: string;
    input?: unknown;
    summary?: string;
    error?: string;
    duration_ms?: number;
    break_glass?: string;
  };
}

export interface Plan {
  title: string;
  changes: { what: string; before: string | null; after: string | null }[];
  losses?: string[];
  warnings?: string[];
  irreversible?: boolean;
  type_to_confirm?: string;
  rollback?: { tool: string; arguments: Record<string, unknown> };
  validated_by: 'broker' | 'gateway';
}

export interface Change {
  id: string;
  status: string;
  requirement: 'confirm' | 'approval';
  principal_id: string;
  cluster: string;
  operation: string;
  title: string;
  input: Record<string, unknown>;
  plan: Plan;
  reason: string | null;
  created_at: number;
  expires_at: number;
  decided_at: number | null;
  decided_by_name: string | null;
  decision_note: string | null;
  finished_at: number | null;
  result: unknown;
  requester?: { id: string; name: string; kind: string };
  owner?: { id: string; name: string };
  why_not: string | null;
}

export interface Principal {
  id: string;
  kind: 'human' | 'agent';
  name: string;
  email: string | null;
  owner_id: string | null;
  owner: string | null;
  toolsets: string[];
  disabled: boolean;
  created_at: number;
  roles?: string[];
}

export interface Token {
  id: string;
  principal_id: string;
  name: string;
  hint: string;
  created_at: number;
  expires_at: number;
  last_used_at: number | null;
  revoked_at: number | null;
}

export type Requirement = 'none' | 'confirm' | 'approval';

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

export interface Decision {
  allowed: boolean;
  requires: Requirement;
  matched?: { role: string; index: number };
  reason: string;
  maxRecords?: number;
}

export interface MaskingRule {
  id: string;
  name: string;
  clusters: string[];
  topics: string[];
  field?: string;
  detector?: string;
  mode: 'redact' | 'hash' | 'partial';
  enabled: boolean;
}

export interface Operation {
  name: string;
  title: string;
  description: string;
  toolset: string;
  kind: 'read' | 'write';
  action: string;
  destructive: boolean;
  example: Record<string, unknown>;
  schema: Schema;
  offered: boolean;
}

export interface Schema {
  type?: string | string[];
  description?: string;
  enum?: unknown[];
  const?: unknown;
  default?: unknown;
  properties?: Record<string, Schema>;
  required?: string[];
  items?: Schema;
  anyOf?: Schema[];
  minimum?: number;
  maximum?: number;
}

export type Reply =
  | {
      ok: true;
      kind: 'read' | 'write';
      requestId: string;
      data: any;
      untrusted: boolean;
      fingerprint?: string;
    }
  | { ok: false; requestId: string; error: ErrorBody };

export interface ErrorBody {
  code: string;
  message: string;
  request_id?: string;
  details?: Record<string, any>;
  next?: { hint?: string; tool?: string };
}
