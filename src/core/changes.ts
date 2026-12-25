import type { Database } from '../store/db.ts';
import { canonicalJson } from './canonical.ts';
import { GatewayError } from './errors.ts';
import { newId } from './secrets.ts';

export interface PlanChange {
  what: string;
  before: string | null;
  after: string | null;
}

/** What a mutation would do, worked out against the cluster before anything is changed. */
export interface Plan {
  /** One sentence naming the object, for example "Delete topic orders.created". */
  title: string;
  changes: PlanChange[];
  /** What cannot be recovered afterwards. */
  losses?: string[];
  warnings?: string[];
  irreversible?: boolean;
  /** A resource name the approver has to type. Set for irreversible changes. */
  type_to_confirm?: string;
  /** The call that would undo this change, and whether that needs a second person itself. */
  rollback?: { tool: string; arguments: Record<string, unknown>; needs_approval?: boolean };
  /** Whether Kafka itself checked the request or only the gateway did. */
  validated_by: 'broker' | 'gateway';
}

export type ChangeStatus =
  'pending' | 'approved' | 'rejected' | 'expired' | 'void' | 'executing' | 'succeeded' | 'failed' | 'unknown';

export interface Change {
  id: string;
  status: ChangeStatus;
  requirement: 'confirm' | 'approval';
  principal_id: string;
  credential_id: string;
  cluster: string;
  operation: string;
  input: Record<string, unknown>;
  input_digest: string;
  plan: Plan;
  fingerprint: string;
  reason: string | null;
  created_at: number;
  expires_at: number;
  decided_by: string | null;
  decided_at: number | null;
  decision_note: string | null;
  result: unknown;
  finished_at: number | null;
}

type Row = Omit<Change, 'input' | 'plan' | 'result'> & { input: string; plan: string; result: string | null };

/**
 * Change requests: pending → approved → executing → succeeded, failed or unknown, with
 * rejected, expired and void as the ways out. Every transition is a compare-and-set, so
 * two callers can never consume the same approval.
 */
export class Changes {
  readonly #db: Database;
  readonly #ttl: number;

  constructor(db: Database, ttlMinutes: number) {
    this.#db = db;
    this.#ttl = ttlMinutes * 60_000;
  }

  open(principalId: string, operation: string, digest: string): Change | undefined {
    this.#expire();
    const row = this.#db.get<Row>(
      `SELECT * FROM changes WHERE principal_id = ? AND operation = ? AND input_digest = ?
       AND status IN ('pending', 'approved', 'executing')`,
      principalId,
      operation,
      digest,
    );
    return row && parse(row);
  }

  get(id: string): Change | undefined {
    this.#expire();
    const row = this.#db.get<Row>('SELECT * FROM changes WHERE id = ?', id);
    return row && parse(row);
  }

  list(filter: { status?: ChangeStatus; principalId?: string; limit?: number } = {}): Change[] {
    this.#expire();
    return this.#db
      .all<Row>(
        `SELECT * FROM changes WHERE (?1 IS NULL OR status = ?1) AND (?2 IS NULL OR principal_id = ?2)
         ORDER BY created_at DESC LIMIT ?3`,
        filter.status ?? null,
        filter.principalId ?? null,
        filter.limit ?? 200,
      )
      .map(parse);
  }

  request(input: {
    requirement: 'confirm' | 'approval';
    principalId: string;
    credentialId: string;
    cluster: string;
    operation: string;
    input: Record<string, unknown>;
    digest: string;
    plan: Plan;
    fingerprint: string;
    reason?: string | undefined;
  }): Change {
    const id = newId('chg');
    const now = Date.now();
    this.#db.run(
      `INSERT INTO changes (id, status, requirement, principal_id, credential_id, cluster, operation, input,
         input_digest, plan, fingerprint, reason, created_at, expires_at)
       VALUES (?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      id,
      input.requirement,
      input.principalId,
      input.credentialId,
      input.cluster,
      input.operation,
      canonicalJson(input.input),
      input.digest,
      canonicalJson(input.plan),
      input.fingerprint,
      input.reason ?? null,
      now,
      now + this.#ttl,
    );
    return this.get(id)!;
  }

  decide(id: string, approved: boolean, by: string, note: string | undefined): Change {
    this.#expire();
    const moved = this.#db.run(
      `UPDATE changes SET status = ?, decided_by = ?, decided_at = ?, decision_note = ?
       WHERE id = ? AND status = 'pending'`,
      approved ? 'approved' : 'rejected',
      by,
      Date.now(),
      note ?? null,
      id,
    );
    if (!moved) throw new GatewayError('conflict', 'This request is no longer waiting for a decision.');
    return this.get(id)!;
  }

  /** Consumes an approval. Returns false when another call was faster. */
  claim(id: string): boolean {
    return (
      this.#db.run("UPDATE changes SET status = 'executing' WHERE id = ? AND status = 'approved'", id) === 1
    );
  }

  finish(id: string, status: 'succeeded' | 'failed' | 'unknown', result: unknown): void {
    this.#db.run(
      "UPDATE changes SET status = ?, result = ?, finished_at = ? WHERE id = ? AND status = 'executing'",
      status,
      canonicalJson(result ?? null),
      Date.now(),
      id,
    );
  }

  void(id: string, note: string): void {
    this.#db.run(
      `UPDATE changes SET status = 'void', decision_note = ?, finished_at = ?
       WHERE id = ? AND status IN ('pending', 'approved')`,
      note,
      Date.now(),
      id,
    );
  }

  /** After a crash nobody knows whether these reached Kafka. */
  recover(): Change[] {
    const stuck = this.list({ status: 'executing' });
    for (const change of stuck)
      this.finish(change.id, 'unknown', { error: 'The gateway stopped during this change.' });
    return stuck;
  }

  #expire(): void {
    this.#db.run(
      "UPDATE changes SET status = 'expired' WHERE status IN ('pending', 'approved') AND expires_at <= ?",
      Date.now(),
    );
  }
}

function parse(row: Row): Change {
  return {
    ...row,
    input: JSON.parse(row.input) as Change['input'],
    plan: JSON.parse(row.plan) as Plan,
    result: row.result ? JSON.parse(row.result) : null,
  };
}
