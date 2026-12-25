import type { Database } from '../store/db.ts';
import { canonicalJson } from './canonical.ts';
import type { Keyring } from './secrets.ts';

export type AuditKind = 'call' | 'intent' | 'outcome' | 'admin' | 'auth';

export interface AuditBody {
  principal?: { id: string; name: string; kind: string; owner?: string | undefined } | undefined;
  via?: string | undefined;
  credential?: string | undefined;
  client?: string | undefined;
  action?: string | undefined;
  resources?: string[] | undefined;
  grant?: { role: string; index: number } | undefined;
  reason?: string | undefined;
  /** What the caller says it wants to do. Never verified. */
  stated_reason?: string | undefined;
  input?: unknown;
  summary?: string | undefined;
  error?: string | undefined;
  duration_ms?: number | undefined;
  break_glass?: string | undefined;
  client_asserted?: boolean | undefined;
}

export interface AuditEntry {
  kind: AuditKind;
  cluster?: string | undefined;
  operation: string;
  decision: 'allowed' | 'refused' | 'waiting' | 'none';
  outcome?: string | undefined;
  requestId: string;
  changeId?: string | undefined;
  body: AuditBody;
}

export interface AuditRecord {
  seq: number;
  at: number;
  kind: AuditKind;
  principal_id: string | null;
  cluster: string | null;
  operation: string;
  decision: AuditEntry['decision'];
  outcome: string | null;
  request_id: string;
  change_id: string | null;
  body: AuditBody;
  mac: string;
}

type Row = Omit<AuditRecord, 'body'> & { body: string };

export interface AuditFilter {
  principal?: string | undefined;
  /** Only entries of these principals, for people who may not read the whole log. */
  among?: string[] | undefined;
  cluster?: string | undefined;
  operation?: string | undefined;
  decision?: string | undefined;
  change?: string | undefined;
  request?: string | undefined;
  resource?: string | undefined;
  since?: number | undefined;
  until?: number | undefined;
  /** Hides outcome rows, leaving exactly one row per decision. */
  decisionsOnly?: boolean | undefined;
  before?: number | undefined;
  limit?: number | undefined;
}

const GENESIS = '0'.repeat(64);

/**
 * Append-only record of every decision. Each entry carries a keyed hash over its content
 * and the previous entry's hash: editing, removing or reordering an entry breaks the chain
 * for anyone who does not hold the installation secret. The newest hash is also written to
 * the process log, which lets an outside collector notice a truncated or replaced file.
 */
export class AuditLog {
  readonly #db: Database;
  readonly #keys: Keyring;
  readonly #listeners = new Set<(record: AuditRecord) => void>();
  readonly #anchor: (seq: number, mac: string) => void;

  constructor(db: Database, keys: Keyring, anchor: (seq: number, mac: string) => void = () => {}) {
    this.#db = db;
    this.#keys = keys;
    this.#anchor = anchor;
  }

  append(entry: AuditEntry): AuditRecord {
    const record = this.#db.transaction(() => {
      const last = this.#db.get<{ seq: number; mac: string }>(
        'SELECT seq, mac FROM audit ORDER BY seq DESC LIMIT 1',
      );
      const row: Omit<Row, 'mac'> = {
        seq: (last?.seq ?? 0) + 1,
        at: Date.now(),
        kind: entry.kind,
        principal_id: entry.body.principal?.id ?? null,
        cluster: entry.cluster ?? null,
        operation: entry.operation,
        decision: entry.decision,
        outcome: entry.outcome ?? null,
        request_id: entry.requestId,
        change_id: entry.changeId ?? null,
        body: canonicalJson(entry.body),
      };
      const mac = this.#mac(last?.mac ?? GENESIS, row);
      this.#db.run(
        `INSERT INTO audit (seq, at, kind, principal_id, cluster, operation, decision, outcome, request_id, change_id, body, mac)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        row.seq,
        row.at,
        row.kind,
        row.principal_id,
        row.cluster,
        row.operation,
        row.decision,
        row.outcome,
        row.request_id,
        row.change_id,
        row.body,
        mac,
      );
      return parseRow({ ...row, mac });
    });
    this.#anchor(record.seq, record.mac);
    for (const listener of this.#listeners) listener(record);
    return record;
  }

  onAppend(listener: (record: AuditRecord) => void): () => void {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }

  get(seq: number): AuditRecord | undefined {
    const row = this.#db.get<Row>('SELECT * FROM audit WHERE seq = ?', seq);
    return row && parseRow(row);
  }

  query(filter: AuditFilter): AuditRecord[] {
    const { where, params } = buildFilter(filter);
    const limit = Math.min(filter.limit ?? 100, 10_000);
    return this.#db
      .all<Row>(`SELECT * FROM audit WHERE ${where} ORDER BY seq DESC LIMIT ?`, ...params, limit)
      .map(parseRow);
  }

  count(filter: AuditFilter): number {
    const { where, params } = buildFilter({ ...filter, before: undefined });
    return this.#db.get<{ n: number }>(`SELECT count(*) AS n FROM audit WHERE ${where}`, ...params)?.n ?? 0;
  }

  /** Decisions per principal and hour, for the overview. */
  activity(since: number): { principal_id: string; hour: number; decision: string; count: number }[] {
    return this.#db.all(
      `SELECT principal_id, (at / 3600000) * 3600000 AS hour, decision, count(*) AS count FROM audit
       WHERE at >= ? AND kind IN ('call', 'intent') AND decision <> 'none' AND principal_id IS NOT NULL
       GROUP BY principal_id, hour, decision ORDER BY hour`,
      since,
    );
  }

  /** Oldest first and in batches, so an export never holds the whole log in memory. */
  *export(filter: AuditFilter): Generator<AuditRecord> {
    const { where, params } = buildFilter({ ...filter, before: undefined });
    let after = 0;
    while (true) {
      const rows = this.#db.all<Row>(
        `SELECT * FROM audit WHERE ${where} AND seq > ? ORDER BY seq LIMIT 500`,
        ...params,
        after,
      );
      for (const row of rows) yield parseRow(row);
      if (rows.length < 500) return;
      after = rows.at(-1)!.seq;
    }
  }

  /** Recomputes the whole chain and names the first entry that does not fit. */
  verify(): { intact: boolean; entries: number; first_broken?: number; head?: string } {
    let previous = GENESIS;
    let expected = 1;
    let after = 0;
    while (true) {
      const rows = this.#db.all<Row>('SELECT * FROM audit WHERE seq > ? ORDER BY seq LIMIT 1000', after);
      for (const row of rows) {
        if (row.seq !== expected || row.mac !== this.#mac(previous, row)) {
          return { intact: false, entries: this.count({}), first_broken: expected };
        }
        previous = row.mac;
        expected++;
      }
      if (rows.length < 1_000) return { intact: true, entries: expected - 1, head: previous };
      after = rows.at(-1)!.seq;
    }
  }

  /** Intents that never got an outcome because the process stopped in between. */
  unresolvedIntents(): AuditRecord[] {
    return this.#db
      .all<Row>(
        `SELECT * FROM audit i WHERE i.kind = 'intent'
         AND NOT EXISTS (SELECT 1 FROM audit o WHERE o.kind = 'outcome' AND o.request_id = i.request_id)`,
      )
      .map(parseRow);
  }

  #mac(previous: string, row: Omit<Row, 'mac'>): string {
    const {
      seq,
      at,
      kind,
      principal_id,
      cluster,
      operation,
      decision,
      outcome,
      request_id,
      change_id,
      body,
    } = row;
    return this.#keys.hmac(
      'audit',
      JSON.stringify([
        previous,
        seq,
        at,
        kind,
        principal_id,
        cluster,
        operation,
        decision,
        outcome,
        request_id,
        change_id,
        body,
      ]),
    );
  }
}

function parseRow(row: Row): AuditRecord {
  return { ...row, body: JSON.parse(row.body) as AuditBody };
}

function buildFilter(filter: AuditFilter): { where: string; params: (string | number)[] } {
  const clauses = ['1 = 1'];
  const params: (string | number)[] = [];
  const add = (sql: string, value: string | number | undefined) => {
    if (value === undefined || value === '') return;
    clauses.push(sql);
    params.push(value);
  };
  add('principal_id = ?', filter.principal);
  if (filter.among) {
    clauses.push(`principal_id IN (${filter.among.map(() => '?').join(', ') || 'NULL'})`);
    params.push(...filter.among);
  }
  add('cluster = ?', filter.cluster);
  add('operation = ?', filter.operation);
  add('decision = ?', filter.decision);
  add('change_id = ?', filter.change);
  add('request_id = ?', filter.request);
  add('at >= ?', filter.since);
  add('at < ?', filter.until);
  add('seq < ?', filter.before);
  add(
    "EXISTS (SELECT 1 FROM json_each(audit.body, '$.resources') r WHERE instr(r.value, ?) > 0)",
    filter.resource,
  );
  if (filter.decisionsOnly) clauses.push("kind <> 'outcome'");
  return { where: clauses.join(' AND '), params };
}
