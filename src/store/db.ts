import { chmodSync, closeSync, mkdirSync, openSync } from 'node:fs';
import { dirname } from 'node:path';
import { DatabaseSync, type SQLInputValue, type StatementSync } from 'node:sqlite';

const MIGRATIONS = [
  `
  CREATE TABLE principals (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('human', 'agent')),
    name TEXT NOT NULL UNIQUE,
    email TEXT,
    owner_id TEXT REFERENCES principals(id),
    external_id TEXT UNIQUE,
    password_hash TEXT,
    toolsets TEXT,
    disabled_at INTEGER,
    created_at INTEGER NOT NULL,
    -- A named person answers for every agent.
    CHECK ((kind = 'agent') = (owner_id IS NOT NULL))
  ) STRICT;

  CREATE TABLE roles (
    name TEXT PRIMARY KEY,
    description TEXT NOT NULL,
    grants TEXT NOT NULL,
    updated_at INTEGER NOT NULL
  ) STRICT;

  CREATE TABLE principal_roles (
    principal_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
    role_name TEXT NOT NULL REFERENCES roles(name),
    PRIMARY KEY (principal_id, role_name)
  ) STRICT;

  CREATE TABLE tokens (
    id TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    hash TEXT NOT NULL UNIQUE,
    hint TEXT NOT NULL,
    created_by TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    last_used_at INTEGER,
    revoked_at INTEGER
  ) STRICT;

  CREATE TABLE invites (
    hash TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
    expires_at INTEGER NOT NULL,
    used_at INTEGER
  ) STRICT;

  CREATE TABLE sessions (
    hash TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL REFERENCES principals(id) ON DELETE CASCADE,
    csrf TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    authenticated_at INTEGER NOT NULL
  ) STRICT;

  CREATE TABLE changes (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN
      ('pending', 'approved', 'rejected', 'expired', 'void', 'executing', 'succeeded', 'failed', 'unknown')),
    requirement TEXT NOT NULL CHECK (requirement IN ('confirm', 'approval')),
    principal_id TEXT NOT NULL REFERENCES principals(id),
    credential_id TEXT NOT NULL,
    cluster TEXT NOT NULL,
    operation TEXT NOT NULL,
    input TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    plan TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    reason TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    decided_by TEXT REFERENCES principals(id),
    decided_at INTEGER,
    decision_note TEXT,
    result TEXT,
    finished_at INTEGER
  ) STRICT;
  -- One open request per caller and exact call, however often the call is repeated.
  CREATE UNIQUE INDEX changes_open ON changes (principal_id, operation, input_digest)
    WHERE status IN ('pending', 'approved', 'executing');
  CREATE INDEX changes_by_status ON changes (status, created_at);

  CREATE TABLE break_glass (
    id TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL REFERENCES principals(id),
    reason TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    ended_at INTEGER,
    reviewed_by TEXT REFERENCES principals(id),
    reviewed_at INTEGER,
    review_note TEXT
  ) STRICT;

  CREATE TABLE masking_rules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    clusters TEXT NOT NULL,
    topics TEXT NOT NULL,
    field TEXT,
    detector TEXT,
    mode TEXT NOT NULL CHECK (mode IN ('redact', 'hash', 'partial')),
    enabled INTEGER NOT NULL DEFAULT 1,
    CHECK ((field IS NULL) <> (detector IS NULL))
  ) STRICT;

  CREATE TABLE audit (
    seq INTEGER PRIMARY KEY,
    at INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('call', 'intent', 'outcome', 'admin', 'auth')),
    principal_id TEXT,
    cluster TEXT,
    operation TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('allowed', 'refused', 'waiting', 'none')),
    outcome TEXT,
    request_id TEXT NOT NULL,
    change_id TEXT,
    body TEXT NOT NULL,
    mac TEXT NOT NULL
  ) STRICT;
  CREATE INDEX audit_by_principal ON audit (principal_id, seq);
  CREATE INDEX audit_by_request ON audit (request_id);
  CREATE INDEX audit_by_change ON audit (change_id) WHERE change_id IS NOT NULL;
  CREATE TRIGGER audit_no_update BEFORE UPDATE ON audit BEGIN SELECT RAISE(ABORT, 'audit records cannot be changed'); END;
  CREATE TRIGGER audit_no_delete BEFORE DELETE ON audit BEGIN SELECT RAISE(ABORT, 'audit records cannot be deleted'); END;

  CREATE TABLE sealed_secrets (
    id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL REFERENCES principals(id),
    label TEXT NOT NULL,
    ciphertext TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  ) STRICT;

  CREATE TABLE used_nonces (nonce TEXT PRIMARY KEY, expires_at INTEGER NOT NULL) STRICT;
  `,
];

/** The gateway's own state. Exactly one process may hold it open. */
export class Database {
  readonly #db: DatabaseSync;
  readonly #statements = new Map<string, StatementSync>();

  constructor(path: string) {
    if (path !== ':memory:') {
      mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
      // It holds password hashes and the audit log. SQLite gives its other files the same mode.
      closeSync(openSync(path, 'a', 0o600));
      chmodSync(path, 0o600);
    }
    this.#db = new DatabaseSync(path, { timeout: 2_000 });
    this.#db.exec(`
      PRAGMA locking_mode = EXCLUSIVE;
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = FULL;
      PRAGMA foreign_keys = ON;
      PRAGMA trusted_schema = OFF;
    `);
    this.#migrate();
  }

  #migrate(): void {
    const { user_version: current } = this.#db.prepare('PRAGMA user_version').get() as {
      user_version: number;
    };
    for (const [index, sql] of MIGRATIONS.entries()) {
      if (index < current) continue;
      this.transaction(() => this.#db.exec(`${sql}; PRAGMA user_version = ${index + 1};`));
    }
  }

  #prepare(sql: string): StatementSync {
    let statement = this.#statements.get(sql);
    if (!statement) {
      statement = this.#db.prepare(sql);
      this.#statements.set(sql, statement);
    }
    return statement;
  }

  all<T>(sql: string, ...params: SQLInputValue[]): T[] {
    return this.#prepare(sql).all(...params) as T[];
  }

  get<T>(sql: string, ...params: SQLInputValue[]): T | undefined {
    return this.#prepare(sql).get(...params) as T | undefined;
  }

  /** Runs a write and returns the number of changed rows. */
  run(sql: string, ...params: SQLInputValue[]): number {
    return Number(this.#prepare(sql).run(...params).changes);
  }

  transaction<T>(work: () => T): T {
    if (this.#db.isTransaction) return work();
    this.#db.exec('BEGIN IMMEDIATE');
    try {
      const result = work();
      this.#db.exec('COMMIT');
      return result;
    } catch (error) {
      this.#db.exec('ROLLBACK');
      throw error;
    }
  }

  close(): void {
    this.#db.close();
  }
}
