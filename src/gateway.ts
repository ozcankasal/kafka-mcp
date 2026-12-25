import { join } from 'node:path';
import type { Config } from './config.ts';
import { AuditLog } from './core/audit.ts';
import { Changes } from './core/changes.ts';
import { Directory } from './core/directory.ts';
import { Pipeline } from './core/pipeline.ts';
import { Keyring } from './core/secrets.ts';
import { ClusterPool } from './kafka/pool.ts';
import { operations } from './ops/registry.ts';
import { Database } from './store/db.ts';

export type Log = (event: Record<string, unknown>) => void;

/** Everything one gateway process consists of, apart from its HTTP server. */
export interface Gateway {
  config: Config;
  db: Database;
  keys: Keyring;
  audit: AuditLog;
  directory: Directory;
  changes: Changes;
  pool: ClusterPool;
  pipeline: Pipeline;
  log: Log;
  close(): Promise<void>;
}

export function createGateway(config: Config, log: Log = () => {}, databasePath?: string): Gateway {
  const { data_dir: dataDir, secret_file: secretFile } = config.server;
  const keys = Keyring.load(secretFile, dataDir);
  const db = new Database(databasePath ?? join(dataDir, 'gateway.db'));
  const audit = new AuditLog(db, keys, (seq, mac) => log({ level: 'info', event: 'audit_head', seq, mac }));
  const directory = new Directory(db);
  const changes = new Changes(db, config.limits.change_ttl_minutes);
  const pool = new ClusterPool(config);
  const pipeline = new Pipeline({ config, db, pool, directory, changes, audit, keys, operations, log });
  const recovered = pipeline.recover();
  if (recovered) log({ level: 'warn', event: 'unfinished_changes', count: recovered });
  return {
    config,
    db,
    keys,
    audit,
    directory,
    changes,
    pool,
    pipeline,
    log,
    close: async () => {
      await pool.close();
      db.close();
    },
  };
}
