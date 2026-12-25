import { mkdtempSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AuditLog } from '../../src/core/audit.ts';
import { Changes } from '../../src/core/changes.ts';
import { Directory } from '../../src/core/directory.ts';
import { Limiter } from '../../src/core/limiter.ts';
import { Keyring } from '../../src/core/secrets.ts';
import { Database } from '../../src/store/db.ts';

const keys = new Keyring(Buffer.alloc(32, 1));
let folder: string;
let path: string;
let db: Database;
beforeEach(() => {
  folder = mkdtempSync(join(tmpdir(), 'kafka-mcp-unit-'));
  path = join(folder, 'gateway.db');
  db = new Database(path);
});
afterEach(() => {
  vi.useRealTimers();
  db.close();
  rmSync(folder, { recursive: true, force: true });
});

const entry = (operation: string) => ({
  kind: 'call' as const,
  operation,
  decision: 'allowed' as const,
  requestId: `req-${operation}`,
  body: { reason: operation },
});

it('keeps its files readable for the owner only', () => {
  new AuditLog(db, Keyring.load(undefined, folder)).append(entry('one'));
  const files = readdirSync(folder);
  expect(files).toContain('gateway.db-wal');
  for (const file of files) expect([file, statSync(join(folder, file)).mode & 0o077]).toEqual([file, 0]);
});

describe('the audit log', () => {
  /** Changes the file the way somebody with access to the disk could. */
  const tamper = (sql: string) => {
    db.close();
    const raw = new DatabaseSync(path);
    raw.exec(`DROP TRIGGER audit_no_update; DROP TRIGGER audit_no_delete; ${sql}`);
    raw.close();
    db = new Database(path);
    return new AuditLog(db, keys).verify();
  };
  beforeEach(() => {
    const log = new AuditLog(db, keys);
    for (let i = 1; i <= 5; i++) log.append(entry(`op${i}`));
  });

  it('verifies while nobody touched it', () => {
    expect(new AuditLog(db, keys).verify()).toMatchObject({ intact: true, entries: 5 });
  });
  it.each([
    ['changed', "UPDATE audit SET body = replace(body, 'op3', 'opX') WHERE seq = 3", 3],
    ['removed', 'DELETE FROM audit WHERE seq = 3', 3],
    [
      'swapped',
      'UPDATE audit SET seq = 99 WHERE seq = 3; UPDATE audit SET seq = 3 WHERE seq = 4; UPDATE audit SET seq = 4 WHERE seq = 99',
      3,
    ],
  ])('names the first entry after one was %s', (_name, sql, first) => {
    expect(tamper(sql)).toMatchObject({ intact: false, first_broken: first });
  });
  it('cannot be verified with another key', () => {
    expect(new AuditLog(db, new Keyring(Buffer.alloc(32, 2))).verify().intact).toBe(false);
  });
  it('announces every head, so that a cut-off tail shows elsewhere', () => {
    const heads: number[] = [];
    new AuditLog(db, keys, seq => heads.push(seq)).append(entry('next'));
    expect(heads).toEqual([6]);
  });
  it('refuses updates and deletes in normal operation', () => {
    expect(() => db.run('UPDATE audit SET operation = ?', 'x')).toThrow(/cannot be changed/);
    expect(() => db.run('DELETE FROM audit')).toThrow(/cannot be deleted/);
  });
  it('finds changes whose result was never written', () => {
    const log = new AuditLog(db, keys);
    log.append({ ...entry('done'), kind: 'intent' });
    log.append({ ...entry('done'), kind: 'outcome', decision: 'none' });
    log.append({ ...entry('cut-off'), kind: 'intent' });
    expect(log.unresolvedIntents().map(e => e.operation)).toEqual(['cut-off']);
  });
});

describe('change requests', () => {
  let changes: Changes;
  let who: string;
  const request = () =>
    changes.request({
      requirement: 'approval',
      principalId: who,
      credentialId: 't',
      cluster: 'dev',
      operation: 'op',
      input: {},
      digest: 'd',
      plan: { title: 'x', changes: [], validated_by: 'gateway' },
      fingerprint: 'f',
    });
  beforeEach(() => {
    changes = new Changes(db, 60);
    who = new Directory(db).createPrincipal({ kind: 'human', name: 'Deniz' }).id;
  });

  it('exist once per caller and exact call', () => {
    request();
    expect(() => request()).toThrow(/UNIQUE/);
  });
  it('are consumed by exactly one of two simultaneous calls', () => {
    const { id } = request();
    expect(changes.claim(id)).toBe(false);
    changes.decide(id, true, who, undefined);
    expect([changes.claim(id), changes.claim(id)]).toEqual([true, false]);
  });
  it('can be decided once', () => {
    const { id } = request();
    changes.decide(id, false, who, 'no');
    expect(() => changes.decide(id, true, who, undefined)).toThrow(/no longer waiting/);
    expect(changes.claim(id)).toBe(false);
  });
  it('expire, also after they were approved', () => {
    vi.useFakeTimers();
    const { id } = request();
    changes.decide(id, true, who, undefined);
    vi.advanceTimersByTime(61 * 60_000);
    expect(changes.get(id)!.status).toBe('expired');
    expect(changes.claim(id)).toBe(false);
  });
  it('end as unknown when the process stopped in the middle', () => {
    const { id } = request();
    changes.decide(id, true, who, undefined);
    changes.claim(id);
    changes.recover();
    expect(changes.get(id)!.status).toBe('unknown');
  });
});

describe('the directory', () => {
  let directory: Directory;
  beforeEach(() => {
    directory = new Directory(db);
    directory.seed();
  });
  const person = (name: string) => directory.createPrincipal({ kind: 'human', name });

  it('ties every agent to a person, and stops it when that person leaves', () => {
    expect(() => directory.createPrincipal({ kind: 'agent', name: 'orphan' })).toThrow(/answers for it/);
    const owner = person('Deniz');
    const bot = directory.createPrincipal({ kind: 'agent', name: 'bot', ownerId: owner.id });
    expect(directory.access(bot.id)).toBeDefined();
    directory.updatePrincipal(owner.id, { disabled: true });
    expect(directory.access(bot.id)).toBeUndefined();
  });
  it('offers the way in for the first administrator until somebody has used it', async () => {
    const first = directory.unclaimed()!;
    expect(first).toMatchObject({ kind: 'human', name: 'admin' });
    const lost = directory.createInvite(first.id);
    const { code } = directory.createInvite(directory.unclaimed()!.id);
    await expect(directory.acceptInvite(lost.code, 'correct horse battery')).rejects.toThrow();
    await directory.acceptInvite(code, 'correct horse battery');
    expect(directory.unclaimed()).toBeUndefined();
  });

  it('stores tokens and passwords only as hashes', async () => {
    const who = person('Deniz');
    const { token } = directory.issueToken({ principalId: who.id, name: 'x', days: 1, createdBy: who.id });
    const { code } = directory.createInvite(who.id);
    await directory.acceptInvite(code, 'correct horse battery');
    const dump = JSON.stringify([
      db.all('SELECT * FROM tokens'),
      db.all('SELECT * FROM principals'),
      db.all('SELECT * FROM invites'),
    ]);
    for (const secret of [token, code, 'correct horse battery']) expect(dump).not.toContain(secret);
    expect((await directory.checkPassword('Deniz', 'correct horse battery'))?.id).toBe(who.id);
    expect(await directory.checkPassword('Deniz', 'correct horse')).toBeUndefined();
  });
  it('stops accepting tokens when they expire or are revoked', () => {
    vi.useFakeTimers();
    const who = person('Deniz');
    const issue = () => directory.issueToken({ principalId: who.id, name: 'x', days: 1, createdBy: who.id });
    const [first, second] = [issue(), issue()];
    directory.revokeToken(first.info.id);
    expect(directory.resolveToken(first.token)).toBeUndefined();
    expect(directory.resolveToken(second.token)).toBeDefined();
    vi.advanceTimersByTime(86_400_001);
    expect(directory.resolveToken(second.token)).toBeUndefined();
  });
  it('ends sessions after 8 idle hours, after 7 days, and when a person is disabled', () => {
    vi.useFakeTimers();
    const who = person('Deniz');
    const idle = directory.createSession(who.id);
    vi.advanceTimersByTime(8 * 3_600_000 + 1);
    expect(directory.session(idle.secret)).toBeUndefined();
    const busy = directory.createSession(who.id);
    for (let hour = 0; hour < 7 * 24 - 1; hour++) {
      vi.advanceTimersByTime(3_600_000);
      expect(directory.session(busy.secret)).toBeDefined();
    }
    vi.advanceTimersByTime(3_600_001);
    expect(directory.session(busy.secret)).toBeUndefined();
    const last = directory.createSession(who.id);
    directory.updatePrincipal(who.id, { disabled: true });
    expect(directory.session(last.secret)).toBeUndefined();
  });
  it('ends emergency access after 30 minutes, and leaves the review to somebody else', () => {
    vi.useFakeTimers();
    const who = person('Deniz');
    const { id } = directory.startBreakGlass(who.id, 'orders are stuck in billing');
    expect(() => directory.reviewBreakGlass(id, who.id, 'fine')).toThrow(/Somebody else/);
    vi.advanceTimersByTime(30 * 60_000 + 1);
    expect(directory.activeBreakGlass(who.id)).toBeUndefined();
  });
  it('refuses roles with unknown permissions or resources', () => {
    const save = (grant: object) => () => directory.saveRole({ name: 'x', grants: [grant] });
    expect(save({ actions: ['topics.destroy'] })).toThrow(/does not match any known action/);
    expect(save({ actions: ['topics.read'], resources: ['orders.*'] })).toThrow(/type:name/);
    expect(save({ actions: ['topics.read'], surprise: true })).toThrow(/surprise/);
  });
});

describe('the limiter', () => {
  it('refills over time and gives slots back', () => {
    const limiter = new Limiter(60, 2);
    const [first] = [limiter.enter('a', 0), limiter.enter('a', 0)];
    expect(() => limiter.enter('a', 0)).toThrow(/at the same time/);
    first!();
    limiter.enter('a', 0);
    limiter.enter('b', 0);
    const quick = new Limiter(1, 10);
    quick.enter('a', 0);
    expect(() => quick.enter('a', 30_000)).toThrow(/Slow down/);
    expect(() => quick.enter('a', 60_000)).not.toThrow();
  });
});

describe('sealed values', () => {
  it('open only in the context they were sealed for', () => {
    const sealed = keys.seal('secret', 'sec_1:usr_1');
    expect(keys.unseal(sealed, 'sec_1:usr_1')).toBe('secret');
    expect(() => keys.unseal(sealed, 'sec_1:usr_2')).toThrow();
  });
});
