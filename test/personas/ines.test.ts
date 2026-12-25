import { cpSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { AuditLog } from '../../src/core/audit.ts';
import { Keyring } from '../../src/core/secrets.ts';
import { Database } from '../../src/store/db.ts';
import { type Stage, stage } from '../support/cast.ts';
import type { ConsoleSession } from '../support/mcp.ts';

/** Ines checks afterwards what happened, and trusts nobody, the gateway included. */
let s: Stage;
let ines: ConsoleSession;
beforeAll(async () => {
  s = await stage();
  const deniz = await s.via('deniz');
  await deniz('kafka_check_health');
  await deniz('kafka_read_records', { topic: 'customers.profile', limit: 20, contains: 'ada.0@example.com' });
  await deniz('kafka_alter_group_offsets', {
    group: 'billing-service',
    topic: 'orders.created',
    to: 'latest',
    reason: 'Handled by hand.',
  });
  const mert = await s.via('mert');
  await mert.refused('kafka_read_records', { topic: 'payments.settled' });
  ines = await s.console('ines');
});
afterAll(() => s.close());

describe('Ines, a security auditor', () => {
  it('finds everything that Deniz did, with the reason and the rule', async () => {
    const { body } = await ines.request('GET', `/audit?principal=${s.cast.id.deniz}`);
    expect(body.complete).toBe(true);
    expect(body.entries.map((e: any) => [e.operation, e.decision])).toEqual([
      ['kafka_alter_group_offsets', 'waiting'],
      ['kafka_read_records', 'allowed'],
      ['kafka_check_health', 'allowed'],
    ]);
    expect(body.entries[0].body).toMatchObject({
      stated_reason: 'Handled by hand.',
      grant: { role: 'on-call' },
    });
  });

  it('exports as many entries as the log has, without secrets or personal data', async () => {
    const { body: page } = await ines.request('GET', '/audit?limit=1');
    const { body: text } = await ines.request('GET', '/audit/export');
    const lines = String(text).trim().split('\n');
    expect(lines.length).toBeGreaterThanOrEqual(page.total);
    expect(lines.length).toBeLessThanOrEqual(page.total + 1);
    expect(text).not.toMatch(/example\.com/);
    expect(text).not.toMatch(/\+90 ?555/);
    expect(text).not.toMatch(/Bearer|password of/);
  });

  it('proves that nothing was altered, and finds the first entry that was', async () => {
    const { body } = await ines.request('GET', '/audit/verify');
    expect(body).toMatchObject({ intact: true });

    // Somebody with access to the disk changes a copy of the log.
    const folder = mkdtempSync(join(tmpdir(), 'kafka-mcp-ines-'));
    const path = join(folder, 'gateway.db');
    const keys = Keyring.load(undefined, folder);
    const own = new Database(path);
    const log = new AuditLog(own, keys);
    for (const { kind, operation, decision, request_id, body: entry } of s.audit
      .query({ limit: 100 })
      .reverse()) {
      log.append({ kind, operation, decision, requestId: request_id, body: entry } as any);
    }
    own.close();
    cpSync(path, join(folder, 'copy.db'));
    const raw = new DatabaseSync(join(folder, 'copy.db'));
    raw.exec(
      `DROP TRIGGER audit_no_update; UPDATE audit SET decision = 'allowed' WHERE decision = 'refused'`,
    );
    const altered = raw.prepare('SELECT count(*) AS n FROM audit').get() as { n: number };
    raw.close();
    expect(altered.n).toBeGreaterThan(3);
    const copy = new Database(join(folder, 'copy.db'));
    const verdict = new AuditLog(copy, keys).verify();
    expect(verdict.intact).toBe(false);
    const refused = s.audit
      .query({ limit: 100 })
      .reverse()
      .findIndex(e => e.decision === 'refused');
    expect(verdict).toMatchObject({ first_broken: refused + 1 });
    copy.close();
    rmSync(folder, { recursive: true, force: true });
  });

  it('sees no records and changes nothing', async () => {
    const client = await s.via('ines');
    expect((await client.refused('kafka_read_records', { topic: 'orders.created' })).code).toMatch(/denied/);
    for (const [method, path, body] of [
      ['PUT', '/roles/auditor', { description: '', grants: [] }],
      ['POST', '/principals', { kind: 'human', name: 'Friend', roles: ['platform-admin'] }],
      ['POST', '/masking', { name: 'x', field: 'x', mode: 'hash' }],
      ['POST', '/emergency', { reason: 'I would like to look around.' }],
    ] as const) {
      expect([path, (await ines.request(method, path, body)).status]).toEqual([path, 403]);
    }
    const { body } = await ines.request('GET', '/changes?status=pending');
    const decision = await ines.request('POST', `/changes/${body.changes[0].id}/decision`, { approve: true });
    expect(decision.status).toBe(403);
  });
});
