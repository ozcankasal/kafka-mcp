import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { allow, type TestGateway, testGateway, unique } from '../support/harness.ts';

let gateway: TestGateway;
let admin: Caller;
const subject = `${unique('schemas')}-value`;
const record = (...fields: object[]) =>
  JSON.stringify({
    type: 'record',
    name: 'Return',
    fields: [{ name: 'order_id', type: 'string' }, ...fields],
  });
const first = record();
const compatible = record({ name: 'reason', type: 'string', default: '' });
const incompatible = record({ name: 'reason', type: 'string' });

beforeAll(() => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
});
afterAll(async () => {
  for (const permanent of [false, true]) {
    await gateway.approved(admin, 'kafka_delete_schema', { subject, permanent }).catch(() => {});
  }
  await gateway.close();
});

describe('Schema Registry', () => {
  it('registers a first schema and reads it back by subject and by id', async () => {
    const created = await gateway.approved(admin, 'kafka_register_schema', { subject, schema: first });
    expect(created).toMatchObject({ status: 'verified', result: { version: 1 } });
    const read = await gateway.ok(admin, 'kafka_get_schema', { subject });
    expect(read).toMatchObject({
      subject,
      version: 1,
      type: 'AVRO',
      versions: [1],
      compatibility: 'BACKWARD',
    });
    expect(JSON.parse(read.schema)).toEqual(JSON.parse(first));
    expect(await gateway.ok(admin, 'kafka_get_schema', { id: read.id })).toMatchObject({ id: read.id });
  });

  it('says whether a schema fits, and refuses to register one that does not', async () => {
    const check = (schema: string) => gateway.ok(admin, 'kafka_check_schema', { subject, schema });
    expect(await check(first)).toMatchObject({ compatible: true, already_registered: { version: 1 } });
    expect(await check(compatible)).toMatchObject({ compatible: true, already_registered: null });
    const no = await check(incompatible);
    expect(no.compatible).toBe(false);
    expect(no.messages.join(' ')).toContain('reason');
    const error = await gateway.refused(admin, 'kafka_register_schema', { subject, schema: incompatible });
    expect(error.code).toBe('precondition_failed');
    expect(error.message).toContain('not compatible');
  });

  it('explains a schema that cannot be parsed', async () => {
    const broken = { subject, schema: '{"type":"nope"}' };
    expect(await gateway.ok(admin, 'kafka_check_schema', broken)).toMatchObject({
      compatible: false,
      messages: ['Not a valid schema: Type not supported: nope'],
    });
    const fresh = await gateway.refused(admin, 'kafka_register_schema', {
      ...broken,
      subject: `${subject}.new`,
    });
    expect(fresh.message).toContain('Type not supported');
  });

  it('registers Protobuf schemas that refer to each other', async () => {
    const shared = `${subject}.shared`;
    const user = `${subject}.user`;
    await gateway.approved(admin, 'kafka_register_schema', {
      subject: shared,
      type: 'PROTOBUF',
      schema: 'syntax = "proto3"; package shop; message Money { int64 minor = 1; }',
    });
    await gateway.approved(admin, 'kafka_register_schema', {
      subject: user,
      type: 'PROTOBUF',
      schema: 'syntax = "proto3"; package shop; import "money.proto"; message Refund { Money amount = 1; }',
      references: [{ name: 'money.proto', subject: shared, version: 1 }],
    });
    const refund = await gateway.ok(admin, 'kafka_get_schema', { subject: user });
    expect(refund).toMatchObject({ type: 'PROTOBUF', references: [{ subject: shared, version: 1 }] });
    expect((await gateway.ok(admin, 'kafka_get_schema', { subject: shared })).referenced_by).toEqual([
      refund.id,
    ]);
    for (const one of [user, shared]) {
      await gateway.approved(admin, 'kafka_delete_schema', { subject: one });
      await gateway.approved(admin, 'kafka_delete_schema', { subject: one, permanent: true });
    }
  });

  it('changes the rules of one subject', async () => {
    const changed = await gateway.approved(admin, 'kafka_set_schema_compatibility', {
      subject,
      level: 'FULL_TRANSITIVE',
    });
    expect(changed).toMatchObject({
      status: 'verified',
      plan: {
        changes: [{ before: 'BACKWARD (from the registry)', after: 'FULL_TRANSITIVE' }],
        rollback: { arguments: { subject, level: 'INHERIT' } },
      },
    });
    const rule = async () => {
      const { compatibility, compatibility_from } = await gateway.ok(admin, 'kafka_get_schema', { subject });
      return [compatibility, compatibility_from];
    };
    expect(await rule()).toEqual(['FULL_TRANSITIVE', 'subject']);
    const { tool, arguments: undo } = changed.plan!.rollback!;
    expect((await gateway.approved(admin, tool, undo)).status).toBe('verified');
    expect(await rule()).toEqual(['BACKWARD', 'registry']);
    await gateway.approved(admin, 'kafka_set_schema_compatibility', { subject, mode: 'READONLY' });
    const blocked = await gateway.pipeline.execute(admin, 'kafka_register_schema', {
      subject,
      schema: compatible,
    });
    expect(blocked.ok).toBe(false);
    const open = { subject, mode: 'INHERIT' };
    const again = await gateway.approved(admin, 'kafka_set_schema_compatibility', open);
    expect(again).toMatchObject({
      status: 'verified',
      plan: { changes: [{ what: 'mode', before: 'READONLY', after: 'READWRITE (from the registry)' }] },
    });
  });

  it('changes the rules of the whole registry', async () => {
    const set = (level: string) =>
      gateway.approved(admin, 'kafka_set_schema_compatibility', { level, mode: 'READWRITE' });
    const changed = await set('FULL');
    expect(changed).toMatchObject({ status: 'verified', plan: { changes: [{ before: 'BACKWARD' }, {}] } });
    expect((await gateway.ok(admin, 'kafka_list_subjects', { prefix: subject })).compatibility).toBe('FULL');
    expect((await set('BACKWARD')).status).toBe('verified');
    const nothing = await gateway.refused(admin, 'kafka_set_schema_compatibility', { level: 'INHERIT' });
    expect(nothing.message).toContain('Only a subject can inherit');
  });

  it('shows a caller only the subjects of their role', async () => {
    const reader = gateway.caller('Reader', [allow(['schemas.read'], [`subject:${subject}`])]);
    const { subjects } = await gateway.ok(reader, 'kafka_list_subjects');
    expect(subjects).toEqual([subject]);
    const stranger = gateway.caller('Stranger', [allow(['schemas.read'], ['subject:other-*'])]);
    const { id } = await gateway.ok(admin, 'kafka_get_schema', { subject });
    const [hidden, unknown] = await Promise.all([
      gateway.refused(stranger, 'kafka_get_schema', { id }),
      gateway.refused(stranger, 'kafka_get_schema', { id: 999_999 }),
    ]);
    expect(hidden.message.replace(String(id), '')).toBe(unknown.message.replace('999999', ''));
  });

  it('deletes one version, then the subject, then the subject for good', async () => {
    await gateway.approved(admin, 'kafka_register_schema', { subject, schema: compatible });
    await gateway.approved(admin, 'kafka_delete_schema', { subject, version: 2 });
    expect((await gateway.ok(admin, 'kafka_get_schema', { subject })).versions).toEqual([1]);
    const gone = await gateway.approved(admin, 'kafka_delete_schema', { subject });
    expect(gone.status).toBe('verified');
    const list = (include_deleted: boolean) =>
      gateway.ok(admin, 'kafka_list_subjects', { prefix: subject, include_deleted });
    expect((await list(false)).subjects).toEqual([]);
    expect((await list(true)).subjects).toEqual([subject]);
    const forever = await gateway.approved(admin, 'kafka_delete_schema', { subject, permanent: true });
    expect(forever.plan).toMatchObject({ irreversible: true, type_to_confirm: subject });
    expect((await list(true)).subjects).toEqual([]);
  });
});
