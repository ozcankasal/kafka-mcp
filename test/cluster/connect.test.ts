import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { allow, eventually, type TestGateway, testGateway, unique } from '../support/harness.ts';

let gateway: TestGateway;
let admin: Caller;
const connector = unique('orders-to-file');
const config = {
  'connector.class': 'org.apache.kafka.connect.file.FileStreamSinkConnector',
  'tasks.max': '1',
  topics: 'orders.shipped',
  file: `/tmp/${connector}.txt`,
  'value.converter': 'org.apache.kafka.connect.storage.StringConverter',
};

beforeAll(() => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*'])]);
});
afterAll(async () => {
  await gateway.approved(admin, 'kafka_delete_connector', { connector }).catch(() => {});
  await gateway.close();
});

/** Connect refuses while its workers still take over a change, and says so. A client tries again, as here. */
const control = (input: object) =>
  eventually(async () => {
    const reply = await gateway.pipeline.execute(admin, 'kafka_control_connector', { connector, ...input });
    if (reply.ok) return reply.data as { status: string; summary: string };
    if (reply.error.code === 'conflict' && reply.error.retryable) return undefined;
    throw new Error(JSON.stringify(reply.error));
  });

describe('Kafka Connect', () => {
  it('describes the workers, plugins and plugin settings', async () => {
    const cluster = await gateway.ok(admin, 'kafka_describe_connect', { loggers: true });
    expect(cluster).toMatchObject({ version: '4.4.0', health: { status: 'healthy' } });
    expect(cluster.loggers.root).toBeDefined();
    const { plugins } = await gateway.ok(admin, 'kafka_list_connector_plugins');
    expect(plugins.find((p: { class: string }) => p.class === config['connector.class']).may_be_used).toBe(
      true,
    );
    const { settings } = await gateway.ok(admin, 'kafka_list_connector_plugins', {
      plugin: config['connector.class'],
    });
    expect(settings.some((s: { name: string }) => s.name === 'file')).toBe(true);
  });

  it('refuses plugins outside the allow list, identity overrides and invalid settings', async () => {
    const apply = (extra: object) =>
      gateway.refused(admin, 'kafka_apply_connector', { connector, config: { ...config, ...extra } });
    expect(
      (await apply({ 'connector.class': 'org.apache.kafka.connect.mirror.MirrorSourceConnector' })).code,
    ).toBe('denied');
    expect((await apply({ 'consumer.override.group.id': 'billing-service' })).message).toContain(
      'identity of its worker',
    );
    expect((await apply({ 'tasks.max': 'many' })).code).toBe('invalid_arguments');
  });

  it('creates a connector and hides values that could be secrets everywhere', async () => {
    const created = await gateway.approved(admin, 'kafka_apply_connector', {
      connector,
      config: { ...config, 'db.password': 'hunter2-in-clear' },
      reason: 'test',
    });
    expect(created.status).toBe('verified');
    expect(created.plan!.warnings![0]).toContain('db.password');
    const described = await eventually(async () => {
      const d = await gateway.ok(admin, 'kafka_describe_connector', { connector });
      return d.tasks[0]?.state === 'RUNNING' && d.topics.length > 0 && d;
    });
    expect(described.config).toMatchObject({ 'db.password': '(hidden)', topics: 'orders.shipped' });
    const everywhere = JSON.stringify([created, described, gateway.audit.query({}), gateway.changes.list()]);
    expect(everywhere).not.toContain('hunter2-in-clear');
    const { connectors } = await gateway.ok(admin, 'kafka_list_connectors', { contains: connector });
    expect(connectors[0]).toMatchObject({ type: 'sink', state: 'RUNNING', failed_tasks: [] });
  });

  it('merges settings and controls the connector', async () => {
    const merged = await gateway.approved(admin, 'kafka_apply_connector', {
      connector,
      merge: true,
      config: { 'db.password': null, 'errors.tolerance': 'all' },
    });
    expect(merged.plan!.changes.map(c => c.what)).toEqual(['db.password', 'errors.tolerance']);
    for (const [command, state] of [
      ['pause', 'PAUSED'],
      ['resume', 'RUNNING'],
      ['restart', 'RUNNING'],
    ]) {
      const reply = await control({ command });
      expect(reply, command).toMatchObject({ status: 'verified' });
      expect(reply.summary).toContain(state);
    }
    await eventually(async () => {
      const reply = await gateway.pipeline.execute(admin, 'kafka_control_connector', {
        connector,
        command: 'restart_task',
        task: 0,
      });
      return reply.ok;
    });
    expect((await control({ command: 'restart_failed' })).status).toBe('verified');
    expect((await control({ command: 'reset_topics' })).status).toBe('verified');
  });

  it('replaces all settings', async () => {
    const { 'value.converter': _, ...fewer } = config;
    const replaced = await gateway.approved(admin, 'kafka_apply_connector', { connector, config: fewer });
    expect(replaced.status).toBe('verified');
    expect(replaced.plan!.changes.map(c => c.what)).toEqual(['errors.tolerance', 'value.converter']);
    const now = await gateway.ok(admin, 'kafka_describe_connector', { connector });
    expect(now.config).not.toHaveProperty('value.converter');
  });

  it('changes offsets only while the connector is stopped', async () => {
    const offsets = [
      { partition: { kafka_topic: 'orders.shipped', kafka_partition: 0 }, offset: { kafka_offset: 5 } },
    ];
    const running = await gateway.refused(admin, 'kafka_alter_connector_offsets', { connector, offsets });
    expect(running.message).toContain('Stop it first');
    await control({ command: 'stop' });
    expect(
      (await gateway.approved(admin, 'kafka_alter_connector_offsets', { connector, offsets })).status,
    ).toBe('verified');
    const now = await gateway.ok(admin, 'kafka_describe_connector', { connector });
    expect(now.offsets).toContainEqual(offsets[0]);
    const reset = await gateway.approved(admin, 'kafka_alter_connector_offsets', {
      connector,
      reset_all: true,
    });
    expect(reset.status).toBe('verified');
  });

  it('changes a log level and deletes the connector', async () => {
    const logger = 'org.apache.kafka.connect.file';
    await gateway.ok(admin, 'kafka_alter_connect_logger', { logger, level: 'DEBUG' });
    await eventually(
      async () =>
        (await gateway.ok(admin, 'kafka_describe_connect', { loggers: true })).loggers[logger] === 'DEBUG',
    );
    const gone = await gateway.approved(admin, 'kafka_delete_connector', { connector });
    expect(gone).toMatchObject({ status: 'verified', plan: { type_to_confirm: connector } });
  });
});
