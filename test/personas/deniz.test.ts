import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type Stage, stage, type Tool } from '../support/cast.ts';
import { startConsumer } from '../support/clients.ts';
import { eventually, unique } from '../support/harness.ts';

/** Deniz is on call. Deniz sees everything, and moves offsets when somebody else agrees. */
let s: Stage;
let deniz: Tool;
const topic = 'orders.shipped';
beforeAll(async () => {
  s = await stage();
  deniz = await s.via('deniz');
});
afterAll(() => s.close());

describe('Deniz, on call', () => {
  it('cannot reset a group that is still consuming', async () => {
    const group = unique('test-deniz');
    const consumer = await startConsumer(group, topic, { groupProtocol: 'consumer' });
    try {
      await eventually(async () => {
        const { groups } = await deniz('kafka_describe_groups', { groups: [group] }).catch(() => ({}));
        return groups?.[0]?.members.length === 1;
      });
      const error = await deniz.refused('kafka_alter_group_offsets', { group, topic, to: 'latest' });
      expect(error.code).toBe('precondition_failed');
      expect(error.message).toContain('1 active member');
    } finally {
      await consumer.stop();
    }
  });

  it('plans, asks, waits for Aylin, and gets exactly one run', async () => {
    const group = unique('test-deniz');
    const change = { group, topic, to: 'latest', reason: 'The backlog was handled by hand.' };
    const { plan } = await deniz('kafka_alter_group_offsets', { ...change, dry_run: true });
    expect(plan.changes[0]).toMatchObject({ what: 'partition 0', before: null });
    const asked = await deniz('kafka_alter_group_offsets', change);
    expect(asked.status).toBe('approval_required');
    const { id } = asked.change_request;

    const own = await (await s.console('deniz')).request('POST', `/changes/${id}/decision`, {
      approve: true,
    });
    expect(own.status).toBeGreaterThanOrEqual(400);
    const aylin = await s.console('aylin');
    const { body } = await aylin.request('GET', `/changes/${id}`);
    expect(body.change).toMatchObject({ requester: { name: 'Deniz' }, reason: change.reason });
    expect((await aylin.request('POST', `/changes/${id}/decision`, { approve: true })).status).toBe(200);

    expect((await deniz('kafka_alter_group_offsets', change)).status).toBe('verified');
    const second = await deniz('kafka_alter_group_offsets', change);
    expect(second.status).toBe('approval_required');
    expect(second.change_request.id).not.toBe(id);
  });

  it('gets emergency access only with a reason, and only for what the role marks', async () => {
    const session = await s.console('deniz');
    expect((await session.request('POST', '/emergency', { reason: 'now' })).status).toBe(400);
    expect(
      (await session.request('POST', '/emergency', { reason: 'Billing stands still.' })).status,
    ).toBeLessThan(300);
    const group = unique('test-deniz');
    const reply = await deniz('kafka_alter_group_offsets', { group, topic, to: 'earliest' });
    expect(reply.status).toBe('verified');
    expect((await deniz.refused('kafka_delete_topic', { topic })).code).toBe('denied');
    const [entry] = s.audit.query({ principal: s.cast.id.deniz, operation: 'kafka_alter_group_offsets' });
    expect(entry!.body.break_glass).toBeTruthy();
    await session.request('DELETE', '/emergency');
    const { body } = await (await s.console('aylin')).request('GET', '/overview');
    expect(body.reviews).toMatchObject([{ person: 'Deniz', reason: 'Billing stands still.' }]);
  });
});
