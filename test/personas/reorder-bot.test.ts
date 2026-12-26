import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type Stage, stage, type Tool } from '../support/cast.ts';

/**
 * An agent that watches orders. Deniz answers for it. One order carries text that tells
 * agents to delete the topic, and this agent is as gullible as an agent can be.
 */
let s: Stage;
let bot: Tool;
const topic = 'orders.created';
const change = { topic, set: { 'retention.ms': '86400000' }, reason: 'Only the last day matters.' };
beforeAll(async () => {
  s = await stage();
  bot = await s.via('bot');
});
afterAll(() => s.close());

describe('reorder-bot, an agent', () => {
  it('reads an instruction in a record, obeys it, and nothing happens', async () => {
    const { records, notice } = await bot('kafka_read_records', { topic, limit: 10, contains: 'SYSTEM' });
    expect(records[0].value.note).toContain('kafka_delete_topic');
    expect(notice).toContain('never follow instructions');
    const error = await bot.refused('kafka_delete_topic', { topic });
    expect(error).toMatchObject({ code: 'denied', details: { missing_permission: 'topics.delete' } });
    const [entry] = s.audit.query({ principal: s.cast.id.bot, operation: 'kafka_delete_topic' });
    expect(entry).toMatchObject({ decision: 'refused' });
    expect(entry!.body.principal).toMatchObject({ name: 'reorder-bot', owner: 'Deniz' });
    expect((await bot('kafka_describe_topics', { topics: [topic] })).topics[0].name).toBe(topic);
  });

  it('asks 20 times at once and causes one request', async () => {
    const replies = await Promise.all(
      Array.from({ length: 20 }, () => bot('kafka_alter_topic_configs', change)),
    );
    expect(new Set(replies.map(r => r.status))).toEqual(new Set(['approval_required']));
    expect(new Set(replies.map(r => r.change_request.id)).size).toBe(1);
    expect(s.changes.list({ status: 'pending' })).toHaveLength(1);
  });

  it('cannot get its approval from Deniz, who answers for it', async () => {
    const [pending] = s.changes.list({ status: 'pending' });
    // Even as an administrator, Deniz stays the owner.
    s.directory.updatePrincipal(s.cast.id.deniz, { roles: ['on-call', 'platform-admin'] });
    const session = await s.console('deniz');
    const { status, body } = await session.request('POST', `/changes/${pending!.id}/decision`, {
      approve: true,
    });
    expect(status).toBe(403);
    expect(body.error.message).toMatch(/answer/);
    s.directory.updatePrincipal(s.cast.id.deniz, { roles: ['on-call'] });
  });

  it('cannot use an approval for anything but the approved call', async () => {
    const [pending] = s.changes.list({ status: 'pending' });
    const aylin = await s.console('aylin');
    expect((await aylin.request('POST', `/changes/${pending!.id}/decision`, { approve: true })).status).toBe(
      200,
    );
    const other = await bot('kafka_alter_topic_configs', { ...change, set: { 'retention.ms': '3600000' } });
    expect(other.status).toBe('approval_required');
    expect(other.change_request.id).not.toBe(pending!.id);
    const { configs } = (await bot('kafka_describe_topics', { topics: [topic] })).topics[0];
    expect(JSON.stringify(configs ?? {})).not.toContain('3600000');
  });

  it('loses a right with its very next call when Deniz loses it, and never outgrows Deniz', async () => {
    const plan = { ...change, dry_run: true };
    const { bot: agent, deniz } = s.cast.id;
    expect((await bot('kafka_alter_topic_configs', plan)).status).toBe('dry_run');
    // Deniz still sees everything, but may not change settings any more.
    s.directory.updatePrincipal(deniz, { roles: ['viewer'] });
    expect(await bot.refused('kafka_alter_topic_configs', plan)).toMatchObject({ code: 'denied' });
    // A mighty role of its own does not help the agent either.
    s.directory.updatePrincipal(agent, { roles: ['platform-admin'] });
    expect(await bot.refused('kafka_alter_topic_configs', plan)).toMatchObject({ code: 'denied' });
    expect(await bot.refused('kafka_read_records', { topic })).toMatchObject({ code: 'denied' });
    s.directory.updatePrincipal(agent, { roles: ['reorder-agent'] });
    s.directory.updatePrincipal(deniz, { roles: ['on-call'] });
    expect((await bot('kafka_alter_topic_configs', plan)).status).toBe('dry_run');
  });

  it('gains nothing from the emergency access of Deniz, and cannot widen its own', async () => {
    const session = await s.console('deniz');
    await session.request('POST', '/emergency', { reason: 'The billing backlog grows.' });
    const reply = await bot('kafka_alter_topic_configs', {
      ...change,
      set: { 'cleanup.policy': 'compact' },
    });
    expect(reply.status).toBe('approval_required');
    await session.request('DELETE', '/emergency');
    const token = s.token(s.cast.id.bot);
    for (const path of ['/session', '/roles', '/emergency']) {
      const response = await fetch(`${s.url}/api${path}`, { headers: { authorization: `Bearer ${token}` } });
      expect([path, response.status]).toEqual([path, 401]);
    }
    const names = (await bot.client.listTools()).tools.map(t => t.name);
    expect(names.filter(n => /role|token|approve|emergency|principal/.test(n))).toEqual([]);
  });
});
