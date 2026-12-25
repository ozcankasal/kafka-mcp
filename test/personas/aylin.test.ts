import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type Stage, stage } from '../support/cast.ts';
import type { ConsoleSession } from '../support/mcp.ts';

/** Aylin runs the platform and answers for who may do what. */
let s: Stage;
let aylin: ConsoleSession;
beforeAll(async () => {
  s = await stage();
  aylin = await s.console('aylin');
});
afterAll(() => s.close());

describe('Aylin, platform administrator', () => {
  it('writes a role whose simulation says what the live gateway then does', async () => {
    const grants = [
      { effect: 'allow', actions: ['topics.read', 'records.read'], clusters: ['*'], resources: ['topic:*'] },
      { effect: 'deny', actions: ['records.read'], clusters: ['*'], resources: ['topic:payments.*'] },
      {
        effect: 'allow',
        actions: ['topics.configs.alter'],
        clusters: ['*'],
        resources: ['topic:orders.*'],
        requires: 'approval',
      },
    ];
    const saved = await aylin.request('PUT', '/roles/auditing-developer', { description: 'Try', grants });
    expect(saved.status).toBeLessThan(300);
    const made = await aylin.request('POST', '/principals', {
      kind: 'agent',
      name: 'simulated',
      owner_id: s.cast.id.aylin,
      roles: ['auditing-developer'],
    });
    const { token } = (
      await aylin.request('POST', '/tokens', { principal_id: made.body.id, name: 'try', days: 1 })
    ).body;
    const client = await s.client(token, 'modern');

    const topics = ['orders.created', 'payments.settled', 'customers.profile'];
    const questions = topics.flatMap(topic => [
      { action: 'records.read', topic, tool: 'kafka_read_records', input: { topic, limit: 1 } },
      { action: 'topics.read', topic, tool: 'kafka_describe_topics', input: { topics: [topic] } },
      {
        action: 'topics.configs.alter',
        topic,
        tool: 'kafka_alter_topic_configs',
        input: { topic, set: { 'retention.ms': '1209600000' } },
      },
    ]);
    for (const { action, topic, tool, input } of questions) {
      const { body: simulated } = await aylin.request('POST', '/roles/simulate', {
        role: { name: 'auditing-developer', grants },
        action,
        resource: `topic:${topic}`,
        cluster: 'dev',
      });
      const result = await client.callTool({ name: tool, arguments: input });
      const data = result.structuredContent as any;
      const live = result.isError ? 'refused' : data.status === 'approval_required' ? 'approval' : 'none';
      expect([action, topic, live]).toEqual([
        action,
        topic,
        simulated.allowed ? simulated.requires : 'refused',
      ]);
    }
  });

  it('decides about a request from one screen that has everything', async () => {
    const bot = await s.via('bot');
    await bot.refused('kafka_read_records', { topic: 'payments.settled' });
    const { change_request } = await bot('kafka_alter_topic_configs', {
      topic: 'orders.created',
      set: { 'retention.ms': '86400000' },
      reason: 'Reordering only looks at the last day.',
    });
    const { body } = await aylin.request('GET', `/changes/${change_request.id}`);
    expect(body.change).toMatchObject({
      requester: { name: 'reorder-bot', kind: 'agent' },
      owner: { name: 'Deniz' },
      reason: 'Reordering only looks at the last day.',
      plan: {
        changes: [{ what: 'retention.ms', before: '604800000', after: '86400000' }],
        losses: [expect.stringMatching(/^About \d+ records of 1,200: .*deletes them soon/)],
      },
    });
    expect(body.grant).toMatchObject({ role: 'reorder-agent' });
    expect(body.before[0]).toMatchObject({ operation: 'kafka_read_records', decision: 'refused' });
    const note = 'Finance needs a week. Ask the data team for a copy.';
    await aylin.request('POST', `/changes/${change_request.id}/decision`, { approve: false, note });
    expect(JSON.stringify(await bot('kafka_get_change_request', { id: change_request.id }))).toContain(note);
  });

  it('revokes a token, and the very next call is turned away', async () => {
    const { body } = await aylin.request('POST', '/tokens', {
      principal_id: s.cast.id.bot,
      name: 'short',
      days: 1,
    });
    const ask = () =>
      fetch(`${s.url}/mcp`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${body.token}`,
          'content-type': 'application/json',
          accept: 'application/json, text/event-stream',
        },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
      });
    expect((await ask()).status).not.toBe(401);
    const { body: directory } = await aylin.request('GET', '/principals');
    const { id } = directory.tokens.find((t: any) => t.name === 'short');
    await aylin.request('DELETE', `/tokens/${id}`);
    const turnedAway = await ask();
    expect(turnedAway.status).toBe(401);
    expect(turnedAway.headers.get('www-authenticate')).toContain('Bearer');
  });

  it('sees which part of Kafka every tool covers', async () => {
    const [{ body: coverage }, { body: list }] = [
      await aylin.request('GET', '/coverage'),
      await aylin.request('GET', '/operations'),
    ];
    const covered = new Set(
      [...coverage.kafka, ...coverage.connect, ...coverage.schema_registry].flatMap((r: any) => r.operations),
    );
    const outside = list.operations.map((o: any) => o.name).filter((name: string) => !covered.has(name));
    // These three are about the gateway itself.
    expect(outside.sort()).toEqual([
      'kafka_access_explain',
      'kafka_get_change_request',
      'kafka_list_clusters',
    ]);
    expect(coverage.reports[0].unknown_to_gateway).toEqual([]);
  });

  it('has no way to change what the audit log says', async () => {
    for (const method of ['PUT', 'PATCH', 'DELETE', 'POST']) {
      for (const path of ['/audit', '/audit/1']) {
        expect((await aylin.request(method, path, {})).status).toBeGreaterThanOrEqual(404);
      }
    }
    expect(s.audit.verify().intact).toBe(true);
  });
});
