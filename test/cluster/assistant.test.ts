import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { Assistant, type AssistantEvent } from '../../src/llm/assistant.ts';
import { SUGGESTIONS } from '../../src/llm/playbooks.ts';
import { allow, type TestGateway, testGateway, unique } from '../support/harness.ts';

/** The recorded answers, with live data. */
let gateway: TestGateway;
let assistant: Assistant;
let admin: Caller;
let developer: Caller;

beforeAll(() => {
  gateway = testGateway();
  assistant = new Assistant(gateway);
  // Without approval the assistant would really change the sample topics.
  admin = gateway.caller('Admin', [allow(['*'], ['*'], { requires: 'approval' })]);
  developer = gateway.caller('Developer', [
    allow(['topics.read', 'records.read'], ['topic:orders.*']),
    allow(['groups.read'], ['group:billing-*']),
  ]);
});
afterAll(() => gateway.close());

async function ask(who: Caller, text: string) {
  const events: AssistantEvent[] = [];
  for await (const e of assistant.answer(who, { text }, new AbortController().signal)) events.push(e);
  return {
    calls: events.filter(e => e.type === 'call').map(e => e.name),
    problems: events.filter(e => e.type === 'problem'),
    said: events
      .filter(e => e.type === 'text')
      .map(e => e.text)
      .join(''),
  };
}

it.each(SUGGESTIONS)('has an answer to "%s"', async question => {
  const answer = await ask(admin, question);
  expect(answer.problems).toEqual([]);
  expect(answer.calls.length).toBeGreaterThan(0);
  expect(answer.said).not.toMatch(/undefined|NaN|\[object|no recorded answer|I could not/);
});

describe('the answers', () => {
  it('name the lag that the group really has', async () => {
    const [group] = (await gateway.ok(admin, 'kafka_describe_groups', { groups: ['billing-service'] }))
      .groups;
    const answer = await ask(developer, 'Why is billing-service behind?');
    expect(answer.said).toContain(`**${Number(group.total_lag).toLocaleString('en-US')} records behind**`);
    expect(answer.said).toContain('start the consumers');
  });

  it('plan a change, ask for it once and leave the decision to a person', async () => {
    const answer = await ask(admin, 'Keep orders.created for 14 days');
    expect(answer.said).toContain('**14 days** instead of 7 days');
    expect(answer.said).toContain('Nothing has changed yet');
    const [request] = gateway.changes.list({ principalId: admin.principal.id });
    expect(request).toMatchObject({ status: 'pending', operation: 'kafka_alter_topic_configs' });
  });

  it('stop at the permissions of the person who asks', async () => {
    const answer = await ask(developer, 'Show the last 3 records of payments.settled');
    expect(answer.said).toContain('I see no topic called `payments.settled`');
    const create = await ask(developer, `Create the topic ${unique('orders')}`);
    expect(create.said).toContain('I could not create');
  });

  it('do not pretend to understand everything', async () => {
    expect((await ask(admin, 'Tell me a joke')).said).toContain('no recorded answer');
  });
});
