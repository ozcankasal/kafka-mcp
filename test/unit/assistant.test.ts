import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { anthropicProvider } from '../../src/llm/anthropic.ts';
import { Assistant, type AssistantEvent } from '../../src/llm/assistant.ts';
import { openaiProvider } from '../../src/llm/openai.ts';
import type { Provider } from '../../src/llm/provider.ts';
import { allow, type TestGateway, testGateway } from '../support/harness.ts';

/** Stands in for a model provider. It speaks the real wire format, so the real SDKs are tested. */
type Answer = { status: number; body: object } | object[];
let server: Server;
let url: string;
let answers: Answer[] = [];
let requests: { path: string; headers: Record<string, unknown>; body: any }[] = [];

let gateway: TestGateway;
let person: Caller;

beforeAll(async () => {
  server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk));
    request.on('end', () => {
      const body = JSON.parse(Buffer.concat(chunks).toString());
      requests.push({ path: request.url!, headers: request.headers, body });
      const answer = answers.shift() ?? { status: 500, body: { error: { message: 'no answer prepared' } } };
      if (!Array.isArray(answer)) {
        response.writeHead(answer.status, { 'content-type': 'application/json', 'x-should-retry': 'false' });
        response.end(JSON.stringify(answer.body));
        return;
      }
      response.writeHead(200, { 'content-type': 'text/event-stream' });
      for (const event of answer) {
        const { type } = event as { type?: string };
        response.write(`${type ? `event: ${type}\n` : ''}data: ${JSON.stringify(event)}\n\n`);
      }
      response.end(answer.some(e => 'type' in e) ? '' : 'data: [DONE]\n\n');
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  gateway = testGateway({ assistant: { max_steps: 4 } });
  person = gateway.caller('Elif', [allow(['topics.read', 'records.read'], ['topic:orders.*'])]);
});
afterAll(async () => {
  await gateway.close();
  server.close();
});
beforeEach(() => {
  answers = [];
  requests = [];
});

const settings = { provider: 'anthropic' } as any;
process.env.ANTHROPIC_API_KEY ??= 'test-key';
const claude = () => anthropicProvider({ ...settings, base_url: url });
const compatible = () => openaiProvider({ ...settings, model: 'local-model', base_url: `${url}/v1` });

async function run(provider: Provider, text: string, conversation?: string, assistant?: Assistant) {
  const subject = assistant ?? new Assistant(gateway, provider);
  const events: AssistantEvent[] = [];
  const signal = new AbortController().signal;
  for await (const event of subject.answer(person, { text, conversation }, signal)) events.push(event);
  const of = <T extends AssistantEvent['type']>(type: T) =>
    events.filter(e => e.type === type) as Extract<AssistantEvent, { type: T }>[];
  return {
    assistant: subject,
    events,
    of,
    said: of('text')
      .map(e => e.text)
      .join(''),
    id: of('start')[0]?.conversation,
  };
}

const question = { action: 'topics.delete', resource: 'topic:orders.created' };

/** One Claude message as a stream of events. */
const message = (stop_reason: string, ...content: any[]): object[] => [
  {
    type: 'message_start',
    message: {
      id: 'msg_1',
      type: 'message',
      role: 'assistant',
      model: 'claude-opus-5-6',
      content: [],
      stop_reason: null,
      stop_sequence: null,
      usage: { input_tokens: 10, output_tokens: 1 },
    },
  },
  ...content.flatMap((block, index) => {
    const [start, delta] =
      block.type === 'text'
        ? [
            { ...block, text: '' },
            { type: 'text_delta', text: block.text },
          ]
        : block.type === 'thinking'
          ? [
              { ...block, signature: '' },
              { type: 'signature_delta', signature: block.signature },
            ]
          : [
              { ...block, input: {} },
              { type: 'input_json_delta', partial_json: JSON.stringify(block.input) },
            ];
    return [
      { type: 'content_block_start', index, content_block: start },
      { type: 'content_block_delta', index, delta },
      { type: 'content_block_stop', index },
    ];
  }),
  { type: 'message_delta', delta: { stop_reason, stop_sequence: null }, usage: { output_tokens: 20 } },
  { type: 'message_stop' },
];
const use = { type: 'tool_use', id: 'toolu_1', name: 'kafka_access_explain', input: question };

describe('Claude', () => {
  it('runs the calls of the model as the person who asks, and answers with their results', async () => {
    const thinking = { type: 'thinking', thinking: '', signature: 'sig-1' };
    answers = [
      message('tool_use', thinking, use),
      message('end_turn', { type: 'text', text: 'You may not.' }),
    ];
    const first = await run(claude(), 'May I delete orders.created?');
    expect(first.said).toBe('You may not.');
    expect(first.of('call')).toMatchObject([{ name: 'kafka_access_explain', input: question }]);
    expect(first.of('result')).toMatchObject([{ ok: true, data: { allowed: false } }]);
    const [audited] = gateway.audit.query({ principal: person.principal.id, limit: 1 });
    expect(JSON.stringify(audited)).toContain('anthropic/claude-opus-5-6');

    const [one, two] = requests;
    expect(one!.body).toMatchObject({
      model: 'claude-opus-5-6',
      stream: true,
      thinking: { type: 'adaptive' },
      fallbacks: 'default',
    });
    expect(one!.headers['anthropic-beta']).toContain('server-side-fallback');
    // The model gets the reasoning back unchanged, with the result of its call.
    expect(two!.body.messages.slice(0, 1)).toEqual(one!.body.messages);
    expect(two!.body.messages[1].content).toEqual([thinking, use]);
    expect(two!.body.messages[2].content[0]).toMatchObject({ type: 'tool_result', tool_use_id: 'toolu_1' });

    answers = [message('end_turn', { type: 'text', text: 'Aylin.' })];
    await run(claude(), 'Who may?', first.id, first.assistant);
    expect(requests[2]!.body.messages.slice(0, 3)).toEqual(two!.body.messages);
  });

  it('offers only tools that the person has a use for', async () => {
    answers = [message('end_turn', { type: 'text', text: 'Hello.' })];
    await run(claude(), 'Hello');
    const names = requests[0]!.body.tools.map((t: { name: string }) => t.name);
    expect(names).toContain('kafka_read_records');
    expect(names).not.toContain('kafka_delete_topic');
  });

  it('does not run a call that was cut off', async () => {
    answers = [message('max_tokens', { type: 'text', text: 'Let me' }, use)];
    const cut = await run(claude(), 'May I?');
    expect(cut.of('call')).toEqual([]);
    expect(cut.of('problem')).toEqual([{ type: 'problem', message: 'The answer was cut off.' }]);
    answers = [message('end_turn', { type: 'text', text: 'Again.' })];
    await run(claude(), 'Go on', cut.id, cut.assistant);
    expect(requests[1]!.body.messages.at(-2).content[0]).toMatchObject({ is_error: true });
  });

  it('says so when the model declines', async () => {
    answers = [message('refusal')];
    const declined = await run(claude(), 'Something bad');
    expect(declined.of('problem')).toEqual([
      { type: 'problem', message: 'The model declined to answer this.' },
    ]);
  });

  it('explains bad credentials without the details of the provider', async () => {
    const error = { type: 'authentication_error', message: 'invalid x-api-key sk-123' };
    answers = [{ status: 401, body: { type: 'error', error } }];
    const refused = await run(claude(), 'Hello');
    expect(refused.of('problem')[0]!.message).toContain('did not accept the credentials');
    expect(JSON.stringify(refused.events)).not.toContain('sk-123');
  });

  it('stops a model that never comes to an end', async () => {
    answers = Array.from({ length: 6 }, () => message('tool_use', use));
    const endless = await run(claude(), 'Loop');
    expect(endless.of('call')).toHaveLength(4);
    expect(endless.of('problem')[0]!.message).toContain('Stopped after 4 steps');
  });
});

const chunk = (delta: object, finish_reason: string | null = null) => ({
  id: 'c1',
  object: 'chat.completion.chunk',
  created: 1,
  model: 'local-model',
  choices: [{ index: 0, delta, finish_reason }],
});
const part = (args: string, extra: object = {}) =>
  chunk({ tool_calls: [{ index: 0, ...extra, function: { ...(extra as any).function, arguments: args } }] });

describe('providers that are compatible with OpenAI', () => {
  it('puts calls together that arrive in pieces, and sends their results', async () => {
    const json = JSON.stringify(question);
    answers = [
      [
        part('', { id: 'call_9', type: 'function', function: { name: 'kafka_access_explain' } }),
        part(json.slice(0, 11)),
        part(json.slice(11)),
        chunk({}, 'tool_calls'),
      ],
      [chunk({ content: 'You may ' }), chunk({ content: 'not.' }), chunk({}, 'stop')],
    ];
    const answer = await run(compatible(), 'May I delete orders.created?');
    expect(answer.said).toBe('You may not.');
    expect(answer.of('call')).toMatchObject([{ input: question }]);
    const [one, two] = requests;
    expect(one!.path).toBe('/v1/chat/completions');
    expect(one!.body.messages[0].role).toBe('system');
    expect(two!.body.messages.slice(2)).toMatchObject([
      { role: 'assistant', tool_calls: [{ id: 'call_9', function: { arguments: json } }] },
      { role: 'tool', tool_call_id: 'call_9' },
    ]);
  });

  it('tells the model when its arguments are not valid', async () => {
    answers = [
      [
        part('{"action": ', { id: 'call_1', function: { name: 'kafka_access_explain' } }),
        chunk({}, 'tool_calls'),
      ],
      [chunk({ content: 'Sorry.' }, 'stop')],
    ];
    const broken = await run(compatible(), 'May I?');
    expect(broken.of('result')).toMatchObject([
      { ok: false, data: { error: { code: 'invalid_arguments' } } },
    ]);
    expect(requests[1]!.body.messages.at(-1).content).toContain('invalid_arguments');
  });

  it('needs the name of a model', () => {
    expect(() => openaiProvider({ ...settings, base_url: url })).toThrow('assistant.model is required');
  });
});

describe('conversations', () => {
  it('belong to one person', async () => {
    answers = [message('end_turn', { type: 'text', text: 'Hello.' })];
    const { assistant, id } = await run(claude(), 'Hello');
    const other = gateway.caller('Mert', [allow(['topics.read'])]);
    const events = [];
    const signal = new AbortController().signal;
    for await (const e of assistant.answer(other, { text: 'And?', conversation: id }, signal)) events.push(e);
    expect(events[0]).toMatchObject({ type: 'problem', message: expect.stringContaining('has ended') });
  });
});
