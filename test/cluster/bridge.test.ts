import { createInterface } from 'node:readline';
import { PassThrough } from 'node:stream';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { bridge } from '../../src/mcp/bridge.ts';
import { operations } from '../../src/ops/registry.ts';
import { allow } from '../support/harness.ts';
import { type TestServer, testServer } from '../support/mcp.ts';

/** What a client sees that can only start a program and talk to it line by line. */
let server: TestServer;
let token: string;
beforeAll(async () => {
  server = await testServer();
  token = server.token(server.caller('Desktop', [allow(['*'])]).principal.id);
});
afterAll(() => server.close());

async function session<T>(
  use: { url?: string; token?: string },
  work: (ask: (method: string, params?: object) => Promise<any>) => Promise<T>,
): Promise<T> {
  const input = new PassThrough();
  const output = new PassThrough();
  const waiting = new Map<number, (message: unknown) => void>();
  createInterface({ input: output }).on('line', line => {
    const message = JSON.parse(line) as { id: number };
    waiting.get(message.id)?.(message);
  });
  const ended = bridge({ url: use.url ?? `${server.url}/mcp`, token: use.token ?? token, input, output });
  let id = 0;
  const ask = (method: string, params: object = {}) =>
    new Promise(resolve => {
      waiting.set(++id, resolve);
      input.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
    });
  try {
    return await work(ask);
  } finally {
    input.end();
    await ended;
  }
}
const hello = {
  protocolVersion: '2025-06-18',
  capabilities: {},
  clientInfo: { name: 'desktop', version: '1.0.0' },
};

it('lists tools and calls them', async () => {
  await session({}, async ask => {
    expect((await ask('initialize', hello)).result.serverInfo.name).toBe('kafka-mcp');
    const { result } = await ask('tools/list');
    expect(result.tools.length).toBeLessThan(operations.size);
    const topics = await ask('tools/call', {
      name: 'kafka_list_topics',
      arguments: { contains: 'orders.c' },
    });
    expect(topics.result.structuredContent.topics[0].name).toBe('orders.created');
  });
});

it('passes on the toolsets of the address, and why they are wrong', async () => {
  const listed = await session({ url: `${server.url}/mcp?toolsets=all` }, async ask => {
    await ask('initialize', hello);
    return (await ask('tools/list')).result.tools;
  });
  expect(listed).toHaveLength(operations.size);
  const wrong = await session({ url: `${server.url}/mcp?toolsets=nope` }, ask => ask('initialize', hello));
  expect(wrong.error.message).toContain('There is no toolset "nope"');
});

it('says in plain words what keeps it from working', async () => {
  const refused = await session({ token: 'kmcp_wrong' }, ask => ask('initialize', hello));
  expect(refused.error.message).toBe('The gateway did not accept the token.');
  const nobody = await session({ url: 'http://localhost:9/mcp' }, ask => ask('initialize', hello));
  expect(nobody.error.message).toContain('cannot be reached');
});
