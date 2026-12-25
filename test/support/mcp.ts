import { serve } from '@hono/node-server';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { createApp, type HttpApp } from '../../src/http/app.ts';
import { type TestGateway, testGateway } from './harness.ts';

export type Era = 'legacy' | 'modern';
export const ERAS: Era[] = ['legacy', 'modern'];

export interface TestServer extends TestGateway {
  url: string;
  app: HttpApp;
  token(principalId: string, days?: number): string;
  /** An MCP client of one protocol generation, connected over real HTTP. */
  client(
    token: string,
    era: Era,
    options?: { answer?: 'accept' | 'decline'; query?: string },
  ): Promise<Client>;
  /** A console session: a fetch function that is signed in. */
  signedIn(name: string): Promise<ConsoleSession>;
}

export interface ConsoleSession {
  csrf: string;
  cookie: string;
  request(
    method: string,
    path: string,
    body?: unknown,
  ): Promise<{ status: number; body: any; headers: Headers }>;
}

export async function testServer(overrides: Record<string, any> = {}): Promise<TestServer> {
  // The port has to be known before the gateway is created, because tokens are bound to its address.
  const port = 20_000 + Math.floor(Math.random() * 30_000);
  const { server: serverConfig, ...rest } = overrides;
  const url = `http://localhost:${port}`;
  const gateway = testGateway({ server: { public_url: url, ...serverConfig }, ...rest });
  const app = createApp(gateway);
  const server = serve({ fetch: app.fetch, port, hostname: '127.0.0.1' });
  await new Promise<void>((resolve, reject) => {
    server.once('listening', resolve);
    server.once('error', reject);
  });
  const clients: Client[] = [];

  return {
    ...gateway,
    url,
    app,
    token: (principalId, days = 1) =>
      gateway.directory.issueToken({ principalId, name: 'test', days, createdBy: principalId }).token,
    client: async (token, era, options = {}) => {
      const client = new Client(
        { name: 'test-client', version: '1.0.0' },
        {
          versionNegotiation: { mode: era === 'modern' ? 'auto' : 'legacy' },
          capabilities: options.answer ? { elicitation: { form: {} } } : {},
        },
      );
      if (options.answer) {
        client.setRequestHandler('elicitation/create', async () =>
          options.answer === 'accept'
            ? { action: 'accept' as const, content: { confirm: true } }
            : { action: 'decline' as const },
        );
      }
      await client.connect(
        new StreamableHTTPClientTransport(new URL(`${url}/mcp${options.query ?? ''}`), {
          authProvider: { token: async () => token },
        }),
      );
      clients.push(client);
      return client;
    },
    signedIn: async name => {
      const person = gateway.directory.principals().find(p => p.name === name)!;
      const { code } = gateway.directory.createInvite(person.id);
      const response = await fetch(`${url}/api/invite/accept`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ code, password: `password of ${name}` }),
      });
      const cookie = response.headers.get('set-cookie')!.split(';')[0]!;
      const { csrf } = (await response.json()) as { csrf: string };
      return {
        csrf,
        cookie,
        request: async (method, path, body) => {
          const reply = await fetch(`${url}/api${path}`, {
            method,
            headers: { cookie, 'x-csrf-token': csrf, 'content-type': 'application/json' },
            ...(body === undefined ? {} : { body: JSON.stringify(body) }),
          });
          const text = await reply.text();
          const json = reply.headers.get('content-type')?.startsWith('application/json');
          return { status: reply.status, body: json ? JSON.parse(text) : text, headers: reply.headers };
        },
      };
    },
    close: async () => {
      await Promise.all(clients.map(c => c.close().catch(() => {})));
      await app.mcp.close();
      server.close();
      if ('closeAllConnections' in server) server.closeAllConnections();
      await gateway.close();
    },
  };
}

/** Structured content of a tool result, and whether it was an error. */
export async function call(
  client: Client,
  name: string,
  args: Record<string, unknown> = {},
): Promise<{ data: any; error: any; text: string }> {
  const result = await client.callTool({ name, arguments: args });
  const data = result.structuredContent as any;
  const text = (result.content as { text?: string }[]).map(c => c.text ?? '').join('\n');
  return { data, error: result.isError ? data?.error : undefined, text };
}
