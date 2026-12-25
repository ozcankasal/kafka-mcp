import type { Client } from '@modelcontextprotocol/client';
import { type ConsoleSession, call, type TestServer, testServer } from './mcp.ts';
import { type Cast, castOf, type Persona } from './personas.ts';

export interface Stage extends TestServer {
  cast: Cast;
  /** Calls a tool through an MCP client that is signed in with a token of that person or agent. */
  via(who: Persona, answer?: 'accept' | 'decline'): Promise<Tool>;
  console(who: Exclude<Persona, 'bot'>): Promise<ConsoleSession>;
}

export interface Tool {
  (name: string, input?: Record<string, unknown>): Promise<any>;
  /** Calls a tool that has to answer with an error, and returns that. */
  refused(name: string, input?: Record<string, unknown>): Promise<any>;
  client: Client;
}

/** A gateway on a real port, in front of the real cluster, with everybody in it. */
export async function stage(): Promise<Stage> {
  const server = await testServer();
  const cast = castOf(server);
  const name = (who: Persona) => server.directory.principals().find(p => p.id === cast.id[who])!.name;
  return {
    ...server,
    cast,
    console: who => server.signedIn(name(who)),
    via: async (who, answer) => {
      const client = await server.client(server.token(cast.id[who]), 'modern', answer ? { answer } : {});
      return Object.assign(
        async (tool: string, input = {}) => {
          const { data, error } = await call(client, tool, input);
          if (error) throw new Error(`${tool} failed: ${JSON.stringify(error)}`);
          return data;
        },
        {
          refused: async (tool: string, input = {}) => {
            const { data, error } = await call(client, tool, input);
            if (!error) throw new Error(`${tool} should have been refused: ${JSON.stringify(data)}`);
            return error;
          },
          client,
        },
      );
    },
  };
}
