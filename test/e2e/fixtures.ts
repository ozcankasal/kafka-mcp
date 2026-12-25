import { type ChildProcess, spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { type Browser, type BrowserContextOptions, test as base, expect, type Page } from '@playwright/test';
import type { Persona } from '../support/personas.ts';

export type Person = Exclude<Persona, 'bot'>;
export const PASSWORD = 'correct horse battery';

interface Running {
  url: string;
  links: Record<Person, string>;
  tokens: Record<Persona, string>;
  id: Record<Persona, string>;
}

interface Tool {
  (name: string, input?: object): Promise<any>;
  /** Calls a tool that has to answer with an error, and returns that. */
  refused(name: string, input?: object): Promise<any>;
}

interface Fixtures {
  /** Opens the console as somebody. */
  as(who: Person, options?: BrowserContextOptions): Promise<Page>;
  /** Calls tools over MCP, as the client of that person or agent does. */
  mcp(who: Persona, token?: string): Promise<Tool>;
  problems: string[];
}

interface WorkerFixtures {
  gateway: Running;
  signedIn: Map<Person, BrowserContextOptions['storageState']>;
}

let next = 0;

export const test = base.extend<Fixtures, WorkerFixtures>({
  gateway: [
    // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the parameters from this pattern
    async ({}, use, worker) => {
      const port = 8_800 + worker.workerIndex * 10 + next++;
      const child: ChildProcess = spawn(process.execPath, ['test/support/demo.ts', '--port', String(port)], {
        stdio: ['ignore', 'pipe', 'inherit'],
      });
      const running = await new Promise<Running>((resolve, reject) => {
        createInterface({ input: child.stdout! }).once('line', line => resolve(JSON.parse(line)));
        child.once('exit', code => reject(new Error(`The gateway stopped with ${code}.`)));
      });
      await use(running);
      child.removeAllListeners('exit');
      const gone = new Promise(resolve => child.once('exit', resolve));
      child.kill('SIGTERM');
      await gone;
    },
    { scope: 'worker' },
  ],

  // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the parameters from this pattern
  signedIn: [async ({}, use) => use(new Map()), { scope: 'worker' }],

  /** Anything that the browser complains about fails the test: script errors, CSP, React warnings. */
  problems: [
    // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the parameters from this pattern
    async ({}, use) => {
      const problems: string[] = [];
      await use(problems);
      expect(problems).toEqual([]);
    },
    { auto: true },
  ],

  as: async ({ browser, gateway, signedIn, problems }, use) => {
    const opened: Awaited<ReturnType<Browser['newContext']>>[] = [];
    await use(async (who, options = {}) => {
      const storageState = signedIn.get(who);
      const context = await browser.newContext({
        baseURL: gateway.url,
        viewport: { width: 1360, height: 900 },
        ...options,
        ...(storageState ? { storageState } : {}),
      });
      opened.push(context);
      const page = await context.newPage();
      watch(page, problems);
      if (storageState) {
        await page.goto('/');
      } else {
        await page.goto(gateway.links[who]);
        await page.getByLabel('Password', { exact: true }).fill(PASSWORD);
        await page.getByLabel('The same password again').fill(PASSWORD);
        await page.getByRole('button', { name: 'Save and sign in' }).click();
      }
      await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible();
      if (!storageState) signedIn.set(who, await context.storageState());
      return page;
    });
    await Promise.all(opened.map(context => context.close()));
  },

  mcp: async ({ gateway }, use) => {
    const clients: Client[] = [];
    await use(async (who, token) => {
      const client = new Client({ name: 'e2e', version: '1.0.0' });
      await client.connect(
        new StreamableHTTPClientTransport(new URL(`${gateway.url}/mcp`), {
          authProvider: { token: async () => token ?? gateway.tokens[who] },
        }),
      );
      clients.push(client);
      const call = async (name: string, input: object, mustWork: boolean) => {
        const result = await client.callTool({ name, arguments: input as Record<string, unknown> });
        if (Boolean(result.isError) === mustWork)
          throw new Error(`${name}: ${JSON.stringify(result.structuredContent)}`);
        return result.structuredContent as any;
      };
      return Object.assign((name: string, input = {}) => call(name, input, true), {
        refused: async (name: string, input = {}) => (await call(name, input, false)).error,
      });
    });
    await Promise.all(clients.map(client => client.close()));
  },
});

export function watch(page: Page, problems: string[]): void {
  page.on('pageerror', error => problems.push(error.message));
  page.on('console', message => {
    // The browser reports every refused request itself. The page shows those to the person.
    if (message.type() === 'error' && !message.text().startsWith('Failed to load resource')) {
      problems.push(message.text());
    }
  });
}

export const unique = (prefix: string): string =>
  `${prefix}.${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;

export { expect };
