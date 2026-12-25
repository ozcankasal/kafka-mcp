import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { parseConfig } from '../../src/config.ts';
import type { Caller, ExecuteOptions, Reply, WriteReply } from '../../src/core/pipeline.ts';
import type { Grant } from '../../src/core/policy.ts';
import { createGateway, type Gateway } from '../../src/gateway.ts';

const root = resolve(import.meta.dirname, '../..');
const pki = join(root, '.local/pki');

const files = (name: string) => ({
  cert_file: `${pki}/${name}/tls.crt`,
  key_file: `${pki}/${name}/tls.key`,
});

const identity = (name: string) => ({ principal: `User:${name}`, ...files(name) });

/** The development cluster of compose.yaml, seen from the developer machine. */
export const developmentCluster = {
  id: 'dev',
  name: 'Development',
  bootstrap: ['localhost:19091', 'localhost:19092', 'localhost:19093'],
  tls: { ca_file: `${pki}/gateway-reader/ca.crt` },
  identities: {
    reader: identity('gateway-reader'),
    operator: identity('gateway-operator'),
    admin: identity('gateway-admin'),
  },
  protected_principals: ['User:platform-admin'],
  connect: {
    url: 'https://localhost:18083',
    tls: { ca_file: `${pki}/gateway-operator/ca.crt`, ...files('gateway-operator') },
    allowed_plugins: [
      'org.apache.kafka.connect.file.FileStreamSinkConnector',
      'org.apache.kafka.connect.file.FileStreamSourceConnector',
    ],
  },
  schema_registry: {
    url: 'https://localhost:18081',
    tls: { ca_file: `${pki}/gateway-operator/ca.crt`, ...files('gateway-operator') },
  },
};

export interface TestGateway extends Gateway {
  /** A new person or agent with exactly these grants. */
  caller(name: string, grants: Grant[], options?: { agentOf?: Caller }): Caller;
  /** Runs an operation and fails the test when it is refused. */
  ok(caller: Caller, name: string, input?: unknown, options?: ExecuteOptions): Promise<any>;
  /** Runs an operation that must be refused and returns its error. */
  refused(caller: Caller, name: string, input?: unknown): Promise<Extract<Reply, { ok: false }>['error']>;
  /** Asks, lets somebody else approve and asks again. */
  approved(caller: Caller, name: string, input?: unknown): Promise<WriteReply & { result?: any }>;
  approver: Caller;
}

export const allow = (actions: string[], resources = ['*'], extra: Partial<Grant> = {}): Grant => ({
  effect: 'allow',
  actions,
  clusters: ['*'],
  resources,
  ...extra,
});

export function testGateway(overrides: Record<string, unknown> = {}): TestGateway {
  const dataDir = mkdtempSync(join(tmpdir(), 'kafka-mcp-test-'));
  const config = parseConfig(
    {
      server: { data_dir: dataDir },
      clusters: [developmentCluster],
      limits: { requests_per_minute: 10_000, concurrent_requests: 50 },
      ...overrides,
    },
    root,
  );
  const failures: unknown[] = [];
  const gateway = createGateway(
    config,
    event => {
      if (event.level === 'error') failures.push(event);
    },
    ':memory:',
  );
  gateway.directory.seed();

  const caller: TestGateway['caller'] = (name, grants, options = {}) => {
    const role = `${name.toLowerCase().replace(/[^a-z0-9]+/g, '-')}-role`;
    gateway.directory.saveRole({ name: role, description: '', grants });
    const principal = gateway.directory.createPrincipal({
      kind: options.agentOf ? 'agent' : 'human',
      name,
      ownerId: options.agentOf?.principal.id,
      roles: [role],
      toolsets: undefined,
    });
    return { ...gateway.directory.access(principal.id)!, via: 'mcp', credentialId: `test-${name}` };
  };
  const approver = caller('Test Approver', [allow(['gateway.*'], ['gateway:*'])]);

  const ok: TestGateway['ok'] = async (who, name, input, options) => {
    const reply = await gateway.pipeline.execute(who, name, input, options);
    if (!reply.ok) {
      throw new Error(
        `${name} failed: ${JSON.stringify(reply.error)} ${JSON.stringify(failures.at(-1) ?? '')}`,
      );
    }
    return reply.data;
  };

  return {
    ...gateway,
    caller,
    approver,
    ok,
    refused: async (who, name, input) => {
      const reply = await gateway.pipeline.execute(who, name, input);
      if (reply.ok)
        throw new Error(`${name} should have been refused, but returned ${JSON.stringify(reply.data)}`);
      return reply.error;
    },
    approved: async (who, name, input) => {
      const asked = await ok(who, name, input);
      if (asked.status !== 'approval_required') return asked;
      gateway.changes.decide(asked.change_request.id, true, approver.principal.id, undefined);
      return await ok(who, name, input);
    },
    close: async () => {
      await gateway.close();
      rmSync(dataDir, { recursive: true, force: true });
    },
  };
}

/** Names that no other test uses, so that test files can run at the same time. */
export const unique = (prefix: string): string =>
  `${prefix}.${Date.now().toString(36)}${Math.random().toString(36).slice(2, 7)}`;

export async function eventually<T>(
  check: () => Promise<T | false | undefined>,
  timeoutMs = 10_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const value = await check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error('The condition did not become true in time.');
    await new Promise(resolve => setTimeout(resolve, 150));
  }
}
