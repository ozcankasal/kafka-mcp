import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import { parseConfig } from '../../src/config.ts';
import { DEFAULT_TOOLSETS } from '../../src/core/directory.ts';
import { inputSchema } from '../../src/core/pipeline.ts';
import { ACTION_NAMES, ACTIONS } from '../../src/core/policy.ts';
import { headerValue } from '../../src/mcp/bridge.ts';
import {
  CONNECT_ENDPOINTS,
  compareWithBroker,
  endpointOf,
  KAFKA_APIS,
  SCHEMA_REGISTRY_ENDPOINTS,
} from '../../src/ops/coverage.ts';
import { operations } from '../../src/ops/registry.ts';
import { ASKS } from '../../tools/asks.ts';
import { referencePages } from '../../tools/reference.ts';
import { NOT_IN_A_HEALTHY_CLUSTER } from '../support/scene.ts';

const all = [...operations.values()];
const root = resolve(import.meta.dirname, '../..');

describe('every operation', () => {
  it.each(all.map(op => [op.name, op] as const))('%s is complete', (_name, op) => {
    expect(op.name).toMatch(/^kafka_[a-z_]{3,40}$/);
    expect(op.title.length).toBeLessThan(40);
    expect(op.description.length).toBeGreaterThan(30);
    expect(op.description.length).toBeLessThan(330);
    expect(ACTION_NAMES).toContain(op.action);
    const parsed = inputSchema(op).safeParse(op.example);
    expect(parsed.error?.issues).toBeUndefined();
    const needs = op.needs(op.input.parse(stripCommon(op.example)));
    for (const need of needs) expect(ACTION_NAMES).toContain(need.action);
    // Only lists may ask for nothing. They filter every entry instead.
    if (op.kind === 'write') expect(needs.length).toBeGreaterThan(0);
  });

  it('refuses arguments it does not know, so that a typo cannot be ignored', () => {
    for (const op of all) {
      expect(inputSchema(op).safeParse({ ...(op.example as object), surprise: 1 }).success).toBe(false);
    }
  });

  const size = (list: typeof all) =>
    list.reduce(
      (sum, op) =>
        sum +
        JSON.stringify({
          name: op.name,
          title: op.title,
          description: op.description,
          inputSchema: z.toJSONSchema(inputSchema(op), { io: 'input' }),
        }).length,
      0,
    );
  it('leaves room in the context of a model', () => {
    expect(size(all)).toBeLessThan(60_000);
    expect(
      size(all.filter(op => op.toolset === 'core' || DEFAULT_TOOLSETS.includes(op.toolset))),
    ).toBeLessThan(25_000);
  });
});

function stripCommon(example: unknown): unknown {
  const { cluster, dry_run, reason, ...rest } = example as Record<string, unknown>;
  return rest;
}

describe('permissions', () => {
  it('are all used by an operation or by the gateway itself', () => {
    const source = readdirSync(join(root, 'src/ops'))
      .map(f => readFileSync(join(root, 'src/ops', f), 'utf8'))
      .join();
    const unused = ACTION_NAMES.filter(a => !a.startsWith('gateway.') && !source.includes(`'${a}'`));
    expect(unused).toEqual([]);
  });
  it('have a description each', () => {
    for (const text of Object.values(ACTIONS)) expect(text.length).toBeGreaterThan(5);
  });
});

describe('the coverage list', () => {
  it('names only operations that exist, and every operation somewhere', () => {
    const rows = [...KAFKA_APIS, ...CONNECT_ENDPOINTS, ...SCHEMA_REGISTRY_ENDPOINTS];
    const named = new Set(rows.flatMap(r => r.operations));
    expect([...named].filter(name => !operations.has(name))).toEqual([]);
    const aboutTheGateway = all.filter(op => op.toolset === 'core').map(op => op.name);
    expect([...operations.keys()].filter(name => !named.has(name)).sort()).toEqual(aboutTheGateway.sort());
  });
  it('gives a reason for everything that is left out or reduced', () => {
    for (const row of KAFKA_APIS) if (row.support !== 'yes') expect(row.note, row.name).toBeTruthy();
    for (const row of [...CONNECT_ENDPOINTS, ...SCHEMA_REGISTRY_ENDPOINTS])
      if (row.support === 'no') expect(row.note).toBeTruthy();
    expect(new Set(KAFKA_APIS.map(a => a.key)).size).toBe(KAFKA_APIS.length);
  });
  it('matches the most literal endpoint and notices new APIs', () => {
    expect(endpointOf(CONNECT_ENDPOINTS, 'GET', '/connectors/a/status')?.path).toBe(
      '/connectors/{name}/status',
    );
    expect(endpointOf(CONNECT_ENDPOINTS, 'GET', '/nowhere')).toBeUndefined();
    const keys = KAFKA_APIS.filter(a => a.key !== 0).map(a => ({ apiKey: a.key }));
    expect(compareWithBroker([...keys, { apiKey: 99, name: 'New' }])).toEqual({
      unknown_to_gateway: [{ key: 99, name: 'New' }],
      missing_on_broker: [{ key: 0, name: 'Produce' }],
    });
  });
});

describe('the reference', () => {
  it('is up to date: run `npm run docs` when this fails', () => {
    for (const [name, content] of referencePages()) {
      expect(readFileSync(join(root, 'docs/reference', name), 'utf8'), name).toBe(content);
    }
  });
  it('has something to say for every operation, and an answer from a real cluster for nearly all', () => {
    expect(Object.keys(ASKS).sort()).toEqual([...operations.keys()].sort());
    const answers = JSON.parse(readFileSync(join(root, 'tools/answers.json'), 'utf8'));
    const without = [...operations.keys()].filter(name => !answers[name]);
    expect(without.sort()).toEqual(Object.keys(NOT_IN_A_HEALTHY_CLUSTER).sort());
  });
});

describe('the documentation', () => {
  const pages = [
    ...readdirSync(root).filter(f => f.endsWith('.md')),
    ...readdirSync(join(root, 'docs'), { recursive: true, encoding: 'utf8' })
      .filter(f => f.endsWith('.md'))
      .map(f => join('docs', f)),
  ];
  const textOf = (page: string) => readFileSync(join(root, page), 'utf8').replace(/```.*?```/gs, '');
  const anchors = (page: string) =>
    [...textOf(page).matchAll(/^#+ (.*)$/gm)].map(([, title]) =>
      title!
        .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
        .toLowerCase()
        .replace(/[^\p{L}\p{N}_\s-]/gu, '')
        .trim()
        .replace(/\s/g, '-'),
    );

  it('has no link that leads nowhere', () => {
    const broken = pages.flatMap(page =>
      [...textOf(page).matchAll(/(?:\]\(|src="|srcset=")([^)"\s]+)/g)]
        .map(m => m[1]!)
        .filter(link => !/^https?:/.test(link))
        .filter(link => {
          const [path, anchor] = link.split('#') as [string, string | undefined];
          const target = path ? join(page, '..', path) : page;
          if (!existsSync(join(root, target))) return true;
          return anchor !== undefined && target.endsWith('.md') && !anchors(target).includes(anchor);
        })
        .map(link => `${page} → ${link}`),
    );
    expect(broken).toEqual([]);
  });
  it('gives the right number of operations', () => {
    const readme = readFileSync(join(root, 'README.md'), 'utf8');
    const standard = all.filter(op => op.toolset === 'core' || DEFAULT_TOOLSETS.includes(op.toolset));
    expect(readme).toContain(`${operations.size} Kafka operations`);
    expect(readme).toContain(`the ${standard.length} most useful tools`);
  });
});

describe('the architecture', () => {
  const files = (dir: string): string[] =>
    readdirSync(join(root, dir), { recursive: true, encoding: 'utf8' })
      .filter(f => f.endsWith('.ts'))
      .map(f => join(dir, f));
  const imports = (file: string) =>
    [...readFileSync(join(root, file), 'utf8').matchAll(/^(import|export)( type)?[^;]*? from '([^']+)'/gms)]
      .filter(m => !m[2])
      .map(m => (m[3]!.startsWith('.') ? relative(root, resolve(root, file, '..', m[3]!)) : m[3]!));
  const offenders = (dirs: string[], allowed: string[], pattern: RegExp) =>
    dirs
      .flatMap(files)
      .filter(f => !allowed.some(a => f.startsWith(a)))
      .flatMap(f =>
        imports(f)
          .filter(i => pattern.test(i))
          .map(i => `${f} → ${i}`),
      );

  it('has one way to Kafka: only the pool opens connections', () => {
    const clients = offenders(['src'], ['src/kafka/'], /^@platformatic\/kafka/);
    // These use constants and codecs of the library. Connections only come from the pool.
    expect(new Set(clients.map(c => c.split(' ')[0]))).toEqual(
      new Set(['src/ops/configs.ts', 'src/ops/records.ts', 'src/ops/security.ts']),
    );
    const connecting = files('src/ops').filter(f =>
      /new (Kafka|Admin|Producer|Consumer|Base)\b/.test(readFileSync(join(root, f), 'utf8')),
    );
    expect(connecting).toEqual([]);
    expect(offenders(['src'], ['src/gateway.ts', 'src/kafka/'], /^src\/kafka\/pool/)).toEqual([]);
  });
  it('keeps outer layers from reaching operations around the pipeline', () => {
    expect(
      offenders(
        ['src/mcp', 'src/llm', 'src/http', 'src/auth', 'src/admin'],
        [],
        /^src\/(ops\/(?!coverage|define)|kafka|external)/,
      ),
    ).toEqual([]);
  });
  it('keeps the core free of HTTP, MCP and model providers', () => {
    expect(
      offenders(
        ['src/core', 'src/ops', 'src/kafka', 'src/store'],
        [],
        /hono|modelcontextprotocol|anthropic|openai|^src\/(http|mcp|llm|admin|auth)/,
      ),
    ).toEqual([]);
  });
});

describe('the configuration', () => {
  const minimal = { clusters: [{ id: 'a', name: 'A', bootstrap: ['k:9092'], identities: { reader: {} } }] };
  it('replaces variables and anchors paths to the file', () => {
    const config = parseConfig(
      { ...minimal, server: { data_dir: '${DIR:-data}', host: '${HOST}' } },
      '/etc/kafka-mcp',
      { HOST: 'localhost' },
    );
    expect(config.server.data_dir).toBe('/etc/kafka-mcp/data');
    expect(config.server.host).toBe('localhost');
    expect(() => parseConfig({ ...minimal, server: { host: '${NOPE}' } }, '/', {})).toThrow(
      /NOPE is not set/,
    );
  });
  it('refuses to serve plain HTTP to a network', () => {
    const open = (server: object) => () =>
      parseConfig({ ...minimal, server: { host: '0.0.0.0', ...server } }, '/');
    expect(open({})).toThrow(/Refusing to serve plain HTTP/);
    expect(open({ allow_insecure_http: true })).not.toThrow();
  });
  it('refuses unknown keys and duplicate clusters', () => {
    expect(() => parseConfig({ ...minimal, sever: {} }, '/')).toThrow(/sever/);
    expect(() => parseConfig({ clusters: [...minimal.clusters, ...minimal.clusters] }, '/')).toThrow(
      /unique/,
    );
  });
});

it('encodes header values that are not plain ASCII', () => {
  expect(headerValue('kafka_list_topics')).toBe('kafka_list_topics');
  expect(headerValue('kafka://dev/topics/ö')).toMatch(/^=\?base64\?.+\?=$/);
  expect(headerValue(' padded')).toMatch(/^=\?base64\?/);
});
