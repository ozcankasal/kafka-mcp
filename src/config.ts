import { readFileSync } from 'node:fs';
import { dirname, isAbsolute, resolve } from 'node:path';
import { parse } from 'yaml';
import { z } from 'zod';

const tls = z.strictObject({
  ca_file: z.string().optional(),
  cert_file: z.string().optional(),
  key_file: z.string().optional(),
  server_name: z.string().optional(),
});

const kafkaPrincipal = z.string().regex(/^User:.+/, 'use User:name');

const identity = z.strictObject({
  /** The Kafka principal behind this identity. It is protected from the ACL and credential tools. */
  principal: kafkaPrincipal.optional(),
  cert_file: z.string().optional(),
  key_file: z.string().optional(),
  sasl: z
    .strictObject({
      mechanism: z.enum(['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512']),
      username: z.string(),
      password_file: z.string(),
    })
    .optional(),
});

const upstream = {
  url: z.url({ protocol: /^https?$/ }),
  tls: tls.default({}),
  username: z.string().optional(),
  password_file: z.string().optional(),
};

const cluster = z.strictObject({
  id: z.string().regex(/^[a-z0-9][a-z0-9-]{0,40}$/, 'use lowercase letters, digits and dashes'),
  name: z.string().min(1),
  environment: z.enum(['development', 'staging', 'production']).default('development'),
  bootstrap: z.array(z.string().regex(/^.+:\d+$/, 'use host:port')).min(1),
  read_only: z.boolean().default(false),
  /**
   * The least that destructive and security changes need, whatever a role grants.
   * "approval" asks a second person. "confirm" lets the caller's own human decide,
   * for a cluster that only one person uses.
   */
  risky_changes: z.enum(['approval', 'confirm']).default('approval'),
  tls: tls.optional(),
  identities: z.strictObject({ reader: identity, operator: identity.optional(), admin: identity.optional() }),
  /** Kafka principals the ACL and credential tools must never touch. */
  protected_principals: z.array(kafkaPrincipal).default([]),
  connect: z
    .strictObject({
      ...upstream,
      /** Connector classes that may be created. Nothing can be created when empty. */
      allowed_plugins: z.array(z.string()).default([]),
      /** Extra connector settings that are safe to show, beyond the built-in list. */
      visible_config_keys: z.array(z.string()).default([]),
    })
    .optional(),
  schema_registry: z.strictObject(upstream).optional(),
});

const schema = z.strictObject({
  server: z
    .strictObject({
      host: z.string().default('127.0.0.1'),
      port: z.coerce.number().int().min(0).max(65_535).default(8700),
      public_url: z.url({ protocol: /^https?$/ }).optional(),
      allowed_origins: z.array(z.url()).default([]),
      tls: z.strictObject({ cert_file: z.string(), key_file: z.string() }).optional(),
      /** Needed to listen beyond loopback without TLS, for example behind a TLS-terminating proxy. */
      allow_insecure_http: z.boolean().default(false),
      data_dir: z.string().default('.local/data'),
      /** 32 random bytes or more. Generated in data_dir when omitted. */
      secret_file: z.string().optional(),
    })
    .prefault({}),
  auth: z
    .strictObject({
      oidc: z
        .strictObject({
          issuer: z.url(),
          jwks_uri: z.url().optional(),
          algorithms: z
            .array(z.enum(['RS256', 'PS256', 'ES256', 'ES384', 'EdDSA']))
            .default(['RS256', 'ES256']),
          /** Claim holding role names. Only names of existing roles are honoured. */
          roles_claim: z.string().optional(),
        })
        .optional(),
    })
    .prefault({}),
  clusters: z.array(cluster).min(1),
  limits: z
    .strictObject({
      requests_per_minute: z.number().int().positive().default(120),
      concurrent_requests: z.number().int().positive().default(8),
      max_records: z.number().int().positive().max(1_000).default(500),
      max_bytes: z.number().int().positive().max(5_242_880).default(1_048_576),
      change_ttl_minutes: z.number().int().positive().max(1_440).default(60),
    })
    .prefault({}),
  assistant: z
    .strictObject({
      provider: z.enum(['recorded', 'anthropic', 'openai']).default('recorded'),
      model: z.string().optional(),
      base_url: z.url().optional(),
      api_key_file: z.string().optional(),
      max_steps: z.number().int().min(1).max(30).default(12),
    })
    .prefault({}),
});

export type Config = z.output<typeof schema>;
export type ClusterConfig = Config['clusters'][number];
export type UpstreamConfig = Pick<
  NonNullable<ClusterConfig['connect']>,
  'url' | 'tls' | 'username' | 'password_file'
>;

const LOOPBACK = new Set(['127.0.0.1', '::1', 'localhost']);

/** Replaces ${NAME} and ${NAME:-default} in string values, after parsing so a value cannot change the structure. */
function interpolate(value: unknown, env: NodeJS.ProcessEnv): unknown {
  if (typeof value === 'string') {
    return value.replace(/\$\{([A-Z0-9_]+)(?::-([^}]*))?\}/g, (_match, name: string, fallback?: string) => {
      const found = env[name] ?? fallback;
      if (found === undefined) throw new Error(`Environment variable ${name} is not set.`);
      return found;
    });
  }
  if (Array.isArray(value)) return value.map(v => interpolate(v, env));
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, interpolate(v, env)]));
  }
  return value;
}

/** Makes every *_file and *_dir path absolute, relative to the configuration file. */
function anchorPaths(value: unknown, base: string): unknown {
  if (Array.isArray(value)) return value.map(v => anchorPaths(v, base));
  if (value && typeof value === 'object') {
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [
        k,
        typeof v === 'string' && /_(file|dir)$/.test(k) && !isAbsolute(v)
          ? resolve(base, v)
          : anchorPaths(v, base),
      ]),
    );
  }
  return value;
}

/** What a variable left empty counts as not set. An empty url switches a service off. */
function dropUnused(raw: any): unknown {
  if (!Array.isArray(raw?.clusters)) return raw;
  const { assistant = {} } = raw;
  const used = ([name, value]: [string, any]) =>
    !(['connect', 'schema_registry'].includes(name) && value?.url === '');
  return {
    ...raw,
    assistant: Object.fromEntries(Object.entries(assistant ?? {}).filter(([, value]) => value !== '')),
    clusters: raw.clusters.map((c: unknown) =>
      c && typeof c === 'object' ? Object.fromEntries(Object.entries(c).filter(used)) : c,
    ),
  };
}

export function parseConfig(raw: unknown, base: string, env: NodeJS.ProcessEnv = process.env): Config {
  const result = schema.safeParse(dropUnused(interpolate(raw, env)));
  if (!result.success) throw new Error(`Invalid configuration:\n${z.prettifyError(result.error)}`);
  const config = anchorPaths(result.data, base) as Config;
  const { server } = config;
  if (!LOOPBACK.has(server.host) && !server.tls && !server.allow_insecure_http) {
    throw new Error(
      `Refusing to serve plain HTTP on ${server.host}. Set server.tls, or server.allow_insecure_http when a proxy terminates TLS.`,
    );
  }
  const ids = config.clusters.map(c => c.id);
  if (new Set(ids).size !== ids.length) throw new Error('Cluster ids must be unique.');
  return config;
}

export function loadConfig(path: string, env: NodeJS.ProcessEnv = process.env): Config {
  return parseConfig(parse(readFileSync(path, 'utf8')), dirname(resolve(path)), env);
}

export function publicUrl(config: Config, port = config.server.port): string {
  const { server } = config;
  return (server.public_url ?? `${server.tls ? 'https' : 'http'}://localhost:${port}`).replace(/\/$/, '');
}
