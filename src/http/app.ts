import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { getConnInfo } from '@hono/node-server/conninfo';
import { serveStatic } from '@hono/node-server/serve-static';
import {
  bearerAuthChallengeResponse,
  createMcpHandler,
  getOAuthProtectedResourceMetadataUrl,
  hostHeaderValidationResponse,
  type McpHttpHandler,
  verifyBearerToken,
} from '@modelcontextprotocol/server';
import { type Context, Hono } from 'hono';
import { bodyLimit } from 'hono/body-limit';
import { cors } from 'hono/cors';
import type { ContentfulStatusCode } from 'hono/utils/http-status';
import { z } from 'zod';
import { adminApi } from '../admin/api.ts';
import { AttemptLimiter, Authenticator, callerOf } from '../auth/authenticator.ts';
import { publicUrl } from '../config.ts';
import { requestedToolsets } from '../core/directory.ts';
import { type ErrorCode, GatewayError, toErrorBody } from '../core/errors.ts';
import { SCOPES } from '../core/pipeline.ts';
import { newId } from '../core/secrets.ts';
import type { Gateway } from '../gateway.ts';
import { McpFactory } from '../mcp/server.ts';

/** Room for a schema or a hundred records, and an end for everything else. */
const MAX_MESSAGE = 4 * 1_048_576;

const limitBody = (maxSize: number) =>
  bodyLimit({
    maxSize,
    onError: c => {
      const message = `The request is larger than ${maxSize / 1_048_576} MiB.`;
      return c.json(
        { error: toErrorBody(new GatewayError('invalid_arguments', message), newId('req')) },
        413,
      );
    },
  });

const STATUS: Partial<Record<ErrorCode, ContentfulStatusCode>> = {
  invalid_arguments: 400,
  denied: 403,
  insufficient_scope: 403,
  not_found_or_denied: 404,
  conflict: 409,
  change_expired: 409,
  precondition_failed: 412,
  rate_limited: 429,
  kafka_unavailable: 503,
};

const CONTENT_SECURITY_POLICY = [
  "default-src 'none'",
  "script-src 'self'",
  "style-src 'self'",
  "font-src 'self'",
  "img-src 'self' data:",
  "connect-src 'self'",
  "base-uri 'none'",
  "form-action 'self'",
  "frame-ancestors 'none'",
].join('; ');

export interface HttpApp {
  fetch: Hono['fetch'];
  mcp: McpHttpHandler;
}

export function createApp(gateway: Gateway, consoleDir?: string): HttpApp {
  const { config, directory, log } = gateway;
  const url = new URL(publicUrl(config));
  const app = new Hono();
  const authenticator = new Authenticator(gateway);
  const servers = new McpFactory(gateway);
  const failures = new AttemptLimiter(30, 60_000);
  const { oidc } = config.auth;
  const metadataUrl = oidc ? getOAuthProtectedResourceMetadataUrl(authenticator.resource) : undefined;

  const mcp = createMcpHandler(
    ({ era, authInfo, requestInfo }) => {
      const caller = callerOf(authInfo!);
      // The address can ask for other tools than usual. What is allowed does not depend on it.
      const toolsets = requestInfo && requestedToolsets(new URL(requestInfo.url));
      if (toolsets) caller.principal = { ...caller.principal, toolsets };
      return servers.create(caller, era, requestInfo?.headers.get('user-agent') ?? null);
    },
    {
      onerror: error => log({ level: 'info', event: 'mcp_rejected', cause: error.message }),
      logger: { warn: message => log({ level: 'info', event: 'mcp', message: String(message) }) },
    },
  );
  // Clients that listen learn at once that their tools changed.
  directory.onChange(() => mcp.notify.toolsChanged());

  const address = (c: Context): string => {
    try {
      return getConnInfo(c).remote.address ?? 'unknown';
    } catch {
      return 'unknown';
    }
  };

  app.onError((error, c) => {
    const id = newId('req');
    if (error instanceof z.ZodError) {
      return c.json(
        { error: { code: 'invalid_arguments', message: z.prettifyError(error), request_id: id } },
        400,
      );
    }
    const body = toErrorBody(error, id);
    if (!(error instanceof GatewayError)) {
      log({ level: 'error', event: 'request_failed', request_id: id, path: c.req.path, cause: error.stack });
    }
    if (body.retry_after_ms) c.header('retry-after', String(Math.ceil(body.retry_after_ms / 1_000)));
    return c.json({ error: body }, STATUS[body.code] ?? (body.code === 'internal' ? 500 : 502));
  });

  app.use(async (c, next) => {
    await next();
    const { headers } = c.res;
    headers.set('x-content-type-options', 'nosniff');
    headers.set('referrer-policy', 'no-referrer');
    headers.set('cross-origin-opener-policy', 'same-origin');
    headers.set('cross-origin-resource-policy', 'same-origin');
    headers.set('content-security-policy', CONTENT_SECURITY_POLICY);
    if (url.protocol === 'https:') headers.set('strict-transport-security', 'max-age=31536000');
  });

  app.get('/healthz', c => c.json({ status: 'ok' }));

  // A page on the internet can make a browser call a local address under another name.
  const hosts = [url.hostname, 'localhost', '127.0.0.1', '[::1]'];
  app.use(async (c, next) => hostHeaderValidationResponse(c.req.raw, hosts) ?? (await next()));

  const origins = new Set([url.origin, ...config.server.allowed_origins.map(o => new URL(o).origin)]);
  const checkOrigin = (c: Context): Response | undefined => {
    const origin = c.req.header('origin');
    return origin === undefined || origins.has(origin)
      ? undefined
      : c.json(
          { jsonrpc: '2.0', id: null, error: { code: -32000, message: 'This origin is not allowed.' } },
          403,
        );
  };

  app.use('/mcp', async (c, next) => checkOrigin(c) ?? (await next()));
  app.use(
    '/mcp',
    cors({
      origin: [...origins],
      allowMethods: ['POST'],
      allowHeaders: [
        'authorization',
        'content-type',
        'accept',
        'mcp-protocol-version',
        'mcp-method',
        'mcp-name',
      ],
      exposeHeaders: ['www-authenticate', 'mcp-protocol-version'],
    }),
  );

  app.use('/mcp', limitBody(MAX_MESSAGE));
  app.all('/mcp', async c => {
    if (c.req.method !== 'POST') {
      return c.json(
        { jsonrpc: '2.0', id: null, error: { code: -32000, message: 'Method not allowed.' } },
        405,
        {
          allow: 'POST',
        },
      );
    }
    requestedToolsets(new URL(c.req.url));
    const from = address(c);
    const wait = failures.blocked(from);
    if (wait) return c.json({ error: 'too_many_requests' }, 429, { 'retry-after': String(wait) });
    try {
      const authInfo = await verifyBearerToken(c.req.header('authorization'), {
        verifier: authenticator,
        expectedResource: authenticator.resource,
        ...(metadataUrl ? { resourceMetadataUrl: metadataUrl } : {}),
      });
      return await mcp.fetch(c.req.raw, { authInfo });
    } catch (error) {
      if (c.req.header('authorization')) failures.failed(from);
      return bearerAuthChallengeResponse(error, {
        ...(metadataUrl ? { resourceMetadataUrl: metadataUrl, requiredScopes: ['kafka:read'] } : {}),
      });
    }
  });

  if (oidc && metadataUrl) {
    app.get(new URL(metadataUrl).pathname, c =>
      c.json(
        {
          resource: authenticator.resource.href,
          authorization_servers: [oidc.issuer],
          scopes_supported: SCOPES,
          bearer_methods_supported: ['header'],
          resource_name: 'Kafka MCP',
        },
        200,
        { 'access-control-allow-origin': '*' },
      ),
    );
  }

  app.use('/api/*', async (c, next) => {
    const refused = c.req.method === 'GET' ? undefined : checkOrigin(c);
    if (refused) return refused;
    c.header('cache-control', 'no-store');
    return await next();
  });
  app.use('/api/*', limitBody(1_048_576));
  app.route('/api', adminApi(gateway, address));
  app.all('/api/*', c =>
    c.json({ error: { code: 'not_found_or_denied', message: 'There is no such address.' } }, 404),
  );

  if (consoleDir) {
    const page = readFileSync(join(consoleDir, 'index.html'), 'utf8');
    app.use(
      '/assets/*',
      serveStatic({
        root: consoleDir,
        onFound: (_path, c) => c.header('cache-control', 'public, max-age=31536000, immutable'),
      }),
    );
    app.get('/favicon.svg', serveStatic({ root: consoleDir }));
    app.get('/assets/*', c => c.text('Not found', 404));
    // Every other address is a page of the console.
    app.get('*', c => c.html(page, 200, { 'cache-control': 'no-cache' }));
  }

  return { fetch: app.fetch, mcp };
}
