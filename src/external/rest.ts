import { channel } from 'node:diagnostics_channel';
import { readFileSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { Agent, request as httpsRequest } from 'node:https';
import { setTimeout as sleep } from 'node:timers/promises';
import type { UpstreamConfig } from '../config.ts';
import { GatewayError } from '../core/errors.ts';

/** Announces every request, for tracing and for the coverage check of the tests. */
export const restCalls = channel('kafka-mcp:rest-call');

const TIMEOUT = 15_000;
const MAX_BODY = 10 * 1_048_576;

export interface RestResponse<T> {
  status: number;
  body: T;
}

export type Query = Record<string, string | string[] | boolean | number | undefined>;

/** The part of a REST client that cannot change anything. */
export class RestReader {
  readonly #client: RestClient;

  constructor(client: RestClient) {
    this.#client = client;
  }

  get<T>(path: string[], query: Query = {}): Promise<T> {
    return this.#client.send<T>('GET', path, { query }).then(r => r.body);
  }

  /** Like get, but undefined when there is no such thing. */
  find<T>(path: string[], query: Query = {}): Promise<T | undefined> {
    return this.#client
      .send<T>('GET', path, { query, accept: [404] })
      .then(r => (r.status === 404 ? undefined : r.body));
  }

  /** Endpoints that need a body but only check or look something up. */
  check<T>(path: string[], body: unknown, query: Query = {}): Promise<T | undefined> {
    const validates = path[0] === 'connector-plugins' && path.at(-1) === 'validate';
    const compares = path[0] === 'compatibility' || (path[0] === 'subjects' && path.length === 2);
    if (!validates && !compares) throw new Error(`${path.join('/')} is not a checking endpoint`);
    return this.#client
      .send<T>(validates ? 'PUT' : 'POST', path, { query, body, accept: [404] })
      .then(r => (r.status === 404 ? undefined : r.body));
  }
}

/**
 * JSON client for Kafka Connect and Schema Registry. The origin comes from the
 * configuration file only, paths are always encoded, and redirects are never followed,
 * so no caller can point the gateway at another host.
 */
export class RestClient {
  readonly #name: string;
  readonly #origin: URL;
  readonly #agent: Agent | undefined;
  readonly #headers: Record<string, string>;

  constructor(name: string, config: UpstreamConfig) {
    this.#name = name;
    this.#origin = new URL(config.url);
    const { ca_file, cert_file, key_file, server_name } = config.tls;
    this.#agent =
      this.#origin.protocol === 'https:'
        ? new Agent({
            keepAlive: true,
            minVersion: 'TLSv1.2',
            ...(ca_file ? { ca: readFileSync(ca_file) } : {}),
            ...(cert_file ? { cert: readFileSync(cert_file) } : {}),
            ...(key_file ? { key: readFileSync(key_file) } : {}),
            ...(server_name ? { servername: server_name } : {}),
          })
        : undefined;
    this.#headers = { accept: 'application/json' };
    if (config.username && config.password_file) {
      const password = readFileSync(config.password_file, 'utf8').trim();
      this.#headers.authorization = `Basic ${Buffer.from(`${config.username}:${password}`).toString('base64')}`;
    }
  }

  close(): void {
    this.#agent?.destroy();
  }

  async send<T>(
    method: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE',
    path: string[],
    options: {
      query?: Query;
      body?: unknown;
      /** Status codes returned to the caller instead of thrown. */
      accept?: number[];
    } = {},
    attempt = 1,
  ): Promise<RestResponse<T>> {
    // URLs resolve dot segments even when they are encoded, so a name like this would leave its directory.
    if (path.some(segment => segment === '.' || segment === '..' || segment === '')) {
      throw new GatewayError('invalid_arguments', `${this.#name} has no such name.`);
    }
    const url = new URL(this.#origin);
    url.pathname = `${this.#origin.pathname.replace(/\/$/, '')}/${path.map(encodeURIComponent).join('/')}`;
    for (const [name, value] of Object.entries(options.query ?? {})) {
      for (const item of [value].flat()) if (item !== undefined) url.searchParams.append(name, String(item));
    }
    if (restCalls.hasSubscribers)
      restCalls.publish({ service: this.#name, method, path: `/${path.join('/')}` });
    const { status, text } = await this.#exchange(method, url, options.body);
    // Workers of Connect answer like this, with 409 or 500, while they share out the work again.
    const settling = (status === 409 || status === 500) && /rebalance/i.test(text);
    if (settling && method === 'GET' && attempt < 3) {
      await sleep(1_000);
      return this.send(method, path, options, attempt + 1);
    }
    let body: unknown = null;
    try {
      body = text ? JSON.parse(text) : null;
    } catch {
      throw new GatewayError('upstream_error', `${this.#name} answered with something that is not JSON.`);
    }
    if (status >= 200 && status < 300) return { status, body: body as T };
    if (options.accept?.includes(status)) return { status, body: body as T };
    const message = (body as { message?: unknown } | null)?.message;
    const detail = typeof message === 'string' ? message.slice(0, 500) : `HTTP ${status}`;
    if (status === 404) throw new GatewayError('not_found_or_denied', `${this.#name}: ${detail}`);
    if (status === 409 || settling) {
      throw new GatewayError('conflict', `${this.#name}: ${detail}`, {
        retryable: true,
        retryAfterMs: 2_000,
      });
    }
    throw new GatewayError('upstream_error', `${this.#name} refused the request: ${detail}`, {
      details: { http_status: status },
    });
  }

  #exchange(method: string, url: URL, body: unknown): Promise<{ status: number; text: string }> {
    const changes = method !== 'GET';
    const payload = body === undefined ? undefined : JSON.stringify(body);
    return new Promise((resolve, reject) => {
      const send = url.protocol === 'https:' ? httpsRequest : httpRequest;
      let connected = false;
      const failure = (error: Error) => {
        // Before a connection exists nothing can have happened, afterwards it may have.
        const unknown = changes && connected;
        reject(
          new GatewayError(
            unknown ? 'outcome_unknown' : 'upstream_error',
            unknown
              ? `The connection to ${this.#name} was lost. The change may or may not have been applied.`
              : `${this.#name} could not be reached.`,
            { cause: error, retryable: !unknown },
          ),
        );
      };
      const request = send(
        url,
        {
          method,
          ...(this.#agent ? { agent: this.#agent } : {}),
          signal: AbortSignal.timeout(TIMEOUT),
          headers: {
            ...this.#headers,
            ...(payload === undefined
              ? {}
              : { 'content-type': 'application/json', 'content-length': Buffer.byteLength(payload) }),
          },
        },
        response => {
          const chunks: Buffer[] = [];
          let size = 0;
          response.on('data', (chunk: Buffer) => {
            size += chunk.length;
            if (size > MAX_BODY) response.destroy(new Error('Response too large.'));
            else chunks.push(chunk);
          });
          response.on('error', failure);
          response.on('end', () => {
            resolve({ status: response.statusCode ?? 0, text: Buffer.concat(chunks).toString('utf8') });
          });
        },
      );
      request.on('socket', socket => {
        if (!socket.connecting) connected = true;
        else socket.once(url.protocol === 'https:' ? 'secureConnect' : 'connect', () => (connected = true));
      });
      request.on('error', failure);
      request.end(payload);
    });
  }
}
