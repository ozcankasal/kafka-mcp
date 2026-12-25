import { channel } from 'node:diagnostics_channel';
import { readFileSync } from 'node:fs';
import {
  type API,
  Base,
  type BaseOptions,
  type Broker,
  type Callback,
  type Connection,
  FindCoordinatorKeyTypes,
  kGetApi,
  kGetBootstrapConnection,
  kGetConnection,
  ResponseError,
} from '@platformatic/kafka';
import { GatewayError } from '../core/errors.ts';
import { isConnectionProblem, isSafeToResend, toGatewayError } from './protocol-errors.ts';

export interface TlsFiles {
  caFile?: string | undefined;
  certFile?: string | undefined;
  keyFile?: string | undefined;
  serverName?: string | undefined;
}

export interface KafkaIdentityOptions {
  bootstrap: string[];
  tls?: TlsFiles | undefined;
  sasl?:
    | { mechanism: 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512'; username: string; password: string }
    | undefined;
}

export interface MetadataPartition {
  partitionIndex: number;
  errorCode: number;
  leaderId: number;
  leaderEpoch: number;
  replicaNodes: number[];
  isrNodes: number[];
  offlineReplicas: number[];
}

export interface MetadataTopic {
  name: string;
  topicId: string;
  isInternal: boolean;
  errorCode: number;
  partitions: MetadataPartition[];
}

export interface Metadata {
  clusterId: string;
  controllerId: number;
  brokers: { nodeId: number; host: string; port: number; rack: string | null }[];
  topics: MetadataTopic[];
}

interface CallOptions {
  /** Broker to ask, or how to find it, which is done again before each attempt. Any broker when omitted. */
  node?: number | (() => Promise<number>) | undefined;
  /** Describes the call in error messages, for example "deleting topic orders". */
  operation: string;
  /** Returns the parsed response even when some entries carry error codes. */
  partial?: boolean;
  /** The broker recognises a repeated request, so a change may be sent again after a lost connection. */
  repeatable?: boolean;
}

const REQUEST_TIMEOUT = 15_000;
const CONNECT_TIMEOUT = 5_000;
const MAX_ATTEMPTS = 4;

/** Announces every protocol call, for tracing and for the coverage check of the tests. */
export const kafkaCalls = channel('kafka-mcp:kafka-call');

/**
 * One authenticated connection pool to one cluster under one Kafka identity.
 *
 * Calls go straight to the protocol modules of the client library. Its high-level Admin
 * class deduplicates concurrent mutations, hides non-classic groups and cannot validate
 * topic creation, none of which is acceptable for an administration gateway.
 */
export class KafkaClient {
  readonly mutating: boolean;
  readonly #base: Base;
  #brokers = new Map<number, Broker>();
  #versions: Promise<Map<number, number>> | undefined;

  constructor(clientId: string, identity: KafkaIdentityOptions, mutating: boolean) {
    this.mutating = mutating;
    const options: BaseOptions = {
      clientId,
      bootstrapBrokers: identity.bootstrap,
      retries: 0,
      timeout: REQUEST_TIMEOUT,
      requestTimeout: REQUEST_TIMEOUT,
      connectTimeout: CONNECT_TIMEOUT,
      connectionsMaxIdle: 60_000,
      // Later versions of AddPartitionsToTxn (24) are for brokers and need ClusterAction. Later versions of
      // ShareFetch (78) and ShareAcknowledge (79) take other arguments, and add nothing that is used here.
      apiVersions: { 24: 3, 78: 1, 79: 1 },
    };
    if (identity.tls) {
      const { caFile, certFile, keyFile, serverName } = identity.tls;
      options.tls = {
        minVersion: 'TLSv1.2',
        rejectUnauthorized: true,
        ...(caFile ? { ca: readFileSync(caFile) } : {}),
        ...(certFile ? { cert: readFileSync(certFile) } : {}),
        ...(keyFile ? { key: readFileSync(keyFile) } : {}),
      };
      options.tlsServerName = serverName ?? true;
    }
    if (identity.sasl) options.sasl = identity.sasl;
    this.#base = new Base(options);
  }

  get options(): { clientId: string } {
    return { clientId: this.#base.clientId };
  }

  close(): Promise<void> {
    return this.#base.close();
  }

  /** Calls a protocol API: by name in the newest version both sides support, or one given version of it. */
  call<T>(api: string, args: unknown[], options: CallOptions): Promise<T>;
  call<A extends any[], R>(api: API<A, R>, args: NoInfer<A>, options: CallOptions): Promise<R>;
  async call(api: string | API<any[], any>, args: unknown[], options: CallOptions): Promise<unknown> {
    let lastError: unknown;
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      if (attempt > 0) await new Promise(resolve => setTimeout(resolve, 150 * 2 ** attempt));
      let sent = false;
      try {
        const node = typeof options.node === 'function' ? await options.node() : options.node;
        const connection = await this.#connect(node, attempt);
        const resolved = typeof api === 'string' ? await this.#resolve(api) : api;
        sent = true;
        if (kafkaCalls.hasSubscribers) {
          kafkaCalls.publish({ key: resolved.key, version: resolved.version, operation: options.operation });
        }
        return await resolved.async(connection, ...args);
      } catch (error) {
        lastError = error;
        const again = isSafeToResend(error) && attempt < MAX_ATTEMPTS - 1;
        if (options.partial && error instanceof ResponseError && error.response) {
          // Another broker can only give another answer when it is looked up again.
          if (!(again && typeof options.node === 'function')) return error.response;
        }
        if (again) {
          this.#brokers.clear();
          continue;
        }
        if (isConnectionProblem(error)) {
          this.#brokers.clear();
          if (!sent || !this.mutating || options.repeatable) continue;
          // The request may have been executed. Sending it again could apply it twice.
          throw new GatewayError(
            'outcome_unknown',
            `The connection was lost while ${options.operation}. The change may or may not have been applied.`,
            { cause: error, next: { hint: 'Read the current state before trying again.' } },
          );
        }
        break;
      }
    }
    throw toGatewayError(lastError, options.operation);
  }

  /** What one broker knows about the cluster: the given one, or any. */
  async metadata(topics: string[] | null = [], node?: number): Promise<Metadata> {
    const response = await this.call<{
      clusterId: string | null;
      controllerId: number;
      brokers: Metadata['brokers'];
      topics: (Omit<MetadataTopic, 'name'> & { name: string | null })[];
    }>('Metadata', [topics, false, false], { node, operation: 'reading cluster metadata', partial: true });
    this.#brokers = new Map(response.brokers.map(b => [b.nodeId, { host: b.host, port: b.port }]));
    return {
      clusterId: response.clusterId ?? '',
      controllerId: response.controllerId,
      brokers: response.brokers.map(({ nodeId, host, port, rack }) => ({ nodeId, host, port, rack })),
      topics: response.topics.map(t => ({ ...t, name: t.name ?? '' })),
    };
  }

  async brokerIds(): Promise<number[]> {
    return (await this.metadata()).brokers.map(b => b.nodeId).sort((a, b) => a - b);
  }

  /** Whether the brokers understand this version of an API. */
  async supports(key: number, version: number): Promise<boolean> {
    this.#versions ??= this.call<{ apiKeys: { apiKey: number; maxVersion: number }[] }>(
      'ApiVersions',
      ['kafka-mcp', '1.0'],
      { operation: 'reading supported APIs' },
    ).then(({ apiKeys }) => new Map(apiKeys.map(a => [a.apiKey, a.maxVersion])));
    const versions = this.#versions;
    try {
      return ((await versions).get(key) ?? -1) >= version;
    } catch (error) {
      this.#versions = undefined;
      throw error;
    }
  }

  coordinators(type: keyof typeof FindCoordinatorKeyTypes, keys: string[]): Promise<Map<number, string[]>> {
    return this.call<{ coordinators: { key: string; nodeId: number }[] }>(
      'FindCoordinator',
      [FindCoordinatorKeyTypes[type], keys],
      { operation: 'finding the coordinator' },
    ).then(({ coordinators }) => {
      const byNode = new Map<number, string[]>();
      for (const { key, nodeId } of coordinators) byNode.set(nodeId, [...(byNode.get(nodeId) ?? []), key]);
      return byNode;
    });
  }

  async coordinator(type: keyof typeof FindCoordinatorKeyTypes, key: string): Promise<number> {
    const [node] = (await this.coordinators(type, [key])).keys();
    if (node === undefined)
      throw new GatewayError('kafka_unavailable', 'No coordinator is available.', { retryable: true });
    return node;
  }

  /** For calls that only the coordinator answers. It moves when a broker stops or comes back. */
  coordinatorOf(type: keyof typeof FindCoordinatorKeyTypes, key: string): () => Promise<number> {
    return () => this.coordinator(type, key);
  }

  async #connect(node: number | undefined, attempt: number): Promise<Connection> {
    if (node === undefined) {
      return await promisify<Connection>(cb => this.#base[kGetBootstrapConnection](cb, attempt));
    }
    if (!this.#brokers.has(node)) await this.metadata();
    const broker = this.#brokers.get(node);
    if (!broker) {
      throw new GatewayError('kafka_unavailable', `Broker ${node} is not available.`, { retryable: true });
    }
    return await promisify<Connection>(cb => this.#base[kGetConnection](broker, cb));
  }

  #resolve(name: string): Promise<API<any[], any>> {
    return promisify(cb => this.#base[kGetApi](name, cb as Callback<API<any[], any>>));
  }
}

function promisify<T>(run: (callback: Callback<T>) => void): Promise<T> {
  return new Promise((resolve, reject) => {
    run((error, value) => (error ? reject(error) : resolve(value as T)));
  });
}
