import { readFileSync } from 'node:fs';
import type { ClusterConfig, Config } from '../config.ts';
import { GatewayError } from '../core/errors.ts';
import { RestClient } from '../external/rest.ts';
import { KafkaClient, type KafkaIdentityOptions } from './client.ts';

export type IdentityName = 'reader' | 'operator' | 'admin';

function identityOptions(cluster: ClusterConfig, name: IdentityName): KafkaIdentityOptions {
  const identity = cluster.identities[name];
  if (!identity) {
    throw new GatewayError(
      'unsupported',
      `Cluster "${cluster.id}" has no ${name} identity configured, so the gateway cannot make this change.`,
    );
  }
  const options: KafkaIdentityOptions = { bootstrap: cluster.bootstrap };
  if (cluster.tls || identity.cert_file) {
    options.tls = {
      caFile: cluster.tls?.ca_file,
      certFile: identity.cert_file ?? cluster.tls?.cert_file,
      keyFile: identity.key_file ?? cluster.tls?.key_file,
      serverName: cluster.tls?.server_name,
    };
  }
  if (identity.sasl) {
    const { mechanism, username, password_file } = identity.sasl;
    options.sasl = { mechanism, username, password: readFileSync(password_file, 'utf8').trim() };
  }
  return options;
}

/** Connections per cluster and identity, opened on first use. One broken cluster never affects another. */
export class ClusterPool {
  readonly #clusters: Map<string, ClusterConfig>;
  readonly #kafka = new Map<string, KafkaClient>();
  readonly #rest = new Map<string, RestClient>();

  constructor(config: Config) {
    this.#clusters = new Map(config.clusters.map(c => [c.id, c]));
  }

  get clusters(): ClusterConfig[] {
    return [...this.#clusters.values()];
  }

  cluster(id: string): ClusterConfig | undefined {
    return this.#clusters.get(id);
  }

  kafka(cluster: ClusterConfig, identity: IdentityName): KafkaClient {
    const key = `${cluster.id}/${identity}`;
    let client = this.#kafka.get(key);
    if (!client) {
      client = this.open(cluster, identity);
      this.#kafka.set(key, client);
    }
    return client;
  }

  /** A connection outside the pool. The caller closes it. */
  open(cluster: ClusterConfig, identity: IdentityName): KafkaClient {
    return new KafkaClient(
      `kafka-mcp-${identity}`,
      identityOptions(cluster, identity),
      identity !== 'reader',
    );
  }

  rest(cluster: ClusterConfig, service: 'connect' | 'schema_registry'): RestClient {
    const config = cluster[service];
    const label = service === 'connect' ? 'Kafka Connect' : 'Schema Registry';
    if (!config) throw new GatewayError('unsupported', `Cluster "${cluster.id}" has no ${label} configured.`);
    const key = `${cluster.id}/${service}`;
    let client = this.#rest.get(key);
    if (!client) {
      client = new RestClient(label, config);
      this.#rest.set(key, client);
    }
    return client;
  }

  async close(): Promise<void> {
    for (const client of this.#rest.values()) client.close();
    await Promise.allSettled([...this.#kafka.values()].map(c => c.close()));
  }
}
