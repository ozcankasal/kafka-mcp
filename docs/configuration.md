# Configuration

**On this page:** [Clusters](#clusters) · [Kafka principals](#kafka-principals) · [Server](#server) · [OAuth](#sign-in-with-oauth) · [Limits](#limits) · [Assistant](#assistant) · [Production](#run-it-in-production)

One YAML file describes the gateway and its clusters. Start with the smallest one that works:

```yaml
clusters:
  - id: local
    name: Local
    bootstrap: [localhost:9092]
    identities:
      reader: {}
```

```bash
kafka-mcp check --config kafka-mcp.yaml    # says what is wrong, without starting
kafka-mcp serve --config kafka-mcp.yaml
```

From a clone, that is `npm install && npm run build` once, and then `node dist/main.js serve --config kafka-mcp.yaml`. A complete example is [deploy/dev/kafka-mcp.yaml](../deploy/dev/kafka-mcp.yaml).

- `${NAME}` and `${NAME:-default}` read environment variables, in any value.
- Paths are relative to the file.
- Secrets are never written into the file itself. Every setting that ends in `_file` names a file with the secret in it.
- A setting that does not exist is an error, so a typo is noticed.

Until somebody has signed in, the gateway prints a sign-in link for the user `admin` at every start, valid once, for 24 hours. Only the newest one works. When you lose access: stop the gateway and run `kafka-mcp invite admin`.

## Clusters

```yaml
clusters:
  - id: orders-prod                 # appears in every call, so keep it short
    name: Orders, production
    environment: production         # development, staging or production. Shown in the console
    bootstrap: [kafka-1:9093, kafka-2:9093]
    read_only: false                # true switches off every change
    risky_changes: approval         # or confirm
    tls:
      ca_file: ca.crt
    identities:
      reader:
        principal: User:mcp-reader
        cert_file: reader.crt       # mutual TLS
        key_file: reader.key
      operator:
        principal: User:mcp-operator
        sasl:                       # or SASL
          mechanism: SCRAM-SHA-512  # SCRAM-SHA-256, PLAIN
          username: mcp-operator
          password_file: operator.password
      admin: { principal: "User:mcp-admin", cert_file: admin.crt, key_file: admin.key }
    protected_principals: ["User:platform-admin"]
    connect:
      url: https://connect:8083
      tls: { ca_file: ca.crt }
      username: gateway
      password_file: connect.password
      allowed_plugins: [org.apache.kafka.connect.file.FileStreamSinkConnector]
    schema_registry:
      url: https://schema-registry:8081
      tls: { ca_file: ca.crt }
```

| Setting | Why it is there |
| :-- | :-- |
| `risky_changes` | `approval`: deleting data, moving offsets, ACLs and the like need a second person, whatever a role says. `confirm`: your own yes is enough. Meant for a cluster that only you use. |
| `identities.*.principal` | The Kafka principal behind each identity. Nobody can change its ACLs or credentials through the gateway. Delegation tokens need the one of `admin`. |
| `protected_principals` | More principals that the ACL and credential tools must never touch, for example your super user. |
| `connect.allowed_plugins` | Connectors run code and reach other systems. Only classes listed here can be created. The list is empty at first. |
| `connect.visible_config_keys` | Settings of connectors are hidden unless they are known to be harmless. Name more of them here. |

Connection details never come from a call. An agent can choose a cluster by its `id`, and nothing else.

## Kafka principals

The gateway signs in to Kafka as up to three principals, so that Kafka itself stops what the gateway should not do:

| Identity | Does | Without it |
| :-- | :-- | :-- |
| `reader` | Every read. It cannot change anything, and cannot even join a group, so it never moves an offset. | Required |
| `operator` | Topics, records, groups and transactions | Those changes are not available |
| `admin` | ACLs, credentials, quotas, partitions, broker settings, features and nodes. It can neither read nor write a record. | Those changes are not available |

For a gateway that only looks, configure `reader` alone.

These ACLs are enough for everything. Leave out what you do not need. The gateway explains which right is missing when Kafka refuses something.

**reader**

| Resource | Operations |
| :-- | :-- |
| Cluster `kafka-cluster` | Describe, DescribeConfigs |
| Topic `*` | Describe, DescribeConfigs, Read |
| Group `*` | Describe, DescribeConfigs |
| TransactionalId `*` | Describe |
| User `*` | DescribeTokens |
| Topics that start with `__` or `_connect-`, and `_schemas` | **Deny** Read |

**operator**: everything of the reader, and

| Resource | Operations |
| :-- | :-- |
| Topic `*` | Create, Delete, Alter, AlterConfigs, Write |
| Group `*` | Read, Delete, AlterConfigs |
| TransactionalId `*` | Write |
| Topics that start with `__` or `_connect-`, and `_schemas` | **Deny** Write, Delete, Alter, AlterConfigs |

**admin**

| Resource | Operations |
| :-- | :-- |
| Cluster `kafka-cluster` | Alter, AlterConfigs, Describe, DescribeConfigs |
| Topic `*` | Describe, DescribeConfigs, Alter, AlterConfigs |
| Group `*` | Describe, DescribeConfigs, AlterConfigs |
| User `*` | CreateTokens, DescribeTokens |
| User: your super users, brokers, and the gateway itself | **Deny** CreateTokens |

As commands, for the reader:

```bash
acls() { kafka-acls.sh --bootstrap-server kafka-1:9093 --command-config admin.properties --add "$@"; }

acls --allow-principal User:mcp-reader --cluster --operation Describe --operation DescribeConfigs
acls --allow-principal User:mcp-reader --topic '*' --operation Describe --operation DescribeConfigs --operation Read
acls --allow-principal User:mcp-reader --group '*' --operation Describe --operation DescribeConfigs
acls --allow-principal User:mcp-reader --transactional-id '*' --operation Describe
acls --deny-principal User:mcp-reader --topic __ --resource-pattern-type prefixed --operation Read
```

The same list as code, for all three, is in [deploy/dev/acls.ts](../deploy/dev/acls.ts). The tests run with exactly these rights.

You can also use narrower ACLs, such as `orders.` instead of `*`. The gateway then sees only those topics.

## Server

```yaml
server:
  host: 127.0.0.1
  port: 8700
  public_url: https://kafka-mcp.example.com
  data_dir: /var/lib/kafka-mcp
  secret_file: /run/secrets/kafka-mcp
  tls: { cert_file: tls.crt, key_file: tls.key }
```

| Setting | Default | |
| :-- | :-- | :-- |
| `host`, `port` | `127.0.0.1`, `8700` | |
| `public_url` | `http://localhost:8700` | The address that people and clients use. Requests under any other name are refused, and OAuth tokens have to be made for it. |
| `tls` | | Certificate of the gateway itself. |
| `allow_insecure_http` | `false` | The gateway refuses to listen beyond this machine without TLS. Set it to `true` when a proxy in front terminates TLS. |
| `allowed_origins` | | Origins of web pages that may call `/mcp` from a browser. |
| `data_dir` | `.local/data` | The SQLite database: people, roles, requests, audit log. |
| `secret_file` | generated in `data_dir` | At least 32 random characters, for example from `openssl rand -base64 48`. It protects the audit log, the hashes of masked values and sealed passwords. |

## Sign in with OAuth

MCP clients can use access tokens of your identity provider instead of tokens from the console:

```yaml
auth:
  oidc:
    issuer: https://login.example.com/realms/work
    roles_claim: kafka_roles       # optional
```

- The access token must be a signed JWT, and its audience must be `<public_url>/mcp`. A token that was made for another service is refused, even from the same issuer.
- Scopes: `kafka:read` for reads, `kafka:write` for changes to topics, records and groups, `kafka:admin` for everything. Each one includes those before it. The roles decide on top of that.
- With `roles_claim`, the provider decides who has which role, by the names of roles that exist in the gateway. Without it, people get their roles in the console after their first call, and can do nothing until then.
- The console itself signs people in with a password that they choose through a link.

## Limits

```yaml
limits:
  requests_per_minute: 120      # per person or agent
  concurrent_requests: 8        # per person or agent
  max_records: 500              # per answer. A role can lower it
  max_bytes: 1048576            # per answer
  change_ttl_minutes: 60        # how long a request can be approved and used
```

## Assistant

See [Assistant](assistant.md).

## Run it in production

```bash
docker build -t kafka-mcp .

docker run -d --name kafka-mcp \
  --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1:8700:8700 \
  -v kafka-mcp-data:/data \
  -v /etc/kafka-mcp:/etc/kafka-mcp:ro \
  kafka-mcp
```

The image reads `/etc/kafka-mcp/kafka-mcp.yaml`. For the container, set `server.host: 0.0.0.0` and `server.data_dir: /data`, and either `server.tls` or, behind a proxy, `server.allow_insecure_http: true`. It runs as the user `node` (1000), who must be able to read the files.

### Behind a proxy

A proxy that gets its own certificate is the shortest way to HTTPS. With [Caddy](https://caddyserver.com), this is the whole `Caddyfile`:

```
kafka-mcp.example.com {
  reverse_proxy 127.0.0.1:8700
}
```

And in `kafka-mcp.yaml`, for a gateway in a container:

```yaml
server:
  host: 0.0.0.0
  public_url: https://kafka-mcp.example.com
  allow_insecure_http: true     # the proxy terminates TLS
  data_dir: /data
```

Publish the port of the gateway on `127.0.0.1` only, as above, so that nobody gets around the proxy. Another proxy has to pass on the `Host` header, because the gateway refuses other names than `public_url`, and must not buffer: answers of `/mcp` and the live view of the console are event streams.

### Before others rely on it

- **Keep the secret apart from the data.** Set `secret_file` to a file outside `data_dir`, and do not put both into the same backup. Whoever has both can rewrite the audit log without a trace. [Why](security-model.md#the-audit-log).
- **Collect the log.** The gateway writes JSON lines to standard error, with the newest hash of the audit log in them. Together with a log server that nobody can edit, a shortened or replaced audit log is noticed.
- **Run one instance.** State is in SQLite, and two gateways on one database are not supported.
- **Back up** `data_dir` while the gateway is stopped, or with `sqlite3 <file> ".backup <copy>"`.
- `GET /healthz` answers 200 while the gateway runs. It does not check Kafka, so an outage of Kafka does not restart the gateway that you need to look at it.
