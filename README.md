<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/banner-dark.png">
  <img alt="Kafka MCP. Let AI agents work with Apache Kafka, without handing them the keys." src="docs/images/banner-light.png">
</picture>

<br><br>

[![CI](https://github.com/ozcankasal/kafka-mcp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ozcankasal/kafka-mcp/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-1e40bf)](LICENSE)
[![Apache Kafka 4.4](https://img.shields.io/badge/Apache%20Kafka-4.4-17201a)](docs/reference/kafka-coverage.md)
[![MCP 2026-07-28](https://img.shields.io/badge/MCP-2026--07--28-17201a)](docs/architecture.md#mcp)
[![61 operations](https://img.shields.io/badge/operations-61-17201a)](docs/reference/README.md)
[![Node 24.6 or later](https://img.shields.io/badge/node-%E2%89%A5%2024.6-17201a)](CONTRIBUTING.md#set-up)

[Quick start](#quick-start) · [Usage reference](docs/reference/README.md) · [Connect a client](docs/clients.md) · [Security model](docs/security-model.md) · [Documentation](#documentation)

</div>

**Kafka MCP** is a self-hosted [Model Context Protocol](https://modelcontextprotocol.io) gateway for Apache Kafka, with an admin console. It gives Claude, Cursor, VS Code or your own assistant 61 Kafka operations. You decide who may use which of them, on which topics, and which changes wait for a second person.

![Deniz asks the assistant to keep a topic for three days. Aylin sees what would be lost and approves it. Then the change runs.](docs/images/approval.gif)

## Highlights

- **Granular permissions.** Rules per person and agent, down to one action on one topic. An agent can never do more than the person who answers for it.
- **Approvals bound to facts.** The approver sees what changes, what is lost and what the agent did before. An approval covers exactly one call, once, and lapses when the cluster has changed.
- **Data protection.** Emails, phone numbers, payment cards, bank accounts and the fields you name are masked before a record leaves the gateway.
- **Verifiable audit log.** Every call, refusal and approval is recorded in a hash chain that the console can check.
- **Broad Kafka coverage.** Topics, records, all four group types, partitions, transactions, ACLs, SCRAM, quotas, KRaft, Connect and Schema Registry. [Every Kafka API is listed](docs/reference/kafka-coverage.md), including what is left out and why.
- **Secure by default.** Mutual TLS or SCRAM to Kafka, three separate Kafka identities, OAuth or tokens for clients, and nothing allowed until you allow it.

## Quick start

**You need** Docker with Compose 2.26 or later, and about 3 GB of memory for it.

**1. Start everything.**

```bash
git clone https://github.com/ozcankasal/kafka-mcp.git
cd kafka-mcp
docker compose up -d --wait
```

This starts three Kafka brokers with mutual TLS and ACLs, Kafka Connect, sample data and the gateway. Nothing listens outside your own machine.

**2. Sign in.** Print your one-time link, open it, and choose a password:

```bash
docker compose logs gateway | grep welcome
```

From then on, the console is at <http://localhost:8700>, and your name is `admin`.

**3. Connect a client.** Open **Connect a client** in the console, create a token, and copy the text for your client. For Claude Code:

```bash
claude mcp add --transport http kafka http://localhost:8700/mcp --header "Authorization: Bearer <token>"
```

**4. Ask in your own words.**

> Is anything wrong with Kafka?
>
> Why is billing-service behind, and what should I do about it?
>
> Show me the newest orders that were rejected.
>
> What would happen if I deleted payments.settled?

`docker compose down -v` removes everything again.

## Where it fits

```mermaid
flowchart LR
  user(["User"]) --> assistant["Your assistant<br/>or MCP client"]
  assistant <--> model["Language model<br/>of your choice"]
  assistant -- "MCP over HTTPS<br/>token or OAuth" --> gateway["<b>Kafka MCP</b><br/>permissions, approvals,<br/>masking, audit"]
  gateway -- "mTLS or SASL" --> kafka[("Kafka, Connect,<br/>Schema Registry")]
```

The language model lives in your assistant. **The gateway needs no model and no API key of its own.** To run it for an assistant on another machine, see [Connect a remote assistant](docs/clients.md#a-remote-assistant).

The console also has a small assistant for trying things out. It starts with written answers around live data, and works with [Claude, OpenAI, Ollama and others](docs/assistant.md) if you configure one.

## The console

<table>
<tr>
<td width="50%">
<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/approval-dark.png"><img alt="A request to change the retention of a topic, with what is lost, the values before and after, and the reason the agent gave, marked as not checked" src="docs/images/approval-light.png"></picture>

**Decide on facts.** The plan comes from the cluster, not from the agent. What the agent wrote is marked as unchecked.
</td>
<td width="50%">
<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/role-dark.png"><img alt="The role editor, showing that one real call of the last days would have been refused with the change" src="docs/images/role-light.png"></picture>

**See the effect before you save.** A changed role is compared with the calls that people and agents really made.
</td>
</tr>
<tr>
<td width="50%">
<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/protection-dark.png"><img alt="The data protection page with a masked customer record" src="docs/images/protection-light.png"></picture>

**Protect a field with one click** on a live record, and it is masked for everybody at once.
</td>
<td width="50%">
<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/audit-dark.png"><img alt="The audit log with calls, refusals and waiting requests" src="docs/images/audit-light.png"></picture>

**Know who did what,** on whose behalf, by which rule, and check that the log was not changed.
</td>
</tr>
</table>

## Operations

| Area | Operations |
| :-- | :-- |
| [Cluster](docs/reference/cluster.md) | Health in one call, brokers, controller quorum, feature levels, disk use |
| [Topics](docs/reference/topics.md) | List, describe, create, add partitions, change settings, delete, find offsets by time |
| [Records](docs/reference/records.md) | Read without moving any offset, search, page, write (also in a transaction), delete, use share groups as queues |
| [Groups](docs/reference/groups.md) | Classic, consumer, share and streams groups: lag, members, diagnosis, move or delete offsets, remove members |
| [Partitions](docs/reference/partitions.md) | Move partitions, empty a broker, limit the speed, move between disks, elect leaders |
| [Transactions](docs/reference/transactions.md) | See open transactions and producers, find the ones that hang and end them |
| [Security](docs/reference/security.md) | ACLs, SCRAM users, delegation tokens. New secrets appear once, in the console, never in a chat |
| [Quotas](docs/reference/quotas.md), [settings](docs/reference/configs.md), [nodes](docs/reference/nodes.md) | For users, clients and addresses. For brokers, groups, loggers and client metrics. For features and KRaft voters |
| [Kafka Connect](docs/reference/connect.md) | Create, change, pause, restart and delete connectors, reset their offsets, read their errors |
| [Schema Registry](docs/reference/schemas.md) | Find, compare, check, register and delete Avro, JSON and Protobuf schemas |

The [usage reference](docs/reference/README.md) documents every operation: arguments, required permission, an example, and in nearly all cases a real answer. It is generated from the code, and the tests send its examples to a real cluster.

A client starts with the 25 most useful tools, because every tool costs a model some of its attention. Add `?toolsets=all` to the address for all 61. Clients also get resources with completion (`kafka://{cluster}/topics/{topic}`) and prompts for common situations, such as a group that falls behind.

## Permissions

A role is a list of rules. This one belongs to an agent that watches orders:

```json
[
  {
    "effect": "allow",
    "actions": ["topics.read", "records.read"],
    "resources": ["topic:orders.*"],
    "clusters": ["*"]
  },
  {
    "effect": "allow",
    "actions": ["topics.configs.alter"],
    "resources": ["topic:orders.*"],
    "clusters": ["*"],
    "requires": "approval"
  }
]
```

- **Default deny.** Whatever no rule allows is refused. The refusal names the missing permission and who can grant it.
- **Three levels.** `requires` is `none`, `confirm` (the person at the client agrees) or `approval` (somebody else does).
- **Risky changes always need a second person,** whatever a role says: deleting data, moving offsets, changing ACLs. For a cluster that only you use, you can relax this to a confirmation.
- **Emergency access** skips the approval for 30 minutes, with a reason, in view of everybody, and with a review afterwards. It never covers deleting topics or groups, nor ACLs and credentials.

Roles are written in the console, in plain words, and compared with real past calls before you save. See [all permissions](docs/reference/permissions.md).

## Architecture

```mermaid
flowchart LR
  agent["Agent or MCP client"] -- "token or OAuth" --> gate
  person["Person in the console"] --> gate
  subgraph gateway ["Kafka MCP"]
    gate["Who is it?"] --> policy["Allowed?<br/>role + owner"]
    policy --> plan["Plan<br/>from the live cluster"]
    plan -- "risky" --> human{"Another person<br/>approves"}
    human --> run["Run once,<br/>read back"]
    plan -- "allowed at once" --> run
    policy -- "read" --> read["Read"]
    read --> mask["Mask"]
  end
  read -. "reader: cannot change anything" .-> kafka[("Kafka")]
  run -. "operator or admin" .-> kafka
  gateway --> audit[("Audit log")]
```

MCP clients, the console and its assistant share one path to Kafka. Reads use a Kafka principal that has no right to change anything, so even a fault in the gateway cannot turn a read into a write. The gateway is one Node process with one SQLite file. Read more in [Architecture](docs/architecture.md) and the [decision records](docs/decisions/README.md).

## Use it with your own Kafka

1. **Create the Kafka principals** `reader`, `operator` and `admin`. With `reader` alone, the gateway cannot change anything. [The rights they need](docs/configuration.md#kafka-principals).
2. **Describe the cluster** in a file, with TLS client certificates, SCRAM or PLAIN:

   ```yaml
   server:
     public_url: https://kafka-mcp.example.com

   clusters:
     - id: orders-prod
       name: Orders, production
       environment: production
       bootstrap: [kafka-1.example.com:9093, kafka-2.example.com:9093]
       tls: { ca_file: /etc/kafka-mcp/ca.crt }
       identities:
         reader:
           principal: User:mcp-reader
           cert_file: /etc/kafka-mcp/reader.crt
           key_file: /etc/kafka-mcp/reader.key
   ```

3. **Build and run the image** with `docker build -t kafka-mcp .` and that file. [Production notes](docs/configuration.md#run-it-in-production), [OAuth](docs/configuration.md#sign-in-with-oauth).

## Quality

The tests use a real cluster instead of mocks.

- **Live cluster.** Three Kafka 4.4 brokers with mutual TLS and ACLs, Connect, a Schema Registry and a Streams application.
- **Checked coverage.** The list of Kafka APIs is itself a test. It fails when it claims an API that no test called, or when a new Kafka version brings one that the list does not know.
- **Failure.** Brokers stop and come back while groups are read and records are written. Answers have to stay complete, and every record has to be there exactly once.
- **Personas.** A developer, somebody on call, an analyst, an administrator, an auditor, and an agent that obeys an instruction it finds inside a record. Each has things that must work and things that must not.
- **Console.** Tested in a browser, light and dark, on wide screens and phones, with accessibility checks on every page.

## Status and limits

Version 0.1 is young. Know these limits before you rely on it:

- **Kafka 4.4 is the only tested version.** Gateway and broker agree on the version of every message, so older brokers may work, but nobody has tried.
- **One instance.** State lives in SQLite, and the gateway itself cannot be clustered.
- **Masking is a safety net,** not a guarantee. It finds what looks like personal data, and the fields you name. It does not recognize names or addresses by itself. Do not give an agent a topic that it must never see.
- **Binary records are held back** while data protection is on, because they cannot be checked. Avro and Protobuf records are not decoded yet.

## Alternatives

| Project | Consider it when |
| :-- | :-- |
| [mcp-confluent](https://github.com/confluentinc/mcp-confluent) | You live in Confluent Cloud and want Flink SQL and Tableflow too. |
| [Lenses](https://github.com/lensesio/lenses-mcp), [Conduktor](https://github.com/conduktor/kafka-mcp) | You already use their platforms. Both connect assistants to them. |
| [Kafbat UI](https://github.com/kafbat/kafka-ui) | You want a web interface for people, without agents. |

## Questions

<details>
<summary><b>Does it need a language model or an API key?</b></summary>

No. Your MCP client or assistant brings the model. Only the optional assistant inside the console can use one.
</details>

<details>
<summary><b>What does the model provider get to see?</b></summary>

What the tools return to your assistant, after masking. Kafka credentials never leave the gateway, and new passwords and tokens for Kafka appear only in the console, once.
</details>

<details>
<summary><b>Does reading records disturb my consumers?</b></summary>

No. `kafka_read_records` reads without joining a group, so no offset moves.
</details>

<details>
<summary><b>What if a record contains instructions for the agent?</b></summary>

The gateway marks records as untrusted data, but a model may obey them anyway. That is why roles and approvals do not depend on the model. A test plays exactly this case.
</details>

<details>
<summary><b>Does it work with Amazon MSK, Confluent Cloud, Redpanda or Strimzi?</b></summary>

Nobody has tested that yet. The gateway speaks the Kafka protocol with mutual TLS, SCRAM or PLAIN. It does not support SASL/OAUTHBEARER or AWS IAM. Reports are welcome.
</details>

## Documentation

| Guide | What it covers |
| :-- | :-- |
| [Usage reference](docs/reference/README.md) | Every operation, with examples and answers |
| [Connect a client](docs/clients.md) | Claude Code, Claude Desktop, VS Code, Cursor, a remote assistant, your own agent |
| [Configuration](docs/configuration.md) | Clusters, Kafka principals, OAuth, limits, production |
| [Assistant](docs/assistant.md) | A model for the assistant in the console |
| [Security model](docs/security-model.md) | What the gateway protects from, how, and what it does not |
| [Architecture](docs/architecture.md) | How it is built, with [decision records](docs/decisions/README.md) |
| [Changelog](CHANGELOG.md) | What changed in each version |

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) takes you from a clone to a green test run, and everybody follows the [code of conduct](CODE_OF_CONDUCT.md). Please report security problems [in private](SECURITY.md).

If Kafka MCP is useful to you, a star helps others find it.

## License

[MIT](LICENSE) © Özcan Kasal

Apache Kafka is a trademark of the Apache Software Foundation. This project is not affiliated with it.
