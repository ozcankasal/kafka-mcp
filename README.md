# Kafka MCP

**Let AI agents work with Apache Kafka, without handing them the keys.**

[![License: MIT](https://img.shields.io/badge/license-MIT-1e40bf)](LICENSE)
![Apache Kafka 4.4](https://img.shields.io/badge/Apache%20Kafka-4.4-17201a)
![MCP 2026-07-28](https://img.shields.io/badge/MCP-2026--07--28-17201a)
![Node 24.6 or later](https://img.shields.io/badge/node-%E2%89%A5%2024.6-17201a)

A self-hosted [MCP](https://modelcontextprotocol.io) gateway with an admin console. Claude, Cursor, VS Code or your own agent gets 61 Kafka operations. You decide which of them, on which topics, and which ones have to wait until a person says yes.

![Deniz asks the assistant to keep a topic for three days. Aylin sees what would be lost and approves it. Then the change runs.](docs/images/approval.gif)

- **Permissions per person and agent**, down to a single action on a single topic. An agent can never do more than the person who answers for it.
- **Approvals that mean something.** The approver sees what changes, what is lost and what the agent did before. The approval holds for exactly that call, once, and lapses when the cluster has changed in the meantime.
- **Personal data stays inside.** Emails, phone numbers, cards, bank accounts and the fields you choose are masked before a record leaves the gateway. What cannot be checked is held back.
- **An audit log you can verify.** Every call, refusal and approval, linked in a hash chain.
- **Nearly all of Kafka.** Topics, records, groups of all four types, partitions, transactions, ACLs, SCRAM, quotas, KRaft quorum, Connect and Schema Registry. [Every API is listed](docs/reference/kafka-coverage.md), and so is what was left out and why.

## Try it in three commands

You need Docker with Compose 2.26 or later, and about 3 GB of memory for it. In a clone of this repository:

```bash
docker compose up -d --wait                   # three brokers with TLS and ACLs, Connect, sample data, the gateway
docker compose logs gateway | grep welcome    # your sign-in link for the console
open http://localhost:8700                    # after you signed in once
```

Nothing listens outside your own machine. `docker compose down -v` removes everything again.

Then open **Connect a client** in the console, choose who the client acts for, and copy the snippet. For Claude Code it looks like this:

```bash
claude mcp add --transport http kafka http://localhost:8700/mcp --header "Authorization: Bearer <token>"
```

It lists the 25 most useful tools. Add `?toolsets=all` to the address for all 61.

Now ask, in your own words:

> Is anything wrong with Kafka?
>
> Why is billing-service behind, and what should I do about it?
>
> Show me the newest orders that were rejected.
>
> Keep orders.created for three days instead of a week.
>
> What would happen if I deleted payments.settled?

No client at hand? The console has an assistant. It works without a language model at first, with written answers around live data, and with [Claude, OpenAI, Ollama and others](docs/assistant.md) when you configure one.

## What it looks like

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

**Know who did what,** on whose behalf, by which rule, and prove that nobody changed the log.
</td>
</tr>
</table>

## What it can do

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

The [usage reference](docs/reference/README.md) has every operation with its arguments, the permission it needs, an example and a real answer. It is generated from the code, and the tests send the examples to a real cluster.

Besides tools, clients get resources with completion (`kafka://{cluster}/topics/{topic}`) and prompts for common situations, such as a group that falls behind.

## How a call travels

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

There is one way to Kafka, for MCP clients, the console and the assistant alike. Reads use a Kafka principal that has no right to change anything, so even a fault in the gateway could not turn a read into a write. [More about the architecture](docs/architecture.md).

## Permissions in a minute

A role is a list of rules. This one belongs to an agent that watches orders:

```json
[
  { "effect": "allow", "actions": ["topics.read", "records.read"], "resources": ["topic:orders.*"], "clusters": ["*"] },
  { "effect": "allow", "actions": ["topics.configs.alter"], "resources": ["topic:orders.*"], "clusters": ["*"], "requires": "approval" }
]
```

- Everything that is not allowed is refused, and the refusal says which permission is missing and who can grant it.
- `requires` is `none`, `confirm` (the person at the client agrees) or `approval` (somebody else does).
- Deleting data, moving offsets, changing ACLs and other risky changes need a second person whatever a role says. For a cluster of your own you can relax that to a confirmation.
- In an emergency, whoever is on call can skip the approval for 30 minutes, with a reason, visibly, and with a review afterwards. Never for deleting.

You write roles in the console, in plain words. [All permissions](docs/reference/permissions.md).

## Use it with your own Kafka

1. Create the Kafka principals `reader`, `operator` and `admin`, or only `reader` for a gateway that cannot change anything. [The rights they need](docs/configuration.md#kafka-principals).
2. Describe the cluster in a file, with TLS client certificates, SCRAM or PLAIN:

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

3. `docker build -t kafka-mcp .`, and run it with that file. [Configuration, OAuth and production notes](docs/configuration.md).

## How do we know that it works?

By trying it on a real cluster, not on mocks:

- The live tests run against three Kafka 4.4 brokers with mutual TLS and ACLs, Connect, a Schema Registry and a Streams application.
- The coverage list is a test. It fails when a row says "yes" and no test ever made that protocol call, and when a new Kafka version brings an API that the list does not know.
- One broker is stopped and comes back while groups are read and records are written. Every answer has to be complete, and every record has to be there exactly once.
- Six characters use the gateway in the tests, each with things that must work and things that must not: a developer, somebody on call, an analyst, an administrator, an auditor, and an agent that obeys an instruction it finds inside a record.
- The console is tested in a browser, in light and dark, on a wide screen and a phone, with accessibility checks on every page.

## Good to know

- **It is new.** Version 0.1, tested with Kafka 4.4 only. Gateway and broker agree on the version of every message, so older brokers may work, but nobody has tried.
- **One instance.** State lives in SQLite. There is no clustering of the gateway itself.
- **Masking is a safety net,** not a guarantee. It finds what looks like personal data and the fields you name. Do not give an agent a topic that it must never see.
- **Binary records are held back** when data protection is on, because nobody can check them. Avro and Protobuf records are not decoded yet.

Something else may suit you better:

- [mcp-confluent](https://github.com/confluentinc/mcp-confluent) when you live in Confluent Cloud and want Flink SQL and Tableflow too.
- [Lenses](https://github.com/lensesio/lenses-mcp) or [Conduktor](https://github.com/conduktor/kafka-mcp) when you use their platforms already. Both connect assistants to them.
- [Kafbat UI](https://github.com/kafbat/kafka-ui) when you want a web interface for people, without agents.

## Documentation

| | |
| :-- | :-- |
| [Usage reference](docs/reference/README.md) | Every operation, with examples and answers |
| [Connect a client](docs/clients.md) | Claude Code, Claude Desktop, VS Code, Cursor, your own agent |
| [Configuration](docs/configuration.md) | Clusters, Kafka principals, OAuth, limits, running it in production |
| [Assistant](docs/assistant.md) | Claude, OpenAI, Azure, Ollama, vLLM and others |
| [Security model](docs/security-model.md) | What it protects from, how, and what it does not |
| [Architecture](docs/architecture.md) and [decisions](docs/decisions/README.md) | How it is built, and why this way |
| [Contributing](CONTRIBUTING.md) | Set up, test, add an operation |

## Contributing

Issues and pull requests are welcome, small ones most of all. [CONTRIBUTING.md](CONTRIBUTING.md) gets you from a clone to a green test run. Please report security problems [in private](SECURITY.md).

If Kafka MCP saves you a night on call, a star helps others find it.

## License

[MIT](LICENSE) © Özcan Kasal

Apache Kafka is a trademark of the Apache Software Foundation. This project is not affiliated with it.
