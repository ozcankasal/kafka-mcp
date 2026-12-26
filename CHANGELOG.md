# Changelog

All changes that users notice. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org). Until version 1.0, a minor version can change how things work. Such changes are marked **Breaking**.

## Unreleased

## 0.1.0

The first version.

- **MCP server** with 61 Kafka operations, resources with completion, and prompts. Speaks MCP 2026-07-28 and the versions of 2025, over streamable HTTP and through a bridge for stdio.
- **Kafka 4.4:** topics, records, classic, consumer, share and streams groups, partitions, transactions, ACLs, SCRAM users, delegation tokens, quotas, settings, KRaft quorum and features. Also Kafka Connect and Schema Registry.
- **Permissions** per person and agent, by action, topic and cluster. An agent never exceeds the person who answers for it.
- **Approvals** by a second person for risky changes, bound to the exact call and to the state of the cluster. Emergency access with a review.
- **Data protection** by pattern and by field, before a record leaves the gateway.
- **Audit log** in a hash chain that the console can check.
- **Admin console** for approvals, people and agents, roles, data protection, clusters and the audit log.
- **Assistant** in the console, with written answers, Claude, or any model that speaks the Chat Completions protocol.
- **Sign-in** with tokens, passwords for the console, and OAuth access tokens of an identity provider.
- **Development cluster** for Docker: three brokers with mutual TLS and ACLs, Connect, Schema Registry and a Streams application.
