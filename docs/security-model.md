# Security model

An agent that works with Kafka reads text that strangers wrote, and acts with the rights of somebody who trusts it. This page says what the gateway does about that, and where it stops.

**On this page:** [Trust](#who-is-trusted-with-what) · [One path](#every-call-takes-one-path) · [Approvals](#approvals) · [Personal data](#personal-data) · [Audit log](#the-audit-log) · [Secrets](#secrets) · [Network](#the-network) · [What is no protection](#things-that-look-like-protection-but-are-not) · [Limits](#what-it-does-not-protect-from)

Found a hole? Please [report it in private](../SECURITY.md).

## Who is trusted with what

| | Trusted | Not trusted |
| :-- | :-- | :-- |
| **A model or agent** | To make calls within its role | To say who it is, why it asks, or that somebody agreed |
| **The contents of records**, names, logs and error texts | | At all. They are data, and marked as such |
| **A person** | To decide about what others ask for, when their role says so | To approve their own requests |
| **An administrator of the gateway** | To give roles, also to themselves. That is visible in the audit log | To change the audit log |
| **Whoever runs the machine** | Everything. They have the database, the secret and the Kafka certificates | |

## Every call takes one path

MCP clients, the console and the assistant all go through the same steps: who is it, is it allowed, plan, approval, run, read back, log. There is no second way to Kafka. A test fails when code outside `src/kafka` opens a connection, or when an outer layer imports an operation directly.

**Refused unless allowed.** One `deny` beats every `allow`. `*` leaves out internal topics, personal data and the gateway itself. A role has to name those.

**An agent never exceeds its person.** Every decision about an agent is made twice, with its own roles and with those of the person who answers for it. The stricter one counts. When the person leaves or loses a right, so does the agent, at the next call.

**What does not exist looks like what is forbidden.** The answer is the same, so that names of topics cannot be guessed.

**Kafka is the second lock.** Reads use a Kafka principal that has no right to change anything. The one that changes ACLs can neither read nor write a record.

## Approvals

An agent can be talked into anything. So a risky change does not depend on what the agent says. Some operations are always risky, such as deleting a topic. Any other becomes risky once its plan names a loss: a shorter retention needs a second person if records are old enough to go, and runs as the role allows if none are.

- The plan comes from the cluster, computed by the gateway. The reason that the agent gives is shown as unverified.
- The approval is bound to the exact arguments and to the state of the cluster that the plan was made for. Another argument, or a topic that was deleted and created again in the meantime, makes it void.
- It works once, for the caller who asked, within an hour.
- A change that only needed your confirmation, and would lose data by the time you repeat it, needs a second person after all.
- Nobody approves their own request, or that of an agent they answer for.
- A client that says "my user agreed" is believed only where a confirmation is enough. The log records it as the claim of the client, not as an approval.

**Emergency access** skips the approval for 30 minutes, for rules that allow it. It needs a person, a reason and a fresh sign-in, everybody sees it while it lasts, and somebody else reviews it. It never covers deleting topics or groups, nor ACLs and credentials.

## Personal data

Rules decide what is masked: a field you name, or a pattern (email, phone, payment card, IBAN). It happens before a record leaves the gateway, in keys, values, headers and JSON inside strings.

- What cannot be checked is held back. That goes for binary records, among them Avro and Protobuf.
- Searching and filtering see the masked record, so nobody can find out a value by asking for it.
- The assistant always gets masked records, even when the person it works for may see them, because it passes them on to a model provider.

The limits:

- **It is a safety net.** Patterns find what looks like personal data. They do not find names, addresses or free text about a person. Name those fields in a rule, or do not give access to the topic.
- **Hashes can be linked.** The same value has the same hash everywhere, so that analysts can count and join. Two records of one customer are therefore recognizable as such. Choose `redact` when that is too much.
- Somebody who can write to a topic and read it masked can compare the hash of a value they know with others. Do not give both rights to people who must not find out.

## The audit log

Every call, refusal, request, decision, sign-in and change of a role is one entry. Contents of written records are not stored, only their hash. An entry for a change is written before the change runs, so a crash in between leaves a trace too.

Each entry is chained to the one before with a keyed hash. Changing, removing or reordering entries is detected by the check in the console, **as long as the installation secret is safe**. Whoever has both the database and the secret can compute a new chain. Therefore:

- Keep `secret_file` away from the database and its backups.
- Collect the JSON log of the gateway elsewhere. It contains the newest hash after every entry, which also shows when the end of the log was cut off.

## Secrets

- Tokens and passwords are stored as hashes only. A token is shown once.
- New SCRAM passwords and delegation tokens never appear in an answer. They are encrypted, and a person reveals them once in the console.
- Hidden settings of connectors and brokers are never returned.
- The database can be read by its owner only (mode 0600).

## The network

- Without TLS, the gateway listens on this machine only, unless you state that a proxy terminates TLS.
- `Host` and `Origin` are checked, so a web page cannot use your browser to reach the gateway.
- The addresses of Kafka, Connect and the registry come from the configuration alone, and redirects are not followed.
- Access tokens of an identity provider have to be made for this gateway.
- Rates, sizes and the time a request may take are limited. Wrong tokens and passwords slow down whoever sends them.

## Things that look like protection but are not

- **Toolsets** decide which tools a client lists, to keep the context of a model small. A tool that is not listed can still be called, and is then allowed or refused by the roles.
- **Tool annotations** such as `destructiveHint` help clients to show the right dialog. The gateway does not rely on what a client does with them.
- **The notice around untrusted data** tells a model not to follow instructions in it. Many do as told, some do not. The roles and approvals hold either way.

## What it does not protect from

- Somebody with access to Kafka itself, past the gateway. Restrict that with ACLs.
- An approver who does not read.
- An agent that sends what it was allowed to read to somebody else. Give it only what it needs.
- Load on Kafka by allowed calls beyond the limits per person. Use Kafka quotas for the three principals.
