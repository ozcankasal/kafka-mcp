# Architecture

One Node process, one SQLite file, no other service. The console is a static React application that the same process serves.

```mermaid
flowchart TB
  subgraph outer ["Entry points"]
    mcp["src/mcp<br/>MCP over HTTP, stdio bridge"]
    admin["src/admin<br/>API of the console"]
    llm["src/llm<br/>assistant"]
  end
  subgraph core ["src/core"]
    pipeline["pipeline"]
    policy["policy"]
    masking["masking"]
    changes["changes"]
    audit["audit"]
    directory["directory"]
  end
  ops["src/ops<br/>one definition per operation"]
  kafka["src/kafka<br/>pool, client, codecs"]
  external["src/external<br/>Connect, Schema Registry"]
  mcp --> pipeline
  admin --> pipeline
  llm --> pipeline
  pipeline --> policy & masking & changes & audit & directory
  pipeline --> ops
  ops --> kafka & external
```

Arrows are imports, and tests check the ones that matter: outer layers never import an operation, the core knows nothing about HTTP, MCP or model providers, and only `src/kafka` opens connections.

## An operation

Everything the gateway can do with Kafka is a definition in `src/ops`. It has a name, a description for models, a schema, an example, the permissions it needs for given arguments, and either `run` for a read or `plan` and `apply` for a change:

```ts
export const deleteGroup = write({
  name: 'kafka_delete_group',
  description: 'Delete an empty group with all its offsets. …',
  toolset: 'groups',
  action: 'groups.delete',
  identity: 'operator',        // which Kafka principal applies it
  risky: true,                 // a second person decides, whatever the role says
  input: z.object({ group: groupId }),
  example: { group: 'billing-service-old' },
  needs: input => [on('groups.delete', 'group', input.group)],
  plan: async ({ kafka }, input) => ({ plan, binds, state }),
  apply: async ({ writer }, input, { state }) => ({ status, summary }),
});
```

The MCP tool, the form in the console, the permission check, the audit entry, the [reference](reference/README.md) and several tests come from this one definition. `plan` gets no writer, so a dry run cannot change anything.

## A call, step by step

1. **Identity.** The token becomes a caller with the roles they have at this moment.
2. **Limits.** Rate and number of calls at the same time.
3. **Arguments.** They are checked against the schema. Unknown ones are refused.
4. **Permission.** The operation names the permissions it needs. For an agent, its own roles and those of its person have to agree.
5. **Read.** Run it as `reader`, leave out what the caller may not see, mask, answer.
6. **Change.** Make the plan from the live cluster. It needs approval if the role says so, if the operation is `risky`, or if the plan names `losses`. In that case store the request with a hash of the arguments and of what the plan depends on (`binds`), and answer with a link.
7. **Run.** When the same call comes again after approval, the plan is made once more. If `binds` still match, the approval is consumed, the intent is logged, `apply` runs as `operator` or `admin`, and the result is read back from Kafka.
8. **Log.** One entry says who asked, which rule decided, and how it ended. For a change, an entry is written before it runs, too.

## Talking to Kafka

The gateway speaks the Kafka protocol by itself, with the connections and most message formats of [@platformatic/kafka](https://github.com/platformatic/kafka). Its high-level clients hide what an administrator needs to see. A few newer messages are written here, in `src/kafka/codecs`.

`KafkaClient.call` finds the newest version that both sides support, picks the right broker, follows leaders and coordinators that move, and translates errors. A read is repeated when a connection breaks. A change is not, because nobody knows whether it happened. That is reported as `outcome_unknown`.

[Kafka API coverage](reference/kafka-coverage.md) says for every API whether it is offered, and is checked against what the live tests really called.

## MCP

The server speaks MCP 2026-07-28 and the versions of 2025, over streamable HTTP without sessions. So a restart of the gateway disconnects nobody. A confirmation in the client uses elicitation. Its state travels through the client, signed and bound to the exact call.

## What is stored

`gateway.db` holds people, agents, roles, hashed tokens, protection rules, change requests, emergency access, sealed secrets and the audit log. Records of Kafka are never stored. The audit log cannot be updated or deleted through the database connection of the gateway, because triggers refuse it.

## Decisions

The [decision records](decisions/README.md) say why it is built this way, and what was given up for it.
