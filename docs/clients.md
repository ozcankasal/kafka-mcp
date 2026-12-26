# Connect a client

Every MCP client needs two things: the address of the gateway, which is `http://localhost:8700/mcp` on your own machine, and a token. The page **Connect a client** in the console creates the token and fills it into the text for your client.

**On this page:** [Claude Code](#claude-code) · [VS Code](#vs-code) · [Cursor](#cursor) · [Claude Desktop](#claude-desktop-and-others-that-can-only-start-programs) · [A remote assistant](#a-remote-assistant) · [Your own agent](#your-own-agent) · [More tools, or fewer](#more-tools-or-fewer) · [Changes that need a person](#when-a-change-needs-a-person) · [OAuth](#oauth-instead-of-tokens) · [Troubleshooting](#troubleshooting)

A token belongs to a person or an agent. What the client may do follows from their roles, at every call: change a role or revoke the token, and the next call already knows.

**Give an agent its own identity.** For something that runs without you, add an agent on the page **People and agents**. It gets its own role, its own line in the audit log, and can never do more than you.

## Claude Code

```bash
claude mcp add --transport http kafka http://localhost:8700/mcp --header "Authorization: Bearer <token>"
```

## VS Code

`.vscode/mcp.json`. VS Code asks for the token once and keeps it.

```json
{
  "inputs": [
    { "type": "promptString", "id": "kafka-token", "description": "Kafka MCP token", "password": true }
  ],
  "servers": {
    "kafka": {
      "type": "http",
      "url": "http://localhost:8700/mcp",
      "headers": { "Authorization": "Bearer ${input:kafka-token}" }
    }
  }
}
```

## Cursor

`~/.cursor/mcp.json`

```json
{
  "mcpServers": {
    "kafka": {
      "url": "http://localhost:8700/mcp",
      "headers": { "Authorization": "Bearer <token>" }
    }
  }
}
```

## Claude Desktop, and others that can only start programs

`kafka-mcp stdio` is a small bridge from standard input and output to HTTP. Build it once in a clone of this repository:

```bash
npm install && npm run build
```

Then add it to `claude_desktop_config.json`, with the path of your clone:

```json
{
  "mcpServers": {
    "kafka": {
      "command": "node",
      "args": ["/path/to/kafka-mcp/dist/main.js", "stdio"],
      "env": {
        "KAFKA_MCP_URL": "http://localhost:8700/mcp",
        "KAFKA_MCP_TOKEN": "<token>"
      }
    }
  }
}
```

It needs Node 24.6 or later. The bridge has no access to Kafka by itself. It only passes messages on.

## A remote assistant

This is for an assistant that runs somewhere else, such as a service of your company or a bot in a chat, and uses Kafka MCP as one of its tools.

```mermaid
flowchart LR
  user(["Users"]) --> assistant["Your assistant"]
  assistant <--> model["Its language model"]
  assistant -- "HTTPS + token" --> proxy["Reverse proxy<br/>TLS"]
  subgraph near ["Close to Kafka"]
    proxy --> gateway["Kafka MCP"]
    gateway -- "mTLS or SASL" --> kafka[("Kafka")]
  end
```

The assistant brings the language model. The gateway needs none.

1. **Run the gateway where it can reach Kafka and the assistant can reach it,** over HTTPS. Set `public_url` to the address that the assistant uses. [Production notes, with an example for a proxy](configuration.md#run-it-in-production).
2. **Add an agent** on the page **People and agents**, and choose the person who answers for it. Start with the role `viewer`, which sees topics, groups and health but no records.
3. **Create a token** for the agent on the page **Connect a client**.
4. **Give the assistant** the address, `https://kafka-mcp.example.com/mcp`, and the token, as the header `Authorization: Bearer <token>`.

Three decisions to make before others use it:

| Question | Answer |
| :-- | :-- |
| **Who is asking?** | With one token, everybody who talks to the assistant has the rights of that one agent, and the audit log shows only the agent. For rights per person, let people sign in with [OAuth](#oauth-instead-of-tokens), so that each call carries the token of its user. |
| **Who approves?** | A risky change answers with a link. Your assistant should show it, and send the same call again after the approval. [How that works](#when-a-change-needs-a-person). |
| **Where does the data go?** | The answers of the tools go to the model provider of the assistant. Look at the [protection rules](security-model.md#personal-data) before you allow `records.read`. |

When a model provider calls MCP servers from its own network, the gateway has to be reachable from there, not only from yours.

## Your own agent

With the [TypeScript SDK](https://github.com/modelcontextprotocol/typescript-sdk):

```ts
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';

const client = new Client({ name: 'reorder-bot', version: '1.0.0' });
await client.connect(
  new StreamableHTTPClientTransport(new URL('http://localhost:8700/mcp'), {
    authProvider: { token: async () => process.env.KAFKA_MCP_TOKEN! },
  }),
);

const { structuredContent } = await client.callTool({
  name: 'kafka_describe_groups',
  arguments: { groups: ['billing-service'] },
});
```

Every answer comes twice, as text and as `structuredContent`. Errors have a `code`, `retryable`, and often `next`, the call that helps. The [reference](reference/README.md) lists them.

## More tools, or fewer

A client starts with about 25 of the 61 tools, because every tool costs a model some of its attention. Ask for others in the address:

| Address | Lists |
| :-- | :-- |
| `/mcp` | What the person or agent has switched on in the console. At first that is cluster, topics, configs, records and groups. |
| `/mcp?toolsets=all` | Everything the roles allow |
| `/mcp?toolsets=topics,groups,security` | These toolsets, and the few tools about the gateway itself |

The toolsets are `cluster`, `topics`, `configs`, `records`, `groups`, `partitions`, `transactions`, `security`, `quotas`, `connect`, `schemas` and `nodes`. This is about what a model sees, not about protection. What is allowed is decided by the roles alone.

## When a change needs a person

Some changes answer with `approval_required` and a link instead of a result. Somebody else opens the link and decides. After that, the agent sends **the same call again**, and it runs once. An approval does not cover a call with other arguments.

With `confirmation_required`, your own yes is enough. Clients that support elicitation ask you right in the chat. For all others there is a link.

## OAuth instead of tokens

When the gateway [knows your identity provider](configuration.md#sign-in-with-oauth), clients that support OAuth need only the address. They find the provider by themselves and send you there to sign in.

## Troubleshooting

| What you see | What it means |
| :-- | :-- |
| 401 | The token is wrong, expired or revoked, or the `Authorization` header did not arrive. |
| 403 with `Origin` or `Host` in the message | The client uses another name for the gateway than `public_url`. Use that one, or add the origin of a web client to `allowed_origins`. |
| No tools, or only three | The person or agent has no role yet. Give them one in the console. |
| A tool is missing | It belongs to a toolset that is not listed, see above, or no role allows it. `kafka_access_explain` tells which. |
| 429 | Too many calls, or too many wrong tokens from your address. Wait as long as `Retry-After` says. |
