# Connect a client

Every MCP client uses the same address, `http://localhost:8700/mcp`, and a token. The page **Connect a client** in the console creates the token and fills it into the text for your client, so you rarely need this page.

A token belongs to a person or an agent. What the client may do follows from their roles, at every call: change a role or revoke the token, and the next call already knows.

**Give an agent its own identity.** For something that runs without you, add an agent on the page **People & agents**. It gets its own role, its own line in the audit log, and can never do more than you.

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

## It does not work

| What you see | What it means |
| :-- | :-- |
| 401 | The token is wrong, expired or revoked, or the `Authorization` header did not arrive. |
| 403 with `Origin` or `Host` in the message | The client uses another name for the gateway than `public_url`. Use that one, or add the origin of a web client to `allowed_origins`. |
| No tools, or only three | The person or agent has no role yet. Give them one in the console. |
| A tool is missing | It belongs to a toolset that is not listed, see above, or no role allows it. `kafka_access_explain` tells which. |
| 429 | Too many calls, or too many wrong tokens from your address. Wait as long as `Retry-After` says. |
