# Contributing

Thank you for looking at this. Bug reports with the exact call and answer, corrections of the docs, and small pull requests are the quickest to get in. For something large, open an issue first, so that nobody works for nothing. Everybody here follows the [code of conduct](CODE_OF_CONDUCT.md).

## Set up

You need Node 24.6 or later, and Docker with Compose 2.26 or later.

```bash
git clone https://github.com/ozcankasal/kafka-mcp.git
cd kafka-mcp
npm install
npm run check && npm test          # types, lint and unit tests, no Kafka needed

docker compose --profile schemas --profile streams up -d --wait    # the whole development cluster
npm run dev:pki                    # copy the client certificates to .local/pki, once
npm run test:cluster
```

`npm run demo` starts the gateway from the source with six invented people and agents, and with traffic that fills the console.

## Tests

| Command | What it runs | Needs |
| :-- | :-- | :-- |
| `npm test` | Rules, masking, approvals, contracts between the parts | |
| `npm run test:cluster` | Every operation against Kafka, MCP over HTTP, the API of the console | cluster |
| `npm run test:personas` | What six characters can and cannot do | cluster |
| `npm run test:e2e` | The console in Chrome, with accessibility checks | cluster, Chrome |
| `npm run test:disruptive` | Brokers that stop, join and leave. Changes the cluster, so run it alone | cluster |
| `npm run test:coverage` | Compares the list of Kafka APIs with the calls of the runs above | the runs above |

The first four can run at the same time. Tests make their own topics, named `test.…`, and remove them.

Kafka deletes the sample records after seven days. When a development cluster has been up for that long, start anew with `docker compose down -v`.

## Add an operation

1. Write it in the file of its toolset in `src/ops`, next to one that is similar. The type tells you what is missing. [How an operation is built](docs/architecture.md#an-operation).
2. Add it to `src/ops/registry.ts`, and to the rows in `src/ops/coverage.ts` whose APIs it uses.
3. Add what somebody would say to get it to `tools/asks.ts`.
4. Test it against the cluster: that it works, what it refuses, and that a caller without the permission learns nothing.
5. `npm run docs` runs every example and writes the reference anew.

Ask yourself for every change:

- What is lost, and does the plan say so with numbers from the cluster?
- Which facts make an approval void when they change? Those belong into `binds`.
- Is it read back? `verified` means that Kafka shows the new state, not that it took the request.
- Would a model understand from the description alone when to use it?

## Style

- `npm run check` decides about format. Comments say why, not what.
- Texts for people and models are short sentences in plain words. Say what happened, and what to do next.
- A commit does one thing. Its message starts with a verb: "Show the lag of share groups".
- A change that users notice gets a line in [CHANGELOG.md](CHANGELOG.md), under "Unreleased".

By contributing you agree that your work is published under the [MIT license](LICENSE).
