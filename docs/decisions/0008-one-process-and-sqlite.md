# 8. One process and SQLite

**Situation.** A gateway for Kafka is needed most when things are broken. Each service it depends on is one more that can be down at that moment.

**Decision.** One Node process with the SQLite that comes with Node. No external database, no queue, and nothing stored in Kafka.

**Consequences.** Starting it takes one command, and it works while Kafka is down. Consuming an approval exactly once is a simple transaction. There can be only one instance. During a restart it is unavailable for a second, and clients reconnect by themselves because MCP requests need no session.
