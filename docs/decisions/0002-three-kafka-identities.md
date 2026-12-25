# 2. Three Kafka identities

**Situation.** Most Kafka tools use one principal that may do everything. Then a mistake in the tool, or a trick that gets past its checks, has all rights.

**Decision.** Up to three principals: `reader` for every read, `operator` for topics, records and groups, `admin` for the cluster and its security. The code that reads gets no connection that could write. `admin` has no right to read or write records.

**Consequences.** Kafka refuses what the gateway should never do, even when the gateway is wrong. A gateway with only `reader` is safely read-only. The price is more ACLs and certificates to set up. We considered passing on the identity of the person to Kafka. That needs delegation tokens or OAuth on the brokers, which few clusters have, and it would hide the difference between a person and their agent.
