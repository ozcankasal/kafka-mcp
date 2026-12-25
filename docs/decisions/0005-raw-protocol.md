# 5. Speak the Kafka protocol

**Situation.** JavaScript clients for Kafka cover producing, consuming and basic administration. Share groups, streams groups, the KRaft quorum, feature levels, client metrics, partition reassignment and much else is missing. Wrapping the Java tools would need a JVM and a parser for their output.

**Decision.** Use the connections and message formats of `@platformatic/kafka`, call the protocol directly, and write the few formats that are missing. One client class handles versions, leaders, coordinators and errors.

**Consequences.** The gateway offers what Kafka 4 can do, and every answer has the details that a diagnosis needs. We have to handle moving leaders and unclear outcomes ourselves, so tests stop a broker while reading and writing. A list of all Kafka APIs says what is offered, and a test compares it with the calls that were really made.
