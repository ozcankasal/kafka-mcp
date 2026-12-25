# 1. One definition per operation

**Situation.** An operation appears in many places: as an MCP tool, as a form in the console, in permission checks, plans, the audit log, the reference and the tests. Written by hand, these drift apart, and a gap between what is described and what is checked is a security problem.

**Decision.** Each operation is one object in `src/ops`: schema, example, permissions, plan, apply. Everything else is derived from it. The reference is generated, and a test fails when it is out of date. The examples are sent to a real cluster.

**Consequences.** A new operation needs one file and no change to MCP, console or docs. Forms in the console are plain, because they come from a schema. Descriptions are written for models first, which makes them short.
