# 7. No output schemas in the tool list

**Situation.** MCP lets a tool describe the structure of its answers. For all operations that would double the size of the tool list. The same tool also answers in different ways: a plan, a request for approval, a result.

**Decision.** Answers have `structuredContent`, but tools have no `outputSchema`. The reference shows a real answer of each operation instead.

**Consequences.** More room in the context of the model. A program that calls the gateway cannot generate types from the tool list, and has to rely on the reference.
