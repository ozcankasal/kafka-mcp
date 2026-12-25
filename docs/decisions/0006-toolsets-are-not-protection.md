# 6. Toolsets save context and protect nothing

**Situation.** The descriptions of 61 tools take about 15,000 tokens. Models choose worse from long lists, and every conversation pays for them. On the other hand, a tool that is not listed looks as if it did not exist.

**Decision.** People and agents start with five toolsets. The instructions name the others that their roles allow, and `?toolsets=` in the address or a setting in the console adds them. A call to a tool that is not listed is still answered, by the same rules as every other.

**Consequences.** There is one place for protection, the roles, and nobody can mistake a shorter list for a lock. The console says so next to the setting.
