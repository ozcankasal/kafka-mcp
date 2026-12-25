# 9. An assistant that works without a model

**Situation.** People should be able to see what an agent could do for them before they set up a client or pay for a model. Tests need answers that do not change.

**Decision.** The assistant in the console has a provider called `recorded`. It recognizes common questions, runs the real tools with the rights of the person, and puts the live results into written answers. The adapters for Claude and for the Chat Completions protocol use the same interface.

**Consequences.** The console says clearly that no model is answering, and which questions it knows. Other questions get an honest "no recorded answer". The written answers have to be kept up to date with the operations. Tests run every suggested question against a real cluster.
