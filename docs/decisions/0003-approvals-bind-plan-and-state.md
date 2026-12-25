# 3. An approval binds the call and the state

**Situation.** "May I delete the topic?" and a yes are not enough when an agent sends the call afterwards. It may send another one, send it twice, or send it when the topic has consumers again.

**Decision.** A request stores a hash of the arguments and of the facts the plan rests on, such as the id of a topic or the offsets of a group. The same call has to come again. The plan is then made anew, and the approval is used up only if both hashes still match.

**Consequences.** Approvals cannot be moved, repeated or saved for later. Facts that change all the time, such as the end of a topic, must not be part of the hash, or every approval would lapse. Each operation therefore names its facts by hand, in `binds`. An agent has to repeat its call, which models do well when the answer says so.
