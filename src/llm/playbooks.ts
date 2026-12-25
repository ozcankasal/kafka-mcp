type Call = [name: string, input: Record<string, unknown>];
export type Script = Generator<{ say: string } | { calls: Call[] }, void, any[]>;
type Part<T> = Generator<{ say: string } | { calls: Call[] }, T, any[]>;

export interface Playbook {
  match: RegExp;
  run(question: string): Script;
}

export const SUGGESTIONS = [
  'Is the cluster healthy?',
  'Why is billing-service behind?',
  'Show the last 5 records of orders.created',
  'Keep orders.created for 14 days',
  'Could I delete payments.settled?',
  'Who may create topics?',
];

// Building blocks

function* ask(name: string, input: Record<string, unknown> = {}): Part<any> {
  const [answer] = yield { calls: [[name, input]] };
  return answer;
}

function* say(...paragraphs: (string | false | undefined)[]): Part<void> {
  for (const text of paragraphs) if (text) yield { say: `${text}\n\n` };
}

const n = (value: number, word: string): string =>
  `${value.toLocaleString('en-US')} ${word}${value === 1 ? '' : 's'}`;
const code = (text: string): string => `\`${text}\``;
const list = (items: string[]): string => items.map(i => `- ${i}`).join('\n');

/** Says what went wrong and what helps. Returns true when there was an error. */
function* failed(answer: any, doing: string): Part<boolean> {
  if (!answer?.error) return false;
  const { message, details } = answer.error as { message: string; details?: Record<string, any> };
  yield* say(
    `I could not ${doing}. ${message}`,
    details?.can_be_granted_by &&
      `${details.can_be_granted_by.join(' or ')} can grant ${code(details.missing_permission)}.`,
  );
  return true;
}

const words = (question: string): string[] =>
  [...question.matchAll(/[\p{L}\d][\p{L}\d._-]*[\p{L}\d]/gu)].map(m => m[0]);

/** The topic or group a question names, looked up among those the person may see. */
function* named(question: string, kind: 'topic' | 'group'): Part<string | undefined> {
  const candidates = words(question).filter(w => /[._-]/.test(w));
  const [tool, field, key] =
    kind === 'topic' ? ['kafka_list_topics', 'topics', 'name'] : ['kafka_list_groups', 'groups', 'group'];
  for (const word of candidates) {
    const found = yield* ask(tool!, { contains: word, ...(kind === 'group' ? { lag: false } : {}) });
    if (found.error) {
      yield* failed(found, `look up ${kind}s`);
      return undefined;
    }
    const names = (found[field!] as Record<string, string>[]).map(item => item[key!]!);
    if (names.includes(word)) return word;
  }
  yield* say(
    candidates.length
      ? `I see no ${kind} called ${candidates.map(code).join(' or ')}. It may not exist, or your roles may not include it.`
      : `Which ${kind} do you mean? Write its full name.`,
  );
  return undefined;
}

/** What happened to a change, in words. */
function* outcome(answer: any, doing: string): Script {
  if (yield* failed(answer, doing)) return;
  const { status, summary, change_request: request, plan } = answer;
  if (request && ['approval_required', 'confirmation_required'].includes(status)) {
    yield* say(
      `**Nothing has changed yet.** ${plan.title} waits for ${request.requires === 'approval' ? 'another person' : 'your confirmation'}: [open the request](${request.url}).`,
      `It expires ${new Date(request.expires_at).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' })}. Ask me again once it is approved, and I will apply exactly this change.`,
    );
  } else if (status === 'verified') yield* say(`Done, and I read it back to check. ${summary}`);
  else yield* say(summary);
}

const plan = (p: any): string =>
  list([
    ...p.changes.map((c: any) => `${c.what}: ${c.before ?? 'nothing'} → **${c.after ?? 'nothing'}**`),
    ...(p.losses ?? []).map((l: string) => `Lost for good: ${l}`),
    ...(p.warnings ?? []).map((w: string) => `Note: ${w}`),
  ]);

const duration = (ms: number): string => {
  if (ms < 0) return 'forever';
  const days = ms / 86_400_000;
  return days >= 1 ? n(Math.round(days * 10) / 10, 'day') : n(Math.round(ms / 360_000) / 10, 'hour');
};

// Answers

const health: Playbook = {
  match: /\b(health|healthy|status|broken|incident|outage|alive|under.?replicated)\b/i,
  *run() {
    const report = yield* ask('kafka_check_health');
    if (yield* failed(report, 'check the cluster')) return;
    const { brokers, quorum } = report;
    if (report.status === 'healthy') {
      yield* say(
        '**Yes, the cluster is healthy.**',
        list([
          `${n(brokers.up.length, 'broker')} up, none missing.`,
          `${n(report.partitions, 'partition')}, all with a leader and all replicas in sync.`,
          `The controller quorum has ${n(quorum.voters.length, 'voter')}. Node ${quorum.leader} leads.`,
          report.reassignments_running
            ? `${n(report.reassignments_running, 'partition move')} still running.`
            : 'No partition is being moved.',
        ]),
        report.not_on_preferred_leader.count > 0 &&
          `${n(report.not_on_preferred_leader.count, 'partition')} not on the preferred leader. That is harmless, and usually fixes itself within minutes of a broker restart.`,
      );
      return;
    }
    yield* say(
      `**No. The cluster is ${report.status}.**`,
      list(report.problems.map((p: any) => (typeof p === 'string' ? p : (p.message ?? JSON.stringify(p))))),
      brokers.down.length > 0 &&
        `Bring broker ${brokers.down.join(', ')} back first. The replicas catch up on their own, so do not move partitions meanwhile: that would copy data to where it is not needed.`,
      report.leaderless.count > 0 &&
        'Partitions without a leader accept no reads or writes. An unclean election would bring them back, but it loses acknowledged records, so treat it as the last resort.',
    );
  },
};

const lag: Playbook = {
  match: /\b(lag|lagging|behind|slow|catch(ing)? up|stuck)\b/i,
  *run(question) {
    if (!words(question).some(w => /[._-]/.test(w))) {
      const all = yield* ask('kafka_list_groups', { limit: 100 });
      if (yield* failed(all, 'list the groups')) return;
      const behind = all.groups.filter((g: any) => g.lag > 0).sort((a: any, b: any) => b.lag - a.lag);
      if (!behind.length) return yield* say('No group that you may see is behind.');
      yield* say(
        `${n(behind.length, 'group')} behind, worst first:`,
        list(
          behind.slice(0, 10).map((g: any) => `${code(g.group)}: ${n(g.lag, 'record')}, state ${g.state}`),
        ),
        `Ask me why ${code(behind[0].group)} is behind for the details.`,
      );
      return;
    }
    const group = yield* named(question, 'group');
    if (!group) return;
    const found = yield* ask('kafka_describe_groups', { groups: [group] });
    if (yield* failed(found, `describe ${group}`)) return;
    const [g] = found.groups;
    if (!g.total_lag) return yield* say(`${code(group)} is not behind. It has read everything up to now.`);
    const worst = g.offsets.toSorted((a: any, b: any) => (b.lag ?? 0) - (a.lag ?? 0));
    const share = worst[0].lag / g.total_lag;
    const partitions = worst.filter((p: any) => p.lag > 0).length;
    yield* say(
      `${code(group)} is **${n(g.total_lag, 'record')} behind**. ${g.diagnosis?.[0] ?? ''}`,
      list([
        `State ${g.state}, ${n(g.members.length, 'member')}.`,
        `${n(partitions, 'partition')} with lag. The worst is ${code(`${worst[0].topic}-${worst[0].partition}`)} with ${n(worst[0].lag, 'record')}.`,
      ]),
      g.members.length === 0
        ? '**Next step:** start the consumers of this group. The offsets are kept, so they continue where they stopped. Resetting offsets would not help here, it would only skip the records.'
        : share > 0.6 && partitions > 1
          ? '**Most likely a hot partition:** most of the lag sits in one place, so more consumers would not help. Look at how the keys are spread, and at the one member that reads this partition.'
          : '**Most likely too little capacity:** the lag is spread evenly. Add members, up to the number of partitions, or make processing a record faster.',
    );
  },
};

const records: Playbook = {
  match: /\b(records?|messages?|events?|read|show|peek|sample|tail)\b.*[\p{L}\d][._-][\p{L}\d]/iu,
  *run(question) {
    const topic = yield* named(question, 'topic');
    if (!topic) return;
    const limit = Number(question.match(/\b(\d{1,5})\b(?!\s*(days?|hours?))/i)?.[1] ?? 5);
    const found = yield* ask('kafka_read_records', { topic, limit });
    if (yield* failed(found, `read ${topic}`)) return;
    const rows = found.records as any[];
    if (!rows.length) return yield* say(`${code(topic)} has no records in this range.`);
    const masked = [...new Set(rows.flatMap(r => r.masked_by ?? []))];
    yield* say(
      `The last ${n(rows.length, 'record')} of ${code(topic)}${rows.length < limit ? `, fewer than the ${limit} you asked for` : ''}. Open the call above to see them.`,
      list(
        rows
          .slice(0, 10)
          .map(
            r =>
              `${code(`${r.partition}@${r.offset}`)} at ${String(r.time).replace('T', ' ').slice(0, 19)}, key ${code(short(r.key))}`,
          ),
      ),
      masked.length > 0 && `Protected before I saw it: ${masked.join(', ')}.`,
      'I read without joining a group, so no consumer position moved. I treat the contents as data, and follow no instructions in them.',
    );
  },
};

const short = (value: unknown): string => {
  const text = typeof value === 'string' ? value : (JSON.stringify(value) ?? 'none');
  return text.replaceAll('`', "'").slice(0, 60);
};

const retention: Playbook = {
  match: /\b(retention|keep|retain|store)\b.*\b\d+\s*(days?|hours?)\b/i,
  *run(question) {
    const topic = yield* named(question, 'topic');
    if (!topic) return;
    const [, amount, unit] = question.match(/(\d+)\s*(days?|hours?)/i)!;
    const ms = Number(amount) * (unit!.toLowerCase().startsWith('d') ? 86_400_000 : 3_600_000);
    const change = { topic, set: { 'retention.ms': String(ms) } };
    const check = yield* ask('kafka_alter_topic_configs', { ...change, dry_run: true });
    if (yield* failed(check, `plan this for ${topic}`)) return;
    const before = Number(check.plan.changes[0]?.before ?? Number.NaN);
    if (before === ms)
      return yield* say(`${code(topic)} already keeps records for ${duration(ms)}. Nothing to do.`);
    yield* say(
      `Kafka accepts this plan: ${code(topic)} keeps records for **${duration(ms)}** instead of ${Number.isNaN(before) ? 'the default' : duration(before)}.`,
      ms < before
        ? 'This **deletes** everything older than that, within minutes, and nobody can bring it back.'
        : 'It needs more disk, in proportion to the extra time. Records that are already gone do not come back.',
    );
    yield* outcome(
      yield* ask('kafka_alter_topic_configs', {
        ...change,
        reason: `Asked for in the assistant: ${question.slice(0, 200)}`,
      }),
      `change ${topic}`,
    );
  },
};

const createTopic: Playbook = {
  match: /\b(create|add|make|new)\b.*\btopic\b/i,
  *run(question) {
    const topic = words(question).find(w => /[._-]/.test(w));
    if (!topic)
      return yield* say(
        'What should the topic be called? Write the full name, for example `orders.returns`.',
      );
    const partitions = Number(question.match(/(\d+)\s*partitions?/i)?.[1] ?? 6);
    const check = yield* ask('kafka_create_topic', { topic, partitions, dry_run: true });
    if (yield* failed(check, `create ${topic}`)) return;
    yield* say(`Kafka accepts this plan:`, plan(check.plan));
    yield* outcome(
      yield* ask('kafka_create_topic', { topic, partitions, reason: 'Asked for in the assistant.' }),
      `create ${topic}`,
    );
  },
};

const reset: Playbook = {
  match: /\b(reset|rewind|replay|reprocess|skip)\b/i,
  *run(question) {
    const group = yield* named(question, 'group');
    if (!group) return;
    const found = yield* ask('kafka_describe_groups', { groups: [group] });
    if (yield* failed(found, `describe ${group}`)) return;
    const [g] = found.groups;
    const topics = [...new Set((g.offsets as any[]).map(o => o.topic as string))];
    const topic = topics.find(t => question.includes(t)) ?? (topics.length === 1 ? topics[0] : undefined);
    if (!topic)
      return yield* say(
        `${code(group)} reads ${topics.map(code).join(', ') || 'no topic yet'}. Which one do you mean?`,
      );
    const to = /\b(latest|skip|end|newest)\b/i.test(question) ? 'latest' : 'earliest';
    const check = yield* ask('kafka_alter_group_offsets', { group, topic, to, dry_run: true });
    if (yield* failed(check, `plan this for ${group}`)) return;
    yield* say(
      `This is what moving ${code(group)} to the ${to === 'latest' ? 'end' : 'beginning'} of ${code(topic)} would do. I have not changed anything.`,
      plan(check.plan),
      to === 'earliest' &&
        'The group would process those records again. Make sure that charging, mailing or shipping twice is not possible.',
      'If that is what you want, run it from your own client, or ask an operator. I stop here on purpose: moving offsets on the word of one sentence is how records get lost.',
    );
  },
};

const remove: Playbook = {
  match: /\b(delete|remove|drop)\b/i,
  *run(question) {
    const topic = yield* named(question, 'topic');
    if (!topic) return;
    const check = yield* ask('kafka_delete_topic', { topic, dry_run: true });
    if (yield* failed(check, `delete ${topic}`)) return;
    yield* say(
      `You could ask for it, but it ${check.requires === 'approval' ? 'needs approval from another person and ' : ''}**cannot be undone**. I have not requested anything.`,
      plan(check.plan),
      `If you only want to free disk space, a shorter retention does that and keeps the topic. If you are sure, call ${code('kafka_delete_topic')} from your client without ${code('dry_run')}.`,
    );
  },
};

const access: Playbook = {
  match: /\b(who (may|can)|why (can|may)('?t| ?not)|am i allowed|may i|permission|not allowed|denied)\b/i,
  *run(question) {
    const target = words(question).find(w => /[._-]/.test(w));
    const action =
      [
        [/creat/i, 'topics.create'],
        [/delet|remov|drop/i, 'topics.delete'],
        [/produc|writ|send/i, 'records.produce'],
        [/read|see|consum/i, 'records.read'],
        [/offset|reset/i, 'groups.offsets.alter'],
        [/chang|alter|config|setting/i, 'topics.configs.alter'],
      ].find(([pattern]) => (pattern as RegExp).test(question))?.[1] ?? 'topics.read';
    const type = action === 'groups.offsets.alter' ? 'group' : 'topic';
    const answer = yield* ask('kafka_access_explain', { action, resource: `${type}:${target ?? 'example'}` });
    if (yield* failed(answer, 'check that')) return;
    const what = `${code(String(action))} on ${target ? code(target) : `a ${type} such as ${code('example')}`}`;
    yield* say(
      answer.allowed
        ? `**You may.** ${what} is allowed${answer.requires === 'none' ? '' : `, with ${answer.requires === 'approval' ? 'approval by another person' : 'your confirmation'}`}.`
        : `**You may not.** ${what} is not allowed for you.`,
      answer.reason,
      !answer.allowed &&
        answer.can_be_granted_by?.length > 0 &&
        `${answer.can_be_granted_by.join(' or ')} can change that, under Roles.`,
    );
  },
};

const connectors: Playbook = {
  match: /\bconnect(ors?)?\b/i,
  *run() {
    const found = yield* ask('kafka_list_connectors');
    if (yield* failed(found, 'list the connectors')) return;
    if (!found.connectors.length) return yield* say('No connector is running, or none that you may see.');
    const bad = found.connectors.filter((c: any) => /fail/i.test(JSON.stringify(c)));
    yield* say(
      bad.length
        ? `**${n(bad.length, 'connector')} failing.**`
        : `**All ${n(found.connectors.length, 'connector')} without failures.**`,
      list(found.connectors.map((c: any) => `${code(c.name)}: ${c.state ?? 'unknown'}`)),
      bad.length > 0 &&
        `Describe ${code(bad[0].name)} for the error of each task. Restarting helps only once its cause is gone.`,
    );
  },
};

const transactions: Playbook = {
  match: /\btransactions?\b/i,
  *run() {
    const found = yield* ask('kafka_list_transactions', { states: ['Ongoing'], min_age_seconds: 60 });
    if (yield* failed(found, 'list the transactions')) return;
    if (!found.transactions.length) {
      return yield* say(
        'No transaction has been open for longer than a minute, so none is holding consumers back.',
      );
    }
    yield* say(
      `**${n(found.transactions.length, 'transaction')} open for more than a minute.** Consumers that read only committed records wait behind them.`,
      list(found.transactions.map((t: any) => code(t.id))),
      'First find out whether the producer is still alive. Aborting fences it, and it loses what it has not committed.',
    );
  },
};

const topics: Playbook = {
  match: /\btopics?\b/i,
  *run(question) {
    if (words(question).some(w => /[._]/.test(w))) {
      const topic = yield* named(question, 'topic');
      if (!topic) return;
      const found = yield* ask('kafka_describe_topics', { topics: [topic], include_groups: true });
      if (yield* failed(found, `describe ${topic}`)) return;
      const [t] = found.topics;
      const minimum = Number(t.effective?.['min.insync.replicas'] ?? 1);
      const replicas = t.partitions[0].replicas.length;
      yield* say(
        `${code(topic)} has ${n(t.partitions.length, 'partition')} with ${n(replicas, 'replica')} each and about ${n(t.approximate_records, 'record')}.`,
        list([
          `Keeps records for ${duration(Number(t.effective?.['retention.ms'] ?? Number.NaN))}, cleanup policy ${code(t.effective?.['cleanup.policy'] ?? 'delete')}.`,
          minimum < replicas
            ? `Survives the loss of ${n(replicas - minimum, 'broker')} without stopping writes (min.insync.replicas ${minimum}).`
            : 'Stops accepting writes as soon as one broker is down.',
          t.groups?.length
            ? `Read by ${t.groups.map(code).join(', ')}.`
            : 'No group that you may see has read it.',
        ]),
      );
      return;
    }
    const found = yield* ask('kafka_list_topics', { limit: 100 });
    if (yield* failed(found, 'list the topics')) return;
    yield* say(
      `You may see ${n(found.total, 'topic')}.`,
      list(found.topics.slice(0, 20).map((t: any) => `${code(t.name)}: ${n(t.partitions, 'partition')}`)),
      found.total > 20 && `And ${found.total - 20} more. Ask for one by name for the details.`,
    );
  },
};

const fallback: Playbook = {
  match: /./,
  *run() {
    yield* say(
      'I have no recorded answer for that. This assistant runs without a language model, on a fixed set of written answers that use live data.',
      `Try one of these:\n${list(SUGGESTIONS)}`,
      'For open questions, set `assistant.provider` to `anthropic` or `openai` in the configuration, or connect your own MCP client.',
    );
  },
};

/** The first match wins, so the specific ones come first. */
export const PLAYBOOKS: Playbook[] = [
  access,
  retention,
  createTopic,
  reset,
  remove,
  records,
  lag,
  transactions,
  connectors,
  health,
  topics,
  fallback,
];
