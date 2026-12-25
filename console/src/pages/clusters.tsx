import { type FormEvent, useMemo, useState } from 'react';
import { api, useApi } from '../api.ts';
import { Link, setQuery, useRoute } from '../router.tsx';
import type { Operation, Plan, Reply, Schema } from '../types.ts';
import {
  Button,
  Check,
  count,
  Data,
  Dialog,
  Empty,
  Field,
  Json,
  Loading,
  Problem,
  Scroll,
  Section,
  Status,
  Untrusted,
  useDoing,
  useSession,
} from '../ui.tsx';
import { PlanTable } from './approvals.tsx';

const TABS = [
  ['', 'Topics'],
  ['groups', 'Groups'],
  ['nodes', 'Nodes'],
  ['operations', 'All operations'],
  ['coverage', 'Kafka coverage'],
] as const;

export function Clusters() {
  const { path, query } = useRoute();
  const clusters = useSession().clusters.filter(c => c.usable);
  const tab = path[1] ?? '';
  const cluster = clusters.find(c => c.id === query.get('cluster')) ?? clusters[0];
  if (!cluster) {
    return (
      <div className="stack">
        <h1>Clusters</h1>
        <Empty action={<Link href="/roles">See your roles</Link>}>
          Your roles do not let you see or change anything in Kafka.
        </Empty>
      </div>
    );
  }
  const link = (to: string) => `/clusters${to ? `/${to}` : ''}?cluster=${cluster.id}`;
  return (
    <div className="stack">
      <div className="row apart">
        <h1>{cluster.name}</h1>
        {clusters.length > 1 && (
          <label>
            <span className="visually-hidden">Cluster</span>
            <select value={cluster.id} onChange={e => setQuery({ cluster: e.target.value })}>
              {clusters.map(c => (
                <option key={c.id} value={c.id}>
                  {c.name}
                </option>
              ))}
            </select>
          </label>
        )}
      </div>
      <p className="muted">
        {cluster.environment}
        {cluster.read_only && ', read-only in the configuration of the gateway'}
        {cluster.connect && ', with Kafka Connect'}
        {cluster.schema_registry && ', with a Schema Registry'}. Everything here runs with your own roles.
      </p>
      <nav className="tabs" aria-label="Parts of the cluster">
        {TABS.map(([to, title]) => (
          <Link key={to} href={link(to)} aria-current={tab === to ? 'page' : undefined}>
            {title}
          </Link>
        ))}
      </nav>
      <div className="stack" key={`${cluster.id}/${tab}`}>
        {tab === '' && <Topics cluster={cluster.id} />}
        {tab === 'groups' && <Groups cluster={cluster.id} />}
        {tab === 'nodes' && <Nodes cluster={cluster.id} />}
        {tab === 'operations' && <Operations cluster={cluster.id} />}
        {tab === 'coverage' && <CoverageTable cluster={cluster.id} />}
      </div>
    </div>
  );
}

/** Loads the answer of one read operation. */
function useOperation(name: string, input: Record<string, unknown>) {
  const [state, setState] = useState<{ key: string; reply?: Reply; error?: Error }>({ key: '' });
  const key = JSON.stringify([name, input]);
  if (state.key !== key) {
    setState({ key });
    api<Reply>('POST', `/operations/${name}`, { input }).then(
      reply => setState(s => (s.key === key ? { key, reply } : s)),
      error => setState(s => (s.key === key ? { key, error } : s)),
    );
  }
  return { ...state, reload: () => setState({ key: '' }) };
}

function Answer({
  from,
  children,
}: {
  from: ReturnType<typeof useOperation>;
  children(data: any): React.ReactNode;
}) {
  const { reply, error, reload } = from;
  if (error) return <Problem error={error} retry={reload} />;
  if (!reply) return <p className="muted">Asking Kafka…</p>;
  if (!reply.ok) return <Failure error={reply.error} />;
  return <>{children(reply.data)}</>;
}

function Failure({ error }: { error: Extract<Reply, { ok: false }>['error'] }) {
  const { details } = error;
  return (
    <div className="problem stack tight" role="alert">
      <p>{error.message}</p>
      {details?.missing_permission && (
        <p>
          It takes <code>{details.missing_permission}</code>.
          {details.can_be_granted_by?.length > 0 && (
            <> {details.can_be_granted_by.join(' or ')} can grant it.</>
          )}
        </p>
      )}
      {error.next?.hint && <p className="muted">{error.next.hint}</p>}
    </div>
  );
}

const run = (operation: string, input: Record<string, unknown>) =>
  `/clusters/operations?${new URLSearchParams({ run: operation, with: JSON.stringify(input) })}`;

function Search({ label, value, onChange }: { label: string; value: string; onChange(value: string): void }) {
  return (
    <Field label={label}>
      <input
        data-search
        className="mono"
        type="search"
        defaultValue={value}
        onChange={e => onChange(e.target.value)}
      />
    </Field>
  );
}

function Pages({ data, onNext }: { data: any; onNext(cursor: string): void }) {
  return data.next_cursor ? (
    <div>
      <Button onClick={() => onNext(data.next_cursor)}>Next page</Button>
    </div>
  ) : null;
}

function Topics({ cluster }: { cluster: string }) {
  const { query } = useRoute();
  const [contains, setContains] = useState('');
  const [cursor, setCursor] = useState<string>();
  const chosen = query.get('topic');
  const topics = useOperation('kafka_list_topics', {
    cluster,
    limit: 50,
    ...(contains ? { contains } : {}),
    ...(cursor ? { cursor } : {}),
  });
  if (chosen) return <Topic cluster={cluster} topic={chosen} />;
  return (
    <>
      <div className="columns">
        <Search
          label="Topics whose name contains"
          value={contains}
          onChange={v => {
            setCursor(undefined);
            setContains(v);
          }}
        />
      </div>
      <Answer from={topics}>
        {data => (
          <>
            <p className="small muted">{count(data.total ?? data.topics.length, 'topic')} that you may see</p>
            <Scroll>
              <table>
                <thead>
                  <tr>
                    <th scope="col">Topic</th>
                    <th scope="col" className="number">
                      Partitions
                    </th>
                    <th scope="col" className="number">
                      Replicas
                    </th>
                    <th scope="col">State</th>
                  </tr>
                </thead>
                <tbody>
                  {data.topics.map((t: any, i: number) => (
                    <tr key={t.name} className={i % 2 ? 'band' : undefined}>
                      <td>
                        <Link href={`/clusters?cluster=${cluster}&topic=${encodeURIComponent(t.name)}`}>
                          <code>{t.name}</code>
                        </Link>
                      </td>
                      <td className="number">{t.partitions}</td>
                      <td className="number">{t.replication ?? t.replicas}</td>
                      <td>
                        {t.under_replicated || t.offline ? (
                          <Status kind="refused">
                            {t.offline ? `${t.offline} offline` : `${t.under_replicated} not in sync`}
                          </Status>
                        ) : (
                          <span className="muted">in sync</span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </Scroll>
            <Pages data={data} onNext={setCursor} />
          </>
        )}
      </Answer>
    </>
  );
}

function Topic({ cluster, topic }: { cluster: string; topic: string }) {
  const details = useOperation('kafka_describe_topics', { cluster, topics: [topic], include_groups: true });
  const [records, setRecords] = useState(false);
  return (
    <div className="stack wide">
      <div className="stack">
        <p>
          <Link href={`/clusters?cluster=${cluster}`}>All topics</Link>
        </p>
        <Section
          title={<code>{topic}</code>}
          aside={
            <span className="row small">
              <Link
                href={run('kafka_alter_topic_configs', {
                  cluster,
                  topic,
                  set: { 'retention.ms': '604800000' },
                })}
              >
                Change settings
              </Link>
              <Link href={run('kafka_add_partitions', { cluster, topic, total: 12 })}>Add partitions</Link>
              <Link
                href={run('kafka_produce_records', { cluster, topic, records: [{ key: '', value: '' }] })}
              >
                Write a record
              </Link>
              <Link href={run('kafka_delete_topic', { cluster, topic })}>Delete</Link>
            </span>
          }
        >
          <Answer from={details}>{data => <Data value={data.topics[0]} />}</Answer>
        </Section>
      </div>
      <Section title="Latest records">
        {records ? (
          <Records cluster={cluster} topic={topic} />
        ) : (
          <div>
            <Button onClick={() => setRecords(true)}>Read the last 20 records</Button>
          </div>
        )}
      </Section>
    </div>
  );
}

function Records({ cluster, topic }: { cluster: string; topic: string }) {
  const records = useOperation('kafka_read_records', { cluster, topic, limit: 20 });
  return (
    <Answer from={records}>
      {data => (
        <Untrusted label="Written by whoever may write to this topic. Protected fields are replaced.">
          <Data value={data.records} />
        </Untrusted>
      )}
    </Answer>
  );
}

function Groups({ cluster }: { cluster: string }) {
  const { query } = useRoute();
  const [contains, setContains] = useState('');
  const [cursor, setCursor] = useState<string>();
  const chosen = query.get('group');
  const groups = useOperation('kafka_list_groups', {
    cluster,
    limit: 50,
    ...(contains ? { contains } : {}),
    ...(cursor ? { cursor } : {}),
  });
  if (chosen) return <Group cluster={cluster} group={chosen} />;
  return (
    <>
      <div className="columns">
        <Search
          label="Groups whose name contains"
          value={contains}
          onChange={v => {
            setCursor(undefined);
            setContains(v);
          }}
        />
      </div>
      <Answer from={groups}>
        {data => (
          <>
            <Scroll>
              <table>
                <thead>
                  <tr>
                    <th scope="col">Group</th>
                    <th scope="col">Type</th>
                    <th scope="col">State</th>
                    <th scope="col" className="number">
                      Behind
                    </th>
                    <th scope="col">Topics</th>
                  </tr>
                </thead>
                <tbody>
                  {data.groups.map((g: any, i: number) => (
                    <tr key={g.group} className={i % 2 ? 'band' : undefined}>
                      <td>
                        <Link
                          href={`/clusters/groups?cluster=${cluster}&group=${encodeURIComponent(g.group)}`}
                        >
                          <code>{g.group}</code>
                        </Link>
                      </td>
                      <td>{g.type}</td>
                      <td>{g.state}</td>
                      <td className="number">
                        {g.lag === null || g.lag === undefined ? 'unknown' : g.lag.toLocaleString('en-US')}
                      </td>
                      <td className="mono">{g.topics?.join(', ')}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </Scroll>
            {data.groups.length === 0 && <p className="muted">No group that you may see.</p>}
            <Pages data={data} onNext={setCursor} />
          </>
        )}
      </Answer>
    </>
  );
}

function Group({ cluster, group }: { cluster: string; group: string }) {
  const details = useOperation('kafka_describe_groups', { cluster, groups: [group] });
  return (
    <>
      <p>
        <Link href={`/clusters/groups?cluster=${cluster}`}>All groups</Link>
      </p>
      <Answer from={details}>
        {({ groups: [g] }) => (
          <Section
            title={<code>{group}</code>}
            aside={
              <Link
                className="small"
                href={run('kafka_alter_group_offsets', {
                  cluster,
                  group,
                  topic: g.offsets[0]?.topic ?? '',
                  to: 'latest',
                  dry_run: true,
                })}
              >
                Move its position
              </Link>
            }
          >
            {g.diagnosis.map((d: string) => (
              <p key={d} className="note">
                {d}
              </p>
            ))}
            <Data value={{ ...g, group: undefined, diagnosis: undefined }} />
          </Section>
        )}
      </Answer>
    </>
  );
}

function Nodes({ cluster }: { cluster: string }) {
  const nodes = useOperation('kafka_describe_cluster', { cluster });
  const disks = useOperation('kafka_describe_log_dirs', { cluster, top: 5 });
  return (
    <div className="stack wide">
      <Section title="Brokers and quorum">
        <Answer from={nodes}>{data => <Data value={data} />}</Answer>
      </Section>
      <Section title="Disks">
        <Answer from={disks}>{data => <Data value={data.brokers} />}</Answer>
      </Section>
    </div>
  );
}

// Every operation, with a form made from its schema

function Operations({ cluster }: { cluster: string }) {
  const { query } = useRoute();
  const operations = useApi<{ operations: Operation[] }>('/operations');
  const [search, setSearch] = useState('');
  const [all, setAll] = useState(false);
  const chosen = query.get('run');
  return (
    <Loading from={operations} what="the operations">
      {data => {
        const others = data.operations.filter(o => !o.offered).length;
        const fits = data.operations.filter(
          o =>
            (o.offered || all || search !== '' || o.name === chosen) &&
            `${o.name} ${o.title} ${o.description}`.toLowerCase().includes(search.toLowerCase()),
        );
        const operation = data.operations.find(o => o.name === chosen);
        return (
          <div className="split">
            <div className="stack">
              <Search label="Find an operation" value={search} onChange={setSearch} />
              {others > 0 && (
                <Check
                  label={`Show the ${others} that your roles leave out`}
                  checked={all}
                  onChange={setAll}
                />
              )}
              {[...Map.groupBy(fits, o => o.toolset)].map(([toolset, items]) => (
                <div key={toolset}>
                  <h2 className="section-head">{toolset}</h2>
                  <ul className="list">
                    {items.map(o => (
                      <li key={o.name}>
                        <Link
                          className="item small"
                          href={`/clusters/operations?${new URLSearchParams({ cluster, run: o.name })}`}
                          aria-current={o.name === chosen ? 'true' : undefined}
                        >
                          <strong>{o.title}</strong>
                          {!o.offered && <span className="muted"> (not in your roles)</span>}
                        </Link>
                      </li>
                    ))}
                  </ul>
                </div>
              ))}
            </div>
            {operation ? (
              <Runner
                key={`${operation.name}${query.get('with')}`}
                operation={operation}
                cluster={cluster}
                start={query.get('with')}
              />
            ) : (
              <p className="muted">
                These are the {data.operations.length - others} tools that an MCP client gets when it acts as
                you. Choose one to run it here.
              </p>
            )}
          </div>
        );
      }}
    </Loading>
  );
}

function Runner({
  operation,
  cluster,
  start,
}: {
  operation: Operation;
  cluster: string;
  start: string | null;
}) {
  const [input, setInput] = useState<Record<string, unknown>>(() => {
    try {
      return start ? JSON.parse(start) : operation.example;
    } catch {
      return operation.example;
    }
  });
  const [asJson, setAsJson] = useState(false);
  const [broken, setBroken] = useState<Record<string, boolean>>({});
  const [reply, setReply] = useState<Reply>();
  const [asked, setAsked] = useState<{ plan: Plan; fingerprint: string }>();
  const doing = useDoing();
  const complete = useMemo(
    () => ('cluster' in (operation.schema.properties ?? {}) ? { cluster, ...input } : input),
    [operation, cluster, input],
  );
  const execute = (extra: Record<string, unknown> = {}, confirmed?: string) =>
    doing.run(async () => {
      const answer = await api<Reply>('POST', `/operations/${operation.name}`, {
        input: { ...complete, ...extra },
        ...(confirmed ? { confirmed } : {}),
      });
      if (answer.ok && answer.data?.status === 'confirmation_required') {
        setAsked({ plan: answer.data.plan, fingerprint: answer.fingerprint! });
      } else {
        setAsked(undefined);
        setReply(answer);
      }
    });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    void execute();
  };
  const properties = Object.entries(operation.schema.properties ?? {}).filter(
    ([name]) => name !== 'cluster' && name !== 'dry_run',
  );
  const unusable = Object.values(broken).some(Boolean);
  return (
    <div className="stack wide">
      <form className="stack" onSubmit={submit}>
        <div className="section-head">
          <h2>{operation.title}</h2>
          <code>{operation.name}</code>
        </div>
        <p>{operation.description}</p>
        {asJson ? (
          <JsonField
            label="Input"
            value={input}
            onChange={(value, ok) => {
              setBroken({ ...broken, '': !ok });
              if (ok) setInput(value as Record<string, unknown>);
            }}
          />
        ) : (
          <div className="columns">
            {properties.map(([name, schema]) => (
              <Property
                key={name}
                name={name}
                schema={schema}
                required={operation.schema.required?.includes(name) ?? false}
                value={input[name]}
                onChange={(value, ok = true) => {
                  setBroken({ ...broken, [name]: !ok });
                  if (!ok) return;
                  const { [name]: _, ...rest } = input;
                  setInput(value === undefined ? rest : { ...rest, [name]: value });
                }}
              />
            ))}
            {properties.length === 0 && <p className="muted">It needs no input.</p>}
          </div>
        )}
        {doing.error && <Problem error={doing.error} />}
        <div className="row">
          {operation.kind === 'write' && (
            <Button onClick={() => execute({ dry_run: true })} busy={doing.busy} disabled={unusable}>
              Show the plan
            </Button>
          )}
          <Button type="submit" tone="primary" busy={doing.busy} disabled={unusable}>
            {operation.title}
          </Button>
          <Button tone="plain" onClick={() => setAsJson(!asJson)}>
            {asJson ? 'Edit as form' : 'Edit as JSON'}
          </Button>
        </div>
      </form>
      {reply && (
        <div role="status">
          <Result reply={reply} />
        </div>
      )}
      {asked && (
        <Dialog title={`${asked.plan.title}?`} onClose={() => setAsked(undefined)}>
          <PlanDetails plan={asked.plan} />
          {doing.error && <Problem error={doing.error} />}
          <div className="row end">
            <Button onClick={() => setAsked(undefined)}>Leave it as it is</Button>
            <Button tone="primary" busy={doing.busy} onClick={() => execute({}, asked.fingerprint)}>
              {operation.title}
            </Button>
          </div>
        </Dialog>
      )}
    </div>
  );
}

function PlanDetails({ plan }: { plan: Plan }) {
  return (
    <>
      {plan.losses?.map(l => (
        <p key={l} className="problem">
          {l}
        </p>
      ))}
      {plan.warnings?.map(w => (
        <p key={w} className="note">
          {w}
        </p>
      ))}
      <PlanTable change={{ plan }} />
    </>
  );
}

const OUTCOME: Record<string, [kind: string, words: string]> = {
  dry_run: ['allowed', 'This is the plan. Nothing has changed.'],
  approval_required: ['waiting', 'Nothing has changed yet. Another person has to approve this.'],
  confirmation_required: ['waiting', 'Nothing has changed yet. Confirm it under Approvals.'],
  verified: ['approved', 'Done, and read back to check.'],
  accepted_pending: ['approved', 'Kafka accepted it and is still working on it.'],
  failed: ['refused', 'It failed.'],
};

function Result({ reply }: { reply: Reply }) {
  const [raw, setRaw] = useState(false);
  if (!reply.ok) return <Failure error={reply.error} />;
  const { data } = reply;
  const outcome = reply.kind === 'write' ? OUTCOME[data.status] : undefined;
  const secret = data.result?.secret?.reveal_in_console as string | undefined;
  const body = raw ? <Json value={data} /> : reply.kind === 'read' ? <Data value={data} /> : null;
  return (
    <div className="stack">
      <div className="section-head">
        <h3>{outcome ? <Status kind={outcome[0]}>{outcome[1]}</Status> : 'Answer'}</h3>
        <Button tone="plain" onClick={() => setRaw(!raw)}>
          {raw ? 'Show as tables' : 'Show as JSON'}
        </Button>
      </div>
      {!raw && reply.kind === 'write' && (
        <>
          {data.summary && data.status !== 'dry_run' && <p>{data.summary}</p>}
          {data.change_request && (
            <p>
              <Link href={`/approvals/${data.change_request.id}`}>Open the request</Link>
            </p>
          )}
          {secret && (
            <p>
              <Link href={new URL(secret).pathname}>Show the secret once</Link>
            </p>
          )}
          {data.plan && data.status !== 'verified' && <PlanDetails plan={data.plan} />}
          {data.result && !secret && <Data value={data.result} />}
        </>
      )}
      {reply.untrusted ? (
        <Untrusted label="This contains text from Kafka. The gateway has not checked it.">{body}</Untrusted>
      ) : (
        body
      )}
    </div>
  );
}

const kindOf = (schema: Schema): string => {
  if (schema.enum) return 'enum';
  if (schema.type === 'boolean') return 'boolean';
  if (schema.type === 'integer' || schema.type === 'number') return 'number';
  if (schema.type === 'string') return 'string';
  if (schema.type === 'array' && ['string', 'integer', 'number'].includes(String(schema.items?.type)))
    return 'list';
  if (schema.anyOf?.every(s => ['string', 'integer', 'number'].includes(String(s.type ?? typeof s.const))))
    return 'loose';
  return 'json';
};

function Property({
  name,
  schema,
  required,
  value,
  onChange,
}: {
  name: string;
  schema: Schema;
  required: boolean;
  value: unknown;
  onChange(value: unknown, ok?: boolean): void;
}) {
  const label = (
    <>
      <code>{name}</code>
      {!required && <span className="small muted"> optional</span>}
    </>
  );
  const hint = [
    schema.description,
    schema.default !== undefined && `Default: ${JSON.stringify(schema.default)}.`,
  ]
    .filter(Boolean)
    .join(' ');
  const kind = kindOf(schema);
  if (kind === 'boolean')
    return (
      <Check
        label={<code>{name}</code>}
        hint={hint}
        checked={Boolean(value ?? schema.default)}
        onChange={v => onChange(v)}
      />
    );
  if (kind === 'json')
    return (
      <JsonField
        label={label}
        hint={hint}
        value={value}
        onChange={(v, ok) => onChange(v, ok)}
        optional={!required}
      />
    );
  return (
    <Field label={label} hint={hint}>
      {kind === 'enum' ? (
        <select
          value={String(value ?? '')}
          required={required}
          onChange={e => onChange(schema.enum!.find(o => String(o) === e.target.value))}
        >
          <option value="">
            {schema.default === undefined ? '' : `default (${String(schema.default)})`}
          </option>
          {schema.enum!.map(o => (
            <option key={String(o)}>{String(o)}</option>
          ))}
        </select>
      ) : (
        <input
          className="mono"
          type={kind === 'number' ? 'number' : 'text'}
          min={schema.minimum}
          required={required}
          defaultValue={Array.isArray(value) ? value.join(', ') : String(value ?? '')}
          onChange={e => {
            const text = e.target.value;
            if (!text) return onChange(undefined);
            const asNumber = (t: string) =>
              /^-?\d+$/.test(t) && Number.isSafeInteger(Number(t)) ? Number(t) : t;
            if (kind === 'number') onChange(Number(text));
            else if (kind === 'list') {
              const items = text
                .split(',')
                .map(t => t.trim())
                .filter(Boolean);
              onChange(schema.items?.type === 'string' ? items : items.map(asNumber));
            } else if (
              kind === 'loose' &&
              !schema.anyOf!.some(s => s.type === 'string' && s !== schema.anyOf![0])
            )
              onChange(schema.anyOf!.some(s => s.type === 'integer') ? asNumber(text) : text);
            else onChange(text);
          }}
        />
      )}
    </Field>
  );
}

function JsonField({
  label,
  hint,
  value,
  optional,
  onChange,
}: {
  label: React.ReactNode;
  hint?: string;
  value: unknown;
  optional?: boolean;
  onChange(value: unknown, ok: boolean): void;
}) {
  const [text, setText] = useState(value === undefined ? '' : JSON.stringify(value, null, 2));
  const [ok, setOk] = useState(true);
  return (
    <Field
      label={label}
      hint={ok ? hint : <span className="status refused">This is not valid JSON yet.</span>}
    >
      <textarea
        className="mono"
        rows={Math.min(12, text.split('\n').length + 1)}
        value={text}
        spellCheck={false}
        aria-invalid={!ok}
        onChange={e => {
          const next = e.target.value;
          setText(next);
          if (!next.trim() && optional) {
            setOk(true);
            return onChange(undefined, true);
          }
          try {
            const parsed = JSON.parse(next);
            setOk(true);
            onChange(parsed, true);
          } catch {
            setOk(false);
            onChange(undefined, false);
          }
        }}
      />
    </Field>
  );
}

// Coverage

interface Row {
  support: 'yes' | 'part' | 'internal' | 'no';
  operations: string[];
  note?: string;
}

interface CoverageData {
  kafka: (Row & { key: number; name: string })[];
  connect: (Row & { method: string; path: string })[];
  schema_registry: (Row & { method: string; path: string })[];
  reports: {
    cluster: string;
    error?: string;
    unknown_to_gateway?: { key: number; name: string }[];
    missing_on_broker?: { key: number; name: string }[];
  }[];
}

const SUPPORT: Record<Row['support'], [string, string]> = {
  yes: ['allowed', 'yes'],
  part: ['waiting', 'in part'],
  internal: ['allowed', 'used inside'],
  no: ['refused', 'left out'],
};

function CoverageTable({ cluster }: { cluster: string }) {
  const coverage = useApi<CoverageData>('/coverage');
  return (
    <Loading from={coverage} what="the coverage">
      {data => {
        const report = data.reports.find(r => r.cluster === cluster);
        const tables: [string, (Row & { label: string })[]][] = [
          ['Kafka protocol', data.kafka.map(r => ({ ...r, label: `${r.key} ${r.name}` }))],
          ['Kafka Connect', data.connect.map(r => ({ ...r, label: `${r.method} ${r.path}` }))],
          ['Schema Registry', data.schema_registry.map(r => ({ ...r, label: `${r.method} ${r.path}` }))],
        ];
        return (
          <div className="stack wide">
            <p role="status">
              {report?.error ??
                (report?.unknown_to_gateway?.length
                  ? `This cluster offers APIs that the gateway does not know: ${report.unknown_to_gateway.map(a => a.name).join(', ')}.`
                  : report?.missing_on_broker?.length
                    ? `This cluster is older than the gateway expects and does not offer ${report.missing_on_broker.map(a => a.name).join(', ')}.`
                    : 'Compared with this cluster: the gateway knows every API that it offers.')}
            </p>
            {tables.map(([title, rows]) => (
              <Section
                key={title}
                title={title}
                aside={
                  <span className="small muted">
                    {rows.filter(r => r.support === 'yes').length} supported,{' '}
                    {rows.filter(r => r.support === 'part').length} in part,{' '}
                    {rows.filter(r => r.support === 'no').length} left out
                  </span>
                }
              >
                <Scroll>
                  <table>
                    <thead>
                      <tr>
                        <th scope="col">API</th>
                        <th scope="col">Supported</th>
                        <th scope="col">With</th>
                        <th scope="col">Note</th>
                      </tr>
                    </thead>
                    <tbody>
                      {rows.map((r, i) => (
                        <tr key={r.label} className={i % 2 ? 'band' : undefined}>
                          <th scope="row">
                            <code>{r.label}</code>
                          </th>
                          <td>
                            <Status kind={SUPPORT[r.support][0]}>{SUPPORT[r.support][1]}</Status>
                          </td>
                          <td>
                            {r.operations.map(o => (
                              <div key={o}>
                                <Link href={run(o, {}).replace(/&with=.*/, '')}>
                                  <code>{o}</code>
                                </Link>
                              </div>
                            ))}
                          </td>
                          <td>{r.note}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </Scroll>
              </Section>
            ))}
          </div>
        );
      }}
    </Loading>
  );
}
