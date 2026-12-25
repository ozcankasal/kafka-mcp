import { type FormEvent, type ReactNode, useEffect, useState } from 'react';
import { api, useApi } from '../api.ts';
import type { MaskingRule } from '../types.ts';
import {
  Button,
  Check,
  Dialog,
  Field,
  Loading,
  list,
  Problem,
  Section,
  useDoing,
  useSession,
} from '../ui.tsx';
import { Lines } from './roles.tsx';

interface Rules {
  rules: MaskingRule[];
  detectors: string[];
}

type Part =
  | { format: 'null' }
  | { format: 'json'; data: unknown }
  | { format: 'text'; data: string }
  | { format: 'binary'; bytes: number }
  | { format: 'withheld'; bytes: number; reason: string };

const DETECTOR: Record<string, string> = {
  email: 'Email addresses in any field',
  card: 'Payment card numbers in any field',
  iban: 'Bank accounts (IBAN) in any field',
  phone: 'Phone numbers in any field',
};
const MODE: Record<string, string> = {
  redact: 'are removed',
  hash: 'become a code that is the same for the same value',
  partial: 'keep only their last characters',
};

const SAMPLE = JSON.stringify(
  {
    id: 'cust-17',
    name: 'Ada',
    email: 'ada.17@example.com',
    phone: '+90 555 117 37 27',
    card: '4242 4242 4242 4242',
    address: { city: 'Izmir', postcode: '35220' },
    note: 'Prefers a call. Second address: ada@example.org',
  },
  null,
  2,
);

const EMPTY: Omit<MaskingRule, 'id'> = {
  name: '',
  clusters: ['*'],
  topics: ['*'],
  mode: 'redact',
  enabled: true,
};

export function Protection() {
  const { clusters } = useSession();
  const rules = useApi<Rules>('/masking');
  const [editing, setEditing] = useState<Partial<MaskingRule>>();
  const [topic, setTopic] = useState('customers.profile');
  const [cluster, setCluster] = useState(clusters[0]?.id ?? '');
  const [sample, setSample] = useState(SAMPLE);
  const [typing, setTyping] = useState(false);
  const [result, setResult] = useState<{ value: Part; masked_by: string[] }>();
  const [error, setError] = useState<Error>();
  const version = JSON.stringify(rules.data?.rules);

  // Changed rules change the result.
  useEffect(() => {
    let current = true;
    const timer = setTimeout(() => {
      api<{ value: Part; masked_by: string[] }>('POST', '/masking/preview', {
        cluster,
        topic,
        value: sample,
      }).then(
        r => {
          if (!current) return;
          setResult(r);
          setError(undefined);
        },
        e => current && setError(e),
      );
    }, 200);
    return () => {
      current = false;
      clearTimeout(timer);
    };
  }, [cluster, topic, sample, version]);

  let parsed: unknown;
  try {
    parsed = JSON.parse(sample);
  } catch {
    parsed = undefined;
  }

  return (
    <div className="stack wide">
      <div className="stack">
        <h1>Data protection</h1>
        <p>
          These rules change what leaves this gateway, for people and for agents. The records in Kafka stay as
          they are. A record that the rules cannot look into is held back.
        </p>
      </div>

      <div className="stack">
        <div className="columns">
          <Field label="Topic">
            <input className="mono" value={topic} onChange={e => setTopic(e.target.value)} />
          </Field>
          {clusters.length > 1 && (
            <Field label="Cluster">
              <select value={cluster} onChange={e => setCluster(e.target.value)}>
                {clusters.map(c => (
                  <option key={c.id} value={c.id}>
                    {c.name}
                  </option>
                ))}
              </select>
            </Field>
          )}
        </div>
        <div className="split even">
          <Section
            title="In Kafka"
            aside={
              <Button tone="plain" onClick={() => setTyping(!typing)}>
                {typing ? 'Done' : 'Paste another record'}
              </Button>
            }
          >
            {typing || parsed === undefined || typeof parsed !== 'object' ? (
              <Field label="A record" hint="It is only used here, and never stored.">
                <textarea
                  className="mono"
                  rows={14}
                  value={sample}
                  spellCheck={false}
                  onChange={e => setSample(e.target.value)}
                />
              </Field>
            ) : (
              <>
                <div className="record">
                  <Tree
                    value={parsed}
                    leaf={(value, path) => (
                      <button
                        type="button"
                        className="pickable"
                        aria-label={`Protect ${path}: ${JSON.stringify(value)}`}
                        onClick={() =>
                          setEditing({ ...EMPTY, name: `${path} of ${topic}`, topics: [topic], field: path })
                        }
                      >
                        {JSON.stringify(value)}
                      </button>
                    )}
                  />
                </div>
                <p className="small muted">Choose a value to protect it.</p>
              </>
            )}
          </Section>
          <Section title="What agents get">
            {error && <Problem error={error} />}
            {result && (
              <>
                <div className="record">
                  <Protected part={result.value} by={result.masked_by} />
                </div>
                <p className="small muted">
                  {result.masked_by.length
                    ? `Protected by ${list(result.masked_by)}.`
                    : 'No rule applies here.'}
                </p>
              </>
            )}
          </Section>
        </div>
      </div>

      <Section title="Rules" aside={<Button onClick={() => setEditing({ ...EMPTY })}>Add a rule</Button>}>
        <Loading from={rules} what="the rules">
          {data => (
            <>
              <ul className="list">
                {data.rules.map(r => (
                  <li key={r.id} className="item">
                    <div className="row apart">
                      <div>
                        <strong>{r.name}</strong>
                        {!r.enabled && <span className="muted"> (switched off)</span>}
                        <div className="small muted">
                          {r.detector ? (
                            DETECTOR[r.detector]
                          ) : (
                            <>
                              Field <code>{r.field}</code>
                            </>
                          )}{' '}
                          {r.detector
                            ? MODE[r.mode]
                            : MODE[r.mode]
                                ?.replace(/^are/, 'is')
                                .replace(/^become/, 'becomes')
                                .replace(/^keep only their/, 'keeps only its')}
                          , on {r.topics.includes('*') ? 'every topic' : list(r.topics)}.
                        </div>
                      </div>
                      <Button onClick={() => setEditing(r)}>
                        Change<span className="visually-hidden"> {r.name}</span>
                      </Button>
                    </div>
                  </li>
                ))}
              </ul>
              {editing && (
                <Edit
                  rule={editing}
                  detectors={data.detectors}
                  onClose={() => setEditing(undefined)}
                  onDone={() => {
                    setEditing(undefined);
                    rules.reload();
                  }}
                />
              )}
            </>
          )}
        </Loading>
      </Section>
    </div>
  );
}

function Tree({
  value,
  leaf,
  path = '',
}: {
  value: unknown;
  leaf(value: unknown, path: string): ReactNode;
  path?: string;
}) {
  if (value === null || typeof value !== 'object') return <>{leaf(value, path)}</>;
  const [open, close] = Array.isArray(value) ? ['[', ']'] : ['{', '}'];
  return (
    <>
      {open}
      <div className="nest">
        {Object.entries(value).map(([key, item]) => (
          <div key={key}>
            {!Array.isArray(value) && <span className="muted">{key}: </span>}
            <Tree
              value={item}
              leaf={leaf}
              path={[path, Array.isArray(value) ? '*' : key].filter(Boolean).join('.')}
            />
          </div>
        ))}
      </div>
      {close}
    </>
  );
}

function Protected({ part, by }: { part: Part; by: string[] }) {
  if (part.format === 'json')
    return <Tree value={part.data} leaf={value => <Bars text={JSON.stringify(value) ?? 'null'} by={by} />} />;
  if (part.format === 'text') return <Bars text={part.data} by={by} />;
  if (part.format === 'withheld')
    return (
      <>
        <span className="solid">held back, {part.bytes} bytes</span>
        <p>{part.reason}</p>
      </>
    );
  if (part.format === 'binary') return <>{part.bytes} bytes that are not text</>;
  return <>nothing</>;
}

/** What a rule replaced is printed as a solid bar, like ink over a line on paper. */
function Bars({ text, by }: { text: string; by: string[] }) {
  const names = [...by, 'masked'].map(name => `\\[${RegExp.escape(name)}\\]`);
  const parts = text.split(
    new RegExp(`(${[...names, 'hash:[0-9a-f]{16}', '[*•]{2,}[\\w ]*'].join('|')})`, 'g'),
  );
  return (
    <>
      {parts.map((part, i) =>
        i % 2 ? (
          <span key={i} className="solid">
            {part}
          </span>
        ) : (
          part
        ),
      )}
    </>
  );
}

function Edit({
  rule,
  detectors,
  onClose,
  onDone,
}: {
  rule: Partial<MaskingRule>;
  detectors: string[];
  onClose(): void;
  onDone(): void;
}) {
  const [draft, setDraft] = useState(rule);
  const [by, setBy] = useState<'field' | 'detector'>(rule.detector ? 'detector' : 'field');
  const doing = useDoing();
  const submit = (event: FormEvent) => {
    event.preventDefault();
    const { id, field, detector, ...rest } = draft;
    const body = { ...rest, ...(by === 'field' ? { field } : { detector: detector ?? detectors[0] }) };
    void doing.run(async () => {
      await (id ? api('PUT', `/masking/${id}`, body) : api('POST', '/masking', body));
      onDone();
    });
  };
  const remove = () =>
    doing.run(async () => {
      await api('DELETE', `/masking/${draft.id}`);
      onDone();
    });
  return (
    <Dialog title={draft.id ? 'Change the rule' : 'Add a rule'} onClose={onClose}>
      <form className="stack" onSubmit={submit}>
        <Field label="Name" hint="Agents see this name next to a protected value.">
          <input
            value={draft.name ?? ''}
            required
            onChange={e => setDraft({ ...draft, name: e.target.value })}
          />
        </Field>
        <Field label="What it protects">
          <select
            value={by === 'field' ? '' : (draft.detector ?? detectors[0])}
            onChange={e => {
              setBy(e.target.value ? 'detector' : 'field');
              if (e.target.value) setDraft({ ...draft, detector: e.target.value });
            }}
          >
            <option value="">One field of the record</option>
            {detectors.map(d => (
              <option key={d} value={d}>
                {DETECTOR[d] ?? d}
              </option>
            ))}
          </select>
        </Field>
        {by === 'field' && (
          <Field label="Field" hint="With dots, such as address.city. * is any one level, ** any depth.">
            <input
              className="mono"
              value={draft.field ?? ''}
              required
              onChange={e => setDraft({ ...draft, field: e.target.value })}
            />
          </Field>
        )}
        <Field label="What happens to it">
          <select
            value={draft.mode}
            onChange={e => setDraft({ ...draft, mode: e.target.value as MaskingRule['mode'] })}
          >
            <option value="redact">It is removed</option>
            <option value="hash">
              It becomes a code, the same for the same value, so that counting works
            </option>
            <option value="partial">Only its last characters stay</option>
          </select>
        </Field>
        <Lines
          label="Topics"
          hint="One per line. * stands for any text."
          value={draft.topics ?? ['*']}
          onChange={topics => setDraft({ ...draft, topics })}
        />
        <Check
          label="Switched on"
          checked={draft.enabled ?? true}
          onChange={enabled => setDraft({ ...draft, enabled })}
        />
        {doing.error && <Problem error={doing.error} />}
        <div className="row apart">
          {draft.id ? (
            <Button tone="refuse" onClick={remove} busy={doing.busy}>
              Delete the rule
            </Button>
          ) : (
            <span />
          )}
          <span className="row">
            <Button onClick={onClose}>Cancel</Button>
            <Button type="submit" tone="primary" busy={doing.busy}>
              Save
            </Button>
          </span>
        </div>
      </form>
    </Dialog>
  );
}
