import { type FormEvent, type ReactNode, useEffect, useState } from 'react';
import { api, useApi } from '../api.ts';
import { go, Link, useRoute } from '../router.tsx';
import type { Decision, Grant, Requirement, Role } from '../types.ts';
import {
  Button,
  Check,
  count,
  Dialog,
  Field,
  Loading,
  list,
  Moment,
  Problem,
  Scroll,
  Status,
  useDoing,
  useMay,
  useSession,
} from '../ui.tsx';

interface RolesData {
  roles: Role[];
  actions: Record<string, string>;
  resource_types: string[];
}

// One grant in words

const AREAS: Record<string, string> = {
  cluster: 'the cluster itself',
  topics: 'topics',
  records: 'records',
  groups: 'groups',
  transactions: 'transactions',
  acls: 'ACLs',
  credentials: 'credentials',
  quotas: 'quotas',
  connectors: 'connectors',
  schemas: 'schemas',
  gateway: 'this gateway',
};
const VERBS: Record<string, string> = {
  'records.read': 'read records',
  'records.read_unmasked': 'read records without protection',
  'records.produce': 'write records',
  'records.consume_shared': 'consume through share groups',
  'records.delete': 'delete records',
  'cluster.read': 'see the cluster',
  'cluster.configs.read': 'see cluster settings',
  'topics.read': 'see topics',
  'topics.create': 'create topics',
  'topics.delete': 'delete topics',
  'topics.configs.alter': 'change topic settings',
  'topics.partitions.add': 'add partitions',
  'topics.partitions.reassign': 'move partitions',
  'topics.leaders.elect': 'elect leaders',
  'groups.read': 'see groups',
  'groups.offsets.alter': 'reset offsets',
  'groups.members.remove': 'remove group members',
  'groups.delete': 'delete groups',
  'transactions.read': 'see transactions',
  'transactions.abort': 'abort transactions',
  'quotas.read': 'see quotas',
  'connectors.read': 'see connectors',
  'connectors.control': 'pause and restart connectors',
  'schemas.read': 'see schemas',
  'schemas.register': 'register schemas',
  'gateway.audit.read': 'read the audit log',
  'gateway.approvals.decide': 'decide about requests',
  'gateway.principals.manage': 'manage people and agents',
  'gateway.roles.manage': 'manage roles',
  'gateway.masking.manage': 'manage data protection',
};

const verb = (action: string): string => {
  if (action === '*') return 'do everything in Kafka, except reading without protection';
  if (action === '*.read') return 'see everything in Kafka and read records';
  if (action.endsWith('.*')) {
    const area = action.slice(0, -2);
    return `do everything with ${AREAS[area] ?? area}`;
  }
  return VERBS[action] ?? action.replaceAll('.', ' ').replaceAll('_', ' ');
};

export function sentence(grant: Grant): string {
  const where = grant.resources.includes('*')
    ? ''
    : ` on ${list(grant.resources.map(r => r.replace(':', ' ')))}`;
  const clusters = grant.clusters.includes('*') ? '' : ` in ${list(grant.clusters)}`;
  const limits = [
    grant.requires === 'approval' && 'with approval by another person',
    grant.requires === 'confirm' && 'with confirmation',
    grant.breakGlass && 'or alone in an emergency',
    grant.maxRecords && `at most ${count(grant.maxRecords, 'record')} at a time`,
  ].filter(Boolean);
  return `${grant.effect === 'deny' ? 'May never' : 'May'} ${list(grant.actions.map(verb))}${where}${clusters}${limits.length ? `, ${limits.join(', ')}` : ''}.`;
}

// The page

const NEW: Role = {
  name: '',
  description: '',
  grants: [{ effect: 'allow', actions: ['topics.read'], clusters: ['*'], resources: ['topic:*'] }],
};

export function Roles() {
  const { path } = useRoute();
  const may = useMay();
  const roles = useApi<RolesData>('/roles');
  const name = path[1] ?? roles.data?.roles[0]?.name;
  return (
    <div className="stack">
      <h1>Roles</h1>
      <p>A role is a list of rules. Whatever no rule allows is refused, and a “never” beats every “may”.</p>
      <Loading from={roles} what="the roles">
        {data => {
          const role = name === 'new' ? NEW : data.roles.find(r => r.name === name);
          return (
            <div className="split">
              <nav aria-label="Roles" className="stack">
                <ul className="list">
                  {data.roles.map(r => (
                    <li key={r.name}>
                      <Link
                        className="item"
                        href={`/roles/${r.name}`}
                        aria-current={r.name === name ? 'true' : undefined}
                      >
                        <strong>{r.name}</strong>
                        <div className="small muted">{r.description}</div>
                      </Link>
                    </li>
                  ))}
                </ul>
                {may('gateway.roles.manage') && (
                  <div>
                    <Button onClick={() => go('/roles/new')}>Add a role</Button>
                  </div>
                )}
              </nav>
              {role ? (
                <Editor
                  key={`${name} ${JSON.stringify(role)}`}
                  role={role}
                  isNew={name === 'new'}
                  data={data}
                  reload={roles.reload}
                />
              ) : (
                <p className="muted">
                  {data.roles.length
                    ? 'That role does not exist, or it is not one of yours.'
                    : 'You have no role yet. Ask an administrator for one.'}
                </p>
              )}
            </div>
          );
        }}
      </Loading>
    </div>
  );
}

function Editor({
  role,
  isNew,
  data,
  reload,
}: {
  role: Role;
  isNew: boolean;
  data: RolesData;
  reload(): void;
}) {
  const may = useMay();
  const editable = may('gateway.roles.manage');
  const [draft, setDraft] = useState(role);
  const [editing, setEditing] = useState<number>();
  const [decided, setDecided] = useState<Decision>();
  const [deleting, setDeleting] = useState(false);
  const [replayed, setReplayed] = useState<Replay>();
  const doing = useDoing();
  const changed = JSON.stringify(draft) !== JSON.stringify(role);
  const setGrant = (index: number, grant: Grant | undefined) =>
    setDraft({
      ...draft,
      grants: grant
        ? Object.assign([...draft.grants], { [index]: grant })
        : draft.grants.filter((_, i) => i !== index),
    });

  const save = () =>
    doing.run(async () => {
      await api('PUT', `/roles/${draft.name}`, { description: draft.description, grants: draft.grants });
      reload();
      setReplayed(undefined);
      go(`/roles/${draft.name}`, { replace: true });
    });
  /** Nothing is saved before its effect on real calls was on the screen. */
  const review = () =>
    doing.run(async () => {
      if (isNew) {
        await api('PUT', `/roles/${draft.name}`, { description: draft.description, grants: draft.grants });
        reload();
        go(`/roles/${draft.name}`, { replace: true });
      } else
        setReplayed(await api<Replay>('POST', '/roles/replay', { name: role.name, grants: draft.grants }));
    });
  const remove = () =>
    doing.run(async () => {
      await api('DELETE', `/roles/${role.name}`);
      setDeleting(false);
      reload();
      go('/roles', { replace: true });
    });

  return (
    <div className="stack wide">
      <div className="stack">
        {isNew ? (
          <div className="columns">
            <Field label="Name" hint="Small letters, digits and hyphens.">
              <input
                value={draft.name}
                autoFocus
                pattern="[a-z0-9-]+"
                onChange={e => setDraft({ ...draft, name: e.target.value })}
              />
            </Field>
            <Field label="What is it for?">
              <input
                value={draft.description}
                onChange={e => setDraft({ ...draft, description: e.target.value })}
              />
            </Field>
          </div>
        ) : (
          <div className="section-head">
            <h2>{role.name}</h2>
            {editable && (
              <Button tone="plain" onClick={() => setDeleting(true)}>
                Delete
              </Button>
            )}
          </div>
        )}
        <ol className="list bands">
          {draft.grants.map((grant, i) => (
            <li key={i} className="item" aria-current={decided?.matched?.index === i ? 'true' : undefined}>
              {editing === i ? (
                <GrantForm
                  grant={grant}
                  data={data}
                  onChange={g => setGrant(i, g)}
                  onDone={() => setEditing(undefined)}
                  onRemove={() => {
                    setGrant(i, undefined);
                    setEditing(undefined);
                  }}
                />
              ) : (
                <div className="row apart">
                  <span style={{ flex: 1 }}>
                    <span className="muted">{i + 1}.</span> {sentence(grant)}
                  </span>
                  {editable && (
                    <Button tone="plain" onClick={() => setEditing(i)}>
                      Change<span className="visually-hidden"> rule {i + 1}</span>
                    </Button>
                  )}
                </div>
              )}
            </li>
          ))}
        </ol>
        {editable && (
          <div className="row apart">
            <Button
              onClick={() => {
                setDraft({ ...draft, grants: [...draft.grants, NEW.grants[0]!] });
                setEditing(draft.grants.length);
              }}
            >
              Add a rule
            </Button>
            {(changed || isNew) && (
              <span className="row">
                {!isNew && (
                  <Button
                    onClick={() => {
                      setDraft(role);
                      setEditing(undefined);
                      setReplayed(undefined);
                    }}
                  >
                    Discard
                  </Button>
                )}
                <Button tone="primary" onClick={review} busy={doing.busy} disabled={!draft.name}>
                  {isNew ? 'Create the role' : 'See the effect'}
                </Button>
              </span>
            )}
          </div>
        )}
        {doing.error && !deleting && <Problem error={doing.error} />}
        {replayed && changed && <Effect replay={replayed} onSave={save} busy={doing.busy} />}
      </div>
      {editable && <Simulator role={draft} data={data} decided={decided} onDecided={setDecided} />}
      {deleting && (
        <Dialog title={`Delete the role ${role.name}?`} onClose={() => setDeleting(false)}>
          <p>Take it away from everybody first. A role that somebody still has cannot be deleted.</p>
          {doing.error && <Problem error={doing.error} />}
          <div className="row end">
            <Button onClick={() => setDeleting(false)}>Keep it</Button>
            <Button tone="refuse" onClick={remove} busy={doing.busy}>
              Delete the role
            </Button>
          </div>
        </Dialog>
      )}
    </div>
  );
}

interface Replay {
  replayed: number;
  affected: number;
  differences: {
    seq: number;
    at: number;
    principal: string;
    operation: string;
    resources: string[];
    today: string;
    draft: string;
  }[];
}

const RESULT: Record<string, string> = {
  allowed: 'allowed',
  confirm: 'allowed after confirmation',
  approval: 'waits for approval',
  refused: 'refused',
};

function Effect({ replay, onSave, busy }: { replay: Replay; onSave(): void; busy: boolean }) {
  const { differences } = replay;
  return (
    <div className="sheet stack">
      <h3>
        {differences.length === 0
          ? 'None of the last calls would have ended differently'
          : `${count(differences.length, 'call')} would have ended differently`}
      </h3>
      <p className="small muted">
        Compared with the last {count(replay.replayed, 'call')}, of which {replay.affected} came from people
        or agents with this role.
      </p>
      {differences.length > 0 && (
        <Scroll>
          <table>
            <thead>
              <tr>
                <th scope="col">Time</th>
                <th scope="col">Who</th>
                <th scope="col">What</th>
                <th scope="col">Today</th>
                <th scope="col">With this change</th>
              </tr>
            </thead>
            <tbody>
              {differences.slice(0, 50).map(d => (
                <tr key={d.seq}>
                  <td>
                    <Moment at={d.at} />
                  </td>
                  <td>{d.principal}</td>
                  <td>
                    <code>{d.operation}</code> {d.resources.join(', ')}
                  </td>
                  <td>{RESULT[d.today]}</td>
                  <td>
                    <strong>{RESULT[d.draft]}</strong>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </Scroll>
      )}
      <div className="row end">
        <Button tone="primary" onClick={onSave} busy={busy}>
          Save the role
        </Button>
      </div>
    </div>
  );
}

function Simulator({
  role,
  data,
  decided,
  onDecided,
}: {
  role: Role;
  data: RolesData;
  decided: Decision | undefined;
  onDecided(decision: Decision | undefined): void;
}) {
  const { clusters } = useSession();
  const [question, setQuestion] = useState({
    action: 'topics.delete',
    resource: 'topic:orders.created',
    cluster: clusters[0]?.id ?? '',
  });
  const [error, setError] = useState<Error>();
  const body = JSON.stringify({ role: { name: role.name || 'new', grants: role.grants }, ...question });
  // The body holds everything that matters.
  useEffect(() => {
    let current = true;
    const timer = setTimeout(() => {
      api<Decision>('POST', '/roles/simulate', JSON.parse(body)).then(
        d => {
          if (!current) return;
          onDecided(d);
          setError(undefined);
        },
        e => {
          if (!current) return;
          onDecided(undefined);
          setError(e);
        },
      );
    }, 200);
    return () => {
      current = false;
      clearTimeout(timer);
    };
  }, [body]);

  return (
    <section className="stack" aria-label="Try the role">
      <div className="section-head">
        <h2>Try it</h2>
        <span className="small muted">The same check that every call goes through.</span>
      </div>
      <div className="columns">
        <Field label="May somebody with this role">
          <select
            value={question.action}
            onChange={e => setQuestion({ ...question, action: e.target.value })}
          >
            {Object.entries(data.actions).map(([name, words]) => (
              <option key={name} value={name}>
                {words}
              </option>
            ))}
          </select>
        </Field>
        <Field label="On">
          <input
            className="mono"
            value={question.resource}
            onChange={e => setQuestion({ ...question, resource: e.target.value })}
          />
        </Field>
        <Field label="In">
          <select
            value={question.cluster}
            onChange={e => setQuestion({ ...question, cluster: e.target.value })}
          >
            {clusters.map(c => (
              <option key={c.id} value={c.id}>
                {c.name}
              </option>
            ))}
          </select>
        </Field>
      </div>
      <div role="status">
        {error && <Problem error={error} />}
        {decided && (
          <Status kind={!decided.allowed ? 'refused' : decided.requires === 'none' ? 'allowed' : 'waiting'}>
            <span style={{ whiteSpace: 'normal' }}>
              <strong>
                {!decided.allowed
                  ? 'No.'
                  : decided.requires === 'none'
                    ? 'Yes.'
                    : decided.requires === 'approval'
                      ? 'Yes, after another person approved it.'
                      : 'Yes, after a confirmation.'}
              </strong>{' '}
              {decided.matched ? `Rule ${decided.matched.index + 1} decides this.` : 'No rule allows it.'}
            </span>
          </Status>
        )}
      </div>
    </section>
  );
}

function GrantForm({
  grant,
  data,
  onChange,
  onDone,
  onRemove,
}: {
  grant: Grant;
  data: RolesData;
  onChange(grant: Grant): void;
  onDone(): void;
  onRemove(): void;
}) {
  const { clusters } = useSession();
  const areas = Map.groupBy(Object.entries(data.actions), ([name]) => name.split('.')[0]!);
  const has = (action: string) => grant.actions.includes(action);
  const toggle = (action: string, on: boolean) =>
    onChange({
      ...grant,
      actions: on ? [...grant.actions, action] : grant.actions.filter(a => a !== action),
    });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    onDone();
  };
  const all = has('*');
  return (
    <form className="stack" onSubmit={submit}>
      <p>
        <strong>
          {grant.actions.length ? sentence(grant) : 'Choose at least one thing that this rule is about.'}
        </strong>
      </p>
      <fieldset className="row">
        <legend className="visually-hidden">Kind of rule</legend>
        {(['allow', 'deny'] as const).map(effect => (
          <label key={effect} className="check">
            <input
              type="radio"
              name="effect"
              checked={grant.effect === effect}
              onChange={() => onChange({ ...grant, effect })}
            />
            {effect === 'allow' ? 'May' : 'May never'}
          </label>
        ))}
      </fieldset>
      <Check label="Do everything in Kafka" checked={all} onChange={on => toggle('*', on)} />
      <div className="columns">
        {[...areas].map(([area, actions]) => (
          <details key={area} open={actions.some(([a]) => has(a)) || has(`${area}.*`)}>
            <summary>{(AREAS[area] ?? area).replace(/^./, c => c.toUpperCase())}</summary>
            <Check
              label="Everything here"
              checked={has(`${area}.*`)}
              disabled={all && area !== 'gateway'}
              onChange={on => toggle(`${area}.*`, on)}
            />
            {actions.map(([action, words]) => (
              <Check
                key={action}
                label={words}
                checked={has(action)}
                disabled={
                  action !== 'records.read_unmasked' && (has(`${area}.*`) || (all && area !== 'gateway'))
                }
                onChange={on => toggle(action, on)}
              />
            ))}
          </details>
        ))}
      </div>
      <div className="columns">
        <Lines
          label="On which resources"
          hint={
            <>
              One per line, as type:name with * for any text. Types: {data.resource_types.join(', ')}. A
              single * means all of them.
            </>
          }
          value={grant.resources}
          onChange={resources => onChange({ ...grant, resources })}
        />
        <Lines
          label="In which clusters"
          hint={`One per line. * means all. Yours: ${clusters.map(c => c.id).join(', ')}.`}
          value={grant.clusters}
          onChange={value => onChange({ ...grant, clusters: value })}
        />
      </div>
      {grant.effect === 'allow' && (
        <div className="columns">
          <Field label="Before a change runs">
            <select
              value={grant.requires ?? 'none'}
              onChange={e => onChange({ ...grant, requires: e.target.value as Requirement })}
            >
              <option value="none">Nobody has to agree</option>
              <option value="confirm">The person confirms it</option>
              <option value="approval">Another person approves it</option>
            </select>
          </Field>
          <Field label="Records per call" hint="Empty means the limit of the gateway.">
            <input
              type="number"
              min={1}
              value={grant.maxRecords ?? ''}
              onChange={e => {
                const { maxRecords: _, ...rest } = grant;
                onChange(e.target.value ? { ...rest, maxRecords: Number(e.target.value) } : rest);
              }}
            />
          </Field>
          {grant.requires === 'approval' && (
            <Check
              label="Skip the approval in an emergency"
              hint="People only, never agents. Each use has to be reviewed."
              checked={grant.breakGlass ?? false}
              onChange={breakGlass => onChange({ ...grant, breakGlass })}
            />
          )}
        </div>
      )}
      <div className="row apart">
        <Button tone="refuse" onClick={onRemove}>
          Remove the rule
        </Button>
        <Button type="submit" disabled={!grant.actions.length}>
          Done
        </Button>
      </div>
    </form>
  );
}

export function Lines({
  label,
  hint,
  value,
  onChange,
}: {
  label: string;
  hint?: ReactNode;
  value: string[];
  onChange(lines: string[]): void;
}) {
  const [text, setText] = useState(value.join('\n'));
  return (
    <Field label={label} hint={hint}>
      <textarea
        className="mono"
        value={text}
        rows={3}
        spellCheck={false}
        onChange={e => {
          setText(e.target.value);
          onChange(
            e.target.value
              .split('\n')
              .map(l => l.trim())
              .filter(Boolean),
          );
        }}
      />
    </Field>
  );
}
