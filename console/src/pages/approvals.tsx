import { type FormEvent, useEffect, useState } from 'react';
import { api, useApi } from '../api.ts';
import { useRefresh } from '../live.tsx';
import { go, Link, useRoute } from '../router.tsx';
import type { AuditEntry, Change, ErrorBody, Grant } from '../types.ts';
import {
  Ago,
  Button,
  Data,
  duration,
  Empty,
  Field,
  Json,
  Loading,
  Moment,
  meaning,
  Problem,
  Scroll,
  Status,
  Untrusted,
  useDoing,
  useFreshPassword,
  useNow,
} from '../ui.tsx';
import { sentence } from './roles.tsx';

const STATE: Record<string, [mark: string, words: string]> = {
  pending: ['waiting', 'Waiting'],
  approved: ['approved', 'Approved, has not run yet'],
  executing: ['approved', 'Running'],
  succeeded: ['approved', 'Approved and done'],
  failed: ['refused', 'Approved, but failed'],
  unknown: ['refused', 'Approved, outcome unknown'],
  rejected: ['refused', 'Refused'],
  expired: ['refused', 'Expired'],
  void: ['refused', 'No longer valid'],
};

export function Approvals() {
  const { path } = useRoute();
  const all = useApi<{ changes: Change[] }>('/changes');
  useRefresh(e => Boolean(e.change_id), all.reload);
  const changes = all.data?.changes ?? [];
  const pending = changes.filter(c => c.status === 'pending');
  const done = changes.filter(c => c.status !== 'pending').slice(0, 50);
  const order = [...pending, ...done];
  const selected = path[1] ?? pending[0]?.id;

  // j and k walk through the queue.
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if ((event.target as HTMLElement).closest('input, textarea, select, dialog')) return;
      const step = { j: 1, k: -1 }[event.key];
      if (!step) return;
      const next = order[order.findIndex(c => c.id === selected) + step];
      if (next) go(`/approvals/${next.id}`, { replace: true });
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  });

  return (
    <div className="stack">
      <h1>Approvals</h1>
      <Loading from={all} what="the requests">
        {() =>
          order.length === 0 ? (
            <Empty action={<Link href="/roles">Look at the roles</Link>}>
              No change has needed a decision yet. A role can say that a change needs approval, and then every
              request for it waits here.
            </Empty>
          ) : (
            <div className="split">
              <nav aria-label="Requests" className="stack">
                <Queue title="Waiting" changes={pending} selected={selected} empty="Nothing is waiting." />
                {done.length > 0 && <Queue title="Decided" changes={done} selected={selected} />}
              </nav>
              {selected ? (
                <Sheet key={selected} id={selected} />
              ) : (
                <p className="muted">Choose a request to see what it did.</p>
              )}
            </div>
          )
        }
      </Loading>
    </div>
  );
}

function Queue({
  title,
  changes,
  selected,
  empty,
}: {
  title: string;
  changes: Change[];
  selected: string | undefined;
  empty?: string;
}) {
  return (
    <div>
      <h2 className="section-head">{title}</h2>
      {changes.length === 0 && <p className="muted item">{empty}</p>}
      <ul className="list">
        {changes.map(c => (
          <li key={c.id}>
            <Link
              className="item"
              href={`/approvals/${c.id}`}
              aria-current={c.id === selected ? 'true' : undefined}
            >
              <strong>{c.plan.title}</strong>
              <span className="row apart small">
                <Status kind={STATE[c.status]?.[0] ?? 'allowed'}>{c.requester?.name}</Status>
                <span className="muted">
                  <Ago at={c.created_at} />
                </span>
              </span>
            </Link>
          </li>
        ))}
      </ul>
    </div>
  );
}

interface Details {
  change: Change;
  grant: { role: string; number: number; text: Grant | null } | null;
  before: AuditEntry[];
  history: AuditEntry[];
}

function Sheet({ id }: { id: string }) {
  const details = useApi<Details>(`/changes/${id}`);
  useRefresh(e => e.change_id === id, details.reload);
  return (
    <Loading from={details} what="the request">
      {({ change, grant, before, history }) => {
        const [mark, words] = STATE[change.status] ?? ['allowed', change.status];
        const { plan } = change;
        return (
          <article className="sheet stack" aria-labelledby="request">
            <header className="stack tight">
              <Status kind={mark}>{words}</Status>
              <h2 id="request">
                {plan.title} on {change.cluster}
              </h2>
              <p>
                <strong>{change.requester?.name ?? 'Somebody who no longer exists'}</strong>
                {change.owner && <>, an agent that {change.owner.name} answers for,</>} asked{' '}
                <Ago at={change.created_at} />.
                {grant?.text && (
                  <>
                    {' '}
                    Role <Link href={`/roles/${grant.role}`}>{grant.role}</Link> says: “{sentence(grant.text)}
                    ”
                  </>
                )}
              </p>
            </header>

            {plan.losses?.length ? (
              <div className="problem">
                <strong>What is lost{plan.irreversible ? ', for good' : ''}</strong>
                <ul>
                  {plan.losses.map(l => (
                    <li key={l}>{l}</li>
                  ))}
                </ul>
              </div>
            ) : null}
            {plan.warnings?.length ? (
              <div className="note">
                <strong>Worth knowing</strong>
                <ul>
                  {plan.warnings.map(w => (
                    <li key={w}>{w}</li>
                  ))}
                </ul>
              </div>
            ) : null}

            <PlanTable change={change} />

            {change.reason && (
              <Untrusted
                label={
                  change.requester?.kind === 'agent'
                    ? 'Written by the agent. Not checked.'
                    : 'Written by the person who asks. Not checked.'
                }
              >
                <p>{change.reason}</p>
              </Untrusted>
            )}

            <details>
              <summary>The exact call</summary>
              <div className="stack tight">
                <p className="small muted">
                  An approval covers this call once. With any other argument, it does not count.
                </p>
                <p>
                  <code>{change.operation}</code>
                </p>
                <Json value={change.input} />
              </div>
            </details>

            <details open={change.status === 'pending' && before.length > 0}>
              <summary>What {change.requester?.name} did before</summary>
              {before.length ? <Trail entries={before} /> : <p className="muted">Nothing before this.</p>}
            </details>
            {change.status !== 'pending' && (
              <details open>
                <summary>What happened to the request</summary>
                <Trail entries={history} />
                {change.decision_note && <p>“{change.decision_note}”</p>}
                {change.result !== null && change.result !== undefined && <Data value={change.result} />}
              </details>
            )}

            {change.status === 'pending' && <Decide change={change} reload={details.reload} />}
          </article>
        );
      }}
    </Loading>
  );
}

function Setting({ name, value, tone }: { name: string; value: unknown; tone: 'before' | 'after' }) {
  const words = meaning(name, value);
  return (
    <>
      <span className={`mono ${tone}`}>
        {value === null || value === undefined ? 'nothing' : String(value)}
      </span>
      {words && <span className="muted"> {words}</span>}
    </>
  );
}

export function PlanTable({ change }: { change: Pick<Change, 'plan'> }) {
  const { plan } = change;
  return (
    <div className="stack tight">
      <Scroll>
        <table>
          <thead>
            <tr>
              <th scope="col">What changes</th>
              <th scope="col">Now</th>
              <th scope="col">After</th>
            </tr>
          </thead>
          <tbody>
            {plan.changes.map(c => (
              <tr key={c.what}>
                <th scope="row">{c.what}</th>
                <td>
                  <Setting name={c.what} value={c.before} tone="before" />
                </td>
                <td>
                  <Setting name={c.what} value={c.after} tone="after" />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </Scroll>
      <p className="small muted">
        {plan.validated_by === 'broker'
          ? 'Kafka checked this plan and accepts it.'
          : 'The gateway worked this out. Kafka offers no check in advance for this change.'}
        {plan.rollback &&
          (plan.losses?.length
            ? ' One call can undo the change itself, but it does not bring back what is lost.'
            : ' It can be undone with one call, which the requester gets with the result.')}
      </p>
    </div>
  );
}

function Trail({ entries }: { entries: AuditEntry[] }) {
  return (
    <ul className="list small">
      {entries.map(e => (
        <li key={e.seq}>
          <Link className="item" href={`/audit?entry=${e.seq}`}>
            <span className="row apart">
              <Status kind={e.decision === 'none' ? 'allowed' : e.decision}>
                <span className="trail">
                  {e.body.principal?.name}: <code>{e.operation}</code> {e.body.resources?.join(', ')}
                </span>
              </Status>
              <Moment at={e.at} />
            </span>
          </Link>
        </li>
      ))}
    </ul>
  );
}

function Decide({ change, reload }: { change: Change; reload(): void }) {
  const doing = useDoing();
  const fresh = useFreshPassword();
  const now = useNow(10_000);
  const [refusing, setRefusing] = useState(false);
  const [typed, setTyped] = useState('');
  const health = useApi<{ health: { cluster: string; error?: ErrorBody }[] }>(
    change.why_not ? null : '/overview',
  );
  // Somebody who may not see the health of the cluster can still decide.
  const unreachable = health.data?.health.find(
    h => h.cluster === change.cluster && h.error?.code === 'kafka_unavailable',
  )?.error;
  if (change.why_not) {
    return (
      <footer className="sheet-foot">
        <p>{change.why_not}</p>
      </footer>
    );
  }
  const decide = (approve: boolean, note?: string) =>
    doing.run(async () => {
      await fresh(() =>
        api('POST', `/changes/${change.id}/decision`, {
          approve,
          ...(note ? { note } : {}),
          ...(approve && change.plan.type_to_confirm ? { typed } : {}),
        }),
      );
      reload();
    });
  const refuse = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    void decide(false, String(new FormData(event.currentTarget).get('note')));
  };
  const word = change.plan.type_to_confirm;
  return (
    <footer className="sheet-foot stack tight">
      {doing.error && <Problem error={doing.error} />}
      {unreachable && (
        <p className="note">Kafka cannot be reached, so this cannot be approved now. {unreachable.message}</p>
      )}
      {refusing ? (
        <form className="stack tight" onSubmit={refuse}>
          <Field label="Why not?" hint={`${change.requester?.name} reads this, so say what to do instead.`}>
            <textarea name="note" required autoFocus />
          </Field>
          <div className="row end">
            <Button onClick={() => setRefusing(false)}>Back</Button>
            <Button type="submit" tone="refuse" busy={doing.busy}>
              Refuse it
            </Button>
          </div>
        </form>
      ) : (
        <>
          {word && (
            <Field
              label={
                <>
                  This cannot be undone. Type <code>{word}</code> to approve it
                </>
              }
            >
              <input
                className="mono"
                value={typed}
                autoComplete="off"
                spellCheck={false}
                onChange={e => setTyped(e.target.value)}
              />
            </Field>
          )}
          <div className="row apart">
            <span className="small muted">Expires in {duration(change.expires_at - now)}</span>
            <span className="row">
              <Button tone="refuse" onClick={() => setRefusing(true)}>
                Refuse
              </Button>
              <Button
                tone="primary"
                busy={doing.busy}
                disabled={Boolean(unreachable) || (word !== undefined && typed !== word)}
                onClick={() => decide(true)}
              >
                Approve one run
              </Button>
            </span>
          </div>
        </>
      )}
    </footer>
  );
}
