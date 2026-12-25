import { type FormEvent, useState } from 'react';
import { api, useApi } from '../api.ts';
import { useRefresh } from '../live.tsx';
import { Link } from '../router.tsx';
import type { Change, Emergency, ErrorBody } from '../types.ts';
import {
  Ago,
  Button,
  count,
  Dialog,
  Empty,
  Field,
  Loading,
  Mark,
  Problem,
  Scroll,
  Section,
  Status,
  useDoing,
  useMay,
  useSession,
} from '../ui.tsx';

export interface Health {
  status: 'healthy' | 'degraded' | 'critical';
  problems: string[];
  brokers: { up: number[]; down: number[] };
  partitions: number;
  quorum: { leader: number; voters: { id: number }[] };
}

interface Activity {
  principal_id: string;
  name: string;
  hour: number;
  decision: 'allowed' | 'refused' | 'waiting';
  count: number;
}

interface OverviewData {
  waiting: Change[];
  reviews: Emergency[];
  health: { cluster: string; report?: Health; error?: ErrorBody }[];
  since: number;
  activity: Activity[];
}

export function Overview() {
  const overview = useApi<OverviewData>('/overview');
  // Reading the overview is an event itself, so only changes and emergencies refresh it.
  useRefresh(
    e => Boolean(e.change_id) || e.operation.startsWith('emergency.') || e.decision === 'refused',
    overview.reload,
  );
  return (
    <div className="stack wide">
      <h1>Overview</h1>
      <Loading from={overview} what="the overview">
        {data => (
          <>
            <Waiting changes={data.waiting} />
            {data.reviews.length > 0 && <Reviews reviews={data.reviews} reload={overview.reload} />}
            {data.health.length > 0 && (
              <Kafka health={data.health} at={overview.at} reload={overview.reload} />
            )}
            <Day activity={data.activity} since={data.since} />
          </>
        )}
      </Loading>
    </div>
  );
}

function Waiting({ changes }: { changes: Change[] }) {
  const mine = changes.filter(c => !c.why_not);
  const others = changes.length - mine.length;
  return (
    <Section
      title={mine.length ? `${count(mine.length, 'change')} waiting for you` : 'Nothing waits for you'}
    >
      {mine.length > 0 && (
        <ul className="list">
          {mine.map(c => (
            <li key={c.id}>
              <Link className="item" href={`/approvals/${c.id}`}>
                <span className="row apart">
                  <Status kind="waiting">
                    <strong>
                      {c.plan.title} on {c.cluster}
                    </strong>
                  </Status>
                  <span className="small muted">
                    expires <Ago at={c.expires_at} />
                  </span>
                </span>
                <span className="small muted">
                  {c.requester?.name}
                  {c.owner && `, agent of ${c.owner.name}`}, <Ago at={c.created_at} />
                </span>
              </Link>
            </li>
          ))}
        </ul>
      )}
      {others > 0 && (
        <p className="muted">
          {count(others, 'other change')} {others === 1 ? 'waits' : 'wait'} for somebody else.{' '}
          <Link href="/approvals">See all</Link>
        </p>
      )}
      {changes.length === 0 && (
        <p className="muted">When an agent asks for a change that needs a person, it appears here.</p>
      )}
    </Section>
  );
}

function Reviews({ reviews, reload }: { reviews: Emergency[]; reload(): void }) {
  const { person } = useSession();
  const may = useMay();
  const [open, setOpen] = useState<Emergency>();
  const doing = useDoing();
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const note = new FormData(event.currentTarget).get('note');
    void doing.run(async () => {
      await api('POST', `/emergency/${open!.id}/review`, { note });
      setOpen(undefined);
      reload();
    });
  };
  return (
    <Section title="Emergency access to review">
      <ul className="list">
        {reviews.map(r => (
          <li key={r.id} className="item">
            <div className="row apart">
              <div>
                <strong>{r.person}</strong> <Ago at={r.started_at} />: “{r.reason}”
              </div>
              <div className="row">
                <Link
                  href={`/audit?principal=${r.principal_id}&since=${r.started_at}&until=${r.ended_at ?? r.expires_at}`}
                >
                  What happened
                </Link>
                {r.principal_id === person.id ? (
                  <span className="muted">Another person has to review this.</span>
                ) : (
                  may('gateway.approvals.decide') && <Button onClick={() => setOpen(r)}>Review</Button>
                )}
              </div>
            </div>
          </li>
        ))}
      </ul>
      {open && (
        <Dialog title={`Review the emergency access of ${open.person}`} onClose={() => setOpen(undefined)}>
          <form className="stack" onSubmit={submit}>
            <p>“{open.reason}”</p>
            <Field label="What did you find?" hint="It becomes part of the audit log.">
              <textarea name="note" required autoFocus />
            </Field>
            {doing.error && <Problem error={doing.error} />}
            <div className="row end">
              <Button onClick={() => setOpen(undefined)}>Cancel</Button>
              <Button type="submit" tone="primary" busy={doing.busy}>
                Close the review
              </Button>
            </div>
          </form>
        </Dialog>
      )}
    </Section>
  );
}

function Kafka({
  health,
  at,
  reload,
}: {
  health: OverviewData['health'];
  at: number | undefined;
  reload(): void;
}) {
  const { clusters } = useSession();
  return (
    <Section
      title="Kafka"
      aside={
        <span className="small muted">
          Checked {at && <Ago at={at} />}{' '}
          <Button tone="plain" onClick={reload}>
            Check again
          </Button>
        </span>
      }
    >
      <ul className="list">
        {health.map(({ cluster, report, error }) => {
          const known = clusters.find(c => c.id === cluster);
          return (
            <li key={cluster} className="item">
              <Link href={`/clusters?cluster=${cluster}`}>
                <strong>{known?.name ?? cluster}</strong>
              </Link>{' '}
              {report?.status === 'healthy' && (
                <span>
                  is healthy: {count(report.brokers.up.length, 'broker')} up,{' '}
                  {count(report.partitions, 'partition')} in sync.
                </span>
              )}
              {report && report.status !== 'healthy' && (
                <>
                  <Status kind="refused">is {report.status}</Status>
                  <ul>
                    {report.problems.map(p => (
                      <li key={p}>{p}</li>
                    ))}
                  </ul>
                </>
              )}
              {error && <span className="muted">{error.message}</span>}
              {!report && !error && <span className="muted">Your roles do not show its health.</span>}
            </li>
          );
        })}
      </ul>
    </Section>
  );
}

const HOUR = 3_600_000;
const KINDS = ['waiting', 'refused', 'allowed'] as const;
const hourOf = (at: number) =>
  new Date(at).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' });

/** What everybody did during the last day: one lane each, one column per hour. */
function Day({ activity, since }: { activity: Activity[]; since: number }) {
  const [asTable, setAsTable] = useState(false);
  const [tip, setTip] = useState<{ x: number; y: number; text: string[] }>();
  const hours = Array.from({ length: 24 }, (_, i) => since + i * HOUR);
  const lanes = [...Map.groupBy(activity, a => a.principal_id)]
    .map(([id, items]) => ({
      id,
      name: items[0]!.name,
      total: items.reduce((sum, a) => sum + a.count, 0),
      at: (hour: number, decision: string) =>
        items.find(a => a.hour === hour && a.decision === decision)?.count ?? 0,
    }))
    .sort((a, b) => b.total - a.total);
  const highest = Math.max(
    1,
    ...lanes.flatMap(l => hours.map(h => KINDS.reduce((s, k) => s + l.at(h, k), 0))),
  );

  return (
    <Section
      title="The last 24 hours"
      aside={
        lanes.length > 0 && (
          <span className="row small">
            <Legend />
            <Button tone="plain" onClick={() => setAsTable(!asTable)}>
              {asTable ? 'Show as chart' : 'Show as table'}
            </Button>
          </span>
        )
      }
    >
      {lanes.length === 0 ? (
        <Empty action={<Link href="/connect">Connect a client</Link>}>
          Nobody has used Kafka through this gateway yet. Each person and agent gets a lane here.
        </Empty>
      ) : asTable ? (
        <Scroll>
          <table>
            <thead>
              <tr>
                <th scope="col">Hour</th>
                <th scope="col">Who</th>
                <th scope="col" className="number">
                  Allowed
                </th>
                <th scope="col" className="number">
                  Refused
                </th>
                <th scope="col" className="number">
                  Waiting
                </th>
              </tr>
            </thead>
            <tbody>
              {hours.toReversed().flatMap(h =>
                lanes
                  .filter(l => KINDS.some(k => l.at(h, k)))
                  .map(l => (
                    <tr key={`${h}-${l.id}`}>
                      <td>{hourOf(h)}</td>
                      <td>{l.name}</td>
                      <td className="number">{l.at(h, 'allowed')}</td>
                      <td className="number">{l.at(h, 'refused')}</td>
                      <td className="number">{l.at(h, 'waiting')}</td>
                    </tr>
                  )),
              )}
            </tbody>
          </table>
        </Scroll>
      ) : (
        <figure className="lanes" aria-label="Decisions per hour, for each person and agent">
          {lanes.map(l => (
            <div className="lane" key={l.id}>
              <Link className="lane-name" href={`/audit?principal=${l.id}`} title={l.name}>
                {l.name}
              </Link>
              <div className="hours" aria-hidden="true" onMouseLeave={() => setTip(undefined)}>
                {hours.map(h => (
                  // biome-ignore lint/a11y/noStaticElementInteractions: the table shows the same numbers
                  <div
                    key={h}
                    className="hour"
                    onMouseMove={e =>
                      setTip({
                        x: e.clientX,
                        y: e.clientY,
                        text: [
                          `${l.name}, ${hourOf(h)} to ${hourOf(h + HOUR)}`,
                          ...KINDS.toReversed()
                            .filter(k => l.at(h, k))
                            .map(k => `${l.at(h, k)} ${k}`),
                          ...(KINDS.some(k => l.at(h, k)) ? [] : ['nothing']),
                        ],
                      })
                    }
                  >
                    {KINDS.map(k => {
                      const n = l.at(h, k);
                      return n ? (
                        <span key={k} className={k} style={{ height: `${(n / highest) * 34}px` }} />
                      ) : null;
                    })}
                  </div>
                ))}
              </div>
              <span className="mono muted">{l.total.toLocaleString('en-US')}</span>
            </div>
          ))}
          <div className="lane" aria-hidden="true">
            <span className="lane-name" />
            <div className="axis">
              {[0, 6, 12, 18].map(i => (
                <span key={i}>{hourOf(hours[i]!)}</span>
              ))}
              <span>now</span>
            </div>
            <span className="small muted">calls</span>
          </div>
        </figure>
      )}
      {tip && (
        <div
          className="tooltip"
          style={{ left: Math.min(tip.x + 12, window.innerWidth - 292), top: tip.y + 16 }}
        >
          {tip.text.map(t => (
            <div key={t}>{t}</div>
          ))}
        </div>
      )}
    </Section>
  );
}

function Legend() {
  return (
    <>
      <span className="status">
        <Mark kind="allowed" /> allowed
      </span>
      <span className="status">
        <Mark kind="refused" /> refused
      </span>
      <span className="status">
        <Mark kind="waiting" /> waiting for a person
      </span>
    </>
  );
}
