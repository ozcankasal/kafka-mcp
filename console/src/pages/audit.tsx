import { Fragment, useEffect, useState } from 'react';
import { ApiError, api, useApi } from '../api.ts';
import { useRefresh } from '../live.tsx';
import { go, Link, setQuery, useRoute } from '../router.tsx';
import type { AuditEntry, Principal } from '../types.ts';
import {
  Button,
  Empty,
  Field,
  Json,
  Loading,
  Moment,
  Problem,
  Scroll,
  Status,
  Untrusted,
  useDoing,
  useMay,
  useSession,
} from '../ui.tsx';

interface Log {
  entries: AuditEntry[];
  total: number;
  complete: boolean;
}

interface Verdict {
  intact: boolean;
  entries: number;
  first_broken?: number;
}

const FILTERS = [
  'principal',
  'operation',
  'decision',
  'resource',
  'cluster',
  'change',
  'request',
  'since',
  'until',
];
const PAGE = 100;

export function Audit() {
  const { query } = useRoute();
  const { clusters } = useSession();
  const may = useMay();
  const entry = query.get('entry');
  const [verdict, setVerdict] = useState<Verdict>();
  const checking = useDoing();
  const [older, setOlder] = useState<AuditEntry[]>([]);
  const more = useDoing();

  const active = FILTERS.filter(f => query.get(f));
  const search = new URLSearchParams(active.map(f => [f, query.get(f)!])).toString();
  const log = useApi<Log>(`/audit?limit=${PAGE}${search ? `&${search}` : ''}`);
  const people = useApi<{ principals: Principal[] }>('/principals');
  // Other filters show another log.
  useEffect(() => setOlder([]), [search]);
  // The log follows along until somebody scrolls back through it or reads an entry.
  useRefresh(() => older.length === 0 && !entry, log.reload);

  const entries = [...(log.data?.entries ?? []), ...older];
  const loadOlder = () =>
    more.run(async () => {
      const last = entries.at(-1);
      if (!last) return;
      const next = await api<Log>(
        'GET',
        `/audit?limit=${PAGE}&before=${last.seq}${search ? `&${search}` : ''}`,
      );
      setOlder([...older, ...next.entries]);
    });
  const verify = () => checking.run(async () => setVerdict(await api<Verdict>('GET', '/audit/verify')));
  const bands = bandsOf(entries);
  const broken = verdict && !verdict.intact ? verdict.first_broken : undefined;

  return (
    <div className="stack">
      <div className="row apart">
        <h1>Audit</h1>
        {may('gateway.audit.read') && (
          <span className="row">
            <Button onClick={verify} busy={checking.busy}>
              Check that nothing was altered
            </Button>
            <a className="button" href={`/api/audit/export${search ? `?${search}` : ''}`} download>
              Export {active.length > 0 ? 'these entries' : 'everything'}
            </a>
          </span>
        )}
      </div>
      {checking.error && <Problem error={checking.error} />}
      {verdict &&
        (verdict.intact ? (
          <p role="status">
            <Status kind="allowed">
              All {verdict.entries.toLocaleString('en-US')} entries fit together. Nothing was changed, removed
              or put in between.
            </Status>
          </p>
        ) : (
          <div className="problem" role="alert">
            <strong>The log was altered.</strong> Entry {broken} is the first one that does not fit. Do not
            trust it or anything after it, and compare with an export or your log collector.{' '}
            <Link href={`/audit?entry=${broken}`}>Open entry {broken}</Link>
          </div>
        ))}

      <search>
        <form className="columns filters" onSubmit={e => e.preventDefault()}>
          <Field label="Operation">
            <input
              data-search
              className="mono"
              defaultValue={query.get('operation') ?? ''}
              key={`o${query.get('operation')}`}
              placeholder="kafka_read_records"
              onKeyDown={e => e.key === 'Enter' && setQuery({ operation: e.currentTarget.value.trim() })}
              onBlur={e => setQuery({ operation: e.target.value.trim() })}
            />
          </Field>
          <Field label="Resource">
            <input
              className="mono"
              defaultValue={query.get('resource') ?? ''}
              key={`r${query.get('resource')}`}
              placeholder="topic:orders.created"
              onKeyDown={e => e.key === 'Enter' && setQuery({ resource: e.currentTarget.value.trim() })}
              onBlur={e => setQuery({ resource: e.target.value.trim() })}
            />
          </Field>
          <Field label="Who">
            <select
              value={query.get('principal') ?? ''}
              onChange={e => setQuery({ principal: e.target.value })}
            >
              <option value="">Everybody</option>
              {people.data?.principals.map(p => (
                <option key={p.id} value={p.id}>
                  {p.name}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Decision">
            <select
              value={query.get('decision') ?? ''}
              onChange={e => setQuery({ decision: e.target.value })}
            >
              <option value="">All</option>
              <option value="allowed">Allowed</option>
              <option value="refused">Refused</option>
              <option value="waiting">Waiting for a person</option>
            </select>
          </Field>
          {clusters.length > 1 && (
            <Field label="Cluster">
              <select
                value={query.get('cluster') ?? ''}
                onChange={e => setQuery({ cluster: e.target.value })}
              >
                <option value="">All</option>
                {clusters.map(c => (
                  <option key={c.id} value={c.id}>
                    {c.name}
                  </option>
                ))}
              </select>
            </Field>
          )}
          <Field label="Time">
            <select
              value={query.get('until') ? 'span' : query.get('since') ? 'since' : ''}
              onChange={e => {
                const hours = Number(e.target.value);
                setQuery({
                  since: hours ? String(Date.now() - hours * 3_600_000) : undefined,
                  until: undefined,
                });
              }}
            >
              <option value="">Any</option>
              {query.get('until') && <option value="span">The chosen span</option>}
              {query.get('since') && !query.get('until') && <option value="since">Since then</option>}
              <option value="1">Last hour</option>
              <option value="24">Last 24 hours</option>
              <option value="168">Last 7 days</option>
            </select>
          </Field>
        </form>
      </search>

      <Loading from={log} what="the log">
        {data => (
          <>
            <div className="row apart small muted">
              <span>
                {data.total.toLocaleString('en-US')} {data.total === 1 ? 'entry' : 'entries'}
                {!data.complete && ', only those of you and your agents'}
              </span>
              {active.length > 0 && (
                <Button tone="plain" onClick={() => go('/audit', { replace: true })}>
                  Clear the filters
                </Button>
              )}
            </div>
            {entries.length === 0 ? (
              <Empty>
                {active.length ? 'No entry fits these filters.' : 'Every decision is written down here.'}
              </Empty>
            ) : (
              <Scroll>
                <table>
                  <thead>
                    <tr>
                      <th scope="col">
                        <span className="visually-hidden">Number</span>
                      </th>
                      <th scope="col">Time</th>
                      <th scope="col">Who</th>
                      <th scope="col">What</th>
                      <th scope="col">On</th>
                      <th scope="col">Decision</th>
                    </tr>
                  </thead>
                  <tbody>
                    {entries.map((e, i) => (
                      <Row
                        key={e.seq}
                        entry={e}
                        band={bands[i]!}
                        broken={broken !== undefined && e.seq >= broken}
                        open={String(e.seq) === entry}
                      />
                    ))}
                  </tbody>
                </table>
              </Scroll>
            )}
            {entry && !entries.some(e => String(e.seq) === entry) && <Alone seq={entry} />}
            {entries.length > 0 && entries.length < data.total && (
              <div>
                <Button onClick={loadOlder} busy={more.busy}>
                  Show older entries
                </Button>
              </div>
            )}
            {more.error && <Problem error={more.error} />}
          </>
        )}
      </Loading>
    </div>
  );
}

/** Bands change with the session, so that one stretch of work reads as one block. */
function bandsOf(entries: AuditEntry[]): boolean[] {
  let band = false;
  return entries.map((e, i) => {
    if (i > 0 && e.body.credential !== entries[i - 1]!.body.credential) band = !band;
    return band;
  });
}

function Row({
  entry: e,
  band,
  broken,
  open,
}: {
  entry: AuditEntry;
  band: boolean;
  broken: boolean;
  open: boolean;
}) {
  const toggle = () => setQuery({ entry: open ? undefined : String(e.seq) });
  return (
    <Fragment>
      <tr
        className={`pick${band ? ' band' : ''}${broken ? ' broken' : ''}`}
        aria-selected={open}
        onClick={toggle}
      >
        <td className="gutter">{e.seq}</td>
        <td>
          <Moment at={e.at} />
        </td>
        <td>{e.body.principal?.name ?? <span className="muted">unknown</span>}</td>
        <td>
          <button
            type="button"
            className="bare"
            aria-expanded={open}
            onClick={event => {
              event.stopPropagation();
              toggle();
            }}
          >
            <code>{e.operation}</code>
          </button>
          {e.kind === 'outcome' && <span className="muted"> result</span>}
          {e.body.summary && <div className="muted">{e.body.summary}</div>}
        </td>
        <td className="mono">{e.body.resources?.join(', ')}</td>
        <td>
          <Decided entry={e} />
        </td>
      </tr>
      {open && (
        <tr className={broken ? 'broken' : undefined}>
          <td className="gutter" />
          <td colSpan={5}>
            <Entry entry={e} />
          </td>
        </tr>
      )}
    </Fragment>
  );
}

const OUTCOME: Record<string, string> = {
  succeeded: 'done',
  failed: 'failed',
  dry_run: 'plan only',
  confirmation: 'asked to confirm',
};

function Decided({ entry: e }: { entry: AuditEntry }) {
  const outcome = e.outcome ? (OUTCOME[e.outcome] ?? e.outcome.replaceAll('_', ' ')) : '';
  if (e.decision === 'none')
    return <span className={e.outcome === 'failed' ? 'status refused' : ''}>{outcome}</span>;
  return (
    <Status kind={e.decision}>
      {e.decision}
      {e.decision === 'allowed' && outcome ? `, ${outcome}` : ''}
    </Status>
  );
}

function Entry({ entry: e }: { entry: AuditEntry }) {
  const { body } = e;
  return (
    <div className="stack tight">
      {(body.reason || body.error) && <p>{body.reason ?? body.error}</p>}
      <dl className="facts small">
        <dt>Who</dt>
        <dd>
          {body.principal?.name ?? 'unknown'}
          {body.principal?.owner && `, an agent that ${body.principal.owner} answers for`}
          {body.via && ` through ${body.via === 'mcp' ? 'an MCP client' : `the ${body.via}`}`}
          {body.client && (
            <span className="muted">
              {' '}
              (<code>{body.client}</code>, as it calls itself)
            </span>
          )}
        </dd>
        {body.action && (
          <>
            <dt>Permission</dt>
            <dd>
              <code>{body.action}</code>
              {body.grant && (
                <>
                  , from role <Link href={`/roles/${body.grant.role}`}>{body.grant.role}</Link>, rule{' '}
                  {body.grant.index + 1}
                </>
              )}
            </dd>
          </>
        )}
        {body.break_glass && (
          <>
            <dt>Emergency</dt>
            <dd>Ran without approval, under emergency access.</dd>
          </>
        )}
        {e.change_id && (
          <>
            <dt>Request</dt>
            <dd>
              <Link href={`/approvals/${e.change_id}`}>{e.change_id}</Link>
            </dd>
          </>
        )}
        {body.duration_ms !== undefined && (
          <>
            <dt>Took</dt>
            <dd>{body.duration_ms} ms</dd>
          </>
        )}
        <dt>Request id</dt>
        <dd>
          <Link href={`/audit?request=${e.request_id}`}>
            <code>{e.request_id}</code>
          </Link>
        </dd>
        <dt>Seal</dt>
        <dd>
          <code>{e.mac}</code>
        </dd>
      </dl>
      {body.stated_reason && (
        <Untrusted label="The reason that was given. Not checked.">
          <p>{body.stated_reason}</p>
        </Untrusted>
      )}
      {body.input !== undefined && (
        <details>
          <summary>What was sent</summary>
          <Json value={body.input} />
        </details>
      )}
    </div>
  );
}

/** An entry that is not on the page, opened from a link. */
function Alone({ seq }: { seq: string }) {
  const found = useApi<{ entry: AuditEntry }>(`/audit/${seq}`);
  if (found.error instanceof ApiError && found.error.status === 404)
    return <p className="note">Entry {seq} does not exist, or you may not see it.</p>;
  return (
    <Loading from={found} what={`entry ${seq}`}>
      {({ entry }) => (
        <div className="sheet stack tight">
          <h2>
            Entry {seq}: <code>{entry.operation}</code>
          </h2>
          <p>
            <Decided entry={entry} />, <Moment at={entry.at} />
          </p>
          <Entry entry={entry} />
        </div>
      )}
    </Loading>
  );
}
