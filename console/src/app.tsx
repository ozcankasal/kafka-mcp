import { type FormEvent, useCallback, useEffect, useRef, useState } from 'react';
import { ApiError, api, onSignedOut, setCsrf, useApi } from './api.ts';
import { LiveProvider, useRefresh } from './live.tsx';
import { Approvals } from './pages/approvals.tsx';
import { AssistantPage } from './pages/assistant.tsx';
import { Audit } from './pages/audit.tsx';
import { Clusters } from './pages/clusters.tsx';
import { Connect } from './pages/connect.tsx';
import { Overview } from './pages/overview.tsx';
import { People } from './pages/people.tsx';
import { Protection } from './pages/protection.tsx';
import { Roles } from './pages/roles.tsx';
import { SecretPage } from './pages/secret.tsx';
import { go, Link, useRoute } from './router.tsx';
import { Tape } from './tape.tsx';
import type { Change, Session } from './types.ts';
import {
  Button,
  Dialog,
  duration,
  Field,
  PasswordProvider,
  Problem,
  SessionContext,
  useDoing,
  useFreshPassword,
  useMay,
  useNow,
  useSession,
} from './ui.tsx';

interface Page {
  path: string;
  title: string;
  needs?: string;
  /** Only makes sense for somebody who may do something in a cluster. */
  usesKafka?: true;
  render(): React.ReactNode;
}

const PAGES: Page[][] = [
  [
    { path: '', title: 'Overview', render: () => <Overview /> },
    { path: 'approvals', title: 'Approvals', render: () => <Approvals /> },
    { path: 'audit', title: 'Audit', render: () => <Audit /> },
  ],
  [
    { path: 'people', title: 'People and agents', render: () => <People /> },
    { path: 'roles', title: 'Roles', render: () => <Roles /> },
    {
      path: 'protection',
      title: 'Data protection',
      needs: 'gateway.masking.manage',
      render: () => <Protection />,
    },
  ],
  [{ path: 'clusters', title: 'Clusters', usesKafka: true, render: () => <Clusters /> }],
  [
    { path: 'assistant', title: 'Assistant', usesKafka: true, render: () => <AssistantPage /> },
    { path: 'connect', title: 'Connect a client', render: () => <Connect /> },
  ],
];

export function App() {
  const [session, setSession] = useState<Session | null>();
  const [error, setError] = useState<Error>();
  const { path } = useRoute();

  const load = useCallback(async () => {
    try {
      const found = await api<Session>('GET', '/session');
      setCsrf(found.csrf);
      setSession(found);
      setError(undefined);
    } catch (problem) {
      if (problem instanceof ApiError && problem.status === 401) setSession(null);
      else setError(problem as Error);
    }
  }, []);
  useEffect(() => {
    void load();
    return onSignedOut(() => setSession(null));
  }, [load]);

  if (path[0] === 'welcome') return <Welcome onDone={load} />;
  if (error && !session) {
    return (
      <main className="gate">
        <Problem error={error} retry={load} />
      </main>
    );
  }
  if (session === undefined) return null;
  if (session === null) return <SignIn onDone={load} />;
  return (
    <SessionContext value={session}>
      <LiveProvider>
        <PasswordProvider>
          <Frame reload={load} />
        </PasswordProvider>
      </LiveProvider>
    </SessionContext>
  );
}

function Frame({ reload }: { reload(): Promise<void> }) {
  const session = useSession();
  const may = useMay();
  const { path } = useRoute();
  const main = useRef<HTMLElement>(null);
  const place = path[0] ?? '';
  const waiting = useApi<{ changes: Change[] }>('/changes?status=pending');
  useRefresh(e => Boolean(e.change_id), waiting.reload);
  // Only what this person can decide counts as waiting for them.
  const mine = waiting.data?.changes.filter(c => !c.why_not).length ?? 0;

  const usesKafka = session.clusters.some(c => c.usable);

  const page = PAGES.flat().find(p => p.path === place);
  const secret = place === 'secrets';
  const title = secret ? 'Secret' : (page?.title ?? 'Not found');
  const first = useRef(true);
  // A new page moves the focus to its content.
  useEffect(() => {
    document.title = `${title}, Kafka MCP`;
    if (!first.current) main.current?.focus();
    first.current = false;
    window.scrollTo(0, 0);
  }, [title, place]);

  // "/" goes to the search field of the page, if it has one.
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      const typing = (event.target as HTMLElement).closest('input, textarea, select');
      if (event.key !== '/' || typing || event.metaKey || event.ctrlKey) return;
      const search = document.querySelector<HTMLInputElement>('[data-search]');
      if (search) {
        event.preventDefault();
        search.focus();
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  const signOut = async () => {
    await api('DELETE', '/session').catch(() => {});
    window.location.assign('/');
  };

  return (
    <>
      <a className="skip" href="#content">
        Skip to the content
      </a>
      <div className="top">
        <EmergencyBanner reload={reload} />
        <header className="bar">
          <Link className="brand" href="/">
            <img src="/favicon.svg" width="24" height="24" alt="" />
            Kafka MCP
          </Link>
          <span className="spacer" />
          <EmergencyStart reload={reload} />
          <span className="small muted who">{session.person.name}</span>
          <Button tone="plain" onClick={signOut}>
            Sign out
          </Button>
        </header>
        <Tape />
      </div>
      <div className="frame">
        <nav className="main" aria-label="Pages">
          {PAGES.map(group => (
            <ul key={group[0]!.path}>
              {group
                .filter(p => (!p.needs || may(p.needs)) && (!p.usesKafka || usesKafka))
                .map(p => (
                  <li key={p.path}>
                    <Link href={`/${p.path}`} aria-current={p.path === place ? 'page' : undefined}>
                      {p.title}
                      {p.path === 'approvals' && mine > 0 && (
                        <span className="count">
                          {mine}
                          <span className="visually-hidden"> waiting for you</span>
                        </span>
                      )}
                    </Link>
                  </li>
                ))}
            </ul>
          ))}
        </nav>
        <main id="content" ref={main} tabIndex={-1}>
          {secret ? (
            <SecretPage id={path[1] ?? ''} />
          ) : page ? (
            page.render()
          ) : (
            <div className="stack">
              <h1>There is no such page</h1>
              <p>
                <Link href="/">Go to the overview</Link>
              </p>
            </div>
          )}
        </main>
      </div>
    </>
  );
}

function EmergencyBanner({ reload }: { reload(): Promise<void> }) {
  const { emergency } = useSession();
  const now = useNow(10_000);
  const doing = useDoing();
  if (!emergency || emergency.expires_at < now) return null;
  const end = () =>
    doing.run(async () => {
      await api('DELETE', '/emergency');
      await reload();
    });
  return (
    <div className="banner" role="status">
      <strong>Emergency access is on for {duration(emergency.expires_at - now)}.</strong>
      <span>Changes run without approval, and another person will review them.</span>
      <Button onClick={end} busy={doing.busy}>
        End it now
      </Button>
    </div>
  );
}

function EmergencyStart({ reload }: { reload(): Promise<void> }) {
  const { may_use_emergency, emergency } = useSession();
  const [open, setOpen] = useState(false);
  const doing = useDoing();
  const fresh = useFreshPassword();
  if (!may_use_emergency || (emergency && emergency.expires_at > Date.now())) return null;
  const start = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const reason = new FormData(event.currentTarget).get('reason');
    void doing.run(async () => {
      await fresh(() => api('POST', '/emergency', { reason }));
      setOpen(false);
      await reload();
    });
  };
  return (
    <>
      <Button tone="plain" onClick={() => setOpen(true)}>
        Emergency access
      </Button>
      {open && (
        <Dialog title="Start emergency access?" onClose={() => setOpen(false)}>
          <form className="stack" onSubmit={start}>
            <p>
              For 30 minutes, changes that your role marks for emergencies run without waiting for approval.
              Every one of them is recorded, and another person has to review them afterwards.
            </p>
            <Field label="What is the emergency?" hint="At least a sentence. The reviewer reads it.">
              <textarea name="reason" required minLength={10} autoFocus />
            </Field>
            {doing.error && <Problem error={doing.error} />}
            <div className="row end">
              <Button onClick={() => setOpen(false)}>Cancel</Button>
              <Button type="submit" tone="primary" busy={doing.busy}>
                Start for 30 minutes
              </Button>
            </div>
          </form>
        </Dialog>
      )}
    </>
  );
}

function SignIn({ onDone }: { onDone(): Promise<void> }) {
  const doing = useDoing();
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    void doing.run(async () => {
      await api('POST', '/session', { name: form.get('name'), password: form.get('password') });
      await onDone();
    });
  };
  return (
    <main className="gate stack">
      <h1>Kafka MCP</h1>
      <form className="stack" onSubmit={submit}>
        <Field label="Name">
          <input name="name" autoComplete="username" required autoFocus />
        </Field>
        <Field label="Password">
          <input name="password" type="password" autoComplete="current-password" required />
        </Field>
        {doing.error && <Problem error={doing.error} />}
        <div>
          <Button type="submit" tone="primary" busy={doing.busy}>
            Sign in
          </Button>
        </div>
      </form>
      <p className="small muted">
        No password yet? Ask an administrator for a sign-in link. For the first administrator, the gateway
        prints one when it starts.
      </p>
    </main>
  );
}

function Welcome({ onDone }: { onDone(): Promise<void> }) {
  const [code] = useState(() => window.location.hash.slice(1));
  const [name, setName] = useState<string>();
  const [problem, setProblem] = useState<Error>();
  const doing = useDoing();
  useEffect(() => {
    // The code must not stay in the history of the browser.
    window.history.replaceState(null, '', '/welcome');
    api<{ name: string }>('POST', '/invite/check', { code }).then(p => setName(p.name), setProblem);
  }, [code]);

  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    void doing.run(async () => {
      if (form.get('password') !== form.get('again')) throw new Error('The two passwords are not the same.');
      await api('POST', '/invite/accept', { code, password: form.get('password') });
      await onDone();
      go('/', { replace: true });
    });
  };
  if (problem) {
    return (
      <main className="gate stack">
        <h1>This link does not work</h1>
        <Problem error={problem} />
        <p>
          <a href="/">Sign in with a password</a>
        </p>
      </main>
    );
  }
  if (!name) return null;
  return (
    <main className="gate stack">
      <h1>Welcome, {name}</h1>
      <p>Choose a password for the console. This link works only once.</p>
      <form className="stack" onSubmit={submit}>
        <input
          className="visually-hidden"
          name="username"
          autoComplete="username"
          value={name}
          readOnly
          tabIndex={-1}
          aria-hidden="true"
        />
        <Field label="Password" hint="At least 12 characters. A few random words work well.">
          <input
            name="password"
            type="password"
            autoComplete="new-password"
            minLength={12}
            required
            autoFocus
          />
        </Field>
        <Field label="The same password again">
          <input name="again" type="password" autoComplete="new-password" minLength={12} required />
        </Field>
        {doing.error && <Problem error={doing.error} />}
        <div>
          <Button type="submit" tone="primary" busy={doing.busy}>
            Save and sign in
          </Button>
        </div>
      </form>
    </main>
  );
}
