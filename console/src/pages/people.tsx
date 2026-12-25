import { type FormEvent, useState } from 'react';
import { api, useApi } from '../api.ts';
import { Link } from '../router.tsx';
import type { Principal, Token } from '../types.ts';
import {
  Ago,
  Button,
  Check,
  Copy,
  count,
  Dialog,
  Field,
  Loading,
  Pre,
  Problem,
  Section,
  useDoing,
  useMay,
  useSession,
} from '../ui.tsx';

export interface Directory {
  principals: (Principal & { roles: string[] })[];
  tokens: Token[];
  toolsets: string[];
  role_names: string[];
}

type Open =
  | { what: 'add'; kind: 'human' | 'agent' }
  | { what: 'edit' | 'token'; of: Directory['principals'][number] }
  | { what: 'link'; name: string; link: string };

export function People() {
  const { person } = useSession();
  const may = useMay();
  const manage = may('gateway.principals.manage');
  const directory = useApi<Directory>('/principals');
  const [open, setOpen] = useState<Open>();
  const doing = useDoing();
  const done = () => {
    setOpen(undefined);
    directory.reload();
  };
  const invite = (of: Principal) =>
    doing.run(async () => {
      const { link } = await api<{ link: string }>('POST', `/principals/${of.id}/invite`);
      setOpen({ what: 'link', name: of.name, link });
    });
  const revoke = (token: Token) =>
    doing.run(async () => {
      await api('DELETE', `/tokens/${token.id}`);
      directory.reload();
    });

  return (
    <div className="stack wide">
      <h1>People and agents</h1>
      {doing.error && <Problem error={doing.error} />}
      <Loading from={directory} what="people and agents">
        {data => {
          const line = (p: Directory['principals'][number]) => {
            const tokens = data.tokens.filter(
              t => t.principal_id === p.id && !t.revoked_at && t.expires_at > Date.now(),
            );
            const own = p.id === person.id || p.owner_id === person.id;
            return (
              <li key={p.id} className="item">
                <div className="row apart">
                  <div>
                    <strong>{p.name}</strong>
                    {p.disabled && <span className="status refused"> disabled</span>}
                    {p.owner && <span className="muted">, {p.owner} answers for it</span>}
                    <div className="small muted">
                      {p.roles.length ? (
                        p.roles.map((r, i) => (
                          <span key={r}>
                            {i > 0 && ', '}
                            <Link href={`/roles/${r}`}>{r}</Link>
                          </span>
                        ))
                      ) : (
                        <span>No role, so nothing is allowed.</span>
                      )}
                    </div>
                  </div>
                  <span className="row">
                    <Link className="small" href={`/audit?principal=${p.id}`}>
                      Activity
                    </Link>
                    {(own || (manage && p.kind === 'agent')) && !p.disabled && (
                      <Button onClick={() => setOpen({ what: 'token', of: p })}>
                        New token<span className="visually-hidden"> for {p.name}</span>
                      </Button>
                    )}
                    {manage && p.kind === 'human' && !p.disabled && p.id !== person.id && (
                      <Button onClick={() => invite(p)} busy={doing.busy}>
                        Sign-in link<span className="visually-hidden"> for {p.name}</span>
                      </Button>
                    )}
                    {manage && (
                      <Button onClick={() => setOpen({ what: 'edit', of: p })}>
                        Change<span className="visually-hidden"> {p.name}</span>
                      </Button>
                    )}
                  </span>
                </div>
                {tokens.length > 0 && (
                  <ul className="small">
                    {tokens.map(t => (
                      <li key={t.id}>
                        {t.name} <code>{t.hint}…</code>, expires <Ago at={t.expires_at} />,{' '}
                        {t.last_used_at ? (
                          <>
                            used <Ago at={t.last_used_at} />
                          </>
                        ) : (
                          'never used'
                        )}{' '}
                        <Button tone="plain" onClick={() => revoke(t)} busy={doing.busy}>
                          Revoke<span className="visually-hidden"> {t.name}</span>
                        </Button>
                      </li>
                    ))}
                  </ul>
                )}
              </li>
            );
          };
          const people = data.principals.filter(p => p.kind === 'human');
          const agents = data.principals.filter(p => p.kind === 'agent');
          return (
            <>
              <Section
                title={count(people.length, 'person').replace('persons', 'people')}
                aside={
                  manage && (
                    <Button onClick={() => setOpen({ what: 'add', kind: 'human' })}>Add a person</Button>
                  )
                }
              >
                <ul className="list">{people.map(line)}</ul>
              </Section>
              <Section
                title={count(agents.length, 'agent')}
                aside={
                  manage && (
                    <Button onClick={() => setOpen({ what: 'add', kind: 'agent' })}>Add an agent</Button>
                  )
                }
              >
                {agents.length === 0 ? (
                  <p className="muted">
                    An agent is a program that acts on its own, such as a bot or a scheduled job. It has its
                    own role, and a person who answers for it.
                  </p>
                ) : (
                  <ul className="list">{agents.map(line)}</ul>
                )}
              </Section>
              {open?.what === 'add' && (
                <Add kind={open.kind} data={data} onClose={() => setOpen(undefined)} onDone={done} />
              )}
              {open?.what === 'edit' && (
                <Edit of={open.of} data={data} onClose={() => setOpen(undefined)} onDone={done} />
              )}
              {open?.what === 'token' && <NewToken of={open.of} onClose={done} />}
              {open?.what === 'link' && (
                <Dialog title={`Send this link to ${open.name}`} onClose={() => setOpen(undefined)}>
                  <p>
                    Whoever opens it first chooses the password, so send it over a channel you trust. It works
                    once and for 24 hours.
                  </p>
                  <div className="once stack">
                    <Pre>{open.link}</Pre>
                    <div>
                      <Copy text={open.link} />
                    </div>
                  </div>
                  <div className="row end">
                    <Button onClick={() => setOpen(undefined)}>Close</Button>
                  </div>
                </Dialog>
              )}
            </>
          );
        }}
      </Loading>
    </div>
  );
}

function RoleChoice({
  names,
  value,
  onChange,
}: {
  names: string[];
  value: string[];
  onChange(value: string[]): void;
}) {
  return (
    <fieldset>
      <legend>Roles</legend>
      {names.map(name => (
        <Check
          key={name}
          label={name}
          checked={value.includes(name)}
          onChange={on => onChange(on ? [...value, name] : value.filter(v => v !== name))}
        />
      ))}
    </fieldset>
  );
}

function Add({
  kind,
  data,
  onClose,
  onDone,
}: {
  kind: 'human' | 'agent';
  data: Directory;
  onClose(): void;
  onDone(): void;
}) {
  const { person } = useSession();
  const [roles, setRoles] = useState<string[]>([]);
  const doing = useDoing();
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    void doing.run(async () => {
      await api('POST', '/principals', {
        kind,
        name: form.get('name'),
        roles,
        ...(form.get('email') ? { email: form.get('email') } : {}),
        ...(kind === 'agent' ? { owner_id: form.get('owner') } : {}),
      });
      onDone();
    });
  };
  return (
    <Dialog title={kind === 'human' ? 'Add a person' : 'Add an agent'} onClose={onClose}>
      <form className="stack" onSubmit={submit}>
        <Field label="Name">
          <input name="name" required autoFocus autoComplete="off" />
        </Field>
        {kind === 'human' ? (
          <Field label="Email" hint="Needed only when people sign in through your identity provider.">
            <input name="email" type="email" autoComplete="off" />
          </Field>
        ) : (
          <Field
            label="Who answers for it?"
            hint="This person confirms its changes, and can never approve them for others."
          >
            <select name="owner" defaultValue={person.id}>
              {data.principals
                .filter(p => p.kind === 'human' && !p.disabled)
                .map(p => (
                  <option key={p.id} value={p.id}>
                    {p.name}
                  </option>
                ))}
            </select>
          </Field>
        )}
        <RoleChoice names={data.role_names} value={roles} onChange={setRoles} />
        {doing.error && <Problem error={doing.error} />}
        <div className="row end">
          <Button onClick={onClose}>Cancel</Button>
          <Button type="submit" tone="primary" busy={doing.busy}>
            Add
          </Button>
        </div>
      </form>
    </Dialog>
  );
}

function Edit({
  of,
  data,
  onClose,
  onDone,
}: {
  of: Directory['principals'][number];
  data: Directory;
  onClose(): void;
  onDone(): void;
}) {
  const { person } = useSession();
  const [roles, setRoles] = useState(of.roles);
  const [toolsets, setToolsets] = useState(of.toolsets);
  const doing = useDoing();
  const save = (change: object) =>
    doing.run(async () => {
      await api('PATCH', `/principals/${of.id}`, change);
      onDone();
    });
  return (
    <Dialog title={of.name} onClose={onClose}>
      <RoleChoice names={data.role_names} value={roles} onChange={setRoles} />
      <fieldset>
        <legend>Tools that MCP clients see</legend>
        <p className="small muted">
          Fewer tools help a model to choose well. This is no protection: only roles decide what is allowed.
        </p>
        <div className="columns">
          {data.toolsets.map(t => (
            <Check
              key={t}
              label={t}
              checked={toolsets.includes(t)}
              onChange={on => setToolsets(on ? [...toolsets, t] : toolsets.filter(x => x !== t))}
            />
          ))}
        </div>
      </fieldset>
      {doing.error && <Problem error={doing.error} />}
      <div className="row apart">
        {of.id === person.id ? (
          <span />
        ) : (
          <Button tone="refuse" busy={doing.busy} onClick={() => save({ disabled: !of.disabled })}>
            {of.disabled ? 'Enable again' : 'Disable'}
          </Button>
        )}
        <span className="row">
          <Button onClick={onClose}>Cancel</Button>
          <Button tone="primary" busy={doing.busy} onClick={() => save({ roles, toolsets })}>
            Save
          </Button>
        </span>
      </div>
    </Dialog>
  );
}

function NewToken({ of, onClose }: { of: Principal; onClose(): void }) {
  const [token, setToken] = useState<string>();
  const doing = useDoing();
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    void doing.run(async () => {
      const made = await api<{ token: string }>('POST', '/tokens', {
        principal_id: of.id,
        name: form.get('name'),
        days: Number(form.get('days')),
      });
      setToken(made.token);
    });
  };
  return (
    <Dialog title={`New token for ${of.name}`} onClose={onClose}>
      {token ? (
        <>
          <p>Copy it now. The gateway keeps only a fingerprint and cannot show it again.</p>
          <div className="once stack">
            <Pre>{token}</Pre>
            <div className="row">
              <Copy text={token} />
              <Link href="/connect">How to use it</Link>
            </div>
          </div>
          <div className="row end">
            <Button onClick={onClose}>Done</Button>
          </div>
        </>
      ) : (
        <form className="stack" onSubmit={submit}>
          <Field label="Where will it be used?" hint="For example: laptop, or nightly job.">
            <input name="name" required autoFocus autoComplete="off" />
          </Field>
          <Field label="Valid for">
            <select name="days" defaultValue="90">
              <option value="1">1 day</option>
              <option value="7">7 days</option>
              <option value="30">30 days</option>
              <option value="90">90 days</option>
              <option value="365">1 year</option>
            </select>
          </Field>
          {doing.error && <Problem error={doing.error} />}
          <div className="row end">
            <Button onClick={onClose}>Cancel</Button>
            <Button type="submit" tone="primary" busy={doing.busy}>
              Create the token
            </Button>
          </div>
        </form>
      )}
    </Dialog>
  );
}
