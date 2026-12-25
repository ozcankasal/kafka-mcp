import { useState } from 'react';
import { api, useApi } from '../api.ts';
import { Link } from '../router.tsx';
import { Button, Copy, Field, Loading, Pre, Problem, Section, useDoing, useSession } from '../ui.tsx';
import type { Directory } from './people.tsx';

interface Client {
  name: string;
  where: string;
  text(url: string, token: string): string;
}

const json = (value: unknown): string => JSON.stringify(value, null, 2);

const CLIENTS: Client[] = [
  {
    name: 'Claude Code',
    where: 'Run this in a terminal.',
    text: (url, token) =>
      `claude mcp add --transport http kafka ${url}/mcp \\\n  --header "Authorization: Bearer ${token}"`,
  },
  {
    name: 'VS Code',
    where: 'Save this as .vscode/mcp.json. VS Code asks for the token once and keeps it safe.',
    text: url =>
      json({
        inputs: [{ type: 'promptString', id: 'kafka-token', description: 'Kafka MCP token', password: true }],
        servers: {
          kafka: {
            type: 'http',
            url: `${url}/mcp`,
            headers: { Authorization: `Bearer \${input:kafka-token}` },
          },
        },
      }),
  },
  {
    name: 'Cursor',
    where: 'Add this to ~/.cursor/mcp.json.',
    text: (url, token) =>
      json({ mcpServers: { kafka: { url: `${url}/mcp`, headers: { Authorization: `Bearer ${token}` } } } }),
  },
  {
    name: 'Claude Desktop',
    where: 'Add this to claude_desktop_config.json. The bridge turns stdio into HTTP.',
    text: (url, token) =>
      json({
        mcpServers: {
          kafka: {
            command: 'kafka-mcp',
            args: ['stdio'],
            env: { KAFKA_MCP_URL: `${url}/mcp`, KAFKA_MCP_TOKEN: token },
          },
        },
      }),
  },
  {
    name: 'Anything else',
    where: 'Any client that speaks MCP over streamable HTTP needs just these two.',
    text: (url, token) => `URL:            ${url}/mcp\nAuthorization:  Bearer ${token}`,
  },
];

export function Connect() {
  const { url, person, oauth } = useSession();
  const directory = useApi<Directory>('/principals');
  const [who, setWho] = useState(person.id);
  const [client, setClient] = useState(CLIENTS[0]!.name);
  const [token, setToken] = useState<string>();
  const doing = useDoing();
  const chosen = CLIENTS.find(c => c.name === client)!;
  const create = () =>
    doing.run(async () => {
      const made = await api<{ token: string }>('POST', '/tokens', {
        principal_id: who,
        name: client,
        days: 90,
      });
      setToken(made.token);
    });
  const text = chosen.text(url, token ?? '<your token>');
  return (
    <div className="stack wide">
      <div className="stack">
        <h1>Connect a client</h1>
        <p>
          Every MCP client uses the same address, <code>{url}/mcp</code>. What it may do follows from the
          roles of whoever the token belongs to.
        </p>
        {oauth && (
          <p>
            Clients that support OAuth need no token. They send you to <code>{oauth.issuer}</code> to sign in.
          </p>
        )}
      </div>
      <Section title="1. Who will use it?">
        <Loading from={directory} what="people and agents">
          {data => {
            const mine = data.principals.filter(p => p.id === person.id || p.owner_id === person.id);
            const selected = mine.find(p => p.id === who);
            return (
              <>
                <div className="columns">
                  <Field
                    label="Acts as"
                    hint={
                      selected?.roles.length
                        ? `Roles: ${selected.roles.join(', ')}.`
                        : 'It has no role yet, so everything will be refused.'
                    }
                  >
                    <select
                      value={who}
                      onChange={e => {
                        setWho(e.target.value);
                        setToken(undefined);
                      }}
                    >
                      {mine.map(p => (
                        <option key={p.id} value={p.id}>
                          {p.id === person.id ? `${p.name} (you)` : p.name}
                        </option>
                      ))}
                    </select>
                  </Field>
                </div>
                <p className="small muted">
                  For something that runs without you, <Link href="/people">add an agent</Link>. It gets its
                  own role and its own line in the audit log.
                </p>
              </>
            );
          }}
        </Loading>
      </Section>
      <Section title="2. Which client?">
        <fieldset className="row" aria-label="Client">
          {CLIENTS.map(c => (
            <Button
              key={c.name}
              tone={c.name === client ? 'primary' : undefined}
              aria-pressed={c.name === client}
              onClick={() => setClient(c.name)}
            >
              {c.name}
            </Button>
          ))}
        </fieldset>
      </Section>
      <Section title="3. Set it up">
        {doing.error && <Problem error={doing.error} />}
        {token ? (
          <p className="note">
            The token is in the text below. Copy it now: the gateway cannot show it again. It is valid for 90
            days.
          </p>
        ) : (
          <div className="row">
            <Button tone="primary" onClick={create} busy={doing.busy}>
              Create a token and fill it in
            </Button>
            <span className="small muted">Or put in one that you already have.</span>
          </div>
        )}
        <p>{chosen.where}</p>
        <Pre>{text}</Pre>
        {token && !text.includes(token) && <Pre>{token}</Pre>}
        <div className="row">
          <Copy text={text} />
          {token && !text.includes(token) && <Copy text={token} label="Copy the token" />}
        </div>
      </Section>
      <Section title="4. Try it">
        <p>Ask the client: “Is my Kafka healthy?” The answer shows up in the tape at the top of this page.</p>
      </Section>
    </div>
  );
}
