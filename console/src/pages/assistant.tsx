import { type FormEvent, type KeyboardEvent, useEffect, useRef, useState } from 'react';
import { ApiError, request } from '../api.ts';
import { Markdown } from '../markdown.tsx';
import { Link } from '../router.tsx';
import { Button, Data, Field, Json, Status, Untrusted, useSession } from '../ui.tsx';

interface Call {
  type: 'call';
  id: string;
  name: string;
  title: string;
  input: unknown;
  result?: { ok: boolean; untrusted: boolean; data: any };
}
type Piece = { type: 'text'; text: string } | Call | { type: 'problem'; message: string };
interface Turn {
  asked: string;
  pieces: Piece[];
}

type Event =
  | { type: 'start'; conversation: string }
  | { type: 'text'; text: string }
  | { type: 'call'; id: string; name: string; title: string; input: unknown }
  | { type: 'result'; id: string; ok: boolean; untrusted: boolean; data: unknown }
  | { type: 'problem'; message: string }
  | { type: 'end' };

const PROVIDER = {
  recorded: 'Recorded answers with live data. No language model is involved.',
  anthropic: 'Answers come from Claude. What the tools return is sent to Anthropic, after data protection.',
  openai:
    'Answers come from the configured model. What the tools return is sent to it, after data protection.',
};

export function AssistantPage() {
  const { assistant, person } = useSession();
  const [turns, setTurns] = useState<Turn[]>([]);
  const [conversation, setConversation] = useState<string>();
  const [role, setRole] = useState('');
  const [text, setText] = useState('');
  const [busy, setBusy] = useState(false);
  const abort = useRef<AbortController>(undefined);
  const end = useRef<HTMLDivElement>(null);
  useEffect(() => () => abort.current?.abort(), []);
  // Follows the answer while it grows, up to its last line.
  useEffect(() => {
    if (turns.length > 0) end.current?.scrollIntoView({ block: 'nearest' });
  }, [turns]);

  const add = (change: (pieces: Piece[]) => Piece[]) =>
    setTurns(all => all.map((t, i) => (i === all.length - 1 ? { ...t, pieces: change(t.pieces) } : t)));

  const ask = async (question: string) => {
    if (!question.trim() || busy) return;
    setText('');
    setBusy(true);
    setTurns(all => [...all, { asked: question.trim(), pieces: [] }]);
    abort.current = new AbortController();
    const { signal } = abort.current;
    let current = conversation;
    try {
      const response = await request(
        'POST',
        '/assistant',
        { text: question, ...(current ? { conversation: current } : {}), ...(role ? { role } : {}) },
        signal,
      );
      for await (const event of read(response.body!)) {
        if (event.type === 'start') current = event.conversation;
        else if (event.type === 'text') {
          add(pieces => {
            const last = pieces.at(-1);
            return last?.type === 'text'
              ? [...pieces.slice(0, -1), { type: 'text', text: last.text + event.text }]
              : [...pieces, event];
          });
        } else if (event.type === 'call' || event.type === 'problem') add(pieces => [...pieces, event]);
        else if (event.type === 'result') {
          const { ok, untrusted, data } = event;
          add(pieces =>
            pieces.map(p =>
              p.type === 'call' && p.id === event.id ? { ...p, result: { ok, untrusted, data } } : p,
            ),
          );
        }
      }
      setConversation(current);
    } catch (error) {
      setConversation(undefined);
      if (signal.aborted)
        add(pieces => [...pieces, { type: 'problem', message: 'You stopped this answer.' }]);
      else {
        const message = error instanceof ApiError ? error.message : 'The connection was lost. Ask again.';
        add(pieces => [...pieces, { type: 'problem', message }]);
      }
    } finally {
      setBusy(false);
    }
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void ask(text);
  };
  const onKey = (event: KeyboardEvent) => {
    if (event.key === 'Enter' && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      void ask(text);
    }
  };
  const restart = () => {
    abort.current?.abort();
    setTurns([]);
    setConversation(undefined);
  };

  return (
    <div className="talk">
      <div className="stack tight">
        <div className="row apart">
          <h1>Assistant</h1>
          {turns.length > 0 && <Button onClick={restart}>New conversation</Button>}
        </div>
        <p>
          It acts as you, {person.name}, with your roles and through the same checks as every other client.
          Changes that need approval wait for a person.
        </p>
        <p className="small muted">
          {PROVIDER[assistant.provider]} {assistant.provider !== 'recorded' && <code>{assistant.model}</code>}
        </p>
      </div>

      {turns.length === 0 && (
        <div className="stack tight">
          <h2>Good first questions</h2>
          <ul className="list">
            {assistant.suggestions.map(s => (
              <li key={s}>
                <button type="button" className="item plain" onClick={() => ask(s)}>
                  {s}
                </button>
              </li>
            ))}
          </ul>
        </div>
      )}

      {turns.map((turn, i) => (
        <article key={i} className="stack">
          <p className="asked">
            <span className="visually-hidden">You asked: </span>
            {turn.asked}
          </p>
          <div className="answer" aria-busy={busy && i === turns.length - 1}>
            {turn.pieces.map((piece, at) =>
              piece.type === 'text' ? (
                <Markdown key={at} text={piece.text} />
              ) : piece.type === 'problem' ? (
                <p key={piece.message} className="problem" role="alert">
                  {piece.message}
                </p>
              ) : (
                <CallView key={piece.id} call={piece} />
              ),
            )}
            {busy && i === turns.length - 1 && !turn.pieces.length && <p className="muted">Working on it…</p>}
          </div>
        </article>
      ))}
      <div ref={end} className="end" />

      <form className="composer" onSubmit={submit}>
        <label className="visually-hidden" htmlFor="question">
          Your question
        </label>
        <textarea
          id="question"
          rows={2}
          value={text}
          placeholder="Ask about this Kafka, for example why a group is behind"
          onChange={e => setText(e.target.value)}
          onKeyDown={onKey}
          data-search
        />
        <div className="row apart">
          {turns.length === 0 && assistant.roles.length > 0 ? (
            <Field label="Limit it to a role">
              <select value={role} onChange={e => setRole(e.target.value)}>
                <option value="">Everything that I may do</option>
                {assistant.roles.map(r => (
                  <option key={r.name} value={r.name}>
                    {r.name}
                  </option>
                ))}
              </select>
            </Field>
          ) : (
            <span className="small muted">{role && `Limited to the role ${role}.`}</span>
          )}
          {busy ? (
            <Button onClick={() => abort.current?.abort()}>Stop</Button>
          ) : (
            <Button type="submit" tone="primary" disabled={!text.trim()}>
              Ask
            </Button>
          )}
        </div>
      </form>
    </div>
  );
}

function CallView({ call }: { call: Call }) {
  const { result } = call;
  const request = result?.data?.change_request as { id: string } | undefined;
  // A change that ran after its approval still names the request.
  const waits = ['approval_required', 'confirmation_required'].includes(result?.data?.status);
  const kind = !result || waits ? 'waiting' : result.ok ? 'allowed' : 'refused';
  const words = !result ? 'running' : waits ? 'waits for a person' : result.ok ? 'done' : 'refused';
  const body = result && (result.ok ? <Data value={result.data} /> : <p>{result.data.error.message}</p>);
  return (
    <details className="call">
      <summary>
        <Status kind={kind}>{call.title}</Status>
        <span className="muted">
          {words}
          {summary(call.input)}
        </span>
      </summary>
      <div className="body">
        <div>
          <code>{call.name}</code>
          <Json value={call.input} />
        </div>
        {request && (
          <p>
            <Link href={`/approvals/${request.id}`}>Open the request</Link>
          </p>
        )}
        {result?.untrusted ? (
          <Untrusted label="This contains text from Kafka. Nobody has checked it.">{body}</Untrusted>
        ) : (
          body
        )}
      </div>
    </details>
  );
}

const summary = (input: unknown): string => {
  const values = Object.values((input ?? {}) as object).flatMap(v =>
    typeof v === 'string' ? [v] : Array.isArray(v) && v.every(x => typeof x === 'string') ? v : [],
  );
  return values.length ? `, ${values.join(', ').slice(0, 80)}` : '';
};

async function* read(stream: ReadableStream<Uint8Array>): AsyncGenerator<Event> {
  const reader = stream
    .pipeThrough(new TextDecoderStream() as any)
    .getReader() as ReadableStreamDefaultReader<string>;
  let rest = '';
  while (true) {
    const { done, value } = await reader.read();
    if (done) return;
    rest += value;
    const events = rest.split('\n\n');
    rest = events.pop()!;
    for (const event of events) {
      const data = event
        .split('\n')
        .filter(l => l.startsWith('data:'))
        .map(l => l.slice(5).trim())
        .join('\n');
      if (data) yield JSON.parse(data) as Event;
    }
  }
}
