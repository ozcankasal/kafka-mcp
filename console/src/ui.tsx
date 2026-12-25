import {
  type ButtonHTMLAttributes,
  cloneElement,
  createContext,
  type FormEvent,
  type ReactElement,
  type ReactNode,
  useCallback,
  useContext,
  useEffect,
  useId,
  useRef,
  useState,
} from 'react';
import { ApiError, api, type Loaded } from './api.ts';
import type { Session } from './types.ts';

export const SessionContext = createContext<Session>(undefined as unknown as Session);
export const useSession = (): Session => useContext(SessionContext);
export const useMay = (): ((permission: string) => boolean) => {
  const { permissions } = useSession();
  return permission => permissions.includes(permission);
};

// Words

export const count = (n: number, word: string): string =>
  `${n.toLocaleString('en-US')} ${word}${n === 1 ? '' : 's'}`;
export const list = (items: string[]): string =>
  items.length < 2 ? (items[0] ?? '') : `${items.slice(0, -1).join(', ')} and ${items.at(-1)}`;

export function duration(ms: number): string {
  const minutes = Math.round(Math.abs(ms) / 60_000);
  if (minutes < 1) return 'less than a minute';
  if (minutes < 60) return count(minutes, 'minute');
  if (minutes < 48 * 60) return count(Math.round(minutes / 60), 'hour');
  return count(Math.round(minutes / 1_440), 'day');
}

const UNITS: Record<string, [size: number, word: string][]> = {
  ms: [
    [86_400_000, 'day'],
    [3_600_000, 'hour'],
    [60_000, 'minute'],
    [1_000, 'second'],
  ],
  bytes: [
    [1024 ** 4, 'TiB'],
    [1024 ** 3, 'GiB'],
    [1024 ** 2, 'MiB'],
    [1024, 'KiB'],
  ],
};

/** Says what a Kafka setting such as retention.ms=604800000 means: "7 days". */
export function meaning(setting: string, value: unknown): string | undefined {
  const kind = /(?:^|[._ ])(ms|bytes)$/.exec(setting)?.[1];
  const number = Number(value);
  if (!kind || value === null || value === '' || !Number.isSafeInteger(number)) return undefined;
  if (number === -1) return 'no limit';
  const unit = UNITS[kind]!.find(([size]) => number >= size);
  if (!unit) return undefined;
  const amount = Math.round((number / unit[0]) * 10) / 10;
  const exact = amount * unit[0] === number ? '' : 'about ';
  return `${exact}${kind === 'ms' ? count(amount, unit[1]) : `${amount} ${unit[1]}`}`;
}

const clock = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
const day = new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'short', year: 'numeric' });

export function useNow(every = 30_000): number {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), every);
    return () => clearInterval(timer);
  }, [every]);
  return now;
}

export function Ago({ at }: { at: number }) {
  const now = useNow();
  const past = now - at;
  return (
    <time dateTime={new Date(at).toISOString()} title={`${day.format(at)}, ${clock.format(at)}`}>
      {past < 5_000 && past > -5_000 ? 'now' : past > 0 ? `${duration(past)} ago` : `in ${duration(past)}`}
    </time>
  );
}

export function Moment({ at }: { at: number }) {
  const today = new Date(at).toDateString() === new Date().toDateString();
  return (
    <time dateTime={new Date(at).toISOString()} title={`${day.format(at)}, ${clock.format(at)}`}>
      {today ? clock.format(at) : `${day.format(at)}, ${clock.format(at).slice(0, 5)}`}
    </time>
  );
}

// Marks. Each decision has its own shape, so that color never carries the meaning alone.

export type MarkKind = 'allowed' | 'refused' | 'waiting' | 'approved';

export function Mark({ kind, height = 16 }: { kind: MarkKind; height?: number }) {
  const middle = height / 2;
  const reach = kind === 'refused' ? height / 2 : height * 0.22;
  return (
    <svg width="9" height={height} viewBox={`0 0 9 ${height}`} aria-hidden="true">
      {kind === 'waiting' || kind === 'approved' ? (
        <circle cx="4.5" cy={middle} r="3.4" strokeWidth="1" className={`mark-${kind}`} />
      ) : (
        <>
          <path
            d={`M4.5 ${middle - reach}V${middle + reach}`}
            strokeWidth={kind === 'refused' ? 3 : 2}
            className={`mark-${kind}`}
          />
          {kind === 'refused' && (
            <path d={`M0.5 ${middle + 4}L8.5 ${middle - 4}`} strokeWidth="1.5" className="mark-refused" />
          )}
        </>
      )}
    </svg>
  );
}

const TONE: Record<string, [MarkKind, string]> = {
  allowed: ['allowed', ''],
  refused: ['refused', 'refused'],
  waiting: ['waiting', 'waiting'],
  approved: ['approved', 'pen'],
};

export function Status({ kind, children }: { kind: string; children: ReactNode }) {
  const [mark, tone] = TONE[kind] ?? (['allowed', ''] as const);
  return (
    <span className={`status ${tone}`}>
      <Mark kind={mark} />
      {children}
    </span>
  );
}

// Controls

export function Button({
  tone,
  busy,
  children,
  ...rest
}: ButtonHTMLAttributes<HTMLButtonElement> & {
  tone?: 'primary' | 'refuse' | 'plain' | undefined;
  busy?: boolean;
}) {
  return (
    <button type="button" className={tone} aria-busy={busy} disabled={busy || rest.disabled} {...rest}>
      {children}
    </button>
  );
}

/** Labels one control. The hint describes it and is not part of its name. */
export function Field({
  label,
  hint,
  children,
}: {
  label: ReactNode;
  hint?: ReactNode;
  children: ReactElement<{ id?: string; 'aria-describedby'?: string }>;
}) {
  const id = useId();
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      {cloneElement(children, { id, ...(hint ? { 'aria-describedby': `${id}-hint` } : {}) })}
      {hint && (
        <span id={`${id}-hint`} className="small muted">
          {hint}
        </span>
      )}
    </div>
  );
}

export function Check({
  label,
  hint,
  checked,
  onChange,
  disabled,
}: {
  label: ReactNode;
  hint?: ReactNode;
  checked: boolean;
  onChange(checked: boolean): void;
  disabled?: boolean;
}) {
  return (
    <label className="check">
      <input
        type="checkbox"
        checked={checked}
        disabled={disabled}
        onChange={e => onChange(e.target.checked)}
      />
      <span>
        {label}
        {hint && <span className="small muted"> {hint}</span>}
      </span>
    </label>
  );
}

export function Copy({ text, label = 'Copy' }: { text: string; label?: string }) {
  const [state, setState] = useState<'idle' | 'done' | 'failed'>('idle');
  const copy = async () => {
    setState(
      await navigator.clipboard.writeText(text).then(
        () => 'done' as const,
        () => 'failed' as const,
      ),
    );
    setTimeout(() => setState('idle'), 2_000);
  };
  return (
    <Button onClick={copy}>
      {state === 'done' ? 'Copied' : state === 'failed' ? 'Select the text and copy it' : label}
    </Button>
  );
}

// Messages

export function Problem({ error, retry }: { error: ApiError | Error; retry?: () => void }) {
  return (
    <div className="problem stack tight" role="alert">
      <p>{error.message}</p>
      {error instanceof ApiError && error.hint && <p className="muted">{error.hint}</p>}
      {retry && (
        <div>
          <Button onClick={retry}>Try again</Button>
        </div>
      )}
    </div>
  );
}

export function Empty({ children, action }: { children: ReactNode; action?: ReactNode }) {
  return (
    <div className="stack tight muted">
      <p>{children}</p>
      {action && <div>{action}</div>}
    </div>
  );
}

/** Shows what was loaded last, with its age, even when loading it again fails. */
export function Loading<T>({
  from,
  children,
  what,
}: {
  from: Loaded<T>;
  what: string;
  children(data: T): ReactNode;
}) {
  const { data, error, at, reload } = from;
  if (data === undefined) {
    return error ? <Problem error={error} retry={reload} /> : <p className="muted">Loading {what}…</p>;
  }
  return (
    <>
      {error && (
        <div className="note row apart" role="alert">
          <span>
            {error.message} This is from {at && <Ago at={at} />}.
          </span>
          <Button onClick={reload}>Try again</Button>
        </div>
      )}
      {children(data)}
    </>
  );
}

export function Section({
  title,
  aside,
  children,
}: {
  title: ReactNode;
  aside?: ReactNode;
  children: ReactNode;
}) {
  const id = useId();
  return (
    <section className="stack" aria-labelledby={id}>
      <div className="section-head">
        <h2 id={id}>{title}</h2>
        {aside}
      </div>
      {children}
    </section>
  );
}

export function Dialog({
  title,
  onClose,
  children,
}: {
  title: string;
  onClose(): void;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const id = useId();
  useEffect(() => {
    const dialog = ref.current!;
    if (!dialog.open) dialog.showModal();
    return () => dialog.close();
  }, []);
  return (
    <dialog
      ref={ref}
      aria-labelledby={id}
      onCancel={e => {
        e.preventDefault();
        onClose();
      }}
    >
      <div className="stack">
        <h2 id={id}>{title}</h2>
        {children}
      </div>
    </dialog>
  );
}

// Doing something

export interface Doing {
  busy: boolean;
  error: Error | undefined;
  run(action: () => Promise<unknown>): Promise<boolean>;
  clear(): void;
}

export function useDoing(): Doing {
  const [state, setState] = useState<{ busy: boolean; error: Error | undefined }>({
    busy: false,
    error: undefined,
  });
  const run = useCallback(async (action: () => Promise<unknown>) => {
    setState({ busy: true, error: undefined });
    try {
      await action();
      setState({ busy: false, error: undefined });
      return true;
    } catch (error) {
      setState({ busy: false, error: error instanceof Error ? error : new Error(String(error)) });
      return false;
    }
  }, []);
  const clear = useCallback(() => setState({ busy: false, error: undefined }), []);
  return { ...state, run, clear };
}

const PasswordContext = createContext<<T>(action: () => Promise<T>) => Promise<T>>(action => action());

/** Runs an action, and asks for the password first when the gateway wants a fresh one. */
export const useFreshPassword = () => useContext(PasswordContext);

export function PasswordProvider({ children }: { children: ReactNode }) {
  const [waiting, setWaiting] = useState<{ done(): void; cancel(): void }>();
  const { person } = useSession();
  const doing = useDoing();

  const guard = useCallback(async <T,>(action: () => Promise<T>): Promise<T> => {
    try {
      return await action();
    } catch (error) {
      if (!(error instanceof ApiError && error.details?.reauthenticate)) throw error;
      await new Promise<void>((resolve, reject) => {
        setWaiting({
          done: resolve,
          cancel: () => reject(new Error('Not done, because the password was not entered.')),
        });
      }).finally(() => setWaiting(undefined));
      return await action();
    }
  }, []);

  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const password = new FormData(event.currentTarget).get('password');
    void doing.run(async () => {
      await api('POST', '/session/reauthenticate', { password });
      waiting?.done();
    });
  };

  return (
    <PasswordContext value={guard}>
      {children}
      {waiting && (
        <Dialog title="Is it still you?" onClose={waiting.cancel}>
          <form className="stack" onSubmit={submit}>
            <p>You entered your password more than ten minutes ago. Enter it again for this decision.</p>
            <input
              className="visually-hidden"
              name="username"
              autoComplete="username"
              value={person.name}
              readOnly
              tabIndex={-1}
              aria-hidden="true"
            />
            <Field label="Password">
              <input type="password" name="password" autoComplete="current-password" required autoFocus />
            </Field>
            {doing.error && <Problem error={doing.error} />}
            <div className="row end">
              <Button onClick={waiting.cancel}>Cancel</Button>
              <Button type="submit" tone="primary" busy={doing.busy}>
                Continue
              </Button>
            </div>
          </form>
        </Dialog>
      )}
    </PasswordContext>
  );
}

// Data of any shape

const isScalar = (v: unknown): boolean => v === null || typeof v !== 'object';

function Scalar({ value }: { value: unknown }) {
  if (value === null || value === undefined) return <span className="muted">none</span>;
  if (typeof value === 'boolean') return <>{value ? 'yes' : 'no'}</>;
  if (typeof value === 'number') return <span className="mono">{value}</span>;
  return <span className="mono">{String(value)}</span>;
}

const heading = (key: string): string => key.replaceAll('_', ' ');

/** Lists of similar things become tables, objects become lists of facts. */
export function Data({ value, depth = 0 }: { value: unknown; depth?: number }) {
  if (isScalar(value)) return <Scalar value={value} />;
  if (Array.isArray(value)) {
    if (value.length === 0) return <span className="muted">none</span>;
    if (value.every(isScalar)) return <span className="mono">{value.map(String).join(', ')}</span>;
    const keys = [...new Set(value.flatMap(item => (isScalar(item) ? [] : Object.keys(item as object))))];
    if (keys.length <= 12 && !value.some(Array.isArray)) {
      return (
        <Scroll>
          <table>
            <thead>
              <tr>
                {keys.map(k => (
                  <th key={k} scope="col">
                    {heading(k)}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {value.map((item, i) => (
                <tr key={i} className={i % 2 ? 'band' : undefined}>
                  {keys.map(k => (
                    <td key={k} className={typeof item[k] === 'number' ? 'mono' : undefined}>
                      {k in item ? <Data value={item[k]} depth={depth + 1} /> : null}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </Scroll>
      );
    }
    return <Json value={value} />;
  }
  const entries = Object.entries(value as object);
  if (entries.length === 0) return <span className="muted">none</span>;
  if (depth > 3) return <Json value={value} />;
  return (
    <dl className="facts small">
      {entries.map(([k, v]) => (
        <div key={k} style={{ display: 'contents' }}>
          <dt>{heading(k)}</dt>
          <dd>
            <Data value={v} depth={depth + 1} />
          </dd>
        </div>
      ))}
    </dl>
  );
}

export function Json({ value }: { value: unknown }) {
  return <Pre>{JSON.stringify(value, null, 2)}</Pre>;
}

export function Pre({ children }: { children: ReactNode }) {
  return (
    <Scroll>
      <pre>{children}</pre>
    </Scroll>
  );
}

/** Wide content. The keyboard can reach and scroll it whenever it does not fit. */
export function Scroll({ children }: { children: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  const [cut, setCut] = useState(false);
  useEffect(() => {
    const box = ref.current!;
    const observer = new ResizeObserver(() =>
      setCut(box.scrollWidth > box.clientWidth || box.scrollHeight > box.clientHeight),
    );
    observer.observe(box);
    if (box.firstElementChild) observer.observe(box.firstElementChild);
    return () => observer.disconnect();
  }, []);
  return (
    <div ref={ref} className="scroll" {...(cut ? { tabIndex: 0 } : {})}>
      {children}
    </div>
  );
}

/** Marks text that came out of Kafka or from an agent, and that nobody has checked. */
export function Untrusted({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="untrusted">
      <p className="small muted">{label}</p>
      {children}
    </div>
  );
}
