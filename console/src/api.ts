import { useCallback, useEffect, useRef, useState } from 'react';
import type { ErrorBody } from './types.ts';

let csrf = '';
export const setCsrf = (value: string): void => {
  csrf = value;
};

export class ApiError extends Error {
  readonly code: string;
  readonly status: number;
  readonly details: Record<string, any> | undefined;
  readonly hint: string | undefined;

  constructor(status: number, body: Partial<ErrorBody>) {
    super(body.message ?? 'The gateway gave no reason.');
    this.status = status;
    this.code = body.code ?? 'unknown';
    this.details = body.details;
    this.hint = body.next?.hint;
  }
}

const signedOut = new EventTarget();
export const onSignedOut = (listener: () => void): (() => void) => {
  signedOut.addEventListener('out', listener);
  return () => signedOut.removeEventListener('out', listener);
};

export async function request(method: string, path: string, body?: unknown, signal?: AbortSignal) {
  let response: Response;
  try {
    response = await fetch(`/api${path}`, {
      method,
      signal: signal ?? null,
      headers: {
        ...(method === 'GET' ? {} : { 'x-csrf-token': csrf }),
        ...(body === undefined ? {} : { 'content-type': 'application/json' }),
      },
      body: body === undefined ? null : JSON.stringify(body),
    });
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new ApiError(0, {
      code: 'unreachable',
      message: 'The gateway does not answer. Check that it is running and that you are online.',
    });
  }
  if (response.ok) return response;
  const answer = await response.json().catch(() => ({}));
  if (response.status === 401) signedOut.dispatchEvent(new Event('out'));
  throw new ApiError(response.status, answer.error ?? {});
}

export async function api<T = void>(method: string, path: string, body?: unknown): Promise<T> {
  const response = await request(method, path, body);
  return (response.status === 204 ? undefined : await response.json()) as T;
}

export interface Loaded<T> {
  data: T | undefined;
  error: ApiError | undefined;
  loading: boolean;
  /** When the data was loaded. It stays on screen when a later attempt fails. */
  at: number | undefined;
  reload(): void;
}

export function useApi<T>(path: string | null): Loaded<T> {
  const [state, setState] = useState<Omit<Loaded<T>, 'reload'> & { path: string | null }>({
    path,
    data: undefined,
    error: undefined,
    loading: path !== null,
    at: undefined,
  });
  const [round, setRound] = useState(0);
  const latest = useRef(0);

  // A new round loads the same path again.
  useEffect(() => {
    if (path === null) return;
    const ticket = ++latest.current;
    setState(s =>
      s.path === path ? { ...s, loading: true } : { ...s, path, data: undefined, loading: true },
    );
    api<T>('GET', path).then(
      data => {
        if (ticket === latest.current)
          setState({ path, data, error: undefined, loading: false, at: Date.now() });
      },
      error => {
        if (ticket === latest.current) setState(s => ({ ...s, error, loading: false }));
      },
    );
  }, [path, round]);

  const reload = useCallback(() => setRound(r => r + 1), []);
  return { ...state, reload };
}
