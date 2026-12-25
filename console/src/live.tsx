import { createContext, type ReactNode, useContext, useEffect, useRef, useState } from 'react';
import { api } from './api.ts';
import type { AuditEntry } from './types.ts';

interface Live {
  /** The latest decisions, oldest first. */
  decisions: AuditEntry[];
  connected: boolean;
  listen(listener: (entry: AuditEntry) => void): () => void;
}

const LiveContext = createContext<Live>({ decisions: [], connected: false, listen: () => () => {} });
const KEEP = 240;

const isDecision = (e: AuditEntry): boolean => e.decision !== 'none' && e.kind !== 'outcome';

/** Follows the audit log, so that every screen shows what happens as it happens. */
export function LiveProvider({ children }: { children: ReactNode }) {
  const [decisions, setDecisions] = useState<AuditEntry[]>([]);
  const [connected, setConnected] = useState(false);
  const listeners = useRef(new Set<(entry: AuditEntry) => void>());

  useEffect(() => {
    let stopped = false;
    const add = (entries: AuditEntry[]) =>
      setDecisions(known => {
        const all = new Map([...known, ...entries.filter(isDecision)].map(e => [e.seq, e]));
        return [...all.values()].sort((a, b) => a.seq - b.seq).slice(-KEEP);
      });
    const source = new EventSource('/api/events');
    source.addEventListener('ready', () => {
      setConnected(true);
      // Whatever happened while the stream was away.
      api<{ entries: AuditEntry[] }>('GET', `/audit?decisions=1&limit=${KEEP}`).then(
        ({ entries }) => !stopped && add(entries),
        () => {},
      );
    });
    source.addEventListener('audit', event => {
      const entry = JSON.parse((event as MessageEvent<string>).data) as AuditEntry;
      add([entry]);
      for (const listener of listeners.current) listener(entry);
    });
    source.addEventListener('error', () => setConnected(false));
    return () => {
      stopped = true;
      source.close();
    };
  }, []);

  const [listen] = useState(() => (listener: (entry: AuditEntry) => void) => {
    listeners.current.add(listener);
    return () => listeners.current.delete(listener);
  });
  return <LiveContext value={{ decisions, connected, listen }}>{children}</LiveContext>;
}

export const useLive = (): Live => useContext(LiveContext);

/** Calls back shortly after something relevant happened, once for a burst. */
export function useRefresh(relevant: (entry: AuditEntry) => boolean, refresh: () => void): void {
  const { listen } = useLive();
  const current = useRef({ relevant, refresh });
  current.current = { relevant, refresh };
  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const stop = listen(entry => {
      if (!current.current.relevant(entry)) return;
      clearTimeout(timer);
      timer = setTimeout(() => current.current.refresh(), 250);
    });
    return () => {
      clearTimeout(timer);
      stop();
    };
  }, [listen]);
}
