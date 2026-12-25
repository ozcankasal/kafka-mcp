import { type KeyboardEvent, useEffect, useRef, useState } from 'react';
import { useApi } from './api.ts';
import { useLive, useRefresh } from './live.tsx';
import { go } from './router.tsx';
import type { AuditEntry, Change } from './types.ts';
import { Mark, type MarkKind, Moment, Status } from './ui.tsx';

const WORDS: Record<MarkKind, string> = {
  allowed: 'allowed',
  refused: 'refused',
  waiting: 'waiting',
  approved: 'approved',
};

/** One cell per decision, the newest on the right. It stands still while somebody looks at it. */
export function Tape() {
  const { decisions, connected } = useLive();
  const [frozen, setFrozen] = useState<AuditEntry[]>();
  const [picked, setPicked] = useState<number>();
  const newest = useRef(0);
  const approved = useApprovals();

  const cells = frozen ?? decisions;
  const current = cells.find(e => e.seq === picked) ?? cells.at(-1);
  const seen = newest.current;
  useEffect(() => {
    newest.current = cells.at(-1)?.seq ?? 0;
  }, [cells]);

  const kindOf = (e: AuditEntry): MarkKind =>
    e.decision === 'refused'
      ? 'refused'
      : e.decision === 'waiting'
        ? approved.has(e.change_id ?? '')
          ? 'approved'
          : 'waiting'
        : 'allowed';

  const open = (e: AuditEntry | undefined) => e && go(`/audit?entry=${e.seq}`);
  const move = (event: KeyboardEvent) => {
    const at = cells.findIndex(e => e.seq === current?.seq);
    const to = { ArrowLeft: at - 1, ArrowRight: at + 1, Home: 0, End: cells.length - 1 }[event.key];
    if (to !== undefined) {
      event.preventDefault();
      setPicked(cells[Math.max(0, Math.min(cells.length - 1, to))]?.seq);
    } else if (event.key === 'Enter') open(current);
  };

  return (
    <section className="tape" aria-label="What happens now">
      <div
        className="tape-cells"
        role="listbox"
        aria-label="Latest decisions, newest last"
        aria-orientation="horizontal"
        aria-activedescendant={current ? `tape-${current.seq}` : undefined}
        tabIndex={0}
        onKeyDown={move}
        onFocus={() => {
          setFrozen(decisions);
          setPicked(decisions.at(-1)?.seq);
        }}
        onBlur={() => {
          setFrozen(undefined);
          setPicked(undefined);
        }}
      >
        {cells.map(e => {
          const kind = kindOf(e);
          return (
            // biome-ignore lint/a11y/useFocusableInteractive: the list has the focus and names the active cell
            // biome-ignore lint/a11y/useKeyWithClickEvents: the list handles the keyboard
            <div
              key={e.seq}
              id={`tape-${e.seq}`}
              role="option"
              aria-selected={e.seq === picked}
              aria-label={`${e.body.principal?.name ?? 'somebody'}, ${e.operation}, ${WORDS[kind]}`}
              className={`tape-cell${seen && e.seq > seen ? ' new' : ''}`}
              onMouseEnter={() => setPicked(e.seq)}
              onMouseLeave={() => !frozen && setPicked(undefined)}
              onClick={() => open(e)}
            >
              <Mark kind={kind} height={39} />
            </div>
          );
        })}
      </div>
      <div className="tape-now">
        {current ? (
          <>
            <Status kind={kindOf(current)}>
              {current.body.principal?.name ?? 'Somebody'} {current.operation}
            </Status>
            <span className="muted">
              <Moment at={current.at} />
            </span>
          </>
        ) : (
          <span className="muted">
            {connected ? 'Every decision of the gateway appears here.' : 'Not connected.'}
          </span>
        )}
        {!connected && current && <span className="muted">(reconnecting)</span>}
      </div>
    </section>
  );
}

/** Requests that a person approved: their hole in the tape is filled with the pen. */
function useApprovals(): Set<string> {
  const { data, reload } = useApi<{ changes: Change[] }>('/changes');
  useRefresh(e => e.operation === 'change.approve', reload);
  return new Set(data?.changes.filter(c => c.decided_by_name && c.status !== 'rejected').map(c => c.id));
}
