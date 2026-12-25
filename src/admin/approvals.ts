import type { Change } from '../core/changes.ts';
import { GatewayError } from '../core/errors.ts';
import { type Caller, describeCaller } from '../core/pipeline.ts';
import { newId } from '../core/secrets.ts';
import type { Gateway } from '../gateway.ts';

/** An approval needs a password entered this recently. */
export const FRESH_SIGN_IN = 10 * 60_000;

export interface Verdict {
  approve: boolean;
  note?: string | undefined;
  /** What the approver typed, for changes that cannot be undone. */
  typed?: string | undefined;
}

/** Why this person may not decide about a change, or undefined when they may. */
export function whyNot(gateway: Gateway, caller: Caller, change: Change): string | undefined {
  const { pipeline, directory } = gateway;
  if (caller.via !== 'console' || caller.principal.kind !== 'human')
    return 'Only people decide, in the console.';
  const requester = directory.principal(change.principal_id);
  const own = change.principal_id === caller.principal.id;
  const owns = requester?.owner_id === caller.principal.id;
  if (change.requirement === 'confirm' && (own || owns)) return undefined;
  const may = pipeline.decide(
    caller,
    { action: 'gateway.approvals.decide', resource: { type: 'gateway', name: 'approvals' } },
    'gateway',
  ).allowed;
  if (!may) return 'You do not have permission to decide about changes (gateway.approvals.decide).';
  if (own) return 'You asked for this change yourself. Another person has to decide.';
  if (owns) return `You answer for ${requester?.name}, so another person has to decide.`;
  return undefined;
}

export function decideChange(
  gateway: Gateway,
  caller: Caller,
  authenticatedAt: number,
  id: string,
  verdict: Verdict,
): Change {
  const { changes, audit, pipeline } = gateway;
  const change = changes.get(id);
  if (!change || !mayRead(gateway, caller, change)) {
    throw new GatewayError('not_found_or_denied', `Request "${id}" does not exist.`);
  }
  const operation = verdict.approve ? 'change.approve' : 'change.refuse';
  const reason = whyNot(gateway, caller, change);
  if (reason) {
    audit.append({
      kind: 'admin',
      operation,
      cluster: change.cluster,
      decision: 'refused',
      requestId: newId('req'),
      changeId: id,
      body: {
        ...describeCaller(caller),
        action: 'gateway.approvals.decide',
        reason,
        summary: change.plan.title,
      },
    });
    throw new GatewayError('denied', reason);
  }
  if (verdict.approve) {
    if (authenticatedAt < Date.now() - FRESH_SIGN_IN) {
      throw new GatewayError('denied', 'Enter your password again to approve this.', {
        details: { reauthenticate: true },
      });
    }
    const expected = change.plan.type_to_confirm;
    if (expected && verdict.typed !== expected) {
      throw new GatewayError('invalid_arguments', `Type ${expected} to approve this. It cannot be undone.`);
    }
  } else if (!verdict.note?.trim()) {
    throw new GatewayError('invalid_arguments', 'Say why, so that the requester knows what to do instead.');
  }
  const decided = changes.decide(id, verdict.approve, caller.principal.id, verdict.note?.trim() || undefined);
  pipeline.recordAdmin(
    caller,
    operation,
    'gateway.approvals.decide',
    `${verdict.approve ? 'Approved' : 'Refused'}: ${change.plan.title}`,
    { cluster: change.cluster, changeId: id, body: { stated_reason: verdict.note } },
  );
  return decided;
}

/** People see their own requests, those of their agents, and everything when they decide or audit. */
export function mayRead(gateway: Gateway, caller: Caller, change: Change): boolean {
  if (visiblePrincipals(gateway, caller).includes(change.principal_id)) return true;
  return (['approvals.decide', 'audit.read'] as const).some(
    name =>
      gateway.pipeline.decide(
        caller,
        { action: `gateway.${name}`, resource: { type: 'gateway', name: name.split('.')[0]! } },
        'gateway',
      ).allowed,
  );
}

export function visiblePrincipals(gateway: Gateway, caller: Caller): string[] {
  const { id } = caller.principal;
  return [
    id,
    ...gateway.directory
      .principals()
      .filter(p => p.owner_id === id)
      .map(p => p.id),
  ];
}
