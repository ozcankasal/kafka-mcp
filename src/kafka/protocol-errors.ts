import {
  findErrorBy,
  type MultipleErrors,
  NetworkError,
  protocolErrors,
  protocolErrorsCodesById,
  ResponseError,
  TimeoutError,
  UnsupportedApiError,
} from '@platformatic/kafka';
import { GatewayError } from '../core/errors.ts';

/** Broker error codes added since the client library's table was last updated. */
const NEWER_ERRORS: [code: number, id: string, message: string][] = [
  [128, 'INVALID_REGULAR_EXPRESSION', 'The regular expression is not valid.'],
  [129, 'REBOOTSTRAP_REQUIRED', 'The client metadata is stale and the client should bootstrap again.'],
  [130, 'STREAMS_INVALID_TOPOLOGY', 'The supplied topology is invalid.'],
  [131, 'STREAMS_INVALID_TOPOLOGY_EPOCH', 'The supplied topology epoch is invalid.'],
  [132, 'STREAMS_TOPOLOGY_FENCED', 'The supplied topology epoch is outdated.'],
  [134, 'GROUP_DELETION_FAILED', 'The group could not be deleted completely.'],
  [135, 'STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED', 'The topology description could not be updated.'],
  [136, 'CONTROLLER_ID_NOT_REGISTERED', 'The controller id is not registered.'],
];

type ErrorTable = Record<string, { id: string; code: number; canRetry: boolean; message: string }>;
const table = protocolErrors as unknown as ErrorTable;
const idsByCode = protocolErrorsCodesById as unknown as Record<number, string>;

for (const [code, id, message] of NEWER_ERRORS) {
  table[id] ??= { id, code, canRetry: false, message };
  idsByCode[code] ??= id;
}

export function errorName(code: number): string {
  return code === 0 ? 'NONE' : (idsByCode[code] ?? `UNKNOWN_ERROR_${code}`);
}

export function errorMessage(code: number, detail?: string | null): string {
  if (detail) return detail;
  return table[errorName(code)]?.message ?? `The broker returned error code ${code}.`;
}

/** Whether Kafka says that the same request may work a moment later. */
export function mayPass(code: number): boolean {
  return table[errorName(code)]?.canRetry ?? false;
}

/** Names of the broker errors contained in an error thrown by the client. */
export function brokerErrorIds(error: unknown): string[] {
  if (!(error instanceof ResponseError)) return [];
  return (error as MultipleErrors).errors.map(e => String((e as { apiId?: string }).apiId ?? 'UNKNOWN'));
}

/** Rejections that guarantee the broker did nothing, so the request may be sent again elsewhere. */
const SAFE_TO_RESEND = new Set([
  'NOT_CONTROLLER',
  'NOT_COORDINATOR',
  'COORDINATOR_LOAD_IN_PROGRESS',
  'COORDINATOR_NOT_AVAILABLE',
  'NOT_LEADER_OR_FOLLOWER',
  'LEADER_NOT_AVAILABLE',
  'FENCED_LEADER_EPOCH',
  // The coordinator is still finishing the previous transaction, as after fencing an open one.
  'CONCURRENT_TRANSACTIONS',
]);

export function isSafeToResend(error: unknown): boolean {
  const ids = brokerErrorIds(error);
  return ids.length > 0 && ids.every(id => SAFE_TO_RESEND.has(id));
}

export function isConnectionProblem(error: unknown): boolean {
  return (
    error instanceof Error &&
    (findErrorBy(error, 'code', NetworkError.code) !== null ||
      findErrorBy(error, 'code', TimeoutError.code) !== null)
  );
}

const HINTS: Record<string, string> = {
  TOPIC_AUTHORIZATION_FAILED: 'The Kafka identity used by the gateway lacks an ACL on this topic.',
  GROUP_AUTHORIZATION_FAILED: 'The Kafka identity used by the gateway lacks an ACL on this group.',
  CLUSTER_AUTHORIZATION_FAILED: 'The Kafka identity used by the gateway lacks a cluster-level ACL.',
  TRANSACTIONAL_ID_AUTHORIZATION_FAILED:
    'The Kafka identity used by the gateway lacks an ACL on this transactional id.',
  NON_EMPTY_GROUP: 'Stop every member of the group first, then try again.',
  GROUP_SUBSCRIBED_TO_TOPIC: 'A running member still subscribes to this topic. Stop it first.',
  NOT_ENOUGH_REPLICAS: 'Too few in-sync replicas are available. Check cluster health first.',
};

/** Turns a client or broker failure into an error that is safe and useful to a caller. */
export function toGatewayError(error: unknown, operation: string): GatewayError {
  if (error instanceof GatewayError) return error;
  if (error instanceof ResponseError) {
    const problems = (error as MultipleErrors).errors.map(e => {
      const item = e as { apiId?: string; serverErrorMessage?: string | null; message: string };
      return { id: item.apiId ?? 'UNKNOWN', message: item.serverErrorMessage || item.message };
    });
    const first = problems[0] ?? { id: 'UNKNOWN', message: 'Unknown broker error.' };
    const hint = HINTS[first.id];
    return new GatewayError('kafka_error', `Kafka refused ${operation}: ${first.message} (${first.id})`, {
      cause: error,
      retryable: problems.every(p => table[p.id]?.canRetry),
      details: { broker_errors: [...new Set(problems.map(p => p.id))] },
      ...(hint ? { next: { hint } } : {}),
    });
  }
  if (error instanceof UnsupportedApiError) {
    return new GatewayError('unsupported', `This Kafka cluster does not support ${operation}.`, {
      cause: error,
    });
  }
  if (isConnectionProblem(error)) {
    return new GatewayError('kafka_unavailable', `Kafka could not be reached for ${operation}.`, {
      cause: error,
      retryable: true,
      retryAfterMs: 2_000,
    });
  }
  return new GatewayError('internal', `Unexpected failure during ${operation}.`, { cause: error });
}
