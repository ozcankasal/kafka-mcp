/**
 * Errors that are safe to show to a caller. Anything that is not a GatewayError is
 * replaced with a generic message and a request id before it leaves the process.
 */
export type ErrorCode =
  | 'invalid_arguments'
  | 'not_found_or_denied'
  | 'denied'
  | 'insufficient_scope'
  | 'rate_limited'
  | 'conflict'
  | 'precondition_failed'
  | 'change_expired'
  | 'unsupported'
  | 'kafka_error'
  | 'kafka_unavailable'
  | 'upstream_error'
  | 'outcome_unknown'
  | 'internal';

export interface NextStep {
  tool?: string;
  arguments?: Record<string, unknown>;
  hint?: string;
}

export interface ErrorOptions {
  retryable?: boolean;
  retryAfterMs?: number;
  next?: NextStep;
  details?: Record<string, unknown>;
  cause?: unknown;
}

export class GatewayError extends Error {
  readonly code: ErrorCode;
  readonly retryable: boolean;
  readonly retryAfterMs?: number;
  readonly next?: NextStep;
  readonly details?: Record<string, unknown>;

  constructor(code: ErrorCode, message: string, options: ErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'GatewayError';
    this.code = code;
    this.retryable = options.retryable ?? false;
    if (options.retryAfterMs !== undefined) this.retryAfterMs = options.retryAfterMs;
    if (options.next) this.next = options.next;
    if (options.details) this.details = options.details;
  }
}

export interface ErrorBody {
  code: ErrorCode;
  message: string;
  retryable: boolean;
  retry_after_ms?: number;
  next?: NextStep;
  details?: Record<string, unknown>;
  request_id: string;
}

export function toErrorBody(error: unknown, requestId: string): ErrorBody {
  if (!(error instanceof GatewayError)) {
    return {
      code: 'internal',
      message: `The gateway hit an unexpected error. Ask an operator to look up request ${requestId}.`,
      retryable: false,
      request_id: requestId,
    };
  }
  const body: ErrorBody = {
    code: error.code,
    message: error.message,
    retryable: error.retryable,
    request_id: requestId,
  };
  if (error.retryAfterMs !== undefined) body.retry_after_ms = error.retryAfterMs;
  if (error.next) body.next = error.next;
  if (error.details) body.details = error.details;
  return body;
}
