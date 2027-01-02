import type { TableflowApiIssue } from './cloud-client.js';

export class HttpRedirectError extends Error {}

const tableflowErrorCodes = {
  INVALID_CONFIG: true,
  KAFKA_RECORD_INVALID: true,
  SCHEMA_REGISTRY_INVALID: true,
  SCHEMA_REGISTRY_NOT_FOUND: true,
  SCHEMA_UNSUPPORTED: true,
  SCHEMA_EVOLUTION_REQUIRED: true,
  MATERIALIZATION_FAILED: true,
};

export type TableflowErrorCode = keyof typeof tableflowErrorCodes;

/** Reads a recognized Tableflow code across package boundaries. */
export function getTableflowErrorCode(error: unknown): TableflowErrorCode | undefined {
  if (typeof error !== 'object' || error === null) return;
  try {
    const code: unknown = Object.getOwnPropertyDescriptor(error, 'code')?.value;
    if (typeof code === 'string' && Object.hasOwn(tableflowErrorCodes, code)) {
      return code as TableflowErrorCode;
    }
  } catch {
    // A thrown proxy may reject property inspection.
  }
}

export class TableflowError extends Error {
  readonly retryable: boolean;
  readonly status: number | undefined;
  readonly url: string | undefined;

  constructor(
    readonly code: TableflowErrorCode,
    message: string,
    options?: ErrorOptions & { retryable?: boolean; status?: number; url?: string },
  ) {
    super(message, options);
    this.name = 'TableflowError';
    this.retryable = options?.retryable ?? false;
    this.status = options?.status;
    this.url = options?.url;
  }
}

export class TableflowApiError extends Error {
  readonly errors: TableflowApiIssue[];
  readonly requestId: string | undefined;
  readonly retryAfter: number | undefined;
  readonly rateLimit: {
    limit: number | undefined;
    remaining: number | undefined;
    resetSeconds: number | undefined;
  };

  constructor(
    readonly status: number,
    errors: TableflowApiIssue[],
    responseText: string,
    headers: Headers,
  ) {
    const detail = errors
      .map((issue) => issue.detail ?? issue.title ?? issue.message ?? issue.code)
      .filter((value): value is string => Boolean(value))
      .join('; ');
    super(detail || responseText || `Confluent Tableflow API returned HTTP ${status}`);
    this.name = 'TableflowApiError';
    this.errors = errors;
    this.requestId = headers.get('x-request-id') ?? undefined;
    this.retryAfter = parseRetryAfter(headers.get('retry-after'));
    this.rateLimit = {
      limit: parseHeaderNumber(headers.get('x-ratelimit-limit')),
      remaining: parseHeaderNumber(headers.get('x-ratelimit-remaining')),
      resetSeconds: parseHeaderNumber(headers.get('x-ratelimit-reset')),
    };
  }
}

function parseHeaderNumber(value: string | null): number | undefined {
  if (value === null) return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function parseRetryAfter(value: string | null): number | undefined {
  if (value === null) return undefined;
  if (/^\d+$/u.test(value)) {
    const seconds = Number(value);
    return Number.isSafeInteger(seconds) ? seconds : undefined;
  }
  if (!/[A-Za-z]{3}/u.test(value)) return undefined;
  const retryAt = Date.parse(value);
  if (!Number.isFinite(retryAt)) return undefined;
  return Math.ceil(Math.max(0, retryAt - Date.now()) / 1_000);
}

/** Match TableflowError and optionally narrow its code. */
export function isTableflowError<Value extends TableflowError['code']>(
  error: unknown,
  code: Value,
  ...others: Value[]
): error is TableflowError & { readonly code: Value };
export function isTableflowError(error: unknown, ...codes: TableflowError['code'][]): error is TableflowError;
export function isTableflowError(
  error: unknown,
  ...codes: TableflowError['code'][]
): error is TableflowError {
  return error instanceof TableflowError && (codes.length === 0 || codes.includes(error.code));
}

export function isTableflowApiError<Value extends TableflowApiError['status']>(
  error: unknown, status: Value, ...others: Value[]
): error is TableflowApiError & { readonly status: Value };
export function isTableflowApiError(error: unknown, ...statuses: TableflowApiError['status'][]): error is TableflowApiError;
export function isTableflowApiError(error: unknown, ...statuses: TableflowApiError['status'][]): error is TableflowApiError {
  return error instanceof TableflowApiError &&
    (statuses.length === 0 || statuses.includes(error.status));
}

export function isHttpRedirectError(error: unknown): error is HttpRedirectError {
  return error instanceof HttpRedirectError;
}
