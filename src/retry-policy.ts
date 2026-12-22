import { KafkaBrokerError, KafkaTransportError } from 'kafka-platform/client';
import { isPermanentConnectionFailure } from './http.js';

const retryableNetworkCodes = new Set([
  'ECONNABORTED',
  'ECONNREFUSED',
  'ECONNRESET',
  'EAI_AGAIN',
  'ENETDOWN',
  'ENETUNREACH',
  'EPIPE',
  'ETIMEDOUT',
  'UND_ERR_BODY_TIMEOUT',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
]);
const kafkaRebalanceCodes = new Set([22, 25, 27]);
const retryableKafkaCodes = new Set([
  5,
  6,
  7,
  8,
  9,
  13,
  14,
  15,
  16,
  ...kafkaRebalanceCodes,
  56,
  74,
  75,
  78,
  80,
  100,
]);

export function isKafkaRebalanceError(error: unknown): boolean {
  return error instanceof KafkaBrokerError && kafkaRebalanceCodes.has(error.errorCode);
}

function hasBlockedOutcome(error: unknown, seen = new Set<object>()): boolean {
  if (typeof error !== 'object' || error === null || seen.has(error)) return false;
  seen.add(error);
  const value = error as Record<string, unknown>;
  if (value['name'] === 'AbortError' || value['name'] === 'AbortErrorException') return true;
  const codes = [value['code'], value['deltaCode'], value['icebergCode'], value['sqlCode']];
  if (
    codes.some(
      (code) =>
        code === 'ABORT_ERR' || code === 'COMMIT_STATE_UNKNOWN' || code === 'FILE_WRITE_STATE_UNKNOWN',
    )
  ) {
    return true;
  }
  if (
    value['name'] === 'AggregateError' &&
    Array.isArray(value['errors']) &&
    value['errors'].some((nested: unknown) => hasBlockedOutcome(nested, seen))
  ) {
    return true;
  }
  return hasBlockedOutcome(value['cause'], seen);
}

function isTransient(error: unknown, seen: Set<object>): boolean {
  if (typeof error !== 'object' || error === null || seen.has(error)) return false;
  seen.add(error);
  if (isPermanentConnectionFailure(error)) return false;
  if (error instanceof KafkaBrokerError) return retryableKafkaCodes.has(error.errorCode);
  if (error instanceof KafkaTransportError) return true;
  const value = error as Record<string, unknown>;
  if (value['name'] === 'AggregateError' && Array.isArray(value['errors'])) {
    return (
      value['errors'].length > 0 &&
      value['errors'].every((nested: unknown) => isTransient(nested, new Set(seen)))
    );
  }
  if (
    value['retryable'] === true ||
    [value['code'], value['deltaCode'], value['icebergCode'], value['sqlCode']].includes('COMMIT_CONFLICT')
  )
    return true;
  const status = value['status'];
  if (typeof status === 'number' && (status === 408 || status === 429 || (status >= 500 && status <= 599))) {
    return true;
  }
  const code = value['code'];
  if (typeof code === 'string' && retryableNetworkCodes.has(code)) return true;
  return isTransient(value['cause'], seen);
}

/** Retries transient failures only when every write outcome is known. */
export function isRetryableMaterializationError(error: unknown): boolean {
  return !hasBlockedOutcome(error) && isTransient(error, new Set());
}
