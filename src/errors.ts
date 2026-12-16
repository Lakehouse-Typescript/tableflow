export type TableflowErrorCode =
  | 'INVALID_CONFIG'
  | 'KAFKA_RECORD_INVALID'
  | 'SCHEMA_REGISTRY_INVALID'
  | 'SCHEMA_REGISTRY_NOT_FOUND'
  | 'SCHEMA_UNSUPPORTED'
  | 'SCHEMA_EVOLUTION_REQUIRED'
  | 'MATERIALIZATION_FAILED';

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
