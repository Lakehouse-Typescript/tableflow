export type TableflowErrorCode =
  | 'INVALID_CONFIG'
  | 'KAFKA_RECORD_INVALID'
  | 'SCHEMA_REGISTRY_INVALID'
  | 'SCHEMA_UNSUPPORTED'
  | 'SCHEMA_EVOLUTION_REQUIRED'
  | 'MATERIALIZATION_FAILED';

export class TableflowError extends Error {
  constructor(
    readonly code: TableflowErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'TableflowError';
  }
}
