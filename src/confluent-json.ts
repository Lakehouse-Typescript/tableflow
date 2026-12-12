import { Buffer } from 'node:buffer';
import { TableflowError } from './errors.js';

export interface DecodedConfluentJson {
  schema: Record<string, unknown>;
  value: unknown;
}

export function decodeConfluentJson(
  input: Uint8Array,
  schemaText: string,
  framed: boolean,
): DecodedConfluentJson {
  let schema: unknown;
  try {
    schema = JSON.parse(schemaText) as unknown;
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Registry returned invalid JSON Schema text', { cause });
  }
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON Schema root must be an object');
  }
  const payload = framed ? input.subarray(5) : input;
  try {
    return {
      schema: schema as Record<string, unknown>,
      value: JSON.parse(Buffer.from(payload).toString('utf8')) as unknown,
    };
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka value is not valid JSON', { cause });
  }
}
