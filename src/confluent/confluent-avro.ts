import { hasConfluentFrame, readConfluentSchemaId } from './confluent-frame.js';
import { decodeAvroDatum, validateAvroSchema } from '../schema/avro-datum.js';
import type { SchemaLookupResponse } from './schema-registry-client.js';
import { TableflowError } from '../errors.js';

const schemas = new Map<string, Record<string, unknown>>();
const MAX_COMPILED_SCHEMAS = 256;

export interface DecodedConfluentAvro {
  schemaId: number | undefined;
  schemaText: string;
  schema: Record<string, unknown>;
  value: unknown;
}

// Keep the original schema text for decoding the union branch index.
export function avroRootForMapping(root: unknown): unknown {
  if (!Array.isArray(root) || root.length !== 2 || !root.includes('null')) return root;
  const branch: unknown = root.find((item) => item !== 'null');
  return typeof branch === 'object' && branch !== null && 'type' in branch && branch.type === 'record'
    ? branch
    : root;
}

function parsedSchema(text: string): Record<string, unknown> {
  const cached = schemas.get(text);
  if (cached) return cached;
  let schema: unknown;
  try {
    schema = avroRootForMapping(JSON.parse(text));
  } catch (cause) {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Registry returned invalid Avro schema JSON', {
      cause,
    });
  }
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro root schema must be a record');
  }
  try {
    validateAvroSchema(text);
  } catch (cause) {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned an invalid Avro schema', {
      cause,
    });
  }
  if (schemas.size >= MAX_COMPILED_SCHEMAS) schemas.delete(schemas.keys().next().value!);
  schemas.set(text, schema as Record<string, unknown>);
  return schema as Record<string, unknown>;
}

export function confluentSchemaId(input: Uint8Array): number {
  if (!hasConfluentSchemaId(input)) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      'Kafka value does not use the Confluent Schema Registry wire format',
    );
  }
  return readConfluentSchemaId(input);
}

export function hasConfluentSchemaId(input: Uint8Array): boolean {
  return hasConfluentFrame(input);
}

export function decodeConfluentAvro(
  input: Uint8Array,
  schemaResponse: SchemaLookupResponse,
  framed = true,
): DecodedConfluentAvro {
  const schemaType = schemaResponse.schemaType?.toUpperCase() ?? 'AVRO';
  if (schemaType !== 'AVRO') {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      `Schema Registry format ${schemaType} is outside this materializer slice`,
    );
  }
  const schema = parsedSchema(schemaResponse.schema);
  const schemaId = framed ? confluentSchemaId(input) : undefined;
  let value: unknown;
  try {
    value = decodeAvroDatum(schemaResponse.schema, framed ? input.subarray(5) : input);
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro datum is invalid', { cause });
  }
  return { schemaId, schemaText: schemaResponse.schema, schema, value };
}
