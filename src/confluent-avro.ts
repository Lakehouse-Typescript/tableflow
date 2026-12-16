import { Buffer } from 'node:buffer';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import type { SchemaLookupResponse } from './schema-registry-client.js';
import { TableflowError } from './errors.js';

interface AvroDatumDecoder {
  fromBuffer(bytes: Uint8Array): unknown;
}

interface CompiledAvroSchema {
  schema: Record<string, unknown>;
  decoder: AvroDatumDecoder;
}

type AvroCompiler = (schema: unknown) => AvroDatumDecoder;

const requireModule = createRequire(import.meta.url);
const avroTypeEntry = requireModule.resolve('avro-type');
const avroTypeModule = (await import(
  pathToFileURL(resolve(dirname(avroTypeEntry), 'avro/type.js')).href
)) as { compile: AvroCompiler };
const compiledSchemas = new Map<string, CompiledAvroSchema>();
const MAX_COMPILED_SCHEMAS = 256;

export interface DecodedConfluentAvro {
  schemaId: number | undefined;
  schemaText: string;
  schema: Record<string, unknown>;
  value: unknown;
}

function compiledSchema(schemaText: string): CompiledAvroSchema {
  const cached = compiledSchemas.get(schemaText);
  if (cached) return cached;
  let schema: unknown;
  try {
    schema = JSON.parse(schemaText) as unknown;
  } catch (cause) {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Registry returned invalid Avro schema JSON', {
      cause,
    });
  }
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro root schema must be a record');
  }
  let decoder: AvroDatumDecoder;
  try {
    decoder = avroTypeModule.compile(schema);
  } catch (cause) {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned an invalid Avro schema', {
      cause,
    });
  }
  const compiled = { schema: schema as Record<string, unknown>, decoder };
  if (compiledSchemas.size >= MAX_COMPILED_SCHEMAS) {
    const first = compiledSchemas.keys().next();
    if (!first.done) compiledSchemas.delete(first.value);
  }
  compiledSchemas.set(schemaText, compiled);
  return compiled;
}

export function confluentSchemaId(input: Uint8Array): number {
  if (!hasConfluentSchemaId(input)) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      'Kafka value does not use the Confluent Schema Registry wire format',
    );
  }
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  return bytes.readUInt32BE(1);
}

export function hasConfluentSchemaId(input: Uint8Array): boolean {
  return input.byteLength >= 5 && input[0] === 0;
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
  const compiled = compiledSchema(schemaResponse.schema);
  const datum = framed ? input.subarray(5) : input;
  let value: unknown;
  try {
    value = compiled.decoder.fromBuffer(datum);
  } catch (cause) {
    if (cause instanceof TableflowError) throw cause;
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro datum is invalid', { cause });
  }
  return {
    schemaId: framed ? confluentSchemaId(input) : undefined,
    schemaText: schemaResponse.schema,
    schema: compiled.schema,
    value,
  };
}
