import { Buffer } from 'node:buffer';
import { randomBytes } from 'node:crypto';
import { readAvro } from 'avro-type';
import type { SchemaLookupResponse } from './schema-registry-client.js';
import { TableflowError } from './errors.js';

export interface DecodedConfluentAvro {
  schemaId: number | undefined;
  schemaText: string;
  schema: Record<string, unknown>;
  value: unknown;
}

function encodeLong(value: number): Buffer {
  let remaining = BigInt(value);
  let encoded = (remaining << 1n) ^ (remaining >> 63n);
  const bytes: number[] = [];
  while ((encoded & ~0x7fn) !== 0n) {
    bytes.push(Number((encoded & 0x7fn) | 0x80n));
    encoded >>= 7n;
  }
  bytes.push(Number(encoded));
  return Buffer.from(bytes);
}

function encodeBytes(value: string | Uint8Array): Buffer {
  const bytes = typeof value === 'string' ? Buffer.from(value, 'utf8') : Buffer.from(value);
  return Buffer.concat([encodeLong(bytes.length), bytes]);
}

function wrapDatum(schemaText: string, datum: Uint8Array): Buffer {
  const sync = randomBytes(16);
  const metadata = Buffer.concat([
    encodeLong(2),
    encodeBytes('avro.schema'),
    encodeBytes(schemaText),
    encodeBytes('avro.codec'),
    encodeBytes('null'),
    encodeLong(0),
  ]);
  const block = Buffer.concat([
    encodeLong(1),
    encodeLong(datum.byteLength),
    Buffer.from(datum.buffer, datum.byteOffset, datum.byteLength),
    sync,
  ]);
  return Buffer.concat([
    Buffer.from([0x4f, 0x62, 0x6a, 0x01]),
    metadata,
    sync,
    block,
  ]);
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
  let schema: unknown;
  try {
    schema = JSON.parse(schemaResponse.schema);
  } catch (cause) {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Registry returned invalid Avro schema JSON', { cause });
  }
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro root schema must be a record');
  }
  const datum = framed ? input.subarray(5) : input;
  let value: unknown;
  try {
    const records = readAvro(wrapDatum(schemaResponse.schema, datum)).records[Symbol.iterator]();
    const first = records.next();
    if (first.done) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro datum did not contain a record');
    }
    if (!records.next().done) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro datum contains more than one record');
    }
    value = first.value;
  } catch (cause) {
    if (cause instanceof TableflowError) throw cause;
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro datum is invalid', { cause });
  }
  return {
    schemaId: framed ? confluentSchemaId(input) : undefined,
    schemaText: schemaResponse.schema,
    schema: schema as Record<string, unknown>,
    value,
  };
}
