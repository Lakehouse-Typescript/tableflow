import { defineSchema } from 'iceberg-typescript';
import type { FieldDefinition, Schema, TypeDefinition } from 'iceberg-typescript';
import { TableflowError } from './errors.js';

interface AvroField {
  name: string;
  type: unknown;
  doc?: string;
}

interface AvroObject extends Record<string, unknown> {
  name?: unknown;
  type?: unknown;
  doc?: unknown;
  logicalType?: unknown;
  fields?: unknown;
  items?: unknown;
  values?: unknown;
  size?: unknown;
  precision?: unknown;
  scale?: unknown;
}

interface MappedType {
  type: TypeDefinition;
  nullable: boolean;
}

function object(value: unknown, label: string): AvroObject {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `${label} must be an object`);
  }
  return value as AvroObject;
}

function nullableType(input: unknown): MappedType {
  if (Array.isArray(input)) {
    const branches = input.filter((item) => item !== 'null');
    const nullable = branches.length !== input.length;
    if (branches.length !== 1) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        'Avro unions must contain one data type and may include null',
      );
    }
    const mapped = nullableType(branches[0]);
    return { type: mapped.type, nullable: nullable || mapped.nullable };
  }
  return { type: avroType(input), nullable: false };
}

export function avroFields(input: unknown): FieldDefinition[] {
  if (!Array.isArray(input)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro record fields must be an array');
  }
  const names = new Set<string>();
  return input.map((raw): FieldDefinition => {
    const field = object(raw, 'Avro field') as AvroObject & AvroField;
    if (typeof field.name !== 'string' || !field.name) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro fields require a name');
    }
    if (names.has(field.name)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `Duplicate Avro field '${field.name}'`);
    }
    names.add(field.name);
    const mapped = nullableType(field.type);
    return {
      name: field.name,
      type: mapped.type,
      required: !mapped.nullable,
      ...(typeof field.doc === 'string' && { doc: field.doc }),
    };
  });
}

function avroType(input: unknown): TypeDefinition {
  if (typeof input === 'string') {
    switch (input) {
      case 'null':
        return 'unknown';
      case 'boolean':
      case 'int':
      case 'long':
      case 'float':
      case 'double':
      case 'string':
      case 'bytes':
        return input === 'bytes' ? 'binary' : input;
      default:
        throw new TableflowError('SCHEMA_UNSUPPORTED', `Avro named type '${input}' needs a registry reference`);
    }
  }
  if (Array.isArray(input)) {
    return nullableType(input).type;
  }
  const schema = object(input, 'Avro type');
  const type = schema.type;
  const logicalType = schema.logicalType;
  if (logicalType === 'date') return 'date';
  if (logicalType === 'time-millis' || logicalType === 'time-micros') return 'time';
  if (logicalType === 'timestamp-millis' || logicalType === 'timestamp-micros') return 'timestamptz';
  if (logicalType === 'local-timestamp-millis' || logicalType === 'local-timestamp-micros') return 'timestamp';
  if (logicalType === 'uuid') return 'string';
  if (logicalType === 'decimal') {
    const precision = schema.precision;
    const scale = schema.scale ?? 0;
    if (typeof precision !== 'number' || typeof scale !== 'number') {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro decimal requires precision and scale');
    }
    return `decimal(${precision},${scale})`;
  }
  switch (type) {
    case 'record':
      return { type: 'struct', fields: avroFields(schema.fields) };
    case 'array': {
      const element = nullableType(schema.items);
      return { type: 'list', element: element.type, elementRequired: !element.nullable };
    }
    case 'map': {
      const value = nullableType(schema.values);
      return { type: 'map', key: 'string', value: value.type, valueRequired: !value.nullable };
    }
    case 'enum':
      return 'string';
    case 'fixed': {
      if (typeof schema.size !== 'number' || schema.size <= 0) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro fixed type requires a positive size');
      }
      return 'binary';
    }
    default:
      return avroType(type);
  }
}

export function icebergSchemaForAvroRecords(
  keySchema: Record<string, unknown> | undefined,
  valueSchema: Record<string, unknown>,
  metadataNames: readonly [string, string, string, string, string],
  includeRawKey = false,
): Schema {
  if (valueSchema['type'] !== 'record') {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Kafka value schema must be an Avro record');
  }
  return icebergSchemaFromFields(
    keySchema?.['type'] === 'record' ? avroFields(keySchema['fields']) : [],
    avroFields(valueSchema['fields']),
    metadataNames,
    includeRawKey,
  );
}

export function icebergSchemaFromFields(
  keyFields: readonly FieldDefinition[],
  valueFields: readonly FieldDefinition[],
  metadataNames: readonly [string, string, string, string, string],
  includeRawKey = false,
): Schema {
  const fields = new Map<string, FieldDefinition>();
  for (const field of keyFields) fields.set(field.name, field);
  for (const field of valueFields) fields.set(field.name, field);
  if (includeRawKey) {
    if (fields.has('cflt_key')) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', "Source schema uses the reserved column 'cflt_key'");
    }
    fields.set('cflt_key', { name: 'cflt_key', type: 'string', required: false });
  }
  for (const name of metadataNames) {
    if (fields.has(name)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `Source schema collides with metadata column '${name}'`);
    }
  }
  const definitions = [
    ...fields.values(),
    { name: metadataNames[0], type: 'string', required: true },
    { name: metadataNames[1], type: 'int', required: true },
    { name: metadataNames[2], type: 'long', required: true },
    { name: metadataNames[3], type: 'timestamptz', required: false },
    { name: metadataNames[4], type: 'int', required: false },
  ] satisfies FieldDefinition[];
  return defineSchema(definitions);
}

function decimalString(bytes: Uint8Array, scale: number): string {
  if (bytes.byteLength === 0) return '0';
  let value = 0n;
  for (const byte of bytes) value = (value << 8n) | BigInt(byte);
  if ((bytes[0]! & 0x80) !== 0) value -= 1n << BigInt(bytes.byteLength * 8);
  const negative = value < 0n;
  const digits = (negative ? -value : value).toString().padStart(scale + 1, '0');
  const rendered = scale === 0
    ? digits
    : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
  return negative ? `-${rendered}` : rendered;
}

function normalizeValue(value: unknown, input: unknown): unknown {
  if (value === null || value === undefined) return value ?? null;
  if (Array.isArray(input)) {
    const branch = input.find((item) => item !== 'null');
    return normalizeValue(value, branch);
  }
  const schema = typeof input === 'object' && input !== null && !Array.isArray(input)
    ? input as AvroObject
    : undefined;
  const type = schema?.type ?? input;
  const logicalType = schema?.logicalType;
  if (logicalType === 'decimal') {
    return decimalString(value as Uint8Array, Number(schema?.scale ?? 0));
  }
  if (logicalType === 'timestamp-millis' || logicalType === 'local-timestamp-millis' ||
    logicalType === 'time-millis') {
    return BigInt(value as number | bigint) * 1_000n;
  }
  if (logicalType === 'timestamp-micros' || logicalType === 'local-timestamp-micros' ||
    logicalType === 'time-micros') {
    return BigInt(value as number | bigint);
  }
  if (type === 'record' && schema && typeof value === 'object' && value !== null) {
    const row = value as Record<string, unknown>;
    const result: Record<string, unknown> = {};
    for (const raw of schema.fields as unknown[]) {
      const field = object(raw, 'Avro field') as AvroObject & AvroField;
      const name = field.name as string;
      result[name] = normalizeValue(row[name], field.type);
    }
    return result;
  }
  if (type === 'array' && schema && Array.isArray(value)) {
    return value.map((item) => normalizeValue(item, schema.items));
  }
  if (type === 'map' && schema && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) =>
      [key, normalizeValue(item, schema.values)]));
  }
  return value;
}

export function normalizeAvroRecord(
  value: unknown,
  schema: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = normalizeValue(value, schema);
  if (typeof normalized !== 'object' || normalized === null || Array.isArray(normalized)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro record value must be an object');
  }
  return normalized as Record<string, unknown>;
}
